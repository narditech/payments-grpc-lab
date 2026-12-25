import asyncio
import hashlib
import json
import sys
import types
from pathlib import Path

import grpc
import httpx
import pytest
from botocore.exceptions import ClientError

from payments import app as payments_app

pytestmark = pytest.mark.asyncio


async def setup_accounts(c, alice="100.00", bob="0.00"):
    assert (await c.post("/accounts", json={"account_id": "alice", "initial": alice})).status_code == 201
    assert (await c.post("/accounts", json={"account_id": "bob", "initial": bob})).status_code == 201


def pay(c, key, amount="10.00", frm="alice", to="bob"):
    return c.post("/payments", json={"from_account": frm, "to_account": to, "amount": amount},
                  headers={"Idempotency-Key": key})


async def balance(c, acc):
    return (await c.get(f"/accounts/{acc}")).json()["balance"]


async def test_happy_path(client):
    await setup_accounts(client)
    r = await pay(client, "key-00000001", "12.34")
    assert r.status_code == 201 and r.json()["status"] == "COMMITTED"
    assert await balance(client, "alice") == "87.66"
    assert await balance(client, "bob") == "12.34"


async def test_replay_same_key_moves_money_once(client):
    await setup_accounts(client)
    first = await pay(client, "key-00000002")
    second = await pay(client, "key-00000002")
    assert second.status_code == 201
    assert second.headers.get("Idempotent-Replayed") == "true"
    assert second.json() == first.json()
    assert await balance(client, "alice") == "90.00"


async def test_same_key_different_body_is_rejected(client):
    await setup_accounts(client)
    await pay(client, "key-00000003", "10.00")
    r = await pay(client, "key-00000003", "99.00")
    assert r.status_code == 422


async def test_insufficient_funds_is_atomic_and_cached(client):
    await setup_accounts(client, alice="5.00")
    r = await pay(client, "key-00000004", "10.00")
    assert r.status_code == 422
    assert await balance(client, "alice") == "5.00" and await balance(client, "bob") == "0.00"
    again = await pay(client, "key-00000004", "10.00")
    assert again.status_code == 422 and again.headers.get("Idempotent-Replayed") == "true"


async def test_unknown_account(client):
    await setup_accounts(client)
    assert (await pay(client, "key-00000005", frm="alice", to="carol")).status_code == 404


@pytest.mark.parametrize("amount", ["0", "-1.00", "0.001", "abc", "NaN", "Infinity", "1e30", "92233720368547758.08"])
async def test_amount_validation(client, amount):
    await setup_accounts(client)
    assert (await pay(client, "key-00000006", amount)).status_code == 422


@pytest.mark.parametrize("initial", ["abc", "NaN", "0.001", "-1.00", "1e30"])
async def test_initial_balance_validation(client, initial):
    r = await client.post("/accounts", json={"account_id": "alice", "initial": initial})
    assert r.status_code == 422


async def test_concurrent_double_click(client):
    await setup_accounts(client)
    client.service.delay = 0.3            # keep the first request "processing"
    a, b = await asyncio.gather(pay(client, "key-00000007"), pay(client, "key-00000007"))
    assert sorted([a.status_code, b.status_code]) == [201, 409]
    client.service.delay = 0
    assert await balance(client, "alice") == "90.00"


async def test_ledger_idempotent_even_if_redis_is_lost(client):
    await setup_accounts(client)
    await pay(client, "key-00000008")
    await payments_app.app.state.redis.flushall()      # cache gone
    r = await pay(client, "key-00000008")
    assert r.status_code == 201 and r.json()["status"] == "DUPLICATE"
    assert await balance(client, "alice") == "90.00"


async def test_key_reuse_after_redis_loss_does_not_block_the_original(client):
    await setup_accounts(client)
    await pay(client, "key-00000011", "10.00")
    await payments_app.app.state.redis.flushall()      # cache gone, the ledger still knows the key
    reused = await pay(client, "key-00000011", "99.00")
    assert reused.status_code == 422
    original = await pay(client, "key-00000011", "10.00")
    assert original.status_code == 201 and original.json()["status"] == "DUPLICATE"
    assert await balance(client, "alice") == "90.00"


async def test_retry_on_transient_failure(client):
    await setup_accounts(client)
    calls = {"n": 0}
    original = client.service._chaos

    async def flaky(context):
        calls["n"] += 1
        if calls["n"] == 1:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "boom")
        await original(context)

    client.service._chaos = flaky
    r = await pay(client, "key-00000009")
    assert r.status_code == 201 and calls["n"] == 2


async def test_transaction_conflict_is_retried(client, monkeypatch):
    """DynamoDB cancels one of two transactions that touch the same account at once."""
    await setup_accounts(client)
    ddb = client.service.store.ddb
    original, calls = ddb.transact_write_items, {"n": 0}

    def conflict_once(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ClientError({"Error": {"Code": "TransactionCanceledException"},
                               "CancellationReasons": [{"Code": "None"}, {"Code": "TransactionConflict"},
                                                       {"Code": "None"}]}, "TransactWriteItems")
        return original(**kwargs)

    monkeypatch.setattr(ddb, "transact_write_items", conflict_once)
    r = await pay(client, "key-00000012")
    assert r.status_code == 201 and calls["n"] == 2
    assert await balance(client, "alice") == "90.00"


async def test_deadline_exceeded_returns_503_and_allows_retry(client, monkeypatch):
    await setup_accounts(client)
    monkeypatch.setattr(payments_app, "DEADLINE_S", 0.1)
    monkeypatch.setattr(payments_app, "MAX_ATTEMPTS", 1)
    client.service.delay = 0.3
    r = await pay(client, "key-00000010")
    assert r.status_code == 503
    client.service.delay = 0
    monkeypatch.setattr(payments_app, "DEADLINE_S", 2.0)
    await asyncio.sleep(0.4)
    # A timeout does NOT tell you whether the transfer happened. Here grpc.aio cancels the
    # server handler, so it usually did not; in a real network it might have. The client simply
    # retries with the same key: COMMITTED (first time) or DUPLICATE (already applied) - never twice.
    retry = await pay(client, "key-00000010")
    assert retry.status_code == 201 and retry.json()["status"] in {"COMMITTED", "DUPLICATE"}
    assert await balance(client, "alice") == "90.00"


# ------------------------------------------------------------------ two versions of the edge at once
@pytest.fixture
def next_version(client):
    """The same service one release later, with a new optional field, on the same Redis and ledger."""
    source = Path(payments_app.__file__).read_text()
    marker = '    @field_validator("amount")\n'
    assert source.count(marker) == 1
    module = types.ModuleType("payments_app_next")
    sys.modules[module.__name__] = module
    exec(compile(source.replace(marker, "    memo: str | None = None\n\n" + marker), "app_next.py", "exec"), vars(module))
    module.app.state.redis = payments_app.app.state.redis
    module.app.state.ledger = payments_app.app.state.ledger
    yield httpx.AsyncClient(transport=httpx.ASGITransport(app=module.app), base_url="http://next")
    del sys.modules[module.__name__]


@pytest.mark.parametrize("extra", [{}, {"memo": "rent"}], ids=["old-client", "new-client"])
@pytest.mark.parametrize("upgrade", [True, False], ids=["old-then-new", "new-then-old"])
async def test_retry_that_lands_on_another_version_is_replayed(client, next_version, extra, upgrade):
    """During a rolling deploy, the retry may reach an instance that knows one field more, or one less."""
    await setup_accounts(client)
    body = {"from_account": "alice", "to_account": "bob", "amount": "10.00", **extra}
    headers = {"Idempotency-Key": "key-00000013"}
    first, second = (client, next_version) if upgrade else (next_version, client)
    paid = await first.post("/payments", json=body, headers=headers)
    retry = await second.post("/payments", json=dict(reversed(body.items())), headers=headers)
    assert (paid.status_code, retry.status_code) == (201, 201)
    assert retry.headers.get("Idempotent-Replayed") == "true" and retry.json() == paid.json()
    assert await balance(client, "alice") == "90.00"


@pytest.mark.parametrize("change", [{"amount": "99.00"}, {"to_account": "carol"}, {"currency": "EUR"}, {"memo": "x"}])
async def test_key_reuse_is_still_refused_on_another_version(client, next_version, change):
    await setup_accounts(client)
    body = {"from_account": "alice", "to_account": "bob", "amount": "10.00"}
    headers = {"Idempotency-Key": "key-00000014"}
    assert (await client.post("/payments", json=body, headers=headers)).status_code == 201
    reused = await next_version.post("/payments", json={**body, **change}, headers=headers)
    assert reused.status_code == 422 and "reused" in reused.json()["detail"]
    assert await balance(client, "alice") == "90.00"


async def test_leaving_out_a_default_is_still_the_same_request(client):
    await setup_accounts(client)
    await pay(client, "key-00000016")
    body = {"from_account": "alice", "to_account": "bob", "amount": "10.00", "currency": "USD"}
    retry = await client.post("/payments", json=body, headers={"Idempotency-Key": "key-00000016"})
    assert retry.status_code == 201 and retry.headers.get("Idempotent-Replayed") == "true"


async def test_entries_from_the_release_before_the_request_hash_are_replayed(client):
    """Deploying this very change must not refuse the retries of the last 24 hours."""
    await setup_accounts(client)
    await pay(client, "key-00000015")
    redis = payments_app.app.state.redis
    entry = json.loads(await redis.get("idem:key-00000015"))
    model = payments_app.PaymentIn(from_account="alice", to_account="bob", amount="10.00")
    old_hash = hashlib.sha256(model.model_dump_json().encode()).hexdigest()
    assert entry["fp"] == old_hash          # an instance of that release still understands it
    del entry["request_fp"]                 # and this is all it would have written
    await redis.set("idem:key-00000015", json.dumps(entry))
    retry = await pay(client, "key-00000015")
    assert retry.status_code == 201 and retry.headers.get("Idempotent-Replayed") == "true"
    assert (await pay(client, "key-00000015", "99.00")).status_code == 422
