"""Payments API (FastAPI) - the public edge.

What to explain in an interview:
  * Idempotency-Key header is mandatory on POST /payments.
  * Redis SET NX marks the key as "processing" (protects against concurrent double-clicks);
    the final response is cached for 24h and replayed on retries.
  * Same key + different body -> 422 (key reuse). Same key while processing -> 409.
    The body is compared both as parsed and as sent, so two versions of this service agree on it.
  * The ledger is ALSO idempotent (transfer_id = key), so even if Redis is lost, money moves once.
  * gRPC call has a deadline and retries only on transient errors (UNAVAILABLE / DEADLINE_EXCEEDED),
    with exponential backoff + jitter. Retrying is safe *because* the operation is idempotent.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
from decimal import Decimal, InvalidOperation

import grpc
import redis.asyncio as aioredis
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from gen import ledger_pb2 as pb
from gen import ledger_pb2_grpc as pb_grpc

DEADLINE_S = float(os.environ.get("LEDGER_DEADLINE_S", "2.0"))
MAX_ATTEMPTS = int(os.environ.get("LEDGER_MAX_ATTEMPTS", "3"))
PROCESSING_TTL = 30
RESULT_TTL = 24 * 3600
MAX_MINOR = 2**63 - 1  # Money.amount_minor is int64
RETRYABLE = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}

from contextlib import asynccontextmanager


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not hasattr(app.state, "redis"):
        app.state.redis = aioredis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
                                            decode_responses=True)
    if not hasattr(app.state, "ledger"):
        channel = grpc.aio.insecure_channel(os.environ.get("LEDGER_ADDR", "localhost:50051"))
        app.state.ledger = pb_grpc.LedgerStub(channel)
    yield


app = FastAPI(title="payments-lab", lifespan=lifespan)


# ------------------------------------------------------------------ money helpers
def to_minor(value: str) -> int:
    """'12.34' -> 1234. Rejects floats-as-strings with more than 2 decimals."""
    try:
        d = Decimal(value)
    except InvalidOperation as e:
        raise ValueError("invalid amount") from e
    # NaN, Infinity and huge exponents parse as Decimal, then raise when quantized or packed.
    if not d.is_finite() or abs(d) > Decimal(MAX_MINOR) / 100:
        raise ValueError("invalid amount")
    if d != d.quantize(Decimal("0.01")):
        raise ValueError("max 2 decimal places")
    return int(d * 100)


def from_minor(minor: int) -> str:
    return str((Decimal(minor) / 100).quantize(Decimal("0.01")))


# ------------------------------------------------------------------ schemas
class PaymentIn(BaseModel):
    from_account: str = Field(min_length=1)
    to_account: str = Field(min_length=1)
    amount: str = Field(examples=["12.34"], description="decimal string, never a float")
    currency: str = Field(default="USD", min_length=3, max_length=3)

    @field_validator("amount")
    @classmethod
    def _amount(cls, v: str) -> str:
        if to_minor(v) <= 0:
            raise ValueError("amount must be > 0")
        return v


class AccountIn(BaseModel):
    account_id: str = Field(min_length=1)
    initial: str = "0.00"
    currency: str = Field(default="USD", min_length=3, max_length=3)

    @field_validator("initial")
    @classmethod
    def _initial(cls, v: str) -> str:
        if to_minor(v) < 0:
            raise ValueError("initial must be >= 0")
        return v


# ------------------------------------------------------------------ wiring
async def call_ledger(method: str, request):
    """Deadline + retry with exponential backoff and full jitter."""
    stub = app.state.ledger
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return await getattr(stub, method)(request, timeout=DEADLINE_S)
        except grpc.aio.AioRpcError as e:
            if e.code() not in RETRYABLE or attempt == MAX_ATTEMPTS:
                raise
            await asyncio.sleep(random.uniform(0, 0.1 * 2 ** attempt))


def http_error(e: grpc.aio.AioRpcError) -> HTTPException:
    mapping = {
        grpc.StatusCode.NOT_FOUND: 404,
        grpc.StatusCode.FAILED_PRECONDITION: 422,
        grpc.StatusCode.ALREADY_EXISTS: 409,
        grpc.StatusCode.INVALID_ARGUMENT: 400,
    }
    return HTTPException(mapping.get(e.code(), 503), detail=e.details())


async def fingerprints(request: Request, body: BaseModel) -> dict[str, str]:
    """Two hashes of one request. A retry has to match one of them.

    fp:         the parsed model, so leaving "currency" out equals sending its default.
    request_fp: the JSON the client sent, whatever its key order or spacing. During a rolling
                deploy one instance may know a field that another does not. They parse the
                same request differently, but they were sent the same thing.
    """
    sent = json.dumps(await request.json(), sort_keys=True, separators=(",", ":"))
    return {"fp": hashlib.sha256(body.model_dump_json().encode()).hexdigest(),
            "request_fp": hashlib.sha256(sent.encode()).hexdigest()}


# ------------------------------------------------------------------ routes
@app.post("/accounts", status_code=201)
async def create_account(body: AccountIn):
    try:
        r = await call_ledger("CreateAccount", pb.CreateAccountRequest(
            account_id=body.account_id, initial=pb.Money(amount_minor=to_minor(body.initial), currency=body.currency)))
    except grpc.aio.AioRpcError as e:
        raise http_error(e)
    return {"account_id": r.account_id, "balance": from_minor(r.balance.amount_minor), "currency": r.balance.currency}


@app.get("/accounts/{account_id}")
async def get_account(account_id: str):
    try:
        r = await call_ledger("GetBalance", pb.GetBalanceRequest(account_id=account_id))
    except grpc.aio.AioRpcError as e:
        raise http_error(e)
    return {"account_id": r.account_id, "balance": from_minor(r.balance.amount_minor), "currency": r.balance.currency}


@app.post("/payments", status_code=201)
async def create_payment(body: PaymentIn, request: Request,
                         idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=8, max_length=128)):
    r: aioredis.Redis = app.state.redis
    hashes = await fingerprints(request, body)
    key = f"idem:{idempotency_key}"

    # 1) claim the key atomically
    claimed = await r.set(key, json.dumps({"state": "processing", **hashes}), nx=True, ex=PROCESSING_TTL)
    if not claimed:
        cached = json.loads(await r.get(key) or "{}")
        if not any(cached.get(name) == value for name, value in hashes.items()):
            raise HTTPException(422, "Idempotency-Key reused with a different request body")
        if cached.get("state") == "processing":
            raise HTTPException(409, "a request with this Idempotency-Key is still processing")
        return JSONResponse(cached["response"], status_code=cached["status"], headers={"Idempotent-Replayed": "true"})

    # 2) move the money (ledger is idempotent on transfer_id)
    try:
        res = await call_ledger("Transfer", pb.TransferRequest(
            transfer_id=idempotency_key, from_account=body.from_account, to_account=body.to_account,
            amount=pb.Money(amount_minor=to_minor(body.amount), currency=body.currency)))
    except grpc.aio.AioRpcError as e:
        if e.code() == grpc.StatusCode.ALREADY_EXISTS:
            # The ledger already spent this key on another body. Caching this answer would
            # block the original request's own replay, so release the key instead.
            await r.delete(key)
            raise HTTPException(422, "Idempotency-Key reused with a different request body")
        err = http_error(e)
        if err.status_code >= 500:
            await r.delete(key)          # transient: let the client retry with the same key
        else:                            # business error: cache it, a retry gets the same answer
            await r.set(key, json.dumps({"state": "done", **hashes, "status": err.status_code,
                                         "response": {"detail": err.detail}}), ex=RESULT_TTL)
        raise err

    response = {"payment_id": res.transfer_id, "status": res.status,
                "from_balance": from_minor(res.from_balance.amount_minor) if res.HasField("from_balance") else None}
    await r.set(key, json.dumps({"state": "done", **hashes, "status": 201, "response": response}), ex=RESULT_TTL)
    return response


@app.get("/health")
async def health():
    return {"ok": True}
