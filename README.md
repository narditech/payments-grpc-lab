# payments-grpc-lab

[![ci](https://github.com/narditech/payments-grpc-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/narditech/payments-grpc-lab/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![license](https://img.shields.io/badge/license-MIT-green)

**An idempotent payments API that moves money exactly once, even when clients retry, requests race, caches disappear and networks time out.**

A small, production-shaped reference implementation: a **FastAPI** edge service calls a **gRPC ledger** that records **double-entry transfers atomically in DynamoDB**, with **Redis** handling idempotency keys at the edge.

> **Article series:** a 7-part technical write-up of this lab is on [narditech.com](https://narditech.com/articles/#payments-grpc-lab), starting with [Part 1: money moves exactly once](https://narditech.com/articles/payments-grpc-lab-1-money-moves-exactly-once/). The companion Django + HTMX front-end is [payments-django-demo](https://github.com/narditech/payments-django-demo), covered in [Part 7](https://narditech.com/articles/payments-grpc-lab-7-django-front-end/).

---

## Architecture

```mermaid
flowchart LR
    C[Client] -- "HTTP + Idempotency-Key" --> P[payments<br/>FastAPI]
    P -- "SET NX / cached response" --> R[(Redis)]
    P -- "gRPC<br/>deadline + retries" --> L[ledger<br/>grpc.aio]
    L -- "TransactWriteItems" --> D[(DynamoDB<br/>accounts · transfers)]
```

| Component | Responsibility |
|---|---|
| `payments` (FastAPI) | Public HTTP API, validation, money parsing, idempotency at the edge, gRPC deadlines and retries, gRPC → HTTP error mapping |
| `ledger` (gRPC, `grpc.aio`) | Source of truth for balances. Each transfer is one atomic DynamoDB transaction |
| DynamoDB | `accounts` (balances in minor units) and `transfers` (one item per transfer id) |
| Redis | `Idempotency-Key` claim (`SET NX`), in-flight marker, 24 h response cache |

## How a payment flows

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant P as payments (FastAPI)
    participant R as Redis
    participant L as ledger (gRPC)
    participant D as DynamoDB

    C->>P: POST /payments (Idempotency-Key: K)
    P->>R: SET idem:K "processing" NX EX 30
    alt key already exists
        R-->>P: existing entry
        P-->>C: replay cached response / 409 in progress / 422 key reuse
    else key claimed
        P->>L: Transfer(transfer_id=K) with 2 s deadline
        L->>D: TransactWriteItems: put transfer (if not exists), debit (if balance ≥ amount), credit
        D-->>L: all-or-nothing
        L-->>P: COMMITTED or DUPLICATE
        P->>R: SET idem:K response EX 24h
        P-->>C: 201 Created
    end
```

## Design decisions

- **Money is integers.** Amounts enter as decimal strings (`"12.34"`), are validated with `Decimal` and travel as `int64` minor units in the protobuf contract. No floats anywhere.
- **One transaction per transfer.** The ledger writes the transfer record, the debit and the credit in a single `TransactWriteItems` call with condition expressions, so a partial transfer cannot exist.
- **Idempotency in two layers.** Redis gives fast replays and blocks concurrent duplicates; the ledger independently refuses a second write for the same `transfer_id`. Losing Redis never causes a double debit.
- **Key reuse is detected.** The same `Idempotency-Key` with a different body is rejected (422) instead of silently replayed. The edge keeps two hashes, one of the parsed body and one of the JSON as sent, and a retry has to match one of them. During a rolling deploy, a retry can land on an instance that knows one field more or one less, and it is still recognized.
- **Retries only where safe.** The gRPC client retries `UNAVAILABLE` and `DEADLINE_EXCEEDED` with exponential backoff and full jitter, which is only correct because the operation is idempotent end to end.
- **Business errors are final, transient errors are not.** Insufficient funds is cached and replayed; a 503 releases the key so the client can retry.

## Failure scenarios covered by tests

| Scenario | Expected behavior |
|---|---|
| Client retries the same request | Same response, `Idempotent-Replayed: true`, money moved once |
| Same key, different body (also after a Redis wipe) | `422`, and the original request can still be replayed |
| Retry lands on another version of the service, with or without a new optional field | Same response, money moved once |
| Two identical requests at the same time | One `201`, one `409` |
| Insufficient funds | `422`, no balance changes, retry gets the same answer |
| Unknown account | `404` |
| Invalid amounts (`0`, negative, 3 decimals, text, `NaN`, beyond int64) | `422` |
| Redis cache wiped, client retries | Ledger returns `DUPLICATE`, money moved once |
| Two transfers on the same account at the same instant | DynamoDB cancels one, the edge retries it |
| Ledger briefly unavailable | Automatic retry succeeds |
| Ledger slower than the deadline | `503`; retrying with the same key never moves money twice |

## Quickstart

```bash
make setup   # virtualenv, dependencies, gRPC stubs
make test    # no Docker needed (moto + fakeredis + a real in-process gRPC server)

make up      # DynamoDB Local + Redis + ledger + payments in Docker
make demo    # sends the same payment three times with one key
```

Interactive API docs: <http://localhost:8080/docs>

```bash
curl -X POST localhost:8080/accounts -H 'content-type: application/json' \
     -d '{"account_id":"alice","initial":"100.00"}'

curl -X POST localhost:8080/payments -H 'content-type: application/json' \
     -H "Idempotency-Key: $(uuidgen)" \
     -d '{"from_account":"alice","to_account":"bob","amount":"12.34"}'
```

### Chaos mode

Set on the `ledger` service in `docker-compose.yml`:

| Variable | Effect |
|---|---|
| `LEDGER_DELAY_MS=1500` | Every call sleeps 1.5 s (exercise deadlines) |
| `LEDGER_FAIL_RATE=0.3` | 30% of calls fail with `UNAVAILABLE` (exercise retries) |

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/accounts` | `{account_id, initial, currency}` |
| `GET` | `/accounts/{id}` | Strongly consistent balance |
| `POST` | `/payments` | Requires `Idempotency-Key` (8–128 chars) |
| `GET` | `/health` | Liveness |

gRPC contract: [`proto/ledger.proto`](proto/ledger.proto)

## Project layout

```
proto/ledger.proto        gRPC contract (Money in minor units)
ledger/store.py           DynamoDB double-entry ledger (atomic transactions)
ledger/server.py          grpc.aio server, error mapping, chaos knobs
payments/app.py           FastAPI edge: validation, idempotency, deadlines, retries
tests/                    end-to-end tests through HTTP → gRPC → DynamoDB
docker-compose.yml        local stack with DynamoDB Local and Redis
```

## Roadmap

- [ ] gRPC client interceptor for latency and status metrics
- [ ] Server-streaming `WatchTransfers` RPC
- [ ] Transactional outbox + publisher (SQS / Kinesis)
- [ ] Per-account rate limiting in Redis
- [x] Django companion UI ([`payments-django-demo`](https://github.com/narditech/payments-django-demo)) and Django/DRF Pix idempotency lab ([`pix-django-lab`](https://github.com/narditech/pix-django-lab)) are now available
- [ ] Deploy to AWS: real DynamoDB, outbox worker as a Lambda on DynamoDB Streams

## Author

Built by **Francisco Nardi Filho** · [Nardi Tech](https://narditech.com) · [LinkedIn](https://www.linkedin.com/in/francisnardi)

Senior backend engineer focused on distributed systems for financial markets. Open to B2B engagements: [book a 30-min call](https://calendly.com/narditech/30min).

## License

[MIT](LICENSE)
