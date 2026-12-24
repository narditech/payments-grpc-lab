"""gRPC Ledger service (grpc.aio).

Chaos knobs for practicing deadlines and retries:
  LEDGER_DELAY_MS=1500   every call sleeps this long
  LEDGER_FAIL_RATE=0.3   30% of calls fail with UNAVAILABLE *before* touching the database
"""
from __future__ import annotations

import asyncio
import logging
import os
import random

import grpc

from gen import ledger_pb2 as pb
from gen import ledger_pb2_grpc as pb_grpc
from ledger.store import LedgerError, LedgerStore

log = logging.getLogger("ledger")

STATUS = {
    "NOT_FOUND": grpc.StatusCode.NOT_FOUND,
    "FAILED_PRECONDITION": grpc.StatusCode.FAILED_PRECONDITION,
    "ALREADY_EXISTS": grpc.StatusCode.ALREADY_EXISTS,
    "UNAVAILABLE": grpc.StatusCode.UNAVAILABLE,
    "INTERNAL": grpc.StatusCode.INTERNAL,
}


class LedgerService(pb_grpc.LedgerServicer):
    def __init__(self, store: LedgerStore):
        self.store = store
        self.delay = int(os.environ.get("LEDGER_DELAY_MS", "0")) / 1000
        self.fail_rate = float(os.environ.get("LEDGER_FAIL_RATE", "0"))

    async def _chaos(self, context):
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail_rate and random.random() < self.fail_rate:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "chaos: simulated outage")

    async def _call(self, context, fn, *args):
        await self._chaos(context)
        try:
            return await asyncio.to_thread(fn, *args)   # boto3 is sync; keep the event loop free
        except LedgerError as e:
            await context.abort(STATUS[e.code], str(e))
        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))

    async def CreateAccount(self, request, context):
        bal = await self._call(context, self.store.create_account, request.account_id,
                               request.initial.amount_minor, request.initial.currency or "USD")
        return pb.Balance(account_id=request.account_id,
                          balance=pb.Money(amount_minor=bal, currency=request.initial.currency or "USD"))

    async def GetBalance(self, request, context):
        bal, cur = await self._call(context, self.store.get_balance, request.account_id)
        return pb.Balance(account_id=request.account_id, balance=pb.Money(amount_minor=bal, currency=cur))

    async def Transfer(self, request, context):
        r = await self._call(context, self.store.transfer, request.transfer_id, request.from_account,
                             request.to_account, request.amount.amount_minor, request.amount.currency)
        resp = pb.TransferResponse(transfer_id=r.transfer_id, status=r.status)
        if r.from_balance is not None:
            resp.from_balance.CopyFrom(pb.Money(amount_minor=r.from_balance, currency=r.currency))
        log.info("transfer %s %s", r.transfer_id, r.status)
        return resp


async def serve(store: LedgerStore | None = None, port: int = 50051) -> grpc.aio.Server:
    store = store or LedgerStore()
    server = grpc.aio.server()
    pb_grpc.add_LedgerServicer_to_server(LedgerService(store), server)
    bound = server.add_insecure_port(f"[::]:{port}")
    await server.start()
    server.bound_port = bound
    log.info("ledger listening on %s", bound)
    return server


async def main():
    logging.basicConfig(level=logging.INFO)
    store = LedgerStore()
    store.create_tables()
    server = await serve(store, int(os.environ.get("LEDGER_PORT", "50051")))
    await server.wait_for_termination()


if __name__ == "__main__":
    asyncio.run(main())
