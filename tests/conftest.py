import os, sys
import pytest, pytest_asyncio, grpc, httpx, fakeredis
from moto import mock_aws

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.pop("DYNAMODB_ENDPOINT", None)

from gen import ledger_pb2_grpc as pb_grpc          # noqa: E402
from ledger.server import LedgerService            # noqa: E402
from ledger.store import LedgerStore               # noqa: E402
from payments import app as payments_app           # noqa: E402


@pytest.fixture
def store():
    with mock_aws():
        s = LedgerStore()
        s.create_tables()
        yield s


@pytest_asyncio.fixture
async def ledger(store):
    """Real gRPC server on a random port, backed by moto DynamoDB."""
    service = LedgerService(store)
    server = grpc.aio.server()
    pb_grpc.add_LedgerServicer_to_server(service, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
    yield service, pb_grpc.LedgerStub(channel)
    await channel.close()
    await server.stop(None)


@pytest_asyncio.fixture
async def client(ledger):
    service, stub = ledger
    payments_app.app.state.ledger = stub
    payments_app.app.state.redis = fakeredis.FakeAsyncRedis(decode_responses=True)
    transport = httpx.ASGITransport(app=payments_app.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        c.service = service
        yield c
    await payments_app.app.state.redis.aclose()
