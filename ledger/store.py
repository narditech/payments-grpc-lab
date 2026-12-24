"""DynamoDB-backed double-entry ledger.

Key ideas you should be able to explain in an interview:
  * Money is stored as integer minor units (cents), never float.
  * A transfer is ONE DynamoDB transaction with three items:
      1. put the transfer record   -> condition: transfer_id does not exist (idempotency)
      2. debit the source account  -> condition: balance >= amount and same currency
      3. credit the target account -> condition: account exists and same currency
    Either all three are applied or none (atomic). No partial transfer is possible.
  * Retrying the same transfer_id is safe: step 1 fails, nothing is applied twice.
"""
from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass

import boto3
from botocore.exceptions import ClientError

ACCOUNTS = os.environ.get("ACCOUNTS_TABLE", "accounts")
TRANSFERS = os.environ.get("TRANSFERS_TABLE", "transfers")


class LedgerError(Exception):
    """Base error; `code` is mapped to a gRPC status by the server."""
    code = "INTERNAL"


class NotFound(LedgerError):
    code = "NOT_FOUND"


class InsufficientFunds(LedgerError):
    code = "FAILED_PRECONDITION"


class KeyReuse(LedgerError):
    """Same idempotency key sent with a different payload."""
    code = "ALREADY_EXISTS"


class AlreadyExists(LedgerError):
    code = "ALREADY_EXISTS"


class Conflict(LedgerError):
    """Another transaction touched the same item at the same time. Nothing was written."""
    code = "UNAVAILABLE"


@dataclass
class TransferResult:
    transfer_id: str
    status: str            # COMMITTED | DUPLICATE
    from_balance: int | None
    currency: str


def fingerprint(from_acc: str, to_acc: str, amount: int, currency: str) -> str:
    return hashlib.sha256(f"{from_acc}|{to_acc}|{amount}|{currency}".encode()).hexdigest()[:32]


class LedgerStore:
    def __init__(self, client=None):
        self.ddb = client or boto3.client(
            "dynamodb",
            endpoint_url=os.environ.get("DYNAMODB_ENDPOINT"),  # http://localhost:8000 for DynamoDB Local
            region_name=os.environ.get("AWS_REGION", "us-east-1"),
        )

    # ------------------------------------------------------------ setup
    def create_tables(self) -> None:
        existing = set(self.ddb.list_tables()["TableNames"])
        for name, key in ((ACCOUNTS, "account_id"), (TRANSFERS, "transfer_id")):
            if name in existing:
                continue
            self.ddb.create_table(
                TableName=name,
                KeySchema=[{"AttributeName": key, "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": key, "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
            self.ddb.get_waiter("table_exists").wait(TableName=name)

    # ------------------------------------------------------------ accounts
    def create_account(self, account_id: str, initial: int, currency: str) -> int:
        if initial < 0:
            raise ValueError("initial balance must be >= 0")
        try:
            self.ddb.put_item(
                TableName=ACCOUNTS,
                Item={"account_id": {"S": account_id}, "balance": {"N": str(initial)}, "currency": {"S": currency}},
                ConditionExpression="attribute_not_exists(account_id)",
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise AlreadyExists(f"account {account_id} already exists") from e
            raise
        return initial

    def get_balance(self, account_id: str) -> tuple[int, str]:
        item = self.ddb.get_item(TableName=ACCOUNTS, Key={"account_id": {"S": account_id}},
                                 ConsistentRead=True).get("Item")
        if not item:
            raise NotFound(f"account {account_id} not found")
        return int(item["balance"]["N"]), item["currency"]["S"]

    # ------------------------------------------------------------ transfer
    def transfer(self, transfer_id: str, from_acc: str, to_acc: str, amount: int, currency: str) -> TransferResult:
        if amount <= 0:
            raise ValueError("amount must be > 0")
        if from_acc == to_acc:
            raise ValueError("from and to must differ")
        fp = fingerprint(from_acc, to_acc, amount, currency)
        amt = {"N": str(amount)}
        cur = {"S": currency}
        try:
            self.ddb.transact_write_items(TransactItems=[
                {"Put": {
                    "TableName": TRANSFERS,
                    "Item": {"transfer_id": {"S": transfer_id}, "fingerprint": {"S": fp},
                             "from_account": {"S": from_acc}, "to_account": {"S": to_acc},
                             "amount": amt, "currency": cur},
                    "ConditionExpression": "attribute_not_exists(transfer_id)",
                }},
                {"Update": {
                    "TableName": ACCOUNTS,
                    "Key": {"account_id": {"S": from_acc}},
                    "UpdateExpression": "SET balance = balance - :amt",
                    "ConditionExpression": "attribute_exists(account_id) AND balance >= :amt AND currency = :cur",
                    "ExpressionAttributeValues": {":amt": amt, ":cur": cur},
                }},
                {"Update": {
                    "TableName": ACCOUNTS,
                    "Key": {"account_id": {"S": to_acc}},
                    "UpdateExpression": "SET balance = balance + :amt",
                    "ConditionExpression": "attribute_exists(account_id) AND currency = :cur",
                    "ExpressionAttributeValues": {":amt": amt, ":cur": cur},
                }},
            ])
        except ClientError as e:
            if e.response["Error"]["Code"] != "TransactionCanceledException":
                raise
            reasons = [r.get("Code") for r in e.response.get("CancellationReasons", [])]
            if reasons and reasons[0] == "ConditionalCheckFailed":
                return self._duplicate(transfer_id, fp, currency)
            if len(reasons) > 1 and reasons[1] == "ConditionalCheckFailed":
                self._ensure_exists(from_acc)
                raise InsufficientFunds(f"insufficient funds or currency mismatch on {from_acc}") from e
            if len(reasons) > 2 and reasons[2] == "ConditionalCheckFailed":
                self._ensure_exists(to_acc)
                raise LedgerError(f"currency mismatch on {to_acc}") from e
            if "TransactionConflict" in reasons:
                raise Conflict("concurrent transfer on the same account, try again") from e
            raise
        balance, _ = self.get_balance(from_acc)
        return TransferResult(transfer_id, "COMMITTED", balance, currency)

    # ------------------------------------------------------------ helpers
    def _duplicate(self, transfer_id: str, fp: str, currency: str) -> TransferResult:
        item = self.ddb.get_item(TableName=TRANSFERS, Key={"transfer_id": {"S": transfer_id}},
                                 ConsistentRead=True)["Item"]
        if item["fingerprint"]["S"] != fp:
            raise KeyReuse(f"transfer_id {transfer_id} was already used with a different payload")
        return TransferResult(transfer_id, "DUPLICATE", None, currency)

    def _ensure_exists(self, account_id: str) -> None:
        self.get_balance(account_id)  # raises NotFound
