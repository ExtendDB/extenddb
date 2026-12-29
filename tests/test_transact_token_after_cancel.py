# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The ClientRequestToken of a cancelled transaction.

When a condition cancels a TransactWriteItems or an ExecuteTransaction, the
service keeps the request's parameters under its token. A later send with the
same token and other parameters answers IdempotentParameterMismatchException.
A send with the same parameters runs again: it is cancelled again while the
condition fails, and commits once the condition holds. After that commit a
send with the same parameters replays and one with other parameters is a
mismatch. A send cancelled by a key that does not fit the key schema keeps no
token, and a later send with other items commits.

The answers and reads were measured against Amazon DynamoDB in us-east-1,
client retries off, on 2026-12-29, two sends of each sequence. The tests run
against both Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

MISMATCH = "IdempotentParameterMismatchException"
MISMATCH_MESSAGE = (
    "Specified idempotent token was used with different request parameters "
    "within the idempotency window"
)
CANCELED = "TransactionCanceledException"


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _guarded_update(table: str, pk: str) -> list[dict]:
    return [
        {
            "Update": {
                "TableName": table,
                "Key": {"pk": {"S": pk}},
                "UpdateExpression": "SET v = :n",
                "ConditionExpression": "v = :w",
                "ExpressionAttributeValues": {":n": {"S": "two"}, ":w": {"S": "zzz"}},
            }
        }
    ]


def _put(table: str, pk: str) -> list[dict]:
    return [{"Put": {"TableName": table, "Item": {"pk": {"S": pk}, "v": {"S": "x"}}}}]


def _code(exc: pytest.ExceptionInfo) -> str:
    return exc.value.response["Error"]["Code"]


def _assert_mismatch(exc: pytest.ExceptionInfo) -> None:
    err = exc.value.response["Error"]
    assert err["Code"] == MISMATCH
    assert err["Message"] == MISMATCH_MESSAGE


def _item(client, table: str, pk: str) -> dict | None:
    return client.get_item(
        TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
    ).get("Item")


def test_a_cancelled_token_refuses_other_parameters_and_runs_the_same(
    dynamodb_client, table
):
    pk = uuid.uuid4().hex
    other = pk + "-b"
    token = f"tok-{uuid.uuid4().hex}"
    send = dynamodb_client.transact_write_items
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": pk}, "v": {"S": "one"}})

    with pytest.raises(ClientError) as exc:
        send(TransactItems=_guarded_update(table, pk), ClientRequestToken=token)
    assert _code(exc) == CANCELED

    with pytest.raises(ClientError) as exc:
        send(TransactItems=_put(table, other), ClientRequestToken=token)
    _assert_mismatch(exc)
    assert _item(dynamodb_client, table, other) is None

    with pytest.raises(ClientError) as exc:
        send(
            TransactItems=_guarded_update(table, pk),
            ClientRequestToken=token,
            ReturnConsumedCapacity="TOTAL",
        )
    _assert_mismatch(exc)

    with pytest.raises(ClientError) as exc:
        send(TransactItems=_guarded_update(table, pk), ClientRequestToken=token)
    assert _code(exc) == CANCELED

    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": pk}, "v": {"S": "zzz"}})
    send(TransactItems=_guarded_update(table, pk), ClientRequestToken=token)
    assert _item(dynamodb_client, table, pk) == {"pk": {"S": pk}, "v": {"S": "two"}}

    send(TransactItems=_guarded_update(table, pk), ClientRequestToken=token)

    with pytest.raises(ClientError) as exc:
        send(TransactItems=_put(table, other), ClientRequestToken=token)
    _assert_mismatch(exc)
    assert _item(dynamodb_client, table, other) is None


def test_a_cancelled_execute_transaction_keeps_its_token(dynamodb_client, table):
    pk = uuid.uuid4().hex
    token = f"tok-{uuid.uuid4().hex}"
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": pk}, "v": {"S": "one"}})
    guarded = [
        {"Statement": f"UPDATE \"{table}\" SET v = 'two' WHERE pk = '{pk}' AND v = 'zzz'"}
    ]
    insert = [
        {"Statement": f"INSERT INTO \"{table}\" VALUE {{'pk': '{pk}-b', 'v': 'x'}}"}
    ]

    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_transaction(TransactStatements=guarded, ClientRequestToken=token)
    assert _code(exc) == CANCELED

    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_transaction(TransactStatements=insert, ClientRequestToken=token)
    _assert_mismatch(exc)
    assert _item(dynamodb_client, table, pk + "-b") is None

    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_transaction(TransactStatements=guarded, ClientRequestToken=token)
    assert _code(exc) == CANCELED


def test_a_key_schema_cancellation_keeps_no_token(dynamodb_client, table):
    pk = uuid.uuid4().hex
    token = f"tok-{uuid.uuid4().hex}"
    send = dynamodb_client.transact_write_items

    with pytest.raises(ClientError) as exc:
        send(
            TransactItems=[{"Put": {"TableName": table, "Item": {"pk": {"N": "1"}}}}],
            ClientRequestToken=token,
        )
    assert _code(exc) == CANCELED
    reasons = exc.value.response["CancellationReasons"]
    assert [r["Code"] for r in reasons] == ["ValidationError"]

    send(TransactItems=_put(table, pk), ClientRequestToken=token)
    assert _item(dynamodb_client, table, pk) == {"pk": {"S": pk}, "v": {"S": "x"}}
