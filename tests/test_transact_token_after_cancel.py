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
client retries off, on 2026-12-29 (the ExecuteTransaction cancelled by nesting
on 2026-12-31), two sends of each sequence. The tests run
against both Amazon DynamoDB and ExtendDB. They use the suite's client, which
retries; every send is idempotent under its token, so a retry changes no answer.
"""

from __future__ import annotations

import os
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

# The MongoDB layer applies no item-size limit on updates, so an update the
# service cancels for its size commits there (see test_item_size_at_limit.py).
sized_updates_only = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_BACKEND", "") == "mongodb",
    reason="UpdateItem is unbounded on MongoDB; see docs/differences-from-dynamodb.md",
)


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


def _cancelled_by(client, items, token, **extra):
    with pytest.raises(ClientError) as exc:
        client.transact_write_items(
            TransactItems=items, ClientRequestToken=token, **extra
        )
    return exc


def _nest(depth: int) -> dict:
    value = {"S": "leaf"}
    for _ in range(depth):
        value = {"M": {"a": value}}
    return value


def _seed(client, table: str, **attrs) -> str:
    pk = uuid.uuid4().hex
    item = {"pk": {"S": pk}, "v": {"S": "one"}}
    item.update(attrs)
    client.put_item(TableName=table, Item=item)
    return pk


def _update(table: str, pk: str, expression: str, values: dict) -> list[dict]:
    return [
        {
            "Update": {
                "TableName": table,
                "Key": {"pk": {"S": pk}},
                "UpdateExpression": expression,
                "ExpressionAttributeValues": values,
            }
        }
    ]


def _keeps_token(client, table: str, token: str) -> None:
    """The cancelled send keeps its token: other items answer the mismatch."""
    other = uuid.uuid4().hex
    with pytest.raises(ClientError) as exc:
        client.transact_write_items(
            TransactItems=_put(table, other), ClientRequestToken=token
        )
    _assert_mismatch(exc)
    assert _item(client, table, other) is None


def _keeps_no_token(client, table: str, token: str) -> None:
    """The cancelled send keeps no token: other items commit."""
    other = uuid.uuid4().hex
    client.transact_write_items(TransactItems=_put(table, other), ClientRequestToken=token)
    assert _item(client, table, other) is not None


def test_a_cancelled_send_whose_storage_write_fails_validation_keeps_its_token(
    dynamodb_client, table
):
    # ADD of a number to a string cancels with a ValidationError reason.
    pk = _seed(dynamodb_client, table)
    token = f"tok-{uuid.uuid4().hex}"
    exc = _cancelled_by(
        dynamodb_client, _update(table, pk, "ADD v :n", {":n": {"N": "1"}}), token
    )
    assert _code(exc) == CANCELED
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == [
        "ValidationError"
    ]
    _keeps_token(dynamodb_client, table, token)


@sized_updates_only
def test_an_update_past_the_size_limit_through_a_stored_attribute_keeps_its_token(
    dynamodb_client, table
):
    big = _seed(dynamodb_client, table, big={"S": "x" * (300 * 1024)})
    token = f"tok-{uuid.uuid4().hex}"
    exc = _cancelled_by(
        dynamodb_client,
        _update(table, big, "SET w = :n", {":n": {"S": "y" * (150 * 1024)}}),
        token,
    )
    assert _code(exc) == CANCELED
    _keeps_token(dynamodb_client, table, token)


def test_a_cancellation_by_nesting_keeps_its_token(dynamodb_client, table):
    pk = _seed(dynamodb_client, table)
    token = f"tok-{uuid.uuid4().hex}"
    exc = _cancelled_by(
        dynamodb_client, _update(table, pk, "SET d = :n", {":n": _nest(32)}), token
    )
    assert _code(exc) == CANCELED
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == [
        "ValidationError"
    ]
    _keeps_token(dynamodb_client, table, token)


def test_an_execute_transaction_cancelled_by_nesting_keeps_its_token(
    dynamodb_client, table
):
    pk = _seed(dynamodb_client, table)
    token = f"tok-{uuid.uuid4().hex}"
    deep = [
        {
            "Statement": f'UPDATE "{table}" SET d = ? WHERE pk = \'{pk}\'',
            "Parameters": [_nest(32)],
        }
    ]
    for _ in range(2):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.execute_transaction(
                TransactStatements=deep, ClientRequestToken=token
            )
        assert _code(exc) == CANCELED
        assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == [
            "ValidationError"
        ]
    other = uuid.uuid4().hex
    insert = [{"Statement": f"INSERT INTO \"{table}\" VALUE {{'pk': '{other}', 'v': 'x'}}"}]
    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_transaction(
            TransactStatements=insert, ClientRequestToken=token
        )
    _assert_mismatch(exc)
    assert _item(dynamodb_client, table, other) is None


@sized_updates_only
def test_an_update_sized_past_the_limit_by_its_statement_keeps_no_token(
    dynamodb_client, table
):
    # The service refuses this call as a whole. The answer is a top-level
    # ValidationException there and a cancellation here (#937); either way the
    # token stays free.
    pk = _seed(dynamodb_client, table)
    token = f"tok-{uuid.uuid4().hex}"
    items = _put(table, uuid.uuid4().hex) + _update(
        table, pk, "SET big = :b", {":b": {"S": "x" * 410000}}
    )
    _cancelled_by(dynamodb_client, items, token)
    _keeps_no_token(dynamodb_client, table, token)


def test_a_failing_condition_check_beside_a_put_keeps_its_token(dynamodb_client, table):
    pk = _seed(dynamodb_client, table)
    token = f"tok-{uuid.uuid4().hex}"
    items = [
        {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"pk": {"S": pk}},
                "ConditionExpression": "v = :w",
                "ExpressionAttributeValues": {":w": {"S": "zzz"}},
            }
        }
    ] + _put(table, uuid.uuid4().hex)
    _cancelled_by(dynamodb_client, items, token)
    _keeps_token(dynamodb_client, table, token)


def test_a_resend_that_changes_a_return_option_is_a_mismatch(dynamodb_client, table):
    pk = _seed(dynamodb_client, table)
    guarded = _guarded_update(table, pk)
    asked = [
        {"Update": {**guarded[0]["Update"], "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}}
    ]
    for extra, resend in (
        ({}, {"ReturnItemCollectionMetrics": "SIZE"}),
        ({"ReturnConsumedCapacity": "INDEXES"}, {}),
    ):
        token = f"tok-{uuid.uuid4().hex}"
        _cancelled_by(dynamodb_client, guarded, token, **extra)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.transact_write_items(
                TransactItems=guarded, ClientRequestToken=token, **resend
            )
        _assert_mismatch(exc)
    token = f"tok-{uuid.uuid4().hex}"
    _cancelled_by(dynamodb_client, asked, token)
    with pytest.raises(ClientError) as exc:
        dynamodb_client.transact_write_items(
            TransactItems=guarded, ClientRequestToken=token
        )
    _assert_mismatch(exc)


def test_a_token_crosses_between_the_two_transaction_calls(dynamodb_client, table):
    pk = _seed(dynamodb_client, table)
    guarded = f"UPDATE \"{table}\" SET v = 'two' WHERE pk = '{pk}' AND v = 'zzz'"
    other_pk = uuid.uuid4().hex

    token = f"tok-{uuid.uuid4().hex}"
    _cancelled_by(dynamodb_client, _guarded_update(table, pk), token)
    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": guarded}], ClientRequestToken=token
        )
    _assert_mismatch(exc)

    token = f"tok-{uuid.uuid4().hex}"
    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": guarded}], ClientRequestToken=token
        )
    assert _code(exc) == CANCELED
    with pytest.raises(ClientError) as exc:
        dynamodb_client.transact_write_items(
            TransactItems=_put(table, other_pk), ClientRequestToken=token
        )
    _assert_mismatch(exc)
    assert _item(dynamodb_client, table, other_pk) is None


def test_a_cancellation_by_a_key_fault_or_a_key_update_keeps_no_token(
    dynamodb_client, table
):
    pk = _seed(dynamodb_client, table)
    token = f"tok-{uuid.uuid4().hex}"
    items = _guarded_update(table, pk) + [
        {"Put": {"TableName": table, "Item": {"pk": {"N": "1"}}}}
    ]
    exc = _cancelled_by(dynamodb_client, items, token)
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == [
        "None",
        "ValidationError",
    ]
    _keeps_no_token(dynamodb_client, table, token)

    token = f"tok-{uuid.uuid4().hex}"
    exc = _cancelled_by(
        dynamodb_client,
        _put(table, uuid.uuid4().hex) + _update(table, pk, "SET pk = :n", {":n": {"S": "q"}}),
        token,
    )
    assert _code(exc) == CANCELED
    _keeps_no_token(dynamodb_client, table, token)


@pytest.mark.parametrize(
    "make",
    [
        pytest.param(lambda h: f"a\\b{h}"[:36], id="backslash"),
        pytest.param(lambda h: f"nul\x00{h}"[:36], id="nul"),
    ],
)
def test_a_token_with_a_backslash_or_a_nul_keeps_its_cancelled_row(
    dynamodb_client, table, make
):
    pk = _seed(dynamodb_client, table)
    token = make(uuid.uuid4().hex)
    _cancelled_by(dynamodb_client, _guarded_update(table, pk), token)
    _keeps_token(dynamodb_client, table, token)
    exc = _cancelled_by(dynamodb_client, _guarded_update(table, pk), token)
    assert _code(exc) == CANCELED
