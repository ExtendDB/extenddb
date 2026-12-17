# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactWriteItems token replay and the two Return fields.

A ClientRequestToken replay is compared against the first request by
TransactItems, ReturnConsumedCapacity and ReturnItemCollectionMetrics. An
absent Return field is NONE. A replay that changes either field answers
IdempotentParameterMismatchException with the message

    Specified idempotent token was used with different request parameters
    within the idempotency window

On a table without a local secondary index, a replay with matching
fields answers 200 and reports the replay as a transactional read
(ReadCapacityUnits, no WriteCapacityUnits) when ReturnConsumedCapacity
asks for capacity, and carries no ItemCollectionMetrics. With
ReturnItemCollectionMetrics SIZE, a replay lists the same item
collections as the first request. An invalid enum value on the replay
is refused by validation before the token is compared.

The expected answers were measured against Amazon DynamoDB in us-east-1,
client retries off, on 2026-10-24 (17:31 UTC and 17:36 UTC), except as
follows. The answers and reads of
test_changed_items_with_the_same_return_field_is_a_mismatch were
measured on 2026-11-10, two sends for each parameter. Two other tests
read the changed key back and expect no item. The read in
test_changed_items_and_return_field_is_a_mismatch was measured on
2026-10-24. The read in test_changed_items_alone_is_a_mismatch was
measured on 2026-11-10, two sends. The answers and reads of
test_matching_replay_size_lists_the_item_collections were measured on
2026-12-17, two sends for each row. The tests run against both Amazon
DynamoDB and ExtendDB.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table, wait_for_deleted

MISMATCH = "IdempotentParameterMismatchException"
MISMATCH_MESSAGE = (
    "Specified idempotent token was used with different request parameters "
    "within the idempotency window"
)
RCC_ENUM_MESSAGE = (
    "1 validation error detected: Value '{value}' at 'returnConsumedCapacity' "
    "failed to satisfy constraint: Member must satisfy enum value set: "
    "[INDEXES, TOTAL, NONE]"
)
RICM_ENUM_MESSAGE = (
    "1 validation error detected: Value '{value}' at 'returnItemCollectionMetrics' "
    "failed to satisfy constraint: Member must satisfy enum value set: [SIZE, NONE]"
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


LSI_TABLE = {
    "attribute_definitions": [
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "S"},
        {"AttributeName": "lsi1sk", "AttributeType": "S"},
    ],
    "key_schema": [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ],
    "LocalSecondaryIndexes": [
        {
            "IndexName": "lsi1",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsi1sk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "KEYS_ONLY"},
        }
    ],
}


@pytest.fixture(scope="module")
def lsi_table(dynamodb_client):
    with scoped_table(dynamodb_client, **LSI_TABLE) as name:
        yield name


@pytest.fixture(scope="module")
def lsi_table2(dynamodb_client):
    with scoped_table(dynamodb_client, **LSI_TABLE) as name:
        yield name


def _items(table: str, pk: str) -> list[dict]:
    return [
        {
            "Update": {
                "TableName": table,
                "Key": {"pk": {"S": pk}},
                "UpdateExpression": "SET v = :v",
                "ExpressionAttributeValues": {":v": {"S": "x"}},
            }
        }
    ]


def _fresh() -> tuple[str, str]:
    """Return a new (pk, token) pair."""
    return uuid.uuid4().hex[:32], f"tok-{uuid.uuid4().hex}"


def _call(client, table: str, pk: str, token: str, **extra) -> dict:
    resp = client.transact_write_items(
        TransactItems=_items(table, pk), ClientRequestToken=token, **extra
    )
    resp.pop("ResponseMetadata", None)
    return resp


def _assert_mismatch(exc: pytest.ExceptionInfo) -> None:
    err = exc.value.response["Error"]
    assert err["Code"] == MISMATCH
    assert err["Message"] == MISMATCH_MESSAGE


# ---------------------------------------------------------------------------
# A changed Return field is a different request
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("first", "replay"),
    [
        pytest.param({}, {"ReturnConsumedCapacity": "TOTAL"}, id="none-then-rcc-total"),
        pytest.param(
            {}, {"ReturnItemCollectionMetrics": "SIZE"}, id="none-then-ricm-size"
        ),
        pytest.param({"ReturnConsumedCapacity": "TOTAL"}, {}, id="rcc-total-then-none"),
        pytest.param(
            {"ReturnConsumedCapacity": "TOTAL"},
            {"ReturnConsumedCapacity": "INDEXES"},
            id="rcc-total-then-indexes",
        ),
        pytest.param(
            {"ReturnConsumedCapacity": "INDEXES"},
            {"ReturnConsumedCapacity": "TOTAL"},
            id="rcc-indexes-then-total",
        ),
        pytest.param(
            {"ReturnItemCollectionMetrics": "SIZE"},
            {"ReturnItemCollectionMetrics": "NONE"},
            id="ricm-size-then-none",
        ),
        pytest.param(
            {},
            {"ReturnConsumedCapacity": "TOTAL", "ReturnItemCollectionMetrics": "SIZE"},
            id="none-then-both",
        ),
    ],
)
def test_changed_return_field_is_a_mismatch(dynamodb_client, table, first, replay):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token, **first)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk, token, **replay)
    _assert_mismatch(exc)


def test_changed_items_and_return_field_is_a_mismatch(dynamodb_client, table):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk + "-b", token, ReturnConsumedCapacity="TOTAL")
    _assert_mismatch(exc)
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": pk + "-b"}}, ConsistentRead=True
    )


def test_changed_items_alone_is_a_mismatch(dynamodb_client, table):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk + "-b", token)
    _assert_mismatch(exc)
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": pk + "-b"}}, ConsistentRead=True
    )


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({"ReturnConsumedCapacity": "TOTAL"}, id="rcc-total"),
        pytest.param({"ReturnItemCollectionMetrics": "SIZE"}, id="ricm-size"),
    ],
)
def test_changed_items_with_the_same_return_field_is_a_mismatch(
    dynamodb_client, table, fields
):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token, **fields)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk + "-b", token, **fields)
    _assert_mismatch(exc)
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": pk + "-b"}}, ConsistentRead=True
    )


# ---------------------------------------------------------------------------
# An absent Return field is NONE
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("first", "replay"),
    [
        pytest.param({}, {}, id="same-body"),
        pytest.param({}, {"ReturnConsumedCapacity": "NONE"}, id="none-then-rcc-none"),
        pytest.param(
            {}, {"ReturnItemCollectionMetrics": "NONE"}, id="none-then-ricm-none"
        ),
        pytest.param(
            {"ReturnConsumedCapacity": "NONE", "ReturnItemCollectionMetrics": "NONE"},
            {},
            id="both-none-then-absent",
        ),
    ],
)
def test_none_and_absent_replay(dynamodb_client, table, first, replay):
    pk, token = _fresh()
    assert _call(dynamodb_client, table, pk, token, **first) == {}
    assert _call(dynamodb_client, table, pk, token, **replay) == {}


# ---------------------------------------------------------------------------
# The matching replay's body
# ---------------------------------------------------------------------------


def test_matching_replay_total_reports_read_capacity(dynamodb_client, table):
    pk, token = _fresh()
    first = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="TOTAL")
    assert first["ConsumedCapacity"] == [
        {"TableName": table, "CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}
    ]
    replay = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="TOTAL")
    assert replay == {
        "ConsumedCapacity": [
            {"TableName": table, "CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}
        ]
    }


def test_matching_replay_indexes_reports_read_capacity(dynamodb_client, table):
    pk, token = _fresh()
    first = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="INDEXES")
    assert first["ConsumedCapacity"] == [
        {
            "TableName": table,
            "CapacityUnits": 2.0,
            "WriteCapacityUnits": 2.0,
            "Table": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0},
        }
    ]
    replay = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="INDEXES")
    assert replay == {
        "ConsumedCapacity": [
            {
                "TableName": table,
                "CapacityUnits": 2.0,
                "ReadCapacityUnits": 2.0,
                "Table": {"CapacityUnits": 2.0, "ReadCapacityUnits": 2.0},
            }
        ]
    }


def test_matching_replay_size_carries_no_metrics(dynamodb_client, table):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token, ReturnItemCollectionMetrics="SIZE")
    replay = _call(dynamodb_client, table, pk, token, ReturnItemCollectionMetrics="SIZE")
    assert replay == {}


# The table of each member kind, as a key of the `tables` map of the test.
TABLE_OF = {
    "lsi": "lsi",
    "lsi2": "lsi2",
    "put": "lsi",
    "delete": "lsi",
    "check": "lsi",
    "plain": "plain",
}


def _member(kind: str, tables: dict, pk: str) -> dict:
    """One member: "lsi" and "lsi2" an Update on lsi_table and on lsi_table2,
    "put" a Put and "delete" a Delete of a missing item on lsi_table, "check"
    a ConditionCheck on it, "plain" an Update on the table without a local
    secondary index."""
    if kind == "plain":
        return _items(tables["plain"], pk)[0]
    target = {"TableName": tables[TABLE_OF[kind]]}
    key = {"pk": {"S": pk}, "sk": {"S": "x"}}
    if kind == "check":
        condition = {"ConditionExpression": "attribute_not_exists(pk)"}
        return {"ConditionCheck": {**target, "Key": key, **condition}}
    if kind == "put":
        return {"Put": {**target, "Item": {**key, "lsi1sk": {"S": pk}, "n": {"N": "1"}}}}
    if kind == "delete":
        return {"Delete": {**target, "Key": key}}
    return {
        "Update": {
            **target,
            "Key": key,
            "UpdateExpression": "SET lsi1sk = :l ADD n :one",
            "ExpressionAttributeValues": {":l": {"S": pk}, ":one": {"N": "1"}},
        }
    }


REPLAY_READ = {"CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}


def _collection_key(entry: dict) -> str:
    return entry["ItemCollectionKey"]["pk"]["S"]


# Each row: the members, the positions of the members whose item collection
# both answers list, the other Return field, and the replay's
# ConsumedCapacity for lsi_table.
@pytest.mark.parametrize(
    ("members", "listed", "fields", "replay_capacity"),
    [
        pytest.param(["lsi"], [0], {}, None, id="one-collection"),
        pytest.param(["lsi", "lsi"], [0, 1], {}, None, id="two-collections"),
        pytest.param(["lsi", "plain"], [0], {}, None, id="and-a-table-without-an-lsi"),
        pytest.param(["plain", "lsi"], [1], {}, None, id="after-a-table-without-an-lsi"),
        pytest.param(["check", "lsi"], [1], {}, None, id="after-a-condition-check"),
        pytest.param(["lsi", "lsi2"], [0, 1], {}, None, id="two-tables-with-an-lsi"),
        pytest.param(["put", "delete"], [0, 1], {}, None, id="a-put-and-a-delete"),
        pytest.param(
            ["lsi"],
            [0],
            {"ReturnConsumedCapacity": "INDEXES"},
            {**REPLAY_READ, "Table": REPLAY_READ},
            id="with-rcc-indexes",
        ),
    ],
)
def test_matching_replay_size_lists_the_item_collections(
    dynamodb_client, table, lsi_table, lsi_table2, members, listed, fields, replay_capacity
):
    tables = {"plain": table, "lsi": lsi_table, "lsi2": lsi_table2}
    keys = [uuid.uuid4().hex[:32] for _ in members]
    request = {
        "TransactItems": [_member(m, tables, k) for m, k in zip(members, keys)],
        "ClientRequestToken": f"tok-{uuid.uuid4().hex}",
        "ReturnItemCollectionMetrics": "SIZE",
        **fields,
    }
    collections: dict[str, list] = {}
    for i in listed:
        collections.setdefault(tables[TABLE_OF[members[i]]], []).append(
            {"ItemCollectionKey": {"pk": {"S": keys[i]}}, "SizeEstimateRangeGB": [0.0, 1.0]}
        )
    first = dynamodb_client.transact_write_items(**request)
    replay = dynamodb_client.transact_write_items(**request)
    replay.pop("ResponseMetadata", None)
    # DynamoDB lists the collections of one table in an order that follows
    # the keys, not the request, and the same order in both answers
    # (measured 2026-12-17), so only the first answer is sorted.
    metrics = first["ItemCollectionMetrics"]
    assert {t: sorted(e, key=_collection_key) for t, e in metrics.items()} == {
        t: sorted(e, key=_collection_key) for t, e in collections.items()
    }
    expected = {"ItemCollectionMetrics": metrics}
    if replay_capacity:
        expected["ConsumedCapacity"] = [{"TableName": lsi_table, **replay_capacity}]
    assert replay == expected
    # The items after the replay. An Update member's `n` is 1, so the replay
    # did not apply it again. A Put member's `n` is 1 and a Delete member
    # leaves no item, which a second Put or Delete would leave too.
    for i in listed:
        item = dynamodb_client.get_item(
            TableName=tables[TABLE_OF[members[i]]],
            Key={"pk": {"S": keys[i]}, "sk": {"S": "x"}},
            ConsistentRead=True,
        ).get("Item", {})
        assert item.get("n") == (None if members[i] == "delete" else {"N": "1"})


# DynamoDB answers this replay with no ItemCollectionMetrics and writes
# nothing (measured 2026-12-17, twice). The test deletes a table, so it runs
# against ExtendDB only.
@pytest.mark.skipif(_is_real_dynamodb(), reason="deletes a table: ExtendDB only")
def test_replay_leaves_out_a_table_created_again_with_an_lsi(dynamodb_client):
    pk = uuid.uuid4().hex[:32]
    plain = {
        "attribute_definitions": LSI_TABLE["attribute_definitions"][:2],
        "key_schema": LSI_TABLE["key_schema"],
    }
    with scoped_table(dynamodb_client, **plain) as name:
        request = {
            "TransactItems": [_member("lsi", {"lsi": name}, pk)],
            "ClientRequestToken": f"tok-{uuid.uuid4().hex}",
            "ReturnItemCollectionMetrics": "SIZE",
        }
        first = dynamodb_client.transact_write_items(**request)
        assert first["ItemCollectionMetrics"] == {}
    wait_for_deleted(dynamodb_client, name)
    with scoped_table(dynamodb_client, TableName=name, **LSI_TABLE):
        replay = dynamodb_client.transact_write_items(**request)
        replay.pop("ResponseMetadata", None)
        assert replay == {}
        assert "Item" not in dynamodb_client.get_item(
            TableName=name,
            Key={"pk": {"S": pk}, "sk": {"S": "x"}},
            ConsistentRead=True,
        )


# ---------------------------------------------------------------------------
# Validation of the Return fields runs before the token is compared
# ---------------------------------------------------------------------------


def _raw(client, table: str, pk: str, token: str, **extra) -> ClientError:
    with pytest.raises(ClientError) as exc:
        client.transact_write_items(
            TransactItems=_items(table, pk), ClientRequestToken=token, **extra
        )
    return exc.value


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        pytest.param("ReturnConsumedCapacity", "total", RCC_ENUM_MESSAGE, id="rcc-lowercase"),
        pytest.param("ReturnConsumedCapacity", "BOGUS", RCC_ENUM_MESSAGE, id="rcc-bogus"),
        pytest.param(
            "ReturnItemCollectionMetrics", "BOGUS", RICM_ENUM_MESSAGE, id="ricm-bogus"
        ),
    ],
)
def test_invalid_return_value_on_replay_is_a_validation_error(
    dynamodb_client, dynamodb_client_no_validation, table, field, value, message
):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    err = _raw(dynamodb_client_no_validation, table, pk, token, **{field: value})
    assert err.response["Error"]["Code"] == "ValidationException"
    assert err.response["Error"]["Message"] == message.format(value=value)


def test_invalid_return_value_wins_over_changed_items(
    dynamodb_client, dynamodb_client_no_validation, table
):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    err = _raw(
        dynamodb_client_no_validation,
        table,
        pk + "-b",
        token,
        ReturnConsumedCapacity="BOGUS",
    )
    assert err.response["Error"]["Code"] == "ValidationException"
    assert err.response["Error"]["Message"] == RCC_ENUM_MESSAGE.format(value="BOGUS")


def test_invalid_return_value_without_token(dynamodb_client_no_validation, table):
    pk = uuid.uuid4().hex[:32]
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.transact_write_items(
            TransactItems=_items(table, pk), ReturnConsumedCapacity="total"
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == RCC_ENUM_MESSAGE.format(value="total")
