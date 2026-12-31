# SPDX-License-Identifier: Apache-2.0
"""Reads, deletes and condition checks of a key value that holds U+0000.

The table holds no item under such a key, so DynamoDB answers each request as
for a missing item. Measured in us-east-1 on 2026-12-24, each request twice
with the same answer: GetItem returns no item, Query an empty page, DeleteItem
deletes nothing, a condition sees no item, and BatchGetItem, BatchWriteItem,
TransactGetItems and TransactWriteItems do the same per member.

These requests write nothing, so the PostgreSQL backend, whose key columns
cannot hold the character, answers them as the other backends do.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, configured_backend, scoped_table, wait_for_gsi_items

NUL = "\u0000"
CONTROL = {
    "pk": {"S": "p"},
    "sk": {"S": "b"},
    "g": {"S": "g"},
    "l": {"S": "b"},
    "v": {"S": "1"},
}
CONTROL_KEY = {"pk": CONTROL["pk"], "sk": CONTROL["sk"]}
NUL_KEYS = [
    pytest.param({"pk": {"S": f"p{NUL}"}, "sk": {"S": "b"}}, id="partition"),
    pytest.param({"pk": {"S": "p"}, "sk": {"S": f"b{NUL}"}}, id="sort"),
    pytest.param({"pk": {"S": NUL}, "sk": {"S": NUL}}, id="both"),
]
EXISTS = {"ConditionExpression": "attribute_exists(pk)"}
NOT_EXISTS = {"ConditionExpression": "attribute_not_exists(pk)"}
CCF = "The conditional request failed"
CANCELLED = (
    "Transaction cancelled, please refer cancellation reasons for specific reasons "
    "[ConditionalCheckFailed]"
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": n, "AttributeType": "S"} for n in ("pk", "sk", "g", "l")
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        LocalSecondaryIndexes=[
            {
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as name:
        dynamodb_client.put_item(TableName=name, Item=CONTROL)
        yield name


def _control_is_unchanged(client, table):
    got = client.get_item(TableName=table, Key=CONTROL_KEY, ConsistentRead=True)
    assert got["Item"] == CONTROL


@pytest.mark.parametrize("key", NUL_KEYS)
def test_get_item_finds_no_item(dynamodb_client, table, key):
    resp = dynamodb_client.get_item(TableName=table, Key=key, ReturnConsumedCapacity="TOTAL")
    assert "Item" not in resp
    assert resp["ConsumedCapacity"] == {"TableName": table, "CapacityUnits": 0.5}
    resp = dynamodb_client.get_item(
        TableName=table, Key=key, ConsistentRead=True, ReturnConsumedCapacity="TOTAL"
    )
    assert "Item" not in resp
    assert resp["ConsumedCapacity"] == {"TableName": table, "CapacityUnits": 1.0}


QUERIES = [
    pytest.param("pk = :p", {":p": f"p{NUL}"}, {}, id="partition"),
    pytest.param("pk = :p AND sk = :s", {":p": "p", ":s": f"b{NUL}"}, {}, id="sort-equal"),
    pytest.param(
        "pk = :p AND begins_with(sk, :s)", {":p": "p", ":s": f"b{NUL}"}, {}, id="sort-prefix"
    ),
    pytest.param("g = :p", {":p": f"g{NUL}"}, {"IndexName": "gsi1"}, id="gsi"),
    pytest.param(
        "pk = :p AND l = :s", {":p": "p", ":s": f"b{NUL}"}, {"IndexName": "lsi1"}, id="lsi"
    ),
]


@pytest.mark.parametrize("expr,values,extra", QUERIES)
def test_query_matches_no_item(dynamodb_client, table, expr, values, extra):
    request = dict(
        TableName=table,
        KeyConditionExpression=expr,
        ExpressionAttributeValues={k: {"S": v} for k, v in values.items()},
        **extra,
    )
    resp = dynamodb_client.query(**request)
    assert (resp["Items"], resp["Count"], resp["ScannedCount"]) == ([], 0, 0)
    assert "LastEvaluatedKey" not in resp
    resp = dynamodb_client.query(Select="COUNT", **request)
    assert (resp["Count"], resp["ScannedCount"]) == (0, 0)


def test_query_of_a_partition_reports_its_capacity(dynamodb_client, table):
    resp = dynamodb_client.query(
        TableName=table,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": f"p{NUL}"}},
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["Items"] == []
    assert resp["ConsumedCapacity"] == {"TableName": table, "CapacityUnits": 0.5}


@pytest.mark.parametrize("key", NUL_KEYS)
def test_delete_item_deletes_nothing(dynamodb_client, table, key):
    resp = dynamodb_client.delete_item(
        TableName=table, Key=key, ReturnValues="ALL_OLD", ReturnConsumedCapacity="TOTAL"
    )
    assert "Attributes" not in resp
    assert resp["ConsumedCapacity"] == {"TableName": table, "CapacityUnits": 1.0}
    resp = dynamodb_client.delete_item(TableName=table, Key=key, **NOT_EXISTS)
    assert "Attributes" not in resp
    for extra in ({}, {"ReturnValuesOnConditionCheckFailure": "ALL_OLD"}):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.delete_item(TableName=table, Key=key, **EXISTS, **extra)
        err = exc.value.response
        assert (err["Error"]["Code"], err["Error"]["Message"]) == (
            "ConditionalCheckFailedException",
            CCF,
        )
        assert "Item" not in err
    _control_is_unchanged(dynamodb_client, table)


@pytest.mark.parametrize("key", NUL_KEYS)
def test_batch_requests_find_no_item(dynamodb_client, table, key):
    resp = dynamodb_client.batch_get_item(
        RequestItems={table: {"Keys": [key, CONTROL_KEY]}}, ReturnConsumedCapacity="TOTAL"
    )
    assert resp["Responses"] == {table: [CONTROL]}
    assert resp["UnprocessedKeys"] == {}
    assert resp["ConsumedCapacity"] == [{"TableName": table, "CapacityUnits": 1.0}]
    resp = dynamodb_client.batch_write_item(
        RequestItems={table: [{"DeleteRequest": {"Key": key}}]}
    )
    assert resp["UnprocessedItems"] == {}
    _control_is_unchanged(dynamodb_client, table)


@pytest.mark.parametrize("key", NUL_KEYS)
def test_transact_get_items_finds_no_item(dynamodb_client, table, key):
    resp = dynamodb_client.transact_get_items(
        TransactItems=[
            {"Get": {"TableName": table, "Key": key}},
            {"Get": {"TableName": table, "Key": CONTROL_KEY}},
        ]
    )
    assert resp["Responses"] == [{}, {"Item": CONTROL}]


def _cancelled(client, items):
    with pytest.raises(ClientError) as exc:
        client.transact_write_items(TransactItems=items)
    err = exc.value.response
    assert (err["Error"]["Code"], err["Error"]["Message"]) == (
        "TransactionCanceledException",
        CANCELLED,
    )
    return err["CancellationReasons"]


@pytest.mark.parametrize("key", NUL_KEYS)
def test_transact_write_items_sees_no_item(dynamodb_client, table, key):
    dynamodb_client.transact_write_items(
        TransactItems=[{"Delete": {"TableName": table, "Key": key}}]
    )
    dynamodb_client.transact_write_items(
        TransactItems=[
            {"Delete": {"TableName": table, "Key": key}},
            {"ConditionCheck": {"TableName": table, "Key": CONTROL_KEY, **EXISTS}},
        ]
    )
    reasons = _cancelled(
        dynamodb_client,
        [{"ConditionCheck": {"TableName": table, "Key": key, **EXISTS}}],
    )
    assert reasons == [{"Code": "ConditionalCheckFailed", "Message": CCF}]
    reasons = _cancelled(
        dynamodb_client,
        [
            {
                "Delete": {
                    "TableName": table,
                    "Key": key,
                    "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
                    **EXISTS,
                }
            }
        ],
    )
    assert reasons == [{"Code": "ConditionalCheckFailed", "Message": CCF}]
    _control_is_unchanged(dynamodb_client, table)
    dynamodb_client.transact_write_items(
        TransactItems=[
            {"ConditionCheck": {"TableName": table, "Key": key, **NOT_EXISTS}},
            {
                "Update": {
                    "TableName": table,
                    "Key": CONTROL_KEY,
                    "UpdateExpression": "SET w = :w",
                    "ExpressionAttributeValues": {":w": {"S": "2"}},
                }
            },
        ]
    )
    got = dynamodb_client.get_item(TableName=table, Key=CONTROL_KEY, ConsistentRead=True)
    assert got["Item"]["w"] == {"S": "2"}
    dynamodb_client.update_item(
        TableName=table, Key=CONTROL_KEY, UpdateExpression="REMOVE w"
    )


@pytest.fixture(scope="module")
def multi_key_table(dynamodb_client):
    """A GSI keyed on two HASH and two RANGE attributes, holding one item."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": n, "AttributeType": "S"} for n in ("pk", "g", "g2", "r1", "r2")
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gmk",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "g2", "KeyType": "HASH"},
                    {"AttributeName": "r1", "KeyType": "RANGE"},
                    {"AttributeName": "r2", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as name:
        item = {n: {"S": v} for n, v in zip(("pk", "g", "g2", "r1", "r2"), "xabcd")}
        dynamodb_client.put_item(TableName=name, Item=item)
        yield name


MULTI_KEY_QUERIES = [
    pytest.param("g = :a AND g2 = :b", {":b": f"b{NUL}"}, id="second-hash"),
    pytest.param("g = :a AND g2 = :b AND r1 = :c", {":c": f"c{NUL}"}, id="first-range"),
    pytest.param(
        "g = :a AND g2 = :b AND r1 = :c AND r2 >= :d", {":c": f"c{NUL}"}, id="first-range-equal"
    ),
    pytest.param(
        "g = :a AND g2 = :b AND r1 = :c AND r2 = :d", {":d": f"d{NUL}"}, id="last-range-equal"
    ),
    pytest.param(
        "g = :a AND g2 = :b AND r1 = :c AND begins_with(r2, :d)",
        {":d": f"d{NUL}"},
        id="last-range-prefix",
    ),
]


# The MongoDB and Cassandra backends refuse a key condition on a RANGE
# attribute after the first, as tests/test_gsi_multi_range_query.py pins.
FIRST_RANGE_ONLY_BACKENDS = ("mongodb", "cassandra")
FIRST_RANGE_ONLY_MARK = (
    "Key condition on r2: the {} backend applies a key condition to the first RANGE "
    "attribute of a multi-attribute index only"
)


@pytest.mark.parametrize("expr,nul_values", MULTI_KEY_QUERIES)
def test_query_of_a_multi_attribute_key_matches_no_item(
    dynamodb_client, multi_key_table, expr, nul_values
):
    values = {":a": "a", ":b": "b", ":c": "c", ":d": "d"}
    values = {k: v for k, v in values.items() if k in expr}

    def query():
        return dynamodb_client.query(
            TableName=multi_key_table,
            IndexName="gmk",
            KeyConditionExpression=expr,
            ExpressionAttributeValues={k: {"S": v} for k, v in values.items()},
        )

    backend = None if _is_real_dynamodb() else configured_backend()
    if backend in FIRST_RANGE_ONLY_BACKENDS and "r2" in expr:
        with pytest.raises(ClientError) as refused:
            query()
        error = refused.value.response["Error"]
        name = {"mongodb": "MongoDB", "cassandra": "Cassandra"}[backend]
        assert (error["Code"], error["Message"]) == (
            "ValidationException",
            FIRST_RANGE_ONLY_MARK.format(name),
        )
        return
    assert len(wait_for_gsi_items(lambda: query()["Items"], 1)) == 1, "the control finds the item"
    values.update(nul_values)
    resp = query()
    assert (resp["Items"], resp["Count"], resp["ScannedCount"]) == ([], 0, 0)


SELECT = 'SELECT * FROM "{t}" WHERE pk = ? AND sk = ?'
DELETE = 'DELETE FROM "{t}" WHERE pk = ? AND sk = ?'


def _params(key):
    return [key["pk"], key["sk"]]


@pytest.mark.parametrize("key", NUL_KEYS)
def test_partiql_finds_no_item(dynamodb_client, table, key):
    resp = dynamodb_client.execute_statement(
        Statement=SELECT.format(t=table), Parameters=_params(key)
    )
    assert resp["Items"] == []
    resp = dynamodb_client.execute_statement(
        Statement=f'SELECT * FROM "{table}" WHERE pk = ?', Parameters=[key["pk"]]
    )
    if key["pk"] != CONTROL["pk"]:
        assert resp["Items"] == []
    for statement in (DELETE, DELETE + " RETURNING ALL OLD *"):
        resp = dynamodb_client.execute_statement(
            Statement=statement.format(t=table), Parameters=_params(key)
        )
        assert resp["Items"] == []
    resp = dynamodb_client.batch_execute_statement(
        Statements=[
            {"Statement": SELECT.format(t=table), "Parameters": _params(key)},
            {"Statement": SELECT.format(t=table), "Parameters": _params(CONTROL_KEY)},
        ]
    )
    assert resp["Responses"] == [{"TableName": table}, {"TableName": table, "Item": CONTROL}]
    resp = dynamodb_client.batch_execute_statement(
        Statements=[{"Statement": DELETE.format(t=table), "Parameters": _params(key)}]
    )
    assert resp["Responses"] == [{"TableName": table}]
    resp = dynamodb_client.execute_transaction(
        TransactStatements=[
            {"Statement": SELECT.format(t=table), "Parameters": _params(key)},
            {"Statement": SELECT.format(t=table), "Parameters": _params(CONTROL_KEY)},
        ]
    )
    assert resp["Responses"] == [{}, {"Item": CONTROL}]
    resp = dynamodb_client.execute_transaction(
        TransactStatements=[{"Statement": DELETE.format(t=table), "Parameters": _params(key)}]
    )
    assert resp["Responses"] == []
    _control_is_unchanged(dynamodb_client, table)
