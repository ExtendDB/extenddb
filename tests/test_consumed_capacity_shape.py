# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""ConsumedCapacity response shape.

Real DynamoDB returns only ``CapacityUnits`` (top-level and in the nested
``Table`` breakdown) for these single-item and batch operations at both TOTAL
and INDEXES granularity — it does NOT emit granular ``ReadCapacityUnits`` /
``WriteCapacityUnits`` sub-fields. Verified against real DynamoDB (us-east-1).

``BILLED_ROWS`` holds the units a BatchWriteItem, TransactWriteItems or
ExecuteTransaction write is billed against the item the table stores,
measured on Amazon DynamoDB in us-east-1 on 17 and 18 Dec 2026, each request
twice with the same answer. A BatchWriteItem put is billed on the larger of
its item and the item it replaces, and a delete on the item it deletes. A
transaction member is billed twice the units of the larger of the item before
it and the item after it, a ConditionCheck on the item it checks. A delete of
a key with no item is billed 1 unit, or 2 in a transaction, whatever the size
of the key. On ``<v>`` the vector attribute counts 4 bytes per dimension, and
its rows need a backend with vector indexes and skip without one.
"""

from __future__ import annotations

import json
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from search_vectors_wire import create_vector_table, table_name
from test_vector_write_charge_search_schema import _by_table, _fill


@pytest.fixture()
def table(create_and_cleanup_table):
    return create_and_cleanup_table()["TableDescription"]["TableName"]


def _assert_only_capacity_units(cc: dict):
    assert "CapacityUnits" in cc, cc
    assert "ReadCapacityUnits" not in cc, cc
    assert "WriteCapacityUnits" not in cc, cc
    if "Table" in cc:
        tbl = cc["Table"]
        assert "CapacityUnits" in tbl, tbl
        assert "ReadCapacityUnits" not in tbl, tbl
        assert "WriteCapacityUnits" not in tbl, tbl


@pytest.mark.parametrize("granularity", ["TOTAL", "INDEXES"])
def test_get_item_consumed_capacity_shape(dynamodb_client, table, granularity):
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": "k1"}})
    resp = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": "k1"}}, ReturnConsumedCapacity=granularity
    )
    _assert_only_capacity_units(resp["ConsumedCapacity"])


@pytest.mark.parametrize("granularity", ["TOTAL", "INDEXES"])
def test_put_item_consumed_capacity_shape(dynamodb_client, table, granularity):
    resp = dynamodb_client.put_item(
        TableName=table, Item={"pk": {"S": "k2"}}, ReturnConsumedCapacity=granularity
    )
    _assert_only_capacity_units(resp["ConsumedCapacity"])


@pytest.mark.parametrize("granularity", ["TOTAL", "INDEXES"])
def test_delete_item_consumed_capacity_shape(dynamodb_client, table, granularity):
    resp = dynamodb_client.delete_item(
        TableName=table, Key={"pk": {"S": "kd"}}, ReturnConsumedCapacity=granularity
    )
    _assert_only_capacity_units(resp["ConsumedCapacity"])


# The units of a delete under a key of 1,511 characters, on a table with the
# GSI ``gsi`` on g that projects all attributes. Measured on Amazon DynamoDB in
# us-east-1 on 18 Dec 2026, each request twice with the same answer. A delete
# of a key that holds no item costs 1 unit. A delete of an item of 3,000 bytes
# costs 3 units on the table and 3 on the index.
# (id, bytes of the item stored first or None, operation,
# ReturnConsumedCapacity, other request members, ConsumedCapacity).
DELETE_ROWS = [
    ("deleteitem-missing-total", None, "DeleteItem", "TOTAL", {}, {"CapacityUnits": 1.0}),
    ("deleteitem-missing-indexes", None, "DeleteItem", "INDEXES", {},
     {"CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}),
    ("deleteitem-missing-condition", None, "DeleteItem", "TOTAL",
     {"ConditionExpression": "attribute_not_exists(pk)"}, {"CapacityUnits": 1.0}),
    ("deleteitem-missing-all-old", None, "DeleteItem", "INDEXES", {"ReturnValues": "ALL_OLD"},
     {"CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}),
    ("executestatement-missing-total", None, "ExecuteStatement", "TOTAL", {},
     {"CapacityUnits": 1.0}),
    ("executestatement-missing-indexes", None, "ExecuteStatement", "INDEXES", {},
     {"CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}),
    ("batchexecutestatement-missing-total", None, "BatchExecuteStatement", "TOTAL", {},
     {"CapacityUnits": 1.0}),
    ("batchexecutestatement-missing-indexes", None, "BatchExecuteStatement", "INDEXES", {},
     {"CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}),
    ("deleteitem-3000", 3000, "DeleteItem", "INDEXES", {},
     {"CapacityUnits": 6.0, "Table": {"CapacityUnits": 3.0},
      "GlobalSecondaryIndexes": {"gsi": {"CapacityUnits": 3.0}}}),
    ("executestatement-3000", 3000, "ExecuteStatement", "TOTAL", {}, {"CapacityUnits": 6.0}),
    ("batchexecutestatement-3000", 3000, "BatchExecuteStatement", "INDEXES", {},
     {"CapacityUnits": 6.0, "Table": {"CapacityUnits": 3.0},
      "GlobalSecondaryIndexes": {"gsi": {"CapacityUnits": 3.0}}}),
]


@pytest.fixture(scope="module")
def gsi_table(dynamodb_client):
    from conftest import scoped_table

    with scoped_table(
        dynamodb_client,
        [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "g", "AttributeType": "S"}],
        GlobalSecondaryIndexes=[{"IndexName": "gsi",
                                 "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                                 "Projection": {"ProjectionType": "ALL"}}],
    ) as name:
        yield name


@pytest.mark.parametrize(
    "case, stored, operation, granularity, members, expected",
    [pytest.param(*row, id=row[0]) for row in DELETE_ROWS],
)
def test_delete_billed_on_missing_or_stored_item(
    dynamodb_client, gsi_table, case, stored, operation, granularity, members, expected
):
    key = case.ljust(1511, "k")
    if stored is not None:
        pad = stored - len("pk" + key + "g" + "g1" + "d")
        dynamodb_client.put_item(TableName=gsi_table, Item={
            "pk": {"S": key}, "g": {"S": "g1"}, "d": {"S": "x" * pad}})
    statement = f"DELETE FROM \"{gsi_table}\" WHERE pk = '{key}'"
    if operation == "DeleteItem":
        resp = dynamodb_client.delete_item(TableName=gsi_table, Key={"pk": {"S": key}},
                                           ReturnConsumedCapacity=granularity, **members)
    elif operation == "ExecuteStatement":
        resp = dynamodb_client.execute_statement(Statement=statement,
                                                 ReturnConsumedCapacity=granularity)
    else:
        resp = dynamodb_client.batch_execute_statement(Statements=[{"Statement": statement}],
                                                       ReturnConsumedCapacity=granularity)
    capacity = {"TableName": gsi_table, **expected}
    assert resp["ConsumedCapacity"] == ([capacity] if operation == "BatchExecuteStatement"
                                        else capacity)


# A write whose condition fails answers no ConsumedCapacity under TOTAL, on an
# item of 3,000 bytes and on a key with no item, though it consumes write units
# (measured on Amazon DynamoDB in us-east-1 on 19 Dec 2026, each request
# twice). (id, an item of 3,000 bytes stored first, operation, request members)
FAILED_CONDITION_ROWS = [
    ("deleteitem-stored", True, "DeleteItem", {"ConditionExpression": "attribute_not_exists(pk)"}),
    ("deleteitem-missing", False, "DeleteItem", {"ConditionExpression": "attribute_exists(pk)"}),
    ("putitem-stored", True, "PutItem", {"ConditionExpression": "attribute_not_exists(pk)"}),
    ("putitem-missing", False, "PutItem", {"ConditionExpression": "attribute_exists(pk)"}),
    ("updateitem-stored", True, "UpdateItem",
     {"UpdateExpression": "REMOVE d", "ConditionExpression": "attribute_not_exists(pk)"}),
    ("updateitem-missing", False, "UpdateItem",
     {"UpdateExpression": "SET d = :v", "ExpressionAttributeValues": {":v": {"S": "x" * 1486}},
      "ConditionExpression": "attribute_exists(pk)"}),
]


@pytest.mark.parametrize(
    "case, stored, operation, members",
    [pytest.param(*row, id=row[0]) for row in FAILED_CONDITION_ROWS],
)
def test_failed_condition_answers_no_consumed_capacity(
    dynamodb_client, gsi_table, case, stored, operation, members
):
    key = case.ljust(1511, "k")
    item = {"pk": {"S": key}, "d": {"S": "x" * (3000 - len("pk" + key + "d"))}}
    if stored:
        dynamodb_client.put_item(TableName=gsi_table, Item=item)
    request = {"TableName": gsi_table, "ReturnConsumedCapacity": "TOTAL", **members}
    if operation == "PutItem":
        request["Item"] = {"pk": {"S": key}, "n": {"S": "1"}} if stored else item
    else:
        request["Key"] = {"pk": {"S": key}}
    send = {"DeleteItem": dynamodb_client.delete_item, "PutItem": dynamodb_client.put_item,
            "UpdateItem": dynamodb_client.update_item}[operation]
    with pytest.raises(ClientError) as failed:
        send(**request)
    answer = failed.value.response
    assert answer["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert answer["Error"] == {"Code": "ConditionalCheckFailedException",
                               "Message": "The conditional request failed"}
    assert "ConsumedCapacity" not in answer
    assert "Item" not in answer


@pytest.mark.parametrize("granularity", ["TOTAL", "INDEXES"])
def test_update_item_consumed_capacity_shape(dynamodb_client, table, granularity):
    resp = dynamodb_client.update_item(
        TableName=table,
        Key={"pk": {"S": "ku"}},
        UpdateExpression="SET #d = :v",
        ExpressionAttributeNames={"#d": "data"},
        ExpressionAttributeValues={":v": {"S": "x"}},
        ReturnConsumedCapacity=granularity,
    )
    _assert_only_capacity_units(resp["ConsumedCapacity"])


def test_batch_get_consumed_capacity_shape(dynamodb_client, table):
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": "b1"}})
    resp = dynamodb_client.batch_get_item(
        RequestItems={table: {"Keys": [{"pk": {"S": "b1"}}]}},
        ReturnConsumedCapacity="TOTAL",
    )
    _assert_only_capacity_units(resp["ConsumedCapacity"][0])


def test_batch_write_consumed_capacity_shape(dynamodb_client, table):
    resp = dynamodb_client.batch_write_item(
        RequestItems={table: [{"PutRequest": {"Item": {"pk": {"S": "bw1"}}}}]},
        ReturnConsumedCapacity="TOTAL",
    )
    _assert_only_capacity_units(resp["ConsumedCapacity"][0])


def _sized(key: str, size: int, **attrs: dict) -> dict:
    """An item of ``size`` bytes under the 11-character S key ``key``."""
    item = {"pk": {"S": key}, **attrs}
    used = 2 + 11 + sum(len(name) + len(value["S"]) for name, value in attrs.items())
    item["d"] = {"S": "f" * (size - used - 1)}
    return item


def _vector_item(key: str, pad: int) -> dict:
    """An item of ``37 + pad`` bytes at 4 bytes per dimension of the index on
    ``embedding``, and ``91 + pad`` bytes stored, under an 11-character key."""
    n38 = {"N": "12345678901234567890123456789012345678"}
    return {"pk": {"S": key}, "embedding": {"L": [n38, n38, n38]}, "pad": {"S": "p" * pad}}


def _units(table: str, units: float, transact: bool = False) -> dict:
    entry = {"TableName": table, "CapacityUnits": units}
    if transact:
        entry["WriteCapacityUnits"] = units
    return entry


def _indexed(
    table: str, units: float, table_units: float, gsi: float | None = None, transact: bool = False
) -> dict:
    entry = {"TableName": table, "CapacityUnits": units, "Table": {"CapacityUnits": table_units}}
    if transact:
        entry["WriteCapacityUnits"] = units
        entry["Table"]["WriteCapacityUnits"] = table_units
    if gsi is not None:
        entry["GlobalSecondaryIndexes"] = {"gsi": {"CapacityUnits": gsi}}
    return entry


SMALL_N = {"pk": {"N": "<new>"}, "d": {"S": "small"}}
SMALL_P = {"pk": {"S": "<p>"}, "d": {"S": "small"}}
G1 = {"g": {"S": "g1"}}
# An item billed 1,024 bytes on <v> and stored 1,078, and a key of 1,511 characters.
V1024 = [("<v>", _vector_item("<p>", 987))]
LONG_P = "<p>" + "x" * 1500

# (id, stored items as (table, item), operation, request, expected
# ConsumedCapacity). <h> has the key pk (S), <n> the key pk (N), <g> a GSI
# ``gsi`` on g (S) projecting all attributes, <v> a vector index on
# ``embedding`` (3 dimensions). <p> and <q> are 11-character keys and <k> and
# <new> numbers that no earlier request wrote.
BILLED_ROWS = [
    ("batch-delete-1536", [("<h>", _sized("<p>", 1536))], "batch_write_item",
     {"RequestItems": {"<h>": [{"DeleteRequest": {"Key": {"pk": {"S": "<p>"}}}}]},
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 2.0)]),
    ("batch-put-100-over-3000", [("<h>", _sized("<p>", 3000))], "batch_write_item",
     {"RequestItems": {"<h>": [{"PutRequest": {"Item": _sized("<p>", 100)}}]},
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 3.0)]),
    ("batch-indexes-two-tables",
     [("<h>", _sized("<p>", 4500)), ("<n>", {"pk": {"N": "<k>"}, "d": {"S": "x" * 2500}})],
     "batch_write_item",
     {"RequestItems": {
         "<h>": [{"PutRequest": {"Item": _sized("<q>", 1536)}},
                 {"DeleteRequest": {"Key": {"pk": {"S": "<p>"}}}}],
         "<n>": [{"DeleteRequest": {"Key": {"pk": {"N": "<k>"}}}},
                 {"PutRequest": {"Item": SMALL_N}}]},
      "ReturnConsumedCapacity": "INDEXES"},
     [_indexed("<h>", 7.0, 7.0), _indexed("<n>", 4.0, 4.0)]),
    ("batch-delete-missing-1511-key", [], "batch_write_item",
     {"RequestItems": {"<h>": [{"DeleteRequest": {"Key": {"pk": {"S": LONG_P}}}}]},
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 1.0)]),
    ("batch-gsi-delete-3000", [("<g>", _sized("<p>", 3000, **G1))], "batch_write_item",
     {"RequestItems": {"<g>": [{"DeleteRequest": {"Key": {"pk": {"S": "<p>"}}}}]},
      "ReturnConsumedCapacity": "INDEXES"},
     [_indexed("<g>", 6.0, 3.0, gsi=3.0)]),
    ("batch-gsi-put-100-over-3000", [("<g>", _sized("<p>", 3000, **G1))], "batch_write_item",
     {"RequestItems": {"<g>": [{"PutRequest": {"Item": _sized("<p>", 100, **G1)}}]},
      "ReturnConsumedCapacity": "INDEXES"},
     [_indexed("<g>", 6.0, 3.0, gsi=3.0)]),
    ("batch-vector-delete-1025", [("<v>", _vector_item("<p>", 988))], "batch_write_item",
     {"RequestItems": {"<v>": [{"DeleteRequest": {"Key": {"pk": {"S": "<p>"}}}}]},
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 2.0)]),
    ("batch-vector-delete-1024", V1024, "batch_write_item",
     {"RequestItems": {"<v>": [{"DeleteRequest": {"Key": {"pk": {"S": "<p>"}}}}]},
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 1.0)]),
    ("batch-vector-put-small-over-1024", V1024, "batch_write_item",
     {"RequestItems": {"<v>": [{"PutRequest": {"Item": SMALL_P}}]},
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 1.0)]),
    ("transact-conditioncheck-3000", [("<h>", _sized("<p>", 3000))], "transact_write_items",
     {"TransactItems": [
         {"ConditionCheck": {"TableName": "<h>", "Key": {"pk": {"S": "<p>"}},
                             "ConditionExpression": "attribute_exists(pk)"}},
         {"Put": {"TableName": "<n>", "Item": SMALL_N}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True), _units("<n>", 2.0, True)]),
    ("transact-conditioncheck-missing", [], "transact_write_items",
     {"TransactItems": [
         {"ConditionCheck": {"TableName": "<h>", "Key": {"pk": {"S": "<p>"}},
                             "ConditionExpression": "attribute_not_exists(pk)"}},
         {"Put": {"TableName": "<n>", "Item": SMALL_N}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 2.0, True), _units("<n>", 2.0, True)]),
    ("transact-gsi-conditioncheck-3000-indexes", [("<g>", _sized("<p>", 3000, **G1))],
     "transact_write_items",
     {"TransactItems": [
         {"ConditionCheck": {"TableName": "<g>", "Key": {"pk": {"S": "<p>"}},
                             "ConditionExpression": "attribute_exists(pk)"}},
         {"Put": {"TableName": "<n>", "Item": SMALL_N}}],
      "ReturnConsumedCapacity": "INDEXES"},
     [_indexed("<g>", 6.0, 6.0, transact=True), _indexed("<n>", 2.0, 2.0, transact=True)]),
    ("transact-put-1024-over-4100", [("<h>", _sized("<p>", 4100))], "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<h>", "Item": _sized("<p>", 1024)}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 10.0, True)]),
    ("transact-update-3000", [("<h>", _sized("<p>", 3000))], "transact_write_items",
     {"TransactItems": [{"Update": {
         "TableName": "<h>", "Key": {"pk": {"S": "<p>"}}, "UpdateExpression": "SET e = :v",
         "ExpressionAttributeValues": {":v": {"S": "small"}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True)]),
    ("transact-update-30-to-3000", [("<h>", _sized("<p>", 30))], "transact_write_items",
     {"TransactItems": [{"Update": {
         "TableName": "<h>", "Key": {"pk": {"S": "<p>"}}, "UpdateExpression": "SET d2 = :v",
         "ExpressionAttributeValues": {":v": {"S": "x" * 2968}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True)]),
    ("transact-update-creates-3000", [], "transact_write_items",
     {"TransactItems": [{"Update": {
         "TableName": "<h>", "Key": {"pk": {"S": "<p>"}}, "UpdateExpression": "SET d = :v",
         "ExpressionAttributeValues": {":v": {"S": "x" * 2986}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True)]),
    ("transact-delete-3000", [("<h>", _sized("<p>", 3000))], "transact_write_items",
     {"TransactItems": [{"Delete": {"TableName": "<h>", "Key": {"pk": {"S": "<p>"}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True)]),
    ("transact-delete-missing-1511-key", [], "transact_write_items",
     {"TransactItems": [{"Delete": {"TableName": "<h>", "Key": {"pk": {"S": LONG_P}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 2.0, True)]),
    ("transact-vector-put-1024-over-4100", [("<v>", _vector_item("<p>", 4063))],
     "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<v>", "Item": _vector_item("<p>", 987)}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 10.0, True)]),
    ("transact-vector-conditioncheck-1024", V1024, "transact_write_items",
     {"TransactItems": [
         {"ConditionCheck": {"TableName": "<v>", "Key": {"pk": {"S": "<p>"}},
                             "ConditionExpression": "attribute_exists(pk)"}},
         {"Put": {"TableName": "<n>", "Item": SMALL_N}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 2.0, True), _units("<n>", 2.0, True)]),
    ("transact-vector-delete-1024", V1024, "transact_write_items",
     {"TransactItems": [{"Delete": {"TableName": "<v>", "Key": {"pk": {"S": "<p>"}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 2.0, True)]),
    ("transact-vector-update-1024", V1024, "transact_write_items",
     {"TransactItems": [{"Update": {
         "TableName": "<v>", "Key": {"pk": {"S": "<p>"}}, "UpdateExpression": "SET #p = :p",
         "ExpressionAttributeNames": {"#p": "pad"},
         "ExpressionAttributeValues": {":p": {"S": "q" * 987}}}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 2.0, True)]),
    ("transact-vector-put-small-over-1024", V1024, "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<v>", "Item": SMALL_P}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<v>", 2.0, True)]),
    ("partiql-transaction-delete-3000", [("<h>", _sized("<p>", 3000))], "execute_transaction",
     {"TransactStatements": [{"Statement": "DELETE FROM \"<h>\" WHERE pk = '<p>'"}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True)]),
    ("partiql-transaction-exists-3000", [("<h>", _sized("<p>", 3000))], "execute_transaction",
     {"TransactStatements": [
         {"Statement": "EXISTS(SELECT * FROM \"<h>\" WHERE pk = '<p>' AND d IS NOT MISSING)"},
         {"Statement": "INSERT INTO \"<n>\" VALUE {'pk': <new>, 'd': 'small'}"}],
      "ReturnConsumedCapacity": "TOTAL"},
     [_units("<h>", 6.0, True), _units("<n>", 2.0, True)]),
]


@pytest.fixture(scope="module")
def billed_tables(dynamodb_client):
    """The tables <h>, <n> and <g> of ``BILLED_ROWS``."""
    gsi = [{"IndexName": "gsi", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}}]
    with scoped_table(dynamodb_client) as h, scoped_table(
        dynamodb_client,
        [{"AttributeName": "pk", "AttributeType": "N"}],
    ) as n, scoped_table(
        dynamodb_client,
        [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "g", "AttributeType": "S"}],
        GlobalSecondaryIndexes=gsi,
    ) as g:
        yield {"<h>": h, "<n>": n, "<g>": g}


@pytest.fixture(scope="module")
def billed_vector_table(dynamodb_client):
    """The table <v> of ``BILLED_ROWS``, deleted afterwards through the SDK client."""
    name = table_name()
    create_vector_table(name, {
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        "VectorIndexes": [{
            "IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3, "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
        }],
    })
    try:
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.mark.parametrize(
    "stored, operation, request_shape, expected",
    [pytest.param(*row[1:], id=row[0]) for row in BILLED_ROWS],
)
def test_write_billed_on_stored_item(
    dynamodb_client, billed_tables, request, stored, operation, request_shape, expected
):
    names = dict(billed_tables)
    if "<v>" in json.dumps([stored, request_shape]):
        names["<v>"] = request.getfixturevalue("billed_vector_table")
    names.update({
        "<p>": f"k{uuid.uuid4().hex[:10]}",
        "<q>": f"k{uuid.uuid4().hex[:10]}",
        "<k>": str(uuid.uuid4().int % 10**12),
        "<new>": str(uuid.uuid4().int % 10**12),
    })
    for table, item in stored:
        dynamodb_client.put_item(TableName=names[table], Item=_fill(item, names))
    resp = getattr(dynamodb_client, operation)(**_fill(request_shape, names))
    assert _by_table(resp["ConsumedCapacity"]) == _by_table(_fill(expected, names))
