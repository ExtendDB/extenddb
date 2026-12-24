# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""ConsumedCapacity response shape.

Real DynamoDB returns only ``CapacityUnits`` (top-level and in the nested
``Table`` breakdown) for these single-item and batch operations at both TOTAL
and INDEXES granularity — it does NOT emit granular ``ReadCapacityUnits`` /
``WriteCapacityUnits`` sub-fields. Verified against real DynamoDB (us-east-1).
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError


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
