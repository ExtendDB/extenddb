# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A Query of a secondary index that names an attribute the index does not
project.

Measured in us-east-1 on 2026-12-28, each request twice, on a table of this
shape: a GSI refuses such a projection, naming the attributes in written
order; an LSI reads each entry's item from the table, serves the projection
from it and charges the read on the `Table` arm, each item rounded up to 4 KB
on its own, and one block for a read that returns no entry.
"""

import pytest

from conftest import refused, scoped_table

SIZES = {"0": 1024, "1": 5120, "2": 9216}


def _size(item):
    return sum(len(k) + len(v["S"]) for k, v in item.items())


def _item(i, target):
    item = {
        "pk": {"S": "p9"}, "sk": {"S": i}, "l": {"S": i}, "g": {"S": "g1"},
        "a": {"S": "a" + i}, "small": {"S": "s"}, "c": {"S": "cv" + i}, "d": {"S": ""},
    }
    item["d"]["S"] = "x" * (target - _size(item))
    return item


@pytest.fixture(scope="module")
def table(dynamodb_client):
    s = lambda n: {"AttributeName": n, "AttributeType": "S"}
    h = lambda n: {"AttributeName": n, "KeyType": "HASH"}
    r = lambda n: {"AttributeName": n, "KeyType": "RANGE"}
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[s("pk"), s("sk"), s("g"), s("l")],
        key_schema=[h("pk"), r("sk")],
        GlobalSecondaryIndexes=[
            {"IndexName": "gkx", "KeySchema": [h("g")], "Projection": {"ProjectionType": "KEYS_ONLY"}},
            {"IndexName": "gix", "KeySchema": [h("g")],
             "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}},
        ],
        LocalSecondaryIndexes=[
            {"IndexName": "lkx", "KeySchema": [h("pk"), r("l")], "Projection": {"ProjectionType": "KEYS_ONLY"}},
            {"IndexName": "lix", "KeySchema": [h("pk"), r("l")],
             "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}},
        ],
    ) as name:
        for i, target in SIZES.items():
            dynamodb_client.put_item(TableName=name, Item=_item(i, target))
        yield name


def _gsi(table, **kw):
    q = {"TableName": table, "IndexName": "gix", "KeyConditionExpression": "g = :g",
         "ExpressionAttributeValues": {":g": {"S": "g1"}}}
    q.update(kw)
    return q


def _lsi(table, index="lkx", p="p9", **kw):
    q = {"TableName": table, "IndexName": index, "KeyConditionExpression": "pk = :p",
         "ExpressionAttributeValues": {":p": {"S": p}}, "ReturnConsumedCapacity": "INDEXES",
         "ConsistentRead": True}
    q.update(kw)
    return q


def _refusal(index, attrs):
    return ("One or more parameter values were invalid: Global secondary index "
            f"{index} does not project [{attrs}]")


@pytest.mark.parametrize(
    "kw, index, attrs",
    [
        ({"ProjectionExpression": "pk, c"}, "gix", "c"),
        ({"ProjectionExpression": "d, c, small"}, "gix", "d, c, small"),
        ({"ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": "c"}}, "gix", "c"),
        ({"ProjectionExpression": "c[0], a.x"}, "gix", "c"),
        ({"IndexName": "gkx", "ProjectionExpression": "a"}, "gkx", "a"),
        ({"Select": "SPECIFIC_ATTRIBUTES", "ProjectionExpression": "c"}, "gix", "c"),
    ],
)
def test_a_gsi_refuses_an_unprojected_attribute(dynamodb_client, table, kw, index, attrs):
    message = refused(lambda: dynamodb_client.query(**_gsi(table, **kw)))
    assert message == _refusal(index, attrs)


def test_a_gsi_refuses_an_unprojected_attributes_to_get(dynamodb_client, table):
    message = refused(lambda: dynamodb_client.query(
        TableName=table, IndexName="gix",
        KeyConditions={"g": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "g1"}]}},
        AttributesToGet=["d", "c"],
    ))
    assert message == _refusal("gix", "d, c")


def test_an_invalid_start_key_is_reported_first(dynamodb_client, table):
    message = refused(lambda: dynamodb_client.query(**_gsi(
        table, ProjectionExpression="c", ExclusiveStartKey={"pk": {"S": "p9"}, "sk": {"S": "0"}})))
    assert message == "The provided starting key is invalid"


def _arms(resp, index):
    cc = resp["ConsumedCapacity"]
    return (cc["CapacityUnits"], cc["Table"]["CapacityUnits"],
            cc["LocalSecondaryIndexes"][index]["CapacityUnits"])


@pytest.mark.parametrize(
    "kw, count, arms",
    [
        ({"ProjectionExpression": "small"}, 3, (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "small", "ConsistentRead": False}, 3, (3.5, 3.0, 0.5)),
        ({"Select": "ALL_ATTRIBUTES"}, 3, (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "nope"}, 3, (7.0, 6.0, 1.0)),
        ({"index": "lix", "ProjectionExpression": "a, small"}, 3, (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "small", "p": "missing"}, 0, (2.0, 1.0, 1.0)),
        ({"ProjectionExpression": "small", "p": "missing", "ConsistentRead": False}, 0, (1.0, 0.5, 0.5)),
        ({"ProjectionExpression": "sk"}, 3, (1.0, 0.0, 1.0)),
        ({"index": "lix", "ProjectionExpression": "a"}, 3, (1.0, 0.0, 1.0)),
    ],
)
def test_an_lsi_reads_the_table_item(dynamodb_client, table, kw, count, arms):
    kw = dict(kw)
    index = kw.pop("index", "lkx")
    p = kw.pop("p", "p9")
    resp = dynamodb_client.query(**_lsi(table, index=index, p=p, **kw))
    assert resp["Count"] == count
    assert _arms(resp, index) == arms


def test_the_lsi_items_and_page_come_from_the_table(dynamodb_client, table):
    resp = dynamodb_client.query(**_lsi(table, ProjectionExpression="small, sk", Limit=2))
    assert resp["Items"] == [{"small": {"S": "s"}, "sk": {"S": "0"}},
                             {"small": {"S": "s"}, "sk": {"S": "1"}}]
    assert resp["LastEvaluatedKey"] == {"pk": {"S": "p9"}, "sk": {"S": "1"}, "l": {"S": "1"}}
    assert _arms(resp, "lkx") == (4.0, 3.0, 1.0)
    whole = dynamodb_client.query(**_lsi(table, Select="ALL_ATTRIBUTES", Limit=1))
    assert whole["Items"] == [_item("0", 1024)]
    total = dynamodb_client.query(**_lsi(table, ProjectionExpression="d",
                                         ReturnConsumedCapacity="TOTAL"))
    assert total["ConsumedCapacity"] == {"TableName": table, "CapacityUnits": 7.0}
