# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A Scan of a secondary index that names an attribute the index does not
project.

Measured in us-east-1 on 2026-12-28, each request twice, on a table of this
shape: a GSI refuses such a projection, naming the attributes in written
order, ahead of the ExclusiveStartKey checks; an LSI reads each entry's item
from the table, serves the projection and the filter from it and charges the
read on the `Table` arm, each item rounded up to 4 KB on its own. The service
charges at least a unit for each storage partition a Scan reads, so the
capacity is compared on `Limit` 3 pages, which end inside the partition of
the three items.
"""

import pytest

from conftest import refused, scoped_table, wait_for_gsi_items

SIZES = {"0": 1024, "1": 5120, "2": 9216}
LAST = {"pk": {"S": "p9"}, "sk": {"S": "2"}, "l": {"S": "2"}}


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
    keys_only = {"ProjectionType": "KEYS_ONLY"}
    include_a = {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[s("pk"), s("sk"), s("g"), s("l"), s("le")],
        key_schema=[h("pk"), r("sk")],
        GlobalSecondaryIndexes=[
            {"IndexName": "gkx", "KeySchema": [h("g")], "Projection": keys_only},
            {"IndexName": "gix", "KeySchema": [h("g")], "Projection": include_a},
        ],
        LocalSecondaryIndexes=[
            {"IndexName": "lkx", "KeySchema": [h("pk"), r("l")], "Projection": keys_only},
            {"IndexName": "lix", "KeySchema": [h("pk"), r("l")], "Projection": include_a},
            {"IndexName": "lex", "KeySchema": [h("pk"), r("le")], "Projection": keys_only},
        ],
    ) as name:
        for i, target in SIZES.items():
            dynamodb_client.put_item(TableName=name, Item=_item(i, target))
        yield name


def _scan(table, index, **kw):
    q = {"TableName": table, "IndexName": index}
    q.update(kw)
    return q


def _refusal(index, attrs):
    return ("One or more parameter values were invalid: Global secondary index "
            f"{index} does not project [{attrs}]")


START = {"pk": {"S": "p9"}, "sk": {"S": "0"}, "g": {"S": "g1"}}


@pytest.mark.parametrize(
    "kw, index, attrs",
    [
        ({"ProjectionExpression": "pk, c"}, "gix", "c"),
        ({"ProjectionExpression": "d, c, small"}, "gix", "d, c, small"),
        ({"ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": "c"}}, "gix", "c"),
        ({"ProjectionExpression": "c.x, a"}, "gix", "c"),
        ({"ProjectionExpression": "a"}, "gkx", "a"),
        ({"AttributesToGet": ["d", "c"]}, "gix", "d, c"),
        ({"Select": "SPECIFIC_ATTRIBUTES", "ProjectionExpression": "c"}, "gix", "c"),
        ({"ProjectionExpression": "c", "Segment": 1, "TotalSegments": 2}, "gix", "c"),
        ({"ProjectionExpression": "c", "ExclusiveStartKey": {"pk": {"S": "p9"}, "sk": {"S": "0"}}},
         "gix", "c"),
        ({"ProjectionExpression": "c", "ExclusiveStartKey": START, "Segment": 0, "TotalSegments": 2},
         "gix", "c"),
        ({"ProjectionExpression": "c", "ExclusiveStartKey": START, "Segment": 1, "TotalSegments": 2},
         "gix", "c"),
    ],
)
def test_a_gsi_refuses_an_unprojected_attribute(dynamodb_client, table, kw, index, attrs):
    message = refused(lambda: dynamodb_client.scan(**_scan(table, index, **kw)))
    assert message == _refusal(index, attrs)


@pytest.mark.parametrize(
    "kw, expected",
    [
        ({"ConsistentRead": True}, "Consistent reads are not supported on global secondary indexes"),
        ({"ExpressionAttributeValues": {":zz": {"S": "z"}}},
         "ExpressionAttributeValues can only be specified when using expressions"),
        ({"FilterExpression": "a = "}, 'Invalid FilterExpression: Syntax error; token: "<EOF>", near: "= "'),
        ({"Select": "ALL_ATTRIBUTES"},
         "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get "
         "ALL_ATTRIBUTES"),
        ({"ReturnConsumedCapacity": "BAD"},
         "1 validation error detected: Value 'BAD' at 'returnConsumedCapacity' failed to satisfy "
         "constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"),
        ({"Segment": 2, "TotalSegments": 2},
         "The Segment parameter is zero-based and must be less than parameter TotalSegments"),
    ],
)
def test_a_request_check_is_reported_first(dynamodb_client, table, kw, expected):
    message = refused(lambda: dynamodb_client.scan(**_scan(
        table, "gix", ProjectionExpression="c", **kw)))
    assert message.startswith(expected), message


def test_a_gsi_filter_on_an_unprojected_attribute_is_served(dynamodb_client, table):
    """The filter is evaluated on the index entry, which does not hold `c`
    (measured on four items: Count 0, ScannedCount 4)."""
    wait_for_gsi_items(lambda: dynamodb_client.scan(**_scan(table, "gix"))["Items"], 3)
    resp = dynamodb_client.scan(**_scan(
        table, "gix", FilterExpression="c = :c", ExpressionAttributeValues={":c": {"S": "cv0"}}))
    assert (resp["Count"], resp["ScannedCount"]) == (0, 3)


def _arms(resp, index):
    cc = resp["ConsumedCapacity"]
    return (cc["CapacityUnits"], cc["Table"]["CapacityUnits"],
            cc["LocalSecondaryIndexes"][index]["CapacityUnits"])


@pytest.mark.parametrize(
    "kw, counts, arms",
    [
        ({"ProjectionExpression": "small"}, (3, 3), (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "small", "ConsistentRead": False}, (3, 3), (3.5, 3.0, 0.5)),
        ({"ProjectionExpression": "small", "ConsistentRead": None}, (3, 3), (3.5, 3.0, 0.5)),
        ({"Select": "ALL_ATTRIBUTES"}, (3, 3), (7.0, 6.0, 1.0)),
        ({"AttributesToGet": ["d", "sk"]}, (3, 3), (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "nope"}, (3, 3), (7.0, 6.0, 1.0)),
        ({"index": "lix", "ProjectionExpression": "a, small"}, (3, 3), (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "small", "FilterExpression": "small = :s",
          "ExpressionAttributeValues": {":s": {"S": "s"}}}, (3, 3), (7.0, 6.0, 1.0)),
        ({"FilterExpression": "small = :s", "ExpressionAttributeValues": {":s": {"S": "s"}}},
         (0, 3), (1.0, 0.0, 1.0)),
        ({"ProjectionExpression": "small", "Segment": 0, "TotalSegments": 1}, (3, 3), (7.0, 6.0, 1.0)),
        ({"ProjectionExpression": "sk"}, (3, 3), (1.0, 0.0, 1.0)),
        ({"Select": "COUNT"}, (3, 3), (1.0, 0.0, 1.0)),
        ({"index": "lix", "ProjectionExpression": "a"}, (3, 3), (1.0, 0.0, 1.0)),
    ],
)
def test_an_lsi_scan_reads_the_table_item(dynamodb_client, table, kw, counts, arms):
    kw = dict(kw)
    index = kw.pop("index", "lkx")
    req = _scan(table, index, Limit=3, ConsistentRead=True, ReturnConsumedCapacity="INDEXES")
    req.update(kw)
    if req["ConsistentRead"] is None:
        del req["ConsistentRead"]
    resp = dynamodb_client.scan(**req)
    assert (resp["Count"], resp["ScannedCount"]) == counts
    assert _arms(resp, index) == arms
    assert resp["LastEvaluatedKey"] == LAST


def test_the_lsi_scan_items_come_from_the_table(dynamodb_client, table):
    resp = dynamodb_client.scan(**_scan(table, "lkx", ProjectionExpression="small, sk"))
    assert sorted(resp["Items"], key=lambda i: i["sk"]["S"]) == [
        {"small": {"S": "s"}, "sk": {"S": i}} for i in SIZES]
    whole = dynamodb_client.scan(**_scan(table, "lkx", Select="ALL_ATTRIBUTES", Limit=1,
                                         ConsistentRead=True, ReturnConsumedCapacity="INDEXES"))
    assert whole["Items"] == [_item("0", 1024)]
    assert whole["LastEvaluatedKey"] == {"pk": {"S": "p9"}, "sk": {"S": "0"}, "l": {"S": "0"}}
    assert _arms(whole, "lkx") == (2.0, 1.0, 1.0)
    total = dynamodb_client.scan(**_scan(table, "lkx", ProjectionExpression="small", Limit=3,
                                         ConsistentRead=True, ReturnConsumedCapacity="TOTAL"))
    assert total["ConsumedCapacity"] == {"TableName": table, "CapacityUnits": 7.0}


def test_the_segments_read_their_items_from_the_table(dynamodb_client, table):
    seen = []
    for segment in (0, 1):
        resp = dynamodb_client.scan(**_scan(table, "lkx", ProjectionExpression="small, sk",
                                            Segment=segment, TotalSegments=2))
        for item in resp["Items"]:
            assert item["small"] == {"S": "s"}
            seen.append(item["sk"]["S"])
    assert sorted(seen) == list(SIZES)


def test_an_empty_lsi_scan_returns_nothing(dynamodb_client, table):
    resp = dynamodb_client.scan(**_scan(table, "lex", Select="ALL_ATTRIBUTES"))
    assert (resp["Count"], resp["ScannedCount"], resp["Items"]) == (0, 0, [])
