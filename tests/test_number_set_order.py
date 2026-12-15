# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the order of the members of a number set in an
item that a request returns.

DynamoDB lists the members of an NS in numeric order, whatever order they
were written in. It does so in the item of GetItem, Query, Scan, BatchGetItem
and TransactGetItems, in a projection, in the Attributes of ReturnValues, and
for an NS inside a list or a map. Two members whose nearest binary64 values
are equal keep their exact order. ExecuteStatement and a stream record list
the members in another order, which these tests do not check.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected answer was measured in us-east-1 on 2026-12-15,
each request twice.
"""

from __future__ import annotations

import pytest

from conftest import scoped_table

SMALL = ["10", "9", "-1", "1.5", "0", "1e2", "0.001", "-0.5"]
SMALL_READ = ["-1", "-0.5", "0", "0.001", "1.5", "9", "10", "100"]

DIGITS = "12345678901234567890123456789012345678"
NEXT = "12345678901234567890123456789012345679"
LARGEST = "9.9999999999999999999999999999999999999E+125"
LARGEST_READ = "9" * 38 + "0" * 88
SMALLEST_READ = "0." + "0" * 129 + "1"
BELOW = "9" * 37 + ".9"
ABOVE = "1" + "0" * 36 + "1"
TENTH = "-0.1000000000000000055511151231257827"
WIDE = [
    "9", "10", "100", "-1", "-0.5", f"-{DIGITS}", f"-{NEXT}", DIGITS, NEXT, ABOVE, BELOW,
    "-0.1", TENTH, "1", "1.0000000000000001", "0.99999999999999999", "-7E1", "2.5E-3",
    "123E-2", LARGEST, f"-{LARGEST}", "1E-130", "-1E-130",
]
WIDE_READ = [
    f"-{LARGEST_READ}", f"-{NEXT}", f"-{DIGITS}", "-70", "-1", "-0.5", TENTH, "-0.1",
    f"-{SMALLEST_READ}", SMALLEST_READ, "0.0025", "0.99999999999999999", "1",
    "1.0000000000000001", "1.23", "9", "10", "100", BELOW, ABOVE, DIGITS, NEXT, LARGEST_READ,
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _put(client, table, pk, **attributes):
    client.put_item(TableName=table, Item={"pk": {"S": pk}, **attributes})


def _get(client, table, pk, **kwargs):
    return client.get_item(
        TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True, **kwargs
    )["Item"]


def _get_item(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _get(client, table, pk)["ns"]["NS"]


def _projection(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _get(client, table, pk, ProjectionExpression="ns")["ns"]["NS"]


def _query(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    items = client.query(
        TableName=table,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": pk}},
        ConsistentRead=True,
    )["Items"]
    return items[0]["ns"]["NS"]


def _scan(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    items = client.scan(
        TableName=table,
        FilterExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": pk}},
        ConsistentRead=True,
    )["Items"]
    return items[0]["ns"]["NS"]


def _batch_get(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.batch_get_item(
        RequestItems={table: {"Keys": [{"pk": {"S": pk}}], "ConsistentRead": True}}
    )
    return answer["Responses"][table][0]["ns"]["NS"]


def _transact_get(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.transact_get_items(
        TransactItems=[{"Get": {"TableName": table, "Key": {"pk": {"S": pk}}}}]
    )
    return answer["Responses"][0]["Item"]["ns"]["NS"]


def _all_old(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.put_item(TableName=table, Item={"pk": {"S": pk}}, ReturnValues="ALL_OLD")
    return answer["Attributes"]["ns"]["NS"]


def _updated_new(client, table, pk, members):
    answer = client.update_item(
        TableName=table,
        Key={"pk": {"S": pk}},
        UpdateExpression="SET ns = :n",
        ExpressionAttributeValues={":n": {"NS": members}},
        ReturnValues="UPDATED_NEW",
    )
    return answer["Attributes"]["ns"]["NS"]


def _add_all_new(client, table, pk, members):
    half = len(members) // 2
    _put(client, table, pk, ns={"NS": members[:half]})
    answer = client.update_item(
        TableName=table,
        Key={"pk": {"S": pk}},
        UpdateExpression="ADD ns :n",
        ExpressionAttributeValues={":n": {"NS": members[half:]}},
        ReturnValues="ALL_NEW",
    )
    return answer["Attributes"]["ns"]["NS"]


def _in_list(client, table, pk, members):
    _put(client, table, pk, l={"L": [{"NS": members}]})
    return _get(client, table, pk)["l"]["L"][0]["NS"]


def _in_map(client, table, pk, members):
    _put(client, table, pk, m={"M": {"x": {"NS": members}}})
    return _get(client, table, pk)["m"]["M"]["x"]["NS"]


READS = {
    "get-item": _get_item,
    "projection": _projection,
    "query": _query,
    "scan": _scan,
    "batch-get-item": _batch_get,
    "transact-get-items": _transact_get,
    "put-item-all-old": _all_old,
    "update-item-updated-new": _updated_new,
    "update-item-add-all-new": _add_all_new,
    "in-list": _in_list,
    "in-map": _in_map,
}


@pytest.mark.parametrize("members, expected", [(SMALL, SMALL_READ), (WIDE, WIDE_READ)],
                         ids=["small", "wide"])
@pytest.mark.parametrize("read", list(READS))
def test_a_number_set_is_listed_in_numeric_order(dynamodb_client, table, read, members,
                                                 expected):
    pk = f"{read}-{len(members)}"
    assert READS[read](dynamodb_client, table, pk, members) == expected


def test_an_add_answer_lists_its_number_set_in_numeric_order(dynamodb_client, table):
    """The string sets of the same answer keep their code point order."""
    _put(dynamodb_client, table, "add-answer", ss={"SS": ["b", "a", "B", "\uff5e", "\U0001F600"]},
         ns={"NS": ["10", "9", "1e2", "-1"]})
    answer = dynamodb_client.update_item(
        TableName=table,
        Key={"pk": {"S": "add-answer"}},
        UpdateExpression="ADD ss :s, ns :n SET s2 = :v",
        ExpressionAttributeValues={
            ":s": {"SS": ["c", ""]},
            ":n": {"NS": ["5", "-3"]},
            ":v": {"SS": ["z", "y"]},
        },
        ReturnValues="ALL_NEW",
    )["Attributes"]
    assert answer["ns"] == {"NS": ["-3", "-1", "5", "9", "10", "100"]}
    assert answer["ss"] == {"SS": ["", "B", "a", "b", "c", "\uff5e", "\U0001F600"]}
    assert answer["s2"] == {"SS": ["y", "z"]}
