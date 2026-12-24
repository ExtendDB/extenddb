# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateExpression ADD on a list element.

Amazon DynamoDB adds to the element at an index that exists, and appends the
value when the index is at or past the end of the list (a number, or a set
as a new element). The parent list must exist. Measured on 2026-12-23
(us-east-1), each case twice.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

INVALID = "The document path provided in the update expression is invalid for update"
TYPE = "An operand in the update expression has an incorrect data type"
ONE = {":v": {"N": "1"}}
NS2 = {":v": {"NS": ["2"]}}


def n(v):
    return {"N": v}


def lst(*items):
    return {"L": list(items)}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    ) as name:
        yield name


def _run(client, table, case, attrs, expr, values):
    key = {"pk": {"S": case}}
    client.put_item(TableName=table, Item={**key, **attrs})
    client.update_item(
        TableName=table, Key=key, UpdateExpression=expr, ExpressionAttributeValues=values
    )
    return client.get_item(TableName=table, Key=key, ConsistentRead=True)["Item"]


APPLIED = [
    ("empty_list", {"a": lst()}, "ADD a[0] :v", ONE, lst(n("1"))),
    ("empty_list_far_index", {"a": lst()}, "ADD a[3] :v", ONE, lst(n("1"))),
    ("existing_element", {"a": lst(n("5"))}, "ADD a[0] :v", ONE, lst(n("6"))),
    ("last_element", {"a": lst(n("4"), n("5"))}, "ADD a[1] :v", ONE, lst(n("4"), n("6"))),
    ("one_past_end", {"a": lst(n("4"), n("5"))}, "ADD a[2] :v", ONE, lst(n("4"), n("5"), n("1"))),
    ("far_past_end", {"a": lst(n("4"), n("5"))}, "ADD a[5] :v", ONE, lst(n("4"), n("5"), n("1"))),
    ("two_actions", {"a": lst(n("5"))}, "ADD a[0] :v, a[1] :v", ONE, lst(n("6"), n("1"))),
    ("two_past_end", {"a": lst(n("5"))}, "ADD a[1] :v, a[3] :v", ONE, lst(n("5"), n("1"), n("1"))),
    ("nested_list", {"a": lst(lst(n("1")))}, "ADD a[0][0] :v", {":v": n("2")}, lst(lst(n("3")))),
    ("nested_past_end", {"a": lst(lst(n("1")))}, "ADD a[0][3] :v", {":v": n("2")}, lst(lst(n("1"), n("2")))),
    ("set_appended", {"a": lst()}, "ADD a[0] :v", NS2, lst({"NS": ["2"]})),
    ("set_union", {"a": lst({"NS": ["1"]})}, "ADD a[0] :v", NS2, lst({"NS": ["1", "2"]})),
]


@pytest.mark.parametrize(("case", "attrs", "expr", "values", "after"), APPLIED, ids=[c[0] for c in APPLIED])
def test_add_on_a_list_element_is_applied(dynamodb_client, table, case, attrs, expr, values, after):
    assert _run(dynamodb_client, table, case, attrs, expr, values)["a"] == after


def test_add_on_a_list_inside_a_map_is_applied(dynamodb_client, table):
    attrs = {"m": {"M": {"l": lst(n("4"), n("5"))}}}
    item = _run(dynamodb_client, table, "map_list", attrs, "ADD m.l[5] :v", ONE)
    assert item["m"] == {"M": {"l": lst(n("4"), n("5"), n("1"))}}


REFUSED = [
    ("string_element", {"a": lst({"S": "x"})}, "ADD a[0] :v", ONE, TYPE),
    ("map_element", {"a": lst({"M": {"x": n("1")}})}, "ADD a[0] :v", ONE, TYPE),
    ("number_gets_set", {"a": lst(n("5"))}, "ADD a[0] :v", NS2, TYPE),
    ("missing_list", {}, "ADD a[0] :v", ONE, INVALID),
    ("string_parent", {"a": {"S": "x"}}, "ADD a[0] :v", ONE, INVALID),
    ("map_parent", {"a": {"M": {"x": n("1")}}}, "ADD a[0] :v", ONE, INVALID),
    ("missing_inner_list", {"a": lst(lst())}, "ADD a[1][0] :v", ONE, INVALID),
]


@pytest.mark.parametrize(("case", "attrs", "expr", "values", "message"), REFUSED, ids=[c[0] for c in REFUSED])
def test_add_on_a_list_element_that_cannot_take_it_is_refused(
    dynamodb_client, table, case, attrs, expr, values, message
):
    with pytest.raises(ClientError) as exc_info:
        _run(dynamodb_client, table, f"no-{case}", attrs, expr, values)
    err = exc_info.value.response["Error"]
    assert (err["Code"], err["Message"]) == ("ValidationException", message)
