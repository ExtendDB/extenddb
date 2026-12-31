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
MISSING = "The provided expression refers to an attribute that does not exist in the item"
ONE = {":v": {"N": "1"}}
NS2 = {":v": {"NS": ["2"]}}
SS = {"SS": ["t"]}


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


def _sorted_sets(value):
    items = value["L"] if "L" in value else [value]
    return [{k: sorted(v) if k == "NS" else v for k, v in i.items()} if "L" not in i else _sorted_sets(i) for i in items]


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
    got = _run(dynamodb_client, table, case, attrs, expr, values)["a"]
    assert _sorted_sets(got) == _sorted_sets(after)


def test_add_on_a_list_inside_a_map_is_applied(dynamodb_client, table):
    attrs = {"m": {"M": {"l": lst(n("4"), n("5"))}}}
    item = _run(dynamodb_client, table, "map_list", attrs, "ADD m.l[5] :v", ONE)
    assert item["m"] == {"M": {"l": lst(n("4"), n("5"), n("1"))}}


REFUSED = [
    ("string_element", {"a": lst({"S": "x"})}, "ADD a[0] :v", ONE, TYPE),
    ("map_element", {"a": lst({"M": {"x": n("1")}})}, "ADD a[0] :v", {":v": n("2")}, TYPE),
    ("number_gets_set", {"a": lst(n("5"))}, "ADD a[0] :v", NS2, TYPE),
    ("missing_list", {}, "ADD a[0] :v", ONE, INVALID),
    ("string_parent", {"a": {"S": "x"}}, "ADD a[0] :v", ONE, INVALID),
    ("map_parent", {"a": {"M": {"x": n("1")}}}, "ADD a[0] :v", ONE, INVALID),
    ("set_operand_fault_first", {"a": lst({"S": "s"})}, "SET a[5] = b ADD a[0] :v, a[7] :v", ONE, MISSING),
    ("missing_inner_list", {"a": lst(lst())}, "ADD a[1][0] :v", {":v": n("2")}, INVALID),
    # Measured 2026-12-31, twice: ADD paths, then SET operands past the end.
    ("add_path_before_set_operand", {"a": lst(n("1"))}, "SET a[3] = b ADD a[2] :v, c[0] :v", ONE, INVALID),
    ("add_type_before_set_operand", {"a": lst(n("1")), "n": {"S": "s"}}, "SET a[3] = b ADD n :v, c[0] :v", ONE, TYPE),
    # A DELETE at a list index beside an ADD at one is refused (#812) after
    # the faults of the SETs and of the earlier ADDs.
    ("delete_refusal_after_set", {"a": lst(n("1"))}, "SET b = c ADD a[0] :v DELETE a[1] :t", {**ONE, ":t": SS}, MISSING),
    ("delete_refusal_after_add", {"a": lst(n("1")), "n": {"S": "s"}}, "ADD n :v, a[0] :v DELETE a[1] :t", {**ONE, ":t": SS}, TYPE),
]


@pytest.mark.parametrize(("case", "attrs", "expr", "values", "message"), REFUSED, ids=[c[0] for c in REFUSED])
def test_add_on_a_list_element_that_cannot_take_it_is_refused(
    dynamodb_client, table, case, attrs, expr, values, message
):
    with pytest.raises(ClientError) as exc_info:
        _run(dynamodb_client, table, f"no-{case}", attrs, expr, values)
    err = exc_info.value.response["Error"]
    assert (err["Code"], err["Message"]) == ("ValidationException", message)
    stored = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": f"no-{case}"}}, ConsistentRead=True
    )["Item"]
    assert stored == {"pk": {"S": f"no-{case}"}, **attrs}


XYZ = {":x": n("10"), ":y": n("20"), ":z": n("30")}

# Every index of one list resolves against the list as it was before the
# update: an index at or past the end appends, in ascending index order, and a
# SET at such an index joins the same order. Each row measured twice.
ORDERED = [
    ("desc_pair", {"a": lst()}, "ADD a[1] :x, a[0] :y", lst(n("20"), n("10"))),
    ("far_then_zero", {"a": lst()}, "ADD a[5] :x, a[0] :y", lst(n("20"), n("10"))),
    ("three_equal", {"a": lst()}, "ADD a[0] :x, a[2] :x, a[1] :x", lst(n("10"), n("10"), n("10"))),
    ("three_mixed", {"a": lst()}, "ADD a[2] :x, a[0] :z, a[1] :y", lst(n("30"), n("20"), n("10"))),
    ("range_and_two_past", {"a": lst(n("9"))}, "ADD a[4] :x, a[1] :y, a[0] :z", lst(n("39"), n("20"), n("10"))),
    ("two_past_on_two", {"a": lst(n("9"), n("8"))}, "ADD a[3] :x, a[2] :y", lst(n("9"), n("8"), n("20"), n("10"))),
    ("with_remove", {"a": lst(n("7"))}, "ADD a[2] :x, a[1] :y REMOVE a[0]", lst(n("20"), n("10"))),
    ("remove_two_items", {"a": lst(n("5"), n("6"))}, "ADD a[4] :x, a[3] :y REMOVE a[0]", lst(n("6"), n("20"), n("10"))),
    ("set_then_add_lower", {"a": lst(n("5"))}, "SET a[3] = :x ADD a[1] :y", lst(n("5"), n("20"), n("10"))),
    ("set_then_add_higher", {"a": lst(n("5"))}, "SET a[1] = :x ADD a[3] :y", lst(n("5"), n("10"), n("20"))),
    ("set_past_add_in_range", {"a": lst(n("5"))}, "SET a[3] = :x ADD a[0] :y", lst(n("25"), n("10"))),
    ("set_in_range_add_next", {"a": lst(n("5"))}, "SET a[0] = :x ADD a[1] :y", lst(n("10"), n("20"))),
    ("set_and_two_adds", {"a": lst()}, "SET a[5] = :x ADD a[3] :y, a[1] :z", lst(n("30"), n("20"), n("10"))),
    ("set_between_adds", {"a": lst(n("5"))}, "SET a[2] = :x ADD a[4] :y, a[3] :z", lst(n("5"), n("10"), n("30"), n("20"))),
    ("sets_past_end_add_in_range", {"a": lst(n("5"))}, "SET a[3] = :x, a[2] = :y ADD a[0] :z", lst(n("35"), n("20"), n("10"))),
    ("sets_past_end_add_other_list", {"a": lst(n("5")), "b": lst(n("1"))}, "SET a[3] = :x, a[2] = :y ADD b[0] :z", lst(n("5"), n("20"), n("10"))),
    ("three_sets_past_end_add_in_range", {"a": lst(n("1"))}, "SET a[9] = :x, a[4] = :y, a[6] = :z ADD a[0] :x", lst(n("11"), n("20"), n("30"), n("10"))),
    ("nested_past_end", {"a": lst(lst(n("1")))}, "ADD a[2] :x, a[0][0] :y", lst(lst(n("21")), n("10"))),
    ("inner_lists", {"a": lst(lst(), lst())}, "ADD a[1][3] :x, a[1][1] :y, a[0][2] :z", lst(lst(n("30")), lst(n("20"), n("10")))),
]


@pytest.mark.parametrize(("case", "attrs", "expr", "after"), ORDERED, ids=[c[0] for c in ORDERED])
def test_indexes_past_the_end_append_in_index_order(dynamodb_client, table, case, attrs, expr, after):
    values = {k: v for k, v in XYZ.items() if k in expr}
    assert _run(dynamodb_client, table, f"ord-{case}", attrs, expr, values)["a"] == after


def test_two_lists_keep_their_own_order(dynamodb_client, table):
    attrs = {"a": lst(), "b": lst()}
    item = _run(dynamodb_client, table, "ord-two-lists", attrs, "ADD a[1] :x, b[1] :y, a[0] :z, b[0] :x", XYZ)
    assert (item["a"], item["b"]) == (lst(n("30"), n("10")), lst(n("10"), n("20")))


def test_sets_append_in_index_order(dynamodb_client, table):
    values = {":s": {"NS": ["1"]}, ":t": {"NS": ["2"]}}
    item = _run(dynamodb_client, table, "ord-sets", {"a": lst()}, "ADD a[1] :s, a[0] :t", values)
    assert item["a"] == lst({"NS": ["2"]}, {"NS": ["1"]})


def test_map_list_in_range_and_past_the_end_in_one_expression(dynamodb_client, table):
    attrs = {"m": {"M": {"l": lst(n("1"))}}}
    item = _run(dynamodb_client, table, "ord-map-list", attrs, "ADD m.l[3] :x, m.l[2] :y, m.l[0] :z", XYZ)
    assert item["m"] == {"M": {"l": lst(n("31"), n("20"), n("10"))}}


# Rows of the first measurement that need the validation layer or a name map.
VALIDATED = [
    ("string_operand", {"a": lst(n("5"))}, "ADD a[0] :v", {":v": {"S": "x"}}, None, "ALLOWED_FOR_ADD_OPERAND"),
    ("bool_operand", {"a": lst()}, "ADD a[0] :v", {":v": {"BOOL": True}}, None, "operand type: BOOL"),
    ("list_operand", {"a": lst()}, "ADD a[0] :v", {":v": lst(n("1"))}, None, "operand type: LIST"),
    ("map_operand", {"a": lst()}, "ADD a[0] :v", {":v": {"M": {"x": n("1")}}}, None, "operand type: MAP"),
    ("same_index_twice", {"a": lst(n("5"))}, "ADD a[0] :v, a[0] :v", ONE, None, "Two document paths overlap"),
    ("with_set_of_same_index", {"a": lst(n("5"))}, "ADD a[0] :v SET a[0] = :w", {**ONE, ":w": n("9")}, None, "Two document paths overlap"),
    ("overflow", {"a": lst(n("9.9999999999999999999999999999999999999E+125"))}, "ADD a[0] :v",
     {":v": n("9.9999999999999999999999999999999999999E+125")}, None, "Number overflow"),
]


@pytest.mark.parametrize(("case", "attrs", "expr", "values", "names", "text"), VALIDATED, ids=[c[0] for c in VALIDATED])
def test_add_on_a_list_element_is_checked_like_a_map_member(dynamodb_client, table, case, attrs, expr, values, names, text):
    with pytest.raises(ClientError) as exc_info:
        _run(dynamodb_client, table, f"val-{case}", attrs, expr, values)
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert text in err["Message"]


def test_a_fraction_and_a_name_placeholder_are_applied(dynamodb_client, table):
    item = _run(dynamodb_client, table, "val-fraction", {"a": lst(n("5"))}, "ADD a[0] :v", {":v": n("1.5")})
    assert item["a"] == lst(n("6.5"))
    key = {"pk": {"S": "val-name"}}
    dynamodb_client.put_item(TableName=table, Item={**key, "a": lst(n("5"))})
    dynamodb_client.update_item(
        TableName=table, Key=key, UpdateExpression="ADD #a[0] :v",
        ExpressionAttributeNames={"#a": "a"}, ExpressionAttributeValues=ONE,
    )
    stored = dynamodb_client.get_item(TableName=table, Key=key, ConsistentRead=True)["Item"]
    assert stored["a"] == lst(n("6"))


def test_an_append_and_a_set_of_another_attribute_both_apply(dynamodb_client, table):
    item = _run(dynamodb_client, table, "ord-set-b", {"a": lst()}, "ADD a[0] :v SET b = :v", ONE)
    assert (item["a"], item["b"]) == (lst(n("1")), n("1"))


def test_transact_write_items_appends_in_index_order(dynamodb_client, table):
    key = {"pk": {"S": "ord-transact"}}
    dynamodb_client.put_item(TableName=table, Item={**key, "a": lst(n("5"))})
    dynamodb_client.transact_write_items(TransactItems=[{"Update": {
        "TableName": table, "Key": key, "UpdateExpression": "SET a[3] = :x, a[2] = :y ADD a[0] :z",
        "ExpressionAttributeValues": XYZ,
    }}])
    stored = dynamodb_client.get_item(TableName=table, Key=key, ConsistentRead=True)["Item"]
    assert stored["a"] == lst(n("35"), n("20"), n("10"))
