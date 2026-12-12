# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateItem paths name places in the item as it was before the update.

Amazon DynamoDB resolves every REMOVE path against the pre-update item:
`REMOVE l[0], l[1]` on a list of two leaves an empty list, and a REMOVE of an
index that a SET past the end appended to removes nothing. ADD and DELETE
paths through a list element name the old element too. UPDATED_OLD and
UPDATED_NEW answer the touched elements of one list as one list in index
order, each read at its written path in the old or the new item. Measured in
us-east-1 on 2026-12-11, each request twice (issue #1908).
"""

from __future__ import annotations

import re
import uuid

import pytest

from conftest import scoped_table


def S(v):
    return {"S": v}


def N(v):
    return {"N": v}


def L(*v):
    return {"L": list(v)}


def M(**v):
    return {"M": v}


def SS(*v):
    return {"SS": list(v)}


ABCD = L(S("a"), S("b"), S("c"), S("d"))

# (item, expression, values, stored item, UPDATED_OLD, UPDATED_NEW); None is
# an answer with no Attributes.
CASES = {
    "two_of_two": ({"l": L(S("a"), S("b"))}, "REMOVE l[0], l[1]", {}, {"l": L()}, {"l": L(S("a"), S("b"))}, None),
    "first_and_third": ({"l": ABCD}, "REMOVE l[0], l[2]", {}, {"l": L(S("b"), S("d"))}, {"l": L(S("a"), S("c"))}, {"l": L(S("b"))}),
    "third_and_first": ({"l": ABCD}, "REMOVE l[2], l[0]", {}, {"l": L(S("b"), S("d"))}, {"l": L(S("a"), S("c"))}, {"l": L(S("b"))}),
    "nested_list": (
        {"nested": L(S("first"), L(S("a"), S("b")))},
        "REMOVE nested[0], nested[1][0]",
        {},
        {"nested": L(L(S("b")))},
        {"nested": L(S("first"), L(S("a")))},
        {"nested": L(L(S("b")))},
    ),
    "list_in_map": (
        {"a": M(l=L(S("a"), S("b"), S("c")))},
        "REMOVE a.l[0], a.l[1]",
        {},
        {"a": M(l=L(S("c")))},
        {"a": M(l=L(S("a"), S("b")))},
        {"a": M(l=L(S("c")))},
    ),
    "two_lists": (
        {"l": L(S("a"), S("b"), S("c")), "k": L(S("x"), S("y"), S("z"))},
        "REMOVE l[0], k[1], l[2], k[0]",
        {},
        {"l": L(S("b")), "k": L(S("z"))},
        {"l": L(S("a"), S("c")), "k": L(S("x"), S("y"))},
        {"l": L(S("b")), "k": L(S("z"))},
    ),
    "past_the_end": ({"l": L(S("a"), S("b"))}, "REMOVE l[5], l[0]", {}, {"l": L(S("b"))}, {"l": L(S("a"))}, {"l": L(S("b"))}),
    "set_then_remove": (
        {"l": L(S("a"), S("b"), S("c"))},
        "SET l[1] = :x REMOVE l[0]",
        {":x": S("X")},
        {"l": L(S("X"), S("c"))},
        {"l": L(S("a"), S("b"))},
        {"l": L(S("X"), S("c"))},
    ),
    "set_appended_index": (
        {"l": L(S("a"), S("b"), S("c"))},
        "SET l[5] = :x REMOVE l[3]",
        {":x": S("X")},
        {"l": L(S("a"), S("b"), S("c"), S("X"))},
        None,
        {"l": L(S("X"))},
    ),
    "add_old_element": (
        {"l": L(M(n=N("1")), M(n=N("2")))},
        "REMOVE l[0] ADD l[1].n :ten",
        {":ten": N("10")},
        {"l": L(M(n=N("12")))},
        {"l": L(M(n=N("1")), M(n=N("2")))},
        {"l": L(M(n=N("12")))},
    ),
    "delete_old_element": (
        {"l": L(M(s=SS("x", "y")), M(s=SS("z", "w")))},
        "REMOVE l[0] DELETE l[1].s :d",
        {":d": SS("x", "z")},
        {"l": L(M(s=SS("w")))},
        {"l": L(M(s=SS("x", "y")), M(s=SS("z", "w")))},
        {"l": L(M(s=SS("w")))},
    ),
    "set_two_elements": (
        {"l": L(S("l0"), S("l1"), S("l2"))},
        "SET l[2] = :v, l[0] = :w",
        {":v": S("L2"), ":w": S("L0")},
        {"l": L(S("L0"), S("l1"), S("L2"))},
        {"l": L(S("l0"), S("l2"))},
        {"l": L(S("L0"), S("L2"))},
    ),
}


def _sets_sorted(value):
    """Compare string sets without depending on their order on the wire."""
    if isinstance(value, dict):
        return {k: sorted(v) if k == "SS" else _sets_sorted(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sets_sorted(v) for v in value]
    return value


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.mark.parametrize("case", list(CASES))
@pytest.mark.parametrize("return_values", ["UPDATED_OLD", "UPDATED_NEW", "ALL_NEW"])
def test_paths_resolve_against_the_old_item(dynamodb_client, table, case, return_values):
    item, expr, values, stored, updated_old, updated_new = CASES[case]
    key = {"pk": S(f"rm-{uuid.uuid4().hex[:12]}")}
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    request = {"TableName": table, "Key": key, "UpdateExpression": expr, "ReturnValues": return_values}
    if values:
        request["ExpressionAttributeValues"] = values
    resp = dynamodb_client.update_item(**request)
    expected = {"UPDATED_OLD": updated_old, "UPDATED_NEW": updated_new, "ALL_NEW": {**key, **stored}}[return_values]
    assert _sets_sorted(resp.get("Attributes")) == _sets_sorted(expected), resp
    got = dynamodb_client.get_item(TableName=table, Key=key, ConsistentRead=True)["Item"]
    assert _sets_sorted(got) == _sets_sorted({**key, **stored})


INVALID_PATH = "The document path provided in the update expression is invalid for update"

# An element that only a SET of the same update appended is absent from the
# pre-update item, so a REMOVE, ADD or DELETE through it, at any depth below
# it, is refused.
REFUSED = {
    "remove_then_add": ({"l": L(M(n=N("1")))}, "SET l[2] = :m REMOVE l[0] ADD l[1].n :one"),
    "remove_then_add_past": ({"l": L(S("a"), M(n=N("1")))}, "SET l[5] = :m REMOVE l[0] ADD l[2].n :one"),
    "remove_then_delete": ({"l": L(M(s=SS("p", "q")))}, "SET l[2] = :m REMOVE l[0] DELETE l[1].s :d"),
    "add_only": ({"l": L(M(n=N("1")))}, "SET l[3] = :m ADD l[1].n :one"),
    "delete_only": ({"l": L(M(s=SS("p", "q")))}, "SET l[4] = :m DELETE l[1].s :d"),
    "remove_through_appended": ({"l": L(M(n=N("1")))}, "SET l[5] = :m REMOVE l[1].n"),
    "remove_list_in_appended": ({"l": L(S("a"), S("b"), S("c"))}, "SET l[5] = :m REMOVE l[3].n"),
    "remove_two_below_appended": ({"l": L(M(n=N("1")))}, "SET l[5] = :m REMOVE l[1].a.b"),
    "delete_two_below_appended": ({"l": L(M(n=N("1")))}, "SET l[5] = :m DELETE l[1].a.s :d"),
    "add_two_below_appended": ({"l": L(M(n=N("1")))}, "SET l[5] = :m ADD l[1].a.c :one"),
    "remove_three_below_appended": ({"l": L(M(n=N("1")))}, "SET l[5] = :ma REMOVE l[1].a.b.c"),
    "remove_two_below_appended_nested": ({"l": L(M(k=L(S("x"))))}, "SET l[0].k[3] = :m REMOVE l[0].k[1].a.b"),
}
REFUSED_VALUES = {":m": M(n=N("5")), ":ma": M(n=N("5"), a=M()), ":one": N("1"), ":d": SS("p")}


def _new_key():
    return {"pk": S(f"rm-{uuid.uuid4().hex[:12]}")}


def _stored(client, table, key):
    return _sets_sorted(client.get_item(TableName=table, Key=key, ConsistentRead=True)["Item"])


@pytest.mark.parametrize("case", list(REFUSED))
def test_add_or_delete_through_a_parent_a_set_appended(dynamodb_client, table, case):
    item, expr = REFUSED[case]
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    values = {k: v for k, v in REFUSED_VALUES.items() if re.search(re.escape(k) + r"\b", expr)}
    with pytest.raises(dynamodb_client.exceptions.ClientError) as err:
        dynamodb_client.update_item(
            TableName=table, Key=key, UpdateExpression=expr,
            ExpressionAttributeValues=values, ReturnValues="ALL_NEW",
        )
    assert err.value.response["Error"]["Code"] == "ValidationException"
    assert err.value.response["Error"]["Message"] == INVALID_PATH
    assert _stored(dynamodb_client, table, key) == _sets_sorted({**key, **item})


# Every prefix of these paths existed before the update, so they apply.
# (item, expression, values, stored item, UPDATED_OLD)
APPLIED_DEEP = {
    "remove_two_below_old": (
        {"l": L(M(a=M(b=S("B"), c=S("C"))))},
        "SET l[3] = :m REMOVE l[0].a.b",
        {":m": M(n=N("5"))},
        {"l": L(M(a=M(c=S("C"))), M(n=N("5")))},
        {"l": L(M(a=M(b=S("B"))))},
    ),
    "add_two_below_old": (
        {"l": L(M(a=M(b=S("B"))))},
        "SET l[3] = :m ADD l[0].a.c :one",
        {":m": M(n=N("5")), ":one": N("1")},
        {"l": L(M(a=M(b=S("B"), c=N("1"))), M(n=N("5")))},
        None,
    ),
    "delete_two_below_old": (
        {"l": L(M(a=M(s=SS("x", "y"))))},
        "SET l[3] = :m DELETE l[0].a.s :d",
        {":m": M(n=N("5")), ":d": SS("x")},
        {"l": L(M(a=M(s=SS("y"))), M(n=N("5")))},
        {"l": L(M(a=M(s=SS("x", "y"))))},
    ),
    "remove_three_below_old": (
        {"l": L(M(a=M(b=M(c=S("C"), d=S("D")))))},
        "SET l[3] = :m REMOVE l[0].a.b.c",
        {":m": M(n=N("5"))},
        {"l": L(M(a=M(b=M(d=S("D")))), M(n=N("5")))},
        {"l": L(M(a=M(b=M(c=S("C")))))},
    ),
}


@pytest.mark.parametrize("case", list(APPLIED_DEEP))
@pytest.mark.parametrize("return_values", ["UPDATED_OLD", "ALL_NEW"])
def test_paths_below_elements_that_existed(dynamodb_client, table, case, return_values):
    item, expr, values, stored, updated_old = APPLIED_DEEP[case]
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    resp = dynamodb_client.update_item(
        TableName=table, Key=key, UpdateExpression=expr,
        ExpressionAttributeValues=values, ReturnValues=return_values,
    )
    expected = updated_old if return_values == "UPDATED_OLD" else {**key, **stored}
    assert _sets_sorted(resp.get("Attributes")) == _sets_sorted(expected), resp
    assert _stored(dynamodb_client, table, key) == _sets_sorted({**key, **stored})


def test_name_placeholder_on_a_list_path(dynamodb_client, table):
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, "l": ABCD})
    resp = dynamodb_client.update_item(
        TableName=table, Key=key, UpdateExpression="REMOVE #x[2], #x[0]",
        ExpressionAttributeNames={"#x": "l"}, ReturnValues="UPDATED_OLD",
    )
    assert resp["Attributes"] == {"l": L(S("a"), S("c"))}
    assert _stored(dynamodb_client, table, key) == {**key, "l": L(S("b"), S("d"))}
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, "l": L(M(m=S("m0"), n=S("n0")))})
    resp = dynamodb_client.update_item(
        TableName=table, Key=key, UpdateExpression="SET #x[0].#k = :v REMOVE #x[0].n",
        ExpressionAttributeNames={"#x": "l", "#k": "m"},
        ExpressionAttributeValues={":v": S("X")}, ReturnValues="UPDATED_OLD",
    )
    assert resp["Attributes"] == {"l": L(M(m=S("m0"), n=S("n0")))}
    assert _stored(dynamodb_client, table, key) == {**key, "l": L(M(m=S("X")))}


def test_transact_write_items(dynamodb_client, table):
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, "l": L(S("a"), S("b"), S("c"))})
    dynamodb_client.transact_write_items(TransactItems=[
        {"Update": {"TableName": table, "Key": key, "UpdateExpression": "REMOVE l[0], l[2]"}},
    ])
    assert _stored(dynamodb_client, table, key) == {**key, "l": L(S("b"))}
    item = {"l": L(M(n=N("1")))}
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    with pytest.raises(dynamodb_client.exceptions.TransactionCanceledException) as err:
        dynamodb_client.transact_write_items(TransactItems=[{"Update": {
            "TableName": table, "Key": key,
            "UpdateExpression": "SET l[2] = :m REMOVE l[0] ADD l[1].n :one",
            "ExpressionAttributeValues": {":m": M(n=N("5")), ":one": N("1")},
        }}])
    assert [r["Code"] for r in err.value.response["CancellationReasons"]] == ["ValidationError"]
    assert _stored(dynamodb_client, table, key) == {**key, **item}
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    with pytest.raises(dynamodb_client.exceptions.TransactionCanceledException) as err:
        dynamodb_client.transact_write_items(TransactItems=[{"Update": {
            "TableName": table, "Key": key,
            "UpdateExpression": "SET l[5] = :m REMOVE l[1].n",
            "ExpressionAttributeValues": {":m": M(n=N("5"))},
        }}])
    assert [r["Code"] for r in err.value.response["CancellationReasons"]] == ["ValidationError"]
    assert _stored(dynamodb_client, table, key) == {**key, **item}
    for expr, values in [
        ("SET l[5] = :m REMOVE l[1].a.b", {":m": M(n=N("5"))}),
        ("SET l[5] = :m DELETE l[1].a.s :d", {":m": M(n=N("5")), ":d": SS("x")}),
    ]:
        key = _new_key()
        dynamodb_client.put_item(TableName=table, Item={**key, **item})
        with pytest.raises(dynamodb_client.exceptions.TransactionCanceledException) as err:
            dynamodb_client.transact_write_items(TransactItems=[{"Update": {
                "TableName": table, "Key": key, "UpdateExpression": expr,
                "ExpressionAttributeValues": values,
            }}])
        assert [r["Code"] for r in err.value.response["CancellationReasons"]] == ["ValidationError"], expr
        assert _stored(dynamodb_client, table, key) == {**key, **item}


def test_partiql_update(dynamodb_client, table):
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, "l": L(S("a"), S("b"), S("c"))})
    pk = key["pk"]["S"]
    dynamodb_client.execute_statement(
        Statement=f"UPDATE \"{table}\" REMOVE l[0] REMOVE l[2] WHERE pk = '{pk}'"
    )
    assert _stored(dynamodb_client, table, key) == {**key, "l": L(S("b"))}
    key = _new_key()
    item = {"l": L(M(n=N("1")))}
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    pk = key["pk"]["S"]
    with pytest.raises(dynamodb_client.exceptions.ClientError) as err:
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{table}\" SET l[5] = {{'n': 5}} REMOVE l[1].n WHERE pk = '{pk}'"
        )
    assert err.value.response["Error"]["Code"] == "ValidationException"
    assert err.value.response["Error"]["Message"] == INVALID_PATH
    assert _stored(dynamodb_client, table, key) == {**key, **item}
    key = _new_key()
    dynamodb_client.put_item(TableName=table, Item={**key, **item})
    pk = key["pk"]["S"]
    with pytest.raises(dynamodb_client.exceptions.ClientError) as err:
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{table}\" SET l[5] = {{'n': 5}} REMOVE l[1].a.b WHERE pk = '{pk}'"
        )
    assert err.value.response["Error"]["Code"] == "ValidationException"
    assert err.value.response["Error"]["Message"] == INVALID_PATH
    assert _stored(dynamodb_client, table, key) == {**key, **item}
