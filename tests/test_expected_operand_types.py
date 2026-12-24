# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""Legacy `Expected` entries of PutItem, UpdateItem and DeleteItem: the checks
of the `AttributeValueList` that `ScanFilter` and `QueryFilter` also run. A
value of a type the `ComparisonOperator` does not take, values of two types,
a `BETWEEN` range whose lower bound is above its upper bound and a value
beside `NULL` or `NOT_NULL` are refused before the table lookup, and the item
stays as it was (issue #1897). The fields of every entry are checked before
the values of any entry. An `AttributeValueList` with no `ComparisonOperator`
is a field fault, refused before the table lookup and ahead of the nesting
check of its values (issue #2136). A number that does not parse is read with
the values, after the field checks of every entry and after the faults of
the other members that `NUMBER_BESIDE` lists (issues #2177 and #2135). The
numbers of `Item` and `Key` come ahead of it. On UpdateItem the service
reads an `AttributeUpdates` number ahead of it, and ExtendDB reads that
number after it (#1537). Every expected response was measured against Amazon
DynamoDB in us-east-1 on 2026-12-12, 2026-12-13, 2026-12-14, 2026-12-16 and
2026-12-18, each request twice.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table

INVALID = "1 validation error detected: One or more parameter values were invalid: "
TYPE = INVALID + "ComparisonOperator {} is not valid for {} AttributeValue type"
SAME_TYPE = INVALID + "AttributeValues inside AttributeValueList must be of same type"
RANGE = INVALID + "The BETWEEN condition was provided a range where the lower bound is greater than the upper bound"
COUNT = INVALID + "Invalid number of argument(s) for the {} ComparisonOperator"
BOTH = INVALID + "Value and AttributeValueList cannot be used together for Attribute: {}"
ONLY = INVALID + "AttributeValueList can only be used with a ComparisonOperator for Attribute: {}"
NOT_A_NUMBER = "1 validation error detected: The parameter cannot be converted to a numeric value: {}"
ENUM = (
    "1 validation error detected: Value '{}' at 'expected.{}.member.comparisonOperator' failed to satisfy constraint: "
    "Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]"
)
NEST = (
    "1 validation error detected: Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)


def _s(v):
    return {"S": v}


def _n(v):
    return {"N": v}


def _c(operator, values=None, value=None):
    cond = {"ComparisonOperator": operator}
    if values is not None:
        cond["AttributeValueList"] = values
    if value is not None:
        cond["Value"] = value
    return cond


# The items, by key: `k1` is the item of the issue's first table, `t1` holds
# one attribute of each type that has no order, `seed` is the item of the
# issue's second table.
KEYS = {
    "k1": {"pk": _s("k1"), "sk": _s("s1")},
    "t1": {"pk": _s("t1"), "sk": _s("s1")},
    "seed": {"pk": _s("exp-env-seed"), "sk": _s("s1")},
}
TYPED = {
    "BOOL": {"BOOL": True},
    "NULL": {"NULL": True},
    "L": {"L": [_s("a")]},
    "M": {"M": {"k": _s("v")}},
    "SS": {"SS": ["a"]},
    "NS": {"NS": ["1"]},
    "BS": {"BS": [b"\x01"]},
}
ITEMS = {
    "k1": {**KEYS["k1"], "n": _n("3"), "s": _s("beta"), "tags": {"SS": ["red", "beta"]}, "bstore": {"B": b"\x01\x80"}},
    "t1": {**KEYS["t1"], **{f"a{code}": value for code, value in TYPED.items()}},
    "seed": {**KEYS["seed"], "alpha": _s("beta"), "keep": _s("k")},
}
# The UpdateItem of each item: `s` to gamma on k1, as in the issue.
UPDATES = {"k1": ("s", _s("gamma")), "t1": ("touched", _s("yes")), "seed": ("touched", _s("yes"))}

SS_A = {"SS": ["a"]}

# (id, write, item, Expected, message)
REFUSED = [
    ("update-s-in-s-n", "update", "k1", {"s": _c("IN", [_s("beta"), _n("3")])}, SAME_TYPE),
    ("update-s-in-s-s-b", "update", "k1", {"s": _c("IN", [_s("beta"), _s("gamma"), {"B": b"\x01"}])}, SAME_TYPE),
    ("put-s-in-n-s", "put", "k1", {"s": _c("IN", [_n("3"), _s("beta")])}, SAME_TYPE),
    ("put-tags-in-s-ss", "put", "k1", {"tags": _c("IN", [_s("red"), {"SS": ["red"]}])}, SAME_TYPE),
    ("delete-n-between-n-s", "delete", "k1", {"n": _c("BETWEEN", [_n("1"), _s("9")])}, SAME_TYPE),
    ("put-tags-gt-ss", "put", "k1", {"tags": _c("GT", [{"SS": ["red"]}])}, TYPE.format("GT", "SS")),
    ("delete-n-lt-bool", "delete", "k1", {"n": _c("LT", [{"BOOL": True}])}, TYPE.format("LT", "BOOL")),
    ("update-tags-contains-ns", "update", "k1", {"tags": _c("CONTAINS", [{"NS": ["1"]}])}, TYPE.format("CONTAINS", "NS")),
    ("put-seed-hotel-in-s-n", "put", "seed", {"hotel": _c("IN", [_s("beta"), _n("3")])}, SAME_TYPE),
    ("update-seed-hotel-in-s-n", "update", "seed", {"hotel": _c("IN", [_s("beta"), _n("3")])}, SAME_TYPE),
    ("delete-seed-hotel-in-s-n", "delete", "seed", {"hotel": _c("IN", [_s("beta"), _n("3")])}, SAME_TYPE),
    ("delete-n-between-inverted", "delete", "k1", {"n": _c("BETWEEN", [_n("9"), _n("1")])}, RANGE),
    ("put-s-between-inverted", "put", "k1", {"s": _c("BETWEEN", [_s("z"), _s("a")])}, RANGE),
    ("put-s-in-ss-s", "put", "k1", {"s": _c("IN", [SS_A, _s("x")])}, TYPE.format("IN", "SS")),
    ("put-tags-gt-value-ss", "put", "k1", {"tags": _c("GT", value={"SS": ["red"]})}, TYPE.format("GT", "SS")),
    ("put-s-contains-l", "put", "k1", {"s": _c("CONTAINS", [{"L": []}])}, TYPE.format("CONTAINS", "L")),
    ("put-s-not-contains-m", "put", "k1", {"s": _c("NOT_CONTAINS", [{"M": {}}])}, TYPE.format("NOT_CONTAINS", "M")),
    ("put-s-begins-with-n", "put", "k1", {"s": _c("BEGINS_WITH", [_n("1")])}, TYPE.format("BEGINS_WITH", "N")),
    ("put-tags-begins-with-ss", "put", "k1", {"tags": _c("BEGINS_WITH", [{"SS": ["r"]}])}, TYPE.format("BEGINS_WITH", "SS")),
    ("put-s-in-bool", "put", "k1", {"s": _c("IN", [{"BOOL": True}])}, TYPE.format("IN", "BOOL")),
    ("put-s-in-null", "put", "k1", {"s": _c("IN", [{"NULL": True}])}, TYPE.format("IN", "NULL")),
    ("put-s-in-l", "put", "k1", {"s": _c("IN", [{"L": []}])}, TYPE.format("IN", "L")),
    ("put-tags-null-with-a-set", "put", "k1", {"tags": _c("NULL", [SS_A])}, COUNT.format("NULL")),
    ("put-s-not-null-with-a-value", "put", "k1", {"s": _c("NOT_NULL", [_s("x")])}, COUNT.format("NOT_NULL")),
    ("update-s-not-null-value-form", "update", "k1", {"s": _c("NOT_NULL", value=_s("x"))}, COUNT.format("NOT_NULL")),
    # A number that does not parse is reported ahead of these checks.
    ("put-tags-gt-ns-abc", "put", "k1", {"tags": _c("GT", [{"NS": ["abc"]}])}, NOT_A_NUMBER.format("abc")),
    ("put-s-in-s-n-abc", "put", "k1", {"s": _c("IN", [_s("x"), _n("abc")])}, NOT_A_NUMBER.format("abc")),
    # `Exists` true with no `Value` is refused, and the write does not run,
    # whether the item holds the attribute or not (us-east-1, 2026-12-24).
    ("put-s-exists-true-alone", "put", "k1", {"s": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: s"),
    ("update-s-exists-true-alone", "update", "k1", {"s": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: s"),
    ("delete-s-exists-true-alone", "delete", "k1", {"s": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: s"),
    ("put-zz-exists-true-alone", "put", "k1", {"zz": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: zz"),
    ("update-zz-exists-true-alone", "update", "k1", {"zz": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: zz"),
    ("delete-zz-exists-true-alone", "delete", "k1", {"zz": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: zz"),
    # An unknown operator alone gets the enum text at its entry's path.
    ("put-s-unknown-operator", "put", "k1", {"s": _c("FOO", [_s("beta")])}, ENUM.format("FOO", "s")),
    ("update-s-unknown-operator-value", "update", "k1", {"s": _c("BOGUS", value=_s("beta"))}, ENUM.format("BOGUS", "s")),
    ("delete-s-lower-case-operator", "delete", "k1", {"s": _c("eq", [_s("beta")])}, ENUM.format("eq", "s")),
    # A `Value` beside an empty list is a `Value` beside a list.
    ("put-s-gt-value-and-empty-list", "put", "k1", {"s": _c("GT", [], value=SS_A)}, BOTH.format("s")),
    ("update-s-gt-value-and-empty-list", "update", "k1", {"s": _c("GT", [], value=SS_A)}, BOTH.format("s")),
    ("delete-s-gt-value-and-empty-list", "delete", "k1", {"s": _c("GT", [], value=SS_A)}, BOTH.format("s")),
]
# Each attribute of t1 compared with its own value under an ordering operator
# or BETWEEN (both bounds the stored value), with each write.
for _code, _value in TYPED.items():
    for _op in ("GT", "GE", "LT", "LE", "BETWEEN"):
        for _write in ("put", "update", "delete"):
            _values = [_value, _value] if _op == "BETWEEN" else [_value]
            REFUSED.append((f"{_write}-{_code.lower()}-{_op.lower()}", _write, "t1", {f"a{_code}": _c(_op, _values)}, TYPE.format(_op, _code)))

# A value of 33 nested maps.
M33 = _s("leaf")
for _ in range(33):
    M33 = {"M": {"n": M33}}

# On a table name that no table carries: refused before the table lookup.
MISSING = [
    ("put-gt-ss", "put", {"s": _c("GT", [SS_A])}, TYPE.format("GT", "SS")),
    ("update-gt-ss", "update", {"s": _c("GT", [SS_A])}, TYPE.format("GT", "SS")),
    ("delete-gt-ss", "delete", {"s": _c("GT", [SS_A])}, TYPE.format("GT", "SS")),
    ("update-in-s-n", "update", {"s": _c("IN", [_s("a"), _n("1")])}, SAME_TYPE),
    ("put-between-inverted", "put", {"n": _c("BETWEEN", [_n("9"), _n("1")])}, RANGE),
    ("put-list-without-operator-33", "put", {"a": {"AttributeValueList": [M33]}}, ONLY.format("a")),
    ("put-exists-true-list-33", "put", {"a": {"Exists": True, "AttributeValueList": [M33]}}, ONLY.format("a")),
    ("put-exists-false-list-33", "put", {"a": {"Exists": False, "AttributeValueList": [M33]}}, ONLY.format("a")),
    ("put-value-and-list-33", "put", {"a": {"Value": _s("x"), "AttributeValueList": [M33]}}, BOTH.format("a")),
    ("update-exists-true-list", "update", {"a": {"Exists": True, "AttributeValueList": [_s("x")]}}, ONLY.format("a")),
    ("delete-value-and-list", "delete", {"a": {"Value": _s("x"), "AttributeValueList": [_s("x")]}}, BOTH.format("a")),
    ("put-exists-true-alone", "put", {"a": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: a"),
    ("update-exists-true-alone", "update", {"a": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: a"),
    ("delete-exists-true-alone", "delete", {"a": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: a"),
    ("put-empty-entry", "put", {"a": {}}, INVALID + "Value must be provided when Exists is null for Attribute: a"),
    ("update-exists-false-with-value", "update", {"a": {"Exists": False, "Value": _s("x")}}, INVALID + "Value cannot be used when Exists is false for Attribute: a"),
    ("delete-exists-with-operator", "delete", {"a": {**_c("EQ", [_s("x")]), "Exists": True}}, INVALID + "Exists and ComparisonOperator cannot be used together for Attribute: a"),
    ("put-unknown-operator-value", "put", {"a": _c("BOGUS", value=_s("x"))}, ENUM.format("BOGUS", "a")),
    # A number that does not parse in the list comes after the field checks.
    ("put-list-without-operator-abc", "put", {"a": {"AttributeValueList": [_n("abc")]}}, ONLY.format("a")),
    ("update-list-without-operator-abc", "update", {"a": {"AttributeValueList": [_n("abc")]}}, ONLY.format("a")),
    ("delete-exists-true-list-abc", "delete", {"a": {"Exists": True, "AttributeValueList": [_n("abc")]}}, ONLY.format("a")),
    # The number of a `Value` beside `Exists` true is read too.
    ("put-exists-true-value-bob", "put", {"a": {"Exists": True, "Value": _n("bob")}}, NOT_A_NUMBER.format("bob")),
    ("update-exists-true-value-bob", "update", {"a": {"Exists": True, "Value": _n("bob")}}, NOT_A_NUMBER.format("bob")),
    ("delete-exists-true-value-bob", "delete", {"a": {"Exists": True, "Value": _n("bob")}}, NOT_A_NUMBER.format("bob")),
    # And the number of a `Value` beside a `ComparisonOperator`.
    ("put-eq-value-bob", "put", {"a": _c("EQ", value=_n("bob"))}, NOT_A_NUMBER.format("bob")),
    ("update-eq-value-bob", "update", {"a": _c("EQ", value=_n("bob"))}, NOT_A_NUMBER.format("bob")),
    ("delete-eq-value-bob", "delete", {"a": _c("EQ", value=_n("bob"))}, NOT_A_NUMBER.format("bob")),
]

CONDOP = "1 validation error detected: ConditionalOperator can only be used when Filter or Expected has two or more elements"
EAV = "1 validation error detected: ExpressionAttributeValues can only be specified when using expressions"
EAN = "1 validation error detected: ExpressionAttributeNames can only be specified when using expressions"
SIZE = "1 validation error detected: ExpressionAttributeValues exceeds max size"
# 2 MiB and one byte in one value: over the size limit of ExpressionAttributeValues.
BIG = _s("x" * (2 * 1024 * 1024 + 1))
# The number `bob` in the `Value` of `a` beside a fault of another member, on
# a table name that no table carries: the other fault comes first.
# (id, write, members, message, marks)
NUMBER_BESIDE = [
    ("put-conditional-operator", "put", {"ConditionalOperator": "AND"}, CONDOP, ()),
    ("update-conditional-operator", "update", {"ConditionalOperator": "AND"}, CONDOP, ()),
    ("delete-conditional-operator", "delete", {"ConditionalOperator": "AND"}, CONDOP, ()),
    ("put-values-without-expression", "put", {"ExpressionAttributeValues": {":v": _s("x")}}, EAV, ()),
    ("update-names-without-expression", "update", {"ExpressionAttributeNames": {"#n": "x"}}, EAN, ()),
    ("delete-values-without-expression", "delete", {"ExpressionAttributeValues": {":v": _s("x")}}, EAV, ()),
    ("update-value-number", "update", {"ExpressionAttributeValues": {":v": _n("abc")}}, NOT_A_NUMBER.format("abc"), ()),
    ("update-add-a-string", "update", {"AttributeUpdates": {"c": {"Action": "ADD", "Value": _s("z")}}}, INVALID + "ADD action is not supported for the type S", ()),
    ("update-delete-a-number", "update", {"AttributeUpdates": {"c": {"Action": "DELETE", "Value": _n("1")}}}, INVALID + "DELETE action with value is not supported for the type N", ()),
    ("put-values-over-2-mib", "put", {"ExpressionAttributeValues": {":big": BIG}}, SIZE, ()),
    ("update-values-over-2-mib", "update", {"ExpressionAttributeValues": {":big": BIG}}, SIZE, ()),
    ("delete-values-over-2-mib", "delete", {"ExpressionAttributeValues": {":big": BIG}}, SIZE, ()),
]

# Shapes the checks accept: (id, Expected, whether the UpdateItem of k1 runs).
ACCEPTED = [
    ("eq-set", {"tags": _c("EQ", [{"SS": ["beta", "red"]}])}, True),
    ("ne-list", {"tags": _c("NE", [{"L": []}])}, True),
    ("begins-with-binary", {"bstore": _c("BEGINS_WITH", [{"B": b"\x01"}])}, True),
    ("contains-bool", {"s": _c("CONTAINS", [{"BOOL": True}])}, False),
    ("contains-null", {"s": _c("CONTAINS", [{"NULL": True}])}, False),
    ("value-without-operator-set", {"tags": {"Value": SS_A}}, False),
]

# An unknown operator in `a` beside a number that does not parse in a later
# entry: the service answered the enum text of the operator or the number,
# from one request to the next (2026-12-18, eight sends each, and 2026-12-24).
# ExtendDB answers the number, as ExtendDB 1.2.0 did. Beside a value of 33 levels in a later entry, alone or
# ahead of such a number, the service answered the enum text or the nesting
# text (2026-12-18, eight sends each), and ExtendDB answers the nesting text.
# These rows run on ExtendDB only.
EITHER_ENTRY = pytest.mark.skipif(_is_real_dynamodb(), reason="the service names either entry")
GT_SS = _c("GT", [SS_A])
EQ_X = _c("EQ", [_s("x")])
# Two or more entries, sent with PutItem, UpdateItem and DeleteItem: a field
# fault in `z` comes ahead of a value fault in `a`, and one invalid entry is
# found under AND and OR in either name order. Where two entries hold two
# different value faults, the service named either entry (#1881 rows 6 and 7
# on 2026-12-14), so only the EITHER_ENTRY rows hold two. (id,
# ConditionalOperator, Expected, message, marks)
TWO_ENTRIES = [
    ("z-exists-with-operator", None, {"a": GT_SS, "z": {**EQ_X, "Exists": True}}, INVALID + "Exists and ComparisonOperator cannot be used together for Attribute: z", ()),
    ("z-empty-entry", None, {"a": GT_SS, "z": {}}, INVALID + "Value must be provided when Exists is null for Attribute: z", ()),
    ("z-exists-false-with-value", None, {"a": GT_SS, "z": {"Exists": False, "Value": _s("x")}}, INVALID + "Value cannot be used when Exists is false for Attribute: z", ()),
    ("z-exists-true-without-value", None, {"a": GT_SS, "z": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: z", ()),
    ("z-exists-true-without-value-a-number", None, {"a": {"Value": _n("abc")}, "z": {"Exists": True}}, INVALID + "Value must be provided when Exists is true for Attribute: z", ()),
    ("z-value-and-list", None, {"a": GT_SS, "z": _c("EQ", [_s("x")], value=_s("x"))}, BOTH.format("z"), ()),
    ("z-operator-without-value", None, {"a": GT_SS, "z": _c("EQ")}, INVALID + "Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: z", ()),
    ("z-list-without-operator", None, {"a": GT_SS, "z": {"AttributeValueList": [_s("x")]}}, ONLY.format("z"), ()),
    ("z-operator-without-value-a-number", None, {"a": {"Value": _n("bob")}, "z": _c("EQ")}, INVALID + "Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: z", ()),
    ("b-value-and-list-a-number", None, {"a": _c("EQ", [_n("abc")]), "b": _c("EQ", [_s("x")], value=_s("x"))}, BOTH.format("b"), ()),
    ("z-list-without-operator-a-number", None, {"a": {"Value": _n("abc")}, "z": {"AttributeValueList": [_s("x")]}}, ONLY.format("z"), ()),
    ("a-unknown-operator-b-number", None, {"a": _c("FOO", [_s("x")]), "b": {"Value": _n("bob")}}, NOT_A_NUMBER.format("bob"), EITHER_ENTRY),
    ("a-unknown-operator-z-number", None, {"a": _c("FOO", [_s("x")]), "z": {"Value": _n("bob")}}, NOT_A_NUMBER.format("bob"), EITHER_ENTRY),
    ("a-lower-case-operator-b-number", None, {"a": _c("eq", [_s("x")]), "b": {"Value": _n("bob")}}, NOT_A_NUMBER.format("bob"), EITHER_ENTRY),
    ("a-unknown-operator-b-deep-then-number", None, {"a": _c("FOO", [_s("x")]), "b": _c("IN", [M33, _n("bob")])}, NEST, EITHER_ENTRY),
    ("a-unknown-operator-b-deep", None, {"a": _c("FOO", [_s("x")]), "b": {"Value": M33}}, NEST, EITHER_ENTRY),
    ("1881-row-5", "AND", {"x0": _c("LT", [{"BOOL": True}]), "x1": _c("LT", [{"BOOL": True}])}, TYPE.format("LT", "BOOL"), ()),
    ("and-invalid-first", "AND", {"a": GT_SS, "z": EQ_X}, TYPE.format("GT", "SS"), ()),
    ("and-invalid-second", "AND", {"a": EQ_X, "z": GT_SS}, TYPE.format("GT", "SS"), ()),
    ("or-invalid-first", "OR", {"a": GT_SS, "z": EQ_X}, TYPE.format("GT", "SS"), ()),
    ("or-invalid-second", "OR", {"a": EQ_X, "z": GT_SS}, TYPE.format("GT", "SS"), ()),
]


def _request(table, write, item, expected):
    key = KEYS[item]
    if write == "put":
        return {"TableName": table, "Item": dict(key), "Expected": expected}
    if write == "update":
        name, value = UPDATES[item]
        return {"TableName": table, "Key": key, "AttributeUpdates": {name: {"Action": "PUT", "Value": value}}, "Expected": expected}
    return {"TableName": table, "Key": key, "Expected": expected}


def _send(client, write, request):
    return {"put": client.put_item, "update": client.update_item, "delete": client.delete_item}[write](**request)


def _sorted_sets(item):
    """The item with each set in sorted order: the service returns a set's
    members in any order."""
    if item is None:
        return None
    return {name: {t: sorted(v) if t in ("SS", "NS", "BS") else v for t, v in value.items()} for name, value in item.items()}


def _stored(client, table, item):
    return _sorted_sets(client.get_item(TableName=table, Key=KEYS[item], ConsistentRead=True).get("Item"))


def _refused(client, write, request):
    with pytest.raises(ClientError) as ei:
        _send(client, write, request)
    response = ei.value.response
    return response["ResponseMetadata"]["HTTPStatusCode"], response["Error"]["Code"], response["Error"]["Message"]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}],
        key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
    ) as name:
        yield name


@pytest.mark.parametrize(("write", "item", "expected", "message"), [pytest.param(*row[1:], id=row[0]) for row in REFUSED])
def test_refused_and_the_item_stays(dynamodb_client, dynamodb_client_no_validation, table, write, item, expected, message):
    dynamodb_client.put_item(TableName=table, Item=ITEMS[item])
    answer = _refused(dynamodb_client_no_validation, write, _request(table, write, item, expected))
    assert answer == (400, "ValidationException", message)
    assert _stored(dynamodb_client, table, item) == _sorted_sets(ITEMS[item])


@pytest.mark.parametrize("write", ["put", "update", "delete"])
@pytest.mark.parametrize(
    ("conditional_operator", "expected", "message"),
    [pytest.param(*row[1:4], marks=row[4], id=row[0]) for row in TWO_ENTRIES],
)
def test_two_entries_refused_and_the_item_stays(
    dynamodb_client, dynamodb_client_no_validation, table, write, conditional_operator, expected, message
):
    dynamodb_client.put_item(TableName=table, Item=ITEMS["k1"])
    request = _request(table, write, "k1", expected)
    if conditional_operator:
        request["ConditionalOperator"] = conditional_operator
    answer = _refused(dynamodb_client_no_validation, write, request)
    assert answer == (400, "ValidationException", message)
    assert _stored(dynamodb_client, table, "k1") == _sorted_sets(ITEMS["k1"])


@pytest.mark.parametrize(("write", "expected", "message"), [pytest.param(*row[1:], id=row[0]) for row in MISSING])
def test_refused_on_a_table_that_does_not_exist(dynamodb_client_no_validation, write, expected, message):
    missing = f"extenddb-test-missing-{uuid.uuid4().hex[:12]}"
    answer = _refused(dynamodb_client_no_validation, write, _request(missing, write, "k1", expected))
    assert answer == (400, "ValidationException", message)


@pytest.mark.parametrize(
    ("write", "members", "message"), [pytest.param(*row[1:4], marks=row[4], id=row[0]) for row in NUMBER_BESIDE]
)
def test_a_number_comes_after_the_other_members(dynamodb_client_no_validation, write, members, message):
    missing = f"extenddb-test-missing-{uuid.uuid4().hex[:12]}"
    request = {**_request(missing, write, "k1", {"a": {"Value": _n("bob")}}), **members}
    answer = _refused(dynamodb_client_no_validation, write, request)
    if not answer[2].endswith(message.removeprefix("1 validation error detected: ")):
        pytest.fail(f"not the fault of the other member: {answer}")
    assert answer == (400, "ValidationException", message)


@pytest.mark.parametrize(("expected", "runs"), [pytest.param(*row[1:], id=row[0]) for row in ACCEPTED])
def test_accepted_shapes_are_evaluated(dynamodb_client, dynamodb_client_no_validation, table, expected, runs):
    dynamodb_client.put_item(TableName=table, Item=ITEMS["k1"])
    request = _request(table, "update", "k1", expected)
    if runs:
        _send(dynamodb_client_no_validation, "update", request)
        after = {**ITEMS["k1"], "s": _s("gamma")}
    else:
        answer = _refused(dynamodb_client_no_validation, "update", request)
        assert answer == (400, "ConditionalCheckFailedException", "The conditional request failed")
        after = ITEMS["k1"]
    assert _stored(dynamodb_client, table, "k1") == _sorted_sets(after)
