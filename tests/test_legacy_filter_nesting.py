# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the nesting depth of ScanFilter and QueryFilter values.

A value in a condition's AttributeValueList may hold 32 maps or lists around
its leaf, one level more than a stored attribute. A value of 33 levels is
refused with the item nesting text before the table is looked up, so a table
that does not exist gets the same answer. An empty map or list at the bottom
counts as a level. Within a condition each value in list order gets its number
check, then its depth check; then come the operator, the value count and the
value types. A value with a fault of its own (an empty or duplicate set, a
NULL of false) is reported ahead of the depth of a later value in the same
condition. The depth is also checked ahead of the KeyConditions checks, a QueryFilter on a key
attribute, the index lookup and the ExclusiveStartKey checks.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected value was measured on the service (2026-12-10).
Tables use the ``extenddb-measure-lfn-`` prefix and are deleted at the end.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

NESTED = (
    "Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)
LEAF = {"S": "leaf"}
ONE = {"N": "1"}
KEY = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p0"}]}}


def in_maps(levels: int, leaf: dict = LEAF) -> dict:
    value = leaf
    for _ in range(levels):
        value = {"M": {"n": value}}
    return value


def in_lists(levels: int, leaf: dict = ONE) -> dict:
    value = leaf
    for _ in range(levels):
        value = {"L": [value]}
    return value


def mixed(levels: int) -> dict:
    value = LEAF
    for i in range(levels):
        value = {"L": [value]} if i % 2 == 0 else {"M": {"n": value}}
    return value


def cond(op: str, *values: dict) -> dict:
    return {"ComparisonOperator": op, "AttributeValueList": list(values)}


@pytest.fixture(scope="module")
def table(dynamodb_client_no_validation):
    client = dynamodb_client_no_validation
    name = f"extenddb-measure-lfn-{uuid.uuid4().hex[:12]}"
    client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    )
    try:
        wait_for_active(client, name)
        for pk, sk, a in (("p0", "s1", "1"), ("p0", "s2", "2"), ("p1", "s1", "3")):
            client.put_item(
                TableName=name,
                Item={"pk": {"S": pk}, "sk": {"S": sk}, "a": {"N": a}},
            )
        yield name
    finally:
        try:
            client.delete_table(TableName=name)
        except ClientError:
            pass


@pytest.fixture(scope="module")
def missing() -> str:
    return f"extenddb-measure-lfn-missing-{uuid.uuid4().hex[:12]}"


def refusal(call) -> str:
    with pytest.raises(ClientError) as excinfo:
        call()
    err = excinfo.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


SERVED = [
    pytest.param(in_maps(31), id="maps-31"),
    pytest.param(in_maps(32), id="maps-32"),
    pytest.param(in_lists(31), id="lists-31"),
    pytest.param(in_lists(32), id="lists-32"),
    pytest.param(mixed(32), id="mixed-32"),
    pytest.param({"M": {"x": in_maps(30), "y": in_maps(31)}}, id="wide-32"),
]

REFUSED = [
    pytest.param(in_maps(33), id="maps-33"),
    pytest.param(in_lists(33), id="lists-33"),
    pytest.param(mixed(33), id="mixed-33"),
    pytest.param(in_maps(32, {"M": {}}), id="maps-32-around-empty-map"),
    pytest.param(in_lists(32, {"L": []}), id="lists-32-around-empty-list"),
    pytest.param({"M": {"x": in_maps(31), "y": in_maps(32)}}, id="wide-33"),
    pytest.param(in_maps(34), id="maps-34"),
]


@pytest.mark.parametrize("value", SERVED)
def test_scan_serves_a_value_of_32_levels(dynamodb_client_no_validation, table, value):
    resp = dynamodb_client_no_validation.scan(
        TableName=table, ScanFilter={"a": cond("EQ", value)}
    )
    assert (resp["Count"], resp["ScannedCount"]) == (0, 3)


@pytest.mark.parametrize("value", SERVED)
def test_query_serves_a_value_of_32_levels(dynamodb_client_no_validation, table, value):
    resp = dynamodb_client_no_validation.query(
        TableName=table, KeyConditions=KEY, QueryFilter={"a": cond("EQ", value)}
    )
    assert (resp["Count"], resp["ScannedCount"]) == (0, 2)


@pytest.mark.parametrize("value", REFUSED)
@pytest.mark.parametrize("target", ["table", "missing"])
def test_scan_refuses_a_value_of_33_levels(
    dynamodb_client_no_validation, table, missing, target, value
):
    name = table if target == "table" else missing
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.scan(
                TableName=name, ScanFilter={"a": cond("EQ", value)}
            )
        )
        == NESTED
    )


@pytest.mark.parametrize("value", REFUSED)
@pytest.mark.parametrize("target", ["table", "missing"])
def test_query_refuses_a_value_of_33_levels(
    dynamodb_client_no_validation, table, missing, target, value
):
    name = table if target == "table" else missing
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.query(
                TableName=name, KeyConditions=KEY, QueryFilter={"a": cond("EQ", value)}
            )
        )
        == NESTED
    )


DEEP = in_maps(33)
BAD_NUMBER = {"N": "bob"}
BOB = "The parameter cannot be converted to a numeric value: bob"

AHEAD_OF_THE_CONDITION_CHECKS = [
    pytest.param({"a": cond(op, DEEP)}, id=op)
    for op in (
        "NE",
        "IN",
        "CONTAINS",
        "NOT_CONTAINS",
        "BEGINS_WITH",
        "LT",
        "LE",
        "GT",
        "GE",
        "NULL",
        "NOT_NULL",
        "BADOP",
    )
] + [
    pytest.param({"a": cond("BETWEEN", DEEP, DEEP)}, id="BETWEEN"),
    pytest.param({"a": cond("BETWEEN", in_lists(33), in_lists(33))}, id="BETWEEN-lists"),
    pytest.param({"a": cond("EQ", DEEP, DEEP)}, id="EQ-two-values"),
    pytest.param({"a": cond("IN", {"S": "x"}, DEEP)}, id="IN-mixed-types"),
    pytest.param({"a": cond("IN", in_maps(1), DEEP)}, id="IN-second-value"),
    pytest.param({"a": cond("EQ", {"S": "x"}), "z": cond("EQ", DEEP)}, id="later-condition"),
]


@pytest.mark.parametrize("scan_filter", AHEAD_OF_THE_CONDITION_CHECKS)
def test_the_depth_comes_ahead_of_the_condition_checks(
    dynamodb_client_no_validation, missing, scan_filter
):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.scan(TableName=missing, ScanFilter=scan_filter)
        )
        == NESTED
    )


def test_the_depth_comes_after_or_with_conditional_operator(
    dynamodb_client_no_validation, missing
):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.scan(
                TableName=missing,
                ConditionalOperator="OR",
                ScanFilter={"a": cond("EQ", {"S": "x"}), "z": cond("EQ", DEEP)},
            )
        )
        == NESTED
    )


@pytest.mark.parametrize("value", [in_maps(33, {"N": "bob"}), in_lists(33, {"N": "bob"})])
def test_a_malformed_number_at_the_bottom_comes_first(
    dynamodb_client_no_validation, missing, value
):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.scan(
                TableName=missing, ScanFilter={"a": cond("EQ", value)}
            )
        )
        == BOB
    )


INVALID = "One or more parameter values were invalid: "
EMPTY_SS = INVALID + "An string set  may not be empty"
EMPTY_NS = INVALID + "An number set  may not be empty"
EMPTY_BS = INVALID + "Binary sets should not be empty"
NULL_FALSE = INVALID + "Null attribute value types must have the value of true"

VALUE_ORDER = [
    pytest.param(cond("IN", DEEP, BAD_NUMBER), NESTED, id="deep-then-number"),
    pytest.param(cond("IN", {"S": "x"}, DEEP, BAD_NUMBER), NESTED, id="third-value-number"),
    pytest.param(cond("BETWEEN", DEEP, BAD_NUMBER), NESTED, id="BETWEEN-deep-then-number"),
    pytest.param(cond("EQ", in_lists(33), BAD_NUMBER), NESTED, id="lists-then-number"),
    pytest.param(cond("IN", BAD_NUMBER, DEEP), BOB, id="number-then-deep"),
] + [
    pytest.param(cond("IN", first, DEEP), message, id=f"{name}-then-deep")
    for name, first, message in (
        ("empty-SS", {"SS": []}, EMPTY_SS),
        ("empty-NS", {"NS": []}, EMPTY_NS),
        ("empty-BS", {"BS": []}, EMPTY_BS),
        ("NULL-false", {"NULL": False}, NULL_FALSE),
        ("empty-SS-in-M", {"M": {"k": {"SS": []}}}, EMPTY_SS),
        ("empty-SS-in-L", {"L": [{"SS": []}]}, EMPTY_SS),
    )
]


@pytest.mark.parametrize("operation", ["scan", "query"])
@pytest.mark.parametrize(("condition", "message"), VALUE_ORDER)
def test_each_value_is_checked_for_numbers_then_depth_in_list_order(
    dynamodb_client_no_validation, missing, operation, condition, message
):
    client = dynamodb_client_no_validation
    if operation == "scan":
        call = lambda: client.scan(TableName=missing, ScanFilter={"a": condition})
    else:
        call = lambda: client.query(
            TableName=missing, KeyConditions=KEY, QueryFilter={"a": condition}
        )
    assert refusal(call) == message


def test_the_depth_comes_ahead_of_the_index_lookup(dynamodb_client_no_validation, table):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.scan(
                TableName=table, IndexName="nope", ScanFilter={"a": cond("EQ", DEEP)}
            )
        )
        == NESTED
    )


def test_the_depth_comes_ahead_of_the_start_key(dynamodb_client_no_validation, missing):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.scan(
                TableName=missing,
                ExclusiveStartKey={"pk": {"N": "bob"}, "sk": {"S": "s"}},
                ScanFilter={"a": cond("EQ", DEEP)},
            )
        )
        == NESTED
    )


@pytest.mark.parametrize(
    "key_conditions",
    [
        pytest.param({"pk": cond("BEGINS_WITH", ONE)}, id="key-value-type"),
        pytest.param({"pk": cond("NE", {"S": "p0"})}, id="key-operator"),
        pytest.param({"pk": cond("EQ", BAD_NUMBER)}, id="key-number"),
        pytest.param(None, id="no-key-condition"),
    ],
)
def test_the_query_depth_comes_ahead_of_the_key_conditions(
    dynamodb_client_no_validation, missing, key_conditions
):
    extra = {} if key_conditions is None else {"KeyConditions": key_conditions}
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.query(
                TableName=missing, QueryFilter={"a": cond("EQ", DEEP)}, **extra
            )
        )
        == NESTED
    )


def test_the_query_depth_comes_ahead_of_a_filter_on_a_key_attribute(
    dynamodb_client_no_validation, table
):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.query(
                TableName=table, KeyConditions=KEY, QueryFilter={"sk": cond("EQ", DEEP)}
            )
        )
        == NESTED
    )


def test_the_query_depth_comes_ahead_of_an_invalid_select(dynamodb_client_no_validation, missing):
    assert (
        refusal(
            lambda: dynamodb_client_no_validation.query(
                TableName=missing,
                Select="BAD",
                KeyConditions=KEY,
                QueryFilter={"a": cond("EQ", DEEP)},
            )
        )
        == NESTED
    )


def test_the_stored_items_are_unchanged(dynamodb_client_no_validation, table):
    client = dynamodb_client_no_validation
    refusal(lambda: client.scan(TableName=table, ScanFilter={"a": cond("EQ", DEEP)}))
    refusal(
        lambda: client.query(
            TableName=table, KeyConditions=KEY, QueryFilter={"a": cond("EQ", DEEP)}
        )
    )
    items = client.scan(TableName=table, ConsistentRead=True)["Items"]
    assert sorted((i["pk"]["S"], i["sk"]["S"], i["a"]["N"]) for i in items) == [
        ("p0", "s1", "1"),
        ("p0", "s2", "2"),
        ("p1", "s1", "3"),
    ]
