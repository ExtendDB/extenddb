# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A `TableName` ARN in a PutItem, UpdateItem or DeleteItem that the service
reads in its older form.

The service reads such a request in its older form when the members the
operation reads hold 128 JSON levels or more. Each body here carries the
`Expected` value `{"data": {"Value": <100 maps>}, "other": {"Value": {"S": "a"}}}`,
204 JSON levels, and names a table that no table carries. The service words a
fault of a `TableName` ARN in the caller's account as DescribeTable words it:
`1 validation error detected: Invalid resource type in '<arn>'`, `Invalid AWS
region in '<arn>'` and `Invalid vendor code in '<arn>'` with no location, and it
counts the table segment's length in UTF-16 code units. A shallower request
gets the `at 'tableName'` frame. A member fault and a value of the wrong JSON
type come before the ARN fault. An `Expected` `Exists` string that the service
reads as a boolean, such as `"yes"` or `"F"`, is not of the wrong type.

Measured in us-east-1 on 2026-12-18 and 2026-12-19, each request twice with the
same answer.
Dual-target: runs against the service and against ExtendDB on every backend.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest

from conftest import _is_real_dynamodb
from raw_signed_request import client_post

FRAME = (
    "Valid ARN format is "
    "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
    "where Resource name must have length less than or equal to 255, "
    "Resource name must have length greater than or equal to 3, "
    "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
)
SHORT = "Table name of ARN must have length greater than or equal to 3"
LONG = "Table name of ARN must have length less than or equal to 255"
PATTERN = "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
OPS = ("PutItem", "UpdateItem", "DeleteItem")


def _deep(wrappers: int) -> dict:
    value: dict = {"S": "leaf"}
    for _ in range(wrappers):
        value = {"M": {"n": value}}
    return value


@pytest.fixture(scope="module")
def place(dynamodb_client) -> dict:
    """The caller's account and region, and a table name that no table carries."""
    region = dynamodb_client.meta.region_name
    if _is_real_dynamodb():
        account = boto3.client("sts", region_name=region).get_caller_identity()["Account"]
    else:
        account = os.environ.get("EXTENDDB_TEST_ACCOUNT_ID", "").strip()
        if not account:
            pytest.fail("MISCONFIGURED: EXTENDDB_TEST_ACCOUNT_ID is unset (set by devtools/run-tests)")
    return {"account": account, "region": region, "name": "missing-" + uuid.uuid4().hex[:12]}


# Each row: an id, the ARN built from (account, region, name), and the answer
# as ("named", segment) for `Invalid <segment> in '<arn>'`, or ("at", clause)
# for the `at 'tableName'` frame.
ARNS = [
    ("tabl", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:tabl/{n}", ("named", "resource type")),
    ("backup", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:backup/{n}", ("named", "resource type")),
    ("stream", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:stream/{n}", ("named", "resource type")),
    ("Table", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:Table/{n}", ("named", "resource type")),
    (
        "import",
        lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:import/01700000000000-abcdef12",
        ("named", "resource type"),
    ),
    (
        "global-table",
        lambda a, r, n: f"arn:aws:dynamodb::{a}:global-table/{n}",
        ("named", "AWS region"),
    ),
    (
        "backup-bad-region",
        lambda a, r, n: f"arn:aws:dynamodb:US_east:{a}:backup/{n}",
        ("named", "AWS region"),
    ),
    ("bad-region", lambda a, r, n: f"arn:aws:dynamodb:US_east:{a}:table/{n}", ("named", "AWS region")),
    ("vendor", lambda a, r, n: f"arn:aws:s3:{r}:{a}:table/{n}", ("named", "vendor code")),
    ("index", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table/{n}/index/i1", ("at", FRAME)),
    ("no-slash", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table", ("at", FRAME)),
    ("few-fields", lambda a, r, n: "arn:aws:dynamodb", ("at", FRAME)),
    ("two-slashes", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:backup/{n}/x", ("at", FRAME)),
    ("empty-partition", lambda a, r, n: f"arn::dynamodb:{r}:{a}:backup/{n}", ("at", FRAME)),
    ("short", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table/ab", ("at", SHORT)),
    ("long", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table/{'a' * 256}", ("at", LONG)),
    ("pattern", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table/a!b", ("at", PATTERN)),
    # 2 UTF-16 code units in 4 bytes: short in this form, outside the pattern below it.
    ("two-units", lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table/éé", ("at", SHORT)),
    # 200 UTF-16 code units in 400 bytes: outside the pattern in this form, long below it.
    (
        "200-units",
        lambda a, r, n: f"arn:aws:dynamodb:{r}:{a}:table/{chr(0xE9) * 200}",
        ("at", PATTERN),
    ),
]


def _arn(place: dict, build) -> str:
    return build(place["account"], place["region"], place["name"])


def _message(arn: str, answer: tuple[str, str]) -> str:
    kind, text = answer
    if kind == "named":
        return f"1 validation error detected: Invalid {text} in '{arn}'"
    return (
        f"1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy "
        f"constraint: {text}"
    )


def _body(operation: str, arn: str, deep: bool = True, **members) -> dict:
    body = {"TableName": arn, ("Item" if operation == "PutItem" else "Key"): {"pk": {"S": "a"}}}
    if deep:
        body["Expected"] = {"data": {"Value": _deep(100)}, "other": {"Value": {"S": "a"}}}
    body.update(members)
    return body


def _answer(client, operation: str, body: dict) -> tuple[int, str, str]:
    status, doc = client_post(client, operation, body)
    return status, doc.get("__type", "").split("#")[-1], doc.get("message", doc.get("Message"))


@pytest.mark.parametrize("operation", OPS)
@pytest.mark.parametrize(("arn_id", "build", "answer"), ARNS, ids=[row[0] for row in ARNS])
def test_the_older_form_words_a_table_arn_as_describe_table(
    dynamodb_client, place, operation, arn_id, build, answer
):
    arn = _arn(place, build)
    got = _answer(dynamodb_client, operation, _body(operation, arn))
    assert got == (400, "ValidationException", _message(arn, answer))


@pytest.mark.parametrize(("arn_id", "build", "answer"), ARNS, ids=[row[0] for row in ARNS])
def test_describe_table_gives_the_same_answer(dynamodb_client, place, arn_id, build, answer):
    arn = _arn(place, build)
    got = _answer(dynamodb_client, "DescribeTable", {"TableName": arn})
    assert got == (400, "ValidationException", _message(arn, answer))


def test_a_shallower_request_keeps_the_table_name_frame(dynamodb_client, place):
    arn = _arn(place, ARNS[0][1])
    got = _answer(dynamodb_client, "PutItem", _body("PutItem", arn, deep=False))
    assert got == (400, "ValidationException", _message(arn, ("at", "Invalid resource type")))


@pytest.mark.parametrize(
    ("operation", "members", "fault"),
    [
        (
            "PutItem",
            {"ReturnValues": "BOGUS"},
            "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must "
            "satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]",
        ),
        (
            "UpdateItem",
            {"ReturnValues": "BOGUS"},
            "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must "
            "satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]",
        ),
        (
            "DeleteItem",
            {"ConditionalOperator": "XOR"},
            "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: Member must "
            "satisfy enum value set: [OR, AND]",
        ),
    ],
    ids=["put-returnvalues", "update-returnvalues", "delete-conditionaloperator"],
)
def test_a_member_fault_comes_before_the_arn(dynamodb_client, place, operation, members, fault):
    for build in (ARNS[0][1], ARNS[5][1], ARNS[8][1]):
        arn = _arn(place, build)
        got = _answer(dynamodb_client, operation, _body(operation, arn, **members))
        assert got == (400, "ValidationException", f"1 validation error detected: {fault}")


@pytest.mark.parametrize("operation", OPS)
def test_a_value_of_the_wrong_json_type_comes_before_the_arn(dynamodb_client, place, operation):
    arn = _arn(place, ARNS[0][1])
    member = "Item" if operation == "PutItem" else "Key"
    status, code, text = _answer(
        dynamodb_client, operation, _body(operation, arn, **{member: {"pk": {"S": 5}}})
    )
    assert (status, code) == (400, "SerializationException"), text
    # ExtendDB words a type fault with serde_json's text (#1012).
    if _is_real_dynamodb():
        assert text == "NUMBER_VALUE cannot be converted to String"


# Each row: the `Exists` value beside the ARN, and the service's text for a
# `SerializationException`, or None where it answered the ARN fault.
EXISTS = [
    ("yes", None),
    ("true", None),
    ("false", None),
    ("F", None),
    ("0", None),
    ("", "Unexpected token received from parser"),
    ("abc", "Unexpected token received from parser"),
    (1, "NUMBER_VALUE cannot be converted to Boolean"),
]


@pytest.mark.parametrize("operation", OPS)
@pytest.mark.parametrize(("exists", "refused"), EXISTS, ids=[repr(row[0]) for row in EXISTS])
def test_an_exists_string_read_as_a_boolean_is_not_a_wrong_type(
    dynamodb_client, place, operation, exists, refused
):
    arn = _arn(place, ARNS[0][1])
    expected = {"data": {"Value": _deep(100)}, "other": {"Value": {"S": "a"}, "Exists": exists}}
    status, code, text = _answer(
        dynamodb_client, operation, _body(operation, arn, deep=False, Expected=expected)
    )
    if refused is None:
        assert (status, code, text) == (
            400,
            "ValidationException",
            _message(arn, ("named", "resource type")),
        )
        return
    assert (status, code) == (400, "SerializationException"), text
    # ExtendDB words a type fault with serde_json's text (#1012).
    if _is_real_dynamodb():
        assert text == refused
