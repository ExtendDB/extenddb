# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A number written as an operand of a condition, a filter or a key condition.

Amazon DynamoDB has no number token there and refuses it with a syntax error
at the number, before it looks up the table. The `near` text runs from the
token before the number to the token after it, and keeps the white space that
follows a number at the end of the expression. A number that starts with `0`
and has more digits is read as `0` and then the digits after it, so `007` is
the token `0` with near text up to the second `0`. A number in brackets is a
list index and is served. PutItem, UpdateItem and DeleteItem put "1
validation error detected: " ahead of the text. Measured in us-east-1 on
2026-11-24 and 2026-12-25, each request twice, on a table that does not exist.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

MISSING = f"extenddb-test-missing-{uuid.uuid4().hex[:12]}"
COUNT = "1 validation error detected: "
NAMES = {"#v": "v"}
VALUES = {":v": {"S": "x"}}


def _syntax(member: str, token: str, near: str) -> str:
    return f'Invalid {member}: Syntax error; token: "{token}", near: "{near}"'


CONDITIONS = [
    ("eq", "#v = 1", "1", "= 1"),
    ("size", "size(#v) > 0", "0", "> 0"),
    ("after-and", "#v = :v AND #v = 1", "1", "= 1"),
    ("left", "1 = #v", "1", "1 ="),
    ("alone", "1", "1", "1"),
    ("between-low", "#v BETWEEN 1 AND 2", "1", "BETWEEN 1 AND"),
    ("between-high", "#v BETWEEN :v AND 2", "2", "AND 2"),
    ("in", "#v IN (:v, 1)", "1", ", 1)"),
    ("call", "contains(#v, 1)", "1", ", 1)"),
    ("call-first", "attribute_exists(1)", "1", "(1)"),
    ("two-digits", "#v = 12 AND #v = :v", "12", "= 12 AND"),
    ("leading-zero", "#v = 007", "0", "= 00"),
    ("leading-zero-digits", "#v = 012", "0", "= 012"),
    ("leading-zero-long", "#v = 0123", "0", "= 0123"),
    ("zero-trailing-space", "#v = 0 ", "0", "= 0 "),
    ("zero-left", "0 = #v", "0", "0 ="),
    ("leading-zero-left", "007 = #v", "0", "00"),
    ("trailing-space", "#v = 1 ", "1", "= 1 "),
    ("letters-after", "#v = 1abc", "1", "= 1abc"),
]

KEY_CONDITIONS = [
    ("key-eq", "pk = 1", "1", "= 1"),
    ("key-sort", "pk = :v AND sk = 1", "1", "= 1"),
    ("key-between", "pk = :v AND sk BETWEEN 1 AND 2", "1", "BETWEEN 1 AND"),
    ("key-begins-with", "pk = :v AND begins_with(sk, 1)", "1", ", 1)"),
    ("key-left", "1 = pk", "1", "1 ="),
    ("key-leading-zero", "pk = 007", "0", "= 00"),
    ("key-leading-zero-digits", "pk = :v AND sk = 0123", "0", "= 0123"),
    ("key-zero-trailing-space", "pk = 0 ", "0", "= 0 "),
    ("key-ne", "pk <> 1", "1", "<> 1"),
    ("key-sort-ne", "pk = :v AND sk <> 1", "1", "<> 1"),
    ("key-contains", "pk = :v AND contains(sk, 1)", "1", ", 1)"),
    ("key-attribute-exists", "pk = :v AND attribute_exists(1)", "1", "(1)"),
]


def _refused(call, **request):
    with pytest.raises(ClientError) as exc_info:
        call(TableName=MISSING, **request)
    error = exc_info.value.response["Error"]
    return error["Code"], error["Message"]


@pytest.mark.parametrize(("case", "expression", "token", "near"), CONDITIONS,
                         ids=[c[0] for c in CONDITIONS])
def test_number_in_a_condition(dynamodb_client, case, expression, token, near):
    names = {"ExpressionAttributeNames": NAMES, "ExpressionAttributeValues": VALUES}
    assert _refused(dynamodb_client.scan, FilterExpression=expression, **names) == (
        "ValidationException", _syntax("FilterExpression", token, near))
    assert _refused(dynamodb_client.query, KeyConditionExpression="pk = :v",
                    FilterExpression=expression, **names) == (
        "ValidationException", _syntax("FilterExpression", token, near))
    counted = ("ValidationException", COUNT + _syntax("ConditionExpression", token, near))
    assert _refused(dynamodb_client.put_item, Item={"pk": {"S": "p"}},
                    ConditionExpression=expression, **names) == counted
    assert _refused(dynamodb_client.delete_item, Key={"pk": {"S": "p"}},
                    ConditionExpression=expression, **names) == counted
    assert _refused(dynamodb_client.update_item, Key={"pk": {"S": "p"}},
                    UpdateExpression="SET #v = :v", ConditionExpression=expression,
                    **names) == counted


@pytest.mark.parametrize(("case", "expression", "token", "near"), KEY_CONDITIONS,
                         ids=[c[0] for c in KEY_CONDITIONS])
def test_number_in_a_key_condition(dynamodb_client, case, expression, token, near):
    assert _refused(dynamodb_client.query, KeyConditionExpression=expression,
                    ExpressionAttributeValues=VALUES) == (
        "ValidationException", _syntax("KeyConditionExpression", token, near))


def test_number_in_brackets_is_a_list_index(dynamodb_client):
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.scan(TableName=MISSING, FilterExpression="#v[1] = :v",
                             ExpressionAttributeNames=NAMES, ExpressionAttributeValues=VALUES)
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == (
        "ResourceNotFoundException", "Requested resource not found")
