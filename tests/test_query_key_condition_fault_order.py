# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A KeyConditionExpression gets the first fault in written order.

Amazon DynamoDB reports a syntax error or redundant parentheses first. Then it
walks the key condition in written order and reports the first bare reserved
word, undefined `#name`, undefined `:value`, list index out of range or operand
of the wrong type. An
`OR`, a `NOT`, an `IN`, the operator count and the key condition rules come
after that walk. Each row was sent to Amazon DynamoDB in us-east-1 twice on
2026-12-24, on a table with pk (S) HASH and sk (S) RANGE, and got the same
answer both times. Dual-target.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

K = "Invalid KeyConditionExpression: "
RESERVED = K + "Attribute name is a reserved keyword; reserved keyword: name"
NOPE = K + "An expression attribute value used in expression is not defined; attribute value: :nope"
VALUE_A = K + "An expression attribute value used in expression is not defined; attribute value: :a"
NAME_U = K + "An expression attribute name used in the document path is not defined; attribute name: #u"
SIZE_N = K + "Incorrect operand type for operator or function; operator or function: size, operand type: N"
BEGINS_WITH_N = (
    K + "Incorrect operand type for operator or function; operator or function: begins_with, operand type: N"
)
INDEX = K + "List index is not within the allowable range; index: [2147483648]"
OPERAND = K + "Incorrect operand type for operator or function; operator or function: {}, operand type: {}"
NOT_THIS_WAY = K + "The function is not allowed to be used this way in an expression; function: attribute_exists"
REDUNDANT = K + "The expression has redundant parentheses;"
SYNTAX_EQ = K + 'Syntax error; token: "=", near: ":p ="'
VALUES = {
    ":p": {"S": "a"},
    ":s": {"S": "b"},
    ":c": {"S": "c"},
    ":b": {"S": "b"},
    ":n": {"N": "1"},
    ":t": {"BOOL": True},
    ":l": {"L": []},
}

ROWS = [
    ("pk = :p OR sk = :nope", NOPE),
    ("NOT pk = :nope", NOPE),
    ("pk = :p AND sk IN (:s, :nope)", NOPE),
    ("pk = :nope AND name = :s", NOPE),
    ("(pk = :nope) AND name = :s", NOPE),
    ("pk = :p AND sk = :nope AND name = :s", NOPE),
    ("pk = :a AND name = :s", VALUE_A),
    ("#u = :p AND name = :s", NAME_U),
    ("pk = :p AND #u = :s AND name = :c", NAME_U),
    ("pk = :p OR #u = :s", NAME_U),
    ("pk = :p AND #u.name = :s", NAME_U),
    ("pk = :p AND sk = #u", NAME_U),
    ("pk = :p AND attribute_exists(#u)", NAME_U),
    ("pk = :p AND foo(sk, :nope)", NOPE),
    ("pk = :nope OR " + " OR ".join(["name = :p"] * 150), NOPE),
    ("size(:n) = :b AND name = :c", SIZE_N),
    ("pk = :p AND size(:n) = :b AND name = :c", SIZE_N),
    ("pk = :p AND size(:n) = :nope", SIZE_N),
    ("begins_with(sk, :n) AND pk = :nope", BEGINS_WITH_N),
    ("pk = :p AND sk[2147483648] = :nope", INDEX),
    ("name = :s AND pk = :nope", RESERVED),
    ("name = :p AND #u = :s", RESERVED),
    ("pk = :p OR name = :s", RESERVED),
    ("pk = :p AND sk.name = :s", RESERVED),
    ("pk = :p AND begins_with(name, :s)", RESERVED),
    ("pk = :p AND attribute_exists(name)", RESERVED),
    ("name IN (" + ", ".join([":p"] * 101) + ")", RESERVED),
    ("name = :p =", SYNTAX_EQ),
    ("pk = :p AND sk.#u.name = :s", NAME_U),
    ("pk = :p AND sk < :t", OPERAND.format("<", "BOOL")),
    ("pk = :p OR sk < :t", OPERAND.format("<", "BOOL")),
    ("NOT sk < :t", OPERAND.format("<", "BOOL")),
    ("sk < :t AND pk = :nope", OPERAND.format("<", "BOOL")),
    ("pk = :p AND sk BETWEEN :t AND :s", OPERAND.format("BETWEEN", "BOOL")),
    ("pk = :p AND sk > :l", OPERAND.format(">", "L")),
    ("pk = :p AND begins_with(sk, attribute_exists(sk))", NOT_THIS_WAY),
    ("((pk = :p)) AND name = :s", REDUNDANT),
    ("((pk = :nope)) AND name = :s", REDUNDANT),
    ("name = :s AND ((sk = :s))", REDUNDANT),
    ("((name = :s))", REDUNDANT),
    ("name = :s AND pk = :p AND (((sk = :s)))", REDUNDANT),
    ("pk = :p AND sk < :t AND ((name = :s))", REDUNDANT),
    ("NOT " * 151 + "name = :p", RESERVED),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        yield name


@pytest.mark.parametrize(("expression", "message"), ROWS)
def test_query_reports_the_first_fault_written(dynamodb_client, table, expression, message):
    request = {"TableName": table, "KeyConditionExpression": expression}
    used = {k: v for k, v in VALUES.items() if k in expression.replace(":nope", "")}
    if used:
        request["ExpressionAttributeValues"] = used
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.query(**request)
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert err["Message"] == message
