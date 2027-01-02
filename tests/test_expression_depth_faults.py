# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Faults in expressions whose function calls nest past 150 levels.

Amazon DynamoDB reads such an expression to the end and answers its first
fault, as it does for a shallow one: a nested ``list_append``, an unknown
function name, an undefined ``:value``, ``size`` of a number. Measured in
us-east-1 on 2026-12-24 at 150, 151 and 300 levels, each request twice with
the same answer, with UpdateItem and Scan on a table keyed on ``pk`` and
``sk``. ExtendDB stops its parse at ``max_expression_depth`` (150), so these
used to answer ``expression nesting depth exceeded`` or name the call at the
limit.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

KEY = {"pk": {"S": "k"}, "sk": {"S": "s"}}
LIST = {":v": {"L": []}}
NUMBER = {":n": {"N": "1"}}
NESTED_LIST_APPEND = "The function is not allowed to be used this way in an expression; function: list_append"
NO_FOO = "Invalid function name; function: foo"
UNDEFINED_U = "An expression attribute value used in expression is not defined; attribute value: :u"
RESERVED_OUT = "Attribute name is a reserved keyword; reserved keyword: out"
SIZE_OF_N = "Incorrect operand type for operator or function; operator or function: size, operand type: N"


def nest(call: str, levels: int, inner: str) -> str:
    return call * levels + inner + ")" * levels


def list_appends(levels: int, inner: str = ":v") -> str:
    return nest("list_append(a, ", levels, inner)


def if_not_exists(levels: int, inner: str = ":v") -> str:
    return nest("if_not_exists(a, ", levels, inner)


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


UPDATES = [
    ("SET a = " + list_appends(151), LIST, NESTED_LIST_APPEND),
    ("SET a = " + nest("foo(", 151, ":u"), None, UNDEFINED_U),
    ("SET a = " + nest("foo(", 151, ":v"), LIST, NO_FOO),
    ("SET a = " + list_appends(75, if_not_exists(76)), LIST, NESTED_LIST_APPEND),
    ("SET a = " + if_not_exists(75, list_appends(76)), LIST, NESTED_LIST_APPEND),
    ("SET a = " + if_not_exists(150, "foo(:v)"), LIST, NO_FOO),
    ("SET a = " + if_not_exists(151, ":u"), LIST, UNDEFINED_U),
    ("SET a = " + if_not_exists(150, "list_append(a, :v)"), LIST, NESTED_LIST_APPEND),
    ("SET a = " + if_not_exists(150, "list_append(a, :v)") + ", b = :u", LIST, NESTED_LIST_APPEND),
    (
        "SET a = " + if_not_exists(150, "size(:v)"),
        LIST,
        "The function is not allowed in an update expression; function: size",
    ),
    ("SET a = foo(:n), b = " + if_not_exists(151), {**LIST, **NUMBER}, NO_FOO),
    ("SET b = " + if_not_exists(151) + ", a = :u", LIST, UNDEFINED_U),
    (
        "SET b = " + if_not_exists(151) + ", out = :n",
        {**LIST, **NUMBER},
        "Attribute name is a reserved keyword; reserved keyword: out",
    ),
    ("SET b = " + list_appends(151) + ", out = :n", {**LIST, **NUMBER}, NESTED_LIST_APPEND),
    ("SET b = " + if_not_exists(151) + " +", LIST, 'Syntax error; token: "<EOF>", near: "+"'),
    ("SET a = foo(:n), out = :n, b = " + list_appends(151), {**LIST, **NUMBER}, NO_FOO),
    ("SET a = :u, out = :n, b = " + list_appends(151), {**LIST, **NUMBER}, UNDEFINED_U),
    ("SET b = " + list_appends(151, "out"), LIST, RESERVED_OUT),
    ("SET b = " + list_appends(150, "list_append(out, :v)"), LIST, RESERVED_OUT),
    ("SET b = " + "list_append(" * 151 + ":v" + ", out)" * 151, LIST, RESERVED_OUT),
    ("SET b = " + list_appends(150, "list_append(a.out, :v)"), LIST, RESERVED_OUT),
    (
        "SET b = " + list_appends(150, "list_append(OUT, :v)"),
        LIST,
        "Attribute name is a reserved keyword; reserved keyword: OUT",
    ),
    ("SET b = " + list_appends(151) + " REMOVE out", LIST, NESTED_LIST_APPEND),
    ("SET a = list_append(" + if_not_exists(151) + ", :u)", LIST, UNDEFINED_U),
    ("SET a = list_append(" + if_not_exists(151) + ", foo(:v))", LIST, NO_FOO),
]


@pytest.mark.parametrize("expression, values, fault", UPDATES)
def test_update_names_the_first_fault(dynamodb_client, table, expression, values, fault):
    request = {
        "TableName": table,
        "Key": KEY,
        "UpdateExpression": expression,
        # A condition that never holds, so no request writes.
        "ConditionExpression": "attribute_not_exists(pk) AND attribute_exists(pk)",
    }
    if values:
        request["ExpressionAttributeValues"] = values
    with pytest.raises(ClientError) as e:
        dynamodb_client.update_item(**request)
    error = e.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == "1 validation error detected: Invalid UpdateExpression: " + fault


FILTERS = [
    (nest("foo(", 150, "size(a)") + " = :n", NO_FOO),
    (nest("foo(", 300, "size(a)") + " = :n", NO_FOO),
    (nest("size(", 151, "a") + " > :n", SIZE_OF_N),
    (nest("size(", 300, "a") + " > :n", SIZE_OF_N),
    (nest("size(", 150, "foo(a)") + " > :n", NO_FOO),
    (nest("size(", 151, ":u") + " > :n", UNDEFINED_U),
    (nest("foo(", 151, ":u") + " = :n", UNDEFINED_U),
    ("contains(a, " + nest("size(", 151, "a") + ")", SIZE_OF_N),
    ("foo(a) = :n AND " + nest("size(", 151, "a") + " > :n", NO_FOO),
    (nest("size(", 151, "a") + " > :n AND b = :u", SIZE_OF_N),
    (nest("foo(", 151, "a") + " = :n AND", 'Syntax error; token: "<EOF>", near: "AND"'),
    (nest("size(", 151, "a") + " > :n :n", 'Syntax error; token: ":n", near: ":n :n"'),
    (nest("foo(", 151, "a") + " > :n AND " + nest("size(", 151, "a") + " > :n", NO_FOO),
    (nest("size(", 151, "a") + " > :n AND " + nest("foo(", 151, "a") + " > :n", SIZE_OF_N),
    (nest("size(", 320, "a") + " > :n", SIZE_OF_N),
    (nest("size(", 200, nest("foo(", 120, "a")) + " > :n", NO_FOO),
    (nest("size(", 160, nest("size(", 160, "a")) + " > :n AND foo(a) = :n", SIZE_OF_N),
    # Two leaves in one chunk, and 700 sibling calls past the limit, 3956
    # bytes (measured 2026-12-31).
    (nest("foo(", 150, "foo(:u), foo(:w)") + " = :n", UNDEFINED_U),
    ("f(" * 150 + "f(a)," * 700 + "a" + ")" * 150 + " = :n", "Invalid function name; function: f"),
]


@pytest.mark.parametrize("expression, fault", FILTERS)
def test_scan_filter_names_the_first_fault(dynamodb_client, table, expression, fault):
    with pytest.raises(ClientError) as e:
        dynamodb_client.scan(
            TableName=table,
            FilterExpression=expression,
            ExpressionAttributeValues=NUMBER,
            Limit=1,
        )
    error = e.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == "Invalid FilterExpression: " + fault


CONDITIONS = [
    (nest("size(", 151, "a") + " > :n", SIZE_OF_N),
    (nest("foo(", 151, ":u") + " = :n", UNDEFINED_U),
    (nest("foo(", 151, "size(a)") + " = :n", NO_FOO),
]


def _single_item_write(client, operation, table, condition):
    request = {
        "TableName": table,
        "ConditionExpression": condition,
        "ExpressionAttributeValues": NUMBER,
    }
    if operation == "put_item":
        request["Item"] = KEY
    else:
        request["Key"] = KEY
    if operation == "update_item":
        request["UpdateExpression"] = "SET b = :n"
    getattr(client, operation)(**request)


@pytest.mark.parametrize("operation", ["put_item", "update_item", "delete_item"])
@pytest.mark.parametrize("condition, fault", CONDITIONS)
def test_condition_names_the_first_fault(dynamodb_client, table, operation, condition, fault):
    with pytest.raises(ClientError) as e:
        _single_item_write(dynamodb_client, operation, table, condition)
    error = e.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == "1 validation error detected: Invalid ConditionExpression: " + fault


def test_transaction_names_the_first_fault(dynamodb_client, table):
    with pytest.raises(ClientError) as e:
        dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "ConditionCheck": {
                        "TableName": table,
                        "Key": KEY,
                        "ConditionExpression": nest("size(", 151, "a") + " > :n",
                        "ExpressionAttributeValues": NUMBER,
                    }
                }
            ]
        )
    assert e.value.response["Error"]["Message"] == "Invalid ConditionExpression: " + SIZE_OF_N
    with pytest.raises(ClientError) as e:
        dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": table,
                        "Key": KEY,
                        "UpdateExpression": "SET a = " + nest("foo(", 151, ":u"),
                    }
                }
            ]
        )
    assert e.value.response["Error"]["Message"] == "Invalid UpdateExpression: " + UNDEFINED_U


def test_query_filter_names_the_first_fault(dynamodb_client, table):
    with pytest.raises(ClientError) as e:
        dynamodb_client.query(
            TableName=table,
            KeyConditionExpression="pk = :p",
            FilterExpression=nest("size(", 151, "a") + " > :n",
            ExpressionAttributeValues={":p": {"S": "k"}, **NUMBER},
        )
    error = e.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == "Invalid FilterExpression: " + SIZE_OF_N


@pytest.mark.parametrize(
    "statement",
    [
        'SELECT * FROM "{table}" WHERE ' + nest("size(", 151, "a") + " > 1",
        'DELETE FROM "{table}" WHERE pk = \'k\' AND sk = \'s\' AND ' + nest("size(", 151, "a") + " > 1",
    ],
)
def test_partiql_where_names_the_first_fault(dynamodb_client, table, statement):
    # Measured 2026-12-31 with SELECT and DELETE, twice each.
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=statement.format(table=table))
    error = e.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == SIZE_OF_N

