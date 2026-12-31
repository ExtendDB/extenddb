# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An expression that does not parse.

Amazon DynamoDB answers every grammar fault with ``Invalid <Kind>: Syntax
error; token: "<t>", near: "<window>"``. The token is the one where the
grammar stops, or ``<EOF>``, and the window runs from the token before it to
the token after it. The tokenizer reads ``0`` as a number of its own. A name that starts with a
digit is no function name: ``1(a)`` stops at the ``1``. A window that ends the
source keeps its trailing whitespace. A parenthesised operand in front of a
comparator, and a call or IN list that holds one group, are no syntax error
and no redundant parentheses. The
syntax error and redundant parentheses come ahead of a reserved word. On
PutItem, UpdateItem and DeleteItem the message starts with ``1 validation
error detected: ``.

Every expected text was measured against Amazon DynamoDB (us-east-1) on
2026-12-24 and 2026-12-30, each request twice with the same answer, with no item stored
under the key. Each ``#x`` in an expression is defined as ``x`` and each
``:x`` as an S value, ``:n`` as the N value 1. The projection requests
send no values.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import re

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

KEY = {"pk": {"S": "k"}, "sk": {"S": "k"}}

FILTER_ROWS = [
    ("a = = :p", "Invalid FilterExpression: Syntax error; token: \"=\", near: \"= = :p\""),
    ("#v = :v )", "Invalid FilterExpression: Syntax error; token: \")\", near: \":v )\""),
    ("#v = :v :v", "Invalid FilterExpression: Syntax error; token: \":v\", near: \":v :v\""),
    ("#v IN (:v,, :v)", "Invalid FilterExpression: Syntax error; token: \",\", near: \",, :v\""),
    ("(#v = :v", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("#v = (", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"(\""),
    ("size(", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"(\""),
    ("a b", "Invalid FilterExpression: Syntax error; token: \"b\", near: \"a b\""),
    ("a..b = :v", "Invalid FilterExpression: Syntax error; token: \".\", near: \"..b\""),
    ("l[-1] = :v", "Invalid FilterExpression: Syntax error; token: \"-\", near: \"[-1\""),
    (" ", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \" \""),
    ("size() = :n", "Invalid FilterExpression: Syntax error; token: \")\", near: \"() =\""),
    ("some-name = :v", "Invalid FilterExpression: Syntax error; token: \"-\", near: \"some-name\""),
    ("attribute_not_exists((", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"(\""),
    ("1 = :v", "Invalid FilterExpression: Syntax error; token: \"1\", near: \"1 =\""),
    ("a = 1", "Invalid FilterExpression: Syntax error; token: \"1\", near: \"= 1\""),
    ("#v = :v AND", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"AND\""),
    ("#v = :v ) AND #v = :v", "Invalid FilterExpression: Syntax error; token: \")\", near: \":v ) AND\""),
    ("NOT AND #v = :v", "Invalid FilterExpression: Syntax error; token: \"AND\", near: \"NOT AND #v\""),
    ("(attribute_not_exists(n)", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \")\""),
    ("a[0x1] = :v", "Invalid FilterExpression: Syntax error; token: \"x1\", near: \"0x1]\""),
    ("a = :v $", "Invalid FilterExpression: Syntax error; token: \"$\", near: \":v $\""),
    ("status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("#v = (:v", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("a.1 = :v", "Invalid FilterExpression: Syntax error; token: \"1\", near: \".1 =\""),
    ("#v = :v AND (", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"(\""),
    ("#v = (:v,", "Invalid FilterExpression: Syntax error; token: \",\", near: \":v,\""),
    ("attribute_exists()", "Invalid FilterExpression: Syntax error; token: \")\", near: \"()\""),
    ("a = 01", "Invalid FilterExpression: Syntax error; token: \"0\", near: \"= 01\""),
    ("a = 001", "Invalid FilterExpression: Syntax error; token: \"0\", near: \"= 00\""),
    ("012 = :v", "Invalid FilterExpression: Syntax error; token: \"0\", near: \"012\""),
    ("a.01 = :v", "Invalid FilterExpression: Syntax error; token: \"0\", near: \".01\""),
    ("a[ 01 ] = :v", "Invalid FilterExpression: Syntax error; token: \"1\", near: \"01 ]\""),
    ("a = 10", "Invalid FilterExpression: Syntax error; token: \"10\", near: \"= 10\""),
    ("a = 0", "Invalid FilterExpression: Syntax error; token: \"0\", near: \"= 0\""),
    ("#v = :v AND ((status = :v))", "Invalid FilterExpression: The expression has redundant parentheses;"),
    ("(a) = :v AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("(:v) = a AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("(size(a)) = :n AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("(a) < :v AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("(a) AND status = :v", "Invalid FilterExpression: Syntax error; token: \"AND\", near: \") AND status\""),
    ("a = :v AND (a)", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \")\""),
    ("NOT (a) AND status = :v", "Invalid FilterExpression: Syntax error; token: \"AND\", near: \") AND status\""),
    ("(a b) = :v AND status = :v", "Invalid FilterExpression: Syntax error; token: \"b\", near: \"a b)\""),
    ("(a) BETWEEN :v AND :v AND zone = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: zone"),
    ("size((a)) = :n AND zone = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: zone"),
    ("attribute_exists((a)) AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("a IN ((:v)) AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("size(((a))) = :n AND zone = :v", "Invalid FilterExpression: The expression has redundant parentheses;"),
    ("((a)) = :v AND status = :v", "Invalid FilterExpression: The expression has redundant parentheses;"),
    ("a b   ", "Invalid FilterExpression: Syntax error; token: \"b\", near: \"a b   \""),
    ("a b c  ", "Invalid FilterExpression: Syntax error; token: \"b\", near: \"a b c\""),
    ("1(a) = :v", "Invalid FilterExpression: Syntax error; token: \"1\", near: \"1(\""),
    ("0(a) = :v", "Invalid FilterExpression: Syntax error; token: \"0\", near: \"0(\""),
    ("a = :v AND 9(b)", "Invalid FilterExpression: Syntax error; token: \"9\", near: \"AND 9(\""),
    ("1(status) = :v", "Invalid FilterExpression: Syntax error; token: \"1\", near: \"1(\""),
    ("a1(b) = :v", "Invalid FilterExpression: Invalid function name; function: a1"),
]

CONDITION_ROWS = [
    ("pk", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"pk\""),
    ("(pk = :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("attribute_not_exists(", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"(\""),
    ("pk = :v :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \":v\", near: \":v :v\""),
    ("#v BETWEEN :v :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \":v\", near: \":v :v\""),
    ("#v BETWEEN :v OR :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"OR\", near: \":v OR :v\""),
    ("status", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"status\""),
    ("status =", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"=\""),
    ("1", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"1\", near: \"1\""),
    ("attribute_exists(pk AND", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"AND\", near: \"pk AND\""),
    ("#v IN (:v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("attribute_exists()", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \")\", near: \"()\""),
    ("((status = :v))", "1 validation error detected: Invalid ConditionExpression: The expression has redundant parentheses;"),
    ("status = :v", "1 validation error detected: Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("(a) = :v AND status = :v", "1 validation error detected: Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("size((a)) = :v AND status = :v", "1 validation error detected: Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("attribute_exists((a)) AND status = :v", "1 validation error detected: Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("1(a) = :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"1\", near: \"1(\""),
    ("a b  ", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"b\", near: \"a b  \""),
    ("(a) AND status = :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"AND\", near: \") AND status\""),
]

UPDATE_ROWS = [
    ("SET #v #a = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"#a\", near: \"#v #a =\""),
    ("SET a, b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \",\", near: \"a, b\""),
    ("SET , b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \",\", near: \"SET , b\""),
    ("SET", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"SET\""),
    ("SET a =", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"=\""),
    ("ADD a", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"a\""),
    ("   ", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"   \""),
    ("SET a = list_append(l, :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("SET a = if_not_exists(b, :v + :v)", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"+\", near: \":v + :v\""),
    ("SET a = (:v = :v)", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"=\", near: \":v = :v\""),
    ("SET a = -:v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"-\", near: \"= -:v\""),
    ("ADD a b", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"b\", near: \"a b\""),
    ("SET a..b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \".\", near: \"..b\""),
    ("SET a[] = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"]\", near: \"[] =\""),
    ("FOO a = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"FOO\", near: \"FOO a\""),
    ("REMOVE a = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"=\", near: \"a = :v\""),
    ("SET a = :v b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"b\", near: \":v b =\""),
    ("SET a = :v + :v + :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"+\", near: \":v + :v\""),
    ("SET a = 1", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"1\", near: \"= 1\""),
    ("SET a = :v[1]", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"[\", near: \":v[1\""),
    ("SET some-name = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"-\", near: \"some-name\""),
    ("SET a = :v,, b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \",\", near: \",, b\""),
    ("SET a = list_append(", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"(\""),
    ("ADD a if_not_exists(b, :v)", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"if_not_exists\", near: \"a if_not_exists(\""),
    ("REMOVE l[-1]", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"-\", near: \"[-1\""),
    ("SET a = :v + (:v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("SET a = if_not_exists(b, :v).c", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \".\", near: \").c\""),
    ("SET a = 1,", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"1\", near: \"= 1,\""),
    ("SET a = :v, , b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \",\", near: \", , b\""),
    ("SET a.1 = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"1\", near: \".1 =\""),
    ("SET a = list_append(), b = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \")\", near: \"(),\""),
    ("SET a = (:v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \":v\""),
    ("SET 01 = :v", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"0\", near: \"SET 01\""),
    ("SET status = :v", "1 validation error detected: Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("SET status", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"status\""),
    ("SET a = status", "1 validation error detected: Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("SET a b  ", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"b\", near: \"a b  \""),
    ("SET a = 1(:v)", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"1\", near: \"= 1(\""),
    ("SET a = list_append(1(b), :v)", "1 validation error detected: Invalid UpdateExpression: Syntax error; token: \"1\", near: \"(1(\""),
    ("SET a = if_not_exists(b, ((:v))) REMOVE zone", "1 validation error detected: Invalid UpdateExpression: The expression has redundant parentheses;"),
    ("SET a = if_not_exists(b, (((:v)))) REMOVE zone", "1 validation error detected: Invalid UpdateExpression: The expression has redundant parentheses;"),
]

KEY_CONDITION_ROWS = [
    ("pk = :p AND sk BETWEEN :a :b", "Invalid KeyConditionExpression: Syntax error; token: \":b\", near: \":a :b\""),
    ("pk = :p OR sk", "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"sk\""),
    ("pk =", "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"=\""),
    ("pk = = :p", "Invalid KeyConditionExpression: Syntax error; token: \"=\", near: \"= = :p\""),
    ("   ", "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"   \""),
    ("pk-name = :v", "Invalid KeyConditionExpression: Syntax error; token: \"-\", near: \"pk-name\""),
    ("pk = :p AND , sk = :s", "Invalid KeyConditionExpression: Syntax error; token: \",\", near: \"AND , sk\""),
    ("pk = :p AND sk = :s )", "Invalid KeyConditionExpression: Syntax error; token: \")\", near: \":s )\""),
    ("(pk = :p", "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \":p\""),
    ("pk = :p AND sk = (:s", "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \":s\""),
    ("pk = 01", "Invalid KeyConditionExpression: Syntax error; token: \"0\", near: \"= 01\""),
    ("((status = :p))", "Invalid KeyConditionExpression: The expression has redundant parentheses;"),
    ("pk = :p AND ((status = :s))", "Invalid KeyConditionExpression: The expression has redundant parentheses;"),
    ("status = :p", "Invalid KeyConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("(pk) = :p AND status = :s", "Invalid KeyConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("pk = :p AND sk :s  ", "Invalid KeyConditionExpression: Syntax error; token: \":s\", near: \"sk :s  \""),
    ("1(pk) = :p", "Invalid KeyConditionExpression: Syntax error; token: \"1\", near: \"1(\""),
    ("pk = :p AND (sk) AND status = :s", "Invalid KeyConditionExpression: Syntax error; token: \"AND\", near: \") AND status\""),
]

GET_PROJECTION_ROWS = [
    ("a,,b", "Invalid ProjectionExpression: Syntax error; token: \",\", near: \",,b\""),
    ("l[-1]", "Invalid ProjectionExpression: Syntax error; token: \"-\", near: \"[-1\""),
    ("l[]", "Invalid ProjectionExpression: Syntax error; token: \"]\", near: \"[]\""),
    ("l[1.5]", "Invalid ProjectionExpression: Syntax error; token: \".\", near: \"1.5\""),
    ("a[1", "Invalid ProjectionExpression: Syntax error; token: \"<EOF>\", near: \"1\""),
    ("a..b", "Invalid ProjectionExpression: Syntax error; token: \".\", near: \"..b\""),
    ("a[0]b", "Invalid ProjectionExpression: Syntax error; token: \"b\", near: \"]b\""),
    ("a b", "Invalid ProjectionExpression: Syntax error; token: \"b\", near: \"a b\""),
    ("a#b", "Invalid ProjectionExpression: Syntax error; token: \"#b\", near: \"a#b\""),
    ("size(a)", "Invalid ProjectionExpression: Syntax error; token: \"(\", near: \"size(a\""),
    (",a", "Invalid ProjectionExpression: Syntax error; token: \",\", near: \",a\""),
    (":v", "Invalid ProjectionExpression: Syntax error; token: \":v\", near: \":v\""),
    ("[0]", "Invalid ProjectionExpression: Syntax error; token: \"[\", near: \"[0\""),
    ("a, and", "Invalid ProjectionExpression: Syntax error; token: \"and\", near: \", and\""),
    ("(", "Invalid ProjectionExpression: Syntax error; token: \"(\", near: \"(\""),
    ("a[0x1]", "Invalid ProjectionExpression: Syntax error; token: \"x1\", near: \"0x1]\""),
    ("some-name", "Invalid ProjectionExpression: Syntax error; token: \"-\", near: \"some-name\""),
    ("a.[0]", "Invalid ProjectionExpression: Syntax error; token: \"[\", near: \".[0\""),
    ("a.1", "Invalid ProjectionExpression: Syntax error; token: \"1\", near: \".1\""),
    ("status", "Invalid ProjectionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("01", "Invalid ProjectionExpression: Syntax error; token: \"0\", near: \"01\""),
    ("l[01]", "Invalid ProjectionExpression: Syntax error; token: \"1\", near: \"01]\""),
    ("a.1 ", "Invalid ProjectionExpression: Syntax error; token: \"1\", near: \".1 \""),
    ("a b  ", "Invalid ProjectionExpression: Syntax error; token: \"b\", near: \"a b  \""),
]

QUERY_PROJECTION_ROWS = [
    ("a,,b", "Invalid ProjectionExpression: Syntax error; token: \",\", near: \",,b\""),
]


# The same faults through the other operations that read an expression.
OPERATION_ROWS = [
    ("delete_item", "((status = :v))", "1 validation error detected: Invalid ConditionExpression: The expression has redundant parentheses;"),
    ("delete_item", "status", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"status\""),
    ("update_item_condition", "a b", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"b\", near: \"a b\""),
    ("transact_condition_check", "#v = :v )", "Invalid ConditionExpression: Syntax error; token: \")\", near: \":v )\""),
    ("query_filter", "status", "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"status\""),
    ("scan_projection", "a.1", "Invalid ProjectionExpression: Syntax error; token: \"1\", near: \".1\""),
    ("batch_get_item", "a,,b", "Invalid ProjectionExpression: Syntax error; token: \",\", near: \",,b\""),
    ("transact_get_items", "some-name", "Invalid ProjectionExpression: Syntax error; token: \"-\", near: \"some-name\""),
    ("delete_item", "(a) = :v AND status = :v", "1 validation error detected: Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("delete_item", "1(a) = :v", "1 validation error detected: Invalid ConditionExpression: Syntax error; token: \"1\", near: \"1(\""),
    ("transact_condition_check", "(a) = :v AND status = :v", "Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("transact_condition_check", "1(a) = :v", "Invalid ConditionExpression: Syntax error; token: \"1\", near: \"1(\""),
    ("query_filter", "(a) = :v AND status = :v", "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: status"),
    ("query_filter", "1(a) = :v", "Invalid FilterExpression: Syntax error; token: \"1\", near: \"1(\""),
]


def _maps(expr: str, values: bool = True) -> dict:
    kwargs: dict = {}
    names = {f"#{n}": n for n in re.findall(r"#([A-Za-z0-9_]+)", expr)}
    if names:
        kwargs["ExpressionAttributeNames"] = names
    found = {
        f":{v}": {"N": "1"} if v == "n" else {"S": "x"}
        for v in re.findall(r":([A-Za-z0-9_]+)", expr)
    }
    if values and found:
        kwargs["ExpressionAttributeValues"] = found
    return kwargs


def _message(func) -> str:
    with pytest.raises(ClientError) as exc_info:
        func()
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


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


@pytest.mark.parametrize("expr, message", FILTER_ROWS)
def test_scan_filter(dynamodb_client, table, expr, message):
    assert (
        _message(lambda: dynamodb_client.scan(TableName=table, FilterExpression=expr, **_maps(expr)))
        == message
    )


@pytest.mark.parametrize("expr, message", CONDITION_ROWS)
def test_put_item_condition(dynamodb_client, table, expr, message):
    assert (
        _message(
            lambda: dynamodb_client.put_item(
                TableName=table, Item=KEY, ConditionExpression=expr, **_maps(expr)
            )
        )
        == message
    )


@pytest.mark.parametrize("expr, message", UPDATE_ROWS)
def test_update_item_update(dynamodb_client, table, expr, message):
    assert (
        _message(
            lambda: dynamodb_client.update_item(
                TableName=table, Key=KEY, UpdateExpression=expr, **_maps(expr)
            )
        )
        == message
    )


@pytest.mark.parametrize("expr, message", KEY_CONDITION_ROWS)
def test_query_key_condition(dynamodb_client, table, expr, message):
    assert (
        _message(
            lambda: dynamodb_client.query(
                TableName=table, KeyConditionExpression=expr, **_maps(expr)
            )
        )
        == message
    )


@pytest.mark.parametrize("expr, message", GET_PROJECTION_ROWS)
def test_get_item_projection(dynamodb_client, table, expr, message):
    assert (
        _message(
            lambda: dynamodb_client.get_item(
                TableName=table, Key=KEY, ProjectionExpression=expr, **_maps(expr, values=False)
            )
        )
        == message
    )


@pytest.mark.parametrize("expr, message", QUERY_PROJECTION_ROWS)
def test_query_projection(dynamodb_client, table, expr, message):
    assert (
        _message(
            lambda: dynamodb_client.query(
                TableName=table,
                KeyConditionExpression="pk = :p",
                ProjectionExpression=expr,
                **_maps("pk = :p " + expr),
            )
        )
        == message
    )


def _send(client, table, operation, expr):
    if operation == "delete_item":
        return client.delete_item(TableName=table, Key=KEY, ConditionExpression=expr, **_maps(expr))
    if operation == "update_item_condition":
        return client.update_item(
            TableName=table,
            Key=KEY,
            UpdateExpression="SET fresh = :v",
            ConditionExpression=expr,
            **_maps("SET fresh = :v " + expr),
        )
    if operation == "transact_condition_check":
        check = {"TableName": table, "Key": KEY, "ConditionExpression": expr, **_maps(expr)}
        return client.transact_write_items(TransactItems=[{"ConditionCheck": check}])
    if operation == "query_filter":
        return client.query(
            TableName=table,
            KeyConditionExpression="pk = :p",
            FilterExpression=expr,
            **_maps("pk = :p " + expr),
        )
    if operation == "scan_projection":
        return client.scan(TableName=table, ProjectionExpression=expr, **_maps(expr, values=False))
    projected = {"ProjectionExpression": expr, **_maps(expr, values=False)}
    if operation == "batch_get_item":
        return client.batch_get_item(RequestItems={table: {"Keys": [KEY], **projected}})
    if operation == "transact_get_items":
        get = {"TableName": table, "Key": KEY, **projected}
        return client.transact_get_items(TransactItems=[{"Get": get}])
    raise ValueError(operation)


@pytest.mark.parametrize("operation, expr, message", OPERATION_ROWS)
def test_other_operations(dynamodb_client, table, operation, expr, message):
    assert _message(lambda: _send(dynamodb_client, table, operation, expr)) == message
