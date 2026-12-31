# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A reserved word in a condition is one fault among the others, in written order.

Amazon DynamoDB reads a ConditionExpression or FilterExpression in written
order and reports the first fault it meets: an undefined #name, an undefined
:value, an operand of the wrong type, an unknown function, or a bare reserved
word used as an attribute name. A syntax error comes before all of them,
wherever it is written, and past the depth limit too. For a parenthesized
operand, which the service reads and the ExtendDB parser refuses (#1507), the
reserved word is still reported first. Each row was sent to DynamoDB twice in
us-east-1 on 2026-12-25 or, for the syntax error rows after `name = :w AND`
and the rows that end after a deep call, on 2026-12-31, as PutItem,
UpdateItem, DeleteItem, Scan, Query and TransactWriteItems, and every send of
a row got the same answer on every operation.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

VALUES = {
    ":w": {"S": "w"},
    ":b": {"BOOL": True},
    ":z": {"S": "z"},
}
RESERVED = "Attribute name is a reserved keyword; reserved keyword: name"
UNDEFINED_NAME = (
    "An expression attribute name used in the document path is not defined; "
    "attribute name: #u"
)
UNDEFINED_VALUE = (
    "An expression attribute value used in expression is not defined; "
    "attribute value: :miss"
)
BOOL_ORDER = (
    "Incorrect operand type for operator or function; "
    "operator or function: <, operand type: BOOL"
)
INDEX = "List index is not within the allowable range; index: [2147483648]"
DEEP = "NOT " * 150
EOF_AND = 'Syntax error; token: "<EOF>", near: "AND"'
EMPTY_CALL = 'Syntax error; token: ")", near: "()"'
PARENS = "(" * 100 + "a = :w" + ")" * 100
ROWS = [
    ("#u = :w AND name = :w", UNDEFINED_NAME),
    ("name = :w AND #u = :w", RESERVED),
    ("a < :b AND name = :w", BOOL_ORDER),
    ("name = :w AND a < :b", RESERVED),
    ("foo(a) AND name = :w", "Invalid function name; function: foo"),
    ("name = :w AND foo(a)", RESERVED),
    ("a IN (:miss, name)", UNDEFINED_VALUE),
    ("a = :w AND name BETWEEN :w AND :z AND x = :miss", RESERVED),
    ("contains(name, :miss)", RESERVED),
    ("size(name) = :w", RESERVED),
    ("NOT name = :w", RESERVED),
    ("name.#u = :w", RESERVED),
    ("#u.name = :w", UNDEFINED_NAME),
    ("l[2147483648] = :w AND name = :w", INDEX),
    ("name = :w AND l[2147483648] = :w", RESERVED),
    (":w = name", RESERVED),
    ("a BETWEEN name AND :w", RESERVED),
    ("a BETWEEN :w AND name", RESERVED),
    ("a IN (name)", RESERVED),
    ("name IN (:w)", RESERVED),
    ("a.name = :w", RESERVED),
    ("a[0].name = :w", RESERVED),
    ("a.name.#u = :w", RESERVED),
    ("a.#u.name = :w", UNDEFINED_NAME),
    ("(name) = :w", RESERVED),
    ("a = (name)", RESERVED),
    ("(a) = :w AND name = :w", RESERVED),
    ("contains((name), :w)", RESERVED),
    ("a BETWEEN (name) AND :w", RESERVED),
    (f"name = :w AND {DEEP}foo(a) = :w", RESERVED),
    (f"{DEEP}foo(name) = :w", RESERVED),
    (f"{DEEP}foo(a) = :w AND name = :w", "Invalid function name; function: foo"),
    ("name = :w AND", EOF_AND),
    ("name = :w AND foo()", EMPTY_CALL),
    ("attribute_exists(name) AND attribute_exists()", EMPTY_CALL),
    ("name = :w AND l[01] = :w", 'Syntax error; token: "1", near: "01]"'),
    ("a = :w AND name[00] = :w", 'Syntax error; token: "0", near: "00]"'),
    (f"{DEEP}foo(a) = :w AND name = :w AND", EOF_AND),
    (f"name = :w AND {DEEP}foo(a) = :w AND", EOF_AND),
    (f"{DEEP}foo(a) = :w AND (name = :w", 'Syntax error; token: "<EOF>", near: ":w"'),
    (f"name = :w AND {PARENS}", "The expression has redundant parentheses;"),
    (f"{PARENS} AND name = :w", "The expression has redundant parentheses;"),
]
IDS = [f"{i}-{row[0][:30]}" for i, row in enumerate(ROWS)]
KEY = {"pk": {"S": "k1"}}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _message(func) -> str:
    with pytest.raises(ClientError) as exc_info:
        func()
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException"
    return err["Message"]


@pytest.mark.parametrize(("expr", "fault"), ROWS, ids=IDS)
class TestReservedWordOrder:
    def test_single_item_writes(self, dynamodb_client, table, expr, fault):
        want = f"1 validation error detected: Invalid ConditionExpression: {fault}"
        calls = [
            lambda: dynamodb_client.put_item(
                TableName=table, Item=KEY, ConditionExpression=expr,
                ExpressionAttributeValues=VALUES),
            lambda: dynamodb_client.update_item(
                TableName=table, Key=KEY, UpdateExpression="SET q = :w",
                ConditionExpression=expr, ExpressionAttributeValues=VALUES),
            lambda: dynamodb_client.delete_item(
                TableName=table, Key=KEY, ConditionExpression=expr,
                ExpressionAttributeValues=VALUES),
        ]
        for call in calls:
            assert _message(call) == want

    def test_scan_and_query_filters(self, dynamodb_client, table, expr, fault):
        want = f"Invalid FilterExpression: {fault}"
        assert _message(lambda: dynamodb_client.scan(
            TableName=table, FilterExpression=expr,
            ExpressionAttributeValues=VALUES)) == want
        assert _message(lambda: dynamodb_client.query(
            TableName=table, KeyConditionExpression="pk = :w",
            FilterExpression=expr, ExpressionAttributeValues=VALUES)) == want

    def test_transact_condition_check(self, dynamodb_client, table, expr, fault):
        msg = _message(lambda: dynamodb_client.transact_write_items(TransactItems=[{
            "ConditionCheck": {
                "TableName": table, "Key": KEY, "ConditionExpression": expr,
                "ExpressionAttributeValues": VALUES}}]))
        assert msg == f"Invalid ConditionExpression: {fault}"
