# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A reserved word in an UpdateExpression is reported in written order.

Amazon DynamoDB reports every syntax error first, then walks the actions in
written order, and a reserved word is one more fault of that walk: a bad
function name, an undefined `:value` or `#name`, or an earlier reserved word
written before it is reported ahead of it, and a reserved word written first is
reported ahead of them. Each row below was sent to Amazon DynamoDB twice on
2026-12-15 or 2026-12-16 (UpdateItem and TransactWriteItems, a table that does
not exist) and got the same answer both times. The rows with a nested call
depth were measured on 2026-12-16. Dual-target.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

U = "Invalid UpdateExpression: "
RESERVED = U + "Attribute name is a reserved keyword; reserved keyword: out"
FOO = U + "Invalid function name; function: foo"
BEGINS_WITH = U + "The function is not allowed in an update expression; function: begins_with"
SIZE = U + "The function is not allowed in an update expression; function: size"
UNDEFINED_VALUE = U + "An expression attribute value used in expression is not defined; attribute value: :u"
UNDEFINED_NAME = U + "An expression attribute name used in the document path is not defined; attribute name: #u"
VALUES = {":n": {"N": "1"}, ":s": {"S": "x"}}



def _deep(levels: int) -> str:
    return "list_append(b, " * levels + ":n" + ")" * levels


def _crossing(call: str) -> str:
    return "list_append(b, " * 150 + call + ")" * 150


ROWS = [
    ("SET a = foo(:n), out = :n", FOO),
    ("SET a = foo(:n), out = :u", FOO),
    ("SET a = foo(:n) ADD out :n", FOO),
    ("SET a = foo(:n) REMOVE out", FOO),
    ("SET a = foo(:n) + out", FOO),
    ("SET a = size(b), out = :n", SIZE),
    ("SET a = :u, out = :n", UNDEFINED_VALUE),
    ("SET a = :u + out", UNDEFINED_VALUE),
    ("SET #u = :n, out = :n", UNDEFINED_NAME),
    ("SET out = :n, a = foo(:n)", RESERVED),
    ("REMOVE out SET a = foo(:n)", RESERVED),
    ("SET a = out + foo(:n)", RESERVED),
    ("SET a = foo(out)", RESERVED),
    ("SET a.out = foo(:n)", RESERVED),
    ("ADD out :n ADD b :s", RESERVED),
    ("DELETE out :n", RESERVED),
    ("ADD out :s", RESERVED),
    ("SET OUT = :n, a = foo(:n)", RESERVED.replace("out", "OUT")),
    ("SET out.#u = :n", RESERVED),
    ("SET #u.out = :n", UNDEFINED_NAME),
    ("SET a = :n SET out = :n", RESERVED),
    ("SET a = begins_with(b, :s), out = :n", BEGINS_WITH),
    ("SET out = :n, b = " + _deep(151), RESERVED),
    ("REMOVE out SET b = " + _deep(151), RESERVED),
    ("SET a.out = " + _deep(151), RESERVED),
    ("SET b = list_append(out, " + _deep(150) + ")", RESERVED),
    ("SET out = :n, a = " + _crossing("foo(:n)"), RESERVED),
    ("SET out = :n, a = " + _crossing("size(:n)"), RESERVED),
]


def _refused(call) -> str:
    with pytest.raises(ClientError) as exc_info:
        call()
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


def _item(table, expression):
    item = {"TableName": table, "Key": {"pk": {"S": "k"}}, "UpdateExpression": expression}
    used = {k: v for k, v in VALUES.items() if k in expression}
    if used:
        item["ExpressionAttributeValues"] = used
    return item


@pytest.mark.parametrize(("expression", "message"), ROWS)
def test_update_item_reports_the_first_fault_written(dynamodb_client, expression, message):
    got = _refused(lambda: dynamodb_client.update_item(**_item("reserved-order-none", expression)))
    assert got == "1 validation error detected: " + message


@pytest.mark.parametrize(("expression", "message"), ROWS)
def test_transaction_reports_the_first_fault_written(dynamodb_client, expression, message):
    item = _item("reserved-order-none", expression)
    got = _refused(lambda: dynamodb_client.transact_write_items(TransactItems=[{"Update": item}]))
    assert got == message
