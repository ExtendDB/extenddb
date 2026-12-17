# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The operand count of an IN list in an expression.

Amazon DynamoDB reads an IN list of up to 100 operands and refuses a longer
one with ``Invalid <Kind>: The IN operator is provided with too many
operands; number of operands: <n>``. It does so in a FilterExpression (Scan,
Query), in a ConditionExpression (PutItem, UpdateItem, DeleteItem and
TransactWriteItems) and in a KeyConditionExpression. A syntax error comes
first. The service then checks each node after its operands, in written
order: an undefined name before the list and an undefined value in it come
first, and an undefined name after the list comes after the count. The count
comes before the operator count. A legacy ScanFilter, QueryFilter or
Expected IN of more values is read.

Every expected answer was measured against Amazon DynamoDB in us-east-1 on
2026-12-15, each request twice.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest

from expression_fault_helpers import _error, chain, syntax, table

NAMES = {"#s": "status"}
KEY = {"pk": {"S": "absent"}, "sk": {"S": "absent"}}
ITEM = {**KEY, "status": {"S": "v0"}}
WRAPPED = "1 validation error detected: "
FAILED = ("ConditionalCheckFailedException", "The conditional request failed")
CANCELLED = (
    "TransactionCanceledException",
    "Transaction cancelled, please refer cancellation reasons for specific reasons "
    "[ConditionalCheckFailed]",
)
UNDEFINED_NAME = (
    "An expression attribute name used in the document path is not defined; attribute name: #q"
)
UNDEFINED_VALUE = (
    "An expression attribute value used in expression is not defined; attribute value: :zz"
)


def operands(n, first=0):
    """The text `:v<first>, ..., :v<first + n - 1>` and the values it names."""
    refs = [f":v{i}" for i in range(first, first + n)]
    return ", ".join(refs), {ref: {"S": ref[1:]} for ref in refs}


def refused(kind, n, prefix=""):
    return (
        "ValidationException",
        f"{prefix}Invalid {kind}: The IN operator is provided with too many operands; "
        f"number of operands: {n}",
    )


def invalid(kind, text):
    return "ValidationException", f"Invalid {kind}: {text}"


def in_list(n):
    refs, values = operands(n)
    return f"#s IN ({refs})", values


def scan(expr, values, names=NAMES):
    params = {"FilterExpression": expr, "ExpressionAttributeValues": values}
    if names:
        params["ExpressionAttributeNames"] = names
    return "scan", params


def query(n):
    expr, values = in_list(n)
    return "query", {
        "KeyConditionExpression": "pk = :p",
        "FilterExpression": expr,
        "ExpressionAttributeNames": NAMES,
        "ExpressionAttributeValues": {**values, ":p": {"S": "p1"}},
    }


def key_condition(expr, values=None):
    """A Query with the key condition `expr`, where `{}` stands for 101 operands."""
    refs, list_values = operands(101)
    return "query", {
        "KeyConditionExpression": expr.format(refs),
        "ExpressionAttributeValues": {**list_values, **(values or {})},
    }


def write(op, n, **params):
    """A write, or a TransactWriteItems member (`Put`, `ConditionCheck`)."""
    expr, values = in_list(n)
    return op, {
        "ConditionExpression": expr,
        "ExpressionAttributeNames": NAMES,
        "ExpressionAttributeValues": values,
        **params,
    }


def legacy_in(n):
    """A legacy condition map: `status` IN `n` values."""
    values = [{"S": f"v{i}"} for i in range(n)]
    return {"status": {"AttributeValueList": values, "ComparisonOperator": "IN"}}


def legacy(n):
    return "scan", {"ScanFilter": legacy_in(n)}


IN_101, VALUES_101 = in_list(101)
W = {**VALUES_101, ":w": {"S": "w"}}
P = {":p": {"S": "p1"}}
TERMS = chain("a = :w", 150)

ROWS = [
    ("s100", *scan(*in_list(100)), None),
    ("s101", *scan(*in_list(101)), refused("FilterExpression", 101)),
    ("s150", *scan(*in_list(150)), refused("FilterExpression", 150)),
    ("q100", *query(100), None),
    ("q101", *query(101), refused("FilterExpression", 101)),
    ("p100", *write("put_item", 100, Item=ITEM), FAILED),
    ("p101", *write("put_item", 101, Item=ITEM), refused("ConditionExpression", 101, WRAPPED)),
    ("u100", *write("update_item", 100, Key=KEY, UpdateExpression="SET #s = :v0"), FAILED),
    (
        "u101",
        *write("update_item", 101, Key=KEY, UpdateExpression="SET #s = :v0"),
        refused("ConditionExpression", 101, WRAPPED),
    ),
    ("d100", *write("delete_item", 100, Key=KEY), FAILED),
    ("d101", *write("delete_item", 101, Key=KEY), refused("ConditionExpression", 101, WRAPPED)),
    ("t100", *write("Put", 100, Item=ITEM), CANCELLED),
    ("t101", *write("Put", 101, Item=ITEM), refused("ConditionExpression", 101)),
    ("c101", *write("ConditionCheck", 101, Key=KEY), refused("ConditionExpression", 101)),
    ("k101", *key_condition("pk IN ({})"), refused("KeyConditionExpression", 101)),
    # A key condition with the list under AND, OR and NOT, and over the operator cap.
    ("ksk", *key_condition("pk = :p AND sk IN ({})", P), refused("KeyConditionExpression", 101)),
    ("kq", *key_condition("pk IN ({}) AND #q = :w", W), refused("KeyConditionExpression", 101)),
    ("kops", *key_condition("pk IN ({}) OR " + TERMS, W), refused("KeyConditionExpression", 101)),
    ("knot", *key_condition("NOT pk IN ({})"), refused("KeyConditionExpression", 101)),
    ("knotp", *key_condition("NOT (pk IN ({}))"), refused("KeyConditionExpression", 101)),
    ("kor", *key_condition("pk = :p OR pk IN ({})", P), refused("KeyConditionExpression", 101)),
    # Where the count stands against the other checks.
    ("o1", *scan(f"{IN_101} AND", VALUES_101), ("ValidationException", syntax("FilterExpression", "<EOF>", "AND"))),
    ("o2", *scan(f"{IN_101} OR {TERMS}", W), refused("FilterExpression", 101)),
    ("o3", *scan(f"{TERMS} OR {IN_101}", W), refused("FilterExpression", 101)),
    ("o4", *scan(f"#q = :w AND {IN_101}", W), invalid("FilterExpression", UNDEFINED_NAME)),
    ("o5", *scan(f"{IN_101} AND #q = :w", W), refused("FilterExpression", 101)),
    ("o6", *scan(f"#s IN ({operands(100)[0]}, :zz)", operands(100)[1]), invalid("FilterExpression", UNDEFINED_VALUE)),
    ("o7", *scan("#s IN (" + ", ".join([":v0"] * 101) + ")", operands(1)[1]), refused("FilterExpression", 101)),
    ("o8", *scan(f"a IN (a, {operands(100, 1)[0]})", operands(100, 1)[1], names=None), refused("FilterExpression", 101)),
    ("l101", *legacy(101), None),
    ("l300", *legacy(300), None),
    (
        "lq101",
        "query",
        {
            "KeyConditions": {
                "pk": {"AttributeValueList": [{"S": "p1"}], "ComparisonOperator": "EQ"}
            },
            "QueryFilter": legacy_in(101),
        },
        None,
    ),
    ("le101", "put_item", {"Item": ITEM, "Expected": legacy_in(101)}, FAILED),
]


@pytest.mark.parametrize("case, op, params, want", ROWS, ids=[row[0] for row in ROWS])
def test_in_list_operand_count(dynamodb_client, table, case, op, params, want):
    if op in ("Put", "ConditionCheck"):
        args = {"TransactItems": [{op: {"TableName": table, **params}}]}
        op = "transact_write_items"
    else:
        args = {"TableName": table, **params}
    request = getattr(dynamodb_client, op)
    if want is None:
        assert request(**args)["ResponseMetadata"]["HTTPStatusCode"] == 200, case
    else:
        assert _error(lambda: request(**args)) == want, case
