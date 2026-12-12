# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a condition function as an operand in a PartiQL
WHERE.

The condition functions other than ``size`` are ``attribute_exists``,
``attribute_not_exists``, ``attribute_type``, ``begins_with`` and
``contains``. As an operand of a comparison or of ``BETWEEN``, or as a member
of ``IN``, such a call is the BOOL that its condition gives. The service runs
a statement with such a call in ``=``, ``<>`` or ``IN``. It runs one in a
SELECT, in an UPDATE or DELETE condition, in BatchExecuteStatement and in
ExecuteTransaction, also in an ``EXISTS(SELECT ...)`` member. ``<``, ``>=``
and ``BETWEEN`` refuse the call as a BOOL operand. The call gets the checks of
a condition first: its operand count, its document path and its operand types.

Dual-target: identical assertions run against real DynamoDB and against an
ExtendDB server (selected by EXTENDDB_TEST_ENDPOINT, see conftest). The
service gave every expected value in us-east-1 on 2026-12-12. The client, the
table and the helpers come from ``test_partiql_forms``.
"""

from __future__ import annotations

import pytest

from test_partiql_forms import (  # noqa: F401 (the fixtures are used by name)
    _exec,
    _get,
    _refusal,
    _txn_refusal,
    dynamodb_client,
    htable,
)

OPERAND_ITEMS = {
    "fv-1": {"a": {"S": "xa"}, "b": {"BOOL": True}, "n": {"N": "2"}},
    "fv-2": {"b": {"BOOL": False}, "n": {"N": "0"}},
    "fv-3": {"a": {"S": "yb"}, "b": {"BOOL": False}, "n": {"N": "5"}},
    "fv-4": {"a": {"N": "5"}, "b": {"BOOL": True}},
    "fv-5": {"a": {"S": "x"}},
    "fv-6": {},
}
OF_FV = " AND begins_with(pk, 'fv-')"
BOOL_OPERAND = (
    "Incorrect operand type for operator or function; operator or function: {}, operand type: BOOL"
)
OPERAND_COUNT = (
    "Incorrect number of operands for operator or function; "
    "operator or function: {}, number of operands: {}"
)
CHECK_FAILED = ("ConditionalCheckFailedException", "The conditional request failed")


@pytest.fixture(scope="module")
def fvtable(dynamodb_client, htable):
    """htable holding the fv- items."""
    for pk, attributes in OPERAND_ITEMS.items():
        dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": pk}, **attributes})
    return htable


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        ("pk = attribute_exists(a)", []),
        ("pk = attribute_not_exists(a)", []),
        ("pk = attribute_type(a, 'S')", []),
        ("pk = begins_with(a, 'x')", []),
        ("pk = contains(a, 'x')", []),
        ("pk <> attribute_exists(a)" + OF_FV, sorted(OPERAND_ITEMS)),
        ("b = attribute_exists(a)" + OF_FV, ["fv-1", "fv-2", "fv-4"]),
        ("b = attribute_not_exists(a)" + OF_FV, ["fv-3"]),
        ("b <> attribute_exists(a)" + OF_FV, ["fv-3", "fv-5", "fv-6"]),
        ("NOT (b = attribute_exists(a))" + OF_FV, ["fv-3", "fv-5", "fv-6"]),
        ("b = begins_with(a, 'x')" + OF_FV, ["fv-1", "fv-2", "fv-3"]),
        ("b = contains(a, 'x')" + OF_FV, ["fv-1", "fv-2", "fv-3"]),
        ("b = attribute_type(a, 'S')" + OF_FV, ["fv-1", "fv-2"]),
        ("true = attribute_exists(a)" + OF_FV, ["fv-1", "fv-3", "fv-4", "fv-5"]),
        ("b IN [attribute_exists(a), 'x']" + OF_FV, ["fv-1", "fv-2", "fv-4"]),
        ("pk = 'fv-1' AND b = attribute_exists(a)", ["fv-1"]),
        ("pk = 'fv-3' AND b = attribute_exists(a)", []),
        ("pk < attribute_exists(a)", ("ValidationException", BOOL_OPERAND.format("<"))),
        ("pk >= begins_with(a, 'x')", ("ValidationException", BOOL_OPERAND.format(">="))),
        (
            "n BETWEEN attribute_not_exists(a) AND 10",
            ("ValidationException", BOOL_OPERAND.format("BETWEEN")),
        ),
        (
            "pk < attribute_exists(a, b)",
            ("ValidationException", OPERAND_COUNT.format("attribute_exists", 2)),
        ),
        (
            "pk = attribute_exists(1)",
            (
                "ValidationException",
                "Operator or function requires a document path; "
                "operator or function: attribute_exists",
            ),
        ),
        ("pk = begins_with(a)", ("ValidationException", OPERAND_COUNT.format("begins_with", 1))),
        (
            "pk = begins_with(a, 1)",
            (
                "ValidationException",
                "Incorrect operand type for operator or function; "
                "operator or function: begins_with, operand type: N",
            ),
        ),
    ],
)
def test_condition_function_as_a_comparison_operand(dynamodb_client, fvtable, condition, expected):
    statement = f"SELECT pk FROM \"{fvtable}\" WHERE {condition}"
    if isinstance(expected, tuple):
        assert _refusal(dynamodb_client, statement) == expected
        return
    resp = _exec(dynamodb_client, statement, ConsistentRead=True)
    assert sorted(item["pk"]["S"] for item in resp["Items"]) == expected


@pytest.mark.parametrize(
    ("statement", "refusal"),
    [
        ("UPDATE \"{t}\" SET c = 1 WHERE pk = 'fw-w' AND b = attribute_exists(a)", None),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = 'fw-w' AND b = attribute_not_exists(a)",
            CHECK_FAILED,
        ),
        ("UPDATE \"{t}\" SET c = 1 WHERE pk = 'fw-w' AND b <> attribute_exists(a)", CHECK_FAILED),
        ("DELETE FROM \"{t}\" WHERE pk = 'fw-w' AND b = attribute_not_exists(a)", CHECK_FAILED),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = 'fw-w' AND b < attribute_exists(a)",
            ("ValidationException", BOOL_OPERAND.format("<")),
        ),
    ],
)
def test_condition_function_as_an_operand_in_a_write(dynamodb_client, htable, statement, refusal):
    item = {"pk": {"S": "fw-w"}, "a": {"S": "q"}, "b": {"BOOL": True}}
    dynamodb_client.put_item(TableName=htable, Item=item)
    statement = statement.format(t=htable)
    if refusal is None:
        _exec(dynamodb_client, statement)
        assert _get(dynamodb_client, htable, "fw-w") == {**item, "c": {"N": "1"}}
    else:
        assert _refusal(dynamodb_client, statement) == refusal
        assert _get(dynamodb_client, htable, "fw-w") == item


def test_condition_function_as_an_operand_in_a_transaction_and_a_batch(dynamodb_client, htable):
    item = {"pk": {"S": "fw-tb"}, "a": {"S": "q"}, "b": {"BOOL": True}}
    dynamodb_client.put_item(TableName=htable, Item=item)
    resp = dynamodb_client.execute_transaction(
        TransactStatements=[
            {
                "Statement": f"UPDATE \"{htable}\" SET c = 1 "
                f"WHERE pk = 'fw-tb' AND b = attribute_exists(a)"
            }
        ]
    )
    assert resp["Responses"] == []
    assert _get(dynamodb_client, htable, "fw-tb")["c"] == {"N": "1"}
    resp = dynamodb_client.batch_execute_statement(
        Statements=[
            {
                "Statement": f"UPDATE \"{htable}\" SET c = 2 "
                f"WHERE pk = 'fw-tb' AND b <> attribute_exists(a)"
            }
        ]
    )
    assert resp["Responses"] == [
        {
            "Error": {"Code": "ConditionalCheckFailed", "Message": CHECK_FAILED[1]},
            "TableName": htable,
        }
    ]
    assert _get(dynamodb_client, htable, "fw-tb")["c"] == {"N": "1"}


@pytest.mark.parametrize(
    ("function", "refusal"),
    [
        ("attribute_exists", None),
        (
            "attribute_not_exists",
            (
                "TransactionCanceledException",
                "Transaction cancelled, please refer cancellation reasons for specific "
                "reasons [ConditionalCheckFailed, None]",
                ["ConditionalCheckFailed", "None"],
            ),
        ),
    ],
)
def test_condition_function_as_an_operand_in_an_exists(dynamodb_client, htable, function, refusal):
    check, target = f"fe-{function}", f"fe-{function}-target"
    dynamodb_client.put_item(
        TableName=htable, Item={"pk": {"S": check}, "a": {"S": "xa"}, "b": {"BOOL": True}}
    )
    dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": target}})
    statements = [
        {
            "Statement": f"EXISTS(SELECT * FROM \"{htable}\" "
            f"WHERE pk = '{check}' AND b = {function}(a))"
        },
        {"Statement": f"UPDATE \"{htable}\" SET c = 1 WHERE pk = '{target}'"},
    ]
    if refusal is None:
        resp = dynamodb_client.execute_transaction(TransactStatements=statements)
        assert resp["Responses"] == []
        assert _get(dynamodb_client, htable, target) == {"pk": {"S": target}, "c": {"N": "1"}}
        return
    response = _txn_refusal(dynamodb_client, statements)
    error = response["Error"]
    reasons = [reason["Code"] for reason in response["CancellationReasons"]]
    assert (error["Code"], error["Message"], reasons) == refusal
    assert _get(dynamodb_client, htable, target) == {"pk": {"S": target}}
