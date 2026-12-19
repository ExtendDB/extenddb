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
a condition first: its operand count, its document path, a repeated first
operand and its operand types. A call refused for an operand type or a type
name is refused before the table is read, in the order the condition is
written, and ahead of the operand types of the comparison that takes it.

In a SELECT the service reads ``begins_with`` of the sort key as the sort key
condition wherever it stands, and the items it returns are not the ones the
BOOL of the call selects. ExtendDB refuses a call with a key attribute as an
argument there, as it refuses every call as an operand of a classic
expression.

Dual-target: identical assertions run against real DynamoDB and against an
ExtendDB server (selected by EXTENDDB_TEST_ENDPOINT, see conftest). The
service gave every expected value in us-east-1 on 2026-12-12, 2026-12-13,
2026-12-18 and 2026-12-19. The client, the tables and the helpers come from
``test_partiql_forms``.
"""

from __future__ import annotations

import os

import pytest
from botocore.exceptions import ClientError

from test_partiql_forms import (  # noqa: F401 (the fixtures are used by name)
    _exec,
    _get,
    _refusal,
    _txn_refusal,
    ctable,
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
REPEAT = (
    "The first operand must be distinct from the remaining operands for this operator or "
    "function; operator: {}, first operand: {}"
)
REPEAT_ITEM = {
    "a": {"S": "q"},
    "b": {"BOOL": True},
    "m": {"M": {"k": {"S": "q"}}},
    "l": {"L": [{"S": "q"}]},
}
NOT_ALLOWED = "The function is not allowed to be used this way in an expression; function: {}"
BEGINS_WITH_N = (
    "Incorrect operand type for operator or function; operator or function: begins_with, "
    "operand type: N"
)
KEY_FILTER = "Filter Expression can only contain non-primary key attributes: Primary key attribute: sk"
OPERAND_TYPE = (
    "Incorrect operand type for operator or function; operator or function: {}, operand type: {}"
)
DOCUMENT_PATH = "Operator or function requires a document path; operator or function: {}"
TYPE_NAME_X = (
    "Invalid attribute type name found; type: X, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
)
# ExtendDB lists the valid types of a PartiQL statement in the order of a
# classic expression, where the service lists them in another order (#1040).
TYPE_LIST_ORDER = pytest.mark.xfail(
    bool(os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()),
    reason="#1040: the valid types are listed in the order of a classic expression",
    raises=AssertionError,
    strict=True,
)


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
        ("b = contains(a, size(a))" + OF_FV, ["fv-2", "fv-3"]),
        # A call as an argument of contains or attribute_type (#2131).
        ("contains(a, attribute_exists(b))" + OF_FV, []),
        ("attribute_type(attribute_exists(a), 'BOOL')" + OF_FV, sorted(OPERAND_ITEMS)),
        (
            "begins_with(a, attribute_exists(b))",
            ("ValidationException", BOOL_OPERAND.format("begins_with")),
        ),
        ("pk < attribute_exists(a)", ("ValidationException", BOOL_OPERAND.format("<"))),
        ("n <= attribute_exists(a)", ("ValidationException", BOOL_OPERAND.format("<="))),
        ("n > contains(a, 'x')", ("ValidationException", BOOL_OPERAND.format(">"))),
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
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = 'fw-w' "
            "AND attribute_type(attribute_exists(a), 'BOOL')",
            None,
        ),
        (
            "DELETE FROM \"{t}\" WHERE pk = 'fw-w' AND contains(attribute_exists(a), 1)",
            CHECK_FAILED,
        ),
        # Measured 2026-12-18. With a string as its second operand, only the check
        # of the first operand keeps this condition out of the MongoDB query.
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = 'fw-w' AND contains(attribute_exists(a), 'q')",
            CHECK_FAILED,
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


@pytest.mark.parametrize(
    ("statement", "message"),
    [
        (
            "DELETE FROM \"{t}\" WHERE pk = '{k}' AND b = contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND b = contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND b = begins_with(a, a)",
            REPEAT.format("begins_with", "[a]"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND b IN [contains(a, a)]",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND b <> attribute_type(zz, zz)",
            REPEAT.format("attribute_type", "[zz]"),
        ),
        (
            "DELETE FROM \"{t}\" WHERE pk = '{k}' AND b <> begins_with(zz, zz)",
            REPEAT.format("begins_with", "[zz]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = contains(m.k, m.k)",
            REPEAT.format("contains", "[m, k]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = contains(a[0], a[0])",
            REPEAT.format("contains", "[a, [0]]"),
        ),
        ("SELECT * FROM \"{t}\" WHERE b = contains(a, a)", REPEAT.format("contains", "[a]")),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND NOT (b = contains(a, a))",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' OR b <> contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_type(a, a)",
            REPEAT.format("attribute_type", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b IN [b, contains(a, a)]",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND c < contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND n BETWEEN contains(a, a) AND 10",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = contains(a, a) "
            "AND c < attribute_exists(x)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = contains(a, a) AND begins_with(c, 1)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND c < attribute_exists(x) "
            "AND b = contains(a, a)",
            BOOL_OPERAND.format("<"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND d = d AND b = contains(a, a)",
            REPEAT.format("=", "[d]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, 1) AND b = contains(a, a)",
            BEGINS_WITH_N,
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND c = begins_with(yy, 1) "
            "AND b = begins_with(zz, zz)",
            BEGINS_WITH_N,
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, 1) AND d = d",
            BEGINS_WITH_N,
        ),
        # Measured 2026-12-13: so is a number as the first operand.
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND begins_with(1, c) AND d = d",
            BEGINS_WITH_N,
        ),
        # Measured 2026-12-18 (#1209).
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND size(1) = 1 AND d = d",
            OPERAND_TYPE.format("size", "N"),
        ),
        (
            "SELECT * FROM \"{t}-none\" WHERE pk = '{k}' AND b = contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
        # A call taken as an operand with a fault of its own, written before
        # a repeat, is refused for that fault (measured 2026-12-14).
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_exists(a, b) "
            "AND b = contains(a, a)",
            OPERAND_COUNT.format("attribute_exists", 2),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_exists(1) "
            "AND b = contains(a, a)",
            DOCUMENT_PATH.format("attribute_exists"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = begins_with(a) AND b = contains(a, a)",
            OPERAND_COUNT.format("begins_with", 1),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_type(a, 1) "
            "AND b = contains(a, a)",
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = size(a, b) AND b = contains(a, a)",
            OPERAND_COUNT.format("size", 2),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b IN [attribute_exists(1), contains(a, a)]",
            DOCUMENT_PATH.format("attribute_exists"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b IN [attribute_type(a, 1)] "
            "AND b = contains(a, a)",
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND n BETWEEN begins_with(a) "
            "AND contains(a, a)",
            OPERAND_COUNT.format("begins_with", 1),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND b = attribute_type(a, 1) "
            "AND b = contains(a, a)",
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "DELETE FROM \"{t}\" WHERE pk = '{k}' AND b = begins_with(a) AND b = contains(a, a)",
            OPERAND_COUNT.format("begins_with", 1),
        ),
        # So is an attribute_type predicate with a fault of its own, and a
        # call with a fault of its own in an IN or BETWEEN that repeats its
        # first operand (measured 2026-12-14).
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND attribute_type(a, 1) "
            "AND b = contains(a, a)",
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        pytest.param(
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND attribute_type(a, 'X') "
            "AND b = contains(a, a)",
            TYPE_NAME_X,
            marks=TYPE_LIST_ORDER,
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND attribute_type(a, 1) AND d = d",
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b IN [b, attribute_exists(1)]",
            DOCUMENT_PATH.format("attribute_exists"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b BETWEEN b AND begins_with(a)",
            OPERAND_COUNT.format("begins_with", 1),
        ),
        # A call with no fault of its own keeps the repeat after it.
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_exists(a) "
            "AND b = contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_type(a, 'S') "
            "AND b = contains(a, a)",
            REPEAT.format("contains", "[a]"),
        ),
    ],
)
def test_a_repeated_first_operand_of_a_call_operand_is_refused(
    dynamodb_client, htable, statement, message
):
    item = {"pk": {"S": "fr-w"}, **REPEAT_ITEM}
    dynamodb_client.put_item(TableName=htable, Item=item)
    statement = statement.format(t=htable, k="fr-w")
    assert _refusal(dynamodb_client, statement) == ("ValidationException", message)
    assert _get(dynamodb_client, htable, "fr-w") == item


def test_a_repeated_first_operand_of_a_call_operand_in_a_transaction_and_a_batch(
    dynamodb_client, htable
):
    item = {"pk": {"S": "fr-tb"}, **REPEAT_ITEM}
    dynamodb_client.put_item(TableName=htable, Item=item)
    where = "WHERE pk = 'fr-tb' AND b = contains(a, a)"
    update = f"UPDATE \"{htable}\" SET c = 1 {where}"
    exists = f"EXISTS(SELECT * FROM \"{htable}\" {where})"
    message = REPEAT.format("contains", "[a]")
    for statements in ([update], [exists, f"UPDATE \"{htable}\" SET c = 1 WHERE pk = 'fr-tb'"]):
        error = _txn_refusal(dynamodb_client, [{"Statement": s} for s in statements])["Error"]
        assert (error["Code"], error["Message"]) == (
            "ValidationException",
            "Validation failed in TransactStatements[0]: " + message,
        )
    for statement in (update, f"SELECT * FROM \"{htable}\" {where}"):
        resp = dynamodb_client.batch_execute_statement(Statements=[{"Statement": statement}])
        assert resp["Responses"][0]["Error"] == {"Code": "ValidationError", "Message": message}
    assert _get(dynamodb_client, htable, "fr-tb") == item


N_1 = [{"N": "1"}]
BOOL_TRUE = [{"BOOL": True}]


# A prefix parameter of a type begins_with refuses, written before a repeat,
# is refused for its type; one of a type it takes keeps the repeat (measured
# 2026-12-14).
@pytest.mark.parametrize(
    ("statement", "parameters", "message"),
    [
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, ?) AND b = contains(a, a)",
            N_1,
            BEGINS_WITH_N,
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, ?) AND b = contains(a, a)",
            BOOL_TRUE,
            OPERAND_TYPE.format("begins_with", "BOOL"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND begins_with(c, ?) "
            "AND b = contains(a, a)",
            N_1,
            BEGINS_WITH_N,
        ),
        (
            "DELETE FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, ?) AND b = contains(a, a)",
            BOOL_TRUE,
            OPERAND_TYPE.format("begins_with", "BOOL"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND c = begins_with(yy, ?) "
            "AND b = begins_with(zz, zz)",
            N_1,
            BEGINS_WITH_N,
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND c = begins_with(yy, ?) "
            "AND b = begins_with(zz, zz)",
            BOOL_TRUE,
            OPERAND_TYPE.format("begins_with", "BOOL"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b = attribute_type(a, ?) "
            "AND b = contains(a, a)",
            N_1,
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND attribute_type(a, ?) "
            "AND b = contains(a, a)",
            N_1,
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND attribute_type(a, ?) "
            "AND b = contains(a, a)",
            BOOL_TRUE,
            OPERAND_TYPE.format("attribute_type", "BOOL"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND b IN [b, attribute_type(a, ?)]",
            N_1,
            OPERAND_TYPE.format("attribute_type", "N"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND c = begins_with(yy, ?) "
            "AND b = begins_with(zz, zz)",
            [{"S": "x"}],
            REPEAT.format("begins_with", "[zz]"),
        ),
        (
            "DELETE FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, ?) AND b = contains(zz, zz)",
            [{"S": "x"}],
            REPEAT.format("contains", "[zz]"),
        ),
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND begins_with(c, ?) AND b = contains(a, a)",
            [{"B": b"x"}],
            REPEAT.format("contains", "[a]"),
        ),
        # Measured 2026-12-18 (#1209): so is a size() parameter.
        (
            "SELECT * FROM \"{t}\" WHERE pk = '{k}' AND size(?) = 1 AND d = d",
            BOOL_TRUE,
            OPERAND_TYPE.format("size", "BOOL"),
        ),
        (
            "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND size(?) = 1 AND d = d",
            [{"NULL": True}],
            OPERAND_TYPE.format("size", "NULL"),
        ),
    ],
)
def test_a_prefix_parameter_written_before_a_repeat_is_checked_for_its_type(
    dynamodb_client, htable, statement, parameters, message
):
    item = {"pk": {"S": "fp-w"}, **REPEAT_ITEM}
    dynamodb_client.put_item(TableName=htable, Item=item)
    statement = statement.format(t=htable, k="fp-w")
    assert _refusal(dynamodb_client, statement, parameters) == ("ValidationException", message)
    assert _get(dynamodb_client, htable, "fp-w") == item


def test_a_prefix_parameter_written_before_a_repeat_in_a_batch(dynamodb_client, htable):
    item = {"pk": {"S": "fp-b"}, **REPEAT_ITEM}
    dynamodb_client.put_item(TableName=htable, Item=item)
    statement = (
        f"UPDATE \"{htable}\" SET c = 1 WHERE pk = 'fp-b' AND begins_with(c, ?) "
        "AND b = contains(a, a)"
    )
    resp = dynamodb_client.batch_execute_statement(
        Statements=[{"Statement": statement, "Parameters": BOOL_TRUE}]
    )
    assert resp["Responses"][0]["Error"] == {
        "Code": "ValidationError",
        "Message": OPERAND_TYPE.format("begins_with", "BOOL"),
    }
    assert _get(dynamodb_client, htable, "fp-b") == item


TXN_MEMBERS = {
    "UPDATE": "UPDATE \"{t}\" SET c = 1 WHERE pk = '{k}' AND {where}",
    "DELETE": "DELETE FROM \"{t}\" WHERE pk = '{k}' AND {where}",
    "EXISTS": "EXISTS(SELECT * FROM \"{t}\" WHERE pk = '{k}' AND {where})",
}


# In ExecuteTransaction a call with a fault of its own is refused in the
# position of its member, ahead of a repeat in a later member (measured
# 2026-12-14). Each condition is the WHERE of one UPDATE member, or a
# (member kind, WHERE, parameters) row.
@pytest.mark.parametrize(
    ("conditions", "message"),
    [
        (
            ["b = attribute_exists(1)", "b = contains(a, a)"],
            DOCUMENT_PATH.format("attribute_exists"),
        ),
        (
            ["b = contains(a, a)", "b = attribute_exists(1)"],
            REPEAT.format("contains", "[a]"),
        ),
        (["b = attribute_exists(1)"], DOCUMENT_PATH.format("attribute_exists")),
        # Measured 2026-12-18 (#2131).
        (["begins_with(a, attribute_exists(b))"], BOOL_OPERAND.format("begins_with")),
        (["begins_with(c, 1)", "b = contains(a, a)"], BEGINS_WITH_N),
        (
            ["b = attribute_exists(1) AND b = contains(a, a)"],
            DOCUMENT_PATH.format("attribute_exists"),
        ),
        # Measured 2026-12-18 (#1209).
        (["size(1) = 1 AND begins_with(c, 1)"], OPERAND_TYPE.format("size", "N")),
        (["size(1) = 1 AND b = contains(a, a)"], OPERAND_TYPE.format("size", "N")),
        (["size(1) = 1 AND d = d"], OPERAND_TYPE.format("size", "N")),
        (["size(size(true)) = 1 AND d = d"], OPERAND_TYPE.format("size", "BOOL")),
        (["size(size(a, b)) = 1 AND d = d"], OPERAND_COUNT.format("size", 2)),
        (["size(1) = 1 AND begins_with(1, c)"], OPERAND_TYPE.format("size", "N")),
        # A begins_with first operand of the wrong type written before a
        # refused size call is the refusal (measured 2026-12-18, #1209).
        ([("UPDATE", "begins_with(1, c) AND size(1) = 1", None)], BEGINS_WITH_N),
        (
            [("DELETE", "begins_with(true, c) AND size(1) = 1", None)],
            OPERAND_TYPE.format("begins_with", "BOOL"),
        ),
        (
            [("EXISTS", "begins_with(?, c) AND size(1) = 1", N_1), "attribute_exists(a)"],
            BEGINS_WITH_N,
        ),
        ([("UPDATE", "begins_with(1, 'a') AND size(1) = 1", None)], BEGINS_WITH_N),
        ([("DELETE", "c = begins_with(1, c) AND size(1) = 1", None)], BEGINS_WITH_N),
        (
            [("EXISTS", "begins_with(1, c) AND size(?) = 1", BOOL_TRUE), "attribute_exists(a)"],
            BEGINS_WITH_N,
        ),
        ([("UPDATE", "begins_with(1, c) AND size(size(s)) = 1", None)], BEGINS_WITH_N),
        ([("DELETE", "(begins_with(1, c) OR size(1) = 1)", None)], BEGINS_WITH_N),
        (
            [("EXISTS", "(begins_with(1, c) OR size(?) = 1)", BOOL_TRUE), "attribute_exists(a)"],
            BEGINS_WITH_N,
        ),
        ([("UPDATE", "(begins_with(1, c) OR size(size(s)) = 1)", None)], BEGINS_WITH_N),
        ([("DELETE", "begins_with(1, c) AND size(1) = 1 AND d = d", None)], BEGINS_WITH_N),
        # Two calls in one predicate are refused in written order too
        # (measured 2026-12-18).
        (["c IN [begins_with(1, c), size(1)]"], BEGINS_WITH_N),
        (["size(1) = begins_with(1, c)"], OPERAND_TYPE.format("size", "N")),
    ],
)
def test_a_call_with_a_fault_of_its_own_in_a_transaction_member(
    dynamodb_client, htable, conditions, message
):
    items = [{"pk": {"S": pk}, **REPEAT_ITEM} for pk in ("ft-w", "ft-v")]
    for item in items:
        dynamodb_client.put_item(TableName=htable, Item=item)
    statements = []
    for item, member in zip(items, conditions):
        kind, where, parameters = ("UPDATE", member, None) if isinstance(member, str) else member
        text = TXN_MEMBERS[kind].format(t=htable, k=item["pk"]["S"], where=where)
        statements.append({"Statement": text, **({"Parameters": parameters} if parameters else {})})
    error = _txn_refusal(dynamodb_client, statements)["Error"]
    assert (error["Code"], error["Message"]) == (
        "ValidationException",
        "Validation failed in TransactStatements[0]: " + message,
    )
    for item in items:
        assert _get(dynamodb_client, htable, item["pk"]["S"]) == item


# A call refused for the type of an operand is refused before the table is
# read: on a name no table carries (measured 2026-12-12), and ahead of the
# operand types of the comparison that takes it and of a later comparison
# (measured 2026-12-18). Each row is (statement, parameters, message). It runs
# on "{t}", a table keyed on pk (S) and sk (S), and on a name no table carries
# (measured 2026-12-19).
KEY_AB = "pk = 'alice' AND sk = 'bob'"
CALLS_BEFORE_THE_TABLE = [
    ("SELECT * FROM \"{t}\" WHERE pk = begins_with(a, 1)", None, BEGINS_WITH_N),
    # The calls among the operands of a call come first (measured 2026-12-18).
    (
        "SELECT * FROM \"{t}\" WHERE begins_with(1, size(1))",
        None,
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND size(true) < [1]",
        None,
        OPERAND_TYPE.format("size", "BOOL"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND size(1) < [1]",
        None,
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND [1] < size(1)",
        None,
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND size(size(s)) < [1]",
        None,
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND size(1) < ?",
        [{"L": [{"N": "1"}]}],
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND size(1) = 1 AND b < true",
        None,
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND begins_with(1, s) AND s < [1]",
        None,
        BEGINS_WITH_N,
    ),
    (
        f"UPDATE \"{{t}}\" SET q = 1 WHERE {KEY_AB} AND begins_with(z, 1) AND b < true",
        None,
        BEGINS_WITH_N,
    ),
    (
        f"SELECT * FROM \"{{t}}\" WHERE {KEY_AB} AND [1] < size(1)",
        None,
        OPERAND_TYPE.format("size", "N"),
    ),
    (
        f"SELECT * FROM \"{{t}}\" WHERE {KEY_AB} AND begins_with(z, 1) AND b < true",
        None,
        BEGINS_WITH_N,
    ),
]


@pytest.mark.parametrize("absent", [False, True], ids=["table", "absent-table"])
@pytest.mark.parametrize(("statement", "parameters", "message"), CALLS_BEFORE_THE_TABLE)
def test_a_call_is_refused_before_the_table_is_read(
    dynamodb_client, ctable, statement, parameters, message, absent
):
    statement = statement.format(t=f"{ctable}-none" if absent else ctable)
    assert _refusal(dynamodb_client, statement, parameters) == ("ValidationException", message)


# So is a type name of attribute_type (measured 2026-12-12). The valid types
# are compared as a set: ExtendDB lists them in another order (#1040).
def test_a_type_name_is_refused_before_the_table_is_read(dynamodb_client, ctable):
    statement = f"SELECT * FROM \"{ctable}-none\" WHERE pk = attribute_type(a, 'X')"
    code, message = _refusal(dynamodb_client, statement)
    text, _, types = message.partition("{")
    expected, _, expected_types = TYPE_NAME_X.partition("{")
    assert (code, text, set(types.rstrip("}").split(","))) == (
        "ValidationException",
        expected,
        set(expected_types.rstrip("}").split(",")),
    )


@pytest.fixture(scope="module")
def fktable(dynamodb_client, ctable):
    """ctable holding fk-p/s1 with a true b, and fk-p/s2 and fk-p/s3 with a false b."""
    for sk, b in (("s1", True), ("s2", False), ("s3", False)):
        dynamodb_client.put_item(
            TableName=ctable, Item={"pk": {"S": "fk-p"}, "sk": {"S": sk}, "b": {"BOOL": b}}
        )
    return ctable


# The service's answer, or the refusal of a call as an operand. Each other
# set of items is wrong: the call as a BOOL selects s2 and s3 for the first
# row, s3 for the second and the fourth, and s1 and s2 for the third.
@pytest.mark.parametrize(
    ("condition", "service"),
    [
        ("b = begins_with(sk, 's1')", ["s1"]),
        ("b = begins_with(sk, 's2')", []),
        ("b <> begins_with(sk, 's2')", []),
        ("b IN [begins_with(sk, 's2')]", ("ValidationException", KEY_FILTER)),
    ],
)
def test_begins_with_of_the_sort_key_as_an_operand_returns_no_other_items(
    dynamodb_client, fktable, condition, service
):
    statement = f"SELECT * FROM \"{fktable}\" WHERE pk = 'fk-p' AND {condition}"
    try:
        resp = _exec(dynamodb_client, statement, ConsistentRead=True)
    except ClientError as exc:
        error = exc.response["Error"]
        answer = (error["Code"], error["Message"])
    else:
        answer = sorted(item["sk"]["S"] for item in resp["Items"])
    assert answer in (service, ("ValidationException", NOT_ALLOWED.format("begins_with")))


def test_a_key_attribute_compared_with_a_call_is_refused_in_the_filter(dynamodb_client, fktable):
    statement = f"SELECT * FROM \"{fktable}\" WHERE pk = 'fk-p' AND sk = attribute_exists(a)"
    assert _refusal(dynamodb_client, statement) == ("ValidationException", KEY_FILTER)
