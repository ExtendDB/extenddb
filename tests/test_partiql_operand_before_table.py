# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the operand type of a PartiQL UPDATE `+`.

The service refuses a SET value whose `+` has a literal, or a `?` bound to a
value, that is not a number before it looks up the table, so a table that does
not exist gets the operand type refusal. The statement holds 301 operators
beside it. In ExecuteTransaction the refusal names the statement, on a table
that exists and on one that does not. Expected values were measured on the
service in us-east-1 on 2026-12-13.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

OPERAND = (
    "Incorrect operand type for operator or function; operator or function: +, operand type: "
)
MANY = ", ".join(f"z{i} = 1 + {i}" for i in range(301))
LITERALS = [
    ("'x'", "S"),
    ("true", "BOOL"),
    ("null", "NULL"),
    ("[1]", "L"),
    ("{'a': 1}", "M"),
    ("<<1>>", "NS"),
    ("<<'a'>>", "SS"),
]
PARAMETERS = [
    ({"S": "x"}, "S"),
    ({"BOOL": True}, "BOOL"),
    ({"NULL": True}, "NULL"),
    ({"L": [{"N": "1"}]}, "L"),
    ({"M": {"a": {"N": "1"}}}, "M"),
    ({"NS": ["1"]}, "NS"),
    ({"SS": ["a"]}, "SS"),
    ({"B": b"x"}, "B"),
    ({"BS": [b"x"]}, "BS"),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture
def missing_table():
    return f"extenddb-test-{uuid.uuid4().hex[:12]}"


def _refusal(call, **kwargs):
    with pytest.raises(ClientError) as ei:
        call(**kwargs)
    err = ei.value.response["Error"]
    return err["Code"], err["Message"]


def _sql(name, value, side):
    operands = f"{value} + a" if side == "left" else f"a + {value}"
    return f'UPDATE "{name}" SET y = {operands}, {MANY} WHERE pk = \'q\''


@pytest.mark.parametrize("side", ["left", "right"])
@pytest.mark.parametrize("value,code", LITERALS)
def test_literal_operand_is_refused_on_a_missing_table(
    dynamodb_client, missing_table, value, code, side
):
    got = _refusal(
        dynamodb_client.execute_statement, Statement=_sql(missing_table, value, side)
    )
    assert got == ("ValidationException", OPERAND + code)


@pytest.mark.parametrize("value,code", PARAMETERS)
def test_bound_operand_is_refused_on_a_missing_table(
    dynamodb_client, missing_table, value, code
):
    got = _refusal(
        dynamodb_client.execute_statement,
        Statement=_sql(missing_table, "?", "left"),
        Parameters=[value],
    )
    assert got == ("ValidationException", OPERAND + code)


@pytest.mark.parametrize("value,code", LITERALS[:2])
def test_literal_operand_is_refused_on_an_existing_table(dynamodb_client, table, value, code):
    got = _refusal(dynamodb_client.execute_statement, Statement=_sql(table, value, "left"))
    assert got == ("ValidationException", OPERAND + code)


@pytest.mark.parametrize("which", ["existing", "missing"])
def test_transaction_names_the_statement(dynamodb_client, table, missing_table, which):
    name = table if which == "existing" else missing_table
    got = _refusal(
        dynamodb_client.execute_transaction,
        TransactStatements=[{"Statement": _sql(name, "'x'", "left")}],
    )
    assert got == (
        "ValidationException",
        "Validation failed in TransactStatements[0]: " + OPERAND + "S",
    )


def _batch_refusal(client, statement, **extra):
    resp = client.batch_execute_statement(Statements=[{"Statement": statement, **extra}])
    err = resp["Responses"][0]["Error"]
    return err["Code"], err["Message"]


@pytest.mark.parametrize("which", ["existing", "missing"])
def test_batch_refuses_the_operand_on_either_table(dynamodb_client, table, missing_table, which):
    name = table if which == "existing" else missing_table
    got = _batch_refusal(dynamodb_client, _sql(name, "'x'", "left"))
    assert got == ("ValidationError", OPERAND + "S")


def test_transaction_names_the_second_statement(dynamodb_client, table, missing_table):
    ok = {"Statement": f'UPDATE "{table}" SET y = 1 WHERE pk = \'q\''}
    bad = {"Statement": _sql(missing_table, "'x'", "left")}
    got = _refusal(dynamodb_client.execute_transaction, TransactStatements=[ok, bad])
    assert got == (
        "ValidationException",
        "Validation failed in TransactStatements[1]: " + OPERAND + "S",
    )


def test_operand_is_refused_ahead_of_the_key_type(dynamodb_client, table):
    # Only the operand check decides this: without it the table's key type
    # check answers first.
    got = _refusal(
        dynamodb_client.execute_statement,
        Statement=f"UPDATE \"{table}\" SET y = 'x' + a WHERE pk = 1",
    )
    assert got == ("ValidationException", OPERAND + "S")


COUNT = "Number of parameters in request and statement don't match."


def test_parameter_count_comes_ahead_of_the_operand(dynamodb_client, table, missing_table):
    for name in (table, missing_table):
        sql = f"UPDATE \"{name}\" SET z = ?, y = 'x' + a WHERE pk = 'q'"
        assert _refusal(dynamodb_client.execute_statement, Statement=sql) == (
            "ValidationException",
            COUNT,
        )
        assert _batch_refusal(dynamodb_client, sql) == ("ValidationError", COUNT)
        assert _refusal(
            dynamodb_client.execute_transaction, TransactStatements=[{"Statement": sql}]
        ) == ("ValidationException", "Validation failed in TransactStatements[0]: " + COUNT)


@pytest.mark.parametrize(
    "value,symbol,code",
    [
        ("('x' + a) - true", "+", "S"),
        ("'x' - (true + a)", "+", "BOOL"),
        ("if_not_exists(a, 'x' + 1) + true", "+", "S"),
        # Two failing operands or subtrees: the left comes first.
        ("'x' + true", "+", "S"),
        ("true + 'x'", "+", "BOOL"),
        ("('x' + a) - (true + a)", "+", "S"),
        ("(true + a) - ('x' + a)", "+", "BOOL"),
    ],
)
def test_innermost_operator_is_reported_first(dynamodb_client, table, missing_table, value, symbol, code):
    for name in (table, missing_table):
        got = _refusal(
            dynamodb_client.execute_statement,
            Statement=f'UPDATE "{name}" SET y = {value} WHERE pk = \'q\'',
        )
        assert got == (
            "ValidationException",
            f"Incorrect operand type for operator or function; operator or function: {symbol}, operand type: {code}",
        )


@pytest.mark.parametrize("sets,code", [("y = 'x' + a, z = true + a", "S"), ("y = true + a, z = 'x' + a", "BOOL")])
def test_first_set_clause_is_refused_first(dynamodb_client, table, missing_table, sets, code):
    for name in (table, missing_table):
        got = _refusal(
            dynamodb_client.execute_statement,
            Statement=f"UPDATE \"{name}\" SET {sets} WHERE pk = 'q'",
        )
        assert got == ("ValidationException", OPERAND + code)


def test_bound_left_operand_is_refused_before_the_right_literal(dynamodb_client, table, missing_table):
    for name in (table, missing_table):
        got = _refusal(
            dynamodb_client.execute_statement,
            Statement=f"UPDATE \"{name}\" SET y = ? + 'x' WHERE pk = 'q'",
            Parameters=[{"BOOL": True}],
        )
        assert got == ("ValidationException", OPERAND + "BOOL")


def _transaction_refusal(client, *statements):
    return _refusal(
        client.execute_transaction, TransactStatements=[{"Statement": s} for s in statements]
    )


def _type(op, ty):
    return f"Incorrect operand type for operator or function; operator or function: {op}, operand type: {ty}"


def test_transaction_refuses_the_earlier_member_first(dynamodb_client, table, missing_table):
    # The first four rows were measured 2026-12-18 on the service: each member
    # is checked in full, its condition and update expression included, before
    # the next one.
    arith = f"UPDATE \"{table}\" SET n = n + [1] WHERE pk = 'pq-arith'"
    cases = [
        # (members, index of the refused member, text)
        (
            [f"UPDATE \"{table}\" SET c = 1 WHERE pk = 'w1' AND b < attribute_exists(a)", arith],
            0,
            _type("<", "BOOL"),
        ),
        (
            [f"UPDATE \"{table}\" SET l = list_append(l, 1) WHERE pk = 'w2'", arith],
            0,
            _type("list_append", "N"),
        ),
        (
            [arith, f"UPDATE \"{table}\" SET s = 'beta' WHERE pk = 'k1' AND begins_with(s, 1)"],
            0,
            _type("+", "L"),
        ),
        (
            [f"UPDATE \"{missing_table}\" SET n = n + [1] WHERE pk = 'x'"],
            0,
            _type("+", "L"),
        ),
        # Not a service measurement: the arithmetic of an earlier member wins
        # over a later member's arithmetic, by the same rule.
        (
            [f"UPDATE \"{table}\" SET y = 'x' + a WHERE pk = 'q'", f"UPDATE \"{table}\" SET y = true + a WHERE pk = 'q'"],
            0,
            _type("+", "S"),
        ),
    ]
    for statements, index, text in cases:
        got = _transaction_refusal(dynamodb_client, *statements)
        assert got == (
            "ValidationException",
            f"Validation failed in TransactStatements[{index}]: {text}",
        ), statements


def test_transaction_refuses_an_earlier_operand_ahead_of_later_refusals(
    dynamodb_client, table, missing_table
):
    # Not measured on the service: these rows follow the rule measured
    # 2026-12-18 (each member in full before the next) for the refusals a
    # later member gets for its form, for a read and a write in one request,
    # and for a missing table.
    arith = f"UPDATE \"{table}\" SET n = n + [1] WHERE pk = 'pq-arith'"
    read = f"SELECT * FROM \"{table}\" WHERE pk = 's'"
    cases = [
        # (members, index of the refused member)
        ([arith, f"UPDATE \"{table}\" SET c = 1 WHERE pk = 'r' RETURNING ALL NEW *"], 0),
        ([arith, f"DELETE FROM \"{table}\" WHERE pk = 'r' RETURNING ALL OLD *"], 0),
        ([arith, f"SELECT * FROM \"{table}\".\"idx\" WHERE pk = 's'"], 0),
        ([arith, f"SELECT * FROM \"{table}\" WHERE n = 1"], 0),
        (
            [
                f"UPDATE \"{missing_table}\" SET n = n + [1] WHERE pk = 'x'",
                f"UPDATE \"{table}\" SET c = 1 WHERE pk = 'r' RETURNING ALL NEW *",
            ],
            0,
        ),
        ([read, arith], 1),
        ([arith, read], 0),
        # A missing table of an earlier member cancels the request only after
        # every member is checked.
        ([f"UPDATE \"{missing_table}\" SET c = 1 WHERE pk = 'x'", arith], 1),
    ]
    for statements, index in cases:
        got = _transaction_refusal(dynamodb_client, *statements)
        assert got == (
            "ValidationException",
            f"Validation failed in TransactStatements[{index}]: {_type('+', 'L')}",
        ), statements
