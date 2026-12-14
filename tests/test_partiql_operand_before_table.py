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
