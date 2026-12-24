# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the refusal of a type name outside the ten type
codes in a PartiQL ``attribute_type`` call.

A statement lists the valid types in the order ``{N,BS,L,B,NULL,M,S,SS,NS,BOOL}``,
with no expression label. A condition or filter expression lists them in the
order ``{S,SS,N,NS,B,BS,BOOL,NULL,L,M}`` (``test_expression_semantics``).

Dual-target: identical assertions run against real DynamoDB and against an
ExtendDB server (selected by EXTENDDB_TEST_ENDPOINT, see conftest). The
service gave every expected value in us-east-1 on 2026-12-24, each request
twice. The client, the tables and the helpers come from ``test_partiql_forms``.
"""

from __future__ import annotations

import pytest

from test_partiql_forms import (  # noqa: F401 (the fixtures are used by name)
    _refusal,
    _txn_refusal,
    dynamodb_client,
    htable,
)


def _type_name(name):
    return (
        f"Invalid attribute type name found; type: {name}, valid types: "
        "{N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
    )


@pytest.fixture(scope="module")
def tntable(dynamodb_client, htable):
    """htable holding the tn-1 item."""
    dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": "tn-1"}, "a": {"S": "text"}})
    return htable


@pytest.mark.parametrize(
    ("statement", "parameters", "name"),
    [
        ("SELECT * FROM \"{t}\" WHERE attribute_type(a, 'X')", None, "X"),
        ("SELECT * FROM \"{t}\" WHERE pk = 'tn-1' AND attribute_type(a, 'X')", None, "X"),
        ("SELECT * FROM \"{t}\" WHERE attribute_type(a, ?)", [{"S": "X"}], "X"),
        ("SELECT * FROM \"{t}\" WHERE attribute_type(a, '')", None, ""),
        ("SELECT * FROM \"{t}\" WHERE attribute_type(a, 's')", None, "s"),
        ("SELECT * FROM \"{t}\" WHERE NOT attribute_type(a, 'X')", None, "X"),
        ("SELECT * FROM \"{t}\" WHERE pk = 'tn-1' AND b = attribute_type(a, 'X')", None, "X"),
        (
            "SELECT * FROM \"{t}\" WHERE attribute_type(a, 'INT') OR attribute_type(a, 'S')",
            None,
            "INT",
        ),
        ("SELECT * FROM \"{t}\" WHERE pk = 'tn-1' AND attribute_type(a, 'STRING')", None, "STRING"),
        ("UPDATE \"{t}\" SET c = 1 WHERE pk = 'tn-1' AND attribute_type(a, 'X')", None, "X"),
        ("DELETE FROM \"{t}\" WHERE pk = 'tn-1' AND attribute_type(a, 'X')", None, "X"),
    ],
)
def test_a_statement_lists_the_valid_types_in_its_own_order(
    dynamodb_client, tntable, statement, parameters, name
):
    statement = statement.format(t=tntable)
    assert _refusal(dynamodb_client, statement, parameters) == (
        "ValidationException",
        _type_name(name),
    )


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE \"{t}\" SET c = 1 WHERE pk = 'tn-1' AND attribute_type(a, 'X')",
        "SELECT * FROM \"{t}\" WHERE pk = 'tn-1' AND attribute_type(a, 'X')",
    ],
)
def test_a_transaction_member_lists_the_valid_types_in_the_statement_order(
    dynamodb_client, tntable, statement
):
    response = _txn_refusal(dynamodb_client, [{"Statement": statement.format(t=tntable)}])
    assert (response["Error"]["Code"], response["Error"]["Message"]) == (
        "ValidationException",
        "Validation failed in TransactStatements[0]: " + _type_name("X"),
    )
