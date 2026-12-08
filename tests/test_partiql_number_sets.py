# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the refusal of a PartiQL number set literal
with two members of one value.

The service lists the members in the order written, as the decimals they
read as, and ends the text with ``! under <path>``. A set with a member
written twice (``<<1, 1>>``, ``<<+1, 1>>``) gets the same text as one with
members that differ in how they are written (``<<1, 1.0>>``). Every
expected value was measured on the service (2026-12-07, us-east-1), each
statement twice.

EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the tests run
against the live service with the default credential chain.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

PREFIX = "One or more parameter values were invalid: Input collection ["


def duplicates(members: str, path: str = "root") -> str:
    return f"{PREFIX}{members}] contains duplicates! under {path}"


@pytest.fixture(scope="module")
def ctable(dynamodb_client):
    """A table keyed on a string pk and a string sk."""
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


def _message(client, statement):
    with pytest.raises(ClientError) as e:
        client.execute_statement(Statement=statement)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err["Message"]
    return err["Message"]


UPDATE = "UPDATE \"{t}\" SET v = {value} WHERE pk = 'h' AND sk = 's'"
INSERT = "INSERT INTO \"{t}\" VALUE {{'pk': '{pk}', 'sk': 's', 'v': {value}}}"


@pytest.mark.parametrize(
    "template, value, members, path",
    [
        (UPDATE, "<<1.50, 1.5>>", "1.50, 1.5", "root"),
        (UPDATE, "<<-1e2, -100>>", "-1E+2, -100", "root"),
        (UPDATE, "<<12e3, 12000>>", "1.2E+4, 12000", "root"),
        (UPDATE, "<<2, 1, 1.0>>", "2, 1, 1.0", "root"),
        (UPDATE, "<<1, 1>>", "1, 1", "root"),
        (UPDATE, "<<+1, 1>>", "1, 1", "root"),
        (UPDATE, "<<1, 1, 1>>", "1, 1, 1", "root"),
        (UPDATE, "<<1, 2, 2.0, 1>>", "1, 2, 2.0, 1", "root"),
        (UPDATE, "<<1e0, 1>>", "1, 1", "root"),
        (UPDATE, "<<0.0, -0>>", "0.0, 0", "root"),
        (UPDATE, "<<1.0e1, 10>>", "10, 10", "root"),
        (UPDATE, "<<007, 7>>", "7, 7", "root"),
        (UPDATE, "<<0.0000001, 1e-7>>", "1E-7, 1E-7", "root"),
        (UPDATE, "{'k': <<1, 1.0>>}", "1, 1.0", "root.k"),
        (UPDATE, "[<<1, 1.0>>]", "1, 1.0", "root[0]"),
        (INSERT, "<<1, 1>>", "1, 1", "root"),
        (INSERT, "<<2, 1.0, 1>>", "2, 1.0, 1", "root"),
    ],
)
def test_a_number_set_refusal_lists_the_members_in_the_order_written(
    dynamodb_client, ctable, template, value, members, path
):
    statement = template.format(t=ctable, value=value, pk="fix886-i")
    assert _message(dynamodb_client, statement) == duplicates(members, path)


def test_a_set_of_distinct_numbers_is_not_refused(dynamodb_client, ctable):
    statement = INSERT.format(t=ctable, value="<<1, 1.5, 10>>", pk="fix886-ok")
    dynamodb_client.execute_statement(Statement=statement)
    item = dynamodb_client.get_item(
        TableName=ctable, Key={"pk": {"S": "fix886-ok"}, "sk": {"S": "s"}}, ConsistentRead=True
    )["Item"]
    assert sorted(item["v"]["NS"], key=float) == ["1", "1.5", "10"]
