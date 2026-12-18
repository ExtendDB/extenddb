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

import os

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


def _message_by(client, operation, statement, parameters=None):
    """The refusal text `operation` answers for `statement`, without the
    prefix ExecuteTransaction puts ahead of it."""
    member = {"Statement": statement}
    if parameters:
        member["Parameters"] = parameters
    if operation == "BatchExecuteStatement":
        response = client.batch_execute_statement(Statements=[member])
        err = response["Responses"][0]["Error"]
        assert err["Code"] == "ValidationError", err
        return err["Message"]
    if operation == "ExecuteTransaction":
        with pytest.raises(ClientError) as e:
            client.execute_transaction(TransactStatements=[member])
        err = e.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        prefix = "Validation failed in TransactStatements[0]: "
        assert err["Message"].startswith(prefix), err["Message"]
        return err["Message"][len(prefix) :]
    with pytest.raises(ClientError) as e:
        client.execute_statement(**member)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err["Message"]
    return err["Message"]


KEY = "pk = 'h' AND sk = 's'"

# The set refused is the one the service refuses first: the WHERE condition's
# sets come ahead of the SET values', and each is listed in its own written
# order, also when an earlier set in the text has the same members in another
# order (measured on the service 2026-12-08, each statement twice).
OWN_ORDER = [
    (f"SET a = <<1.0, 1>> WHERE {KEY} AND b = <<1, 1.0>>", "1, 1.0"),
    (f"SET v = <<1.50, 1.5>> WHERE {KEY} AND w = <<1.5, 1.50>>", "1.5, 1.50"),
    (f"SET a = <<2, 1.0, 1>> WHERE {KEY} AND v IN [<<1, 1.0, 2>>]", "1, 1.0, 2"),
    (f"SET a = <<1, 1.0>> WHERE {KEY} AND b = <<1.0, 1>>", "1.0, 1"),
    (f"SET a = 1 WHERE {KEY} AND v = <<1.50, 1.5>>", "1.50, 1.5"),
    # a sign or parentheses are not members of the set
    (f"SET a = <<- -1.0, 1>> WHERE {KEY}", "1.0, 1"),
    (f"SET a = <<(1.0), 1>> WHERE {KEY}", "1.0, 1"),
    (f"SET a = <<+1.0, 1>> WHERE {KEY}", "1.0, 1"),
    (f"SET a = <<-(5)>>, b = <<1.0, 1>> WHERE {KEY}", "1.0, 1"),
    (f"SET a = <<-(1.0), -1>> WHERE {KEY}", "-1.0, -1"),
    (f"SET a = <<-+1.0, -1>> WHERE {KEY}", "-1.0, -1"),
]


@pytest.mark.parametrize(
    "operation", ["ExecuteStatement", "BatchExecuteStatement", "ExecuteTransaction"]
)
@pytest.mark.parametrize("tail, members", OWN_ORDER)
def test_each_refused_set_lists_its_own_written_order(
    dynamodb_client, ctable, operation, tail, members
):
    statement = f'UPDATE "{ctable}" {tail}'
    assert _message_by(dynamodb_client, operation, statement) == duplicates(members)


def test_a_set_of_distinct_numbers_is_not_refused(dynamodb_client, ctable):
    statement = INSERT.format(t=ctable, value="<<1, 1.5, 10>>", pk="fix886-ok")
    dynamodb_client.execute_statement(Statement=statement)
    item = dynamodb_client.get_item(
        TableName=ctable, Key={"pk": {"S": "fix886-ok"}, "sk": {"S": "s"}}, ConsistentRead=True
    )["Item"]
    assert sorted(item["v"]["NS"], key=float) == ["1", "1.5", "10"]


STRINGS_BB = f"{PREFIX}b, b] contains duplicates."
N, S = {"N": "1"}, {"S": "q"}

# A set written with a member twice is refused in its written place: ahead of
# what is written after it, behind what is written before it, and a map or a
# set is met in the order written (measured by the reviewer on PR #2235,
# 2026-12-17, through the three operations). (statement, parameters, text)
WRITTEN_PLACE = [
    # ahead of a parameter, an empty path component, a path component the
    # condition refuses and a group the parser cannot read
    (f"UPDATE \"{{t}}\" SET v = <<1, 1>>, w = <<1, ?>> WHERE {KEY}", [N], duplicates("1, 1")),
    (
        "INSERT INTO \"{t}\" VALUE {{'pk': 'n2', 'sk': 's', 'v': <<'x', 'x'>>, 'w': <<'y', ?>>}}",
        [S],
        f"{PREFIX}x, x] contains duplicates.",
    ),
    (f"UPDATE \"{{t}}\" SET v = <<1, 1>>, a.\"\" = 1 WHERE {KEY}", None, duplicates("1, 1")),
    (f"UPDATE \"{{t}}\" SET v = <<2, 2>>, w = a.b.c[*] WHERE {KEY}", None, duplicates("2, 2")),
    (
        f"UPDATE \"{{t}}\" SET v = <<2, 2>>, w = (x IS MISSING) WHERE {KEY}",
        None,
        duplicates("2, 2"),
    ),
    # ahead of a SET_ADD or SET_DELETE call written after it
    (
        f"UPDATE \"{{t}}\" SET y = <<1, 1>>, x = set_add(z, <<'a'>>) WHERE {KEY}",
        None,
        duplicates("1, 1"),
    ),
    (
        f"UPDATE \"{{t}}\" SET y = <<'b', 'b'>>, x = set_add(z, <<'a'>>) WHERE {KEY}",
        None,
        STRINGS_BB,
    ),
    (
        f"UPDATE \"{{t}}\" SET y = <<1, 1>>, x = set_delete(z, <<'a'>>) WHERE {KEY}",
        None,
        duplicates("1, 1"),
    ),
    (
        f"UPDATE \"{{t}}\" SET y = {{{{'k': <<2, 2>>}}}}, x = set_add(z, <<'a'>>) WHERE {KEY}",
        None,
        duplicates("2, 2", "root.k"),
    ),
    # two maps of one clause with the same names, each in its written order
    (
        f"UPDATE \"{{t}}\" SET v = {{{{'z': 1, 'a': 2}}}}, "
        f"w = {{{{'a': <<3, 3.0>>, 'z': <<4, 4.0>>}}}} WHERE {KEY}",
        None,
        duplicates("3, 3.0", "root.a"),
    ),
    (
        f"UPDATE \"{{t}}\" SET a = 1 WHERE {KEY} AND m = {{{{'z': 1, 'a': 2}}}} "
        "AND n = {{'a': <<3, 3.0>>, 'z': <<4, 4.0>>}}",
        None,
        duplicates("3, 3.0", "root.a"),
    ),
    (
        "INSERT INTO \"{t}\" VALUE {{'pk': 'n3', 'sk': 's', 'v': {{'z': 1, 'a': 2}}, "
        "'w': {{'a': <<3, 3.0>>, 'z': <<4, 4.0>>}}}}",
        None,
        duplicates("3, 3.0", "root.a"),
    ),
    # a set is refused for its own repeat, not for one at another path
    (
        f"UPDATE \"{{t}}\" SET v = {{{{'a': <<1, 2>>, 'b': <<1, 1, 2>>}}}} WHERE {KEY}",
        None,
        duplicates("1, 1, 2", "root.b"),
    ),
]


@pytest.mark.parametrize(
    "operation", ["ExecuteStatement", "BatchExecuteStatement", "ExecuteTransaction"]
)
@pytest.mark.parametrize("template, parameters, message", WRITTEN_PLACE)
def test_a_set_written_with_a_member_twice_is_refused_in_its_written_place(
    dynamodb_client, ctable, operation, template, parameters, message
):
    statement = template.format(t=ctable)
    assert _message_by(dynamodb_client, operation, statement, parameters) == message

OVERFLOW = (
    "Number overflow. Attempting to store a number with magnitude larger than "
    "supported range under root"
)

# Answers of the extenddb head for statements nobody has measured on the
# service: each pins a guard of the parser, so the rows run against extenddb
# only. (statement, parameters, text)
HEAD_ANSWERS = [
    # an earlier SET refusal stays ahead of an empty bag in the WHERE condition
    (
        f"UPDATE \"{{t}}\" SET a.\"\" = 1, v = <<1, 1>> WHERE {KEY} AND x = <<>>",
        None,
        "Path component cannot be an empty string",
    ),
    # a group after a SET call keeps the syntax error, also with a repeat after it
    (
        f"UPDATE \"{{t}}\" SET x = set_add(z, <<'a'>>), w = (x IS MISSING) WHERE {KEY}",
        None,
        "Statement wasn't well formed, can't be processed: Expected RIGHT_PAREN",
    ),
    (
        f"UPDATE \"{{t}}\" SET x = set_add(z, <<'a'>>), w = (x IS MISSING), v = <<1, 1>> "
        f"WHERE {KEY}",
        None,
        "Statement wasn't well formed, can't be processed: Expected RIGHT_PAREN",
    ),
    # the repeat in the WHERE set is refused after one in SET is met first
    (f"UPDATE \"{{t}}\" SET w = <<2, 2>> WHERE {KEY} AND x = <<1, 1>>", None, duplicates("1, 1")),
    # a number out of range after a repeat in the same set
    (f"UPDATE \"{{t}}\" SET v = <<1, 1, 1e200>> WHERE {KEY}", None, OVERFLOW),
    # a number out of range in a later assignment
    (f"UPDATE \"{{t}}\" SET v = <<1, 1>>, w = 1e200 WHERE {KEY}", None, duplicates("1, 1")),
]


@pytest.mark.skipif(
    not os.environ.get("EXTENDDB_TEST_ENDPOINT"),
    reason="head answers that have not been measured on the service",
)
@pytest.mark.parametrize(
    "operation", ["ExecuteStatement", "BatchExecuteStatement", "ExecuteTransaction"]
)
@pytest.mark.parametrize("template, parameters, message", HEAD_ANSWERS)
def test_head_answers_of_the_written_place_guards(
    dynamodb_client, ctable, operation, template, parameters, message
):
    statement = template.format(t=ctable)
    assert _message_by(dynamodb_client, operation, statement, parameters) == message
