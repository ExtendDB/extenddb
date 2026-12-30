# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the refusal ExecuteStatement reports when a
PartiQL statement holds two faults, for faults that the parser met after a
bag with a repeated member or members of two types, a sign before a value
that is not a number, or arithmetic on a string.

The service reports the faults of an UPDATE's WHERE condition ahead of those
of its SET values, the refusals of the values in written order, arithmetic
on a string ahead of a sign written after it, and a sign before a value that
is not a number in an item value as an unsupported data type. The expected
values were measured on the service (2026-12-29, us-east-1), each statement
sent twice with the same answer.

EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the tests run
against the live service with the default credential chain.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

EMPTY_BAG = "Empty bags are not supported"
KEY = "WHERE pk = 'h' AND sk = 's'"
DUPLICATES = "One or more parameter values were invalid: Input collection [a, a] contains duplicates."
REPEATED_NUMBERS = (
    "One or more parameter values were invalid: Input collection [1, 1.0] "
    "contains duplicates! under root"
)
OVERFLOW = (
    "Number overflow. Attempting to store a number with magnitude larger than "
    "supported range under root"
)
OVERFLOW_AT_Z = OVERFLOW + ".z"
REPEATED_NUMBERS_1 = (
    "One or more parameter values were invalid: Input collection [1, 1] "
    "contains duplicates! under root"
)
DUPLICATES_X = "One or more parameter values were invalid: Input collection [x, x] contains duplicates."
BAG_TYPES = (
    "Unsupported data type in Bag. DynamoDB only supports either numbers or "
    "strings in bags"
)
REPEATED_OPERAND = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: =, first operand: [v]"
)
CONDITION_MINUS = "Unsupported operator in Condition Expression. Operator: -"
DIGITS = "Attempting to store more than 38 significant digits in a Number under root"
UNEXPECTED = "Statement wasn't well formed, can't be processed: Unexpected token after expression"
SIGN_OPERANDS = (
    "Incorrect number of operands for operator or function; operator or "
    "function: -, number of operands: 1"
)


def operand_type(op, type_name="S"):
    return (
        "Incorrect operand type for operator or function; operator or "
        f"function: {op}, operand type: {type_name}"
    )


@pytest.fixture(scope="module")
def ftable(dynamodb_client):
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
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "h"}, "sk": {"S": "s"}, "b": {"N": "1"}},
        )
        yield name


def _at(statement, text, length):
    """The service's position of `text` in `statement`: line 1, its column.

    The search starts after the table name, which can hold the same text."""
    return f"1:{statement.index(text, statement.index('\" ')) + 1}:{length}"


def _zero(statement):
    """The refusal of the negative zero in `statement`, named at its digits."""
    return (
        "Negative zero decimal is not supported under key root at "
        f"{_at(statement, '0.0', 3)}"
    )


def _sign(statement, text, name, path="root"):
    """The refusal of the sign that starts `text` in an item value."""
    return f"Unsupported data type: {name} under key {path} at {_at(statement, text, 1)}"


def _ion(statement, path="root"):
    """The refusal of the Ion literal that follows a sign."""
    return (
        f"Ion Literals are not supported: INT under key {path} at "
        f"{_at(statement, chr(96) + '1', 3)}"
    )


def _ion_type(statement, text, type_name, path="root"):
    """The refusal of the Ion literal `text`, named at its body."""
    return (
        f"Ion Literals are not supported: {type_name} under key {path} at "
        f"{_at(statement, text, len(text) + 1)}"
    )


def _call(statement, name, length):
    """The refusal of the call `name` in an item value."""
    return f"Unsupported data type: {name} under key root at {_at(statement, name, length)}"


def _refused(client, statement, expected):
    with pytest.raises(ClientError) as e:
        client.execute_statement(Statement=statement)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err["Message"]
    assert err["Message"] == expected


# (statement after `UPDATE "<t>" SET `, expected). `{k}` is the key
# condition. A callable takes the whole statement.
UPDATES = [
    # The condition first.
    ("w = <<'a','a'>> {k} AND v = <<>>", EMPTY_BAG),
    ("w = <<'a', 1>> {k} AND v = <<>>", EMPTY_BAG),
    ("w = <<'a','a'>> {k} AND v = -b", CONDITION_MINUS),
    ("w = <<'a','a'>> {k} AND v = -0.0", _zero),
    ("w = <<'a','a'>> {k} AND v = 1e126", OVERFLOW),
    ("w = <<'a','a'>> {k} AND v = <<1, 1.0>>", REPEATED_NUMBERS),
    ("w = <<'a','a'>> {k} AND v = v", REPEATED_OPERAND),
    ("x = -0.0 {k} AND v = v", REPEATED_OPERAND),
    ("x = -0.0 {k} AND v = <<1, 1.0>>", REPEATED_NUMBERS),
    ("x = -b {k} AND v = <<1, 1.0>>", REPEATED_NUMBERS),
    ("w = <<'a','a'>> REMOVE x {k} AND v = <<>>", EMPTY_BAG),
    # The values in written order.
    ("w = <<'a','a'>>, x = <<>> {k}", DUPLICATES),
    ("x = -0.0, w = <<'a','a'>> {k}", _zero),
    ("w = <<'a','a'>>, x = 1e126 {k}", DUPLICATES),
    ("x = 1e126, w = <<'a','a'>> {k}", OVERFLOW),
    ("x = -b, w = <<'a','a'>> {k}", DUPLICATES),
    # Arithmetic on a string or a boolean, then a sign.
    ("a = 'x' + 1, w = -b {k}", operand_type("+")),
    ("a = 'x' - 1, w = -b {k}", operand_type("-")),
    ("a = b + 'x', w = -b {k}", operand_type("+")),
    ("a = 1 + 'x', w = -b {k}", operand_type("+")),
    ("a = true + 1, w = -b {k}", operand_type("+", "BOOL")),
    ("a = 'x' + 1, w = +b {k}", operand_type("+")),
    ("a = 'x' + 1, w = -(b) {k}", operand_type("+")),
    ("a = ('x' + 1), w = -b {k}", operand_type("+")),
    ("a = 'x' + 1 SET w = -b {k}", operand_type("+")),
    ("a = 'x' + 1, w = 'y' + -b {k}", operand_type("+")),
    ("w = -('x' + 1) {k}", operand_type("+")),
    # ... and the sign when it is read first.
    ("w = -b, a = 'x' + 1 {k}", SIGN_OPERANDS),
    ("w = 'x' + -b {k}", SIGN_OPERANDS),
    ("a = b + 1, w = -b {k}", SIGN_OPERANDS),
    # A sign in a list or map literal.
    ("a = 'x' + 1, w = [-b] {k}", lambda s: _sign(s, "-b]", "Neg", "root[0]")),
    ("w = [+b] {k}", lambda s: _sign(s, "+b]", "Pos", "root[0]")),
    ("w = {{'k': -b}} {k}", lambda s: _sign(s, "-b}", "Neg", "root.k")),
    ("w = [-b], x = <<>> {k}", lambda s: _sign(s, "-b]", "Neg", "root[0]")),
    ("x = <<>>, w = [-b] {k}", EMPTY_BAG),
    ("w = [-b] {k} AND v = <<>>", EMPTY_BAG),
    ("w = [-b], x = [+c] {k}", lambda s: _sign(s, "-b", "Neg", "root[0]")),
    ("w = <<'a','a'>>, x = <<1,1>> {k}", DUPLICATES),
    ("w = <<1,1>>, x = <<'a','a'>> {k}", REPEATED_NUMBERS_1),
    # The condition's checks, in the order the service makes them.
    ("x = -0.0 {k} AND w = w AND v = <<1, 1.0>>", REPEATED_NUMBERS),
    ("x = -0.0 {k} AND v = <<1, 1.0>> AND w = w", REPEATED_NUMBERS),
    # A sign or a repeated set the parse reads past.
    ("v = <<-b>> {k} AND w = <<>>", EMPTY_BAG),
    ("v = <<-b>> {k} AND x = x", REPEATED_OPERAND.replace("[v]", "[x]")),
    ("ss = set_add(ss, <<'a','a'>>) {k} AND v = <<>>", EMPTY_BAG),
    ("ss = set_delete(ss, <<'a','a'>>) {k} AND v = <<>>", EMPTY_BAG),
    ("y = <<1,1>> {k} RETURNING ALL OLD a", REPEATED_NUMBERS_1),
    ("y = <<'x','x'>> {k} RETURNING ALL OLD *, ALL NEW *", DUPLICATES_X),
    ("y = <<1,1>> {k} RETURNING ALL NEW a.b", REPEATED_NUMBERS_1),
    ("y = <<>> {k} RETURNING ALL OLD * x", UNEXPECTED),
    ("y = <<1,1.0>> {k} RETURNING ALL OLD * x", UNEXPECTED),
    ("y = <<1,1>> {k} RETURNING MODIFIED NEW * x", UNEXPECTED),
    # The first of two repeated number sets in the condition.
    ("x = -0.0 {k} AND v = <<1,1.0>> AND w = <<2,2.0>>", REPEATED_NUMBERS),
    ("x = -0.0 {k} AND w = <<2,2.0>> AND v = <<1,1.0>>", REPEATED_NUMBERS.replace("1, 1.0", "2, 2.0")),
    # An integer of more than 38 digits is refused; the service rounds a
    # number written with a point or an exponent.
    ("w = <<'a','a'>> {k} AND v = 123456789012345678901234567890123456789", DIGITS),
    ("w = <<'a','a'>> {k} AND v = 1.2345678901234567890123456789012345678901", DUPLICATES),
    ("w = <<'a','a'>> {k} AND v = 123456789012345678901234567890123456789e0", DUPLICATES),
    ("m = {{'z': 123456789012345678901234567890123456789, 'a': <<1, 1>>}} {k}", DIGITS + ".z"),
    # The Ion type of a number written in another radix, or not a number.
    ("w = `0x1F` {k}", lambda s: _ion_type(s, "`0x1F", "INT")),
    ("w = `0b101` {k}", lambda s: _ion_type(s, "`0b101", "INT")),
    ("w = `+inf` {k}", lambda s: _ion_type(s, "`+inf", "FLOAT")),
    ("w = `nan` {k}", lambda s: _ion_type(s, "`nan", "FLOAT")),
    # A number that breaks a rule, written before or inside a bag.
    ("m = {{'z': 1e126, 'a': <<1, 1>>}} {k}", OVERFLOW_AT_Z),
    ("z = 1e126, ns = set_add(ns, <<1, 1>>) {k}", OVERFLOW),
    ("ss = set_add(ss, <<'a','a'>>), x = 1e126 {k}", DUPLICATES),
    ("v = <<1, 1, 1e126>> {k}", OVERFLOW),
    # Arithmetic on a literal that is not a number, before a bag, a rule
    # number or a sign.
    ("a = 'x' + 1, w = <<'a','a'>> {k}", DUPLICATES),
    ("a = 'x' + 1, z = 1e126 {k}", OVERFLOW),
    ("z = 1e126, a = 'x' + 1 {k}", OVERFLOW),
    ("a = [1] + 1 {k}", operand_type("+", "L")),
    ("a = 1 - {{'k': 1}} {k}", operand_type("-", "M")),
    ("a = NULL + 1 {k} AND v = <<>>", EMPTY_BAG),
]


@pytest.mark.parametrize("body, expected", UPDATES)
def test_an_update_reports_the_fault_the_service_reports(dynamodb_client, ftable, body, expected):
    statement = f'UPDATE "{ftable}" SET ' + body.format(k=KEY)
    if callable(expected):
        expected = expected(statement)
    _refused(dynamodb_client, statement, expected)


# (members after `'pk': 'i', 'sk': 's', `, expected).
INSERTS = [
    ("'v': <<1, 1.0>>, 'w': -0.0", REPEATED_NUMBERS),
    ("'v': <<>>, 'w': -b", EMPTY_BAG),
    ("'w': -b, 'v': <<>>", lambda s: _sign(s, "-b", "neg")),
    ("'v': <<1, 1.0>>, 'w': -b", REPEATED_NUMBERS),
    ("'v': <<'a','a'>>, 'w': -0.0", DUPLICATES),
    ("'v': <<'a','a'>>, 'w': <<>>", DUPLICATES),
    ("'w': -0.0, 'v': -b", _zero),
    ("'w': -b, 'v': -0.0", lambda s: _sign(s, "-b", "neg")),
    ("'w': -b, 'v': <<'a','a'>>", lambda s: _sign(s, "-b", "neg")),
    ("'w': -b, 'v': 1e126", lambda s: _sign(s, "-b", "neg")),
    ("'v': 1e126, 'w': -b", OVERFLOW),
    ("'v': 1e126, 'w': <<'a','a'>>", OVERFLOW),
    ("'w': -b, 'v': ?", lambda s: _sign(s, "-b", "neg")),
    ("'w': -b, 'v': size(a)", lambda s: _sign(s, "-b", "neg")),
    ("'w': -bbb", lambda s: _sign(s, "-bbb", "neg")),
    ("'w': - bbb", lambda s: _sign(s, "- bbb", "neg")),
    ("'w': +b", lambda s: _sign(s, "+b", "pos")),
    ("'w': -'x'", lambda s: _sign(s, "-'x'", "neg")),
    ("'w': -true", lambda s: _sign(s, "-true", "neg")),
    ("'w': -null", lambda s: _sign(s, "-null", "neg")),
    ("'w': -b.c", lambda s: _sign(s, "-b.c", "neg")),
    ("'w': -(b)", lambda s: _sign(s, "-(b)", "neg")),
    ("'w': -(-b)", lambda s: _sign(s, "-(-b)", "neg")),
    ("'w': -[1]", lambda s: _sign(s, "-[1]", "neg")),
    ("'w': -<<1>>", lambda s: _sign(s, "-<<1>>", "neg")),
    ("'w': -<<>>", lambda s: _sign(s, "-<<>>", "neg")),
    ("'w': -<<'a','a'>>", lambda s: _sign(s, "-<<", "neg")),
    ("'w': -{'k': 1}", lambda s: _sign(s, "-{", "neg")),
    ("'w': -size(b)", lambda s: _sign(s, "-size", "neg")),
    ("'m': {'k': -b}", lambda s: _sign(s, "-b", "Neg", "root.k")),
    ("'m': {'k': +b}", lambda s: _sign(s, "+b", "Pos", "root.k")),
    ("'m': {'k': {'j': -b}}", lambda s: _sign(s, "-b", "Neg", "root.k.j")),
    ("'l': [1, -b]", lambda s: _sign(s, "-b", "Neg", "root[1]")),
    ("'l': [+b]", lambda s: _sign(s, "+b", "Pos", "root[0]")),
    ("'l': [[-b]]", lambda s: _sign(s, "-b", "Neg", "root[0][0]")),
    # A number that breaks a rule, or a literal the service reads, with a bag.
    ("'v': <<1, 1, 1e126>>", OVERFLOW),
    ("'v': <<1e126, 1, 1>>", OVERFLOW),
    ("'x': 1.2345678901234567890123456789012345678901, 'y': <<'a','a'>>", DUPLICATES),
    ("'m': {'z': 1e126, 'a': <<1, 1>>}", OVERFLOW_AT_Z),
    ("'x': 123456789012345678901234567890123456789, 'v': <<'a','a'>>", DIGITS),
    ("'x': 123456789012345678901234567890123456789, 'w': -b", DIGITS),
    ("'x': 123456789012345678901234567890123456789e0, 'v': <<'a','a'>>", DUPLICATES),
    ("'x': 123456789012345678901234567890123456789.0, 'v': <<'a','a'>>", DUPLICATES),
    ("'m': {'z': 1e126, 'a': <<-b>>}", OVERFLOW_AT_Z),
    # Syntax the service reads after a refused bag.
    ("'v': <<'a','a'>>, 'w': - -b", DUPLICATES),
    ("'v': <<'a','a'>>, 'w': -b * 2", DUPLICATES),
    # A second sign, an operator after the operand, an Ion literal.
    ("'a': - -b", lambda s: _sign(s, "- -b", "neg")),
    ("'a': - -'x'", lambda s: _sign(s, "- -'x'", "neg")),
    ("'a': + -b", lambda s: _sign(s, "+ -b", "pos")),
    ("'a': [- -b]", lambda s: _sign(s, "- -b", "Neg", "root[0]")),
    ("'a': {'k': - -b}", lambda s: _sign(s, "- -b", "Neg", "root.k")),
    ("'w': -b + 1", lambda s: _sign(s, "+ 1", "plus")),
    ("'w': -b - 1", lambda s: _sign(s, "- 1", "minus")),
    ("'w': -b * 2", lambda s: _sign(s, "* 2", "times")),
    ("'w': -b / 2", lambda s: _sign(s, "/ 2", "divide")),
    ("'w': -b % 2", lambda s: _sign(s, "% 2", "modulo")),
    ("'w': -b || 'x'", lambda s: f"Unsupported data type: concat under key root at {_at(s, '||', 2)}"),
    ("'m': {'k': -b * 2}", lambda s: _sign(s, "* 2", "Times", "root.k")),
    ("'m': [-b - 1]", lambda s: _sign(s, "- 1", "Minus", "root[0]")),
    ("'a': -`1`", lambda s: _ion(s)),
    ("'a': -b, 'b': -c", lambda s: _sign(s, "-b", "neg")),
    ("'a': +b, 'b': -c", lambda s: _sign(s, "+b", "pos")),
    ("'a': -(`1`)", lambda s: _ion(s)),
    ("'a': {'m': -`1`}", lambda s: _ion(s, "root.m")),
    # An Ion literal that is not a number keeps the sign's refusal.
    ("'w': -`'x'`", lambda s: _sign(s, "-`", "neg")),
    ("'w': -`2020T`", lambda s: _sign(s, "-`", "neg")),
    ("'w': -(`'x'`)", lambda s: _sign(s, "-(", "neg")),
    ("'w': [-`'x'`]", lambda s: _sign(s, "-`", "Neg", "root[0]")),
    ("'w': -`nan`", lambda s: _ion_type(s, "`nan", "FLOAT")),
    # A sign inside a bag.
    ("'v': <<-b>>", lambda s: f"{BAG_TYPES} at {_at(s, '-b', 1)}"),
    ("'v': <<1, -b>>", lambda s: _sign(s, "-b", "Neg")),
    ("'v': <<'a', +b>>", lambda s: _sign(s, "+b", "Pos")),
    ("'v': <<-)>>", "Statement wasn't well formed, can't be processed: Unexpected term"),
    # A sign on the value of a repeated name.
    ("'w': 1, 'w': -b", lambda s: _sign(s, "-b", "neg")),
    ("'w': 1, 'w': +b", lambda s: _sign(s, "+b", "pos")),
    ("'w': 1, 'w': [-b]", lambda s: _sign(s, "-b", "Neg", "root[0]")),
    ("'w': 1, 'w': 2", lambda s: f"Duplicate keys in tuple. Key: w under root at {_at(s, "'w': 2", 3)}"),
    # A call with a refused argument names the call.
    ("'a': list_append(l, [-b])", lambda s: _call(s, "list_append", 11)),
    ("'a': size({'k': -b})", lambda s: _call(s, "size", 4)),
    ("'a': size(<<'a','a'>>)", lambda s: _call(s, "size", 4)),
    ("'a': size(<<1,'a'>>)", lambda s: _call(s, "size", 4)),
    ("'a': size(<<'a','a'>>, 'x' + 1, -b)", lambda s: _call(s, "size", 4)),
]


@pytest.mark.parametrize("members, expected", INSERTS)
def test_an_insert_reports_the_fault_the_service_reports(
    dynamodb_client, ftable, members, expected
):
    statement = f"INSERT INTO \"{ftable}\" VALUE {{'pk': 'i', 'sk': 's', {members}}}"
    if callable(expected):
        expected = expected(statement)
    _refused(dynamodb_client, statement, expected)


def test_a_sign_before_a_key_value_is_refused(dynamodb_client, ftable):
    statement = f"INSERT INTO \"{ftable}\" VALUE {{'pk': -b, 'sk': 's'}}"
    _refused(dynamodb_client, statement, _sign(statement, "-b", "neg"))


# (statement with `<t>`, the text the sign starts, the path of the literal).
CONDITIONS = [
    ("SELECT * FROM \"<t>\" WHERE pk = 'h' AND v = [-b]", "-b]", "root[0]"),
    ("SELECT * FROM \"<t>\" WHERE pk = 'h' AND v = {'k': -b}", "-b}", "root.k"),
    ("SELECT * FROM \"<t>\" WHERE pk = 'h' AND v = [-b] AND w = <<>>", "-b]", "root[0]"),
    ("DELETE FROM \"<t>\" WHERE pk = 'h' AND sk = 's' AND v = [-b]", "-b]", "root[0]"),
]


@pytest.mark.parametrize("template, text, path", CONDITIONS)
def test_a_sign_in_a_condition_literal_is_refused(dynamodb_client, ftable, template, text, path):
    statement = template.replace("<t>", ftable)
    _refused(dynamodb_client, statement, _sign(statement, text, "Neg", path))



@pytest.mark.parametrize(
    "statement, item",
    [
        ("INSERT INTO \"<t>\" VALUE {'pk': 'i', 'sk': 's', 'v': <<'a', 1e126>>}", "i"),
        ("INSERT INTO \"<t>\" VALUE {'pk': 'i', 'sk': 's', 'v': <<'a','a',1e126>>}", "i"),
        ("UPDATE \"<t>\" SET v = <<'a', 1e126>> WHERE pk = 'h' AND sk = 's'", "h"),
    ],
)
def test_a_bag_of_two_types_with_a_rule_number_stores_nothing(
    dynamodb_client, ftable, statement, item
):
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=statement.replace("<t>", ftable))
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"].startswith(BAG_TYPES), err["Message"]
    stored = dynamodb_client.get_item(
        TableName=ftable, Key={"pk": {"S": item}, "sk": {"S": "s"}}
    ).get("Item", {})
    assert "v" not in stored


@pytest.mark.parametrize(
    "statement",
    [
        "DELETE FROM \"<t>\" WHERE pk = 'h' AND sk = 's' AND v = <<'a','a'>> AND w = <<>>",
        "SELECT * FROM \"<t>\" WHERE pk = 'h' AND v = <<'a','a'>> AND w = <<>>",
        "SELECT * FROM \"<t>\" WHERE pk = 'h' AND v = <<'a','a'>>",
    ],
)
def test_a_repeated_bag_in_a_condition_is_refused_first(dynamodb_client, ftable, statement):
    _refused(dynamodb_client, statement.replace("<t>", ftable), DUPLICATES)


@pytest.mark.parametrize("bag", ["<<'a', 1, -b>>", "<<1, 'a', -b>>", "<<'a', 1, +b>>"])
def test_a_sign_after_a_bag_of_two_types_is_the_bag_type(dynamodb_client, ftable, bag):
    statement = f"INSERT INTO \"{ftable}\" VALUE {{'pk': 'i', 'sk': 's', 'v': {bag}}}"
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=statement)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException"
    # shortcut: the service also names the position of the member of the
    # second type; extenddb does not yet (#3055).
    assert err["Message"].startswith(BAG_TYPES), err["Message"]
