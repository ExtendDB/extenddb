# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the limits on a PartiQL statement: its length,
the operators its WHERE condition may hold, how deep a literal value may nest,
signs written before an operand, and statements nested deep enough that the
server must refuse them rather than run out of stack.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain. The
assertions are identical on both.
"""

from __future__ import annotations

import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from conftest import scoped_table

WF = "Statement wasn't well formed, can't be processed: "
TOO_MANY_OPERATORS = "The expression contains too many operators; operator count: 301"
MISSING_RHS = WF + "Missing right-hand side expression of infix operator"
MAX_LENGTH = 8192

# Past 300 operators in the SET values, ExtendDB reports the operator count
# for arithmetic on a value that is not a number when more than 300 groups and
# calls are open round it, so that its translation stays within them. The
# service gives the operand type at 151 and 300 calls round as many groups
# (measured 2026-12-13), and inside more than 300 groups (measured 2026-12-13
# at 301, 400 and 1000 groups, #2149).
COUNT_ROUND_301_GROUPS = pytest.mark.xfail(
    bool(os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()),
    reason="ExtendDB reports the operator count inside more than 300 groups and calls",
    raises=AssertionError,
    strict=True,
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A table keyed on a string pk."""
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture(scope="module")
def once(endpoint_url):
    """A client that sends each request once and does not check parameters.

    The service answers some of the statements below with an internal error,
    which a client would otherwise retry.
    """
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": Config(parameter_validation=False, retries={"total_max_attempts": 1}),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def _where(table: str) -> str:
    return f'SELECT * FROM "{table}" WHERE '


def _items(client, statement: str) -> list:
    return client.execute_statement(Statement=statement).get("Items", [])


def _message(client, statement: str, **kwargs) -> str:
    with pytest.raises(ClientError) as e:
        client.execute_statement(Statement=statement, **kwargs)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


def _nested(levels: int) -> str:
    """The path of the value inside `levels` nested lists."""
    return "root" + "[0]" * levels


# --- length -----------------------------------------------------------------


def test_a_statement_of_8192_characters_runs(once, table):
    head = _where(table) + "pk = 'a'"
    assert _items(once, head + " " * (MAX_LENGTH - len(head))) == []


def test_a_statement_one_character_longer_is_refused_echoing_it(once, table):
    head = _where(table) + "pk = 'a'"
    statement = head + " " * (MAX_LENGTH + 1 - len(head))
    assert _message(once, statement) == (
        f"1 validation error detected: Value '{statement}' at 'statement' failed to "
        "satisfy constraint: Member must have length less than or equal to 8192"
    )


def test_the_next_page_of_a_long_statement_of_four_byte_characters_runs(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        for key in ["a", "b"]:
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": key}, "note": {"S": "n"}})
        statement = f"SELECT * FROM \"{name}\" WHERE note <> '{chr(0x1F600) * 6200}'"
        keys, token = [], None
        for _ in range(4):
            args = {"NextToken": token} if token else {}
            response = dynamodb_client.execute_statement(Statement=statement, Limit=1, **args)
            keys += [item["pk"]["S"] for item in response["Items"]]
            token = response.get("NextToken")
            if not token:
                break
        assert sorted(keys) == ["a", "b"]


# --- operators --------------------------------------------------------------


def test_299_nots_before_a_comparison_run(dynamodb_client, table):
    assert _items(dynamodb_client, _where(table) + "NOT " * 299 + "a = 1") == []


def test_300_nots_before_a_comparison_are_too_many_operators(dynamodb_client, table):
    statement = _where(table) + "NOT " * 300 + "a = 1"
    assert _message(dynamodb_client, statement) == TOO_MANY_OPERATORS


@pytest.mark.parametrize("terms", [151, 299, 300, 301])
def test_an_and_chain_past_300_operators_is_refused(dynamodb_client, table, terms):
    # Each comparison and each AND count: 151 terms are 301 operators.
    condition = " AND ".join(f"a{i} = 1" for i in range(terms))
    assert _message(dynamodb_client, _where(table) + condition) == TOO_MANY_OPERATORS


@pytest.mark.parametrize("joiner", [" AND ", " OR "])
def test_150_comparisons_are_299_operators_and_run(dynamodb_client, table, joiner):
    condition = joiner.join(f"a{i} = 1" for i in range(150))
    assert _items(dynamodb_client, _where(table) + condition) == []


def test_a_run_of_nots_in_a_write_condition_keeps_its_parity(dynamodb_client, table):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'nots', 'a': 2}}"
    )
    update = f"UPDATE \"{table}\" SET b = 1 WHERE pk = 'nots' AND "
    # 297 NOTs: the key equality, AND, the NOTs and `a = 1` are 300 operators.
    dynamodb_client.execute_statement(Statement=update + "NOT " * 297 + "a = 1")
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=update + "NOT " * 296 + "a = 1")
    assert e.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    item = _items(dynamodb_client, _where(table) + "pk = 'nots'")
    assert item == [{"pk": {"S": "nots"}, "a": {"N": "2"}, "b": {"N": "1"}}]


# --- what comes before the operator count ----------------------------------


NOTS = "NOT " * 300


@pytest.mark.parametrize(
    "tail, message",
    [
        (
            "a = 1 AND b = 1e126",
            "Number overflow. Attempting to store a number with magnitude larger than "
            "supported range under root",
        ),
        (
            "a = 1 AND b = 1e-131",
            "Number underflow. Attempting to store a number with magnitude smaller than "
            "supported range under root",
        ),
        (
            "a = 1 AND b = 1" + "1" * 40,
            "Attempting to store more than 38 significant digits in a Number under root",
        ),
        ("a = 1 AND b = ?", "Number of parameters in request and statement don't match."),
    ],
)
def test_a_number_or_parameter_problem_comes_before_the_operator_count(
    dynamodb_client, table, tail, message
):
    assert _message(dynamodb_client, _where(table) + NOTS + tail) == message


def test_a_number_problem_before_the_operators_comes_before_a_missing_table(
    dynamodb_client, table
):
    statement = f'SELECT * FROM "{table}-missing" WHERE b = 1e126 AND {NOTS}a = 1'
    assert _message(dynamodb_client, statement) == (
        "Number overflow. Attempting to store a number with magnitude larger than "
        "supported range under root"
    )


@pytest.mark.parametrize(
    "tail, message",
    [
        (
            "a = 1 AND b = [" + "[" * 32 + "1" + "]" * 33,
            "Nesting Levels have exceeded supported limits under " + _nested(32),
        ),
        ("a = 1 AND b = 1 + 1", "Unsupported operator in Condition Expression. Operator: +"),
        ("a = 1 AND b = 'x' || 'y'", "Unsupported operator in Condition Expression. Operator: ||"),
        ("a = 1 AND", MISSING_RHS),
        ("a = 1 AND b = MISSING", "MISSING must be compared using IS operator"),
        # A call with too many arguments is refused after the operator count.
        ("a = 1 AND size(b, c) = 1", TOO_MANY_OPERATORS),
    ],
)
def test_the_other_refusals_keep_their_place_around_the_operator_count(
    dynamodb_client, table, tail, message
):
    assert _message(dynamodb_client, _where(table) + NOTS + tail) == message


def test_an_unknown_function_comes_before_the_operator_count(dynamodb_client, table):
    statement = _where(table) + NOTS + "a = 1 AND foo(b)"
    column = statement.index("foo(") + 1
    assert _message(dynamodb_client, statement) == f"Unrecognized function: foo at 1:{column}:3"


# --- the operator count of the SET values ------------------------------------
#
# The calls and the `+` and `-` of the SET values are counted apart from the
# condition's. Measured 2026-11-28 (each statement twice), 2026-11-29,
# 2026-12-12 (four times for each repeated first operand), 2026-12-13
# (each statement twice, both places, on a table that exists and on one that
# does not) and 2026-12-14 (four times for a sign on the right of the 301st
# operator, on both tables). The answer of a sign, of a call with the wrong
# number of arguments and of arithmetic on a literal, or on a `?` bound to a
# value, that is not a number depends on where it is written; the rest do not.


def _set_count_rows() -> list:
    sets = ", ".join(f"x{i} = a + 1" for i in range(301))
    first_300 = ", ".join(f"x{i} = a + 1" for i in range(300))
    calls = "x = " + "if_not_exists(x, " * 301 + "1" + ")" * 301
    overflow = (
        "Number overflow. Attempting to store a number with magnitude larger than "
        "supported range under root"
    )
    distinct = (
        "The first operand must be distinct from the remaining operands for this "
        "operator or function; operator: =, first operand: "
    )
    operands = "Incorrect number of operands for operator or function; operator or function: "

    def operand_type(operator: str, kind: str) -> str:
        return (
            "Incorrect operand type for operator or function; operator or function: "
            f"{operator}, operand type: {kind}"
        )

    rows = [
        pytest.param(sets, "pk = 'q'", TOO_MANY_OPERATORS, id="alone"),
        pytest.param(sets, "pk = 'q' RETURNING ALL NEW *", TOO_MANY_OPERATORS, id="returning"),
        pytest.param(sets, "pk = pk", distinct + "[pk]", id="pk = pk"),
        pytest.param(sets, "a = a AND pk = 'q'", distinct + "[a]", id="a = a"),
        pytest.param(sets, "pk = 'q' AND pk = 'r'", TOO_MANY_OPERATORS, id="two keys"),
        pytest.param(f"{sets}, y = 1e200", "pk = pk", distinct + "[pk]", id="1e200 and pk = pk"),
        pytest.param(calls, "pk = pk", distinct + "[pk]", id="301 calls and pk = pk"),
        pytest.param(f"y = -a, {sets}", "pk = 'q'", operands + "-, number of operands: 1",
                     id="sign first"),
        pytest.param(f"{sets}, y = -a", "pk = 'q'", TOO_MANY_OPERATORS, id="sign last"),
        pytest.param(f"{first_300}, y = -(a + 1)", "pk = 'q'", TOO_MANY_OPERATORS,
                     id="sign round the 301st"),
        pytest.param(f"{first_300}, y = 'x' + -b", "pk = 'q'",
                     operands + "-, number of operands: 1", id="sign on the right of the 301st"),
        # Not measured: a sign or a string sum in a call that is the 301st
        # operator, or on the right of the 301st (main's answers).
        pytest.param(f"{first_300}, y = if_not_exists(c, -b)", "pk = 'q'",
                     operands + "-, number of operands: 1", id="sign in a call as the 301st"),
        pytest.param(f"{first_300}, y = 'x' + if_not_exists(c, -b)", "pk = 'q'",
                     operands + "-, number of operands: 1",
                     id="sign in a call on the right of the 301st"),
        pytest.param(f"{first_300}, y = if_not_exists(c, 'x' + a)", "pk = 'q'",
                     operand_type("+", "S"), id="string sum in a call as the 301st"),
        pytest.param(f"{first_300}, y = 1 + ('x' + a)", "pk = 'q'", operand_type("+", "S"),
                     id="string sum on the right of the 301st"),
        pytest.param(f"y = if_not_exists(a, 1, 2), {sets}", "pk = 'q'",
                     operands + "if_not_exists, number of operands: 3", id="three operands first"),
        pytest.param(sets, "pk = 'q' AND x < true", operand_type("<", "BOOL"),
                     id="ordering of a boolean"),
        pytest.param(sets, "pk = 'q' AND b = <<>>", "Empty bags are not supported",
                     id="empty bag in the condition"),
        pytest.param(f"q = 1, q = 2, {sets}", "pk = 'q'",
                     "Two document paths overlap with each other; must remove or rewrite one of "
                     "these paths; path one: [q], path two: [q]", id="overlapping paths"),
        # Arithmetic on a literal that holds no more than the 301st operator,
        # then past it.
        pytest.param(f"y = 'x' - a, {sets}", "pk = 'q'", operand_type("-", "S"),
                     id="string difference first"),
        pytest.param(f"{first_300}, y = 'x' + a", "pk = 'q'", operand_type("+", "S"),
                     id="string sum as the 301st"),
        pytest.param(f"{first_300}, y = a + 'x'", "pk = 'q'", operand_type("+", "S"),
                     id="string on the right as the 301st"),
        pytest.param(f"{first_300}, y = (a + 1) + 'x'", "pk = 'q'", TOO_MANY_OPERATORS,
                     id="string after a group that holds the 301st"),
        pytest.param(f"y = if_not_exists(b, 'x' + a), {sets}", "pk = 'q'", operand_type("+", "S"),
                     id="string sum in a call first"),
    ]
    for name, literal, kind in [
        ("string", "'x'", "S"), ("true", "true", "BOOL"), ("null", "null", "NULL"),
        ("list", "[1]", "L"), ("map", "{'a': 1}", "M"), ("number bag", "<<1>>", "NS"),
        ("string bag", "<<'a'>>", "SS"),
    ]:
        for side, value in [("left", f"y = {literal} + a"), ("right", f"y = a + {literal}")]:
            rows.append(pytest.param(f"{value}, {sets}", "pk = 'q'", operand_type("+", kind),
                                     id=f"{name} {side} first"))
            rows.append(pytest.param(f"{sets}, {value}", "pk = 'q'", TOO_MANY_OPERATORS,
                                     id=f"{name} {side} last"))
    for name, value, message in [
        ("1e200", "y = 1e200", overflow),
        ("1e126", "y = 1e126", overflow),
        ("size", "y = size(a)",
         "The function is not allowed in an update expression; function: size"),
        ("lists", "y = " + "[" * 33 + "1" + "]" * 33,
         "Nesting Levels have exceeded supported limits under " + _nested(32)),
        ("maps", "y = " + "{'a': " * 33 + "1" + "}" * 33,
         "Nesting Levels have exceeded supported limits under root" + ".a" * 32),
        ("parameter", "y = ?", "Number of parameters in request and statement don't match."),
        ("bag", "y = <<1, 'a'>>",
         "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags"),
        ("empty name", '"" = 1', "Path component cannot be an empty string"),
        ("empty bag", "y = <<>>", "Empty bags are not supported"),
        ("number set", "y = <<1, 1.0>>",
         "One or more parameter values were invalid: Input collection [1, 1.0] contains "
         "duplicates! under root"),
        ("string set", "y = <<'a', 'a'>>",
         "One or more parameter values were invalid: Input collection [a, a] contains "
         "duplicates."),
        ("unknown function", "y = foo(a)",
         lambda s: f"Unrecognized function: foo at 1:{s.index('foo(') + 1}:3"),
        ("negative zero", "y = -0.0",
         lambda s: f"Negative zero decimal is not supported under key root at "
                   f"1:{s.index('-0.0') + 2}:3"),
    ]:
        rows.append(pytest.param(f"{value}, {sets}", "pk = 'q'", message, id=f"{name} first"))
        rows.append(pytest.param(f"{sets}, {value}", "pk = 'q'", message, id=f"{name} last"))
    # A `?` bound to a value is answered as the same literal is.
    rows = [pytest.param(*row.values, [], id=row.id) for row in rows]
    string = [{"S": "x"}]
    rows += [
        pytest.param(f"y = ? + a, {sets}", "pk = 'q'", operand_type("+", "S"), string,
                     id="string parameter first"),
        pytest.param(f"{sets}, y = ? + a", "pk = 'q'", TOO_MANY_OPERATORS, string,
                     id="string parameter last"),
        pytest.param(f"y = ? + a, {sets}", "pk = 'q'", TOO_MANY_OPERATORS, [{"N": "1"}],
                     id="number parameter first"),
    ]
    # The string in 300 groups, each closed by a `+ 1`, then in 301, then in
    # 151 levels of a call in a group, each closed by a `+1`.
    rows += [
        pytest.param(_groups(300), "pk = 'q'", operand_type("+", "S"), [],
                     id="string in 300 groups"),
        pytest.param(_groups(301), "pk = 'q'", operand_type("+", "S"), [],
                     id="string in 301 groups", marks=COUNT_ROUND_301_GROUPS),
        pytest.param("y = " + "(if_not_exists(b," * 151 + "'x'+1" + ")+1)+1" * 151, "pk = 'q'",
                     operand_type("+", "S"), [], id="string in 151 calls and groups",
                     marks=COUNT_ROUND_301_GROUPS),
    ]
    return rows


def _groups(n: int) -> str:
    return "y = " + "(" * n + "'x'" + " + 1)" * n


@pytest.mark.parametrize("sets, condition, message, parameters", _set_count_rows())
def test_the_operator_count_of_the_set_values_comes_after_their_other_refusals(
    dynamodb_client, table, sets, condition, message, parameters
):
    statement = f"UPDATE \"{table}\" SET {sets} WHERE {condition}"
    expected = message(statement) if callable(message) else message
    extra = {"Parameters": parameters} if parameters else {}
    assert _message(dynamodb_client, statement, **extra) == expected


def test_300_operators_in_the_set_values_run(dynamodb_client, table):
    sets = ", ".join(f"x{i} = a + 1" for i in range(300))
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=f"UPDATE \"{table}\" SET {sets} WHERE pk = 'q'")
    assert e.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


# --- long conditions within the operator limit -------------------------------


def test_150_begins_with_calls_anded_run(dynamodb_client, table):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'bw', 'bw': 'xy'}}"
    )
    condition = " AND ".join(["begins_with(bw, 'x')"] * 150)
    assert _items(dynamodb_client, _where(table) + condition) == [
        {"pk": {"S": "bw"}, "bw": {"S": "xy"}}
    ]


def test_35_in_lists_of_100_members_ored_run(dynamodb_client, table):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'ors', 'ors': 1}}"
    )
    condition = " OR ".join("ors IN [" + ",".join(["1"] * 100) + "]" for _ in range(35))
    statement = _where(table) + condition
    assert len(statement) <= MAX_LENGTH
    assert _items(dynamodb_client, statement) == [{"pk": {"S": "ors"}, "ors": {"N": "1"}}]


def test_a_projection_of_1000_paths_runs(dynamodb_client, table):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'paths', 'x5': 5}}"
    )
    paths = ", ".join(f"x{i}" for i in range(1000))
    statement = f"SELECT {paths} FROM \"{table}\" WHERE pk = 'paths'"
    assert _items(dynamodb_client, statement) == [{"x5": {"N": "5"}}]


def test_a_set_clause_of_400_assignments_runs(dynamodb_client, table):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'sets'}}"
    )
    sets = ", ".join(f"x{i} = {i}" for i in range(400))
    dynamodb_client.execute_statement(
        Statement=f"UPDATE \"{table}\" SET {sets} WHERE pk = 'sets'"
    )
    [item] = _items(dynamodb_client, _where(table) + "pk = 'sets'")
    assert item == {"pk": {"S": "sets"}, **{f"x{i}": {"N": str(i)} for i in range(400)}}


@pytest.mark.parametrize("members", [101, 1000])
def test_an_in_list_of_more_than_100_members_is_refused(dynamodb_client, table, members):
    statement = _where(table) + "a IN [" + ", ".join(str(i) for i in range(members)) + "]"
    assert _message(dynamodb_client, statement) == (
        f"The IN operator is provided with too many operands; number of operands: {members}"
    )


# --- conditions nested within the operator limit -----------------------------


def _alternated(joiner: str, depth: int) -> str:
    """`NOT (a = 1 <joiner> NOT (a = 1 <joiner> ...))`, `depth` levels."""
    return f"NOT (a = 1 {joiner} " * depth + "a = 1" + ")" * depth


@pytest.mark.parametrize(
    "joiner, depth", [("AND", 99), ("OR", 74), ("OR", 99)]
)
def test_not_alternated_with_and_or_or_to_depth_99_runs(dynamodb_client, table, joiner, depth):
    dynamodb_client.execute_statement(Statement=_where(table) + _alternated(joiner, depth))


def test_not_alternated_with_and_to_depth_100_is_too_many_operators(dynamodb_client, table):
    statement = _where(table) + _alternated("AND", 100)
    assert _message(dynamodb_client, statement) == TOO_MANY_OPERATORS


@pytest.mark.parametrize("depth, runs", [(149, True), (150, False)])
def test_and_nested_to_depth_149_runs(dynamodb_client, table, depth, runs):
    statement = _where(table) + "(a = 1 AND " * depth + "a = 1" + ")" * depth
    if runs:
        dynamodb_client.execute_statement(Statement=statement)
    else:
        assert _message(dynamodb_client, statement) == TOO_MANY_OPERATORS


@pytest.mark.parametrize("depth, runs", [(99, True), (140, False)])
def test_nested_and_of_size_calls(dynamodb_client, table, depth, runs):
    statement = _where(table) + "(size(a) = 1 AND " * depth + "a = 1" + ")" * depth
    if runs:
        dynamodb_client.execute_statement(Statement=statement)
    else:
        assert _message(dynamodb_client, statement) == TOO_MANY_OPERATORS


@pytest.mark.parametrize("depth", [99, 148])
def test_an_update_condition_nested_to_depth_148_runs(dynamodb_client, table, depth):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'nested{depth}', 'n': 1}}"
    )
    dynamodb_client.execute_statement(
        Statement=f"UPDATE \"{table}\" SET q = 1 WHERE pk = 'nested{depth}' AND "
        + "(n = 1 AND " * depth
        + "n = 1"
        + ")" * depth
    )


# --- groups -----------------------------------------------------------------


@pytest.mark.parametrize("after_key", [False, True])
def test_1000_nested_groups_run(dynamodb_client, table, after_key):
    head = _where(table) + ("pk = 'a' AND " if after_key else "")
    assert _items(dynamodb_client, head + "(" * 1000 + "a = 1" + ")" * 1000) == []


# Parentheses round an operand nest as groups, and calls nest as operands
# (measured 2026-11-24). Below 1000 levels the service read every depth on
# every connection (measured 2026-12-08).


def _nested_operand_rows() -> list:
    def nested(n: int, open_: str, inner: str, close: str) -> str:
        return open_ * n + inner + close * n

    def update(table: str, value: str) -> str:
        return f"UPDATE \"{table}\" SET x = {value} WHERE pk = 'q'"

    keyed = "SELECT * FROM \"{t}\" WHERE pk = 'q' AND a = "
    calls = "if_not_exists(x, "
    ccf = "ConditionalCheckFailedException"
    rnfe = "ResourceNotFoundException"
    return [
        pytest.param(keyed + nested(101, "(", "b", ")"), None, id="a name in 101 parentheses"),
        pytest.param(keyed + nested(101, "(", "'x'", ")"), None,
                     id="a string in 101 parentheses"),
        pytest.param(update("{t}", nested(101, "(", "a", ")")), ccf,
                     id="a SET value in 101 parentheses"),
        pytest.param(update("{t}", nested(101, calls, "1", ")")), ccf, id="101 nested calls"),
        pytest.param(update("{t}-missing", nested(300, calls, "1", ")")), rnfe,
                     id="300 nested calls"),
        pytest.param(update("{t}-missing", nested(301, calls, "1", ")")), TOO_MANY_OPERATORS,
                     id="301 nested calls"),
    ]


@pytest.mark.parametrize("statement, answer", _nested_operand_rows())
def test_a_nested_operand_runs_within_the_caps(dynamodb_client, table, statement, answer):
    statement = statement.replace("{t}", table)
    if answer is None:
        assert _items(dynamodb_client, statement) == []
        return
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=statement)
    error = e.value.response["Error"]
    assert answer in (error["Code"], error["Message"]), error


@pytest.mark.parametrize("depth", [2000, 2001])
def test_2000_parentheses_round_a_name_run_and_2001_are_refused(once, endpoint_url, table, depth):
    statement = _where(table) + "pk = 'q' AND a = " + "(" * depth + "b" + ")" * depth
    try:
        answer = _items(once, statement)
    except ClientError as e:
        answer = e.response
    if not endpoint_url:
        # The service reads these depths on some connections and answers an
        # internal error on others (measured 2026-11-28 and 2026-12-08), never
        # a 400; docs/differences-from-dynamodb.md lists the difference.
        assert answer == [] or answer["ResponseMetadata"]["HTTPStatusCode"] == 500, answer
    elif depth == 2000:
        assert answer == []
    else:
        assert answer["Error"]["Message"] == WF + "expression nesting depth exceeded", answer


# --- literal nesting --------------------------------------------------------


@pytest.mark.parametrize("levels", [32, 33, 34, 40, 100, 1000])
def test_a_list_literal_nested_32_levels_or_more_names_the_32nd(
    dynamodb_client, table, levels
):
    statement = (
        f"INSERT INTO \"{table}\" VALUE {{'pk': 'l{levels}', 'x': "
        + "[" * levels
        + "1"
        + "]" * levels
        + "}"
    )
    assert _message(dynamodb_client, statement) == (
        "Nesting Levels have exceeded supported limits under " + _nested(32)
    )


@pytest.mark.parametrize("levels", [32, 33, 34, 40, 100, 1000])
def test_a_map_literal_nested_32_levels_or_more_names_the_32nd(
    dynamodb_client, table, levels
):
    statement = (
        f"INSERT INTO \"{table}\" VALUE {{'pk': 'm{levels}', 'x': "
        + "{'a': " * levels
        + "1"
        + "}" * levels
        + "}"
    )
    assert _message(dynamodb_client, statement) == (
        "Nesting Levels have exceeded supported limits under root" + ".a" * 32
    )


@pytest.mark.parametrize("levels", [33, 1000])
def test_a_deep_list_literal_in_a_condition_names_the_32nd(dynamodb_client, table, levels):
    statement = _where(table) + "x = " + "[" * levels + "1" + "]" * levels
    assert _message(dynamodb_client, statement) == (
        "Nesting Levels have exceeded supported limits under " + _nested(32)
    )


def test_a_deep_list_literal_as_a_set_value_names_the_32nd(dynamodb_client, table):
    statement = f"UPDATE \"{table}\" SET x = " + "[" * 33 + "1" + "]" * 33 + " WHERE pk = 'u'"
    assert _message(dynamodb_client, statement) == (
        "Nesting Levels have exceeded supported limits under " + _nested(32)
    )


def test_a_list_literal_of_31_levels_is_stored(dynamodb_client, table):
    statement = (
        f"INSERT INTO \"{table}\" VALUE {{'pk': 'l31', 'x': " + "[" * 31 + "1" + "]" * 31 + "}"
    )
    dynamodb_client.execute_statement(Statement=statement)
    [item] = _items(dynamodb_client, _where(table) + "pk = 'l31'")
    value, levels = item["x"], 0
    while "L" in value:
        value, levels = value["L"][0], levels + 1
    assert (levels, value) == (31, {"N": "1"})


def test_a_deep_literal_that_breaks_off_reports_the_syntax_error(dynamodb_client, table):
    statement = (
        f"INSERT INTO \"{table}\" VALUE {{'pk':'mix','x':{{'a':[{{'b':"
        + "[" * 30
        + "1"
        + "]" * 30
        + "}]}}}}"
    )
    assert _message(dynamodb_client, statement) == WF + "Unexpected token after expression"


# --- signs ------------------------------------------------------------------


@pytest.mark.parametrize("signs", [2, 10, 100])
@pytest.mark.parametrize("operand", ["1", "b"])
def test_two_minus_signs_start_a_comment(dynamodb_client, table, signs, operand):
    statement = _where(table) + "a = " + "-" * signs + operand
    assert _message(dynamodb_client, statement) == MISSING_RHS


def test_1000_plus_signs_before_a_name_are_refused_naming_the_operator(dynamodb_client, table):
    # The service gives this answer for 1000 signs on every try. From about
    # 1500 signs it sometimes answers InternalFailure instead, so the test
    # stays at 1000.
    statement = _where(table) + "a = " + "+" * 1000 + "a"
    assert _message(dynamodb_client, statement) == (
        "Unsupported operator in Condition Expression. Operator: +"
    )


# --- statements nested to the length limit ----------------------------------


def _fill(head: str, open_: str, inner: str, close: str = "", tail: str = "") -> str:
    """`head`, as many `open_` as fit in the length limit, `inner`, as many
    `close`, then `tail`."""
    times = (MAX_LENGTH - len(head) - len(inner) - len(tail)) // (len(open_) + len(close))
    return head + open_ * times + inner + close * times + tail


def _shapes(table: str) -> dict[str, str]:
    where = _where(table)
    keyed = where + "pk = 'a' AND "
    insert = f"INSERT INTO \"{table}\" VALUE {{'pk': 'deep', 'x': "
    update = f"UPDATE \"{table}\" SET "
    key = " WHERE pk = 'p'"
    return {
        "groups": _fill(where, "(", "a = 1", ")"),
        "groups after a key": _fill(where + "pk = 'a' AND ", "(", "a = 1", ")"),
        "nots": _fill(where, "NOT ", "a = 1"),
        "plus signs": _fill(where + "a = ", "+", "a"),
        "spaced minus signs": _fill(where + "a = ", "- ", "b"),
        "bags": _fill(where + "a = ", "<<", "1", ">>"),
        "lists": _fill(insert, "[", "1", "]", "}"),
        "maps": _fill(insert, "{'a': ", "1", "}", "}"),
        "and chain": where + " AND ".join(f"a{i} = 1" for i in range(600)),
        "or chain": where + " OR ".join(f"a{i} = 1" for i in range(600)),
        "calls": _fill(f"UPDATE \"{table}\" SET a = ", "f(", "x", ")", " WHERE pk = 'p'"),
        "brackets": _fill(keyed + "m[", "k[", "k", "]", "] = 1"),
        "strings in brackets": _fill(keyed + "m[", "'k'[", "'k'", "]", "] = 1"),
        "paths with dots in brackets": _fill(keyed + "m[", "k.j[", "k", "]", "] = 1"),
        "dots in brackets": _fill(keyed + "m[k", ".j", "", "", "] = 1"),
        "brackets left open": _fill(keyed + "m[", "k[", "k", "]", " = 1"),
        "brackets in a SET target": _fill(update + "m[", "k[", "k", "]", "] = 1" + key),
        "brackets in a REMOVE target": _fill(f"UPDATE \"{table}\" REMOVE m[", "k[", "k", "]", "]" + key),
        "brackets in a SET value": _fill(update + "x = m[", "k[", "k", "]", "]" + key),
        "brackets in the select list": _fill("SELECT m[", "k[", "k", "]", f"] FROM \"{table}\""),
        "brackets in ORDER BY": _fill(keyed[:-5] + " ORDER BY m[", "k[", "k", "]", "]"),
        "calls in an inner bracket": _fill(keyed + "m[k[", "f(", "x", ")", "]] = 1"),
        "groups in an inner bracket": _fill(keyed + "m[k[", "(", "x", ")", "]] = 1"),
        "lists in an inner bracket": _fill(keyed + "m[k[", "[", "1", "]", "]] = 1"),
        "calls and brackets in an inner bracket": _fill(keyed + "m[k[", "f(j[", "x", "])", "]] = 1"),
        "comparisons in inner brackets": _fill(keyed + "m[k[", "j[", "x", "] = 1", "]] = 1"),
        "a path in groups": _fill(keyed, "(", "a", ")", " = 1"),
        "a name in parentheses": _fill(keyed + "a = ", "(", "b", ")"),
        "a string in parentheses": _fill(keyed + "a = ", "(", "'x'", ")"),
        "a SET value in parentheses": _fill(update + "x = ", "(", "a", ")", key),
        "an INSERT value in parentheses": _fill(insert, "(", "'v'", ")", "}"),
        "an IN member in parentheses": _fill(keyed + "a IN (", "(", "1", ")", ")"),
        "lists in parentheses": _fill(keyed + "a IN (", "(1, ", "1", ")", ")"),
        "size calls": _fill(keyed, "size(", "a", ")", " = 1"),
        "calls in a condition function": _fill(keyed + "attribute_exists(", "f(", "a", ")", ")"),
        "NOTs in a SET value": _fill(update + "x = ", "NOT ", "a", "", key),
        "arithmetic in parentheses": _fill(update + "x = ", "(", "a", " + 1)", key),
        "signs before parentheses": _fill(update + "x = ", "-(", "a", ")", key),
        "CASE words": _fill(keyed + "a = ", "CASE ", "b"),
        "lists in a condition": _fill(keyed + "a = ", "[", "1", "]"),
        "lists in an IN list": _fill(keyed + "a IN ", "[", "1", "]"),
        "comparisons with true": _fill(keyed + "a = 1", " = true", ""),
    }


SHAPES = list(_shapes("t"))


@pytest.mark.parametrize("shape", SHAPES)
def test_a_statement_nested_to_the_length_limit_is_refused_and_the_server_keeps_serving(
    once, endpoint_url, table, shape
):
    statement = _shapes(table)[shape]
    assert len(statement) <= MAX_LENGTH
    with pytest.raises(ClientError) as e:
        once.execute_statement(Statement=statement)
    # The service answers some shapes with an internal error; an extenddb
    # server refuses every one of them as a client error.
    if endpoint_url:
        assert e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400, e.value.response
        assert e.value.response["Error"]["Code"] == "ValidationException", e.value.response
    assert _items(once, _where(table) + "pk = 'a'") == []


# --- the most deeply nested statements that run ------------------------------
#
# Measured 2026-11-06. What the server does with a statement before it runs
# walks the statement's tree, so these are the deepest trees each bound
# lets through.


def test_a_condition_compared_with_true_299_times_runs(dynamodb_client, table):
    dynamodb_client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'trues', 'tr': 1}}"
    )
    item = {"pk": {"S": "trues"}, "tr": {"N": "1"}}
    assert _items(dynamodb_client, _where(table) + "tr = 1" + " = true" * 299) == [item]
    assert _items(dynamodb_client, _where(table) + "pk = 'trues'" + " = true" * 299) == [item]


def test_a_list_literal_of_31_levels_in_a_condition_runs(dynamodb_client, table):
    statement = _where(table) + "deep31 = " + "[" * 31 + "1" + "]" * 31
    assert _items(dynamodb_client, statement) == []


def test_a_call_in_the_select_list_comes_before_a_literal_1000_levels_deep(
    dynamodb_client, table
):
    statement = (
        f"SELECT COUNT(*) FROM \"{table}\" WHERE pk = 'a' AND x = "
        + "[" * 1000
        + "1"
        + "]" * 1000
    )
    assert _message(dynamodb_client, statement) == "Unexpected path component at 1:8:5"
    responses = dynamodb_client.batch_execute_statement(
        Statements=[{"Statement": statement}]
    )["Responses"]
    assert responses[0]["Error"]["Message"] == "Unexpected path component at 1:8:5"
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[{"Statement": statement}])
    assert e.value.response["Error"]["Message"] == (
        "Validation failed in TransactStatements[0]: Unexpected path component at 1:8:5"
    )
