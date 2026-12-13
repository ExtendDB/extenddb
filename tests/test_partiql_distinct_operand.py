# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a PartiQL WHERE whose first operand path is
repeated among the other operands of a comparison, `IN` or `BETWEEN`.

The service refuses the statement before it looks up the table, in every
statement kind (SELECT, SELECT on an index, UPDATE, DELETE) and in every
request kind (ExecuteStatement, BatchExecuteStatement, ExecuteTransaction).
The first fault in the statement is the one it reports: an operand an ordering
operator refuses (BOOL, for example) that is written at or before the repeat
replaces the repeat, and a repeat written first replaces what follows it.
Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. The expected values were measured on the service on 2026-12-01,
2026-12-07 and 2026-12-08.
Tables use the ``extenddb-measure-pqd-`` prefix and are deleted at the end.
"""

from __future__ import annotations

import time
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

PREFIX = "The first operand must be distinct from the remaining operands for this "

DISTINCT = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: {op}, first operand: [{name}]"
)


def _wait_for_index(client, name, timeout=120.0):
    """Poll DescribeTable until every global secondary index is ACTIVE."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        indexes = client.describe_table(TableName=name)["Table"].get(
            "GlobalSecondaryIndexes", []
        )
        if all(index.get("IndexStatus") == "ACTIVE" for index in indexes):
            return
        time.sleep(1.0)
    raise TimeoutError(f"Indexes of {name} did not become ACTIVE within {timeout}s")


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A pk(S) table with a gidx index on gk(S), holding one item with pk 'a'."""
    name = f"extenddb-measure-pqd-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gidx",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        _wait_for_index(dynamodb_client, name)
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "a"}, "gk": {"S": "a"}}
        )
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ResourceNotFoundException":
                raise


@pytest.fixture(scope="module")
def sk_table(dynamodb_client):
    """A pk(S) and sk(S) table holding one item with pk 'a' and sk 's'."""
    name = f"extenddb-measure-pqd-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "a"}, "sk": {"S": "s"}}
        )
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ResourceNotFoundException":
                raise


CASES = [
    ("pk = 'a' AND a = @a", "=", "a"),
    ("@pk = @pk", "=", "pk"),
    ("pk = 'a' AND a IN <<a>>", "IN", "a"),
    ("pk = 'a' AND a IN <<@a>>", "IN", "a"),
    ("pk IN [@pk]", "IN", "pk"),
    ("pk = 'a' AND a IN (@a, 2)", "IN", "a"),
    ("pk = 'a' AND a BETWEEN @a AND 2", "BETWEEN", "a"),
]


@pytest.mark.parametrize(("where", "op", "name"), CASES)
def test_a_repeated_first_operand_is_refused(dynamodb_client, table, where, op, name):
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_statement(
            Statement=f'SELECT pk FROM "{table}" WHERE {where}'
        )
    error = excinfo.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == DISTINCT.format(op=op, name=name)


def test_the_refusal_comes_before_the_table_is_looked_up(dynamodb_client, table):
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_statement(
            Statement=f'SELECT pk FROM "{table}-absent" WHERE pk = \'a\' AND a IN <<a>>'
        )
    error = excinfo.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == DISTINCT.format(op="IN", name="a")


def test_distinct_operands_still_run(dynamodb_client, table):
    response = dynamodb_client.execute_statement(
        Statement=f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a IN <<b>>"
    )
    assert response["Items"] == []


def _error_of(dynamodb_client, statement, parameters=None):
    kwargs = {"Parameters": parameters} if parameters else {}
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_statement(Statement=statement, **kwargs)
    error = excinfo.value.response["Error"]
    return error["Code"], error["Message"]


def _is_distinct(message, name):
    return message.startswith(PREFIX) and message.endswith(
        f", first operand: [{name}]"
    )


# The operator is named `<>` for `<>` and `!=`, `IN` for NOT IN and `BETWEEN`
# for NOT BETWEEN (measured 2026-12-08).
OTHER_FORMS = [
    ("a <> a", "<>", "a"),
    ("a != a", "<>", "a"),
    ("a < a", "<", "a"),
    ("a >= a", ">=", "a"),
    ("a > a", ">", "a"),
    ("a <= a", "<=", "a"),
    ("a NOT IN <<a>>", "IN", "a"),
    ("a NOT BETWEEN a AND 2", "BETWEEN", "a"),
    ("a.b = a.b", "=", "a, b"),
    ("a[0] = a[0]", "=", "a, [0]"),
    ("a IN [2, a]", "IN", "a"),
    ("a IN (b, a)", "IN", "a"),
    ("a BETWEEN 1 AND a", "BETWEEN", "a"),
    ("a = a AND b = b", "=", "a"),
    ("b = b AND a = a", "=", "b"),
    ("contains(a, a)", "contains", "a"),
    ("begins_with(a, a)", "begins_with", "a"),
    ("attribute_type(a, a)", "attribute_type", "a"),
    ("contains(pk, pk)", "contains", "pk"),
    ("begins_with(pk, pk)", "begins_with", "pk"),
    ("contains(a, a) AND b = b", "contains", "a"),
]


@pytest.mark.parametrize(("where", "op", "name"), OTHER_FORMS)
def test_other_operators_functions_and_nested_paths_are_refused(
    dynamodb_client, table, where, op, name
):
    code, message = _error_of(
        dynamodb_client, f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND {where}"
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op=op, name=name)


def test_a_repeated_sort_key_in_a_function_is_refused(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND begins_with(pk, pk)",
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="begins_with", name="pk")


def test_the_refusal_of_a_function_comes_before_the_table_is_looked_up(
    dynamodb_client, table
):
    for where, op, name in [
        ("a = a AND contains(b, b)", "=", "a"),
        ("contains(b, b) AND a = a", "contains", "b"),
        ("begins_with(b, b) AND a = a", "begins_with", "b"),
    ]:
        code, message = _error_of(
            dynamodb_client,
            f"SELECT pk FROM \"{table}-absent\" WHERE pk = 'a' AND {where}",
        )
        assert code == "ValidationException"
        assert message == DISTINCT.format(op=op, name=name)


def test_an_update_is_refused(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"UPDATE \"{table}\" SET x = 1 WHERE pk = 'a' AND a = a",
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="=", name="a")
    assert "x" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": "a"}}
    )["Item"]


def test_a_delete_is_refused_before_the_key_rule(dynamodb_client, table):
    for where in ("pk = pk", "pk = 'a' AND a = a"):
        code, message = _error_of(
            dynamodb_client, f'DELETE FROM "{table}" WHERE {where}'
        )
        assert code == "ValidationException"
        assert _is_distinct(message, "pk" if where == "pk = pk" else "a")
    assert "Item" in dynamodb_client.get_item(TableName=table, Key={"pk": {"S": "a"}})


def test_a_select_on_an_index_is_refused(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client, f'SELECT pk FROM "{table}"."gidx" WHERE gk = gk'
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="=", name="gk")


def test_a_missing_index_is_refused_as_a_repeated_operand(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\".\"nope\" WHERE gk = 'a' AND a = a",
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="=", name="a")


def test_distinct_operands_on_an_index_still_run(dynamodb_client, table):
    response = dynamodb_client.execute_statement(
        Statement=f"SELECT pk FROM \"{table}\".\"gidx\" WHERE gk = 'a' AND a = b"
    )
    assert response["Items"] == []


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT pk FROM \"{t}\" WHERE pk = 'a' AND a = a",
        "UPDATE \"{t}\" SET x = 1 WHERE pk = 'a' AND a = a",
        "DELETE FROM \"{t}\" WHERE pk = 'a' AND a = a",
        "SELECT pk FROM \"{t}\".\"gidx\" WHERE gk = gk",
    ],
)
def test_a_batch_statement_is_refused_per_statement(dynamodb_client, table, statement):
    response = dynamodb_client.batch_execute_statement(
        Statements=[{"Statement": statement.format(t=table)}]
    )
    error = response["Responses"][0]["Error"]
    assert error["Code"] == "ValidationError"
    assert _is_distinct(error["Message"], "gk" if "gk = gk" in statement else "a")


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT pk FROM \"{t}\" WHERE pk = 'a' AND a = a",
        "UPDATE \"{t}\" SET x = 1 WHERE pk = 'a' AND a = a",
        "DELETE FROM \"{t}\" WHERE pk = 'a' AND a = a",
    ],
)
def test_a_transaction_statement_is_refused_with_its_position(
    dynamodb_client, table, statement
):
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": statement.format(t=table)}]
        )
    error = excinfo.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == (
        "Validation failed in TransactStatements[0]: " + DISTINCT.format(op="=", name="a")
    )


def test_distinct_operands_run_in_a_batch_and_a_transaction(dynamodb_client, table):
    statement = f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = b"
    batch = dynamodb_client.batch_execute_statement(Statements=[{"Statement": statement}])
    error = batch["Responses"][0].get("Error")
    assert error is None or not error["Message"].startswith(PREFIX)
    try:
        dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": statement}]
        )
    except ClientError as exc:
        assert PREFIX not in exc.response["Error"]["Message"]


# A statement that has its own refusal keeps it when its first operand is also
# repeated, except where noted.


def test_a_number_overflow_keeps_its_refusal(dynamodb_client, table):
    repeated = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = @a AND x = 1e999",
    )
    plain = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = b AND x = 1e999",
    )
    assert repeated == plain
    assert not repeated[1].startswith(PREFIX)


def test_a_missing_parameter_keeps_its_refusal(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = @a AND x = ?",
    )
    assert code == "ValidationException"
    assert message == "Number of parameters in request and statement don't match."


def test_a_count_projection_keeps_its_refusal(dynamodb_client, table):
    repeated = _error_of(
        dynamodb_client,
        f"SELECT COUNT(*) FROM \"{table}\" WHERE pk = 'a' AND a = a",
    )
    plain = _error_of(
        dynamodb_client,
        f"SELECT COUNT(*) FROM \"{table}\" WHERE pk = 'a' AND a = b",
    )
    assert repeated == plain
    assert not repeated[1].startswith(PREFIX)


# The first fault in the statement is reported. An operand an ordering operator
# refuses (BOOL) keeps its own refusal when it is written at or before the
# repeat; `=` and `<>` accept every type, so a BOOL operand there is no fault.

BOOL_OPERAND = (
    "Incorrect operand type for operator or function; operator or function: "
    "{op}, operand type: BOOL"
)

TYPE_FIRST = [
    ("x > true AND a = a", ">", None),
    ("x > ? AND a = a", ">", [{"BOOL": True}]),
    ("x BETWEEN true AND 2 AND a = a", "BETWEEN", None),
    ("a BETWEEN a AND true", "BETWEEN", None),
    ("a BETWEEN true AND a", "BETWEEN", None),
    ("x > true AND a = a AND b = b", ">", None),
    ("size(x) > true AND a = a", ">", None),
    ("size(x) > ? AND a = a", ">", [{"BOOL": True}]),
]


@pytest.mark.parametrize(("where", "op", "parameters"), TYPE_FIRST)
def test_a_type_refusal_written_before_the_repeat_is_kept(
    dynamodb_client, table, where, op, parameters
):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND {where}",
        parameters=parameters,
    )
    assert code == "ValidationException"
    assert message == BOOL_OPERAND.format(op=op)


@pytest.mark.parametrize(
    ("where", "parameters"),
    [
        ("a = a AND x > true", None),
        ("a = a AND x > ?", [{"BOOL": True}]),
        ("a = a AND x BETWEEN true AND 2", None),
        ("x = ? AND a = a", [{"BOOL": True}]),
    ],
)
def test_a_repeat_written_first_replaces_the_type_refusal(
    dynamodb_client, table, where, parameters
):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND {where}",
        parameters=parameters,
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="=", name="a")


def test_a_type_refusal_before_the_repeat_is_kept_in_an_update(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"UPDATE \"{table}\" SET y = 1 WHERE pk = 'a' AND x > true AND a = a",
    )
    assert code == "ValidationException"
    assert message == BOOL_OPERAND.format(op=">")


def test_a_type_refusal_before_the_repeat_is_kept_in_a_batch_and_a_transaction(
    dynamodb_client, table
):
    statement = f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND x > true AND a = a"
    batch = dynamodb_client.batch_execute_statement(Statements=[{"Statement": statement}])
    error = batch["Responses"][0]["Error"]
    assert not error["Message"].startswith(PREFIX), error
    assert "operand type: BOOL" in error["Message"], error
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_transaction(
            TransactStatements=[
                {"Statement": f"SELECT pk FROM \"{table}\" WHERE pk = 'a'"},
                {"Statement": statement},
            ]
        )
    message = excinfo.value.response["Error"]["Message"]
    assert PREFIX not in message, message
    assert "operand type: BOOL" in message, message


# A repeated sort key on a table that has a sort key. Measured on ExtendDB
# (SQLite) on 2026-12-08; not yet run against DynamoDB.


@pytest.mark.parametrize(
    "where",
    [
        "begins_with(sk, sk)",
        "contains(sk, sk)",
        "sk = sk",
    ],
)
@pytest.mark.parametrize("verb", ["SELECT pk FROM", "DELETE FROM"])
def test_a_repeated_sort_key_is_refused_on_a_table_with_a_sort_key(
    dynamodb_client, sk_table, verb, where
):
    code, message = _error_of(
        dynamodb_client, f"{verb} \"{sk_table}\" WHERE pk = 'a' AND {where}"
    )
    op = where.split("(")[0] if "(" in where else "="
    assert code == "ValidationException"
    assert message == DISTINCT.format(op=op, name="sk")
    assert "Item" in dynamodb_client.get_item(
        TableName=sk_table, Key={"pk": {"S": "a"}, "sk": {"S": "s"}}
    )


# The parameter values reach the parser in every request kind and statement
# kind. A BOOL parameter written before the repeat wins; written after it, the
# repeat wins. In an UPDATE a `?` in the SET takes the first parameter.
# These follow the first-fault order measured on ExecuteStatement; the batch
# and transaction rows with a `?` have not yet been run against DynamoDB.

BOOL = {"BOOL": True}
STR = {"S": "v"}

PARAMETER_CASES = [
    # (statement tail after the table name, parameters, expected)
    ("SELECT pk FROM {t} WHERE pk = 'a' AND x > ? AND a = a", [BOOL], "type"),
    ("SELECT pk FROM {t} WHERE pk = 'a' AND a = a AND x > ?", [BOOL], "distinct"),
    ("SELECT pk FROM {t} WHERE pk = 'a' AND x > ? AND a = a", [STR], "distinct"),
    ("UPDATE {t} SET y = 1 WHERE pk = 'a' AND x > ? AND a = a", [BOOL], "type"),
    ("UPDATE {t} SET y = 1 WHERE pk = 'a' AND a = a AND x > ?", [BOOL], "distinct"),
    ("UPDATE {t} SET y = ? WHERE pk = 'a' AND x > ? AND a = a", [STR, BOOL], "type"),
    (
        "UPDATE {t} SET y = ? WHERE pk = 'a' AND x > ? AND a = a",
        [BOOL, STR],
        "distinct",
    ),
]


def _check_parameter_message(message, expected):
    if expected == "type":
        assert not message.startswith(PREFIX), message
        assert "operand type: BOOL" in message, message
    else:
        assert PREFIX in message, message
        assert message.endswith(", first operand: [a]"), message


@pytest.mark.parametrize(("statement", "parameters", "expected"), PARAMETER_CASES)
def test_parameters_reach_the_parser_in_a_batch_entry(
    dynamodb_client, table, statement, parameters, expected
):
    response = dynamodb_client.batch_execute_statement(
        Statements=[
            {
                "Statement": statement.format(t=f'"{table}"'),
                "Parameters": parameters,
            }
        ]
    )
    error = response["Responses"][0]["Error"]
    _check_parameter_message(error["Message"], expected)


@pytest.mark.parametrize(("statement", "parameters", "expected"), PARAMETER_CASES)
def test_parameters_reach_the_parser_in_a_transaction_member(
    dynamodb_client, table, statement, parameters, expected
):
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_transaction(
            TransactStatements=[
                {"Statement": f"SELECT pk FROM \"{table}\" WHERE pk = 'a'"},
                {
                    "Statement": statement.format(t=f'"{table}"'),
                    "Parameters": parameters,
                },
            ]
        )
    message = excinfo.value.response["Error"]["Message"]
    assert "Number of parameters" not in message, message
    _check_parameter_message(message, expected)


@pytest.mark.parametrize(("statement", "parameters", "expected"), PARAMETER_CASES)
def test_parameters_reach_the_parser_in_an_execute_statement(
    dynamodb_client, table, statement, parameters, expected
):
    code, message = _error_of(
        dynamodb_client, statement.format(t=f'"{table}"'), parameters=parameters
    )
    assert code == "ValidationException"
    _check_parameter_message(message, expected)


# A `size(...)` comparison written before a repeated operand keeps its operand
# type refusal, like the other ordering comparisons. The service and main give
# the type text for these (reviewer measurements 2026-12-09, review 6251221529).

SIZE_FIRST = [
    ("size(x) > true AND a = a", ">", "BOOL", None),
    ("size(x) > ? AND a = a", ">", "BOOL", [{"BOOL": True}]),
    ("size(x) >= true AND a = a", ">=", "BOOL", None),
    ("size(x) > null AND a = a", ">", "NULL", None),
    ("size(x) > true AND contains(a, a)", ">", "BOOL", None),
]

SIZE_STATEMENTS = {
    "select": "SELECT pk FROM \"{t}\" WHERE pk = 'a' AND {w}",
    "update": "UPDATE \"{t}\" SET y = 1 WHERE pk = 'a' AND {w}",
}


def _size_message(op, type_code):
    return (
        "Incorrect operand type for operator or function; operator or function: "
        f"{op}, operand type: {type_code}"
    )


@pytest.mark.parametrize("kind", ["select", "update"])
@pytest.mark.parametrize(("where", "op", "type_code", "parameters"), SIZE_FIRST)
def test_a_size_type_refusal_before_the_repeat_is_kept(
    dynamodb_client, table, kind, where, op, type_code, parameters
):
    code, message = _error_of(
        dynamodb_client,
        SIZE_STATEMENTS[kind].format(t=table, w=where),
        parameters=parameters,
    )
    assert code == "ValidationException"
    assert message == _size_message(op, type_code)


@pytest.mark.parametrize(("where", "op", "type_code", "parameters"), SIZE_FIRST)
def test_a_size_type_refusal_before_the_repeat_is_kept_in_a_batch_entry(
    dynamodb_client, table, where, op, type_code, parameters
):
    entry = {"Statement": SIZE_STATEMENTS["select"].format(t=table, w=where)}
    if parameters:
        entry["Parameters"] = parameters
    response = dynamodb_client.batch_execute_statement(Statements=[entry])
    assert response["Responses"][0]["Error"]["Message"] == _size_message(op, type_code)


@pytest.mark.parametrize(("where", "op", "type_code", "parameters"), SIZE_FIRST)
def test_a_size_type_refusal_before_the_repeat_is_kept_in_a_transaction(
    dynamodb_client, table, where, op, type_code, parameters
):
    member = {"Statement": SIZE_STATEMENTS["select"].format(t=table, w=where)}
    if parameters:
        member["Parameters"] = parameters
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_transaction(
            TransactStatements=[
                {"Statement": f"SELECT pk FROM \"{table}\" WHERE pk = 'a'"},
                member,
            ]
        )
    message = excinfo.value.response["Error"]["Message"]
    assert PREFIX not in message, message
    assert _size_message(op, type_code) in message, message


def test_a_repeat_written_before_a_size_comparison_is_refused(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = a AND size(x) > true",
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="=", name="a")
