# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a PartiQL WHERE whose first operand path is
repeated among the other operands of a comparison, `IN` or `BETWEEN`.

The service refuses the statement before it looks up the table, in every
statement kind (SELECT, SELECT on an index, UPDATE, DELETE) and in every
request kind (ExecuteStatement, BatchExecuteStatement, ExecuteTransaction).
Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. The expected values are those measured on the service in ExtendDB
issue 1544 (2026-12-01) and by the reviewer of PR 1616 (2026-12-07). The
operator name the service prints for `<>`, `<=`, `>`, `NOT IN` and
`NOT BETWEEN` was not recorded, so those rows check the text around it.
Tables use the ``extenddb-measure-pqd-`` prefix and are deleted at the end.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

PREFIX = "The first operand must be distinct from the remaining operands for this "

DISTINCT = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: {op}, first operand: [{name}]"
)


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
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "a"}, "gk": {"S": "a"}}
        )
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except ClientError:
            pass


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


# Forms whose operator name was not recorded: the text around it is checked.
OTHER_FORMS = [
    ("a <> a", "a"),
    ("a < a", "a"),
    ("a >= a", "a"),
    ("a > a", "a"),
    ("a <= a", "a"),
    ("a NOT IN <<a>>", "a"),
    ("a NOT BETWEEN a AND 2", "a"),
    ("a.b = a.b", "a, b"),
    ("a[0] = a[0]", "a, [0]"),
]


@pytest.mark.parametrize(("where", "name"), OTHER_FORMS)
def test_other_operators_and_nested_paths_are_refused(
    dynamodb_client, table, where, name
):
    code, message = _error_of(
        dynamodb_client, f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND {where}"
    )
    assert code == "ValidationException"
    assert _is_distinct(message, name), message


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


def test_a_bool_parameter_refusal_is_replaced_by_the_repeat(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = @a AND x = ?",
        parameters=[{"BOOL": True}],
    )
    assert code == "ValidationException"
    assert message == DISTINCT.format(op="=", name="a")
