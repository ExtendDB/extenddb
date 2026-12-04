# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a PartiQL WHERE whose first operand is repeated
among the other operands of `=`, `IN` or `BETWEEN`.

The service refuses the statement before it looks up the table. Runs against
real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and against an
extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical assertions. The
expected values are those measured on the service on 2026-12-01 in ExtendDB
issue 1544. Tables use the ``extenddb-measure-pqd-`` prefix and are deleted at
the end.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

DISTINCT = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: {op}, first operand: [{name}]"
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A pk(S) table holding one item with pk 'a'."""
    name = f"extenddb-measure-pqd-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    )
    try:
        wait_for_active(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "a"}})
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


def _error_of(dynamodb_client, statement):
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_statement(Statement=statement)
    error = excinfo.value.response["Error"]
    return error["Code"], error["Message"]


# A statement that has its own refusal keeps it when its first operand is also
# repeated. ExtendDB reports the repeat last among the checks made on a SELECT
# in ExecuteStatement; UPDATE, DELETE, an index and batch keep their answers.
# Not measured on DynamoDB: the order of the refusals, and the statements
# that are left unrefused here.


def test_a_delete_keeps_the_key_equality_refusal(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client, f'DELETE FROM "{table}" WHERE pk = pk'
    )
    assert code == "ValidationException"
    assert message == (
        "Where clause does not contain a mandatory equality on all key attributes"
    )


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
    assert not repeated[1].startswith("The first operand must be distinct")


def test_a_missing_parameter_keeps_its_refusal(dynamodb_client, table):
    code, message = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\" WHERE pk = 'a' AND a = @a AND x = ?",
    )
    assert code == "ValidationException"
    assert message == "Number of parameters in request and statement don't match."


def test_a_missing_index_keeps_its_refusal(dynamodb_client, table):
    repeated = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\".\"nope\" WHERE gk = 'a' AND a = @a",
    )
    plain = _error_of(
        dynamodb_client,
        f"SELECT pk FROM \"{table}\".\"nope\" WHERE gk = 'a' AND a = b",
    )
    assert repeated == plain
    assert "does not have the specified index" in repeated[1]


def test_a_batch_select_keeps_the_batch_key_refusal(dynamodb_client, table):
    def batch_error(where):
        response = dynamodb_client.batch_execute_statement(
            Statements=[{"Statement": f'SELECT pk FROM "{table}" WHERE {where}'}]
        )
        return response["Responses"][0]["Error"]

    repeated = batch_error("pk = 'a' AND a = @a")
    plain = batch_error("pk = 'a' AND a = b")
    assert repeated == plain
    assert not repeated["Message"].startswith("The first operand must be distinct")
