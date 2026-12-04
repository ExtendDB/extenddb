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
