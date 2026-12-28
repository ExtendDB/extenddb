# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for PartiQL conditions that name no attribute.

A WHERE condition beside the key whose operands are all literals or
parameters, such as ``size('hello') = 5``, ``size(?) = 5`` with an S parameter
of five characters, or ``begins_with('hello', 'h')``, is decided on its
operands alone. In an EXISTS member of ExecuteTransaction it holds or fails
the check, also on a key that holds no item; in an UPDATE or a DELETE it holds
or fails the write; in a SELECT it returns the item or none.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected value was measured on the service in us-east-1
(2026-12-28, each request twice). Tables use the ``extenddb-test-pqel-``
prefix and are deleted at the end.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

HELLO = [{"S": "hello"}]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A pk(S)/sk(S) table."""
    name = f"extenddb-test-pqel-{uuid.uuid4().hex[:12]}"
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
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except ClientError:
            pass


@pytest.fixture
def pk(dynamodb_client, table) -> str:
    """The partition key of two fresh items, sk 'b' and sk 'd', each with a = 1."""
    key = f"lit-{uuid.uuid4().hex[:8]}"
    for sk in ("b", "d"):
        dynamodb_client.put_item(
            TableName=table,
            Item={"pk": {"S": key}, "sk": {"S": sk}, "a": {"N": "1"}},
        )
    return key


def stored(client, table: str, pk: str, sk: str):
    answer = client.get_item(
        TableName=table, Key={"pk": {"S": pk}, "sk": {"S": sk}}, ConsistentRead=True
    )
    return answer.get("Item")


def exists(table: str, pk: str, sk: str, condition: str, parameters=None) -> dict:
    statement = {
        "Statement": f"EXISTS(SELECT * FROM \"{table}\" WHERE pk = '{pk}' "
        f"AND sk = '{sk}' AND {condition})"
    }
    if parameters:
        statement["Parameters"] = parameters
    return statement


def update_d(table: str, pk: str) -> dict:
    return {"Statement": f"UPDATE \"{table}\" SET c = 1 WHERE pk = '{pk}' AND sk = 'd'"}


@pytest.mark.parametrize(
    "sk,condition,parameters",
    [
        ("b", "size('hello') = 5", None),
        ("b", "size(?) = 5", HELLO),
        ("b", "begins_with('hello', 'h')", None),
        ("b", "size('hello') = 5 AND a = 1", None),
        ("zz", "size('hello') = 5", None),
    ],
)
def test_exists_condition_without_a_path_holds(
    dynamodb_client, table, pk, sk, condition, parameters
):
    """The check passes and the other member is written."""
    dynamodb_client.execute_transaction(
        TransactStatements=[exists(table, pk, sk, condition, parameters), update_d(table, pk)]
    )
    assert stored(dynamodb_client, table, pk, "d")["c"] == {"N": "1"}


def test_exists_condition_without_a_path_alone_holds(dynamodb_client, table, pk):
    """A transaction of the check alone runs."""
    dynamodb_client.execute_transaction(
        TransactStatements=[exists(table, pk, "b", "size('hello') = 5")]
    )


@pytest.mark.parametrize(
    "condition",
    ["size('hello') = 4", "begins_with('hello', 'x')", "size('hello') = 5 AND a = 2"],
)
def test_exists_condition_without_a_path_fails(dynamodb_client, table, pk, condition):
    """The check cancels the transaction and the other member is not written."""
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_transaction(
            TransactStatements=[exists(table, pk, "b", condition), update_d(table, pk)]
        )
    error = excinfo.value.response
    assert error["Error"]["Code"] == "TransactionCanceledException"
    codes = [reason["Code"] for reason in error["CancellationReasons"]]
    assert codes == ["ConditionalCheckFailed", "None"]
    assert "c" not in stored(dynamodb_client, table, pk, "d")


def test_update_and_delete_members_without_a_path(dynamodb_client, table, pk):
    """An UPDATE member's condition that holds writes it, one that fails
    cancels it, and a DELETE member with a parameter operand deletes."""
    where = f"WHERE pk = '{pk}' AND sk = 'b'"
    dynamodb_client.execute_transaction(
        TransactStatements=[
            {"Statement": f"UPDATE \"{table}\" SET c = 2 {where} AND size('hello') = 5"}
        ]
    )
    assert stored(dynamodb_client, table, pk, "b")["c"] == {"N": "2"}
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_transaction(
            TransactStatements=[
                {"Statement": f"UPDATE \"{table}\" SET c = 3 {where} AND size('hello') = 4"}
            ]
        )
    codes = [reason["Code"] for reason in excinfo.value.response["CancellationReasons"]]
    assert codes == ["ConditionalCheckFailed"]
    assert stored(dynamodb_client, table, pk, "b")["c"] == {"N": "2"}
    dynamodb_client.execute_transaction(
        TransactStatements=[
            {
                "Statement": f"DELETE FROM \"{table}\" WHERE pk = '{pk}' AND sk = 'd' "
                "AND begins_with(?, 'h')",
                "Parameters": HELLO,
            }
        ]
    )
    assert stored(dynamodb_client, table, pk, "d") is None


def test_execute_statement_without_a_path(dynamodb_client, table, pk):
    """A SELECT returns the item when the condition holds and none when it
    fails; an UPDATE that holds writes, a DELETE that fails is refused."""
    where = f"WHERE pk = '{pk}' AND sk = 'b'"
    select = f"SELECT * FROM \"{table}\" {where}"
    answer = dynamodb_client.execute_statement(Statement=f"{select} AND size('hello') = 5")
    assert len(answer["Items"]) == 1
    answer = dynamodb_client.execute_statement(
        Statement=f"{select} AND size(?) = 5", Parameters=HELLO
    )
    assert len(answer["Items"]) == 1
    answer = dynamodb_client.execute_statement(Statement=f"{select} AND size('hello') = 4")
    assert answer["Items"] == []
    dynamodb_client.execute_statement(
        Statement=f"UPDATE \"{table}\" SET c = 3 {where} AND size('hello') = 5"
    )
    assert stored(dynamodb_client, table, pk, "b")["c"] == {"N": "3"}
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_statement(
            Statement=f"DELETE FROM \"{table}\" {where} AND begins_with('hello', 'x')"
        )
    assert excinfo.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert stored(dynamodb_client, table, pk, "b") is not None


def test_batch_update_without_a_path(dynamodb_client, table, pk):
    """A BatchExecuteStatement UPDATE whose condition holds writes; one whose
    condition fails answers ConditionalCheckFailed."""
    where = f"WHERE pk = '{pk}' AND sk = 'd'"
    answer = dynamodb_client.batch_execute_statement(
        Statements=[
            {"Statement": f"UPDATE \"{table}\" SET c = 4 {where} AND begins_with('hello', 'h')"}
        ]
    )
    assert "Error" not in answer["Responses"][0]
    assert stored(dynamodb_client, table, pk, "d")["c"] == {"N": "4"}
    answer = dynamodb_client.batch_execute_statement(
        Statements=[
            {
                "Statement": f"UPDATE \"{table}\" SET c = 5 {where} AND size(?) = 4",
                "Parameters": HELLO,
            }
        ]
    )
    assert answer["Responses"][0]["Error"]["Code"] == "ConditionalCheckFailed"
    assert stored(dynamodb_client, table, pk, "d")["c"] == {"N": "4"}
