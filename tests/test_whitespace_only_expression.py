# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An expression member that holds only whitespace is a syntax error.

Measured against Amazon DynamoDB on 2026-12-09 in us-east-1 with raw signed
bodies, each member set to a single space, on a table that exists and on one
that does not, each request twice with the same answer. The text is the
syntax error at the end of the expression. PutItem, UpdateItem and DeleteItem
wrap the `ConditionExpression` and `UpdateExpression` answers in
`1 validation error detected: `; the other operations answer them bare.

Dual-target: runs against the service and against ExtendDB on every backend.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

KEY = {"pk": {"S": "p"}, "sk": {"S": "s"}}
BLANK = " "
WRAP = "1 validation error detected: "


def _syntax_error(member: str) -> str:
    return f'Invalid {member}: Syntax error; token: "<EOF>", near: " "'


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """Composite-key table (pk S, sk S) with one item."""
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
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "p"}, "sk": {"S": "s"}})
        yield name


@pytest.fixture(scope="module")
def missing_table() -> str:
    return f"extenddb-missing-{uuid.uuid4().hex[:12]}"


@pytest.fixture(params=["existing", "missing"])
def target(request, table, missing_table) -> str:
    return table if request.param == "existing" else missing_table


def _refused(func, message: str) -> None:
    with pytest.raises(ClientError) as exc_info:
        func()
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert err["Message"] == message, err


class TestQueryAndScan:
    def test_query_filter_expression(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.query(
                TableName=target,
                KeyConditionExpression="pk = :p",
                FilterExpression=BLANK,
                ExpressionAttributeValues={":p": {"S": "p"}},
            ),
            _syntax_error("FilterExpression"),
        )

    def test_query_key_condition_expression(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.query(TableName=target, KeyConditionExpression=BLANK),
            _syntax_error("KeyConditionExpression"),
        )

    def test_scan_filter_expression(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.scan(TableName=target, FilterExpression=BLANK),
            _syntax_error("FilterExpression"),
        )


class TestSingleItemWrites:
    @pytest.mark.parametrize("operation", ["put_item", "update_item", "delete_item"])
    def test_condition_expression(self, dynamodb_client_no_validation, target, operation):
        client = dynamodb_client_no_validation
        args = {"Item": KEY} if operation == "put_item" else {"Key": KEY}
        _refused(
            lambda: getattr(client, operation)(TableName=target, ConditionExpression=BLANK, **args),
            WRAP + _syntax_error("ConditionExpression"),
        )

    def test_update_expression(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.update_item(TableName=target, Key=KEY, UpdateExpression=BLANK),
            WRAP + _syntax_error("UpdateExpression"),
        )


class TestTransactWriteItems:
    @pytest.mark.parametrize(
        ("kind", "extra"),
        [
            ("ConditionCheck", {"Key": KEY}),
            ("Put", {"Item": KEY}),
            ("Delete", {"Key": KEY}),
            ("Update", {"Key": KEY, "UpdateExpression": "SET a = :a", "ExpressionAttributeValues": {":a": {"S": "x"}}}),
        ],
    )
    def test_condition_expression(self, dynamodb_client_no_validation, target, kind, extra):
        item = {kind: {"TableName": target, "ConditionExpression": BLANK, **extra}}
        _refused(
            lambda: dynamodb_client_no_validation.transact_write_items(TransactItems=[item]),
            _syntax_error("ConditionExpression"),
        )

    def test_update_expression(self, dynamodb_client_no_validation, target):
        item = {"Update": {"TableName": target, "Key": KEY, "UpdateExpression": BLANK}}
        _refused(
            lambda: dynamodb_client_no_validation.transact_write_items(TransactItems=[item]),
            _syntax_error("UpdateExpression"),
        )


class TestProjectionExpression:
    def test_query(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.query(
                TableName=target,
                KeyConditionExpression="pk = :p",
                ProjectionExpression=BLANK,
                ExpressionAttributeValues={":p": {"S": "p"}},
            ),
            _syntax_error("ProjectionExpression"),
        )

    def test_scan(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.scan(TableName=target, ProjectionExpression=BLANK),
            _syntax_error("ProjectionExpression"),
        )

    def test_get_item(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.get_item(TableName=target, Key=KEY, ProjectionExpression=BLANK),
            _syntax_error("ProjectionExpression"),
        )

    def test_batch_get_item(self, dynamodb_client_no_validation, target):
        _refused(
            lambda: dynamodb_client_no_validation.batch_get_item(
                RequestItems={target: {"Keys": [KEY], "ProjectionExpression": BLANK}}
            ),
            _syntax_error("ProjectionExpression"),
        )

    def test_transact_get_items(self, dynamodb_client_no_validation, target):
        item = {"Get": {"TableName": target, "Key": KEY, "ProjectionExpression": BLANK}}
        _refused(
            lambda: dynamodb_client_no_validation.transact_get_items(TransactItems=[item]),
            _syntax_error("ProjectionExpression"),
        )
