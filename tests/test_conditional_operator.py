# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Legacy ConditionalOperator validation and expression-parameter mixing.

Amazon DynamoDB rejects ConditionalOperator unless it accompanies a legacy
Filter (ScanFilter/QueryFilter) or Expected with two or more conditions.
PutItem, UpdateItem and DeleteItem send that refusal with the prefix
`1 validation error detected: `, ahead of the check of the ConditionalOperator
value set.
ConditionalOperator also counts as a non-expression parameter, so combining
it with any expression parameter raises the mixing error, whose message
lists every present parameter on each side in a fixed per-API order.

KeyConditions is exempt from the mixing check unless KeyConditionExpression
is also present: legacy KeyConditions combined with FilterExpression or
ProjectionExpression is accepted.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from raw_signed_request import client_post

WITHOUT_FILTER_MSG = "ConditionalOperator cannot be used without Filter or Expected"
TWO_OR_MORE_MSG = (
    "ConditionalOperator can only be used when Filter or Expected has two or more elements"
)
# PutItem, UpdateItem and DeleteItem put this prefix on the two texts above.
WRITE_PREFIX = "1 validation error detected: "
XOR_ENUM = (
    "1 validation error detected: Value 'XOR' at 'conditionalOperator' failed to "
    "satisfy constraint: Member must satisfy enum value set: [AND, OR]"
)
MIXING_PREFIX = (
    "Can not use both expression and non-expression parameters in the same request: "
)


def _mixing_msg(non_expression: str, expression: str) -> str:
    return (
        f"{MIXING_PREFIX}Non-expression parameters: {{{non_expression}}} "
        f"Expression parameters: {{{expression}}}"
    )


def _cond(value: str = "x") -> dict:
    return {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": value}]}


@pytest.fixture(scope="class")
def hash_table(dynamodb_client):
    """Hash-only table for the class, with one item, deleted on teardown."""
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k1"}, "a": {"S": "x"}, "b": {"S": "y"}},
        )
        yield name


# ConditionalOperator beside fewer than two Expected entries, and XOR beside
# two, sent with PutItem, UpdateItem and DeleteItem to the class table and to
# a table name that no table carries. The count refusal comes ahead of the
# value set, and the item stays. Measured in us-east-1 on 2026-12-19, each
# request twice. (id, ConditionalOperator, Expected, message)
WRITE_COUNT_ROWS = [
    ("xor-one", "XOR", {"a": _cond()}, WRITE_PREFIX + TWO_OR_MORE_MSG),
    ("and-one", "AND", {"a": _cond()}, WRITE_PREFIX + TWO_OR_MORE_MSG),
    ("or-one", "OR", {"a": _cond()}, WRITE_PREFIX + TWO_OR_MORE_MSG),
    ("xor-one-not-a-number", "XOR", {"a": {"Value": {"N": "bob"}}}, WRITE_PREFIX + TWO_OR_MORE_MSG),
    ("and-one-list-without-operator", "AND", {"a": {"AttributeValueList": [{"S": "x"}]}}, WRITE_PREFIX + TWO_OR_MORE_MSG),
    ("xor-none", "XOR", None, WRITE_PREFIX + WITHOUT_FILTER_MSG),
    ("and-none", "AND", None, WRITE_PREFIX + WITHOUT_FILTER_MSG),
    ("xor-empty", "XOR", {}, WRITE_PREFIX + WITHOUT_FILTER_MSG),
    ("and-empty", "AND", {}, WRITE_PREFIX + WITHOUT_FILTER_MSG),
    ("xor-two", "XOR", {"a": _cond(), "b": _cond("y")}, XOR_ENUM),
]

# Bodies botocore does not send, each to a table name that no table carries.
# A number where a string goes is a SerializationException. ExtendDB's text
# for it differs (#1836), so those rows check the code alone.
# `"Expected": null` counts as no entry. Measured in us-east-1 on 2026-12-19,
# each request twice. (id, operation, members, code, message)
NUMBER_OPERATOR = {"ConditionalOperator": 1, "Expected": {"a": _cond()}}
XOR_NULL = {"ConditionalOperator": "XOR", "Expected": None}
RAW_WRITE_ROWS = [
    ("put-number-operator", "PutItem", NUMBER_OPERATOR, "SerializationException", None),
    ("update-number-operator", "UpdateItem", NUMBER_OPERATOR, "SerializationException", None),
    ("delete-number-operator", "DeleteItem", NUMBER_OPERATOR, "SerializationException", None),
    # DynamoDB answers a number `Action` beside XOR with the
    # SerializationException in each member order measured: `AttributeUpdates`
    # ahead of `ConditionalOperator` and `Expected`, after both, or between
    # them. ExtendDB gives that answer only when `AttributeUpdates` comes
    # ahead of `ConditionalOperator`, as in this row. With
    # `ConditionalOperator` ahead of `AttributeUpdates`, ExtendDB answers the
    # count refusal (#2576).
    (
        "update-number-action-ahead-of-xor",
        "UpdateItem",
        {
            "AttributeUpdates": {"marker": {"Action": 5, "Value": {"S": "after"}}},
            "ConditionalOperator": "XOR",
            "Expected": {"a": _cond()},
        },
        "SerializationException",
        None,
    ),
    ("put-xor-null", "PutItem", XOR_NULL, "ValidationException", WRITE_PREFIX + WITHOUT_FILTER_MSG),
    ("update-xor-null", "UpdateItem", XOR_NULL, "ValidationException", WRITE_PREFIX + WITHOUT_FILTER_MSG),
    ("delete-xor-null", "DeleteItem", XOR_NULL, "ValidationException", WRITE_PREFIX + WITHOUT_FILTER_MSG),
]


def _expect_validation(func, expected_message: str):
    with pytest.raises(ClientError) as exc_info:
        func()
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"] == expected_message


class TestConditionalOperatorRequiresConditions:
    """ConditionalOperator without a 2+ element Filter/Expected is rejected."""

    def test_scan_condop_without_filter(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table, ConditionalOperator="AND"
            ),
            WITHOUT_FILTER_MSG,
        )

    def test_scan_condop_or_without_filter(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table, ConditionalOperator="OR"
            ),
            WITHOUT_FILTER_MSG,
        )

    def test_scan_condop_empty_scan_filter(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table, ConditionalOperator="AND", ScanFilter={}
            ),
            WITHOUT_FILTER_MSG,
        )

    def test_scan_condop_single_condition_filter(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                ConditionalOperator="AND",
                ScanFilter={"a": _cond()},
            ),
            TWO_OR_MORE_MSG,
        )

    def test_scan_condop_with_attributes_to_get_only(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                ConditionalOperator="AND",
                AttributesToGet=["a", "b"],
            ),
            WITHOUT_FILTER_MSG,
        )

    def test_query_condop_without_filter(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                ConditionalOperator="AND",
                KeyConditions={"pk": _cond("k1")},
            ),
            WITHOUT_FILTER_MSG,
        )

    def test_query_condop_without_any_key_condition(self, dynamodb_client, hash_table):
        # The ConditionalOperator rule fires before the missing
        # KeyConditions/KeyConditionExpression error.
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                ConditionalOperator="AND",
            ),
            WITHOUT_FILTER_MSG,
        )

    def test_query_condop_single_condition_filter(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                ConditionalOperator="AND",
                KeyConditions={"pk": _cond("k1")},
                QueryFilter={"a": _cond()},
            ),
            TWO_OR_MORE_MSG,
        )

    @pytest.mark.parametrize("table", ["exists", "missing"])
    @pytest.mark.parametrize("write", ["put", "update", "delete"])
    @pytest.mark.parametrize(
        ("operator", "expected", "message"),
        [pytest.param(*row[1:], id=row[0]) for row in WRITE_COUNT_ROWS],
    )
    def test_write_condop_count(
        self,
        dynamodb_client,
        hash_table,
        table,
        write,
        operator,
        expected,
        message,
    ):
        missing = f"extenddb-test-missing-{uuid.uuid4().hex[:12]}"
        request = {
            "TableName": hash_table if table == "exists" else missing,
            "ConditionalOperator": operator,
        }
        if expected is not None:
            request["Expected"] = expected
        key = {"pk": {"S": "k1"}}
        send = {
            "put": lambda: dynamodb_client.put_item(Item={**key, "marker": {"S": "after"}}, **request),
            "update": lambda: dynamodb_client.update_item(
                Key=key,
                AttributeUpdates={"marker": {"Action": "PUT", "Value": {"S": "after"}}},
                **request,
            ),
            "delete": lambda: dynamodb_client.delete_item(Key=key, **request),
        }[write]
        with pytest.raises(ClientError) as exc_info:
            send()
        response = exc_info.value.response
        answer = (
            response["ResponseMetadata"]["HTTPStatusCode"],
            response["Error"]["Code"],
            response["Error"]["Message"],
        )
        assert answer == (400, "ValidationException", message)
        stored = dynamodb_client.get_item(TableName=hash_table, Key=key, ConsistentRead=True)
        assert stored["Item"] == {**key, "a": {"S": "x"}, "b": {"S": "y"}}

    @pytest.mark.parametrize(
        ("operation", "members", "code", "message"),
        [pytest.param(*row[1:], id=row[0]) for row in RAW_WRITE_ROWS],
    )
    def test_write_condop_raw_body(self, dynamodb_client, operation, members, code, message):
        key = {"pk": {"S": "k1"}}
        base = {
            "PutItem": {"Item": {**key, "marker": {"S": "after"}}},
            "UpdateItem": {
                "Key": key,
                "AttributeUpdates": {"marker": {"Action": "PUT", "Value": {"S": "after"}}},
            },
            "DeleteItem": {"Key": key},
        }[operation]
        # A member of `members` that `base` holds keeps its place in the body.
        body = {"TableName": f"extenddb-test-missing-{uuid.uuid4().hex[:12]}", **base, **members}
        status, answer = client_post(dynamodb_client, operation, body)
        assert status == 400, answer
        assert answer.get("__type", "").split("#")[-1] == code, answer
        if message is not None:
            assert answer.get("message", answer.get("Message")) == message, answer

    def test_update_item_condop_no_updates_at_all(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.update_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ConditionalOperator="AND",
            ),
            WRITE_PREFIX + WITHOUT_FILTER_MSG,
        )


class TestConditionalOperatorMixing:
    """ConditionalOperator with any expression parameter raises the mixing error."""

    def test_scan_condop_with_filter_expression(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                ConditionalOperator="AND",
                FilterExpression="a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            ),
            _mixing_msg("ConditionalOperator", "FilterExpression"),
        )

    def test_scan_condop_with_projection_expression(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                ConditionalOperator="AND",
                ProjectionExpression="a",
            ),
            _mixing_msg("ConditionalOperator", "ProjectionExpression"),
        )

    def test_scan_full_sets_ordering(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                AttributesToGet=["a"],
                ScanFilter={"a": _cond()},
                ConditionalOperator="AND",
                FilterExpression="a = :v",
                ProjectionExpression="b",
                ExpressionAttributeValues={":v": {"S": "x"}},
            ),
            _mixing_msg(
                "AttributesToGet, ScanFilter, ConditionalOperator",
                "ProjectionExpression, FilterExpression",
            ),
        )

    def test_query_condop_with_key_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                ConditionalOperator="AND",
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "k1"}},
            ),
            _mixing_msg("ConditionalOperator", "KeyConditionExpression"),
        )

    def test_query_full_sets_ordering(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                KeyConditions={"pk": _cond("k1")},
                QueryFilter={"a": _cond()},
                ConditionalOperator="AND",
                KeyConditionExpression="pk = :p",
                FilterExpression="a = :v",
                ProjectionExpression="b",
                ExpressionAttributeValues={":p": {"S": "k1"}, ":v": {"S": "x"}},
            ),
            _mixing_msg(
                "QueryFilter, ConditionalOperator, KeyConditions",
                "ProjectionExpression, FilterExpression, KeyConditionExpression",
            ),
        )

    def test_put_item_condop_with_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"S": "k2"}},
                ConditionalOperator="AND",
                ConditionExpression="attribute_exists(pk)",
            ),
            _mixing_msg("ConditionalOperator", "ConditionExpression"),
        )

    def test_put_item_expected_condop_with_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"S": "k2"}},
                Expected={"a": _cond()},
                ConditionalOperator="AND",
                ConditionExpression="attribute_exists(pk)",
            ),
            _mixing_msg("Expected, ConditionalOperator", "ConditionExpression"),
        )

    def test_delete_item_condop_with_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.delete_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ConditionalOperator="AND",
                ConditionExpression="attribute_exists(pk)",
            ),
            _mixing_msg("ConditionalOperator", "ConditionExpression"),
        )

    def test_update_item_condop_with_update_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.update_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ConditionalOperator="AND",
                UpdateExpression="SET a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            ),
            _mixing_msg("ConditionalOperator", "UpdateExpression"),
        )

    def test_update_item_full_sets_ordering(self, dynamodb_client, hash_table):
        _expect_validation(
            lambda: dynamodb_client.update_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                AttributeUpdates={"a": {"Value": {"S": "v"}, "Action": "PUT"}},
                Expected={"a": _cond()},
                ConditionalOperator="AND",
                UpdateExpression="SET a = :v",
                ConditionExpression="attribute_exists(pk)",
                ExpressionAttributeValues={":v": {"S": "x"}},
            ),
            _mixing_msg(
                "AttributeUpdates, Expected, ConditionalOperator",
                "UpdateExpression, ConditionExpression",
            ),
        )

    def test_scan_condop_mixing_beats_unused_values(self, dynamodb_client, hash_table):
        # The mixing error fires before the unused-ExpressionAttributeValues check.
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                ConditionalOperator="AND",
                FilterExpression="a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}, ":unused": {"S": "y"}},
            ),
            _mixing_msg("ConditionalOperator", "FilterExpression"),
        )


class TestTableNameValidationPrecedence:
    """An invalid TableName wins over the ConditionalOperator and mixing errors."""

    @staticmethod
    def _expect_table_name_error(func):
        with pytest.raises(ClientError) as exc_info:
            func()
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "at 'tableName' failed to satisfy constraint" in err["Message"]

    def test_put_item_short_table_name_with_condop_mixing(
        self, dynamodb_client_no_validation
    ):
        self._expect_table_name_error(
            lambda: dynamodb_client_no_validation.put_item(
                TableName="aa",
                Item={"pk": {"S": "x"}},
                ConditionalOperator="AND",
                ConditionExpression="attribute_exists(pk)",
            )
        )

    def test_update_item_short_table_name_with_condop_mixing(
        self, dynamodb_client_no_validation
    ):
        self._expect_table_name_error(
            lambda: dynamodb_client_no_validation.update_item(
                TableName="aa",
                Key={"pk": {"S": "x"}},
                ConditionalOperator="AND",
                UpdateExpression="SET a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        )

    def test_delete_item_short_table_name_with_condop(
        self, dynamodb_client_no_validation
    ):
        self._expect_table_name_error(
            lambda: dynamodb_client_no_validation.delete_item(
                TableName="aa",
                Key={"pk": {"S": "x"}},
                ConditionalOperator="AND",
            )
        )


class TestCrossAspectMixing:
    """Legacy params mix with expression params of a different aspect too."""

    def test_scan_scan_filter_with_projection_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                ScanFilter={"a": _cond()},
                ProjectionExpression="b",
            ),
            _mixing_msg("ScanFilter", "ProjectionExpression"),
        )

    def test_scan_attributes_to_get_with_filter_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.scan(
                TableName=hash_table,
                AttributesToGet=["a"],
                FilterExpression="a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            ),
            _mixing_msg("AttributesToGet", "FilterExpression"),
        )

    def test_query_attributes_to_get_with_key_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                AttributesToGet=["a"],
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "k1"}},
            ),
            _mixing_msg("AttributesToGet", "KeyConditionExpression"),
        )

    def test_query_query_filter_with_key_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.query(
                TableName=hash_table,
                QueryFilter={"a": _cond()},
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "k1"}},
            ),
            _mixing_msg("QueryFilter", "KeyConditionExpression"),
        )

    def test_update_item_attribute_updates_with_condition_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.update_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                AttributeUpdates={"a": {"Value": {"S": "v"}, "Action": "PUT"}},
                ConditionExpression="attribute_exists(pk)",
            ),
            _mixing_msg("AttributeUpdates", "ConditionExpression"),
        )

    def test_update_item_expected_with_update_expression(
        self, dynamodb_client, hash_table
    ):
        _expect_validation(
            lambda: dynamodb_client.update_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                Expected={"a": _cond(), "b": _cond("y")},
                UpdateExpression="SET c = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            ),
            _mixing_msg("Expected", "UpdateExpression"),
        )


class TestAcceptedCombinations:
    """Valid combinations must not be over-rejected by the fix."""

    def test_scan_condop_two_condition_filter(self, dynamodb_client, hash_table):
        resp = dynamodb_client.scan(
            TableName=hash_table,
            ConditionalOperator="AND",
            ScanFilter={"a": _cond("x"), "b": _cond("y")},
        )
        assert resp["Count"] == 1

    def test_scan_single_condition_filter_no_condop(self, dynamodb_client, hash_table):
        resp = dynamodb_client.scan(TableName=hash_table, ScanFilter={"a": _cond("x")})
        assert resp["Count"] == 1

    def test_query_condop_two_condition_filter(self, dynamodb_client, hash_table):
        resp = dynamodb_client.query(
            TableName=hash_table,
            KeyConditions={"pk": _cond("k1")},
            ConditionalOperator="OR",
            QueryFilter={"a": _cond("x"), "b": _cond("nope")},
        )
        assert resp["Count"] == 1

    def test_query_key_conditions_with_filter_expression(
        self, dynamodb_client, hash_table
    ):
        # KeyConditions is exempt from the mixing check when
        # KeyConditionExpression is absent.
        resp = dynamodb_client.query(
            TableName=hash_table,
            KeyConditions={"pk": _cond("k1")},
            FilterExpression="a = :v",
            ExpressionAttributeValues={":v": {"S": "x"}},
        )
        assert resp["Count"] == 1

    def test_query_key_conditions_with_projection_expression(
        self, dynamodb_client, hash_table
    ):
        resp = dynamodb_client.query(
            TableName=hash_table,
            KeyConditions={"pk": _cond("k1")},
            ProjectionExpression="a",
        )
        assert resp["Count"] == 1
        assert resp["Items"][0] == {"a": {"S": "x"}}

    def test_query_key_conditions_with_attributes_to_get(
        self, dynamodb_client, hash_table
    ):
        resp = dynamodb_client.query(
            TableName=hash_table,
            KeyConditions={"pk": _cond("k1")},
            AttributesToGet=["a"],
        )
        assert resp["Count"] == 1

    def test_put_item_condop_two_condition_expected(self, dynamodb_client, hash_table):
        resp = dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "k1"}, "a": {"S": "x"}, "b": {"S": "y"}},
            ConditionalOperator="AND",
            Expected={"a": _cond("x"), "b": _cond("y")},
        )
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 200

    def test_delete_item_condop_two_condition_expected(
        self, dynamodb_client, hash_table
    ):
        dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "k3"}, "a": {"S": "x"}, "b": {"S": "y"}},
        )
        resp = dynamodb_client.delete_item(
            TableName=hash_table,
            Key={"pk": {"S": "k3"}},
            ConditionalOperator="OR",
            Expected={"a": _cond("x"), "b": _cond("zzz")},
        )
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 200
