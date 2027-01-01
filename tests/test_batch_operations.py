# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Phase 6 batch operations tests — dual-target against real DynamoDB and extenddb.

Covers: BatchGetItem, BatchWriteItem.
REQ-TEST-001, REQ-TEST-002, REQ-TEST-003
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, wait_for_active, scoped_table
from raw_signed_request import client_post
@pytest.fixture(scope="class")
def hash_table(dynamodb_client):
    """Create a hash-only table for the class, delete on teardown."""
    with scoped_table(dynamodb_client) as name:
        yield name
@pytest.fixture(scope="class")
def hash_range_table(dynamodb_client):
    """Create a hash+range (S,S) table for the class, delete on teardown."""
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
@pytest.fixture(scope="class")
def second_table(dynamodb_client):
    """Create a second hash-only table for cross-table batch tests."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "id", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "id", "KeyType": "HASH"},
        ],
    ) as name:
        yield name
# ── BatchGetItem ──────────────────────────────────────────────────────
class TestBatchGetItem:
    """Tests for the BatchGetItem operation."""

    def test_batch_get_single_table(self, dynamodb_client, hash_table):
        """BatchGetItem retrieves multiple items from a single table."""
        for i in range(5):
            dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"S": f"item-{i}"}, "data": {"S": f"value-{i}"}},
            )

        resp = dynamodb_client.batch_get_item(
            RequestItems={
                hash_table: {
                    "Keys": [
                        {"pk": {"S": "item-0"}},
                        {"pk": {"S": "item-2"}},
                        {"pk": {"S": "item-4"}},
                    ]
                }
            }
        )

        items = resp["Responses"][hash_table]
        assert len(items) == 3
        pks = sorted(item["pk"]["S"] for item in items)
        assert pks == ["item-0", "item-2", "item-4"]

    def test_batch_get_cross_table(
        self, dynamodb_client, hash_table, second_table
    ):
        """BatchGetItem retrieves items from multiple tables."""
        dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "a1"}, "val": {"N": "10"}},
        )
        dynamodb_client.put_item(
            TableName=second_table,
            Item={"id": {"S": "b1"}, "val": {"N": "20"}},
        )

        resp = dynamodb_client.batch_get_item(
            RequestItems={
                hash_table: {"Keys": [{"pk": {"S": "a1"}}]},
                second_table: {"Keys": [{"id": {"S": "b1"}}]},
            }
        )

        assert len(resp["Responses"][hash_table]) == 1
        assert len(resp["Responses"][second_table]) == 1
        assert resp["Responses"][hash_table][0]["val"]["N"] == "10"
        assert resp["Responses"][second_table][0]["val"]["N"] == "20"

    def test_batch_get_missing_items(self, dynamodb_client, hash_table):
        """BatchGetItem returns only items that exist; missing keys are silently skipped."""
        dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "exists"}},
        )

        resp = dynamodb_client.batch_get_item(
            RequestItems={
                hash_table: {
                    "Keys": [
                        {"pk": {"S": "exists"}},
                        {"pk": {"S": "does-not-exist"}},
                    ]
                }
            }
        )

        items = resp["Responses"][hash_table]
        assert len(items) == 1
        assert items[0]["pk"]["S"] == "exists"

    def test_batch_get_composite_key(self, dynamodb_client, hash_range_table):
        """BatchGetItem works with composite (hash+range) keys."""
        dynamodb_client.put_item(
            TableName=hash_range_table,
            Item={"pk": {"S": "user1"}, "sk": {"S": "profile"}, "name": {"S": "Alice"}},
        )
        dynamodb_client.put_item(
            TableName=hash_range_table,
            Item={"pk": {"S": "user1"}, "sk": {"S": "settings"}, "theme": {"S": "dark"}},
        )

        resp = dynamodb_client.batch_get_item(
            RequestItems={
                hash_range_table: {
                    "Keys": [
                        {"pk": {"S": "user1"}, "sk": {"S": "profile"}},
                        {"pk": {"S": "user1"}, "sk": {"S": "settings"}},
                    ]
                }
            }
        )

        items = resp["Responses"][hash_range_table]
        assert len(items) == 2

    def test_batch_get_too_many_keys(self, dynamodb_client, hash_table):
        """BatchGetItem with > 100 keys returns ValidationException."""
        keys = [{"pk": {"S": f"k-{i}"}} for i in range(101)]
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_get_item(
                RequestItems={hash_table: {"Keys": keys}}
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_get_empty_request_items(self, dynamodb_client):
        """BatchGetItem with empty RequestItems returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_get_item(RequestItems={})
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_get_unprocessed_keys_empty(self, dynamodb_client, hash_table):
        """BatchGetItem returns empty UnprocessedKeys when all keys are processed."""
        dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "x"}},
        )

        resp = dynamodb_client.batch_get_item(
            RequestItems={hash_table: {"Keys": [{"pk": {"S": "x"}}]}}
        )

        # UnprocessedKeys should be empty (or absent)
        unprocessed = resp.get("UnprocessedKeys", {})
        assert len(unprocessed) == 0

    def test_batch_get_unprocessed_keys_always_present(
        self, dynamodb_client, hash_table
    ):
        """BatchGetItem always includes UnprocessedKeys, even when all keys processed.

        Amazon DynamoDB returns ``"UnprocessedKeys": {}`` on the wire when every
        key is processed; the field is never omitted. A response that drops the
        field entirely is non-conformant.
        """
        dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "present"}},
        )

        resp = dynamodb_client.batch_get_item(
            RequestItems={hash_table: {"Keys": [{"pk": {"S": "present"}}]}}
        )

        assert "UnprocessedKeys" in resp, (
            "UnprocessedKeys must always be present in the BatchGetItem "
            "response, even when empty"
        )
        assert resp["UnprocessedKeys"] == {}
# ── BatchWriteItem ────────────────────────────────────────────────────
class TestBatchWriteItem:
    """Tests for the BatchWriteItem operation."""

    def test_batch_write_puts(self, dynamodb_client, hash_table):
        """BatchWriteItem with PutRequests writes multiple items."""
        dynamodb_client.batch_write_item(
            RequestItems={
                hash_table: [
                    {"PutRequest": {"Item": {"pk": {"S": f"item-{i}"}, "n": {"N": str(i)}}}}
                    for i in range(5)
                ]
            }
        )

        # Verify all items exist
        for i in range(5):
            resp = dynamodb_client.get_item(
                TableName=hash_table, Key={"pk": {"S": f"item-{i}"}}
            )
            assert "Item" in resp
            assert resp["Item"]["n"]["N"] == str(i)

    def test_batch_write_deletes(self, dynamodb_client, hash_table):
        """BatchWriteItem with DeleteRequests removes items."""
        for i in range(3):
            dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"S": f"del-{i}"}},
            )

        dynamodb_client.batch_write_item(
            RequestItems={
                hash_table: [
                    {"DeleteRequest": {"Key": {"pk": {"S": f"del-{i}"}}}}
                    for i in range(3)
                ]
            }
        )

        for i in range(3):
            resp = dynamodb_client.get_item(
                TableName=hash_table, Key={"pk": {"S": f"del-{i}"}}
            )
            assert "Item" not in resp

    def test_batch_write_mixed_put_delete(self, dynamodb_client, hash_table):
        """BatchWriteItem with mixed PutRequests and DeleteRequests."""
        dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "to-delete"}, "val": {"S": "old"}},
        )

        dynamodb_client.batch_write_item(
            RequestItems={
                hash_table: [
                    {"PutRequest": {"Item": {"pk": {"S": "to-create"}, "val": {"S": "new"}}}},
                    {"DeleteRequest": {"Key": {"pk": {"S": "to-delete"}}}},
                ]
            }
        )

        resp = dynamodb_client.get_item(
            TableName=hash_table, Key={"pk": {"S": "to-create"}}
        )
        assert resp["Item"]["val"]["S"] == "new"

        resp = dynamodb_client.get_item(
            TableName=hash_table, Key={"pk": {"S": "to-delete"}}
        )
        assert "Item" not in resp

    def test_batch_write_cross_table(
        self, dynamodb_client, hash_table, second_table
    ):
        """BatchWriteItem writes to multiple tables."""
        dynamodb_client.batch_write_item(
            RequestItems={
                hash_table: [
                    {"PutRequest": {"Item": {"pk": {"S": "t1-item"}}}},
                ],
                second_table: [
                    {"PutRequest": {"Item": {"id": {"S": "t2-item"}}}},
                ],
            }
        )

        r1 = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "t1-item"}})
        r2 = dynamodb_client.get_item(TableName=second_table, Key={"id": {"S": "t2-item"}})
        assert "Item" in r1
        assert "Item" in r2

    def test_batch_write_too_many_items(self, dynamodb_client, hash_table):
        """BatchWriteItem with > 25 items returns ValidationException."""
        reqs = [
            {"PutRequest": {"Item": {"pk": {"S": f"k-{i}"}}}}
            for i in range(26)
        ]
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={hash_table: reqs}
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_duplicate_keys(self, dynamodb_client, hash_table):
        """BatchWriteItem with duplicate keys in same table returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    hash_table: [
                        {"PutRequest": {"Item": {"pk": {"S": "dup"}}}},
                        {"PutRequest": {"Item": {"pk": {"S": "dup"}}}},
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_empty_request_items(self, dynamodb_client):
        """BatchWriteItem with empty RequestItems returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(RequestItems={})
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_unprocessed_items_empty(self, dynamodb_client, hash_table):
        """BatchWriteItem returns empty UnprocessedItems on success."""
        resp = dynamodb_client.batch_write_item(
            RequestItems={
                hash_table: [
                    {"PutRequest": {"Item": {"pk": {"S": "ok-item"}}}},
                ]
            }
        )

        unprocessed = resp.get("UnprocessedItems", {})
        assert len(unprocessed) == 0

    def test_batch_write_unprocessed_items_always_present(
        self, dynamodb_client, hash_table
    ):
        """BatchWriteItem always includes UnprocessedItems, even on full success.

        Amazon DynamoDB returns ``"UnprocessedItems": {}`` on the wire when every
        write succeeds; the field is never omitted. A response that drops the
        field entirely is non-conformant.
        """
        resp = dynamodb_client.batch_write_item(
            RequestItems={
                hash_table: [
                    {"PutRequest": {"Item": {"pk": {"S": "always-present"}}}},
                ]
            }
        )

        assert "UnprocessedItems" in resp, (
            "UnprocessedItems must always be present in the BatchWriteItem "
            "response, even when empty"
        )
        assert resp["UnprocessedItems"] == {}

    def test_batch_write_put_wrong_key_type(self, dynamodb_client, hash_table):
        """BatchWriteItem PutRequest with wrong key type returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    hash_table: [
                        {"PutRequest": {"Item": {"pk": {"N": "123"}}}},
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_put_missing_key(self, dynamodb_client, hash_range_table):
        """BatchWriteItem PutRequest missing sort key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    hash_range_table: [
                        {"PutRequest": {"Item": {"pk": {"S": "x"}}}},
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_put_oversized_item(self, dynamodb_client, hash_table):
        """BatchWriteItem PutRequest with item > 400 KB returns ValidationException."""
        big_value = "x" * (400 * 1024 + 1)
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    hash_table: [
                        {"PutRequest": {"Item": {"pk": {"S": "big"}, "data": {"S": big_value}}}},
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"
        assert "Item size has exceeded" in exc_info.value.response["Error"]["Message"]

    def test_batch_write_delete_wrong_key_type(self, dynamodb_client, hash_table):
        """BatchWriteItem DeleteRequest with wrong key type returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    hash_table: [
                        {"DeleteRequest": {"Key": {"pk": {"N": "123"}}}},
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_delete_extra_key_attrs(self, dynamodb_client, hash_table):
        """BatchWriteItem DeleteRequest with extra attributes returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    hash_table: [
                        {"DeleteRequest": {"Key": {"pk": {"S": "x"}, "extra": {"S": "y"}}}},
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_rejects_empty_key_values(
        self, dynamodb_client, create_and_cleanup_table
    ):
        """BatchWriteItem rejects empty key attribute values for both binary
        and string types in both PutRequest and DeleteRequest"""

        # Set up a binary-keyed table and a string-keyed table.
        binary_table = f"extenddb-test-{uuid.uuid4().hex[:12]}"
        create_and_cleanup_table(
            binary_table,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "B"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        )
        wait_for_active(dynamodb_client, binary_table)

        string_table = f"extenddb-test-{uuid.uuid4().hex[:12]}"
        create_and_cleanup_table(
            string_table,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        )
        wait_for_active(dynamodb_client, string_table)

        # Empty binary in PutRequest — exercises validate_key_sizes.
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    binary_table: [
                        {"PutRequest": {"Item": {"pk": {"B": b""}}}},
                    ]
                }
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert "empty binary value" in err["Message"], err["Message"]
        assert "Key: pk" in err["Message"], err["Message"]

        # Empty binary in DeleteRequest — exercises validate_key_only via
        # the validate_batch_key_only wrapper.
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    binary_table: [
                        {"DeleteRequest": {"Key": {"pk": {"B": b""}}}},
                    ]
                }
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert "empty binary value" in err["Message"], err["Message"]
        assert "Key: pk" in err["Message"], err["Message"]

        # Empty string in PutRequest — same validate_key_sizes path with the
        # string-typed message variant.
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    string_table: [
                        {"PutRequest": {"Item": {"pk": {"S": ""}}}},
                    ]
                }
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert "empty string value" in err["Message"], err["Message"]
        assert "Key: pk" in err["Message"], err["Message"]

        # Empty string in DeleteRequest — exercises validate_key_only with the
        # string-typed message variant. This is a NEW behavior the CR adds:
        # validate_key_only previously had no empty-key check at all.
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    string_table: [
                        {"DeleteRequest": {"Key": {"pk": {"S": ""}}}},
                    ]
                }
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert "empty string value" in err["Message"], err["Message"]
        assert "Key: pk" in err["Message"], err["Message"]
# ── BatchGetItem key validation ───────────────────────────────────────
class TestBatchGetItemKeyValidation:
    """Tests for BatchGetItem per-key validation (M2 fix)."""

    def test_batch_get_wrong_key_type(self, dynamodb_client, hash_table):
        """BatchGetItem with wrong key type returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_get_item(
                RequestItems={
                    hash_table: {"Keys": [{"pk": {"N": "123"}}]}
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_get_missing_sort_key(self, dynamodb_client, hash_range_table):
        """BatchGetItem with missing sort key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_get_item(
                RequestItems={
                    hash_range_table: {"Keys": [{"pk": {"S": "x"}}]}
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_get_extra_key_attrs(self, dynamodb_client, hash_table):
        """BatchGetItem with extra key attributes returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_get_item(
                RequestItems={
                    hash_table: {"Keys": [{"pk": {"S": "x"}, "extra": {"S": "y"}}]}
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"


# Expected messages for the BatchGetItem expression / non-expression param mix.
_MIXED_PARAMS_MSG = (
    "Can not use both expression and non-expression parameters in the same "
    "request: Non-expression parameters: {AttributesToGet} Expression "
    "parameters: {ProjectionExpression}"
)
_NAMES_WITHOUT_EXPR_MSG = (
    "ExpressionAttributeNames can only be specified when using expressions"
)


class TestBatchGetItemExpressionParamMix:
    """BatchGetItem rejects mixing expression and non-expression parameters.

    Amazon DynamoDB applies the check request-wide: a ProjectionExpression on
    one table and AttributesToGet on another is a mix, even when each table is
    internally consistent. ExpressionAttributeNames alone is not a mix trigger;
    it fails the separate "can only be specified when using expressions" check.
    """

    def _expect_validation(self, func, expected_message):
        with pytest.raises(ClientError) as exc_info:
            func()
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == expected_message

    def test_same_table_proj_and_attrs_rejected(self, dynamodb_client, hash_table):
        self._expect_validation(
            lambda: dynamodb_client.batch_get_item(
                RequestItems={
                    hash_table: {
                        "Keys": [{"pk": {"S": "a"}}],
                        "ProjectionExpression": "pk",
                        "AttributesToGet": ["pk"],
                    }
                }
            ),
            _MIXED_PARAMS_MSG,
        )

    def test_cross_table_proj_and_attrs_rejected(
        self, dynamodb_client, hash_table, second_table
    ):
        self._expect_validation(
            lambda: dynamodb_client.batch_get_item(
                RequestItems={
                    hash_table: {
                        "Keys": [{"pk": {"S": "a"}}],
                        "ProjectionExpression": "pk",
                    },
                    second_table: {
                        "Keys": [{"id": {"S": "b"}}],
                        "AttributesToGet": ["id"],
                    },
                }
            ),
            _MIXED_PARAMS_MSG,
        )

    def test_cross_table_proj_with_ean_and_attrs_rejected(
        self, dynamodb_client, hash_table, second_table
    ):
        self._expect_validation(
            lambda: dynamodb_client.batch_get_item(
                RequestItems={
                    hash_table: {
                        "Keys": [{"pk": {"S": "a"}}],
                        "ProjectionExpression": "#p",
                        "ExpressionAttributeNames": {"#p": "pk"},
                    },
                    second_table: {
                        "Keys": [{"id": {"S": "b"}}],
                        "AttributesToGet": ["id"],
                    },
                }
            ),
            _MIXED_PARAMS_MSG,
        )

    def test_cross_table_ean_only_and_attrs_is_names_error(
        self, dynamodb_client, hash_table, second_table
    ):
        self._expect_validation(
            lambda: dynamodb_client.batch_get_item(
                RequestItems={
                    hash_table: {
                        "Keys": [{"pk": {"S": "a"}}],
                        "ExpressionAttributeNames": {"#p": "pk"},
                    },
                    second_table: {
                        "Keys": [{"id": {"S": "b"}}],
                        "AttributesToGet": ["id"],
                    },
                }
            ),
            _NAMES_WITHOUT_EXPR_MSG,
        )

    def test_cross_table_both_proj_accepted(
        self, dynamodb_client, hash_table, second_table
    ):
        dynamodb_client.put_item(
            TableName=hash_table, Item={"pk": {"S": "a"}, "foo": {"S": "x"}}
        )
        dynamodb_client.put_item(
            TableName=second_table, Item={"id": {"S": "b"}, "foo": {"S": "y"}}
        )
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                hash_table: {"Keys": [{"pk": {"S": "a"}}], "ProjectionExpression": "pk"},
                second_table: {"Keys": [{"id": {"S": "b"}}], "ProjectionExpression": "id"},
            }
        )
        assert resp["Responses"][hash_table] == [{"pk": {"S": "a"}}]
        assert resp["Responses"][second_table] == [{"id": {"S": "b"}}]

    def test_cross_table_both_attrs_accepted(
        self, dynamodb_client, hash_table, second_table
    ):
        dynamodb_client.put_item(
            TableName=hash_table, Item={"pk": {"S": "a"}, "foo": {"S": "x"}}
        )
        dynamodb_client.put_item(
            TableName=second_table, Item={"id": {"S": "b"}, "foo": {"S": "y"}}
        )
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                hash_table: {"Keys": [{"pk": {"S": "a"}}], "AttributesToGet": ["pk"]},
                second_table: {"Keys": [{"id": {"S": "b"}}], "AttributesToGet": ["id"]},
            }
        )
        assert resp["Responses"][hash_table] == [{"pk": {"S": "a"}}]
        assert resp["Responses"][second_table] == [{"id": {"S": "b"}}]


# ── Total count against the other faults of a batch ───────────────────

# A table that is never created.
_ABSENT_TABLE = f"extenddb-absent-{uuid.uuid4().hex[:12]}"


def _s_keys(k: int) -> list[dict]:
    return [{"pk": {"S": f"bg-spread-{i}"}} for i in range(k)]


def _n_keys(k: int) -> list[dict]:
    return [{"pk": {"N": str(7100000 + i)}} for i in range(k)]


def _s_puts(k: int) -> list[dict]:
    return [{"PutRequest": {"Item": {"pk": {"S": f"bw-spread-{i}"}}}} for i in range(k)]


def _n_puts(k: int) -> list[dict]:
    return [{"PutRequest": {"Item": {"pk": {"N": str(7200000 + i)}}}} for i in range(k)]


def _enum(member: str, values: str) -> tuple[str, str]:
    return (
        "ValidationException",
        f"1 validation error detected: Value 'BOGUS' at '{member}' failed to satisfy "
        f"constraint: Member must satisfy enum value set: [{values}]",
    )


def _invalid(message: str) -> tuple[str, str]:
    return ("ValidationException", message)


_GET_COUNT = _invalid("Too many items requested for the BatchGetItem call")
_WRITE_COUNT = _invalid("Too many items requested for the BatchWriteItem call")
_RCC = _enum("returnConsumedCapacity", "INDEXES, TOTAL, NONE")
_SYNTAX = _invalid('Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b"')
_NUMBER = _invalid("The parameter cannot be converted to a numeric value: abc")
_NULL_AV = "The supplied Item contains a null AttributeValue"
_NULL_NOT_TRUE = (
    "One or more parameter values were invalid: "
    "Null attribute value types must have the value of true"
)


def _type_fault(service: str, extenddb: str) -> tuple[str, str]:
    """A value of another JSON type: the service's text, or ExtendDB's, which
    words it otherwise (#1012)."""
    text = service if _is_real_dynamodb() else (
        f"Start of structure or map found where not expected: {extenddb}"
    )
    return ("SerializationException", text)


_CONSISTENT_READ = _type_fault(
    "Unexpected token received from parser", 'invalid type: string "x", expected a boolean'
)
_NUMBER_FOR_STRING = _type_fault(
    "NUMBER_VALUE cannot be converted to String", "S value must be a string"
)
_TWO_TYPES = _invalid(
    "Supplied AttributeValue has more than one datatypes set, must contain exactly one "
    "of the supported datatypes"
)
_PADDING = ("SerializationException",
            "Base64 encoded length is expected a multiple of 4 bytes but found: 2")
_NO_MESSAGE = ("SerializationException", None)
# B texts that the service refuses with no message over the total.
_REFUSED_TEXTS = [("two_pad_characters", "=="), ("refused_character", "!!!!"),
                  ("padding_inside", "YQ==YQ=="), ("space", "Y Q="), ("non_ascii", "YQ\u00e9")]


def _value_put(**values) -> dict:
    return {"PutRequest": {"Item": {"pk": {"S": "bw-v"}, **values}}}


def _b_puts(*values) -> list[dict]:
    """The 13 puts of the first table, the first ones each with one `values` as b."""
    first = [{"PutRequest": {"Item": {"pk": {"S": f"bw-{i}"}, "b": v}}}
             for i, v in enumerate(values)]
    return first + _s_puts(13 - len(values))


_READ = {"B": "Y,Q="}
_YQ = {"B": "YQ"}


def _row(name, operation, first, second, answer, absent=False, raw=False, **extra):
    """One request: `first` on the table keyed on pk (S), `second` on the one
    keyed on pk (N), or on a table that does not exist when `absent`. A `raw`
    request goes out as written: boto3 encodes a B value itself."""
    return pytest.param(operation, first, second, absent, raw, extra, answer, id=name)


# Every row but the two at the bound holds 101 keys or 26 write requests
# across two tables, each table under its own bound. The service answers
# each check of the request body ahead of the total, and the total ahead of
# a missing table and a key that does not match the schema. The raw rows go
# out as written. A B value without its padding gets the count when the body
# holds no other fault, and the padding text ahead of a value of another JSON
# type or two type descriptors, but not ahead of an enum value or an empty
# set. A B value that the service reads and the standard decoder refuses,
# such as _w==, gets the count, and one that it does not read gets its base64
# text or no message. After such a value the service reads the values again
# in request order, across the tables and inside an M or an L, and answers
# the first fault it finds then, such as YQ or a value of another JSON type.
# The service reads a value with two type descriptors one request at a time
# while it counts them, in a table order of its own, and gives the count for
# one past the limit in that walk and its text otherwise (#2406). ExtendDB
# gives the count, so no row pins it. A BatchGetItem key with a number the
# service cannot read got the number text or the count from one set of table
# names to the next, so no row pins it either. A key value of type NULL is
# refused ahead of the total, but _w== beside it still gets the count, and
# {"NULL": false} beside it gets its own text. Beside {"NULL": false}, an
# unknown enum value and a B value that the service does not read answer
# first. Measured in us-east-1 on 2026-12-09, 2026-12-17 and, for the rows
# with a NULL key value, 2026-12-18 and 2027-01-01, each body twice.
_TOTAL_ORDER_ROWS = [
    _row("get_projection_syntax", "BatchGetItem",
         {"Keys": _s_keys(51), "ProjectionExpression": "a,,b"}, {"Keys": _n_keys(50)}, _SYNTAX),
    _row("get_duplicate_key", "BatchGetItem",
         {"Keys": _s_keys(50) + _s_keys(1)}, {"Keys": _n_keys(50)},
         _invalid("Provided list of item keys contains duplicates")),
    _row("get_rcc_bogus", "BatchGetItem", {"Keys": _s_keys(51)}, {"Keys": _n_keys(50)}, _RCC,
         ReturnConsumedCapacity="BOGUS"),
    _row("get_rcc_bogus_and_projection_syntax", "BatchGetItem",
         {"Keys": _s_keys(51), "ProjectionExpression": "a,,b"}, {"Keys": _n_keys(50)}, _RCC,
         ReturnConsumedCapacity="BOGUS"),
    _row("get_unused_name", "BatchGetItem",
         {"Keys": _s_keys(51), "ProjectionExpression": "a",
          "ExpressionAttributeNames": {"#x": "x"}},
         {"Keys": _n_keys(50)},
         _invalid("Value provided in ExpressionAttributeNames unused in expressions: keys: {#x}")),
    _row("get_names_without_expression", "BatchGetItem",
         {"Keys": _s_keys(51), "ExpressionAttributeNames": {"#x": "x"}}, {"Keys": _n_keys(50)},
         _invalid(_NAMES_WITHOUT_EXPR_MSG)),
    _row("get_undefined_name", "BatchGetItem",
         {"Keys": _s_keys(51), "ProjectionExpression": "#y"}, {"Keys": _n_keys(50)},
         _invalid("Invalid ProjectionExpression: An expression attribute name used in the "
                  "document path is not defined; attribute name: #y")),
    _row("get_consistent_read_string", "BatchGetItem",
         {"Keys": _s_keys(51), "ConsistentRead": "x"}, {"Keys": _n_keys(50)}, _CONSISTENT_READ),
    _row("get_expression_mix", "BatchGetItem",
         {"Keys": _s_keys(51), "ProjectionExpression": "a"},
         {"Keys": _n_keys(50), "AttributesToGet": ["a"]}, _invalid(_MIXED_PARAMS_MSG)),
    _row("get_key_without_key_attribute", "BatchGetItem",
         {"Keys": _s_keys(50) + [{"other": {"S": "z"}}]}, {"Keys": _n_keys(50)}, _GET_COUNT),
    _row("get_key_with_non_key_attribute", "BatchGetItem",
         {"Keys": _s_keys(50) + [{"pk": {"S": "z"}, "extra": {"S": "e"}}]},
         {"Keys": _n_keys(50)}, _GET_COUNT),
    _row("get_key_type_mismatch", "BatchGetItem",
         {"Keys": _s_keys(50) + [{"pk": {"N": "1"}}]}, {"Keys": _n_keys(50)}, _GET_COUNT),
    _row("get_absent_table", "BatchGetItem",
         {"Keys": _s_keys(51)}, {"Keys": _n_keys(50)}, _GET_COUNT, absent=True),
    _row("get_100_keys_projection_syntax", "BatchGetItem",
         {"Keys": _s_keys(50), "ProjectionExpression": "a,,b"}, {"Keys": _n_keys(50)}, _SYNTAX),
    _row("write_rcc_bogus", "BatchWriteItem", _s_puts(13), _n_puts(13), _RCC,
         ReturnConsumedCapacity="BOGUS"),
    _row("write_ricm_bogus", "BatchWriteItem", _s_puts(13), _n_puts(13),
         _enum("returnItemCollectionMetrics", "SIZE, NONE"),
         ReturnItemCollectionMetrics="BOGUS"),
    _row("write_empty_set", "BatchWriteItem",
         _s_puts(12) + [{"PutRequest": {"Item": {"pk": {"S": "bw-empty"}, "s": {"SS": []}}}}],
         _n_puts(13),
         _invalid("One or more parameter values were invalid: An string set  may not be empty")),
    _row("write_malformed_number", "BatchWriteItem",
         _s_puts(13), [{"PutRequest": {"Item": {"pk": {"N": "abc"}}}}] + _n_puts(12), _NUMBER),
    _row("write_duplicate_put", "BatchWriteItem", _s_puts(12) + _s_puts(1), _n_puts(13),
         _WRITE_COUNT),
    _row("write_put_and_delete_same_key", "BatchWriteItem",
         _s_puts(12) + [{"DeleteRequest": {"Key": {"pk": {"S": "bw-spread-0"}}}}],
         _n_puts(13), _WRITE_COUNT),
    _row("write_item_without_key_attribute", "BatchWriteItem",
         _s_puts(12) + [{"PutRequest": {"Item": {"other": {"S": "z"}}}}], _n_puts(13),
         _WRITE_COUNT),
    _row("write_absent_table", "BatchWriteItem", _s_puts(13), _n_puts(13), _WRITE_COUNT,
         absent=True),
    _row("write_25_requests_rcc_bogus", "BatchWriteItem", _s_puts(13), _n_puts(12), _RCC,
         ReturnConsumedCapacity="BOGUS"),
    _row("get_key_two_type_descriptors", "BatchGetItem",
         {"Keys": _s_keys(50) + [{"pk": {"S": "z", "N": "1"}}]}, {"Keys": _n_keys(50)},
         _TWO_TYPES),
    _row("get_key_number_for_string", "BatchGetItem",
         {"Keys": _s_keys(50) + [{"pk": {"S": 1}}]}, {"Keys": _n_keys(50)}, _NUMBER_FOR_STRING),
    _row("write_attribute_name_over_limit", "BatchWriteItem",
         _s_puts(12) + [_value_put(**{"a" * 65536: {"S": "v"}})], _n_puts(13),
         _invalid("Attribute name is too large, must be less than 65536 bytes")),
    _row("write_number_for_string", "BatchWriteItem",
         _s_puts(12) + [_value_put(v={"S": 1})], _n_puts(13), _NUMBER_FOR_STRING),
    _row("write_binary_without_padding_first", "BatchWriteItem",
         [_value_put(b=_YQ)] + _s_puts(12), _n_puts(13), _WRITE_COUNT, raw=True),
    _row("write_binary_without_padding_last", "BatchWriteItem",
         _s_puts(12) + [_value_put(b=_YQ)], _n_puts(13), _WRITE_COUNT, raw=True),
    _row("write_binary_not_base64", "BatchWriteItem",
         _s_puts(12) + [_value_put(b={"B": "!"})], _n_puts(13),
         ("SerializationException", "Buffer is too short for base64 encoding"), raw=True),
    _row("write_binary_invalid_last_character", "BatchWriteItem",
         _s_puts(12) + [_value_put(b={"B": "YR=="})], _n_puts(13),
         ("SerializationException", "Invalid last non-pad Base64 character dectected"),
         raw=True),
    _row("write_binary_url_safe", "BatchWriteItem",
         _s_puts(12) + [_value_put(b={"B": "_w=="})], _n_puts(13), _WRITE_COUNT, raw=True),
    _row("get_key_binary_url_safe", "BatchGetItem",
         {"Keys": _s_keys(50) + [{"pk": {"B": "_w=="}}]}, {"Keys": _n_keys(50)}, _GET_COUNT,
         raw=True),
    *[_row(f"write_binary_{name}", "BatchWriteItem",
           _s_puts(12) + [_value_put(b={"B": text})], _n_puts(13), _NO_MESSAGE, raw=True)
      for name, text in _REFUSED_TEXTS],
    *[_row(f"get_key_binary_{name}", "BatchGetItem",
           {"Keys": _s_keys(50) + [{"pk": {"B": text}}]}, {"Keys": _n_keys(50)}, _NO_MESSAGE,
           raw=True)
      for name, text in _REFUSED_TEXTS[1:]],
    _row("get_key_binary_without_padding_then_number_for_string", "BatchGetItem",
         {"Keys": _s_keys(49) + [{"pk": _YQ}, {"pk": {"S": 1}}]}, {"Keys": _n_keys(50)},
         _PADDING, raw=True),
    _row("write_binary_without_padding_then_rcc_bogus", "BatchWriteItem",
         _s_puts(12) + [_value_put(b=_YQ)], _n_puts(13), _RCC, raw=True,
         ReturnConsumedCapacity="BOGUS"),
    _row("write_binary_without_padding_then_empty_set", "BatchWriteItem",
         _s_puts(11) + [_value_put(b=_YQ),
                        {"PutRequest": {"Item": {"pk": {"S": "bw-empty"}, "s": {"SS": []}}}}],
         _n_puts(13),
         _invalid("One or more parameter values were invalid: An string set  may not be empty"),
         raw=True),
    _row("write_binary_without_padding_then_number_for_string", "BatchWriteItem",
         _s_puts(12) + [_value_put(b=_YQ, v={"S": 1})], _n_puts(13), _PADDING, raw=True),
    _row("write_binary_without_padding_then_number_for_string_next_put", "BatchWriteItem",
         _s_puts(11) + [_value_put(b=_YQ),
                        {"PutRequest": {"Item": {"pk": {"S": "bw-w"}, "v": {"S": 1}}}}],
         _n_puts(13), _PADDING, raw=True),
    _row("write_binary_without_padding_then_two_type_descriptors", "BatchWriteItem",
         _s_puts(12) + [_value_put(b=_YQ, v={"S": "a", "N": "1"})], _n_puts(13),
         _PADDING, raw=True),
    _row("write_binary_without_padding_then_set_member_of_another_type", "BatchWriteItem",
         _s_puts(12) + [_value_put(b=_YQ, v={"SS": [1]})], _n_puts(13), _PADDING,
         raw=True),
    _row("write_read_binary_then_without_padding", "BatchWriteItem",
         _b_puts(_READ, _YQ), _n_puts(13), _PADDING, raw=True),
    _row("write_without_padding_then_read_binary", "BatchWriteItem",
         _b_puts(_YQ, _READ), _n_puts(13), _PADDING, raw=True),
    _row("write_read_binary_then_without_padding_then_refused", "BatchWriteItem",
         _b_puts(_READ, _YQ, {"B": "!!!!"}), _n_puts(13), _PADDING, raw=True),
    _row("write_read_binary_then_without_padding_then_number_for_string", "BatchWriteItem",
         _b_puts(_READ, _YQ, {"S": 1}), _n_puts(13), _PADDING, raw=True),
    _row("write_without_padding_then_read_binary_then_number_for_string", "BatchWriteItem",
         _b_puts(_YQ, _READ, {"S": 1}), _n_puts(13), _PADDING, raw=True),
    _row("write_read_binary_then_number_for_string", "BatchWriteItem",
         _b_puts(_READ, {"S": 1}), _n_puts(13), _NUMBER_FOR_STRING, raw=True),
    _row("write_binary_url_safe_then_number_for_string", "BatchWriteItem",
         _s_puts(12) + [_value_put(b={"B": "_w=="}, v={"S": 1})], _n_puts(13),
         _NUMBER_FOR_STRING, raw=True),
    _row("get_key_read_binary_then_without_padding", "BatchGetItem",
         {"Keys": [{"pk": _READ}, {"pk": _YQ}] + _s_keys(49)}, {"Keys": _n_keys(50)}, _PADDING,
         raw=True),
    _row("get_key_read_binary_then_number_for_string", "BatchGetItem",
         {"Keys": [{"pk": _READ}, {"pk": {"S": 1}}] + _s_keys(49)}, {"Keys": _n_keys(50)},
         _NUMBER_FOR_STRING, raw=True),
    _row("write_read_binary_then_without_padding_in_second_table", "BatchWriteItem",
         _s_puts(13),
         [{"PutRequest": {"Item": {"pk": {"N": "7300000"}, "b": _READ}}},
          {"PutRequest": {"Item": {"pk": {"N": "7300001"}, "b": _YQ}}}] + _n_puts(11),
         _PADDING, raw=True),
    _row("get_key_read_binary_then_without_padding_in_second_table", "BatchGetItem",
         {"Keys": [{"pk": _READ}] + _s_keys(50)}, {"Keys": [{"pk": _YQ}] + _n_keys(49)},
         _PADDING, raw=True),
    _row("write_read_binary_then_number_for_string_in_list", "BatchWriteItem",
         _b_puts({"L": [_READ, {"S": 1}]}), _n_puts(13), _NUMBER_FOR_STRING, raw=True),
    _row("write_read_binary_then_without_padding_in_map", "BatchWriteItem",
         _b_puts({"M": {"x": _READ, "y": _YQ}}), _n_puts(13), _PADDING, raw=True),
    _row("write_read_binary_then_number_for_string_then_without_padding_in_second_table",
         "BatchWriteItem", _b_puts(_READ, {"S": 1}),
         [{"PutRequest": {"Item": {"pk": {"N": "7300000"}, "b": _YQ}}}] + _n_puts(12),
         _NUMBER_FOR_STRING, raw=True),
    _row("write_without_padding_then_read_binary_then_number_for_string_in_second_table",
         "BatchWriteItem", _b_puts(_YQ),
         [{"PutRequest": {"Item": {"pk": {"N": "7300000"}, "b": _READ}}},
          {"PutRequest": {"Item": {"pk": {"N": "7300001"}, "b": {"S": 1}}}}] + _n_puts(11),
         _PADDING, raw=True),
    _row("get_key_read_binary_then_number_for_string_then_without_padding_in_second_table",
         "BatchGetItem", {"Keys": [{"pk": _READ}, {"pk": {"S": 1}}] + _s_keys(49)},
         {"Keys": [{"pk": _YQ}] + _n_keys(49)}, _NUMBER_FOR_STRING, raw=True),
    _row("get_key_without_padding_then_read_binary_then_number_for_string_in_second_table",
         "BatchGetItem", {"Keys": [{"pk": _YQ}] + _s_keys(50)},
         {"Keys": [{"pk": _READ}, {"pk": {"S": 1}}] + _n_keys(48)}, _PADDING, raw=True),
    _row("get_null_key_first", "BatchGetItem",
         {"Keys": [{"pk": {"NULL": True}}] + _s_keys(50)}, {"Keys": _n_keys(50)},
         _invalid(_NULL_AV)),
    _row("get_null_false_key_last", "BatchGetItem",
         {"Keys": _s_keys(51)}, {"Keys": _n_keys(49) + [{"pk": {"NULL": False}}]},
         _invalid(_NULL_AV)),
    _row("get_null_false_key_then_rcc_bogus", "BatchGetItem",
         {"Keys": [{"pk": {"NULL": False}}] + _s_keys(50)}, {"Keys": _n_keys(50)}, _RCC,
         ReturnConsumedCapacity="BOGUS"),
    _row("get_null_false_key_then_binary_refused_character", "BatchGetItem",
         {"Keys": [{"pk": {"NULL": False}}] + _s_keys(49) + [{"pk": {"B": "!!!!"}}]},
         {"Keys": _n_keys(50)}, _NO_MESSAGE, raw=True),
    _row("get_null_key_then_binary_url_safe", "BatchGetItem",
         {"Keys": [{"pk": {"NULL": True}}] + _s_keys(49) + [{"pk": {"B": "_w=="}}]},
         {"Keys": _n_keys(50)}, _GET_COUNT, raw=True),
    _row("get_null_false_key_then_binary_url_safe", "BatchGetItem",
         {"Keys": [{"pk": {"NULL": False}}] + _s_keys(49) + [{"pk": {"B": "_w=="}}]},
         {"Keys": _n_keys(50)}, _invalid(_NULL_NOT_TRUE), raw=True),
]


@pytest.fixture(scope="class")
def number_table(dynamodb_client):
    """A hash-only table keyed on pk (N). Its name sorts ahead of the name of
    hash_table, which the rows list first, so a read of the tables in name
    order fails the rows that hold the request order."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": "pk", "AttributeType": "N"}],
        TableName=f"extenddb-n-{uuid.uuid4().hex[:12]}",
    ) as name:
        yield name


class TestBatchTotalCountOrder:
    """The total key or request count of a batch against its other faults."""

    @pytest.mark.parametrize(
        ("operation", "first", "second", "absent", "raw", "extra", "answer"), _TOTAL_ORDER_ROWS
    )
    def test_total_count_order(
        self, dynamodb_client_no_validation, hash_table, number_table,
        operation, first, second, absent, raw, extra, answer,
    ):
        client = dynamodb_client_no_validation
        second_table = _ABSENT_TABLE if absent else number_table
        request = {"RequestItems": {hash_table: first, second_table: second}, **extra}
        if raw:
            status, payload = client_post(client, operation, request)
            code = payload.get("__type", "").rsplit("#", 1)[-1]
            got = (status, code, payload.get("message", payload.get("Message")))
        else:
            send = client.batch_get_item if operation == "BatchGetItem" else client.batch_write_item
            with pytest.raises(ClientError) as exc_info:
                send(**request)
            response = exc_info.value.response
            got = (
                response["ResponseMetadata"]["HTTPStatusCode"],
                response["Error"]["Code"],
                response["Error"]["Message"],
            )
        assert got == (400, *answer)


# ── BatchGetItem: a key value of type NULL ────────────────────────────
_DUPLICATES = "Provided list of item keys contains duplicates"
_EMPTY_VALUE = (
    "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
)
_EMPTY_NUMBER_SET = "One or more parameter values were invalid: An number set  may not be empty"
_SS_NULL_MEMBER = (
    "One or more parameter values were invalid: "
    "An string set may not have a null string as a member"
)
_NUL = {"NULL": True}
_NUL_FALSE = {"NULL": False}
_ABC = {"N": "abc"}
_A = {"S": "a"}

# (keys, whether the table exists, error code, message, tables ahead). The
# table that exists is hash_range_table (pk S, sk S). Tables ahead are listed
# before the table under test, by name suffix, and do not exist. In the last
# row the suffix "-a" sorts ahead of "-absent", so the table with the valid key
# is first in the body and in name order: a {"NULL": false} rewrite that reads
# only the first table fails the row. Measured in us-east-1 on 2026-12-13, each
# body twice with the same answer both times. The rows with a set that is empty
# or holds a member twice were measured the same way on 2026-12-17: the NULL
# check comes ahead of the set checks, and the duplicate check compares such a
# set as written.
_NULL_KEY_ROWS = [
    pytest.param([{"pk": _ABC}, {"pk": _NUL}], False, "ValidationException", _NULL_AV,
                 {}, id="number_then_null"),
    pytest.param([{"pk": _NUL}, {"pk": _ABC}], False, "ValidationException", _NULL_AV,
                 {}, id="null_then_number"),
    pytest.param([{"pk": _NUL}, {"pk": _NUL}], False, "ValidationException", _NULL_AV,
                 {}, id="null_twice"),
    pytest.param([{"pk": _NUL}], False, "ValidationException", _NULL_AV,
                 {}, id="null_on_a_table_that_does_not_exist"),
    pytest.param([{"pk": _A}, {"pk": _A}, {"pk": _NUL}], False, "ValidationException",
                 _DUPLICATES, {}, id="duplicate_then_null"),
    pytest.param([{"pk": _NUL}, {"pk": _A}, {"pk": _A}], False, "ValidationException",
                 _NULL_AV, {}, id="null_then_duplicate"),
    pytest.param([{"pk": _ABC}], False, *_NUMBER, {}, id="number_alone"),
    pytest.param([{"pk": _ABC, "sk": _NUL}], False, "ValidationException", _NULL_AV,
                 {}, id="number_and_null_in_one_key"),
    pytest.param([{"pk": _NUL_FALSE}], False, "ValidationException", _NULL_AV,
                 {}, id="null_false"),
    pytest.param([{"pk": _ABC}, {"pk": _NUL_FALSE}], False, "ValidationException",
                 _NULL_AV, {}, id="number_then_null_false"),
    pytest.param([{"pk": _A}, {"pk": _A}, {"pk": _NUL_FALSE}], False,
                 "ValidationException", _DUPLICATES, {}, id="duplicate_then_null_false"),
    pytest.param([{"pk": {"L": [_NUL]}}], False, "ResourceNotFoundException",
                 "Requested resource not found", {}, id="null_in_a_list"),
    pytest.param([{"pk": {"M": {"a": _NUL}}}], False, "ResourceNotFoundException",
                 "Requested resource not found", {}, id="null_in_a_map"),
    pytest.param([{"pk": {"L": [_NUL_FALSE]}}], False, "ValidationException",
                 _NULL_NOT_TRUE, {}, id="null_false_in_a_list"),
    pytest.param([{"pk": {"M": {"a": _NUL_FALSE}}}], False, "ValidationException",
                 _NULL_NOT_TRUE, {}, id="null_false_in_a_map"),
    pytest.param([{"pk": _A, "sk": _NUL}], True, "ValidationException", _NULL_AV,
                 {}, id="null_sort_key"),
    pytest.param([{"pk": _NUL, "sk": _A}], True, "ValidationException", _NULL_AV,
                 {}, id="null_partition_key"),
    pytest.param([{"pk": _A, "sk": _A, "x": _NUL}], True, "ValidationException", _NULL_AV,
                 {}, id="null_in_an_attribute_outside_the_key"),
    pytest.param([{"pk": _NUL_FALSE}], False, "ValidationException", _NULL_AV,
                 {"-a": [{"pk": _A}]}, id="null_false_in_the_second_table"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"NS": []}}], False, "ValidationException",
                 _NULL_AV, {}, id="null_false_then_an_empty_number_set"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"SS": []}}], False, "ValidationException",
                 _NULL_AV, {}, id="null_false_then_an_empty_string_set"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"BS": []}}], False, "ValidationException",
                 _NULL_AV, {}, id="null_false_then_an_empty_binary_set"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"SS": ["a", "a"]}}], False,
                 "ValidationException", _NULL_AV, {},
                 id="null_false_then_a_string_set_member_twice"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"NS": ["1", "1"]}}], False,
                 "ValidationException", _NULL_AV, {},
                 id="null_false_then_a_number_set_member_twice"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"BS": [b"a", b"a"]}}], False,
                 "ValidationException", _NULL_AV, {},
                 id="null_false_then_a_binary_set_member_twice"),
    pytest.param([{"pk": _NUL}, {"pk": {"NS": []}}], False, "ValidationException", _NULL_AV,
                 {}, id="null_then_an_empty_number_set"),
    pytest.param([{"pk": _NUL}, {"pk": {"SS": []}}], False, "ValidationException", _NULL_AV,
                 {}, id="null_then_an_empty_string_set"),
    pytest.param([{"pk": {"NS": []}}, {"pk": _NUL}], False, "ValidationException", _NULL_AV,
                 {}, id="empty_set_then_null"),
    pytest.param([{"pk": {"NS": []}}, {"pk": _NUL_FALSE}], False, "ValidationException",
                 _NULL_AV, {}, id="empty_set_then_null_false"),
    pytest.param([{"pk": _NUL_FALSE, "x": {"NS": []}}], False, "ValidationException",
                 _NULL_AV, {}, id="null_false_and_an_empty_set_in_one_key"),
    pytest.param([{"pk": {"NS": []}, "x": _NUL_FALSE}], False, "ValidationException",
                 _NULL_AV, {}, id="empty_set_and_null_false_in_one_key"),
    pytest.param([{"pk": _NUL_FALSE}, {"pk": {"L": [{"NS": []}]}}], False,
                 "ValidationException", _NULL_AV, {}, id="null_false_then_an_empty_set_in_a_list"),
    pytest.param([{"pk": {"M": {"a": {"SS": ["a", "a"]}}}}, {"pk": _NUL}], False,
                 "ValidationException", _NULL_AV, {}, id="a_set_member_twice_in_a_map_then_null"),
    pytest.param([{"pk": {"NS": []}}, {"pk": _A}, {"pk": _A}, {"pk": _NUL}], False,
                 "ValidationException", _DUPLICATES, {}, id="empty_set_then_duplicate_then_null"),
    pytest.param([{"pk": {"NS": []}}, {"pk": {"NS": []}}, {"pk": _NUL}], False,
                 "ValidationException", _DUPLICATES, {}, id="empty_set_twice_then_null"),
    pytest.param([{"pk": {"NS": []}}, {"pk": {"SS": []}}, {"pk": _NUL}], False,
                 "ValidationException", _NULL_AV, {}, id="two_empty_sets_then_null"),
    pytest.param([{"pk": _A}, {"pk": {"NS": []}}, {"pk": _A}, {"pk": _NUL_FALSE}], False,
                 "ValidationException", _DUPLICATES, {},
                 id="duplicate_around_an_empty_set_then_null_false"),
    pytest.param([{"pk": {"NS": []}}], False, "ValidationException", _EMPTY_NUMBER_SET,
                 {}, id="empty_set_alone"),
]

# Tables that do not exist. The service reads the tables of RequestItems, and
# the members of one key, in the order of a Java HashMap
# (extenddb_core::map_order::hash_map_order), and the keys in list order. It
# reads "-f" ahead of "-c", the order they are written in below, and "-h"
# ahead of "-e", the reverse. It reads "x" ahead of "pk", and "a" ahead of "b".
_F, _C = "extenddb-test-absent-f", "extenddb-test-absent-c"
_E, _H = "extenddb-test-absent-e", "extenddb-test-absent-h"

# (keys of each table, error code, message). A {"NULL": false} key value
# beside a value the service cannot read as one type, in any key, at any depth
# and in any table: the service answers the first of the two in the order it
# reads them, with the text of that value. A set that is empty or holds a
# member twice is one of these values too, and beside {"NULL": true} the
# first of such a set and such a value answers. A set with a null member is
# one of these values too. Beside a NULL or BOOL given as a string that the
# service reads as a boolean (#984), beside a type with a member that is not a
# type descriptor, which the service reads as that type (#980), and ahead of a
# key that is a JSON null, {"NULL": false} gets its own text too. Beside such
# a type, or a B text that only the service's second reading decodes, such as
# _w==, {"NULL": true} is not refused. A value that holds "NULL": false
# beside a string or a member that is not a type descriptor gets that text
# wherever it is, and beside a string also inside an L or M. A
# key that is a string, a value of the wrong JSON type, and a NULL or BOOL
# given as another string are refused while the body is read. Each body is
# posted as written, since boto3 cannot send these values. A None message is
# not compared (#1012). Measured in us-east-1 on 2026-12-15, the rows with a
# set on 2026-12-17, and the rows with a second member or another string on
# 2027-01-01, each body twice with the same answer both times.
_NULL_FALSE_BESIDE_UNREADABLE_ROWS = [
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_empty"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"X": "1"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_unknown_type"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"S": None}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_null_payload"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"S": "a", "N": "1"}}]},
                 "ValidationException", _NULL_NOT_TRUE, id="null_false_then_two_types"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"L": [{}]}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_empty_in_a_list"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"M": {"a": {}}}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_empty_in_a_map"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"S": "a", "X": "1"}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_unknown_type_beside_a_known_one"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": None}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_a_null_value"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, None]}, "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_a_null_key"),
    pytest.param({_F: [{"pk": {}}, {"pk": _NUL_FALSE}]}, "ValidationException", _EMPTY_VALUE,
                 id="empty_then_null_false"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {}}]}, "ValidationException", _EMPTY_VALUE,
                 id="null_false_pk_then_empty_x"),
    pytest.param({_F: [{"pk": {}, "x": _NUL_FALSE}]}, "ValidationException", _NULL_NOT_TRUE,
                 id="empty_pk_then_null_false_x"),
    pytest.param({_F: [{"b": {}, "a": _NUL_FALSE}]}, "ValidationException", _NULL_NOT_TRUE,
                 id="empty_b_then_null_false_a"),
    pytest.param({_F: [{"b": _NUL_FALSE, "a": {}}]}, "ValidationException", _EMPTY_VALUE,
                 id="null_false_b_then_empty_a"),
    pytest.param({_F: [{"pk": _NUL_FALSE}], _C: [{"pk": {}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_empty_in_the_second_table"),
    pytest.param({_F: [{"pk": {}}], _C: [{"pk": _NUL_FALSE}]}, "ValidationException",
                 _EMPTY_VALUE, id="empty_then_null_false_in_the_second_table"),
    pytest.param({_E: [{"pk": _NUL_FALSE}], _H: [{"pk": {}}]}, "ValidationException",
                 _EMPTY_VALUE, id="null_false_then_empty_in_a_table_read_first"),
    pytest.param({_E: [{"pk": {}}], _H: [{"pk": _NUL_FALSE}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="empty_then_null_false_in_a_table_read_first"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"NULL": "true"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_null_as_a_string_read_first"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"NULL": "false"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_null_false_as_a_string"),
    pytest.param({_F: [{"a": _NUL_FALSE, "b": {"BOOL": "true"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_bool_as_a_string"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"L": [{"NULL": "true"}]}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_null_as_a_string_in_a_list"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, "x"]}, "SerializationException", None,
                 id="null_false_then_a_key_that_is_a_string"),
    pytest.param({_F: [{"pk": {"S": 5}, "x": {}}, {"pk": _NUL_FALSE}]},
                 "SerializationException", None, id="wrong_type_written_ahead_of_empty"),
    pytest.param({_E: [{"pk": {"S": 5}}], _H: [{"pk": _NUL_FALSE}, {"pk": {}}]},
                 "SerializationException", None,
                 id="wrong_type_written_ahead_of_null_false_in_a_table_read_first"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"NS": []}}, {"pk": {"S": "a", "N": "1"}}]},
                 "ValidationException", _EMPTY_NUMBER_SET,
                 id="null_false_pk_then_empty_set_x_then_two_types"),
    pytest.param({_F: [{"pk": {"NS": []}, "x": _NUL_FALSE}, {"pk": {"S": "a", "N": "1"}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="empty_set_pk_then_null_false_x_then_two_types"),
    pytest.param({_F: [{"pk": {"S": "a", "N": "1"}, "x": {"NS": []}}, {"pk": _NUL}]},
                 "ValidationException", _EMPTY_NUMBER_SET,
                 id="two_types_pk_then_empty_set_x_then_null"),
    pytest.param({_F: [{"pk": {"NS": []}, "x": {"S": "a", "N": "1"}}, {"pk": _NUL}]},
                 *_TWO_TYPES, id="empty_set_pk_then_two_types_x_then_null"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"NS": []}}, {"pk": {"B": "!!"}}]},
                 "SerializationException", None,
                 id="null_false_then_empty_set_then_a_binary_that_does_not_decode"),
    pytest.param({_F: [{"pk": _NUL}, {"pk": {"L": [{"NS": []}, {"S": 5}]}}]},
                 "SerializationException", None,
                 id="null_then_an_empty_set_beside_a_wrong_type_in_a_list"),
    pytest.param({_F: [{"pk": _NUL}, {"pk": {"M": {"a": {"NS": []}, "b": {"S": 5}}}}]},
                 "SerializationException", None,
                 id="null_then_an_empty_set_beside_a_wrong_type_in_a_map"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"SS": ["a", None]}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_a_null_string_set_member"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"NS": [None]}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_a_null_number_set_member"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"BS": [None]}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_a_null_binary_set_member"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"L": [{"SS": ["a", None]}]}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_a_null_set_member_in_a_list"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"M": {"a": {"NS": [None]}}}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_a_null_set_member_in_a_map"),
    pytest.param({_F: [{"pk": {"SS": ["a", None]}, "x": _NUL_FALSE}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_set_member_pk_then_null_false_x"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"SS": ["a", None]}}]}, "ValidationException",
                 _SS_NULL_MEMBER, id="null_false_pk_then_null_set_member_x"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"S": "a", "X": "1"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_pk_then_a_type_beside_an_unknown_member_x"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "sk": {"S": "a", "X": "1"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_pk_then_a_type_beside_an_unknown_member_sk"),
    pytest.param({_F: [{"pk": {"S": "a", "X": "1"}}, {"pk": _NUL_FALSE}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="a_type_beside_an_unknown_member_then_null_false"),
    pytest.param({_E: [{"pk": _NUL_FALSE}], _H: [{"pk": {"S": "a", "X": "1"}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_a_type_beside_an_unknown_member_in_a_table_read_first"),
    pytest.param({_F: [{"pk": _A}, {"pk": {"S": "a", "X": "1"}}, {"pk": _NUL}]},
                 "ValidationException", _DUPLICATES,
                 id="a_string_then_the_string_beside_an_unknown_member_then_null"),
    pytest.param({_F: [{"pk": {"NULL": False, "S": "a"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_beside_a_type"),
    pytest.param({_F: [{"pk": {"S": "a", "NULL": False}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="a_type_beside_null_false"),
    pytest.param({_F: [{"pk": {"NULL": False, "X": "1"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_beside_an_unknown_member"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"NULL": False, "S": "a"}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_pk_then_null_false_beside_a_type_x"),
    pytest.param({_E: [{"pk": _NUL_FALSE}], _H: [{"pk": {"NULL": False, "S": "a"}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_null_false_beside_a_type_in_a_table_read_first"),
    pytest.param({_F: [{"pk": _NUL}, {"pk": {"NULL": False, "S": "a"}}]},
                 "ValidationException", _NULL_NOT_TRUE, id="null_then_null_false_beside_a_type"),
    pytest.param({_E: [{"pk": _NUL_FALSE}], _H: [{"pk": {"L": [{"NULL": False, "S": "a"}]}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_null_false_beside_a_type_in_a_list_in_a_table_read_first"),
    pytest.param({_E: [{"pk": _NUL_FALSE}], _H: [{"pk": {"M": {"a": {"NULL": False, "S": "a"}}}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_then_null_false_beside_a_type_in_a_map_in_a_table_read_first"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"L": [{"NULL": False, "S": "a"}]}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_pk_then_null_false_beside_a_type_in_a_list_x"),
    pytest.param({_F: [{"pk": _NUL_FALSE, "x": {"M": {"a": {"NULL": False, "S": "a"}}}}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_pk_then_null_false_beside_a_type_in_a_map_x"),
    pytest.param({_F: [{"pk": {"L": [{"NULL": False, "S": "a"}]}}, {"pk": _NUL_FALSE}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_beside_a_type_in_a_list_then_null_false"),
    pytest.param({_F: [{"pk": {"L": [{"NULL": False, "S": "a"}]}}, {"pk": _NUL}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_beside_a_type_in_a_list_then_null"),
    pytest.param({_F: [{"pk": {"M": {"a": {"NULL": False, "S": "a"}}}}, {"pk": _NUL}]},
                 "ValidationException", _NULL_NOT_TRUE,
                 id="null_false_beside_a_type_in_a_map_then_null"),
    pytest.param({_F: [{"pk": _NUL}, {"pk": {"S": "a", "X": "1"}}]},
                 "ResourceNotFoundException", "Requested resource not found",
                 id="null_then_a_type_beside_an_unknown_member"),
    pytest.param({_F: [{"pk": _NUL}, {"pk": {"B": "_w=="}}]}, "ResourceNotFoundException",
                 "Requested resource not found", id="null_then_a_binary_of_the_second_reading"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"B": "_w=="}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_a_binary_of_the_second_reading"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"BOOL": "x"}}]}, "SerializationException",
                 None, id="null_false_then_bool_as_another_string"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"NULL": "x"}}]}, "SerializationException",
                 None, id="null_false_then_null_as_another_string"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"L": [{"BOOL": "x"}]}}]},
                 "SerializationException", None,
                 id="null_false_then_bool_as_another_string_in_a_list"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"BOOL": "on"}}]}, "SerializationException",
                 None, id="null_false_then_bool_as_on"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"BOOL": "TRUE"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_bool_as_true_in_capitals"),
    pytest.param({_F: [{"pk": _NUL_FALSE}, {"pk": {"BOOL": "1"}}]}, "ValidationException",
                 _NULL_NOT_TRUE, id="null_false_then_bool_as_one"),
]


class TestBatchGetItemNullKeyValue:
    """BatchGetItem refuses a key value of type NULL as it compares a table's
    keys: after a duplicate earlier in the list, and ahead of a malformed
    number or a set that is empty or holds a member twice in any key of the
    table, and of the table lookup. The check does not read a NULL inside an L
    or M key value."""

    @pytest.mark.parametrize(("keys", "exists", "code", "message", "ahead"), _NULL_KEY_ROWS)
    def test_null_key_value(
        self, dynamodb_client_no_validation, hash_range_table, keys, exists, code, message,
        ahead,
    ):
        table = hash_range_table if exists else f"{hash_range_table}-absent"
        request_items = {
            f"{hash_range_table}{suffix}": {"Keys": other} for suffix, other in ahead.items()
        }
        request_items[table] = {"Keys": keys}
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.batch_get_item(RequestItems=request_items)
        response = exc_info.value.response
        assert (
            response["ResponseMetadata"]["HTTPStatusCode"],
            response["Error"]["Code"],
            response["Error"]["Message"],
        ) == (400, code, message)

    @pytest.mark.parametrize(("tables", "code", "message"), _NULL_FALSE_BESIDE_UNREADABLE_ROWS)
    def test_null_false_beside_a_value_of_no_one_type(
        self, dynamodb_client_no_validation, tables, code, message
    ):
        body = {"RequestItems": {name: {"Keys": keys} for name, keys in tables.items()}}
        status, payload = client_post(dynamodb_client_no_validation, "BatchGetItem", body)
        answer = payload.get("__type", "").rsplit("#", 1)[-1]
        assert (status, answer) == (400, code), payload
        if message is not None:
            assert payload.get("message", payload.get("Message")) == message, payload
