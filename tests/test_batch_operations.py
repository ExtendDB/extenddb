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

from conftest import wait_for_active, scoped_table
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


# ── BatchGetItem: a key value of type NULL ────────────────────────────
_NULL_AV = "The supplied Item contains a null AttributeValue"
_DUPLICATES = "Provided list of item keys contains duplicates"
_NOT_A_NUMBER = "The parameter cannot be converted to a numeric value: abc"
_NULL_NOT_TRUE = (
    "One or more parameter values were invalid: "
    "Null attribute value types must have the value of true"
)
_EMPTY_VALUE = (
    "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
)
_TWO_TYPES = (
    "Supplied AttributeValue has more than one datatypes set, "
    "must contain exactly one of the supported datatypes"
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
    pytest.param([{"pk": _ABC}], False, "ValidationException", _NOT_A_NUMBER,
                 {}, id="number_alone"),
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
# one of these values too. Beside a NULL or BOOL given as a
# string (#984), and ahead of a key that is a JSON null, {"NULL": false} gets
# its own text too. A key that is a string, and a value of the wrong JSON
# type, are refused while the body is read. Each body is posted as written,
# since boto3 cannot send these values. A None message is not compared
# (#1012). Measured in us-east-1 on 2026-12-15, and the rows with a set on
# 2026-12-17, each body twice with the same answer both times.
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
                 "ValidationException", _TWO_TYPES, id="empty_set_pk_then_two_types_x_then_null"),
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
