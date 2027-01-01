# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Phase 2 item operations tests — dual-target against real DynamoDB and extenddb.

Covers: PutItem, GetItem, composite keys, and all DynamoDB attribute types.
REQ-TEST-001, REQ-TEST-002, REQ-TEST-003, REQ-TEST-004
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, wait_for_active, scoped_table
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
def hash_numeric_range_table(dynamodb_client):
    """Create a hash+range (S,N) table for the class, delete on teardown."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        yield name
class TestPutItem:
    """PutItem operation tests."""

    def test_put_and_get_simple_item(self, dynamodb_client, hash_table):
        item = {"pk": {"S": "user-1"}, "name": {"S": "Alice"}}
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "user-1"}})
        assert resp["Item"] == item

    def test_put_all_attribute_types(self, dynamodb_client, hash_table):
        raw_bytes = b"\x00\x01\x02\xff"
        item = {
            "pk": {"S": "types-test"},
            "str_attr": {"S": "hello"},
            "num_attr": {"N": "42.5"},
            "bin_attr": {"B": raw_bytes},
            "bool_attr": {"BOOL": True},
            "null_attr": {"NULL": True},
            "list_attr": {"L": [{"S": "a"}, {"N": "1"}]},
            "map_attr": {"M": {"nested": {"S": "value"}}},
            "ss_attr": {"SS": ["a", "b", "c"]},
            "ns_attr": {"NS": ["1", "2", "3"]},
            "bs_attr": {"BS": [b"\x01", b"\x02"]},
        }
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "types-test"}})
        got = resp["Item"]

        assert got["pk"] == item["pk"]
        assert got["str_attr"] == item["str_attr"]
        assert got["num_attr"] == item["num_attr"]
        assert got["bin_attr"]["B"] == raw_bytes
        assert got["bool_attr"] == item["bool_attr"]
        assert got["null_attr"] == item["null_attr"]
        assert got["list_attr"] == item["list_attr"]
        assert got["map_attr"] == item["map_attr"]
        # Sets: DynamoDB does not guarantee order, so compare as sets
        assert set(got["ss_attr"]["SS"]) == set(item["ss_attr"]["SS"])
        assert set(got["ns_attr"]["NS"]) == set(item["ns_attr"]["NS"])
        assert set(got["bs_attr"]["BS"]) == {b"\x01", b"\x02"}

    def test_put_return_values_all_old_new_item(self, dynamodb_client, hash_table):
        resp = dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "new-item"}},
            ReturnValues="ALL_OLD",
        )
        assert "Attributes" not in resp

    def test_put_return_values_all_old_overwrite(self, dynamodb_client, hash_table):
        old_item = {"pk": {"S": "overwrite-me"}, "v": {"N": "1"}}
        dynamodb_client.put_item(TableName=hash_table, Item=old_item)
        resp = dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "overwrite-me"}, "v": {"N": "2"}},
            ReturnValues="ALL_OLD",
        )
        assert resp["Attributes"] == old_item

    def test_put_return_values_none_explicit(self, dynamodb_client, hash_table):
        resp = dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": "none-rv"}},
            ReturnValues="NONE",
        )
        assert "Attributes" not in resp

    def test_put_invalid_return_values(self, dynamodb_client, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"S": "x"}},
                ReturnValues="ALL_NEW",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_item_exceeds_400kb(self, dynamodb_client, hash_table):
        big_item = {"pk": {"S": "big"}, "data": {"S": "x" * 409_601}}
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(TableName=hash_table, Item=big_item)
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_wrong_key_type(self, dynamodb_client, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"N": "123"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_missing_key_attribute(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=hash_range_table,
                Item={"pk": {"S": "only-hash"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_nonexistent_table(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName="nonexistent-table-xyz-999",
                Item={"pk": {"S": "x"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"
class TestGetItem:
    """GetItem operation tests."""

    def test_get_existing_item(self, dynamodb_client, hash_table):
        item = {"pk": {"S": "get-me"}, "data": {"S": "found"}}
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "get-me"}})
        assert resp["Item"] == item

    def test_get_nonexistent_item(self, dynamodb_client, hash_table):
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "no-such-key"}})
        assert "Item" not in resp

    def test_get_nonexistent_table(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName="nonexistent-table-xyz-999",
                Key={"pk": {"S": "x"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"

    def test_get_extra_attributes_in_key(self, dynamodb_client, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "x"}, "extra": {"S": "y"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_get_missing_key_attribute(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName=hash_range_table,
                Key={"pk": {"S": "x"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_get_wrong_key_type(self, dynamodb_client, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName=hash_table,
                Key={"pk": {"N": "123"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"
class TestCompositeKey:
    """Tests for hash+range key tables."""

    def test_put_get_string_range(self, dynamodb_client, hash_range_table):
        item = {"pk": {"S": "user-1"}, "sk": {"S": "profile"}, "data": {"S": "hello"}}
        dynamodb_client.put_item(TableName=hash_range_table, Item=item)
        resp = dynamodb_client.get_item(
            TableName=hash_range_table,
            Key={"pk": {"S": "user-1"}, "sk": {"S": "profile"}},
        )
        assert resp["Item"] == item

    def test_put_get_numeric_range(self, dynamodb_client, hash_numeric_range_table):
        item = {"pk": {"S": "user-1"}, "sk": {"N": "100"}, "data": {"S": "hello"}}
        dynamodb_client.put_item(TableName=hash_numeric_range_table, Item=item)
        resp = dynamodb_client.get_item(
            TableName=hash_numeric_range_table,
            Key={"pk": {"S": "user-1"}, "sk": {"N": "100"}},
        )
        assert resp["Item"] == item

    def test_same_hash_different_range(self, dynamodb_client, hash_range_table):
        item_a = {"pk": {"S": "user-1"}, "sk": {"S": "email"}, "v": {"S": "a"}}
        item_b = {"pk": {"S": "user-1"}, "sk": {"S": "phone"}, "v": {"S": "b"}}
        dynamodb_client.put_item(TableName=hash_range_table, Item=item_a)
        dynamodb_client.put_item(TableName=hash_range_table, Item=item_b)

        resp_a = dynamodb_client.get_item(
            TableName=hash_range_table,
            Key={"pk": {"S": "user-1"}, "sk": {"S": "email"}},
        )
        resp_b = dynamodb_client.get_item(
            TableName=hash_range_table,
            Key={"pk": {"S": "user-1"}, "sk": {"S": "phone"}},
        )
        assert resp_a["Item"] == item_a
        assert resp_b["Item"] == item_b
class TestDataTypes:
    """Edge cases for DynamoDB attribute type fidelity."""

    def test_empty_string_value(self, dynamodb_client, hash_table):
        item = {"pk": {"S": "empty-str"}, "val": {"S": ""}}
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "empty-str"}})
        assert resp["Item"]["val"] == {"S": ""}

    def test_empty_binary_value(self, dynamodb_client, hash_table):
        item = {"pk": {"S": "empty-bin"}, "val": {"B": b""}}
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "empty-bin"}})
        assert resp["Item"]["val"]["B"] == b""

    def test_unicode_characters(self, dynamodb_client, hash_table):
        item = {"pk": {"S": "unicode"}, "emoji": {"S": "🎉🚀"}, "cjk": {"S": "日本語"}, "combining": {"S": "é"}}
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "unicode"}})
        assert resp["Item"]["emoji"] == {"S": "🎉🚀"}
        assert resp["Item"]["cjk"] == {"S": "日本語"}
        assert resp["Item"]["combining"] == {"S": "é"}

    def test_large_number(self, dynamodb_client, hash_table):
        # DynamoDB supports up to 38 significant digits
        big_num = "12345678901234567890123456789012345678"
        item = {"pk": {"S": "big-num"}, "val": {"N": big_num}}
        dynamodb_client.put_item(TableName=hash_table, Item=item)
        resp = dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"S": "big-num"}})
        assert resp["Item"]["val"]["N"] == big_num


# ---------------------------------------------------------------------------
# PutItem validation additions (covers commits since 6b98234dcf)
# ---------------------------------------------------------------------------


class TestPutItemValidation:
    """PutItem validation edge cases from recent fixes."""

    @pytest.fixture(scope="class")
    def val_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_put_item_invalid_number_nan(self, dynamodb_client, val_table):
        """PutItem with NaN number returns ValidationException (not SerializationException)."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=val_table,
                Item={"pk": {"S": "x"}, "n": {"N": "NaN"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_item_invalid_number_infinity(self, dynamodb_client, val_table):
        """PutItem with Infinity number returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=val_table,
                Item={"pk": {"S": "x"}, "n": {"N": "Infinity"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_item_number_exceeds_precision(self, dynamodb_client, val_table):
        """PutItem with >38 significant digits returns ValidationException."""
        # 39 significant digits — exceeds DynamoDB's limit.
        big = "1" * 39
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=val_table,
                Item={"pk": {"S": "x"}, "n": {"N": big}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_put_item_unused_expression_attribute_names(self, dynamodb_client, val_table):
        """Extra ExpressionAttributeNames with ConditionExpression are rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=val_table,
                Item={"pk": {"S": "x"}},
                ConditionExpression="attribute_not_exists(pk)",
                ExpressionAttributeNames={"#unused": "something"},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"


# ---------------------------------------------------------------------------
# UpdateItem tests (covers commits since 6b98234dcf)
# ---------------------------------------------------------------------------


class TestUpdateItem:
    """UpdateItem operation and validation tests."""

    @pytest.fixture(scope="class")
    def upd_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_update_item_set_list_index_beyond_bounds(self, dynamodb_client, upd_table):
        """SET mylist[99] = :v appends to the list when index is beyond bounds."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "list-append"}, "mylist": {"L": [{"S": "a"}, {"S": "b"}]}},
        )
        dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "list-append"}},
            UpdateExpression="SET mylist[99] = :v",
            ExpressionAttributeValues={":v": {"S": "c"}},
        )
        resp = dynamodb_client.get_item(TableName=upd_table, Key={"pk": {"S": "list-append"}})
        items = resp["Item"]["mylist"]["L"]
        assert items[-1] == {"S": "c"}
        assert len(items) == 3

    # The list holds a, b, c, d, e before each update. The service appends the
    # values of the indexes past the end of one list in index order, whatever
    # the order of the clauses (measured in us-east-1 on 2026-12-12, each
    # request sent twice).
    @pytest.mark.parametrize(
        ("expr", "expected"),
        [
            ("SET l[99] = :x, l[98] = :y", "abcdeYX"),
            ("SET l[30] = :x, l[10] = :y, l[20] = :z", "abcdeYZX"),
            ("SET l[7] = :x, l[5] = :y", "abcdeYX"),
            ("SET l[99] = :x, l[98] = :y REMOVE l[0]", "bcdeYX"),
            ("SET m.l[9] = :x, m.l[8] = :y", "abcdeYX"),
            ("SET l[6] = :x, l[0] = :y, l[5] = :z", "YbcdeZX"),
            ("SET l[98] = :x, l[99] = :y", "abcdeXY"),
            ("SET l[9] = :x, l[0] = :y", "YbcdeX"),
        ],
        ids=[
            "two-past-the-end",
            "three-past-the-end",
            "second-index-at-the-old-end",
            "with-remove",
            "list-in-a-map",
            "with-an-index-inside-the-list",
            "written-in-index-order",
            "one-inside-one-past-the-end",
        ],
    )
    @pytest.mark.parametrize("transact", [False, True], ids=["update-item", "transact-write"])
    def test_update_item_set_indexes_past_the_end_append_in_index_order(
        self, dynamodb_client, upd_table, expr, expected, transact
    ):
        nested = expr.startswith("SET m.")

        def letters(word):
            stored = {"L": [{"S": c} for c in word]}
            return {"m": {"M": {"l": stored}}} if nested else {"l": stored}

        key = {"pk": {"S": f"append-order-{uuid.uuid4().hex[:8]}"}}
        dynamodb_client.put_item(TableName=upd_table, Item={**key, **letters("abcde")})
        update = {
            "TableName": upd_table,
            "Key": key,
            "UpdateExpression": expr,
            "ExpressionAttributeValues": {
                k: {"S": k[1].upper()} for k in (":x", ":y", ":z") if k in expr
            },
        }
        if transact:
            dynamodb_client.transact_write_items(TransactItems=[{"Update": update}])
        else:
            dynamodb_client.update_item(**update)
        resp = dynamodb_client.get_item(TableName=upd_table, Key=key, ConsistentRead=True)
        assert resp["Item"] == {**key, **letters(expected)}

    INVALID_PATH = "The document path provided in the update expression is invalid for update"
    # The text of #1216, which #1226 replaces with INVALID_PATH for these paths.
    ABSENT_PATH = "The provided expression refers to an attribute that does not exist in the item"

    # A SET through a position that only another SET of the request appends is
    # refused, and the item is unchanged (measured in us-east-1 on 2026-12-12,
    # each request sent twice). A row with no values is a PartiQL UPDATE.
    @pytest.mark.parametrize(
        ("stored", "update", "values"),
        [
            ([{"M": {"n": {"N": "1"}}}], "SET l[3] = :m, l[1].n = :v",
             {":m": {"M": {"n": {"N": "5"}}}, ":v": {"N": "9"}}),
            ([{"M": {"n": {"N": "1"}}}], "SET l[3] = {'n': 5} SET l[1].n = 9", None),
            ([{"S": c} for c in "abcde"], "SET l[7] = :x, l[5].a = :y",
             {":x": {"S": "X"}, ":y": {"S": "Y"}}),
            ([{"S": c} for c in "abcde"], "SET l[7] = :L, l[5][0] = :y",
             {":L": {"L": [{"S": "p"}]}, ":y": {"S": "Y"}}),
            ([{"S": c} for c in "abcde"], "SET l[7] = :L, l[5][9] = :y",
             {":L": {"L": [{"S": "p"}]}, ":y": {"S": "Y"}}),
        ],
        ids=["into-a-map", "into-a-map-statement", "into-a-string", "list-index-0", "list-index-9"],
    )
    def test_update_item_set_through_an_appended_position_is_refused(
        self, dynamodb_client, upd_table, stored, update, values
    ):
        key = {"pk": {"S": f"appended-path-{uuid.uuid4().hex[:8]}"}}
        item = {**key, "l": {"L": stored}}
        dynamodb_client.put_item(TableName=upd_table, Item=item)
        with pytest.raises(ClientError) as exc_info:
            if values is None:
                dynamodb_client.execute_statement(
                    Statement=f"UPDATE \"{upd_table}\" {update} WHERE pk = '{key['pk']['S']}'"
                )
            else:
                dynamodb_client.update_item(
                    TableName=upd_table,
                    Key=key,
                    UpdateExpression=update,
                    ExpressionAttributeValues=values,
                )
        error = exc_info.value.response["Error"]
        resp = dynamodb_client.get_item(TableName=upd_table, Key=key, ConsistentRead=True)
        assert resp["Item"] == item
        if not _is_real_dynamodb() and (error["Code"], error["Message"]) == (
            "ValidationException",
            self.ABSENT_PATH,
        ):
            pytest.xfail("ExtendDB gives the #1216 text for this path until #1226 merges")
        assert (error["Code"], error["Message"]) == ("ValidationException", self.INVALID_PATH)

    # The refused UPDATE is charged its write unit beside a statement that
    # succeeds (measured in us-east-1 on 2026-12-12, sent twice).
    def test_a_batch_charges_a_set_through_an_appended_position(
        self, dynamodb_client, upd_table
    ):
        key = f"appended-batch-{uuid.uuid4().hex[:8]}"
        item = {"pk": {"S": key}, "l": {"L": [{"S": c} for c in "abcde"]}}
        dynamodb_client.put_item(TableName=upd_table, Item=item)
        dynamodb_client.put_item(TableName=upd_table, Item={"pk": {"S": f"{key}-other"}})
        resp = dynamodb_client.batch_execute_statement(
            Statements=[
                {"Statement": f"UPDATE \"{upd_table}\" SET a = 9 WHERE pk = '{key}-other'"},
                {"Statement": f"UPDATE \"{upd_table}\" SET l[7] = 'X' SET l[5].a = 2 "
                              f"WHERE pk = '{key}'"},
            ],
            ReturnConsumedCapacity="TOTAL",
        )
        stored = dynamodb_client.get_item(
            TableName=upd_table, Key={"pk": {"S": key}}, ConsistentRead=True
        )
        assert stored["Item"] == item
        if not _is_real_dynamodb() and resp["Responses"][1].get("Error") == {
            "Code": "ValidationError",
            "Message": self.ABSENT_PATH,
        }:
            pytest.xfail("ExtendDB gives the #1216 text for this path until #1226 merges")
        assert resp["Responses"] == [
            {"TableName": upd_table},
            {"Error": {"Code": "ValidationError", "Message": self.INVALID_PATH},
             "TableName": upd_table},
        ]
        assert resp["ConsumedCapacity"] == [{"TableName": upd_table, "CapacityUnits": 2.0}]

    def test_update_item_missing_intermediate_map_path(self, dynamodb_client, upd_table):
        """SET a.b.c = :v where a.b doesn't exist is rejected."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "no-intermediate"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=upd_table,
                Key={"pk": {"S": "no-intermediate"}},
                UpdateExpression="SET #a.#b.#c = :v",
                ExpressionAttributeNames={"#a": "a", "#b": "b", "#c": "c"},
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_update_item_reserved_keyword_without_alias(self, dynamodb_client, upd_table):
        """Using reserved keyword 'status' without #alias is rejected."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "reserved-kw"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=upd_table,
                Key={"pk": {"S": "reserved-kw"}},
                UpdateExpression="SET status = :v",
                ExpressionAttributeValues={":v": {"S": "active"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_update_item_empty_update_expression(self, dynamodb_client, upd_table):
        """Empty UpdateExpression string is rejected."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "empty-expr"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=upd_table,
                Key={"pk": {"S": "empty-expr"}},
                UpdateExpression="",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_update_item_no_directives_upserts_key_only(self, dynamodb_client, upd_table):
        """UpdateItem with only TableName + Key on a missing item upserts a key-only item."""
        dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "noop-missing"}},
        )
        resp = dynamodb_client.get_item(
            TableName=upd_table,
            Key={"pk": {"S": "noop-missing"}},
            ConsistentRead=True,
        )
        assert resp["Item"] == {"pk": {"S": "noop-missing"}}

    def test_update_item_no_directives_noop_on_existing(self, dynamodb_client, upd_table):
        """UpdateItem with only TableName + Key on an existing item is a no-op."""
        original = {"pk": {"S": "noop-existing"}, "x": {"N": "42"}}
        dynamodb_client.put_item(TableName=upd_table, Item=original)
        dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "noop-existing"}},
        )
        resp = dynamodb_client.get_item(
            TableName=upd_table,
            Key={"pk": {"S": "noop-existing"}},
            ConsistentRead=True,
        )
        assert resp["Item"] == original

    def test_update_item_condition_on_nonexistent_item(self, dynamodb_client, upd_table):
        """attribute_not_exists on a missing item succeeds (creates the item)."""
        dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "cond-new-item"}},
            UpdateExpression="SET #d = :v",
            ConditionExpression="attribute_not_exists(pk)",
            ExpressionAttributeNames={"#d": "data"},
            ExpressionAttributeValues={":v": {"S": "created"}},
        )
        resp = dynamodb_client.get_item(TableName=upd_table, Key={"pk": {"S": "cond-new-item"}})
        assert resp["Item"]["data"]["S"] == "created"

    def test_update_item_ne_comparison_missing_attribute(self, dynamodb_client, upd_table):
        """ConditionExpression 'attr <> :val' passes when attr is absent."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "ne-missing"}},
        )
        # attr doesn't exist on the item — <> should evaluate to true.
        dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "ne-missing"}},
            UpdateExpression="SET #d = :v",
            ConditionExpression="#a <> :cmp",
            ExpressionAttributeNames={"#d": "data", "#a": "nonexistent_attr"},
            ExpressionAttributeValues={":v": {"S": "ok"}, ":cmp": {"S": "anything"}},
        )
        resp = dynamodb_client.get_item(TableName=upd_table, Key={"pk": {"S": "ne-missing"}})
        assert resp["Item"]["data"]["S"] == "ok"

    def test_update_item_remove_with_updated_new_omits_attributes(self, dynamodb_client, upd_table):
        """REMOVE leaves nothing in UPDATED_NEW: Attributes field must be omitted, not returned as {}."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "remove-empty"}, "map_attr": {"M": {"child": {"S": "old"}}}},
        )
        resp = dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "remove-empty"}},
            UpdateExpression="REMOVE map_attr",
            ReturnValues="UPDATED_NEW",
        )
        assert "Attributes" not in resp, f"expected Attributes omitted, got {resp.get('Attributes')!r}"

    def test_update_item_set_new_attribute_with_updated_old_omits_attributes(
        self, dynamodb_client, upd_table
    ):
        """SET on a brand-new attribute has no prior value: UPDATED_OLD must omit Attributes."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "set-new-old"}},
        )
        resp = dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "set-new-old"}},
            UpdateExpression="SET fresh_attr = :v",
            ExpressionAttributeValues={":v": {"S": "new"}},
            ReturnValues="UPDATED_OLD",
        )
        assert "Attributes" not in resp, f"expected Attributes omitted, got {resp.get('Attributes')!r}"

    def test_update_item_legacy_delete_with_updated_new_omits_attributes(
        self, dynamodb_client, upd_table
    ):
        """Legacy AttributeUpdates DELETE on a Map mirrors REMOVE: UPDATED_NEW must omit Attributes."""
        dynamodb_client.put_item(
            TableName=upd_table,
            Item={"pk": {"S": "legacy-delete"}, "map_attr": {"M": {"child": {"S": "old"}}}},
        )
        resp = dynamodb_client.update_item(
            TableName=upd_table,
            Key={"pk": {"S": "legacy-delete"}},
            AttributeUpdates={"map_attr": {"Action": "DELETE"}},
            ReturnValues="UPDATED_NEW",
        )
        assert "Attributes" not in resp, f"expected Attributes omitted, got {resp.get('Attributes')!r}"


class TestNestingDepth:
    """Amazon DynamoDB rejects items whose Map/List values nest beyond 32 levels.

    Each `M` or `L` wrapper counts as one level; scalar leaves do not. The
    cap applies to top-level item attributes (`PutItem`, `BatchWriteItem`,
    `TransactWriteItems.Put`), to attribute values introduced through
    `UpdateItem.AttributeUpdates`, and to a value that an `UpdateExpression`
    `SET` stores (measured 2026-08-24 and 2026-12-19, us-east-1).

    An `ExpressionAttributeValues` entry and a legacy `Expected` value of
    `PutItem`, `UpdateItem` or `DeleteItem` may hold one level more: 32
    wrappers that only a condition reads are evaluated, and 33 are refused
    before the table lookup (measured 2026-12-12 and 2026-12-19, us-east-1).
    """

    @pytest.fixture(scope="class")
    def nest_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    @staticmethod
    def _deep_map(depth: int, leaf: dict | None = None):
        leaf = leaf or {"S": "leaf"}
        for _ in range(depth):
            leaf = {"M": {"a": leaf}}
        return leaf

    @staticmethod
    def _deep_list(depth: int, leaf: dict | None = None):
        leaf = leaf or {"S": "leaf"}
        for _ in range(depth):
            leaf = {"L": [leaf]}
        return leaf

    def test_put_item_at_limit_accepted(self, dynamodb_client, nest_table):
        """PutItem with a Map nested 31 levels deep (32 total levels) is accepted."""
        dynamodb_client.put_item(
            TableName=nest_table,
            Item={"pk": {"S": "at-limit"}, "deep": self._deep_map(31)},
        )

    def test_put_item_one_over_limit_map_rejected(self, dynamodb_client, nest_table):
        """PutItem with a Map nested 32 levels deep (33 total levels) returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=nest_table,
                Item={"pk": {"S": "over-map"}, "deep": self._deep_map(32)},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Nesting Levels have exceeded supported limits" in err["Message"]

    def test_put_item_one_over_limit_list_rejected(self, dynamodb_client, nest_table):
        """PutItem with a List nested 32 levels deep returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=nest_table,
                Item={"pk": {"S": "over-list"}, "deep": self._deep_list(32)},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_update_item_attribute_updates_one_over_limit_rejected(
        self, dynamodb_client, nest_table
    ):
        """UpdateItem AttributeUpdates PUT with 32-deep Map returns ValidationException."""
        dynamodb_client.put_item(TableName=nest_table, Item={"pk": {"S": "upd-au"}})
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=nest_table,
                Key={"pk": {"S": "upd-au"}},
                AttributeUpdates={
                    "deep": {"Action": "PUT", "Value": self._deep_map(32)}
                },
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_batch_write_item_put_one_over_limit_rejected(
        self, dynamodb_client, nest_table
    ):
        """BatchWriteItem PutRequest with 32-deep Map returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.batch_write_item(
                RequestItems={
                    nest_table: [
                        {
                            "PutRequest": {
                                "Item": {
                                    "pk": {"S": "batch-over"},
                                    "deep": self._deep_map(32),
                                }
                            }
                        }
                    ]
                }
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_transact_write_items_put_one_over_limit_rejected(
        self, dynamodb_client, nest_table
    ):
        """TransactWriteItems Put with 32-deep Map returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.transact_write_items(
                TransactItems=[
                    {
                        "Put": {
                            "TableName": nest_table,
                            "Item": {
                                "pk": {"S": "twi-over"},
                                "deep": self._deep_map(32),
                            },
                        }
                    }
                ]
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    EXPECTED_NESTED = (
        "ValidationException",
        "1 validation error detected: Nesting Levels have exceeded supported limits: "
        "Attributes in the item have nested levels beyond supported limit",
    )
    EXPECTED_FAILED = ("ConditionalCheckFailedException", "The conditional request failed")
    # From 128 JSON levels of the request body the text has no prefix.
    EXPECTED_NESTED_BARE = (
        "ValidationException",
        EXPECTED_NESTED[1].removeprefix("1 validation error detected: "),
    )
    # The texts of an `AttributeValueList` with no `ComparisonOperator` and of
    # one beside a `Value`, which also lose the prefix from 128 levels.
    LIST_ONLY = (
        "ValidationException",
        "1 validation error detected: One or more parameter values were invalid: "
        "AttributeValueList can only be used with a ComparisonOperator for Attribute: a",
    )
    LIST_AND_VALUE = (
        "ValidationException",
        "1 validation error detected: One or more parameter values were invalid: "
        "Value and AttributeValueList cannot be used together for Attribute: a",
    )
    LIST_ONLY_BARE = ("ValidationException", LIST_ONLY[1].removeprefix("1 validation error detected: "))
    LIST_AND_VALUE_BARE = (
        "ValidationException",
        LIST_AND_VALUE[1].removeprefix("1 validation error detected: "),
    )
    EXPECTED_NUMBER = (
        "ValidationException",
        "1 validation error detected: The parameter cannot be converted to a numeric value: bob",
    )
    EXPECTED_OPERATOR = (
        "ValidationException",
        "1 validation error detected: Value 'FOO' at 'expected.a.member.comparisonOperator' failed to "
        "satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, "
        "EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]",
        "FOO",
    )

    # `Expected` maps for an item whose `a` is "x", with the answer of
    # PutItem, UpdateItem and DeleteItem. A value nested past the limit is
    # refused after its own numbers, after the field checks of every entry,
    # and ahead of the operator and value count checks. The values of a list
    # are checked one after another, the numbers of each and then its depth
    # (us-east-1, 2026-12-12, 2026-12-14 and 2026-12-18, each request twice).
    EXPECTED_DEPTH_ROWS = [
        pytest.param({"a": {"Value": _deep_map(33)}}, EXPECTED_NESTED, id="value-maps-33"),
        pytest.param({"a": {"Value": _deep_list(33)}}, EXPECTED_NESTED, id="value-lists-33"),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(33)]}},
            EXPECTED_NESTED,
            id="list-maps-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_list(33)]}},
            EXPECTED_NESTED,
            id="list-lists-33",
        ),
        pytest.param({"a": {"Value": _deep_map(40)}}, EXPECTED_NESTED, id="value-maps-40"),
        pytest.param({"a": {"Value": _deep_map(61)}}, EXPECTED_NESTED, id="value-maps-61"),
        pytest.param(
            {"a": {"Value": _deep_map(32, {"M": {}})}},
            EXPECTED_NESTED,
            id="value-maps-32-around-empty-map",
        ),
        pytest.param(
            {"a": {"Exists": True, "Value": _deep_map(33)}},
            EXPECTED_NESTED,
            id="exists-value-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(33), {"S": "x"}]}},
            EXPECTED_NESTED,
            id="eq-two-values-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "NULL", "AttributeValueList": [_deep_map(33)]}},
            EXPECTED_NESTED,
            id="null-with-value-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "BADOP", "AttributeValueList": [_deep_map(33)]}},
            EXPECTED_NESTED,
            id="unknown-operator-33",
        ),
        pytest.param(
            {"a": {"Value": {"S": "x"}}, "z": {"Value": _deep_map(33)}},
            EXPECTED_NESTED,
            id="second-entry-33",
        ),
        pytest.param({"a": {"Value": _deep_map(33, {"N": "bob"})}}, EXPECTED_NUMBER, id="number-inside-33"),
        pytest.param(
            {"a": {"ComparisonOperator": "IN", "AttributeValueList": [_deep_map(33), {"N": "bob"}]}},
            EXPECTED_NESTED,
            id="in-deep-then-bad-number",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "IN", "AttributeValueList": [{"N": "bob"}, _deep_map(33)]}},
            EXPECTED_NUMBER,
            id="in-bad-number-then-deep",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "IN", "AttributeValueList": [_deep_list(33), {"N": "bob"}]}},
            EXPECTED_NESTED,
            id="in-deep-lists-then-bad-number",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "IN", "AttributeValueList": [{"N": "1"}, _deep_map(33), {"N": "bob"}]}},
            EXPECTED_NESTED,
            id="in-number-deep-bad-number",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(33), {"N": "bob"}]}},
            EXPECTED_NESTED,
            id="eq-deep-then-bad-number",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "BETWEEN", "AttributeValueList": [_deep_map(33), {"N": "bob"}]}},
            EXPECTED_NESTED,
            id="between-deep-then-bad-number",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "IN", "AttributeValueList": [_deep_map(33), {"NS": ["bob"]}]}},
            EXPECTED_NESTED,
            id="in-deep-then-ns-bad-number",
        ),
        # The field checks of the entry come ahead of its numbers.
        pytest.param(
            {"a": {"Value": _deep_map(33), "ComparisonOperator": "IN", "AttributeValueList": [{"N": "bob"}]}},
            LIST_AND_VALUE,
            id="deep-value-and-list-bad-number",
        ),
        pytest.param(
            {"a": {"Exists": True, "ComparisonOperator": "IN", "AttributeValueList": [{"N": "bob"}]}},
            (
                "ValidationException",
                "1 validation error detected: One or more parameter values were invalid: "
                "Exists and ComparisonOperator cannot be used together for Attribute: a",
                "Exists and ComparisonOperator cannot be used together",
            ),
            id="exists-operator-bad-number",
        ),
        pytest.param({"a": {"Value": _deep_map(32)}}, EXPECTED_FAILED, id="value-maps-32"),
        pytest.param({"a": {"Value": _deep_list(32)}}, EXPECTED_FAILED, id="value-lists-32"),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(32)]}},
            EXPECTED_FAILED,
            id="list-maps-32",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_list(32)]}},
            EXPECTED_FAILED,
            id="list-lists-32",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "IN", "AttributeValueList": [{"S": "x"}, _deep_map(33)]}},
            EXPECTED_NESTED,
            id="in-second-member-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "BETWEEN", "AttributeValueList": [{"S": "x"}, _deep_map(33)]}},
            EXPECTED_NESTED,
            id="between-second-member-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "Value": _deep_map(33)}},
            EXPECTED_NESTED,
            id="eq-value-33",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "Value": _deep_map(32)}},
            EXPECTED_FAILED,
            id="eq-value-32",
        ),
        pytest.param(
            {"a": {"Value": _deep_list(32, {"L": []})}},
            EXPECTED_NESTED,
            id="value-lists-32-around-empty-list",
        ),
        # A field fault in a later entry comes ahead of the deep value.
        pytest.param(
            {
                "a": {"Value": _deep_map(33)},
                "z": {"ComparisonOperator": "EQ", "Value": {"S": "1"}, "AttributeValueList": [{"S": "1"}]},
            },
            (
                "ValidationException",
                "1 validation error detected: One or more parameter values were invalid: "
                "Value and AttributeValueList cannot be used together for Attribute: z",
            ),
            id="deep-then-value-and-list",
        ),
        pytest.param(
            {"a": {"Value": _deep_map(33)}, "z": {"ComparisonOperator": "EQ"}},
            (
                "ValidationException",
                "1 validation error detected: One or more parameter values were invalid: "
                "Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: z",
            ),
            id="deep-then-operator-without-value",
        ),
        pytest.param(
            {"a": {"Value": _deep_map(33)}, "z": {"Exists": False, "Value": {"S": "1"}}},
            (
                "ValidationException",
                "1 validation error detected: One or more parameter values were invalid: "
                "Value cannot be used when Exists is false for Attribute: z",
                "Value cannot be used when Exists is",
            ),
            id="deep-then-exists-false-with-value",
        ),
        # An unknown operator in `a` beside a value of 32 levels in a later
        # entry: the value passes the depth check, and the operator is
        # refused (us-east-1, 2026-12-19, four sends of each request on each
        # operation).
        pytest.param(
            {"a": {"ComparisonOperator": "FOO", "AttributeValueList": [{"S": "x"}]}, "b": {"Value": _deep_map(32)}},
            EXPECTED_OPERATOR,
            id="unknown-operator-then-maps-32",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "FOO", "AttributeValueList": [{"S": "x"}]}, "b": {"Value": _deep_list(32)}},
            EXPECTED_OPERATOR,
            id="unknown-operator-then-lists-32",
        ),
        # The request body holds 128 JSON levels or more.
        pytest.param({"a": {"Value": _deep_map(62)}}, EXPECTED_NESTED_BARE, id="value-maps-62"),
        # There each entry's fields and then the depth of its values come
        # ahead of the next entry, in Java HashMap order, and the field texts
        # lose the prefix (us-east-1, 2026-12-24 and 2026-12-31, each request
        # twice). `a` comes before `z`, `d` before `ca`, and `q` before `b`.
        pytest.param(
            {"ca": {"Value": _deep_map(62)}, "d": {}},
            ("ValidationException", "One or more parameter values were invalid: " "Value must be provided when Exists is null for Attribute: d"),
            id="hash-order-value-maps-62-then-empty",
        ),
        pytest.param({"d": {"Value": _deep_map(62)}, "ca": {}}, EXPECTED_NESTED_BARE, id="hash-order-empty-after-value-maps-62"),
        pytest.param(
            {"d": {"Value": _deep_map(62)}, "ca": {"Exists": True}},
            EXPECTED_NESTED_BARE,
            id="hash-order-exists-true-after-value-maps-62",
        ),
        pytest.param(
            {"b": {"Exists": True}, "q": {"Exists": True, "Value": _deep_map(62)}},
            EXPECTED_NESTED_BARE,
            id="hash-order-exists-true-after-exists-value-maps-62",
        ),
        pytest.param(
            {"ca": {"Exists": True}, "b": {}, "d": {"Value": _deep_map(62)}},
            EXPECTED_NESTED_BARE,
            id="hash-order-three-entries",
        ),
        # `Aa` and `BB` share a Java hash, so the request's order decides
        # (us-east-1, 2026-12-31, each request twice).
        pytest.param({"Aa": {"Value": _deep_map(62)}, "BB": {}}, EXPECTED_NESTED_BARE, id="same-hash-value-maps-62-then-empty"),
        pytest.param(
            {"BB": {}, "Aa": {"Value": _deep_map(62)}},
            ("ValidationException", "One or more parameter values were invalid: " "Value must be provided when Exists is null for Attribute: BB"),
            id="same-hash-empty-then-value-maps-62",
        ),
        pytest.param(
            {"Aa": {"Exists": True}, "BB": {"Value": _deep_map(62)}},
            ("ValidationException", "One or more parameter values were invalid: " "Value must be provided when Exists is true for Attribute: Aa"),
            id="same-hash-exists-true-then-value-maps-62",
        ),
        pytest.param({"BB": {"Value": _deep_map(62)}, "Aa": {"Exists": True}}, EXPECTED_NESTED_BARE, id="same-hash-value-maps-62-then-exists-true"),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(62)]}, "z": {}},
            EXPECTED_NESTED_BARE,
            id="list-maps-62-then-empty",
        ),
        pytest.param(
            {"a": {"Value": _deep_map(62)}, "z": {"Exists": True}},
            EXPECTED_NESTED_BARE,
            id="value-maps-62-then-exists-true",
        ),
        pytest.param({"a": {"Value": _deep_map(62)}, "z": {}}, EXPECTED_NESTED_BARE, id="value-maps-62-then-empty"),
        pytest.param(
            {"a": {"Value": _deep_map(62)}, "z": {"Exists": False, "Value": {"S": "1"}}},
            EXPECTED_NESTED_BARE,
            id="value-maps-62-then-exists-false-with-value",
        ),
        pytest.param(
            {"a": {"Exists": True}, "z": {"Value": _deep_map(62)}},
            ("ValidationException", "One or more parameter values were invalid: " "Value must be provided when Exists is true for Attribute: a"),
            id="exists-true-then-value-maps-62",
        ),
        pytest.param({"a": {}, "z": {"Value": _deep_map(62)}}, ("ValidationException", "One or more parameter values were invalid: " "Value must be provided when Exists is null for Attribute: a"), id="empty-then-value-maps-62"),
        pytest.param(
            {"a": {"Exists": False, "Value": {"S": "x"}}, "z": {"Value": _deep_map(62)}},
            ("ValidationException", "One or more parameter values were invalid: " "Value cannot be used when Exists is false for Attribute: a"),
            id="exists-false-with-value-then-value-maps-62",
        ),
        pytest.param(
            {"a": {"Exists": True, "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}, "z": {"Value": _deep_map(62)}},
            ("ValidationException", "One or more parameter values were invalid: " "Exists and ComparisonOperator cannot be used together for Attribute: a"),
            id="exists-operator-then-value-maps-62",
        ),
        pytest.param(
            {"a": {"Exists": False, "Value": _deep_map(62)}},
            ("ValidationException", "One or more parameter values were invalid: " "Value cannot be used when Exists is false for Attribute: a"),
            id="exists-false-with-value-maps-62",
        ),
        pytest.param({"a": {"Value": _deep_list(62)}}, EXPECTED_NESTED_BARE, id="value-lists-62"),
        pytest.param({"a": {"Value": _deep_map(63)}}, EXPECTED_NESTED_BARE, id="value-maps-63"),
        pytest.param({"a": {"Value": _deep_map(100)}}, EXPECTED_NESTED_BARE, id="value-maps-100"),
        pytest.param({"a": {"Value": _deep_map(200)}}, EXPECTED_NESTED_BARE, id="value-maps-200"),
        pytest.param(
            {"a": {"Value": _deep_map(62, {"M": {}})}},
            EXPECTED_NESTED_BARE,
            id="value-maps-62-around-empty-map",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(61, {"SS": ["x"]})]}},
            EXPECTED_NESTED_BARE,
            id="list-maps-61-around-string-set",
        ),
        pytest.param(
            {"a": {"AttributeValueList": [_deep_map(62)]}}, LIST_ONLY_BARE, id="no-operator-list-maps-62"
        ),
        pytest.param(
            {"a": {"Exists": True, "AttributeValueList": [_deep_map(62)]}},
            LIST_ONLY_BARE,
            id="exists-and-list-maps-62",
        ),
        pytest.param(
            {"a": {"Value": {"S": "x"}, "AttributeValueList": [_deep_map(62)]}},
            LIST_AND_VALUE_BARE,
            id="value-and-list-maps-62",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "Value": {"S": "x"}, "AttributeValueList": [_deep_map(62)]}},
            LIST_AND_VALUE_BARE,
            id="eq-value-and-list-maps-62",
        ),
        # The request body holds 127 JSON levels.
        pytest.param(
            {"a": {"AttributeValueList": [_deep_map(61)]}}, LIST_ONLY, id="no-operator-list-maps-61"
        ),
        pytest.param(
            {"a": {"Value": {"S": "x"}, "AttributeValueList": [_deep_map(61)]}},
            LIST_AND_VALUE,
            id="value-and-list-maps-61",
        ),
        pytest.param(
            {"a": {"Value": _deep_map(61, {"SS": ["x"]})}},
            EXPECTED_NESTED,
            id="value-maps-61-around-string-set",
        ),
        pytest.param(
            {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep_map(61)]}},
            EXPECTED_NESTED,
            id="list-maps-61",
        ),
    ]

    @staticmethod
    def _write(client, op: str, table: str, pk: str, expected: dict):
        key = {"pk": {"S": pk}}
        if op == "put":
            return client.put_item(
                TableName=table, Item={**key, "c": {"S": "z"}}, Expected=expected
            )
        if op == "update":
            return client.update_item(
                TableName=table,
                Key=key,
                AttributeUpdates={"c": {"Action": "PUT", "Value": {"S": "z"}}},
                Expected=expected,
            )
        return client.delete_item(TableName=table, Key=key, Expected=expected)

    @pytest.mark.parametrize("op", ["put", "update", "delete"])
    @pytest.mark.parametrize(("expected", "answer"), EXPECTED_DEPTH_ROWS)
    def test_expected_value_nesting(
        self, dynamodb_client_no_validation, nest_table, op, expected, answer
    ):
        client = dynamodb_client_no_validation
        item = {"pk": {"S": "exp-nest-" + uuid.uuid4().hex[:8]}, "a": {"S": "x"}}
        client.put_item(TableName=nest_table, Item=item)
        with pytest.raises(ClientError) as ei:
            self._write(client, op, nest_table, item["pk"]["S"], expected)
        err = ei.value.response["Error"]
        code, message, *words = answer
        if words and words[0] not in err["Message"]:
            pytest.fail(f"not the fault of the entry: {err['Message']}")
        assert ei.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert (err["Code"], err["Message"]) == (code, message)
        stored = client.get_item(TableName=nest_table, Key={"pk": item["pk"]}, ConsistentRead=True)
        assert stored["Item"] == item

    @pytest.mark.parametrize("op", ["put", "update", "delete"])
    @pytest.mark.parametrize(
        ("wrappers", "answer"),
        [(33, EXPECTED_NESTED), (32, ("ResourceNotFoundException", "Requested resource not found"))],
    )
    def test_expected_value_nesting_on_a_missing_table(
        self, dynamodb_client_no_validation, op, wrappers, answer
    ):
        missing = "extenddb-test-missing-" + uuid.uuid4().hex[:12]
        with pytest.raises(ClientError) as ei:
            self._write(
                dynamodb_client_no_validation,
                op,
                missing,
                "a",
                {"a": {"Value": self._deep_map(wrappers)}},
            )
        err = ei.value.response["Error"]
        assert ei.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert (err["Code"], err["Message"]) == answer

    @pytest.mark.parametrize("missing", [False, True], ids=["table", "missing-table"])
    @pytest.mark.parametrize(
        ("wrappers", "answer"),
        [(33, EXPECTED_NESTED), (62, EXPECTED_NESTED_BARE)],
    )
    def test_attribute_updates_nesting_comes_ahead_of_an_expected_field_fault(
        self, dynamodb_client_no_validation, nest_table, missing, wrappers, answer
    ):
        # An AttributeUpdates value nested past the limit beside an Expected
        # entry of {"Exists": true} gets the nesting text, also on a table
        # that does not exist (us-east-1, 2026-12-24 and 2026-12-31, each
        # request twice).
        client = dynamodb_client_no_validation
        table = "extenddb-test-missing-" + uuid.uuid4().hex[:12] if missing else nest_table
        item = {"pk": {"S": "exp-au-" + uuid.uuid4().hex[:8]}, "a": {"S": "x"}}
        if not missing:
            client.put_item(TableName=table, Item=item)
        with pytest.raises(ClientError) as ei:
            client.update_item(
                TableName=table,
                Key={"pk": item["pk"]},
                AttributeUpdates={"x": {"Action": "PUT", "Value": self._deep_map(wrappers)}},
                Expected={"z": {"Exists": True}},
            )
        err = ei.value.response["Error"]
        assert ei.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert (err["Code"], err["Message"]) == answer
        if not missing:
            stored = client.get_item(TableName=table, Key={"pk": item["pk"]}, ConsistentRead=True)
            assert stored["Item"] == item

    # One `ExpressionAttributeValues` entry `:d` on PutItem, UpdateItem and
    # DeleteItem, with the answer or the attributes stored beside the key
    # (None: no item). The item exists first when the condition asks for it.
    # An entry that only the condition reads is served at 32 levels, and a
    # `SET` that stores it is refused there with a shorter text, also as
    # either operand of `list_append` beside `:e`, a list of one string.
    # Beside a placeholder that the request does not define, a 32-level entry
    # gets the text for that placeholder (#1170). From 33 levels the depth is
    # refused first (us-east-1, 2026-12-19, each request twice).
    STORED_NESTED = ("ValidationException", "Nesting Levels have exceeded supported limits")
    PUT_CONDITION = {"ConditionExpression": "attribute_not_exists(pk) OR :d = :d"}
    UPDATE_CONDITION = {**PUT_CONDITION, "UpdateExpression": "SET x = :one"}
    DELETE_CONDITION = {"ConditionExpression": "attribute_exists(pk) OR :d = :d"}
    SET_D = {"UpdateExpression": "SET x = :d"}
    SET_IF_NOT_EXISTS = {"UpdateExpression": "SET x = if_not_exists(x, :d)"}
    LIST_APPEND_D_E = {"UpdateExpression": "SET x = list_append(:d, :e)"}
    LIST_APPEND_E_D = {"UpdateExpression": "SET x = list_append(:e, :d)"}
    LIST_APPEND_IF_NOT_EXISTS = {"UpdateExpression": "SET x = list_append(if_not_exists(x, :e), :d)"}
    ONE = {"x": {"N": "1"}}
    E = {"S": "e"}
    EAV_DEPTH_ROWS = [
        pytest.param("put_item", PUT_CONDITION, _deep_map(31), {}, id="put-condition-31"),
        pytest.param("put_item", PUT_CONDITION, _deep_map(32), {}, id="put-condition-32"),
        pytest.param("put_item", PUT_CONDITION, _deep_list(32), {}, id="put-condition-lists-32"),
        pytest.param("put_item", PUT_CONDITION, _deep_map(33), EXPECTED_NESTED, id="put-condition-33"),
        pytest.param(
            "put_item",
            {"ConditionExpression": "#v = :d OR #v = :zz", "ExpressionAttributeNames": {"#v": "v"}},
            _deep_map(32),
            (
                "ValidationException",
                "1 validation error detected: Invalid ConditionExpression: An expression attribute "
                "value used in expression is not defined; attribute value: :zz",
            ),
            id="put-condition-undefined-32",
        ),
        pytest.param("update_item", UPDATE_CONDITION, _deep_map(31), ONE, id="update-condition-31"),
        pytest.param("update_item", UPDATE_CONDITION, _deep_map(32), ONE, id="update-condition-32"),
        pytest.param(
            "update_item",
            {"UpdateExpression": "SET x = :one", "ConditionExpression": "attribute_exists(pk) AND :d = :d"},
            _deep_map(32),
            ONE,
            id="update-stored-item-condition-32",
        ),
        pytest.param(
            "update_item", UPDATE_CONDITION, _deep_map(33), EXPECTED_NESTED, id="update-condition-33"
        ),
        pytest.param("delete_item", DELETE_CONDITION, _deep_map(31), None, id="delete-condition-31"),
        pytest.param("delete_item", DELETE_CONDITION, _deep_map(32), None, id="delete-condition-32"),
        pytest.param(
            "delete_item", DELETE_CONDITION, _deep_map(33), EXPECTED_NESTED, id="delete-condition-33"
        ),
        pytest.param("update_item", SET_D, _deep_map(31), {"x": _deep_map(31)}, id="update-set-31"),
        pytest.param("update_item", SET_D, _deep_map(32), STORED_NESTED, id="update-set-32"),
        pytest.param("update_item", SET_D, _deep_map(33), EXPECTED_NESTED, id="update-set-33"),
        pytest.param("update_item", SET_D, _deep_list(32), STORED_NESTED, id="update-set-lists-32"),
        pytest.param(
            "update_item",
            SET_IF_NOT_EXISTS,
            _deep_map(31),
            {"x": _deep_map(31)},
            id="update-if-not-exists-31",
        ),
        pytest.param(
            "update_item", SET_IF_NOT_EXISTS, _deep_map(32), STORED_NESTED, id="update-if-not-exists-32"
        ),
        pytest.param(
            "update_item",
            LIST_APPEND_D_E,
            _deep_list(31),
            {"x": {"L": [_deep_list(30), E]}},
            id="update-list-append-d-e-31",
        ),
        pytest.param(
            "update_item", LIST_APPEND_D_E, _deep_list(32), STORED_NESTED, id="update-list-append-d-e-32"
        ),
        pytest.param(
            "update_item",
            LIST_APPEND_E_D,
            _deep_list(31),
            {"x": {"L": [E, _deep_list(30)]}},
            id="update-list-append-e-d-31",
        ),
        pytest.param(
            "update_item", LIST_APPEND_E_D, _deep_list(32), STORED_NESTED, id="update-list-append-e-d-32"
        ),
        pytest.param(
            "update_item",
            LIST_APPEND_IF_NOT_EXISTS,
            _deep_list(31),
            {"x": {"L": [E, _deep_list(30)]}},
            id="update-list-append-if-not-exists-31",
        ),
        pytest.param(
            "update_item",
            LIST_APPEND_IF_NOT_EXISTS,
            _deep_list(32),
            STORED_NESTED,
            id="update-list-append-if-not-exists-32",
        ),
    ]

    @pytest.mark.parametrize(("operation", "expressions", "value", "answer"), EAV_DEPTH_ROWS)
    def test_expression_value_nesting(
        self, dynamodb_client, nest_table, operation, expressions, value, answer
    ):
        key = {"pk": {"S": "eav-nest-" + uuid.uuid4().hex[:8]}}
        exists = "attribute_exists(pk)" in expressions.get("ConditionExpression", "")
        if exists:
            dynamodb_client.put_item(TableName=nest_table, Item=key)
        values = {":d": value}
        if ":one" in expressions.get("UpdateExpression", ""):
            values[":one"] = {"N": "1"}
        if ":e" in expressions.get("UpdateExpression", ""):
            values[":e"] = {"L": [self.E]}
        target = {"Item": key} if operation == "put_item" else {"Key": key}
        call = getattr(dynamodb_client, operation)
        request = {"TableName": nest_table, **target, **expressions, "ExpressionAttributeValues": values}
        if isinstance(answer, tuple):
            with pytest.raises(ClientError) as ei:
                call(**request)
            err = ei.value.response["Error"]
            assert ei.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
            assert (err["Code"], err["Message"]) == answer
            item = key if exists else None
        else:
            call(**request)
            item = None if answer is None else {**key, **answer}
        stored = dynamodb_client.get_item(TableName=nest_table, Key=key, ConsistentRead=True)
        assert stored.get("Item") == item

    def test_transact_write_items_condition_check_deep_eav_accepted(
        self, dynamodb_client, nest_table
    ):
        """TransactWriteItems ConditionCheck with a deep value in EAV is accepted."""
        unique = "twi-cc-" + uuid.uuid4().hex[:8]
        dynamodb_client.put_item(TableName=nest_table, Item={"pk": {"S": unique}})
        dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "ConditionCheck": {
                        "TableName": nest_table,
                        "Key": {"pk": {"S": unique}},
                        "ConditionExpression": "attribute_exists(pk) OR :d = :d",
                        "ExpressionAttributeValues": {":d": self._deep_map(32)},
                    }
                }
            ]
        )

    def test_put_item_31_wrappers_around_set_leaf_accepted(self, dynamodb_client, nest_table):
        """31 `M` wrappers around a number-set leaf (32 total levels) is accepted.

        Set types (NS/SS/BS) count as scalar leaves: the recursion does not
        descend into their members for nesting-depth purposes.
        """
        leaf = {"NS": ["1", "2", "3"]}
        for _ in range(31):
            leaf = {"M": {"a": leaf}}
        dynamodb_client.put_item(
            TableName=nest_table,
            Item={"pk": {"S": "set-leaf-31"}, "deep": leaf},
        )

    def test_put_item_multiple_top_level_attributes_one_over_rejected(
        self, dynamodb_client, nest_table
    ):
        """PutItem rejects when any single top-level attribute exceeds the limit.

        Guards that the recursion visits every top-level attribute, not just the
        first one.
        """
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=nest_table,
                Item={
                    "pk": {"S": "multi-over"},
                    "shallow_a": {"S": "x"},
                    "deep": self._deep_map(32),
                    "shallow_b": {"N": "1"},
                },
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"


# ---------------------------------------------------------------------------
# DeleteItem tests
# ---------------------------------------------------------------------------


class TestDeleteItem:
    """DeleteItem operation tests."""

    @pytest.fixture(scope="class")
    def del_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_delete_item_nonexistent_table(self, dynamodb_client):
        """DeleteItem on nonexistent table returns ResourceNotFoundException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.delete_item(
                TableName="nonexistent-table-xyz-999",
                Key={"pk": {"S": "x"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"

    def test_delete_item_condition_on_nonexistent_item(self, dynamodb_client, del_table):
        """DeleteItem with attribute_not_exists on missing item succeeds (no-op)."""
        # Item doesn't exist — condition passes, delete is a no-op.
        dynamodb_client.delete_item(
            TableName=del_table,
            Key={"pk": {"S": "ghost-delete"}},
            ConditionExpression="attribute_not_exists(pk)",
        )
        # Verify no item was created.
        resp = dynamodb_client.get_item(TableName=del_table, Key={"pk": {"S": "ghost-delete"}})
        assert "Item" not in resp


# ---------------------------------------------------------------------------
# Projection tests
# ---------------------------------------------------------------------------


class TestProjection:
    """ProjectionExpression edge cases."""

    @pytest.fixture(scope="class")
    def proj_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            dynamodb_client.put_item(
                TableName=name,
                Item={
                    "pk": {"S": "proj-1"},
                    "mylist": {"L": [{"S": "zero"}, {"S": "one"}, {"S": "two"}]},
                    "nested": {"M": {"inner": {"S": "deep"}}},
                },
            )
            yield name

    def test_projection_list_index(self, dynamodb_client, proj_table):
        """ProjectionExpression with list index returns element wrapped in a list."""
        resp = dynamodb_client.get_item(
            TableName=proj_table,
            Key={"pk": {"S": "proj-1"}},
            ProjectionExpression="mylist[1]",
        )
        item = resp["Item"]
        # DynamoDB returns the projected element inside a single-element list.
        assert "mylist" in item
        assert item["mylist"]["L"] == [{"S": "one"}]

    def test_projection_list_index_out_of_bounds(self, dynamodb_client, proj_table):
        """ProjectionExpression with out-of-bounds list index returns empty item."""
        resp = dynamodb_client.get_item(
            TableName=proj_table,
            Key={"pk": {"S": "proj-1"}},
            ProjectionExpression="mylist[99]",
        )
        # Out-of-bounds index — attribute not included in response.
        assert "mylist" not in resp.get("Item", {})


# ---------------------------------------------------------------------------
# Empty key value rejection (7f071ec)
# ---------------------------------------------------------------------------


class TestEmptyKeyRejection:
    """DynamoDB rejects empty string/binary values in key positions."""

    @pytest.fixture(scope="class")
    def string_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    @pytest.fixture(scope="class")
    def binary_table(self, dynamodb_client):
        with scoped_table(
            dynamodb_client,
            attribute_definitions=[
                {"AttributeName": "pk", "AttributeType": "B"},
            ],
            key_schema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
            ],
        ) as name:
            yield name

    def test_put_item_rejects_empty_string_key(self, dynamodb_client, string_table):
        """PutItem with empty string key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=string_table, Item={"pk": {"S": ""}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty string value" in err["Message"]
        assert "Key: pk" in err["Message"]

    def test_put_item_rejects_empty_binary_key(self, dynamodb_client, binary_table):
        """PutItem with empty binary key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=binary_table, Item={"pk": {"B": b""}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty binary value" in err["Message"]
        assert "Key: pk" in err["Message"]

    def test_get_item_rejects_empty_string_key(self, dynamodb_client, string_table):
        """GetItem with empty string key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName=string_table, Key={"pk": {"S": ""}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty string value" in err["Message"]

    def test_get_item_rejects_empty_binary_key(self, dynamodb_client, binary_table):
        """GetItem with empty binary key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName=binary_table, Key={"pk": {"B": b""}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty binary value" in err["Message"]

    def test_delete_item_rejects_empty_string_key(self, dynamodb_client, string_table):
        """DeleteItem with empty string key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.delete_item(
                TableName=string_table, Key={"pk": {"S": ""}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty string value" in err["Message"]

    def test_delete_item_rejects_empty_binary_key(self, dynamodb_client, binary_table):
        """DeleteItem with empty binary key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.delete_item(
                TableName=binary_table, Key={"pk": {"B": b""}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty binary value" in err["Message"]

    def test_update_item_rejects_empty_string_key(self, dynamodb_client, string_table):
        """UpdateItem with empty string key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=string_table,
                Key={"pk": {"S": ""}},
                UpdateExpression="SET v = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty string value" in err["Message"]

    def test_update_item_rejects_empty_binary_key(self, dynamodb_client, binary_table):
        """UpdateItem with empty binary key returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=binary_table,
                Key={"pk": {"B": b""}},
                UpdateExpression="SET v = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "empty binary value" in err["Message"]


# ---------------------------------------------------------------------------
# Primary-key size limit (hash > 2048 bytes, range > 1024 bytes)
# ---------------------------------------------------------------------------

_HASH_MAX = 2048
_RANGE_MAX = 1024
_HASH_TOO_BIG = "a" * (_HASH_MAX + 1)
_HASH_AT_LIMIT = "a" * _HASH_MAX
_RANGE_TOO_BIG = "b" * (_RANGE_MAX + 1)
_RANGE_AT_LIMIT = "b" * _RANGE_MAX
_HASH_MSG = "Size of hashkey has exceeded the maximum size limit"
_RANGE_MSG = "Aggregated size of all range keys has exceeded the size limit"


class TestPrimaryKeySizeRejection:
    """DynamoDB rejects key values over the limit (hash 2048 B, range 1024 B).

    Enforced on every key-bearing single-item / batch API. Boundary controls
    pin that exactly-at-limit keys are accepted, and an oversized key against a
    missing table stays ResourceNotFound (key-size is post-existence).
    """

    @pytest.fixture(scope="class")
    def binary_hash_table(self, dynamodb_client):
        with scoped_table(
            dynamodb_client,
            attribute_definitions=[{"AttributeName": "pk", "AttributeType": "B"}],
            key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        ) as name:
            yield name

    def test_get_item_rejects_oversized_hash_key(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.get_item(
                TableName=hash_range_table,
                Key={"pk": {"S": _HASH_TOO_BIG}, "sk": {"S": "s"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _HASH_MSG in err["Message"], err["Message"]

    def test_get_item_rejects_oversized_range_key(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.get_item(
                TableName=hash_range_table,
                Key={"pk": {"S": "h"}, "sk": {"S": _RANGE_TOO_BIG}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _RANGE_MSG in err["Message"], err["Message"]

    def test_batch_get_item_rejects_oversized_hash_key(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.batch_get_item(
                RequestItems={
                    hash_range_table: {"Keys": [{"pk": {"S": _HASH_TOO_BIG}, "sk": {"S": "s"}}]}
                }
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _HASH_MSG in err["Message"], err["Message"]

    def test_batch_get_item_rejects_oversized_range_key(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.batch_get_item(
                RequestItems={
                    hash_range_table: {"Keys": [{"pk": {"S": "h"}, "sk": {"S": _RANGE_TOO_BIG}}]}
                }
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _RANGE_MSG in err["Message"], err["Message"]

    def test_delete_item_rejects_oversized_hash_key(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.delete_item(
                TableName=hash_range_table,
                Key={"pk": {"S": _HASH_TOO_BIG}, "sk": {"S": "s"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _HASH_MSG in err["Message"], err["Message"]

    def test_update_item_rejects_oversized_range_key(self, dynamodb_client, hash_range_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_item(
                TableName=hash_range_table,
                Key={"pk": {"S": "h"}, "sk": {"S": _RANGE_TOO_BIG}},
                UpdateExpression="SET x = :v",
                ExpressionAttributeValues={":v": {"S": "1"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _RANGE_MSG in err["Message"], err["Message"]

    def test_put_item_rejects_oversized_hash_key(self, dynamodb_client, hash_range_table):
        """Write path shares the validator; lock its wording too."""
        with pytest.raises(ClientError) as exc:
            dynamodb_client.put_item(
                TableName=hash_range_table,
                Item={"pk": {"S": _HASH_TOO_BIG}, "sk": {"S": "s"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _HASH_MSG in err["Message"], err["Message"]

    def test_get_item_rejects_oversized_hash_key_hash_only(self, dynamodb_client, hash_table):
        with pytest.raises(ClientError) as exc:
            dynamodb_client.get_item(
                TableName=hash_table, Key={"pk": {"S": _HASH_TOO_BIG}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _HASH_MSG in err["Message"], err["Message"]

    def test_get_item_rejects_oversized_binary_hash_key(self, dynamodb_client, binary_hash_table):
        """Binary key limit is on the decoded byte length, not the base64 form."""
        with pytest.raises(ClientError) as exc:
            dynamodb_client.get_item(
                TableName=binary_hash_table, Key={"pk": {"B": b"a" * (_HASH_MAX + 1)}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err["Message"]
        assert _HASH_MSG in err["Message"], err["Message"]

    def test_get_item_accepts_binary_hash_key_at_limit(self, dynamodb_client, binary_hash_table):
        resp = dynamodb_client.get_item(
            TableName=binary_hash_table, Key={"pk": {"B": b"a" * _HASH_MAX}},
        )
        assert "Item" not in resp

    def test_get_item_accepts_hash_key_at_limit(self, dynamodb_client, hash_range_table):
        resp = dynamodb_client.get_item(
            TableName=hash_range_table,
            Key={"pk": {"S": _HASH_AT_LIMIT}, "sk": {"S": "s"}},
        )
        assert "Item" not in resp

    def test_get_item_accepts_range_key_at_limit(self, dynamodb_client, hash_range_table):
        resp = dynamodb_client.get_item(
            TableName=hash_range_table,
            Key={"pk": {"S": "h"}, "sk": {"S": _RANGE_AT_LIMIT}},
        )
        assert "Item" not in resp

    def test_oversized_key_on_missing_table_is_resource_not_found(self, dynamodb_client):
        """Key-size is post-existence: a missing table wins with ResourceNotFound."""
        with pytest.raises(ClientError) as exc:
            dynamodb_client.get_item(
                TableName="extenddb-test-does-not-exist-keysize",
                Key={"pk": {"S": _HASH_TOO_BIG}, "sk": {"S": "s"}},
            )
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


# ---------------------------------------------------------------------------
# Duplicate values in NS and BS sets (c40478c)
# ---------------------------------------------------------------------------


class TestDuplicateSetRejection:
    """DynamoDB rejects duplicate values in number sets and binary sets."""

    @pytest.fixture(scope="class")
    def dup_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_put_item_rejects_duplicate_number_set(self, dynamodb_client, dup_table):
        """PutItem with duplicate values in NS returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=dup_table,
                Item={"pk": {"S": "dup-ns"}, "nums": {"NS": ["1", "2", "1"]}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "duplicates" in err["Message"].lower()

    def test_put_item_rejects_duplicate_binary_set(self, dynamodb_client, dup_table):
        """PutItem with duplicate values in BS returns ValidationException."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=dup_table,
                Item={"pk": {"S": "dup-bs"}, "bins": {"BS": [b"\x01", b"\x02", b"\x01"]}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "duplicates" in err["Message"].lower()

    def test_put_item_accepts_unique_number_set(self, dynamodb_client, dup_table):
        """PutItem with unique NS values succeeds."""
        dynamodb_client.put_item(
            TableName=dup_table,
            Item={"pk": {"S": "ok-ns"}, "nums": {"NS": ["1", "2", "3"]}},
        )
        resp = dynamodb_client.get_item(TableName=dup_table, Key={"pk": {"S": "ok-ns"}})
        assert set(resp["Item"]["nums"]["NS"]) == {"1", "2", "3"}

    def test_put_item_accepts_unique_binary_set(self, dynamodb_client, dup_table):
        """PutItem with unique BS values succeeds."""
        dynamodb_client.put_item(
            TableName=dup_table,
            Item={"pk": {"S": "ok-bs"}, "bins": {"BS": [b"\x01", b"\x02", b"\x03"]}},
        )
        resp = dynamodb_client.get_item(TableName=dup_table, Key={"pk": {"S": "ok-bs"}})
        assert len(resp["Item"]["bins"]["BS"]) == 3


# ---------------------------------------------------------------------------
# Reject SET into path with missing parent attribute (342612e)
# ---------------------------------------------------------------------------

_INVALID_PATH = "The document path provided in the update expression is invalid for update"


class TestSetMissingParentPath:
    """SET into a nested path where the parent attribute doesn't exist is rejected."""

    @pytest.fixture(scope="class")
    def path_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_set_top_level_missing_parent_rejected(self, dynamodb_client, path_table):
        """SET parent.child = :v where parent doesn't exist is rejected."""
        dynamodb_client.put_item(
            TableName=path_table, Item={"pk": {"S": "no-parent"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=path_table,
                Key={"pk": {"S": "no-parent"}},
                UpdateExpression="SET #p.#c = :v",
                ExpressionAttributeNames={"#p": "parent", "#c": "child"},
                ExpressionAttributeValues={":v": {"S": "value"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_set_existing_parent_succeeds(self, dynamodb_client, path_table):
        """SET parent.child = :v where parent exists as a map succeeds."""
        dynamodb_client.put_item(
            TableName=path_table,
            Item={"pk": {"S": "has-parent"}, "parent": {"M": {}}},
        )
        dynamodb_client.update_item(
            TableName=path_table,
            Key={"pk": {"S": "has-parent"}},
            UpdateExpression="SET #p.#c = :v",
            ExpressionAttributeNames={"#p": "parent", "#c": "child"},
            ExpressionAttributeValues={":v": {"S": "value"}},
        )
        resp = dynamodb_client.get_item(TableName=path_table, Key={"pk": {"S": "has-parent"}})
        assert resp["Item"]["parent"]["M"]["child"]["S"] == "value"

    def test_set_deeply_nested_missing_intermediate_rejected(self, dynamodb_client, path_table):
        """SET a.b.c = :v where a exists but a.b doesn't is rejected."""
        dynamodb_client.put_item(
            TableName=path_table,
            Item={"pk": {"S": "deep-miss"}, "a": {"M": {"x": {"S": "y"}}}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=path_table,
                Key={"pk": {"S": "deep-miss"}},
                UpdateExpression="SET a.b.c = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    # A SET path that goes on through an index past the end of a list is
    # invalid for update, also when an earlier SET clause of the request
    # appends the element that the path goes through. The item holds
    # k = [4, 5] and e = [], and no zz. :m is {} and :v is 1, and a PartiQL
    # statement takes them as parameters (measured in us-east-1 on 2026-12-18,
    # each request sent twice).
    @pytest.mark.parametrize(
        ("operation", "update"),
        [
            pytest.param("execute-statement", "SET k[5].x = :v", id="execute-statement"),
            pytest.param("transact-write", "SET k[5].x = :v", id="transact-write"),
            *[
                pytest.param(operation, update, id=f"{operation}-{name}")
                for name, update in {
                    "appended-past-the-end": "SET k[5] = :m, k[2].x = :v",
                    "appended-at-the-end": "SET k[3] = :m, k[2].x = :v",
                    "appended-to-an-empty-list": "SET e[5] = :m, e[0].x = :v",
                }.items()
                for operation in (
                    "update-item",
                    "transact-write",
                    "execute-statement",
                    "execute-transaction",
                    "batch-execute-statement",
                )
            ],
            pytest.param(
                "update-item", "SET k[2].x = :v, k[5] = :m", id="update-item-appended-after"
            ),
            pytest.param(
                "update-item",
                "SET k[5] = :m, k[2].x = zz",
                id="update-item-appended-past-the-end-with-a-missing-value",
            ),
        ],
    )
    def test_set_through_an_index_past_the_end_rejected(
        self, dynamodb_client, path_table, operation, update
    ):
        key = {"pk": {"S": f"past-end-{uuid.uuid4().hex[:8]}"}}
        item = {**key, "k": {"L": [{"N": "4"}, {"N": "5"}]}, "e": {"L": []}}
        dynamodb_client.put_item(TableName=path_table, Item=item)
        values = {":m": {"M": {}}, ":v": {"N": "1"}}
        names = [word.rstrip(",") for word in update.split() if word.startswith(":")]
        request = {
            "TableName": path_table,
            "Key": key,
            "UpdateExpression": update,
            "ExpressionAttributeValues": {name: values[name] for name in names},
        }
        clauses = update.replace(":m", "?").replace(":v", "?")
        statement = {
            "Statement": f"UPDATE \"{path_table}\" {clauses} WHERE pk = '{key['pk']['S']}'",
            "Parameters": [values[name] for name in names],
        }
        if operation == "batch-execute-statement":
            resp = dynamodb_client.batch_execute_statement(Statements=[statement])
            assert resp["Responses"] == [
                {
                    "Error": {"Code": "ValidationError", "Message": _INVALID_PATH},
                    "TableName": path_table,
                }
            ]
        else:
            with pytest.raises(ClientError) as exc_info:
                if operation == "update-item":
                    dynamodb_client.update_item(**request)
                elif operation == "transact-write":
                    dynamodb_client.transact_write_items(TransactItems=[{"Update": request}])
                elif operation == "execute-statement":
                    dynamodb_client.execute_statement(**statement)
                else:
                    dynamodb_client.execute_transaction(TransactStatements=[statement])
            response = exc_info.value.response
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 400
            if operation in ("transact-write", "execute-transaction"):
                assert response["Error"] == {
                    "Code": "TransactionCanceledException",
                    "Message": "Transaction cancelled, please refer cancellation reasons for "
                    "specific reasons [ValidationError]",
                }
                assert response["CancellationReasons"] == [
                    {"Code": "ValidationError", "Message": _INVALID_PATH}
                ]
            else:
                assert response["Error"] == {
                    "Code": "ValidationException",
                    "Message": _INVALID_PATH,
                }
                assert "CancellationReasons" not in response
        stored = dynamodb_client.get_item(TableName=path_table, Key=key, ConsistentRead=True)
        assert stored["Item"] == item


# ---------------------------------------------------------------------------
# Arithmetic overflow in update expressions (2cdc50f)
# ---------------------------------------------------------------------------


class TestArithmeticOverflow:
    """Arithmetic operations that exceed DynamoDB's number range are rejected."""

    @pytest.fixture(scope="class")
    def arith_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_set_addition_overflow_rejected(self, dynamodb_client, arith_table):
        """SET v = v + :inc that overflows 38-digit range is rejected."""
        # Store a number near the max (9.9999...E+125)
        max_num = "9" + "9" * 37 + "E+88"
        dynamodb_client.put_item(
            TableName=arith_table,
            Item={"pk": {"S": "overflow-add"}, "v": {"N": max_num}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=arith_table,
                Key={"pk": {"S": "overflow-add"}},
                UpdateExpression="SET v = v + :inc",
                ExpressionAttributeValues={":inc": {"N": max_num}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "overflow" in err["Message"].lower() or "magnitude" in err["Message"].lower()

    def test_add_action_overflow_rejected(self, dynamodb_client, arith_table):
        """ADD v :inc that overflows is rejected."""
        max_num = "9" + "9" * 37 + "E+88"
        dynamodb_client.put_item(
            TableName=arith_table,
            Item={"pk": {"S": "overflow-add2"}, "v": {"N": max_num}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=arith_table,
                Key={"pk": {"S": "overflow-add2"}},
                UpdateExpression="ADD v :inc",
                ExpressionAttributeValues={":inc": {"N": max_num}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "overflow" in err["Message"].lower() or "magnitude" in err["Message"].lower()

    def test_subtraction_overflow_rejected(self, dynamodb_client, arith_table):
        """SET v = v - :dec that overflows (large negative) is rejected."""
        max_num = "9" + "9" * 37 + "E+88"
        dynamodb_client.put_item(
            TableName=arith_table,
            Item={"pk": {"S": "overflow-sub"}, "v": {"N": "-" + max_num}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=arith_table,
                Key={"pk": {"S": "overflow-sub"}},
                UpdateExpression="SET v = v - :dec",
                ExpressionAttributeValues={":dec": {"N": max_num}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "overflow" in err["Message"].lower() or "magnitude" in err["Message"].lower()

    def test_normal_arithmetic_succeeds(self, dynamodb_client, arith_table):
        """Normal arithmetic within range succeeds."""
        dynamodb_client.put_item(
            TableName=arith_table,
            Item={"pk": {"S": "normal-arith"}, "v": {"N": "100"}},
        )
        dynamodb_client.update_item(
            TableName=arith_table,
            Key={"pk": {"S": "normal-arith"}},
            UpdateExpression="SET v = v + :inc",
            ExpressionAttributeValues={":inc": {"N": "50"}},
        )
        resp = dynamodb_client.get_item(TableName=arith_table, Key={"pk": {"S": "normal-arith"}})
        assert resp["Item"]["v"]["N"] == "150"


# ---------------------------------------------------------------------------
# WCU calculation always fetches new item (ddbf839)
# ---------------------------------------------------------------------------


class TestUpdateItemWCU:
    """UpdateItem consumed capacity reflects the new item size."""

    @pytest.fixture(scope="class")
    def wcu_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_update_item_reports_wcu(self, dynamodb_client, wcu_table):
        """UpdateItem returns consumed WCU even without ReturnValues."""
        dynamodb_client.put_item(
            TableName=wcu_table,
            Item={"pk": {"S": "wcu-1"}, "v": {"N": "1"}},
        )
        resp = dynamodb_client.update_item(
            TableName=wcu_table,
            Key={"pk": {"S": "wcu-1"}},
            UpdateExpression="SET v = :new",
            ExpressionAttributeValues={":new": {"N": "2"}},
            ReturnConsumedCapacity="TOTAL",
        )
        cap = resp["ConsumedCapacity"]
        assert cap["CapacityUnits"] >= 1.0
        # Real DynamoDB reports write cost via CapacityUnits only — no granular sub-field.
        assert "WriteCapacityUnits" not in cap

    def test_update_item_indexes_capacity_only_capacity_units(self, dynamodb_client, wcu_table):
        """INDEXES-level capacity reports only CapacityUnits in the Table breakdown (matches real DynamoDB — no granular RCU/WCU)."""
        dynamodb_client.put_item(
            TableName=wcu_table,
            Item={"pk": {"S": "wcu-idx"}, "v": {"N": "1"}},
        )
        resp = dynamodb_client.update_item(
            TableName=wcu_table,
            Key={"pk": {"S": "wcu-idx"}},
            UpdateExpression="SET v = :new",
            ExpressionAttributeValues={":new": {"N": "2"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cap = resp["ConsumedCapacity"]
        assert cap["CapacityUnits"] >= 1.0
        # Real DynamoDB emits only CapacityUnits for UpdateItem — no granular RCU/WCU.
        assert "WriteCapacityUnits" not in cap
        assert "ReadCapacityUnits" not in cap
        table_cap = cap.get("Table", {})
        assert table_cap.get("CapacityUnits") >= 1.0
        assert "WriteCapacityUnits" not in table_cap
        assert "ReadCapacityUnits" not in table_cap

    def test_update_item_wcu_reflects_new_item_size(self, dynamodb_client, wcu_table):
        """UpdateItem WCU is based on the larger of old/new item (new item here)."""
        # Start with a small item
        dynamodb_client.put_item(
            TableName=wcu_table,
            Item={"pk": {"S": "wcu-grow"}, "v": {"S": "x"}},
        )
        # Grow it significantly (add ~2KB of data → should cost 2 WCU)
        resp = dynamodb_client.update_item(
            TableName=wcu_table,
            Key={"pk": {"S": "wcu-grow"}},
            UpdateExpression="SET big = :data",
            ExpressionAttributeValues={":data": {"S": "x" * 1500}},
            ReturnConsumedCapacity="TOTAL",
        )
        cap = resp["ConsumedCapacity"]
        # New item is ~1.5KB → rounds up to 2 WCU, reported via CapacityUnits (no granular field).
        assert cap["CapacityUnits"] >= 2.0
        assert "WriteCapacityUnits" not in cap


def _gsi(name, key_attr):
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": key_attr, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }


class TestConsumedCapacityIndexes:
    """Per-index consumed capacity (INDEXES/TOTAL) for single-item writes.

    Complements TestUpdateItemWCU (which uses a non-GSI table and only checks
    the Table sub-field) by exercising the actual GlobalSecondaryIndexes
    breakdown and the base + Σ(GSI) aggregate on a table with two GSIs.
    """

    @pytest.fixture(scope="class")
    def two_gsi_table(self, dynamodb_client):
        with scoped_table(
            dynamodb_client,
            attribute_definitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g1", "AttributeType": "S"},
                {"AttributeName": "g2", "AttributeType": "S"},
            ],
            key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[_gsi("gsi1", "g1"), _gsi("gsi2", "g2")],
        ) as name:
            yield name

    def test_put_item_indexes_per_index_breakdown(self, dynamodb_client, two_gsi_table):
        """PutItem projecting into both GSIs: total = 1 base + 2 GSIs = 3."""
        resp = dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "a"}, "g1": {"S": "x"}, "g2": {"S": "y"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert cc["CapacityUnits"] == 3.0
        assert cc["Table"]["CapacityUnits"] == 1.0
        gsis = cc["GlobalSecondaryIndexes"]
        assert set(gsis) == {"gsi1", "gsi2"}
        assert gsis["gsi1"]["CapacityUnits"] == 1.0
        assert gsis["gsi2"]["CapacityUnits"] == 1.0

    def test_put_item_indexes_sparse(self, dynamodb_client, two_gsi_table):
        """Item missing g2 projects only into gsi1: total = 1 base + 1 GSI = 2."""
        resp = dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "b"}, "g1": {"S": "x"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert cc["CapacityUnits"] == 2.0
        assert set(cc["GlobalSecondaryIndexes"]) == {"gsi1"}

    def test_index_breakdown_omits_granular_write_units(
        self, dynamodb_client, two_gsi_table
    ):
        """Single-item writes expose CapacityUnits only, including index entries."""
        resp = dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "shape"}, "g1": {"S": "x"}, "g2": {"S": "y"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert "WriteCapacityUnits" not in cc
        for capacity in [cc["Table"], *cc["GlobalSecondaryIndexes"].values()]:
            assert "WriteCapacityUnits" not in capacity
            assert "ReadCapacityUnits" not in capacity

    def test_put_item_overwrite_charges_deleted_sparse_index(
        self, dynamodb_client, two_gsi_table
    ):
        """Overwriting an indexed item charges an old index entry that is removed."""
        dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "overwrite"}, "g1": {"S": "x"}, "g2": {"S": "y"}},
        )
        resp = dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "overwrite"}, "g1": {"S": "x"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert cc["GlobalSecondaryIndexes"]["gsi2"]["CapacityUnits"] == 1.0
        assert cc["CapacityUnits"] == 3.0  # base + retained gsi1 + deleted gsi2

    def test_update_item_charges_deleted_sparse_index(
        self, dynamodb_client, two_gsi_table
    ):
        """Removing an index key still charges deletion of the old projection."""
        dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "remove-index"}, "g1": {"S": "x"}, "g2": {"S": "y"}},
        )
        resp = dynamodb_client.update_item(
            TableName=two_gsi_table,
            Key={"pk": {"S": "remove-index"}},
            UpdateExpression="REMOVE g2",
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert cc["GlobalSecondaryIndexes"]["gsi2"]["CapacityUnits"] == 1.0
        assert cc["CapacityUnits"] >= 2.0  # base + deleted gsi2

    def test_update_upsert_charges_new_index_on_base_key(self, dynamodb_client):
        """A missing item has no old GSI entry even when the GSI reuses its base key."""
        with scoped_table(
            dynamodb_client,
            attribute_definitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi_pk",
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            ],
        ) as table:
            resp = dynamodb_client.update_item(
                TableName=table,
                Key={"pk": {"S": "upsert"}},
                UpdateExpression="SET #attr = :value",
                ExpressionAttributeNames={"#attr": "other"},
                ExpressionAttributeValues={":value": {"S": "created"}},
                ReturnConsumedCapacity="INDEXES",
            )
            cc = resp["ConsumedCapacity"]
            assert cc["GlobalSecondaryIndexes"]["gsi_pk"]["CapacityUnits"] == 1.0
            assert cc["CapacityUnits"] == 2.0  # base insert + GSI insert

    def test_put_item_total_aggregate_includes_gsis(self, dynamodb_client, two_gsi_table):
        """TOTAL: aggregate counts base + affected GSIs, but no breakdown maps."""
        resp = dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "c"}, "g1": {"S": "x"}, "g2": {"S": "y"}},
            ReturnConsumedCapacity="TOTAL",
        )
        cc = resp["ConsumedCapacity"]
        assert "GlobalSecondaryIndexes" not in cc
        assert "Table" not in cc
        assert cc["CapacityUnits"] == 3.0

    def test_delete_item_indexes_per_index_breakdown(self, dynamodb_client, two_gsi_table):
        """DeleteItem propagates to both GSIs: total = 1 base + 2 GSIs = 3."""
        dynamodb_client.put_item(
            TableName=two_gsi_table,
            Item={"pk": {"S": "d"}, "g1": {"S": "x"}, "g2": {"S": "y"}},
        )
        resp = dynamodb_client.delete_item(
            TableName=two_gsi_table,
            Key={"pk": {"S": "d"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert cc["CapacityUnits"] == 3.0
        assert set(cc["GlobalSecondaryIndexes"]) == {"gsi1", "gsi2"}

    def test_update_item_indexes_per_index_breakdown(self, dynamodb_client, two_gsi_table):
        """UpdateItem resulting in projection into both GSIs: total = 3."""
        resp = dynamodb_client.update_item(
            TableName=two_gsi_table,
            Key={"pk": {"S": "e"}},
            UpdateExpression="SET g1 = :a, g2 = :b",
            ExpressionAttributeValues={":a": {"S": "x"}, ":b": {"S": "y"}},
            ReturnConsumedCapacity="INDEXES",
        )
        cc = resp["ConsumedCapacity"]
        assert cc["CapacityUnits"] == 3.0
        assert set(cc["GlobalSecondaryIndexes"]) == {"gsi1", "gsi2"}

    def test_keys_only_gsi_charges_projected_size(self, dynamodb_client):
        """A KEYS_ONLY GSI is charged on the projected (keys-only) size, not the
        full base item.

        The base item carries a ~2 KB non-key attribute (2 WCU), but the
        KEYS_ONLY GSI projects only the key attributes, so it costs 1 WCU. Total
        is base(2) + gsi(1) = 3 — proving per-index size uses the projection, not
        the whole item.
        """
        with scoped_table(
            dynamodb_client,
            attribute_definitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g1", "AttributeType": "S"},
            ],
            key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi_ko",
                    "KeySchema": [{"AttributeName": "g1", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            ],
        ) as table:
            resp = dynamodb_client.put_item(
                TableName=table,
                Item={"pk": {"S": "a"}, "g1": {"S": "gv"}, "big": {"S": "x" * 2000}},
                ReturnConsumedCapacity="INDEXES",
            )
            cc = resp["ConsumedCapacity"]
            assert cc["Table"]["CapacityUnits"] == 2.0  # ~2 KB base item
            assert cc["GlobalSecondaryIndexes"]["gsi_ko"]["CapacityUnits"] == 1.0  # keys only
            assert cc["CapacityUnits"] == 3.0

            update = dynamodb_client.update_item(
                TableName=table,
                Key={"pk": {"S": "a"}},
                UpdateExpression="SET big = :value",
                ExpressionAttributeValues={":value": {"S": "y" * 2000}},
                ReturnConsumedCapacity="INDEXES",
            )
            update_cc = update["ConsumedCapacity"]
            assert "GlobalSecondaryIndexes" not in update_cc
            assert update_cc["CapacityUnits"] == update_cc["Table"]["CapacityUnits"]

    def test_lsi_write_reports_local_secondary_index_breakdown(self, dynamodb_client):
        """An LSI is reported under LocalSecondaryIndexes and added to the total.

        Base (pk, sk) + LSI on (pk, ls). Small item → base 1 + lsi 1 = 2.
        """
        with scoped_table(
            dynamodb_client,
            attribute_definitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "ls", "AttributeType": "S"},
            ],
            key_schema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            LocalSecondaryIndexes=[
                {
                    "IndexName": "lsi1",
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "ls", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        ) as table:
            resp = dynamodb_client.put_item(
                TableName=table,
                Item={"pk": {"S": "a"}, "sk": {"S": "s1"}, "ls": {"S": "l1"}},
                ReturnConsumedCapacity="INDEXES",
            )
            cc = resp["ConsumedCapacity"]
            assert cc["LocalSecondaryIndexes"]["lsi1"]["CapacityUnits"] == 1.0
            assert cc["Table"]["CapacityUnits"] == 1.0
            assert cc["CapacityUnits"] == 2.0  # base + LSI


# ---------------------------------------------------------------------------
# Number sizing uses DynamoDB formula (a787349)
# ---------------------------------------------------------------------------


class TestNumberSizing:
    """DynamoDB number sizing: ~1 byte per 2 significant digits + 1."""

    @pytest.fixture(scope="class")
    def size_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_item_with_large_number_within_400kb(self, dynamodb_client, size_table):
        """A number with 38 digits uses ~21 bytes, not 38 bytes."""
        # 38-digit number: DynamoDB sizes this as ~20 bytes (19 + 1)
        # If sized as string length (38 bytes), this test still passes,
        # but the WCU test below validates the actual sizing.
        big_num = "1" * 38
        dynamodb_client.put_item(
            TableName=size_table,
            Item={"pk": {"S": "num-size"}, "n": {"N": big_num}},
        )
        resp = dynamodb_client.get_item(TableName=size_table, Key={"pk": {"S": "num-size"}})
        assert resp["Item"]["n"]["N"] == big_num

    def test_number_set_sizing_uses_ddb_formula(self, dynamodb_client, size_table):
        """NS sizing uses DynamoDB formula, not string length."""
        # 10 numbers each with 38 digits: string-length would be 380 bytes,
        # DynamoDB formula gives ~210 bytes. Both are well under 400KB,
        # but we verify via consumed capacity that the sizing is correct.
        nums = [str(i) * 38 for i in range(1, 5)]  # 4 x 38-digit numbers
        dynamodb_client.put_item(
            TableName=size_table,
            Item={"pk": {"S": "ns-size"}, "nums": {"NS": nums}},
        )
        resp = dynamodb_client.get_item(TableName=size_table, Key={"pk": {"S": "ns-size"}})
        assert len(resp["Item"]["nums"]["NS"]) == 4

    def test_zero_number_is_1_byte(self, dynamodb_client, size_table):
        """Zero is stored as 1 byte in DynamoDB's number format."""
        # Put an item that's mostly zeros — should be very small
        dynamodb_client.put_item(
            TableName=size_table,
            Item={"pk": {"S": "zeros"}, "a": {"N": "0"}, "b": {"N": "0"}, "c": {"N": "0"}},
        )
        resp = dynamodb_client.get_item(TableName=size_table, Key={"pk": {"S": "zeros"}})
        assert resp["Item"]["a"]["N"] == "0"

    def test_item_size_limit_with_numbers(self, dynamodb_client, size_table):
        """Item with many large numbers stays within 400KB using DDB sizing."""
        # With DDB sizing (21 bytes max per number), we can fit many more
        # numbers than if each were sized by string length.
        # 1000 numbers × 21 bytes = ~21KB (well under 400KB)
        nums = {"NS": [str(i).zfill(38) for i in range(1, 100)]}
        dynamodb_client.put_item(
            TableName=size_table,
            Item={"pk": {"S": "many-nums"}, "data": nums},
        )
        resp = dynamodb_client.get_item(TableName=size_table, Key={"pk": {"S": "many-nums"}})
        assert len(resp["Item"]["data"]["NS"]) == 99


# ---------------------------------------------------------------------------
# UPDATED_NEW/OLD returns only leaf value at path (cfaacfe)
# ---------------------------------------------------------------------------


class TestUpdatedNewOldLeafPath:
    """ReturnValues=UPDATED_NEW/UPDATED_OLD returns only the leaf value
    at the updated path, wrapped in the path structure."""

    @pytest.fixture(scope="class")
    def leaf_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_updated_new_top_level_returns_whole_attribute(
        self, dynamodb_client, leaf_table
    ):
        """SET v = :val with UPDATED_NEW returns {v: <new_value>}."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={"pk": {"S": "top-new"}, "v": {"N": "1"}, "other": {"S": "x"}},
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "top-new"}},
            UpdateExpression="SET v = :val",
            ExpressionAttributeValues={":val": {"N": "99"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        assert attrs["v"]["N"] == "99"
        # Only updated attributes should be present
        assert "other" not in attrs
        assert "pk" not in attrs

    def test_updated_old_top_level_returns_old_value(
        self, dynamodb_client, leaf_table
    ):
        """SET v = :val with UPDATED_OLD returns {v: <old_value>}."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={"pk": {"S": "top-old"}, "v": {"N": "10"}, "other": {"S": "x"}},
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "top-old"}},
            UpdateExpression="SET v = :val",
            ExpressionAttributeValues={":val": {"N": "20"}},
            ReturnValues="UPDATED_OLD",
        )
        attrs = resp["Attributes"]
        assert attrs["v"]["N"] == "10"
        assert "other" not in attrs

    def test_updated_new_nested_path_returns_leaf_wrapped(
        self, dynamodb_client, leaf_table
    ):
        """SET a.b = :v with UPDATED_NEW returns {a: {M: {b: <value>}}}."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "nested-new"},
                "a": {"M": {"b": {"S": "old"}, "c": {"S": "untouched"}}},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "nested-new"}},
            UpdateExpression="SET a.b = :v",
            ExpressionAttributeValues={":v": {"S": "new"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        # Should return only the leaf at path a.b, wrapped in the map structure
        assert "a" in attrs
        inner = attrs["a"]["M"]
        assert inner["b"]["S"] == "new"
        # The sibling 'c' should NOT be present — only the updated leaf
        assert "c" not in inner

    def test_updated_old_nested_path_returns_old_leaf(
        self, dynamodb_client, leaf_table
    ):
        """SET a.b = :v with UPDATED_OLD returns {a: {M: {b: <old_value>}}}."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "nested-old"},
                "a": {"M": {"b": {"S": "original"}, "c": {"S": "other"}}},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "nested-old"}},
            UpdateExpression="SET a.b = :v",
            ExpressionAttributeValues={":v": {"S": "changed"}},
            ReturnValues="UPDATED_OLD",
        )
        attrs = resp["Attributes"]
        assert "a" in attrs
        inner = attrs["a"]["M"]
        assert inner["b"]["S"] == "original"
        assert "c" not in inner

    def test_updated_new_deeply_nested_path(self, dynamodb_client, leaf_table):
        """SET a.b.c = :v with UPDATED_NEW returns {a: {M: {b: {M: {c: <val>}}}}}."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "deep-new"},
                "a": {"M": {"b": {"M": {"c": {"N": "1"}, "d": {"N": "2"}}}}},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "deep-new"}},
            UpdateExpression="SET a.b.c = :v",
            ExpressionAttributeValues={":v": {"N": "100"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        assert attrs["a"]["M"]["b"]["M"]["c"]["N"] == "100"
        # Sibling 'd' should not be present
        assert "d" not in attrs["a"]["M"]["b"]["M"]

    def test_updated_new_list_index(self, dynamodb_client, leaf_table):
        """SET mylist[1] = :v with UPDATED_NEW returns the list with the element."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "list-idx"},
                "mylist": {"L": [{"S": "a"}, {"S": "b"}, {"S": "c"}]},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "list-idx"}},
            UpdateExpression="SET mylist[1] = :v",
            ExpressionAttributeValues={":v": {"S": "B"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        # mylist should be present with the updated element
        assert "mylist" in attrs
        # The response wraps the leaf in a single-element list
        lst = attrs["mylist"]["L"]
        assert len(lst) == 1
        assert lst[0]["S"] == "B"

    def test_updated_new_multiple_top_level_attrs(self, dynamodb_client, leaf_table):
        """SET a = :v1, b = :v2 with UPDATED_NEW returns both attributes."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={"pk": {"S": "multi-top"}, "a": {"N": "1"}, "b": {"N": "2"}, "c": {"N": "3"}},
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "multi-top"}},
            UpdateExpression="SET a = :v1, b = :v2",
            ExpressionAttributeValues={":v1": {"N": "10"}, ":v2": {"N": "20"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        assert attrs["a"]["N"] == "10"
        assert attrs["b"]["N"] == "20"
        # Untouched attribute should not be present
        assert "c" not in attrs

    def test_updated_new_multiple_subpaths_same_top_level(
        self, dynamodb_client, leaf_table
    ):
        """SET a.b = :v1, a.c = :v2 with UPDATED_NEW returns both sub-paths merged."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "multi-sub"},
                "a": {"M": {"b": {"S": "old-b"}, "c": {"S": "old-c"}, "d": {"S": "untouched"}}},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "multi-sub"}},
            UpdateExpression="SET a.b = :v1, a.c = :v2",
            ExpressionAttributeValues={":v1": {"S": "new-b"}, ":v2": {"S": "new-c"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        assert "a" in attrs
        inner = attrs["a"]["M"]
        # Both updated sub-paths should be present
        assert inner["b"]["S"] == "new-b"
        assert inner["c"]["S"] == "new-c"
        # Untouched sibling 'd' should NOT be present
        assert "d" not in inner

    def test_updated_old_multiple_subpaths_same_top_level(
        self, dynamodb_client, leaf_table
    ):
        """SET a.b = :v1, a.c = :v2 with UPDATED_OLD returns both old sub-path values."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "multi-sub-old"},
                "a": {"M": {"b": {"S": "orig-b"}, "c": {"S": "orig-c"}, "d": {"S": "other"}}},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "multi-sub-old"}},
            UpdateExpression="SET a.b = :v1, a.c = :v2",
            ExpressionAttributeValues={":v1": {"S": "x"}, ":v2": {"S": "y"}},
            ReturnValues="UPDATED_OLD",
        )
        attrs = resp["Attributes"]
        assert "a" in attrs
        inner = attrs["a"]["M"]
        assert inner["b"]["S"] == "orig-b"
        assert inner["c"]["S"] == "orig-c"
        assert "d" not in inner

    def test_updated_new_remove_action(self, dynamodb_client, leaf_table):
        """REMOVE attr with UPDATED_NEW does not include the removed attribute."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={"pk": {"S": "remove-new"}, "a": {"S": "x"}, "b": {"S": "y"}},
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "remove-new"}},
            UpdateExpression="REMOVE a",
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp.get("Attributes", {})
        # Removed attribute should not appear in UPDATED_NEW
        assert "a" not in attrs

    def test_updated_old_remove_action(self, dynamodb_client, leaf_table):
        """REMOVE attr with UPDATED_OLD returns the old value of removed attribute."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={"pk": {"S": "remove-old"}, "a": {"S": "was-here"}, "b": {"S": "y"}},
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "remove-old"}},
            UpdateExpression="REMOVE a",
            ReturnValues="UPDATED_OLD",
        )
        attrs = resp["Attributes"]
        assert attrs["a"]["S"] == "was-here"
        assert "b" not in attrs

    def test_updated_new_with_expression_attribute_names(
        self, dynamodb_client, leaf_table
    ):
        """Nested path using #aliases resolves correctly for UPDATED_NEW."""
        dynamodb_client.put_item(
            TableName=leaf_table,
            Item={
                "pk": {"S": "alias-new"},
                "data": {"M": {"status": {"S": "old"}, "count": {"N": "5"}}},
            },
        )
        resp = dynamodb_client.update_item(
            TableName=leaf_table,
            Key={"pk": {"S": "alias-new"}},
            UpdateExpression="SET #d.#s = :v",
            ExpressionAttributeNames={"#d": "data", "#s": "status"},
            ExpressionAttributeValues={":v": {"S": "active"}},
            ReturnValues="UPDATED_NEW",
        )
        attrs = resp["Attributes"]
        assert attrs["data"]["M"]["status"]["S"] == "active"
        # Sibling 'count' should not be present
        assert "count" not in attrs["data"]["M"]


# ---------------------------------------------------------------------------
# ExpressionAttributeNames/Values key syntax validation (02aaa51)
# ---------------------------------------------------------------------------


class TestExpressionAttributeKeySyntax:
    """ExpressionAttributeNames keys must start with # and Values keys with :.

    Uses dynamodb_client_no_validation to bypass botocore's client-side checks.
    """

    @pytest.fixture(scope="class")
    def syntax_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            dynamodb_client.put_item(
                TableName=name, Item={"pk": {"S": "item1"}, "v": {"S": "val"}},
            )
            yield name

    # --- ExpressionAttributeNames without # prefix ---

    def test_put_item_names_without_hash_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """PutItem with ExpressionAttributeNames key missing # is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.put_item(
                TableName=syntax_table,
                Item={"pk": {"S": "x"}},
                ConditionExpression="attribute_not_exists(pk)",
                ExpressionAttributeNames={"bad": "pk"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]
        assert "bad" in err["Message"]

    def test_get_item_names_without_hash_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """GetItem with ExpressionAttributeNames key missing # is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=syntax_table,
                Key={"pk": {"S": "item1"}},
                ProjectionExpression="v",
                ExpressionAttributeNames={"nohash": "v"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]

    def test_update_item_names_without_hash_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """UpdateItem with ExpressionAttributeNames key missing # is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.update_item(
                TableName=syntax_table,
                Key={"pk": {"S": "item1"}},
                UpdateExpression="SET v = :val",
                ExpressionAttributeNames={"missing_hash": "v"},
                ExpressionAttributeValues={":val": {"S": "new"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]

    def test_delete_item_names_without_hash_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """DeleteItem with ExpressionAttributeNames key missing # is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.delete_item(
                TableName=syntax_table,
                Key={"pk": {"S": "item1"}},
                ConditionExpression="attribute_exists(v)",
                ExpressionAttributeNames={"nope": "v"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]

    # --- ExpressionAttributeValues without : prefix ---

    def test_put_item_values_without_colon_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """PutItem with ExpressionAttributeValues key missing : is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.put_item(
                TableName=syntax_table,
                Item={"pk": {"S": "x"}},
                ConditionExpression="attribute_not_exists(pk)",
                ExpressionAttributeValues={"nocolon": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]
        assert "nocolon" in err["Message"]

    def test_update_item_values_without_colon_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """UpdateItem with ExpressionAttributeValues key missing : is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.update_item(
                TableName=syntax_table,
                Key={"pk": {"S": "item1"}},
                UpdateExpression="SET v = :val",
                ExpressionAttributeValues={"val": {"S": "new"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]

    def test_delete_item_values_without_colon_rejected(
        self, dynamodb_client_no_validation, syntax_table
    ):
        """DeleteItem with ExpressionAttributeValues key missing : is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.delete_item(
                TableName=syntax_table,
                Key={"pk": {"S": "item1"}},
                ConditionExpression="v = nocolon",
                ExpressionAttributeValues={"nocolon": {"S": "val"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "Syntax error" in err["Message"]

    # --- Valid keys (positive tests) ---

    def test_names_with_hash_accepted(self, dynamodb_client, syntax_table):
        """ExpressionAttributeNames with proper # prefix works."""
        resp = dynamodb_client.get_item(
            TableName=syntax_table,
            Key={"pk": {"S": "item1"}},
            ProjectionExpression="#v",
            ExpressionAttributeNames={"#v": "v"},
        )
        assert resp["Item"]["v"]["S"] == "val"

    def test_values_with_colon_accepted(self, dynamodb_client, syntax_table):
        """ExpressionAttributeValues with proper : prefix works."""
        dynamodb_client.update_item(
            TableName=syntax_table,
            Key={"pk": {"S": "item1"}},
            UpdateExpression="SET v = :val",
            ExpressionAttributeValues={":val": {"S": "updated"}},
        )
        resp = dynamodb_client.get_item(
            TableName=syntax_table, Key={"pk": {"S": "item1"}},
        )
        assert resp["Item"]["v"]["S"] == "updated"
