# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""ExpressionAttributeNames / ExpressionAttributeValues map-entry validation.

Distinct from the "unused" and "can only be specified when using expressions"
checks: this validates the map entries themselves. Amazon DynamoDB rejects:

  - a placeholder key that is not ``<prefix><ident>`` (prefix-only ``#`` / ``:``,
    or characters outside ``[A-Za-z0-9_]``) with a Syntax error,
  - a placeholder key longer than 255 bytes (including the prefix),
  - an ExpressionAttributeNames mapped value that is the empty string,
  - an ExpressionAttributeValues AttributeValue that carries no datatype.

Key-length is checked before key-syntax (a too-long key with an invalid
character reports the length error).

Messages captured directly from Amazon DynamoDB (asomasun-admin, us-east-1).
Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from raw_signed_request import client_post


@pytest.fixture(scope="class")
def hash_table(dynamodb_client):
    """Hash-only table for the class, deleted on teardown."""
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}},
        )
        yield name


class TestExpressionAttributeNamesEntries:
    """ExpressionAttributeNames map entries must be well-formed."""

    def test_name_key_prefix_only(self, dynamodb_client_no_validation, hash_table):
        # "#" alone is not a valid placeholder.
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#",
                ExpressionAttributeNames={"#": "foo"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            'ExpressionAttributeNames contains invalid key: Syntax error; key: "#"'
        )

    def test_name_key_invalid_char(self, dynamodb_client_no_validation, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#a",
                ExpressionAttributeNames={"#a-b": "foo"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            'ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"'
        )

    def test_name_key_too_long(self, dynamodb_client_no_validation, hash_table):
        # 256 bytes including the '#' prefix => too long (255 is the max).
        key = "#" + "a" * 255
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#a",
                ExpressionAttributeNames={key: "foo"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "ExpressionAttributeNames contains invalid key: The expression "
            "attribute map contains a key that is too long; size of key: 256"
        )

    def test_name_key_length_before_syntax(self, dynamodb_client_no_validation, hash_table):
        # A key that is both too long and has an invalid char reports length.
        key = "#" + "a" * 255 + "-x"
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#a",
                ExpressionAttributeNames={key: "foo"},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "too long" in err["Message"]
        assert "size of key: 258" in err["Message"]

    def test_name_empty_mapped_value(self, dynamodb_client_no_validation, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#a",
                ExpressionAttributeNames={"#a": ""},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "ExpressionAttributeNames contains invalid value: "
            "Empty attribute name for key #a"
        )

    def test_name_valid_entry_succeeds(self, dynamodb_client, hash_table):
        # Positive control: digit-bearing ident and underscore are valid.
        resp = dynamodb_client.get_item(
            TableName=hash_table,
            Key={"pk": {"S": "k1"}},
            ProjectionExpression="#a_1",
            ExpressionAttributeNames={"#a_1": "foo"},
        )
        assert resp["Item"] == {"foo": {"S": "a"}}

    def test_name_non_string_value_is_serialization_error(
        self, dynamodb_client_no_validation, hash_table
    ):
        # Non-string value is a wire type mismatch: Amazon DynamoDB returns
        # SerializationException ("NUMBER_VALUE cannot be converted to String").
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#a",
                ExpressionAttributeNames={"#a": 5},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "SerializationException"
        assert "Empty attribute name" not in err["Message"]


class TestExpressionAttributeValuesEntries:
    """ExpressionAttributeValues map entries must be well-formed."""

    def test_value_key_prefix_only(self, dynamodb_client_no_validation, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.scan(
                TableName=hash_table,
                FilterExpression="foo = :",
                ExpressionAttributeValues={":": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            'ExpressionAttributeValues contains invalid key: Syntax error; key: ":"'
        )

    def test_value_key_invalid_char(self, dynamodb_client_no_validation, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.scan(
                TableName=hash_table,
                FilterExpression="foo = :v",
                ExpressionAttributeValues={":a-b": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            'ExpressionAttributeValues contains invalid key: Syntax error; key: ":a-b"'
        )

    def test_value_key_too_long(self, dynamodb_client_no_validation, hash_table):
        key = ":" + "a" * 255
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.scan(
                TableName=hash_table,
                FilterExpression="foo = :v",
                ExpressionAttributeValues={key: {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        # Measured 2026-10-25 (us-east-1) on Scan, Query and PutItem: the values
        # variant carries the "; size of key: N" suffix like the names one.
        assert err["Message"] == (
            "ExpressionAttributeValues contains invalid key: The expression "
            "attribute map contains a key that is too long; size of key: 256"
        )

    def test_value_empty_attribute_value(self, dynamodb_client_no_validation, hash_table):
        # An AttributeValue with no datatype member set.
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.scan(
                TableName=hash_table,
                FilterExpression="foo = :v",
                ExpressionAttributeValues={":v": {}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "ExpressionAttributeValues contains invalid value: Supplied "
            "AttributeValue is empty, must contain exactly one of the "
            "supported datatypes for key :v"
        )

    def test_value_empty_string_is_accepted(self, dynamodb_client, hash_table):
        # Positive control: an empty *string* value is valid (no match here).
        resp = dynamodb_client.scan(
            TableName=hash_table,
            FilterExpression="foo = :v",
            ExpressionAttributeValues={":v": {"S": ""}},
        )
        assert resp["Count"] == 0


KEY_FAULT = 'ExpressionAttributeValues contains invalid key: Syntax error; key: "b"'

# (operation, builder of the request body from a table name and the values).
# Query still answers the value fault for a structure fault beside a malformed
# key, where DynamoDB answers the key fault (#1169, #1432, #1102, #2785), so the
# key-first tests use the write operations.
def _transact(action, members):
    return lambda table, values: {
        "TransactItems": [
            {action: {"TableName": table, **members, "ExpressionAttributeValues": values}}
        ]
    }


def _single(members):
    return lambda table, values: {
        "TableName": table,
        **members,
        "ExpressionAttributeValues": values,
    }


_KEY = {"Key": {"pk": {"S": "k"}}}
_ITEM = {"Item": {"pk": {"S": "k"}}}
_CONDITION = {"ConditionExpression": "pk = :c"}
_UPDATE = {"UpdateExpression": "SET x = :c"}

VALUE_OPERATIONS = {
    "PutItem": _single({**_ITEM, **_CONDITION}),
    "UpdateItem": _single({**_KEY, **_UPDATE}),
    "DeleteItem": _single({**_KEY, **_CONDITION}),
    "Query": _single({"KeyConditionExpression": "pk = :c"}),
    "TransactWriteItems Put": _transact("Put", {**_ITEM, **_CONDITION}),
    "TransactWriteItems Update": _transact("Update", {**_KEY, **_UPDATE}),
    "TransactWriteItems Delete": _transact("Delete", {**_KEY, **_CONDITION}),
    "TransactWriteItems ConditionCheck": _transact("ConditionCheck", {**_KEY, **_CONDITION}),
}

WRITE_OPERATIONS = [name for name in VALUE_OPERATIONS if name != "Query"]


def _values_message(dynamodb_client, hash_table, operation, values):
    body = VALUE_OPERATIONS[operation](hash_table, values)
    status, answer = client_post(dynamodb_client, operation.split()[0], body)
    assert status == 400, answer
    assert answer["__type"].endswith("#ValidationException"), answer
    return answer.get("message", answer.get("Message"))


class TestValueContentFaultBeforeKey:
    """A content fault in a value is refused ahead of a malformed key.

    Measured 2026-12-24 (us-east-1), PutItem, UpdateItem and Query, and
    2026-12-30 DeleteItem and TransactWriteItems, each body sent twice, in both
    member orders. Any value with no datatype, several, an unknown datatype or
    a null, at any depth, puts the key fault first. So does a request with an
    attribute value at JSON level 128 or deeper, measured 2026-12-31 also in
    another action of TransactWriteItems.
    """

    @pytest.mark.parametrize("operation", list(VALUE_OPERATIONS))
    @pytest.mark.parametrize("key_first", [True, False])
    @pytest.mark.parametrize(
        "value, text",
        [
            ({"SS": ["a", "a"]}, "contains duplicates"),
            ({"SS": []}, "may not be empty"),
            ({"NULL": False}, "Null attribute value types must have the value of true"),
            ({"M": {"y": {"SS": ["a", "a"]}}}, "contains duplicates"),
            ({"L": [{"SS": ["a", "a"]}]}, "contains duplicates"),
        ],
    )
    def test_content_fault_first(
        self, dynamodb_client, hash_table, operation, key_first, value, text
    ):
        pairs = [("b", {"S": "p"}), (":c", value)]
        values = dict(pairs if key_first else reversed(pairs))
        message = _values_message(dynamodb_client, hash_table, operation, values)
        assert text in message

    @pytest.mark.parametrize("operation", WRITE_OPERATIONS)
    @pytest.mark.parametrize(
        "other",
        [
            {},
            {"M": {"y": {}, "z": {"SS": ["a", "a"]}}},
            {"L": [{}, {"SS": ["a", "a"]}]},
            {"S": "a", "N": "1"},
            {"S": None},
            None,
            {"X": "1"},
            {"M": {"y": {"X": "1"}}},
            {"M": {"y": None}},
            {"L": [None]},
            {"SS": ["a", None]},
            {"NS": ["1", None]},
            {"SS": ["a", "a", None]},
        ],
    )
    def test_structure_fault_leaves_key_first(self, dynamodb_client, hash_table, operation, other):
        values = {"b": {"S": "p"}, ":c": other}
        assert _values_message(dynamodb_client, hash_table, operation, values) == KEY_FAULT

    @pytest.mark.parametrize("operation", WRITE_OPERATIONS)
    @pytest.mark.parametrize("second", [{"S": None}, None, {"X": "1"}, {"BOOL": None}])
    def test_content_fault_beside_a_structure_fault_leaves_key_first(
        self, dynamodb_client, hash_table, operation, second
    ):
        values = {"b": {"S": "p"}, ":c": {"SS": ["a", "a"]}, ":d": second}
        assert _values_message(dynamodb_client, hash_table, operation, values) == KEY_FAULT

    @pytest.mark.parametrize("operation", list(VALUE_OPERATIONS))
    @pytest.mark.parametrize("past_the_limit", [False, True])
    def test_key_fault_first_from_json_level_128(
        self, dynamodb_client, hash_table, operation, past_the_limit
    ):
        # Measured 2026-12-30 (us-east-1), each body twice: `:c` is a NULL of
        # false inside maps. A top-level member has its values at level 2 and
        # a TransactWriteItems action at level 5, so the key fault comes first
        # from 63 maps there and from 61 maps in an action.
        maps = (61 if operation.startswith("TransactWriteItems") else 63) - (not past_the_limit)
        value = {"NULL": False}
        for _ in range(maps):
            value = {"M": {"k": value}}
        values = {"b": {"S": "p"}, ":c": value}
        message = _values_message(dynamodb_client, hash_table, operation, values)
        if past_the_limit:
            assert message == KEY_FAULT
        else:
            assert "Null attribute value types must have the value of true" in message

    @pytest.mark.parametrize(
        "operation", [name for name in VALUE_OPERATIONS if " " not in name]
    )
    @pytest.mark.parametrize("past_the_limit", [False, True])
    def test_set_array_counts_as_a_level(
        self, dynamodb_client, hash_table, operation, past_the_limit
    ):
        # Measured 2026-12-31 (us-east-1), each body twice: a duplicate `SS`
        # in 61 maps is 126 levels and gets the duplicates text, and in 62
        # maps it is 128 levels and gets the key text.
        value = {"SS": ["a", "a"]}
        for _ in range(61 + past_the_limit):
            value = {"M": {"k": value}}
        values = {"b": {"S": "p"}, ":c": value}
        message = _values_message(dynamodb_client, hash_table, operation, values)
        if past_the_limit:
            assert message == KEY_FAULT
        else:
            assert "contains duplicates" in message

    @pytest.mark.parametrize("second", ["Put", "Delete", "ConditionCheck"])
    @pytest.mark.parametrize("past_the_limit", [False, True])
    def test_deep_member_of_another_action_puts_key_first(
        self, dynamodb_client, hash_table, second, past_the_limit
    ):
        # Measured 2026-12-31 (us-east-1), each body twice: a member of a
        # second action 61 maps deep (128 levels) puts the key fault of the
        # first action ahead of its `NULL` of false, and 60 maps do not.
        deep = {"S": "x"}
        for _ in range(60 + past_the_limit):
            deep = {"M": {"a": deep}}
        members = {
            "Put": {"Item": {"pk": {"S": "j"}, "d": deep}},
            "Delete": {"Key": {"pk": deep}},
            "ConditionCheck": {
                "Key": {"pk": {"S": "j"}},
                "ConditionExpression": "a <> :z",
                "ExpressionAttributeValues": {":z": deep},
            },
        }[second]
        update = VALUE_OPERATIONS["TransactWriteItems Update"](
            hash_table, {"b": {"S": "p"}, ":c": {"NULL": False}}
        )
        body = {
            "TransactItems": update["TransactItems"]
            + [{second: {"TableName": hash_table, **members}}]
        }
        status, answer = client_post(dynamodb_client, "TransactWriteItems", body)
        assert status == 400, answer
        assert answer["__type"].endswith("#ValidationException"), answer
        message = answer.get("message", answer.get("Message"))
        if past_the_limit:
            assert message == KEY_FAULT
        else:
            assert "Null attribute value types must have the value of true" in message

    @pytest.mark.parametrize("maps", [60, 61])
    def test_action_level_counts_set_array(self, dynamodb_client, hash_table, maps):
        # Measured 2026-12-31 (us-east-1), each body twice: a second action
        # whose `Put` `Item` holds `SS` in 60 maps gets the `NULL` text, and in
        # 61 maps the key text. A duplicate `SS` in 60 maps in the one action
        # gets the duplicates text, and in 61 maps the key text.
        update = VALUE_OPERATIONS["TransactWriteItems Update"](
            hash_table, {"b": {"S": "p"}, ":c": {"NULL": False}}
        )
        deep = {"SS": ["x"]}
        for _ in range(maps):
            deep = {"M": {"a": deep}}
        put = {"Put": {"TableName": hash_table, "Item": {"pk": {"S": "j"}, "d": deep}}}
        body = {"TransactItems": update["TransactItems"] + [put]}
        status, answer = client_post(dynamodb_client, "TransactWriteItems", body)
        assert status == 400, answer
        message = answer.get("message", answer.get("Message"))
        if maps == 61:
            assert message == KEY_FAULT
        else:
            assert "Null attribute value types must have the value of true" in message
        value = {"SS": ["a", "a"]}
        for _ in range(maps):
            value = {"M": {"a": value}}
        values = {"b": {"S": "p"}, ":c": value}
        message = _values_message(
            dynamodb_client, hash_table, "TransactWriteItems Update", values
        )
        if maps == 61:
            assert message == KEY_FAULT
        else:
            assert "contains duplicates" in message

    @pytest.mark.parametrize(
        "operation, unread",
        [
            ("PutItem", {"Key": "pk"}),
            ("UpdateItem", {"Item": "pk"}),
            ("DeleteItem", {"Item": "pk"}),
            ("Query", {"Item": "pk"}),
            ("Query", {"Key": "pk"}),
            ("TransactWriteItems Update", {"Item": "pk"}),
            ("TransactWriteItems Update", {"Key": "pk"}),
        ],
    )
    def test_member_the_operation_does_not_read_counts_nothing(
        self, dynamodb_client, hash_table, operation, unread
    ):
        # Measured 2026-12-31 (us-east-1), each body twice: a member the
        # operation does not read, 70 maps deep, leaves the `NULL` text, in a
        # TransactWriteItems at the top level, beside an action, or in an
        # action that does not read it.
        deep = {"S": "x"}
        for _ in range(70):
            deep = {"M": {"a": deep}}
        values = {"b": {"S": "p"}, ":c": {"NULL": False}}
        body = VALUE_OPERATIONS[operation](hash_table, values)
        name = operation.split()[0]
        extra = {member: {"pk": deep} for member in unread}
        if name == "TransactWriteItems":
            body = {**body, **extra}
            body["TransactItems"][0]["Zz"] = {"Key": {"pk": deep}}
        else:
            body = {**body, **extra}
        status, answer = client_post(dynamodb_client, name, body)
        assert status == 400, answer
        message = answer.get("message", answer.get("Message"))
        assert "Null attribute value types must have the value of true" in message

    def test_condition_check_item_counts_nothing(self, dynamodb_client, hash_table):
        # Measured 2026-12-31 (us-east-1), each body twice: an `Item` 70 maps
        # deep in a `ConditionCheck` leaves the `NULL` text.
        deep = {"S": "x"}
        for _ in range(70):
            deep = {"M": {"a": deep}}
        update = VALUE_OPERATIONS["TransactWriteItems Update"](
            hash_table, {"b": {"S": "p"}, ":c": {"NULL": False}}
        )
        check = {"ConditionCheck": {
            "TableName": hash_table, "Key": {"pk": {"S": "j"}}, "Item": {"pk": deep},
            "ConditionExpression": "pk = :z", "ExpressionAttributeValues": {":z": {"S": "a"}},
        }}
        body = {"TransactItems": update["TransactItems"] + [check]}
        status, answer = client_post(dynamodb_client, "TransactWriteItems", body)
        assert status == 400, answer
        message = answer.get("message", answer.get("Message"))
        assert "Null attribute value types must have the value of true" in message
