# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query request bodies the service does not read as written: a field of the
wrong JSON type, a member of another JSON type that the service reads, an
ExpressionAttributeValues value the service cannot read as one type, and an
ExpressionAttributeNames map the service refuses, in both member orders. boto3
refuses or reshapes these bodies, so they go out as written. Every expected
answer below was measured against the service on 2026-10-25 (11:31 UTC),
2026-11-11, 2026-11-19, 2026-11-23, 2026-11-24, 2026-12-07 and 2026-12-08.

Dual-target: runs against the service and against extenddb with the same
assertions.

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_query_value_shapes.py -v
"""

from __future__ import annotations

import pytest

from raw_signed_request import client_post
from test_query_key_value_types import (  # noqa: F401  (ss_table is a fixture)
    LEGACY_PK,
    LIMIT_MSG,
    NB,
    NUMERIC,
    RCC_MSG,
    SX,
    ss_table,
)


SHAPE_FAULTS = [
    # The service: "Unexpected field type".
    ("Limit 0 with ExpressionAttributeValues string",
     {"KeyConditionExpression": "pk = :p", "Limit": 0, "ExpressionAttributeValues": "x"}),
    # The service: "Unexpected field type".
    ("ExpressionAttributeNames string with N bob",
     {"KeyConditionExpression": "pk = :p", "ExpressionAttributeNames": "x",
      "ExpressionAttributeValues": {":p": NB}}),
    # The service: "STRING_VALUE cannot be converted to Integer".
    ("Limit string with N bob",
     {"KeyConditionExpression": "pk = :p", "Limit": "1", "ExpressionAttributeValues": {":p": NB}}),
    # The service: "Start of structure or map found where not expected".
    ("AttributesToGet object with ProjectionExpression",
     {"KeyConditionExpression": "pk = :p", "AttributesToGet": {"a": 1}, "ProjectionExpression": "a",
      "ExpressionAttributeValues": {":p": SX}}),
    # The service: no message.
    ("QueryFilter array with FilterExpression",
     {"KeyConditionExpression": "pk = :p", "QueryFilter": [1], "FilterExpression": "a = :p",
      "ExpressionAttributeValues": {":p": SX}}),
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("Select number with N bob",
     {"KeyConditionExpression": "pk = :p", "Select": 5, "ExpressionAttributeValues": {":p": NB}}),
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("Limit 0 with Select number",
     {"KeyConditionExpression": "pk = :p", "Limit": 0, "Select": 5,
      "ExpressionAttributeValues": {":p": SX}}),
    # A field of the wrong JSON type inside a value the service cannot read as
    # one type (measured 2026-11-11).
    # The service: "Unexpected value type in payload".
    ("string beside a null in an L",
     {"KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX, ":z": {"L": [None, "x"]}}}),
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("N number beside an unknown descriptor in an L",
     {"KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX, ":z": {"L": [{"X": "1"}, {"N": 5}]}}}),
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("S number beside an unknown descriptor with Limit 0",
     {"KeyConditionExpression": "pk = :p", "Limit": 0,
      "ExpressionAttributeValues": {":p": SX, ":z": {"S": 5, "X": "1"}}}),
    # The service: "Base64 encoded length is expected a multiple of 4 bytes but
    # found: 2".
    ("B not base64 beside a null in an L",
     {"KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX, ":z": {"L": [None, {"B": "!!"}]}}}),
    # A shape fault past another fault in another member or value (measured
    # 2026-11-23).
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("Select number beside an unknown descriptor with Limit 0",
     {"Limit": 0, "ExpressionAttributeValues": {":u": {"X": "1"}}, "Select": 5,
      "KeyConditionExpression": "pk = :u"}),
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("Select number beside an empty NS with Limit 0",
     {"Limit": 0, "ExpressionAttributeValues": {":p": SX, ":s": {"NS": []}}, "Select": 5,
      "KeyConditionExpression": "pk = :p"}),
    # The service: "NUMBER_VALUE cannot be converted to String".
    ("S number after an empty NS in another value with Limit 0",
     {"Limit": 0, "ExpressionAttributeValues": {":p": SX, ":a": {"NS": []}, ":b": {"S": 5}},
      "KeyConditionExpression": "pk = :p"}),
    # The service: "NUMBER_VALUE cannot be converted to Boolean".
    ("ConsistentRead number with an invalid Select",
     {"ConsistentRead": 1, "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}),
    # The service: "Unexpected token received from parser".
    ("ConsistentRead on with an invalid Select",
     {"ConsistentRead": "on", "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}),
]


class TestShapeFaultsAreReportedFirst:
    """A field of the wrong JSON type anywhere in the body answers
    SerializationException ahead of the Limit, parameter mix, enum and number
    checks (measured 2026-10-25 11:31 UTC), also when an unknown descriptor or
    an empty set sits in another member or value (measured 2026-11-23). The
    message texts differ between the service and extenddb (#1012), so only the
    error type is asserted. The comment on each row gives the service's
    message."""

    @pytest.mark.parametrize("row,body", SHAPE_FAULTS, ids=[r[0] for r in SHAPE_FAULTS])
    def test_rows(self, dynamodb_client, ss_table, row, body):
        status, payload = client_post(dynamodb_client, "Query", {"TableName": ss_table, **body})
        assert status == 400
        assert payload.get("__type", "").endswith("SerializationException"), payload

    def test_control_without_a_shape_fault_answers_the_check(self, dynamodb_client, ss_table):
        status, payload = client_post(dynamodb_client, "Query", {
            "TableName": ss_table, "KeyConditionExpression": "pk = :p", "Limit": 0,
            "ExpressionAttributeValues": {":p": NB}})
        assert status == 400
        assert payload.get("__type", "").endswith("ValidationException")
        assert payload.get("message", payload.get("Message")) == LIMIT_MSG


INVALID_VALUE = "ExpressionAttributeValues contains invalid value: "
EMPTY_AV = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
NULL_AV = "The supplied Item contains a null AttributeValue"
SEVERAL_AV = ("Supplied AttributeValue has more than one datatypes set, must contain exactly "
              "one of the supported datatypes")
X1 = {"X": "1"}
# An S with an unknown descriptor beside it, which the service reads as an S.
S_PLUS_X = {"S": "a", "X": "1"}
INVALID = "One or more parameter values were invalid: "
SS_DUP = INVALID + "Input collection [a, a] contains duplicates."
NS_DUP = "Input collection contains duplicates"
LIMIT_0_AT = ("Value '0' at 'limit' failed to satisfy constraint: "
              "Member must have value greater than or equal to 1")
SELECT_MSG = ("1 validation error detected: Value 'bad' at 'select' failed to satisfy constraint: "
              "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
              "ALL_PROJECTED_ATTRIBUTES]")
ATTRIBUTES_TO_GET_MIX = (
    "Can not use both expression and non-expression parameters in the same request: "
    "Non-expression parameters: {AttributesToGet} Expression parameters: {KeyConditionExpression}")

# (row, values beside :p, other fields, the service's message).
UNREADABLE = [
    ("unknown descriptor", {":z": X1}, {}, INVALID_VALUE + EMPTY_AV + " for key :z"),
    ("null", {":z": None}, {}, INVALID_VALUE + NULL_AV + " for key :z"),
    ("no descriptor", {":z": {}}, {}, INVALID_VALUE + EMPTY_AV + " for key :z"),
    ("two descriptors", {":z": {"S": "a", "N": "1"}}, {}, INVALID_VALUE + SEVERAL_AV + " for key :z"),
    ("unknown descriptor in an L", {":z": {"L": [X1]}}, {}, INVALID_VALUE + EMPTY_AV + " for key :z"),
    ("null M member", {":z": {"M": {"k": None}}}, {},
     INVALID_VALUE + NULL_AV + ": k is null for key :z"),
    ("N bob beside S plus X", {":a": S_PLUS_X, ":u": NB}, {}, INVALID_VALUE + NUMERIC + "bob for key :u"),
    ("empty N beside S plus X", {":a": S_PLUS_X, ":u": {"N": ""}}, {},
     INVALID_VALUE + "The parameter cannot be converted to a numeric value for key :u"),
    ("fullwidth one bob beside S plus X", {":a": S_PLUS_X, ":u": {"N": "\uff11bob"}}, {},
     INVALID_VALUE + NUMERIC + "\uff11bob for key :u"),
    ("Limit 0", {":z": X1}, {"Limit": 0}, "1 validation error detected: " + LIMIT_0_AT),
    ("Limit 0 beside null", {":z": None}, {"Limit": 0}, "1 validation error detected: " + LIMIT_0_AT),
    ("Limit 0 and ReturnConsumedCapacity", {":z": X1}, {"Limit": 0, "ReturnConsumedCapacity": "bad"},
     "2 validation errors detected: " + RCC_MSG.removeprefix("1 validation error detected: ")
     + "; " + LIMIT_0_AT),
    ("invalid Select", {":z": X1, ":u": NB}, {"Select": "bad"}, SELECT_MSG),
    ("AttributesToGet", {":z": X1, ":u": NB}, {"AttributesToGet": ["a"]}, ATTRIBUTES_TO_GET_MIX),
    # Beside a second type descriptor, a payload with a fault is named ahead of
    # the more than one datatypes text, whatever order the members are in
    # (measured 2026-11-19).
    ("N bob then S", {":z": {"N": "bob", "S": "x"}}, {}, INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("S then N bob", {":z": {"S": "x", "N": "bob"}}, {}, INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("N 1 then S", {":z": {"N": "1", "S": "x"}}, {}, INVALID_VALUE + SEVERAL_AV + " for key :z"),
    ("S then NS bob", {":z": {"S": "x", "NS": ["bob"]}}, {}, INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("S then L with null", {":z": {"S": "x", "L": [None]}}, {}, INVALID_VALUE + NULL_AV + " for key :z"),
    ("L with N bbb then NS aaa", {":z": {"L": [{"N": "bbb"}], "NS": ["aaa"]}}, {},
     INVALID_VALUE + NUMERIC + "aaa for key :z"),
    ("N bob then S with Limit 0", {":z": {"N": "bob", "S": "x"}}, {"Limit": 0},
     "1 validation error detected: " + LIMIT_0_AT),
    # Beside a second type descriptor, an empty set and a set with a duplicate
    # member are faults too: SS ahead of the numbers, NS after its own numbers
    # and ahead of BS and L (measured 2026-11-24).
    ("SS dup then N 1", {":z": {"SS": ["a", "a"], "N": "1"}}, {}, INVALID_VALUE + SS_DUP + " for key :z"),
    ("SS dup then N bob", {":z": {"SS": ["a", "a"], "N": "bob"}}, {},
     INVALID_VALUE + SS_DUP + " for key :z"),
    ("SS dup then X", {":z": {"SS": ["a", "a"], "X": "1"}}, {}, INVALID_VALUE + SS_DUP + " for key :z"),
    ("SS dup then L with null", {":z": {"SS": ["a", "a"], "L": [None]}}, {},
     INVALID_VALUE + SS_DUP + " for key :z"),
    ("S then L with SS dup", {":z": {"S": "x", "L": [{"SS": ["a", "a"]}]}}, {},
     INVALID_VALUE + SS_DUP + " for key :z"),
    ("NS dup then S", {":z": {"NS": ["1", "1"], "S": "x"}}, {}, INVALID_VALUE + NS_DUP + " for key :z"),
    ("NS dup then N bob", {":z": {"NS": ["1", "1"], "N": "bob"}}, {},
     INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("NS dup then L with N bob", {":z": {"NS": ["1", "1"], "L": [{"N": "bob"}]}}, {},
     INVALID_VALUE + NS_DUP + " for key :z"),
    ("NS bob bob then S", {":z": {"NS": ["bob", "bob"], "S": "x"}}, {},
     INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("NS dup then BS dup", {":z": {"NS": ["1", "1"], "BS": ["YQ==", "YQ=="]}}, {},
     INVALID_VALUE + NS_DUP + " for key :z"),
    ("BS dup then N 1", {":z": {"BS": ["YQ==", "YQ=="], "N": "1"}}, {},
     INVALID_VALUE + INVALID + "Input collection [YQ==, YQ==]of type BS contains duplicates."
     + " for key :z"),
    ("BS dup then N bob", {":z": {"BS": ["YQ==", "YQ=="], "N": "bob"}}, {},
     INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("empty SS then N 1", {":z": {"SS": [], "N": "1"}}, {},
     INVALID_VALUE + INVALID + "An string set  may not be empty for key :z"),
    ("empty NS then S", {":z": {"NS": [], "S": "x"}}, {},
     INVALID_VALUE + INVALID + "An number set  may not be empty for key :z"),
    ("empty BS then N 1", {":z": {"BS": [], "N": "1"}}, {},
     INVALID_VALUE + INVALID + "Binary sets should not be empty for key :z"),
    # A type descriptor with a null payload reads as no payload (measured
    # 2026-11-19).
    ("S null", {":z": {"S": None}}, {}, INVALID_VALUE + EMPTY_AV + " for key :z"),
    ("N null", {":z": {"N": None}}, {}, INVALID_VALUE + EMPTY_AV + " for key :z"),
    ("S null in an L", {":z": {"L": [{"S": None}]}}, {}, INVALID_VALUE + EMPTY_AV + " for key :z"),
    ("S null beside N bob", {":z": {"S": None, "N": "bob"}}, {},
     INVALID_VALUE + NUMERIC + "bob for key :z"),
    ("S null with an invalid Select", {":z": {"S": None}}, {"Select": "bad"}, SELECT_MSG),
    ("S null with Limit 0", {":z": {"S": None}}, {"Limit": 0},
     "1 validation error detected: " + LIMIT_0_AT),
    ("S null with ReturnConsumedCapacity", {":z": {"S": None}}, {"ReturnConsumedCapacity": "bad"},
     RCC_MSG),
    ("S null with AttributesToGet", {":z": {"S": None}}, {"AttributesToGet": ["a"]},
     ATTRIBUTES_TO_GET_MIX),
]


class TestValuesTheServiceCannotReadAsOneType:
    """A value in ExpressionAttributeValues that the service cannot read as one
    type (a null, no type descriptor it knows, more than one, an unknown one
    beside a known one, or a known one with a null payload) is named with its
    placeholder, and beside such a value Select, ReturnConsumedCapacity and
    Limit are reported together, ahead of the parameter mix (measured
    2026-11-11 and 2026-11-19). Beside a second type descriptor, an empty set
    and a set with a duplicate member are named ahead of the more than one
    datatypes text (measured 2026-11-24). boto3 cannot send an unknown
    descriptor or a null, so the bodies go out as written."""

    @pytest.mark.parametrize("row,values,extra,expected", UNREADABLE, ids=[r[0] for r in UNREADABLE])
    def test_rows(self, dynamodb_client, ss_table, row, values, extra, expected):
        status, payload = client_post(dynamodb_client, "Query", {
            "TableName": ss_table, "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": SX, **values}, **extra})
        assert status == 400, payload
        assert payload.get("__type", "").endswith("ValidationException"), payload
        assert payload.get("message", payload.get("Message")) == expected

    def test_the_value_the_service_cannot_read_is_named_beside_n_bob(self, dynamodb_client,
                                                                     ss_table):
        """A value the service cannot read as one type is named ahead of a
        number fault in another value: :z for this body on 28 of 28 requests
        (measured 2026-11-11)."""
        status, payload = client_post(dynamodb_client, "Query", {
            "TableName": ss_table, "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": SX, ":u": NB, ":z": X1}})
        assert status == 400, payload
        assert payload.get("__type", "").endswith("ValidationException"), payload
        assert payload.get("message", payload.get("Message")) == (
            INVALID_VALUE + EMPTY_AV + " for key :z")


SELECT_NOPE = SELECT_MSG.replace("'bad'", "'NOPE'")

# (row, body without TableName, the service's message), measured 2026-11-23.
NO_SHAPE_FAULT = [
    ("Limit 0 beside an unknown descriptor as the key value",
     {"Limit": 0, "ExpressionAttributeValues": {":u": X1}, "KeyConditionExpression": "pk = :u"},
     "1 validation error detected: " + LIMIT_0_AT),
    ("ConsistentRead string with an invalid Select",
     {"ConsistentRead": "true", "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    ("ConsistentRead T with an invalid Select",
     {"ConsistentRead": "T", "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    ("ScanIndexForward string with an invalid Select",
     {"ScanIndexForward": "true", "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    ("ScanIndexForward 0 with an invalid Select",
     {"ScanIndexForward": "0", "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    ("Limit 1.5 with an invalid Select",
     {"Limit": 1.5, "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    # A null member and a null name (measured 2026-11-24).
    ("ScanIndexForward null with an invalid Select",
     {"ScanIndexForward": None, "Select": "NOPE", "KeyConditionExpression": "pk = :p",
      "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    ("null name with an invalid Select",
     {"ExpressionAttributeNames": {"#a": None}, "Select": "NOPE",
      "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": SX}}, SELECT_NOPE),
    ("null name with an invalid ReturnConsumedCapacity",
     {"ExpressionAttributeNames": {"#a": None}, "ReturnConsumedCapacity": "NOPE",
      "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": SX}},
     RCC_MSG.replace("'bad'", "'NOPE'")),
]


class TestMembersTheServiceReadsAreNotShapeFaults:
    """The service reads a ConsistentRead or ScanIndexForward string such as
    "true", "T" or "0" as a boolean and any number in Limit as an integer, and
    an unknown descriptor is a value it cannot read as one type. So none of
    them answers SerializationException, and the check's answer stands
    (measured 2026-11-23). A string such as "on" is a shape fault (see
    SHAPE_FAULTS). The service reads a null member as an absent one and a null
    name as an empty name, which it reports after these checks, so the
    check's answer stands there too (measured 2026-11-24)."""

    @pytest.mark.parametrize("row,body,expected", NO_SHAPE_FAULT,
                             ids=[r[0] for r in NO_SHAPE_FAULT])
    def test_rows(self, dynamodb_client, ss_table, row, body, expected):
        _assert_validation(*client_post(dynamodb_client, "Query", {"TableName": ss_table, **body}),
                           expected)


INVALID_KEY = 'ExpressionAttributeNames contains invalid key: Syntax error; key: "a"'
BAD_NAMES = {"a": "b"}
INVALID_KEY_B = 'ExpressionAttributeNames contains invalid key: Syntax error; key: "b"'

# (row, ExpressionAttributeNames, values beside :p, other members, the
# service's message).
NAMES = [
    ("invalid key beside N bob", BAD_NAMES, {":n": NB}, {}, INVALID_KEY),
    ("empty map beside N bob", {}, {":n": NB}, {}, "ExpressionAttributeNames must not be empty"),
    ("empty name beside N bob", {"#a": ""}, {":n": NB}, {},
     "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a"),
    ("null name beside N bob", {"#a": None}, {":n": NB}, {},
     INVALID_VALUE + NUMERIC + "bob for key :n"),
    ("null name alone", {"#a": None}, {}, {},
     "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a"),
    ("null name ahead of an invalid key", {"#a": None, "b": "x"}, {}, {}, INVALID_KEY_B),
    ("null name and a value ahead of an invalid key", {"#a": None, "#b": "x", "c": "y"}, {}, {},
     'ExpressionAttributeNames contains invalid key: Syntax error; key: "c"'),
    ("null name ahead of a key over 255 bytes", {"#a": None, "#" + "k" * 300: "x"}, {}, {},
     "ExpressionAttributeNames contains invalid key: The expression attribute map contains a "
     "key that is too long; size of key: 301"),
    ("null name beside a duplicate NS", {"#a": None}, {":d": {"NS": ["1", "1"]}}, {},
     INVALID_VALUE + "Input collection contains duplicates for key :d"),
    ("null name beside a duplicate SS", {"#a": None}, {":d": {"SS": ["a", "a"]}}, {},
     INVALID_VALUE + "One or more parameter values were invalid: Input collection [a, a] "
     "contains duplicates. for key :d"),
    ("null name beside an empty SS", {"#a": None}, {":d": {"SS": []}}, {},
     INVALID_VALUE + "One or more parameter values were invalid: An string set  may not be "
     "empty for key :d"),
    ("null name beside a duplicate BS", {"#a": None}, {":d": {"BS": ["YQ==", "YQ=="]}}, {},
     INVALID_VALUE + "One or more parameter values were invalid: Input collection "
     "[YQ==, YQ==]of type BS contains duplicates. for key :d"),
    ("null name beside an invalid Select", {"#a": None}, {}, {"Select": "bad"}, SELECT_MSG),
    ("null name beside an invalid ReturnConsumedCapacity", {"#a": None}, {},
     {"ReturnConsumedCapacity": "bad"}, RCC_MSG),
    ("null name beside Select and ReturnConsumedCapacity", {"#a": None}, {},
     {"Select": "bad", "ReturnConsumedCapacity": "bad"},
     "2 validation errors detected: " + SELECT_MSG.removeprefix("1 validation error detected: ")
     + "; " + RCC_MSG.removeprefix("1 validation error detected: ")),
    ("null name beside Limit 0", {"#a": None}, {}, {"Limit": 0},
     "1 validation error detected: " + LIMIT_0_AT),
    ("null name beside Select and Limit 0", {"#a": None}, {}, {"Select": "bad", "Limit": 0},
     "2 validation errors detected: " + SELECT_MSG.removeprefix("1 validation error detected: ")
     + "; " + LIMIT_0_AT),
    ("null name and N bob beside an invalid Select", {"#a": None}, {":n": NB}, {"Select": "bad"},
     SELECT_MSG),
    ("null name and a key b beside an invalid Select", {"#a": None, "b": "x"}, {},
     {"Select": "bad"}, SELECT_MSG),
    ("null name and a duplicate SS beside an invalid Select", {"#a": None},
     {":d": {"SS": ["a", "a"]}}, {"Select": "bad"}, SELECT_MSG),
    ("null name and an empty SS beside an invalid Select", {"#a": None}, {":d": {"SS": []}},
     {"Select": "bad"}, SELECT_MSG),
    ("null name beside AttributesToGet and an invalid Select", {"#a": None}, {},
     {"AttributesToGet": ["a"], "Select": "bad"}, SELECT_MSG),
    ("null name beside S plus X", {"#a": None}, {":z": S_PLUS_X}, {},
     "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a"),
    # A number fault in one value comes ahead of a set fault in another beside a
    # null name (reviewer measurement on #1617, 2026-12-08).
    ("null name, a duplicate NS beside N bob", {"#a": None},
     {":a": {"NS": ["1", "1"]}, ":b": NB}, {}, INVALID_VALUE + NUMERIC + "bob for key :b"),
    ("null name, an empty SS beside N bob", {"#a": None}, {":a": {"SS": []}, ":b": NB}, {},
     INVALID_VALUE + NUMERIC + "bob for key :b"),
    ("null name, a duplicate BS beside N bob", {"#a": None},
     {":a": {"BS": ["YQ==", "YQ=="]}, ":b": NB}, {}, INVALID_VALUE + NUMERIC + "bob for key :b"),
    ("null name, a duplicate NS beside a list with N bob", {"#a": None},
     {":a": {"NS": ["1", "1"]}, ":b": {"L": [NB]}}, {},
     INVALID_VALUE + NUMERIC + "bob for key :b"),
    ("invalid key beside a duplicate NS", BAD_NAMES, {":d": {"NS": ["1", "1"]}}, {}, INVALID_KEY),
    ("invalid key beside an invalid Select", BAD_NAMES, {}, {"Select": "bad"}, INVALID_KEY),
    ("Limit 0 beside an invalid key", BAD_NAMES, {}, {"Limit": 0}, LIMIT_MSG),
    ("ReturnConsumedCapacity beside an invalid key", BAD_NAMES, {},
     {"ReturnConsumedCapacity": "bad"}, RCC_MSG),
    ("AttributesToGet beside an invalid key", BAD_NAMES, {}, {"AttributesToGet": ["a"]},
     ATTRIBUTES_TO_GET_MIX),
    ("invalid key beside an unknown descriptor", BAD_NAMES, {":x": X1}, {}, INVALID_KEY),
    ("invalid key beside no descriptor", BAD_NAMES, {":x": {}}, {}, INVALID_KEY),
    ("invalid key beside two descriptors", BAD_NAMES, {":v": {"N": "1", "S": "x"}}, {}, INVALID_KEY),
    ("Limit 0 beside an unknown descriptor and an invalid key", BAD_NAMES, {":x": X1},
     {"Limit": 0}, "1 validation error detected: " + LIMIT_0_AT),
    ("Select beside an unknown descriptor and an invalid key", BAD_NAMES, {":x": X1},
     {"Select": "bad"}, SELECT_MSG),
    ("ReturnConsumedCapacity beside an unknown descriptor and an invalid key", BAD_NAMES,
     {":x": X1}, {"ReturnConsumedCapacity": "bad"}, RCC_MSG),
    ("AttributesToGet beside an unknown descriptor and an invalid key", BAD_NAMES, {":x": X1},
     {"AttributesToGet": ["a"]}, ATTRIBUTES_TO_GET_MIX),
    ("empty name beside an unknown descriptor", {"#a": ""}, {":x": X1}, {},
     INVALID_VALUE + EMPTY_AV + " for key :x"),
    ("empty name and invalid key beside an unknown descriptor", {"#a": "", "b": "c"}, {":x": X1},
     {}, 'ExpressionAttributeNames contains invalid key: Syntax error; key: "b"'),
]

# (row, ExpressionAttributeNames, ExpressionAttributeValues or None, the
# service's message), with KeyConditions and no KeyConditionExpression.
NAMES_WITHOUT_AN_EXPRESSION = [
    ("invalid key alone", BAD_NAMES, None, INVALID_KEY),
    ("invalid key beside S x", BAD_NAMES, {":v": SX}, INVALID_KEY),
    ("invalid key beside N bob", BAD_NAMES, {":v": NB}, INVALID_KEY),
    ("valid key beside N bob", {"#a": "a"}, {":v": NB}, NUMERIC + "bob"),
]


EMPTY_NAME = "ExpressionAttributeNames contains invalid value: Empty attribute name for key "

# (first member, second member, the placeholder the service names), each pair
# sent in both member orders. The answer does not depend on the order, and
# neither sorted order nor the first or last of them fits every pair.
EMPTY_NAME_PAIRS = [
    (("#a", None), ("#b", None), "#a"),
    (("#a", None), ("#b", ""), "#a"),
    (("#a", ""), ("#b", None), "#a"),
    (("#z", None), ("#a", None), "#a"),
    (("#c", None), ("#b", ""), "#c"),
]


def _assert_validation(status, payload, expected):
    assert status == 400, payload
    assert payload.get("__type", "").endswith("ValidationException"), payload
    assert payload.get("message", payload.get("Message")) == expected


class TestExpressionAttributeNamesOrder:
    """With readable values, the ExpressionAttributeNames checks (an empty
    map, a key that is not `#` and a name, a key over 255 bytes, an empty
    name) are reported after Limit, ReturnConsumedCapacity and the parameter
    mix, and ahead of the number check, a duplicate set member and Select.
    Beside a value the service cannot read as one type, the key checks and
    the empty map are reported after the Select, ReturnConsumedCapacity and
    Limit step and the mix, and ahead of the value, and an empty name after
    it. The answers are the same in either member order (measured
    2026-11-19). Each body is sent with ExpressionAttributeNames ahead of the
    other members and after them."""

    @pytest.mark.parametrize("names_first", [True, False], ids=["names first", "names last"])
    @pytest.mark.parametrize("row,names,values,extra,expected", NAMES, ids=[r[0] for r in NAMES])
    def test_rows(self, dynamodb_client, ss_table, row, names, values, extra, expected,
                  names_first):
        rest = {"ExpressionAttributeValues": {":p": SX, **values}, **extra}
        names_member = {"ExpressionAttributeNames": names}
        body = {"TableName": ss_table, "KeyConditionExpression": "pk = :p",
                **(names_member | rest if names_first else rest | names_member)}
        _assert_validation(*client_post(dynamodb_client, "Query", body), expected)

    @pytest.mark.parametrize("names_first", [True, False], ids=["names first", "names last"])
    @pytest.mark.parametrize("row,names,values,expected", NAMES_WITHOUT_AN_EXPRESSION,
                             ids=[r[0] for r in NAMES_WITHOUT_AN_EXPRESSION])
    def test_rows_without_an_expression(self, dynamodb_client, ss_table, row, names, values,
                                        expected, names_first):
        rest = {"KeyConditions": LEGACY_PK}
        if values is not None:
            rest["ExpressionAttributeValues"] = values
        names_member = {"ExpressionAttributeNames": names}
        body = {"TableName": ss_table,
                **(names_member | rest if names_first else rest | names_member)}
        _assert_validation(*client_post(dynamodb_client, "Query", body), expected)


class TestWhichEmptyNameIsNamed:
    """Several empty or null names answer one placeholder, in either member
    order (measured by the reviewers of #1617 on 2026-12-07 and 2026-12-08)."""

    @pytest.mark.parametrize("swap", [False, True], ids=["as listed", "swapped"])
    @pytest.mark.parametrize("first,second,named", EMPTY_NAME_PAIRS,
                             ids=[f"{a[0]} {a[1]!r} {b[0]} {b[1]!r}" for a, b, _ in EMPTY_NAME_PAIRS])
    def test_pairs(self, dynamodb_client, ss_table, first, second, named, swap):
        pair = [second, first] if swap else [first, second]
        body = {"TableName": ss_table, "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": SX}, "ExpressionAttributeNames": dict(pair)}
        _assert_validation(*client_post(dynamodb_client, "Query", body), EMPTY_NAME + named)


class TestNullNameBesideAnInvalidStartKey:
    """An ExclusiveStartKey with an empty AttributeValue answers its own text
    beside a null name, not the empty name (measured by the reviewers of #1617
    on 2026-12-08). The service words it "The provided starting key is
    invalid: Supplied AttributeValue is empty, ..."; extenddb answers the
    deserializer's text without the first part, so the row matches the part
    both share."""

    @pytest.mark.parametrize("names_first", [True, False], ids=["names first", "names last"])
    def test_start_key(self, dynamodb_client, ss_table, names_first):
        rest = {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": SX},
                "ExclusiveStartKey": {"pk": {}}}
        names_member = {"ExpressionAttributeNames": {"#a": None}}
        body = {"TableName": ss_table,
                **(names_member | rest if names_first else rest | names_member)}
        status, payload = client_post(dynamodb_client, "Query", body)
        assert status == 400, payload
        assert payload.get("__type", "").endswith("ValidationException"), payload
        message = payload.get("message", payload.get("Message"))
        assert EMPTY_AV in message, payload
        assert "Empty attribute name" not in message, payload

    @pytest.mark.parametrize("names_first", [True, False], ids=["names first", "names last"])
    def test_unknown_descriptor_in_the_start_key(self, dynamodb_client, ss_table, names_first):
        """Answered as before #1520, a SerializationException about the
        descriptor (not measured on the service)."""
        rest = {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": SX},
                "ExclusiveStartKey": {"pk": {"X": "1"}}}
        names_member = {"ExpressionAttributeNames": {"#a": None}}
        body = {"TableName": ss_table,
                **(names_member | rest if names_first else rest | names_member)}
        status, payload = client_post(dynamodb_client, "Query", body)
        assert status == 400, payload
        assert payload.get("__type", "").endswith("SerializationException"), payload
        assert "type descriptor" in payload.get("message", payload.get("Message", "")), payload


class TestEmptyNamesWithoutANullKeepThePlainAnswer:
    """Names that are empty strings, with no null, answer as before #1520 whatever
    value is beside them: the placeholder the plain names check names. This pins
    the answer of the build before this change (the first by placeholder), not a
    measurement of the service. Run on a server whose maps keep document order
    (the MongoDB build) the answer follows the written order."""

    @pytest.mark.parametrize("value", [None, S_PLUS_X], ids=["no other value", "S plus X"])
    @pytest.mark.parametrize("names,named", [
        ({"#c": "", "#b": ""}, "#b"), ({"#b": "", "#c": ""}, "#b"),
        ({"#b": "", "#d": ""}, "#b"), ({"#d": "", "#b": ""}, "#b"),
    ], ids=lambda v: str(v))
    def test_pairs(self, dynamodb_client, ss_table, names, named, value):
        values = {":p": SX} if value is None else {":p": SX, ":z": value}
        body = {"TableName": ss_table, "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": values, "ExpressionAttributeNames": names}
        _assert_validation(*client_post(dynamodb_client, "Query", body), EMPTY_NAME + named)
