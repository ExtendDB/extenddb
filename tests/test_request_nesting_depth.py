# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A deeply nested request body is parsed and answered by the depth that
applies, not refused by the JSON parser.

The JSON deserializer used to refuse any body nested 128 or more structural
levels deep with a SerializationException, so a request whose attribute nested
past that never reached the nesting-depth check. Amazon DynamoDB parses such a
request and answers with the document nesting "Nesting Levels have exceeded
supported limits..." ValidationException. It has no fixed ceiling: a PutItem
attribute of up to 1500 single-key wrappers (about 3000 JSON levels) got that
ValidationException on every send that was a 400, from 1700 wrappers the answer
varied from request to request between it and a message-less
SerializationException, and 5000 wrappers and deeper got the
SerializationException on every send. A few sends at 1500 wrappers and deeper
were a 500 InternalFailure instead (us-east-1, 2026-11-12 and 2026-11-13, 24 or
more sends per depth across several windows).

Dual-target: runs against the service and against ExtendDB on every backend.

Bodies shallow enough for the client library to serialize without hitting its
own recursion limit use boto3 directly; deeper bodies are built as raw JSON and
signed, so no client library recurses to produce them.

Before authentication the service checks only a body's syntax, at every depth:
a deep body with a syntax fault is a SerializationException unsigned or badly
signed, and a complete deep body gets the authentication error (us-east-1,
2026-11-19). That check is looser than JSON's grammar in three lexemes: a
number such as `01`, `1.`, `1e` or `-`, the escape `\\u12G4`, and NUL, VT or FF
between tokens all reach authentication (us-east-1, 2026-11-24).
"""

from __future__ import annotations

import json
import sys
import time
import uuid

import boto3
import pytest
import requests
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table
from raw_signed_request import client_post, signed_post

NEST = "Nesting Levels have exceeded supported limits"
NEST_FULL = (
    "Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)
SERIALIZATION_TYPE = "com.amazon.coral.service#SerializationException"
LEAF = '{"S":"leaf"}'

# Leaves the service's check before authentication passes (us-east-1, at 63 and
# 20000 wrappers, 2 of 2 sends each: unsigned
# MissingAuthenticationTokenException, badly signed InvalidSignatureException).
# On 2026-11-24, leaves JSON's grammar refuses: the numbers `01`, `1.`, `1e` and
# `-`, the escape `\u12G4`, and form feed, NUL and vertical tab before a value.
# On 2026-11-25, the edges of the looser rules: the numbers `1+`, `1e+5` and
# `1.eE-+`, whose `+` is a number byte, and the escape `\ugggg`, whose `g` is
# the highest byte the service takes after `\u`.
LOOSE_LEAVES = {
    "number-01": '{"S":01}',
    "number-1.": '{"S":1.}',
    "number-1e": '{"S":1e}',
    "number-minus": '{"S":-}',
    "escape-u12G4": '{"S":"le\\u12G4af"}',
    "form-feed-before-value": '{"S":\x0c"leaf"}',
    "nul-before-value": '{"S":\x00"leaf"}',
    "vertical-tab-before-value": '{"S":\x0b"leaf"}',
    "number-1+": '{"S":1+}',
    "number-1e+5": '{"S":1e+5}',
    "number-1.eE-+": '{"S":1.eE-+}',
    "escape-ugggg": '{"S":"le\\uggggaf"}',
}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture
def deep_recursion():
    """botocore serializes a nested dict recursively; lift CPython's limit for a
    case that builds a deep Item through boto3, and restore it afterwards."""
    previous = sys.getrecursionlimit()
    sys.setrecursionlimit(10_000)
    yield
    sys.setrecursionlimit(previous)


def _deep(wrappers: int, leaf: dict | None = None) -> dict:
    """`wrappers` single-key maps around `leaf`, a string leaf by default:
    depth 1 is `{"M":{"n":{"S":"leaf"}}}`."""
    value: dict = leaf or {"S": "leaf"}
    for _ in range(wrappers):
        value = {"M": {"n": value}}
    return value


def _put_error(client, table_name: str, data: dict) -> dict:
    with pytest.raises(ClientError) as exc_info:
        client.put_item(TableName=table_name, Item={"pk": {"S": "k"}, "data": data})
    return exc_info.value.response["Error"]


def _raw_put_body(table_name: str, pk: str, wrappers: int, leaf: str = LEAF) -> bytes:
    """A PutItem body whose `data` attribute is `wrappers` single-key maps around
    `leaf`, a string leaf unless a row puts a fault there, assembled as raw JSON
    so nothing recurses to build it."""
    data = '{"M":{"n":' * wrappers + leaf + "}}" * wrappers
    return (
        '{"TableName":'
        + json.dumps(table_name)
        + ',"Item":{"pk":{"S":'
        + json.dumps(pk)
        + '},"data":'
        + data
        + "}}"
    ).encode("utf-8")


def _raw_put(dynamodb_client, table_name: str, pk: str, wrappers: int):
    """Sign and POST a raw deep PutItem body with the caller's own credentials.

    Sent up to three times while the answer is a 500. The service gives a deep
    body a 500 InternalFailure now and then (1500 wrappers: 2 of 56 sends; 2000:
    1 of 37; 2598: 2 of 48; us-east-1, 2026-11-13), and the client library
    retries a 500 by default, so the boto3 cases in this file never see one.
    """
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    body = _raw_put_body(table_name, pk, wrappers)
    for attempt in range(3):
        if attempt:
            time.sleep(attempt)
        resp = signed_post(
            dynamodb_client.meta.endpoint_url,
            frozen.access_key,
            frozen.secret_key,
            dynamodb_client.meta.region_name,
            "PutItem",
            body,
            session_token=frozen.token,
        )
        if resp.status_code != 500:
            break
    return resp


def _is_nesting_validation_error(err: dict) -> bool:
    return err["__type"].endswith("ValidationException") and err["message"] == NEST_FULL


def _is_messageless_serialization_error(err: dict) -> bool:
    return err == {"__type": SERIALIZATION_TYPE}


def test_an_attribute_within_the_limit_is_stored(dynamodb_client, table):
    # Positive control: 31 wrappers (leaf at level 32) is within the document
    # limit and is stored, so the parse change did not break the accept path.
    dynamodb_client.put_item(
        TableName=table, Item={"pk": {"S": "ok31"}, "data": _deep(31)}
    )


def test_a_63_level_attribute_is_a_nesting_validation_error(
    dynamodb_client, table, deep_recursion
):
    # 63 wrappers nests the request just past the 128 structural level parse
    # limit. The server must read it and answer with the nesting
    # ValidationException, not a SerializationException.
    err = _put_error(dynamodb_client, table, _deep(63))
    assert err["Code"] == "ValidationException", err
    assert err["Message"] == NEST_FULL, err


def test_an_attribute_far_past_the_parse_limit_still_validates(
    dynamodb_client, table, deep_recursion
):
    # Well past the old parse limit and within the request depth ceiling: still
    # a nesting ValidationException, never a parse failure.
    err = _put_error(dynamodb_client, table, _deep(120))
    assert err["Code"] == "ValidationException", err
    assert NEST in err["Message"], err


@pytest.mark.parametrize("wrappers", [300, 1000, 1500])
def test_a_deep_body_the_service_always_validates_is_a_nesting_error(
    dynamodb_client, table, wrappers
):
    # Up to 1500 wrappers the service's 400 was the document nesting
    # ValidationException on every send (1500 wrappers: 102 of 104 sends across
    # 2026-11-12 and 2026-11-13, the other 2 a 500 that _raw_put retries); from
    # 1700 wrappers the answer varies. Built as raw JSON so the client does not
    # recurse.
    resp = _raw_put(dynamodb_client, table, f"deep{wrappers}", wrappers)
    assert resp.status_code == 400, resp.text
    assert _is_nesting_validation_error(resp.json()), resp.text


@pytest.mark.parametrize("wrappers", [2000, 2598])
def test_a_body_in_the_varying_band_gets_one_of_the_two_answers(
    dynamodb_client, table, wrappers
):
    # From 1700 wrappers the service's answer varies per request: the nesting
    # ValidationException or the message-less SerializationException (2000
    # wrappers: 23 and 1 of 24 in one set of windows, 17 and 14 of 32 in
    # another). 2598 wrappers is the deepest body the server's ceiling admits;
    # it parses it and answers the ValidationException.
    resp = _raw_put(dynamodb_client, table, f"deep{wrappers}", wrappers)
    assert resp.status_code == 400, resp.text
    err = resp.json()
    assert _is_nesting_validation_error(err) or _is_messageless_serialization_error(
        err
    ), err


def test_a_body_far_past_the_ceiling_is_a_messageless_serialization_error(
    dynamodb_client, table
):
    # Far past any depth the service parses (5000 wrappers and deeper were
    # refused on every send). It answers HTTP 400 with the SerializationException
    # type and no message field at all.
    resp = _raw_put(dynamodb_client, table, "huge", 20_000)
    assert resp.status_code == 400, resp.text
    assert _is_messageless_serialization_error(resp.json()), resp.text


def _unauthenticated_post(
    dynamodb_client, endpoint_url, body: bytes, signing: str, operation="PutItem"
):
    """POST a raw `operation` body with no Authorization header ("unsigned"),
    signed with the caller's access key and a wrong secret key
    ("bad-signature"), or signed for an access key that does not exist
    ("unknown-key")."""
    endpoint = dynamodb_client.meta.endpoint_url
    if signing == "unsigned":
        return requests.post(
            endpoint,
            data=body,
            headers={
                "X-Amz-Target": f"DynamoDB_20120810.{operation}",
                "Content-Type": "application/x-amz-json-1.0",
            },
            # ExtendDB serves a self-signed certificate; the service does not.
            verify=endpoint_url is None,
            timeout=30,
        )
    if signing == "unknown-key":
        # Not the documented example key: dev mode seeds that pair as a
        # working credential.
        return signed_post(
            endpoint,
            "AKIAEXAMPLEEXAMPLE01",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            dynamodb_client.meta.region_name,
            operation,
            body,
        )
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    secret = frozen.secret_key
    wrong_secret = secret[:-1] + ("A" if secret[-1] != "A" else "B")
    return signed_post(
        endpoint,
        frozen.access_key,
        wrong_secret,
        dynamodb_client.meta.region_name,
        operation,
        body,
        session_token=frozen.token,
    )


@pytest.mark.parametrize("signing", ["unsigned", "bad-signature"])
@pytest.mark.parametrize(
    "wrappers, leaf",
    [
        pytest.param(None, None, id="x-then-6000-openers"),
        pytest.param(63, None, id="truncated-63"),
        pytest.param(200, None, id="truncated-200"),
        pytest.param(2000, None, id="truncated-2000"),
        pytest.param(20000, None, id="truncated-20000"),
        pytest.param(200, '{"S":"le\\u"}', id="u-before-closing-quote"),
        pytest.param(200, '{"S":\x01"leaf"}', id="soh-before-value"),
        pytest.param(200, '{"S":tru}', id="tru"),
        pytest.param(200, '{"S" "leaf"}', id="missing-colon"),
        pytest.param(200, '{"S":"leaf" "T":"x"}', id="missing-comma"),
        pytest.param(200, '{"S":"le\x01af"}', id="control-byte-in-string"),
        pytest.param(200, '{"S":"le\\qaf"}', id="unknown-escape"),
        pytest.param(63, '{"S":+1}', id="plus-sign-63"),
        pytest.param(20000, '{"S":+1}', id="plus-sign-20000"),
        pytest.param(63, '{"S":.5}', id="point-first-63"),
        pytest.param(20000, '{"S":.5}', id="point-first-20000"),
        pytest.param(63, '{"S":"le\\u000/af"}', id="escape-u000-slash-63"),
        pytest.param(20000, '{"S":"le\\u000/af"}', id="escape-u000-slash-20000"),
        pytest.param(63, '{"S":"le\\u000haf"}', id="escape-u000h-63"),
        pytest.param(20000, '{"S":"le\\u000haf"}', id="escape-u000h-20000"),
    ],
)
def test_a_malformed_deep_body_is_refused_before_authentication(
    dynamodb_client, endpoint_url, table, wrappers, leaf, signing
):
    # Each body nests past the 127 levels ExtendDB parses before
    # authentication and has a syntax fault: `x` before the openers, the body
    # without its last byte, or the fault in the leaf. The service answers
    # each with a 400 SerializationException and no message field, unsigned
    # and badly signed (2 of 2 sends per body and signing, us-east-1: the
    # first five rows 2026-11-19, the control byte and the unknown escape
    # 2026-11-20, the other five at 200 wrappers 2026-11-24, and the last
    # eight 2026-11-25: a number that starts with `+` or `.`, and `/` and `h`,
    # the bytes on either side of the range the service takes after `\u`).
    if wrappers is None:
        body = b"x" + b"[" * 6000
    elif leaf is None:
        body = _raw_put_body(table, "malformed", wrappers)[:-1]
    else:
        body = _raw_put_body(table, "malformed", wrappers, leaf)
    resp = _unauthenticated_post(dynamodb_client, endpoint_url, body, signing)
    assert resp.status_code == 400, resp.text
    assert _is_messageless_serialization_error(resp.json()), resp.text


@pytest.mark.parametrize("signing", ["unsigned", "bad-signature"])
@pytest.mark.parametrize(
    "wrappers, leaf, tail",
    [
        pytest.param(63, LEAF, b"", id="complete-63"),
        pytest.param(2000, LEAF, b"", id="complete-2000"),
        pytest.param(20000, LEAF, b"", id="complete-20000"),
        pytest.param(2000, LEAF, b"x", id="complete-2000-then-x"),
    ]
    + [
        pytest.param(wrappers, leaf, b"", id=f"{name}-{wrappers}")
        for wrappers in (63, 20000)
        for name, leaf in LOOSE_LEAVES.items()
    ],
)
def test_a_complete_deep_body_reaches_authentication(
    dynamodb_client, endpoint_url, table, wrappers, leaf, tail, signing
):
    # The check before authentication reads one complete JSON value at any
    # depth and ignores bytes after it, as the service's does, and passes each
    # leaf of LOOSE_LEAVES: unsigned, each body is
    # MissingAuthenticationTokenException, and badly signed
    # InvalidSignatureException (2 of 2 sends each, us-east-1, 2026-11-19 for
    # the first four rows, and for the rest the dates LOOSE_LEAVES gives).
    body = _raw_put_body(table, "unauthenticated", wrappers, leaf) + tail
    resp = _unauthenticated_post(dynamodb_client, endpoint_url, body, signing)
    assert resp.status_code == 400, resp.text
    expected = (
        "MissingAuthenticationToken"
        if signing == "unsigned"
        else "InvalidSignatureException"
    )
    assert resp.json()["__type"].startswith(
        f"com.amazon.coral.service#{expected}"
    ), resp.text


def _lists(levels: int) -> list:
    """`levels` nested JSON arrays, the innermost one empty."""
    value: list = []
    for _ in range(levels - 1):
        value = [value]
    return value


EXPECTED_33 = {"a": {"Value": _deep(33)}}

# Members beside an `Expected` value that make a PutItem, UpdateItem or
# DeleteItem body 128 JSON levels deep or more, and the operations that read
# the member. The service sends the nesting text without `1 validation error
# detected: ` only when the members that the operation reads hold 128 levels
# or more; an `Expected` value of 33 maps holds 70. The rows: a member that no
# operation reads (`Zzz`), at the top level or in the entry; an
# `AttributeValueList` member of 61 maps (127 levels) beside such a member; and
# `Key`, `Item` and `AttributeUpdates` values of 63 maps, which only some of
# the three operations read (us-east-1, 2026-12-14, 2 of 2 sends per row and
# operation, on a table name that no table carries).
READ_MEMBER_ROWS = [
    pytest.param({"Zzz": _lists(127)}, EXPECTED_33, (), id="unknown-member-128-levels"),
    pytest.param({"Zzz": _lists(130)}, EXPECTED_33, (), id="unknown-member-131-levels"),
    pytest.param(
        {}, {"a": {"Value": _deep(33), "Zzz": _lists(127)}}, (), id="unknown-member-in-the-entry"
    ),
    pytest.param(
        {"Zzz": _lists(127)},
        {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [_deep(61)]}},
        (),
        id="list-member-127-levels-beside-an-unknown-member",
    ),
    pytest.param(
        {"Key": {"pk": _deep(63), "sk": {"S": "1"}}},
        EXPECTED_33,
        ("UpdateItem", "DeleteItem"),
        id="key-maps-63",
    ),
    pytest.param(
        {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "d": _deep(63)}},
        EXPECTED_33,
        ("PutItem",),
        id="item-maps-63",
    ),
    pytest.param(
        {"AttributeUpdates": {"c": {"Action": "PUT", "Value": _deep(63)}}},
        EXPECTED_33,
        ("UpdateItem",),
        id="attribute-updates-maps-63",
    ),
]


@pytest.mark.parametrize("operation", ["PutItem", "UpdateItem", "DeleteItem"])
@pytest.mark.parametrize(("members", "expected", "bare_on"), READ_MEMBER_ROWS)
def test_only_the_members_read_drop_the_prefix_of_the_nesting_text(
    dynamodb_client, operation, members, expected, bare_on
):
    # Sent as a raw body: no client library sends a member that the operation
    # does not have.
    key = {"pk": {"S": "a"}, "sk": {"S": "1"}}
    body = {
        "TableName": "extenddb-test-missing-" + uuid.uuid4().hex[:12],
        ("Item" if operation == "PutItem" else "Key"): key,
        "Expected": expected,
    }
    if operation == "UpdateItem":
        body["AttributeUpdates"] = {"c": {"Action": "PUT", "Value": {"S": "z"}}}
    body.update(members)
    status, answer = client_post(dynamodb_client, operation, body)
    message = NEST_FULL if operation in bare_on else "1 validation error detected: " + NEST_FULL
    assert status == 400, answer
    assert (
        answer.get("__type", "").split("#")[-1],
        answer.get("message", answer.get("Message")),
    ) == ("ValidationException", message), answer


def _clause(value: str, member: str, constraint: str) -> str:
    return f"Value '{value}' at '{member}' failed to satisfy constraint: {constraint}"


def _value_set(value: str, member: str, values: list[str]) -> str:
    return _clause(value, member, f"Member must satisfy enum value set: [{', '.join(values)}]")


def _null(member: str) -> str:
    return f"Value null at '{member}' failed to satisfy constraint: Member must not be null"


def _faults(*clauses: str) -> str:
    count = len(clauses)
    return f"{count} validation error{'' if count == 1 else 's'} detected: " + "; ".join(clauses)


def _name(value: str, constraint: str) -> str:
    return _clause(value, "tableName", constraint)


# The member faults as the service words them in its older form.
RV = _value_set("BOGUS", "returnValues", ["ALL_NEW", "UPDATED_OLD", "ALL_OLD", "NONE", "UPDATED_NEW"])
CO = _value_set("XOR", "conditionalOperator", ["OR", "AND"])
RCC = _value_set("BOGUS", "returnConsumedCapacity", ["INDEXES", "TOTAL", "NONE"])
RICM = _value_set("BOGUS", "returnItemCollectionMetrics", ["SIZE", "NONE"])
RVOCCF = _value_set("BOGUS", "returnValuesOnConditionCheckFailure", ["ALL_OLD", "NONE"])
SHORT = "Member must have length greater than or equal to 3"
LONG = "Member must have length less than or equal to 255"
PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
EMPTY = "Member must have length greater than or equal to 1"
MEMBER_LONG = "Member must have length less than or equal to 1024"

XOR = {"ConditionalOperator": "XOR"}
BAD_RV = {"ReturnValues": "BOGUS"}
BAD_RCC = {"ReturnConsumedCapacity": "BOGUS"}
BAD_RICM = {"ReturnItemCollectionMetrics": "BOGUS"}
BAD_RVOCCF = {"ReturnValuesOnConditionCheckFailure": "BOGUS"}
ALL_BAD = {**XOR, **BAD_RV, **BAD_RCC, **BAD_RICM, **BAD_RVOCCF}
LEFT_OUT = object()
EMOJI = "\U0001f600"
OPS = ("PutItem", "UpdateItem", "DeleteItem")


def _two_entries(wrappers: int) -> dict:
    return {"a": {"Value": _deep(wrappers)}, "b": {"Value": {"S": "x"}}}


def _operator(entry: str) -> str:
    return _value_set(
        "BOGUS",
        f"expected.{entry}.member.comparisonOperator",
        ["IN", "NULL", "BETWEEN", "LT", "NOT_CONTAINS", "EQ", "GT", "NOT_NULL", "NE", "LE"]
        + ["BEGINS_WITH", "GE", "CONTAINS"],
    )


def _action(entry: str, value: str = "BOGUS") -> str:
    return _value_set(value, f"attributeUpdates.{entry}.member.action", ["ADD", "DELETE", "PUT"])


def _entries_bad_operator(*entries: str) -> dict:
    """The deep value in `data`, then entries whose operator is `BOGUS`."""
    bad = {"ComparisonOperator": "BOGUS", "AttributeValueList": [{"S": "a"}]}
    return {"data": {"Value": _deep(100)}, **{entry: dict(bad) for entry in entries}}


def _bad_actions(*entries: str) -> dict:
    return {entry: {"Action": "BOGUS", "Value": {"S": "x"}} for entry in entries}


def _item_x(value) -> dict:
    """The key, and `value` as the attribute `x`."""
    return {"pk": {"S": "a"}, "sk": {"S": "1"}, "x": value}


def _expected_e(entry: dict) -> dict:
    """The base `Expected` value, and `entry` as the entry `e`."""
    return {"data": {"Value": _deep(100)}, "other": {"Value": {"S": "a"}}, "e": entry}


UNKNOWN = {"X": "a"}


# The service's texts for a member of the wrong JSON type.
NOT_A_STRING = ("SerializationException", "NUMBER_VALUE cannot be converted to String")
FIELD_TYPE = ("SerializationException", "Unexpected field type")
VALUE_TYPE = ("SerializationException", "Unexpected value type in payload")
ACCESS_DENIED = ("AccessDeniedException", "Access is denied")
# Replaced with a table ARN of an account that no one holds.
OTHER_ACCOUNT = object()


# PutItem, UpdateItem and DeleteItem bodies that the service reads in its older
# form, and its answer. Each body names a table that no table carries, holds
# the key as its `Item` or `Key` and the `Expected` value
# `{"data": {"Value": <100 maps>}, "other": {"Value": {"S": "a"}}}` (204 JSON
# levels), with the row's members on top; LEFT_OUT leaves a member out. The
# service lists every member fault in one message, in a fixed order for each
# operation. A missing or empty table name, and one over 1024 code points,
# is a member fault in that order. Any other fault of the name is checked
# only when every member passes, with the length in UTF-16 code units. The
# rows of 61 maps (126 levels) are read in the newer form.
# Measured in us-east-1 on 2026-12-17, 2 of 2 sends per row.
OLDER_FORM_ROWS = [
    pytest.param("PutItem", {**XOR, **BAD_RV}, _faults(RV, CO), id="put-xor-rv"),
    pytest.param(
        "PutItem", {**XOR, **BAD_RV, **BAD_RCC}, _faults(RV, CO, RCC), id="put-xor-rv-rcc"
    ),
    pytest.param(
        "PutItem", {**XOR, **BAD_RV, **BAD_RICM}, _faults(RV, CO, RICM), id="put-xor-rv-ricm"
    ),
    pytest.param("PutItem", {**BAD_RV, **BAD_RCC}, _faults(RV, RCC), id="put-rv-rcc"),
    pytest.param(
        "PutItem",
        {**XOR, "ReturnValues": "NONE", **BAD_RCC},
        _faults(CO, RCC),
        id="put-xor-rv-none-rcc",
    ),
    pytest.param("PutItem", ALL_BAD, _faults(RV, CO, RVOCCF, RCC, RICM), id="put-all-bad"),
    pytest.param(
        "PutItem",
        {**ALL_BAD, "Item": LEFT_OUT},
        _faults(RV, CO, _null("item"), RVOCCF, RCC, RICM),
        id="put-all-bad-no-item",
    ),
    pytest.param(
        "PutItem", {"Item": None, **BAD_RV}, _faults(RV, _null("item")), id="put-null-item-rv"
    ),
    pytest.param("UpdateItem", {**XOR, **BAD_RV}, _faults(RV, CO), id="update-xor-rv"),
    pytest.param(
        "UpdateItem", {**XOR, **BAD_RV, **BAD_RCC}, _faults(RCC, RV, CO), id="update-xor-rv-rcc"
    ),
    pytest.param(
        "UpdateItem",
        {**XOR, **BAD_RV, **BAD_RICM},
        _faults(RV, CO, RICM),
        id="update-xor-rv-ricm",
    ),
    pytest.param(
        "UpdateItem",
        {**XOR, **BAD_RV, **BAD_RCC, **BAD_RICM},
        _faults(RCC, RV, CO, RICM),
        id="update-xor-rv-rcc-ricm",
    ),
    pytest.param("UpdateItem", ALL_BAD, _faults(RCC, RV, CO, RVOCCF, RICM), id="update-all-bad"),
    pytest.param(
        "UpdateItem",
        {**ALL_BAD, "Key": LEFT_OUT},
        _faults(RCC, RV, CO, RVOCCF, RICM, _null("key")),
        id="update-all-bad-no-key",
    ),
    pytest.param(
        "UpdateItem",
        {**XOR, **BAD_RV, "Key": LEFT_OUT},
        _faults(RV, CO, _null("key")),
        id="update-xor-rv-no-key",
    ),
    pytest.param(
        "UpdateItem",
        {**XOR, **BAD_RV, "Key": None},
        _faults(RV, CO, _null("key")),
        id="update-xor-rv-null-key",
    ),
    pytest.param("DeleteItem", {**XOR, **BAD_RV}, _faults(RV, CO), id="delete-xor-rv"),
    pytest.param(
        "DeleteItem", {**XOR, **BAD_RV, **BAD_RCC}, _faults(RV, CO, RCC), id="delete-xor-rv-rcc"
    ),
    pytest.param(
        "DeleteItem",
        {**XOR, **BAD_RV, **BAD_RICM},
        _faults(RV, CO, RICM),
        id="delete-xor-rv-ricm",
    ),
    pytest.param(
        "DeleteItem",
        {**XOR, **BAD_RV, **BAD_RCC, **BAD_RICM},
        _faults(RV, CO, RCC, RICM),
        id="delete-xor-rv-rcc-ricm",
    ),
    pytest.param(
        "DeleteItem",
        {**XOR, **BAD_RV, **BAD_RVOCCF},
        _faults(RV, CO, RVOCCF),
        id="delete-xor-rv-rvoccf",
    ),
    pytest.param("DeleteItem", ALL_BAD, _faults(RV, CO, RVOCCF, RCC, RICM), id="delete-all-bad"),
    pytest.param(
        "DeleteItem",
        {**ALL_BAD, "Key": LEFT_OUT},
        _faults(RV, CO, RVOCCF, RCC, RICM, _null("key")),
        id="delete-all-bad-no-key",
    ),
    pytest.param(
        "DeleteItem", {**XOR, "Key": None}, _faults(CO, _null("key")), id="delete-xor-null-key"
    ),
    pytest.param("DeleteItem", XOR, _faults(CO), id="delete-xor"),
    pytest.param(
        "DeleteItem", {**XOR, "ReturnValues": "ALL_NEW"}, _faults(CO), id="delete-xor-rv-all-new"
    ),
    pytest.param(
        "DeleteItem",
        {**XOR, "ReturnValues": "A; B", **BAD_RCC},
        _faults(RV.replace("'BOGUS'", "'A; B'"), CO, RCC),
        id="delete-xor-rv-with-semicolon-rcc",
    ),
    pytest.param(
        "PutItem",
        {"TableName": LEFT_OUT, **BAD_RV},
        _faults(RV, _null("tableName")),
        id="put-no-name-rv",
    ),
    pytest.param(
        "PutItem",
        {"TableName": LEFT_OUT, "Item": LEFT_OUT, **ALL_BAD},
        _faults(RV, CO, _null("item"), RVOCCF, RCC, RICM, _null("tableName")),
        id="put-no-name-no-item-all-bad",
    ),
    pytest.param(
        "PutItem",
        {"TableName": "", **BAD_RV},
        _faults(RV, _name("", EMPTY)),
        id="put-empty-name-rv",
    ),
    pytest.param(
        "PutItem",
        {"TableName": "", "Item": LEFT_OUT},
        _faults(_null("item"), _name("", EMPTY)),
        id="put-empty-name-no-item",
    ),
    pytest.param("PutItem", {"TableName": "ab", **BAD_RV}, _faults(RV), id="put-short-name-rv"),
    pytest.param(
        "PutItem",
        {"TableName": "bad name!", **BAD_RV},
        _faults(RV),
        id="put-name-outside-pattern-rv",
    ),
    pytest.param(
        "PutItem",
        {"TableName": "ab", "Item": LEFT_OUT},
        _faults(_null("item")),
        id="put-short-name-no-item",
    ),
    pytest.param(
        "PutItem",
        {"TableName": "x" * 300, **XOR, **BAD_RV},
        _faults(RV, CO),
        id="put-long-name-xor-rv",
    ),
    pytest.param(
        "UpdateItem",
        {"TableName": LEFT_OUT, "Key": LEFT_OUT, **ALL_BAD},
        _faults(RCC, _null("tableName"), RV, CO, RVOCCF, RICM, _null("key")),
        id="update-no-name-no-key-all-bad",
    ),
    pytest.param(
        "UpdateItem",
        {"TableName": "", **BAD_RCC},
        _faults(RCC, _name("", EMPTY)),
        id="update-empty-name-rcc",
    ),
    pytest.param(
        "UpdateItem", {"TableName": "a!", **BAD_RCC}, _faults(RCC), id="update-bad-name-rcc"
    ),
    pytest.param(
        "UpdateItem",
        {"TableName": "x" * 300, "Key": LEFT_OUT},
        _faults(_null("key")),
        id="update-long-name-no-key",
    ),
    pytest.param(
        "DeleteItem",
        {"TableName": LEFT_OUT, **XOR},
        _faults(CO, _null("tableName")),
        id="delete-no-name-xor",
    ),
    pytest.param(
        "DeleteItem",
        {"TableName": LEFT_OUT, "Key": LEFT_OUT, **ALL_BAD},
        _faults(RV, CO, RVOCCF, RCC, RICM, _null("key"), _null("tableName")),
        id="delete-no-name-no-key-all-bad",
    ),
    pytest.param(
        "DeleteItem",
        {"TableName": None, "ReturnValues": "ALL_NEW", **XOR},
        _faults(CO, _null("tableName")),
        id="delete-null-name-rv-all-new-xor",
    ),
    pytest.param("DeleteItem", {"TableName": "a!", **XOR}, _faults(CO), id="delete-bad-name-xor"),
    pytest.param(
        "PutItem",
        {"TableName": LEFT_OUT, "Expected": {"d": {"Value": _deep(63)}}, **BAD_RV},
        _faults(RV, _null("tableName")),
        id="put-no-name-value-maps-63-rv",
    ),
    pytest.param("PutItem", {"TableName": "ab"}, _faults(_name("ab", SHORT)), id="put-short-name"),
    pytest.param(
        "PutItem",
        {"TableName": "a!"},
        _faults(_name("a!", SHORT), _name("a!", PATTERN)),
        id="put-short-name-outside-pattern",
    ),
    pytest.param(
        "UpdateItem", {"TableName": ""}, _faults(_name("", EMPTY)), id="update-empty-name"
    ),
    pytest.param(
        "PutItem", {"TableName": "x" * 256}, _faults(_name("x" * 256, LONG)), id="put-name-256"
    ),
    pytest.param(
        "PutItem",
        {"TableName": "ab", "ReturnValues": "ALL_NEW"},
        _faults(_name("ab", SHORT)),
        id="put-short-name-rv-all-new",
    ),
    pytest.param(
        "DeleteItem",
        {"TableName": "ab", "ReturnValues": "ALL_NEW"},
        _faults(_name("ab", SHORT)),
        id="delete-short-name-rv-all-new",
    ),
    pytest.param(
        "PutItem",
        {"TableName": EMOJI * 2, "ReturnValues": "ALL_NEW"},
        _faults(_name(EMOJI * 2, PATTERN)),
        id="put-two-emoji-name-rv-all-new",
    ),
    *(
        pytest.param(
            op,
            {"TableName": "x" * 1100},
            _faults(_name("x" * 1100, MEMBER_LONG)),
            id=f"{op}-name-1100",
        )
        for op in OPS
    ),
    pytest.param(
        "PutItem",
        {"TableName": EMOJI * 600},
        _faults(_name(EMOJI * 600, MEMBER_LONG)),
        id="put-name-600-emoji",
    ),
    # Beside a member fault the bound of 1024 counts code points. When every
    # member passes, it counts UTF-16 code units.
    *(
        pytest.param(op, {"TableName": name, **BAD_RV}, _faults(RV), id=f"{op}-rv-name-{label}")
        for op in OPS
        for label, name in (
            ("513-emoji", EMOJI * 513),
            ("600-emoji", EMOJI * 600),
            ("1000-emoji", EMOJI * 1000),
            ("1024-emoji", EMOJI * 1024),
            ("1000-x-13-emoji", "x" * 1000 + EMOJI * 13),
        )
    ),
    *(
        pytest.param(op, {"TableName": EMOJI * 1025, **BAD_RV}, _faults(*faults), id=f"{op}-rv-name-1025-emoji")
        for op, faults in (
            ("PutItem", (RV, _name(EMOJI * 1025, MEMBER_LONG))),
            ("UpdateItem", (_name(EMOJI * 1025, MEMBER_LONG), RV)),
            ("DeleteItem", (RV, _name(EMOJI * 1025, MEMBER_LONG))),
        )
    ),
    *(
        pytest.param(op, {"TableName": name}, _faults(_name(name, MEMBER_LONG)), id=f"{op}-name-{label}")
        for op in OPS
        for label, name in (("513-emoji", EMOJI * 513), ("1000-x-13-emoji", "x" * 1000 + EMOJI * 13))
    ),
    *(
        pytest.param(
            op, {"TableName": EMOJI * 2}, _faults(_name(EMOJI * 2, PATTERN)), id=f"{op}-name-2-emoji"
        )
        for op in OPS
    ),
    *(
        pytest.param(
            op,
            {"TableName": EMOJI * 128},
            _faults(_name(EMOJI * 128, LONG), _name(EMOJI * 128, PATTERN)),
            id=f"{op}-name-128-emoji",
        )
        for op in OPS
    ),
    *(
        pytest.param(
            op,
            {"Expected": _two_entries(62), **BAD_RV, **XOR},
            _faults(RV, CO),
            id=f"{op}-value-maps-62-rv-xor",
        )
        for op in OPS
    ),
    *(
        pytest.param(
            op,
            {"Expected": _two_entries(wrappers), **XOR},
            _faults(CO if wrappers == 62 else CO.replace("[OR, AND]", "[AND, OR]")),
            id=f"{op}-value-maps-{wrappers}-xor",
        )
        for op in OPS
        for wrappers in (61, 62)
    ),
    pytest.param(
        "PutItem",
        {
            "Expected": LEFT_OUT,
            "ConditionExpression": "a = :v",
            "ExpressionAttributeValues": {":v": _deep(62, {"SS": ["x"]})},
            **XOR,
        },
        _faults(CO),
        id="put-values-maps-62-around-set-xor",
    ),
    pytest.param(
        "PutItem",
        {
            "Expected": LEFT_OUT,
            "Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "d": _deep(63)},
            **BAD_RV,
            **BAD_RCC,
        },
        _faults(RV, RCC),
        id="put-item-maps-63-rv-rcc",
    ),
    *(
        pytest.param(
            op,
            {
                "Expected": LEFT_OUT,
                "Key": {"pk": _deep(63), "sk": {"S": "1"}},
                **BAD_RV,
                **BAD_RCC,
            },
            faults,
            id=f"{op}-key-maps-63-rv-rcc",
        )
        for op, faults in (("UpdateItem", _faults(RCC, RV)), ("DeleteItem", _faults(RV, RCC)))
    ),
    pytest.param(
        "UpdateItem",
        {
            "Expected": LEFT_OUT,
            "AttributeUpdates": {"c": {"Action": "PUT", "Value": _deep(63)}},
            **BAD_RV,
            **BAD_RCC,
        },
        _faults(RCC, RV),
        id="update-attribute-updates-maps-63-rv-rcc",
    ),
    *(
        pytest.param(
            op,
            {
                "Expected": LEFT_OUT,
                member: expression,
                "ExpressionAttributeValues": {":v": _deep(63)},
                **BAD_RV,
                **BAD_RCC,
            },
            faults,
            id=f"{op}-values-maps-63-rv-rcc",
        )
        for op, member, expression, faults in (
            ("PutItem", "ConditionExpression", "a = :v", _faults(RV, RCC)),
            ("UpdateItem", "UpdateExpression", "SET a = :v", _faults(RCC, RV)),
            ("DeleteItem", "ConditionExpression", "a = :v", _faults(RV, RCC)),
        )
    ),
    pytest.param(
        "PutItem",
        {
            "Expected": {"a": {"Value": _deep(62)}},
            "ExpressionAttributeValues": {":v": {"S": "x"}},
            **BAD_RV,
            **BAD_RCC,
        },
        _faults(RV, RCC),
        id="put-value-maps-62-beside-values-rv-rcc",
    ),
    pytest.param(
        "UpdateItem",
        {"Expected": {"a": {"Value": _deep(62)}}, **BAD_RV, **BAD_RCC},
        _faults(RCC, RV),
        id="update-value-maps-62-rv-rcc",
    ),
    # Names at the bounds, which pass to the nesting text of the deep value.
    pytest.param(
        "PutItem", {"TableName": "x" * 1024}, _faults(_name("x" * 1024, LONG)), id="put-name-1024"
    ),
    pytest.param("PutItem", {"TableName": "abc"}, NEST_FULL, id="put-name-3"),
    pytest.param("PutItem", {"TableName": "x" * 255}, NEST_FULL, id="put-name-255"),
    *(
        pytest.param(
            op,
            {"TableName": "a" + EMOJI},
            _faults(_name("a" + EMOJI, PATTERN)),
            id=f"{op}-name-letter-and-emoji",
        )
        for op in ("PutItem", "UpdateItem")
    ),
    # The operator of an `Expected` entry and the action of an
    # `AttributeUpdates` entry. The rows after the Java `HashMap` comment below
    # give the order of several entries.
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("other"), **BAD_RV},
        _faults(RV, _operator("other")),
        id="put-entry-operator-rv",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("c"), **BAD_RV},
        _faults(RV, _action("c")),
        id="update-entry-action-rv",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("other"), **ALL_BAD},
        _faults(RV, CO, RVOCCF, _operator("other"), RCC, RICM),
        id="put-entry-operator-all-bad",
    ),
    pytest.param(
        "PutItem",
        {
            "Expected": _entries_bad_operator("other"),
            "Item": LEFT_OUT,
            "TableName": LEFT_OUT,
            **ALL_BAD,
        },
        _faults(RV, CO, _null("item"), RVOCCF, _operator("other"), RCC, RICM, _null("tableName")),
        id="put-entry-operator-all-bad-no-item-no-name",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("c"), **ALL_BAD},
        _faults(RCC, RV, CO, RVOCCF, _action("c"), RICM),
        id="update-entry-action-all-bad",
    ),
    pytest.param(
        "UpdateItem",
        {
            "Expected": _entries_bad_operator("other"),
            "AttributeUpdates": _bad_actions("c"),
            "Key": LEFT_OUT,
            "TableName": LEFT_OUT,
            **ALL_BAD,
        },
        _faults(
            _operator("other"),
            RCC,
            _null("tableName"),
            RV,
            CO,
            RVOCCF,
            _action("c"),
            RICM,
            _null("key"),
        ),
        id="update-entry-operator-and-action-all-bad-no-key-no-name",
    ),
    pytest.param(
        "DeleteItem",
        {
            "Expected": _entries_bad_operator("other"),
            "Key": LEFT_OUT,
            "TableName": LEFT_OUT,
            **ALL_BAD,
        },
        _faults(RV, CO, RVOCCF, _operator("other"), RCC, RICM, _null("key"), _null("tableName")),
        id="delete-entry-operator-all-bad-no-key-no-name",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("zeta", "alpha")},
        _faults(_operator("zeta"), _operator("alpha")),
        id="put-two-entry-operators",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("zeta", "alpha")},
        _faults(_action("zeta"), _action("alpha")),
        id="update-two-entry-actions",
    ),
    # The action fault in a request below 128 levels, which the service reads
    # in the newer form. It lists the actions in the same order, and answers
    # the action fault ahead of an `Expected` number that it cannot read
    # (us-east-1, 2026-12-19, 2 of 2 sends per row).
    *(
        pytest.param(
            "UpdateItem",
            {
                "Expected": expected,
                "AttributeUpdates": {"c": {"Action": action, "Value": {"S": "x"}}},
            },
            _faults(_action("c", action)),
            id=f"update-entry-action-{label}-newer-form",
        )
        for label, action, expected in (
            ("bogus", "BOGUS", LEFT_OUT),
            ("bogus-beside-an-expected-number", "BOGUS", {"a": {"Value": {"N": "bob"}}}),
            ("empty", "", LEFT_OUT),
        )
    ),
    # A member of the wrong JSON type gets the typed read's answer (the
    # texts differ, #1012).
    *(
        pytest.param(op, {"ReturnValues": 5, **XOR}, NOT_A_STRING, id=f"{op}-return-values-number")
        for op in ("PutItem", "UpdateItem")
    ),
    pytest.param("PutItem", {"TableName": 5, **XOR}, NOT_A_STRING, id="put-name-number"),
    pytest.param("PutItem", {"Item": "x", **XOR}, FIELD_TYPE, id="put-item-string"),
    pytest.param(
        "PutItem",
        {"Expected": "x", "Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "d": _deep(63)}, **XOR},
        FIELD_TYPE,
        id="put-expected-string-item-maps-63",
    ),
    pytest.param(
        "PutItem", {"ConditionExpression": 5, **XOR}, NOT_A_STRING, id="put-condition-number"
    ),
    pytest.param(
        "PutItem",
        {"Expected": {"data": {"Value": _deep(100)}, "other": "x"}, **XOR},
        VALUE_TYPE,
        id="put-entry-string",
    ),
    pytest.param(
        "PutItem",
        {
            "Expected": {
                "data": {"Value": _deep(100)},
                "other": {"ComparisonOperator": 5, "AttributeValueList": [{"S": "a"}]},
            },
            **XOR,
        },
        NOT_A_STRING,
        id="put-entry-operator-number",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": {"c": {"Action": 5, "Value": {"S": "x"}}}, **XOR},
        NOT_A_STRING,
        id="update-entry-action-number",
    ),
    pytest.param(
        "PutItem",
        {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "n": {"S": 5}}, **XOR},
        NOT_A_STRING,
        id="put-item-attribute-number",
    ),
    # A table ARN of another account gets the cross-account refusal first.
    pytest.param("PutItem", {"TableName": OTHER_ACCOUNT, **BAD_RV}, ACCESS_DENIED, id="put-other-account-rv"),
    pytest.param("PutItem", {"TableName": OTHER_ACCOUNT}, ACCESS_DENIED, id="put-other-account"),
    # The entries come in the order of a Java HashMap of the entries, whose
    # table holds the smallest power of two of buckets at or above 4/3 of the
    # entry count, and the entries of one bucket in the order of the request.
    # A ninth entry in one bucket of a table under 64 buckets doubles the
    # table (the last of these rows).
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("mid", "zeta", "alpha")},
        _faults(_operator("zeta"), _operator("mid"), _operator("alpha")),
        id="put-three-entry-operators",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("mid", "zeta", "alpha")},
        _faults(_action("zeta"), _action("mid"), _action("alpha")),
        id="update-three-entry-actions",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("alpha", "zeta")},
        _faults(_operator("zeta"), _operator("alpha")),
        id="put-entry-operators-alpha-zeta",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("alpha", "zeta")},
        _faults(_action("zeta"), _action("alpha")),
        id="update-entry-actions-alpha-zeta",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("echo", "alpha", "zeta", "mid")},
        _faults(*map(_operator, ("zeta", "mid", "echo", "alpha"))),
        id="put-four-entry-operators",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("delta", "echo", "alpha", "zeta", "mid")},
        _faults(*map(_action, ("delta", "zeta", "mid", "echo", "alpha"))),
        id="update-five-entry-actions",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("b", "z", "y", "a", "x", "c", "i")},
        _faults(*map(_action, ("a", "b", "c", "x", "y", "i", "z"))),
        id="update-seven-entry-actions",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("q", "a")},
        _faults(_action("q"), _action("a")),
        id="update-entry-actions-sharing-a-bucket",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator("q", "a")},
        _faults(_operator("q"), _operator("a")),
        id="put-entry-operators-sharing-a-bucket",
    ),
    # Nine entries in one bucket of 16: the service's table grows to 32
    # buckets, and lists bucket 0, then bucket 16.
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": _bad_actions("kk", "eu", "pp", "xx", "br", "cc", "ue", "dd", "nn")},
        _faults(*map(_action, ("kk", "pp", "xx", "cc", "dd", "nn", "eu", "br", "ue"))),
        id="update-nine-entry-actions-in-one-bucket",
    ),
    # Of 12 operator faults the message lists and counts the first 10.
    pytest.param(
        "PutItem",
        {"Expected": _entries_bad_operator(*(f"e{n:02d}" for n in range(12)))},
        _faults(*map(_operator, ("e00", "e11", "e10", "e02", "e01", "e04", "e03", "e06", "e05", "e08"))),
        id="put-twelve-entry-operators",
    ),
    # A value of the wrong JSON type inside a member, beside an operator fault.
    pytest.param(
        "PutItem",
        {
            "Expected": {"a": {"Value": {"S": "x"}}, "b": {"Value": {"S": "y"}}},
            "Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "d": _deep(100, {"S": 5})},
            **XOR,
        },
        NOT_A_STRING,
        id="put-item-deep-leaf-number",
    ),
    pytest.param(
        "PutItem",
        {"ExpressionAttributeValues": {":v": {"S": 5}}, **XOR},
        NOT_A_STRING,
        id="put-values-number",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": {"c": {"Action": "PUT", "Value": {"N": 5}}}, **XOR},
        NOT_A_STRING,
        id="update-entry-value-number",
    ),
    pytest.param(
        "PutItem",
        {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "b": {"B": "!!"}}, **XOR},
        ("SerializationException", "Base64 encoded length is expected a multiple of 4 bytes but found: 2"),
        id="put-item-bad-base64",
    ),
    pytest.param("PutItem", {"TableName": LEFT_OUT, "ReturnValues": 5}, NOT_A_STRING, id="put-no-name-return-values-number"),
    pytest.param(
        "PutItem",
        {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "x": {"X": "a"}}, "ReturnValues": 5, **XOR},
        NOT_A_STRING,
        id="put-unknown-descriptor-then-return-values-number",
    ),
    # An unknown type descriptor and an unknown member are not such values.
    pytest.param(
        "PutItem",
        {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "x": {"X": "a"}}, **XOR},
        _faults(CO),
        id="put-item-unknown-descriptor",
    ),
    pytest.param(
        "PutItem",
        {"Expected": {"data": {"Value": _deep(100, {"X": "a"})}, "other": {"Value": {"S": "a"}}}, **XOR},
        _faults(CO),
        id="put-deep-value-unknown-descriptor",
    ),
    pytest.param("PutItem", {"Bogus": 5, **XOR}, _faults(CO), id="put-unknown-member"),
    pytest.param(
        "PutItem", {"Item": _item_x({"L": [UNKNOWN]}), **XOR}, _faults(CO), id="put-unknown-descriptor-in-list"
    ),
    pytest.param(
        "PutItem",
        {"Item": _item_x({"M": {"a": {"M": {"x": UNKNOWN}}}}), **XOR},
        _faults(CO),
        id="put-unknown-descriptor-two-maps-deep",
    ),
    # `AttributeUpdates` is a member of `UpdateItem` only, and `Item` of
    # `PutItem` only: the service does not read them in another operation.
    *(
        pytest.param(
            op,
            {"AttributeUpdates": {"a": {"Action": 5, "Value": {"S": "v"}}}, **XOR},
            _faults(CO),
            id=f"{op}-attribute-updates-action-number",
        )
        for op in ("DeleteItem", "PutItem")
    ),
    pytest.param(
        "UpdateItem", {"Item": {"x": {"S": 5}}, **XOR}, _faults(CO), id="update-item-attribute-number"
    ),
    # A value of the wrong JSON type before or after an unknown type
    # descriptor, in one value, a map, a list, a set or two maps deep.
    *(
        pytest.param("PutItem", {"Item": _item_x(value), **XOR}, answer, id=f"put-{name}")
        for name, value, answer in (
            ("unknown-then-number-in-map", {"M": {"a": UNKNOWN, "b": {"S": 5}}}, NOT_A_STRING),
            ("number-then-unknown-in-map", {"M": {"b": {"S": 5}, "a": UNKNOWN}}, NOT_A_STRING),
            ("unknown-then-number-in-value", {"X": "a", "S": 5}, NOT_A_STRING),
            ("number-then-unknown-in-value", {"S": 5, "X": "a"}, NOT_A_STRING),
            ("unknown-then-number-in-list", {"L": [UNKNOWN, {"S": 5}]}, NOT_A_STRING),
            ("unknown-then-number-in-string-set", {"M": {"a": UNKNOWN, "b": {"SS": [5]}}}, NOT_A_STRING),
            ("unknown-then-string-for-number-set", {"M": {"a": UNKNOWN, "b": {"NS": "1"}}}, FIELD_TYPE),
            (
                "unknown-then-number-two-maps-deep",
                {"M": {"a": {"M": {"x": UNKNOWN, "y": {"S": 5}}}}},
                NOT_A_STRING,
            ),
            # A number in a set, and a number beside a second type descriptor.
            ("number-in-string-set", {"SS": [5]}, NOT_A_STRING),
            ("number-after-string-in-string-set", {"SS": ["a", 5]}, NOT_A_STRING),
            ("number-in-number-set", {"NS": [5]}, NOT_A_STRING),
            (
                "number-in-binary-set",
                {"BS": [5]},
                ("SerializationException", "only base-64-encoded strings are convertible to bytes"),
            ),
            ("string-then-number-type", {"S": "a", "N": 5}, NOT_A_STRING),
        )
    ),
    # A type descriptor with a null payload is read as absent, and a null
    # value of an `M` or item of an `L` is not a value of the wrong JSON type.
    *(
        pytest.param("PutItem", {"Item": _item_x(value), **XOR}, _faults(CO), id=f"put-{name}")
        for name, value in (
            ("null-string", {"S": None}),
            ("string-and-null-number", {"S": "a", "N": None}),
            ("unknown-and-null-string", {"X": "a", "S": None}),
            ("null-in-list", {"L": [None]}),
            ("null-in-list-after-unknown", {"M": {"a": UNKNOWN, "b": {"L": [None]}}}),
            ("null-in-map", {"M": {"a": None}}),
            ("null-in-map-after-unknown", {"M": {"u": UNKNOWN, "a": None}}),
        )
    ),
    # Nor is a null attribute value of `Item`, `Key` or
    # `ExpressionAttributeValues`, a null item of an `AttributeValueList`, or a
    # null `Expected` or `AttributeUpdates` entry.
    *(
        pytest.param(op, {**members, **XOR}, _faults(CO), id=name)
        for op, name, members in (
            ("PutItem", "put-null-attribute", {"Item": _item_x(None)}),
            ("DeleteItem", "delete-null-key-attribute", {"Key": _item_x(None)}),
            ("UpdateItem", "update-null-key-attribute", {"Key": _item_x(None)}),
            ("PutItem", "put-null-expression-value", {"ExpressionAttributeValues": {":v": None}}),
            (
                "PutItem",
                "put-null-in-entry-list",
                {"Expected": _expected_e({"ComparisonOperator": "EQ", "AttributeValueList": [None]})},
            ),
            ("PutItem", "put-null-expected-entry", {"Expected": _expected_e(None)}),
            ("UpdateItem", "update-null-attribute-updates-entry", {"AttributeUpdates": {"u": None}}),
        )
    ),
    # A value of the wrong JSON type after such a null is still the answer.
    pytest.param(
        "PutItem",
        {"Item": {**_item_x(None), "y": {"S": 5}}, **XOR},
        NOT_A_STRING,
        id="put-number-after-null-attribute",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _expected_e({"ComparisonOperator": "EQ", "AttributeValueList": [None, {"S": 5}]}), **XOR},
        NOT_A_STRING,
        id="put-number-after-null-in-entry-list",
    ),
    # A `B` text or `BS` member whose `=` padding is left out or cut short.
    *(
        pytest.param(
            "PutItem",
            {"Item": _item_x(value), **XOR},
            ("SerializationException", f"Base64 encoded length is expected a multiple of 4 bytes but found: {found}"),
            id=f"put-{name}",
        )
        for name, value, found in (
            ("unpadded-binary", {"B": "YQ"}, 2),
            ("binary-with-one-pad", {"B": "YQ="}, 3),
            ("unpadded-binary-set-member", {"BS": ["YQ"]}, 2),
        )
    ),
    # The values of `ExpressionAttributeValues` are walked as the values of
    # `Item` are.
    *(
        pytest.param("PutItem", {"ExpressionAttributeValues": {":v": value}, **XOR}, answer, id=f"put-values-{name}")
        for name, value, answer in (
            ("unknown-descriptor", UNKNOWN, _faults(CO)),
            ("null-in-map", {"M": {"a": None}}, _faults(CO)),
            (
                "unpadded-binary",
                {"B": "YQ"},
                ("SerializationException", "Base64 encoded length is expected a multiple of 4 bytes but found: 2"),
            ),
        )
    ),
    pytest.param(
        "PutItem",
        {"Expected": _expected_e({"Value": {"M": {"a": UNKNOWN, "b": {"S": 5}}}}), **XOR},
        NOT_A_STRING,
        id="put-entry-value-unknown-then-number",
    ),
    pytest.param(
        "PutItem",
        {"Expected": _expected_e({"ComparisonOperator": "EQ", "AttributeValueList": [UNKNOWN, {"S": 5}]}), **XOR},
        NOT_A_STRING,
        id="put-entry-list-unknown-then-number",
    ),
    pytest.param(
        "UpdateItem",
        {"AttributeUpdates": {"u": {"Action": "PUT", "Value": {"M": {"a": UNKNOWN, "b": {"S": 5}}}}}, **XOR},
        NOT_A_STRING,
        id="update-entry-value-unknown-then-number",
    ),
    # A string that holds the deserializer's text for an unknown descriptor.
    pytest.param(
        "PutItem",
        {"Item": "unknown AttributeValue type descriptor: X", **XOR},
        FIELD_TYPE,
        id="put-item-descriptor-text",
    ),
]


@pytest.mark.parametrize(("operation", "members", "message"), OLDER_FORM_ROWS)
def test_the_older_form_lists_the_member_faults(dynamodb_client, operation, members, message):
    # Sent as a raw body: the rows carry members that no client library sends.
    table = "extenddb-test-missing-" + uuid.uuid4().hex[:12]
    body = {
        "TableName": table,
        ("Item" if operation == "PutItem" else "Key"): {"pk": {"S": "a"}, "sk": {"S": "1"}},
        "Expected": {"data": {"Value": _deep(100)}, "other": {"Value": {"S": "a"}}},
    }
    body.update(members)
    body = {member: value for member, value in body.items() if value is not LEFT_OUT}
    if body.get("TableName") is OTHER_ACCOUNT:
        # An account that neither the service nor the test server holds.
        region = dynamodb_client.meta.region_name
        body["TableName"] = f"arn:aws:dynamodb:{region}:999999999999:table/{table}"
    status, answer = client_post(dynamodb_client, operation, body)
    code, text = message if isinstance(message, tuple) else ("ValidationException", message)
    got = (answer.get("__type", "").split("#")[-1], answer.get("message", answer.get("Message")))
    if code in ("SerializationException", "AccessDeniedException") and not _is_real_dynamodb():
        # ExtendDB words a type fault with serde_json's text (#1012), and the
        # cross-account refusal with the text of the newer form, which the
        # service gives below 128 levels.
        text = got[1]
    assert status == 400, answer
    assert got == (code, text), answer
