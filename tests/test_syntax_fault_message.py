# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A request body with a JSON syntax fault gets a SerializationException with
no message field.

Amazon DynamoDB answers each body below that it does not read with HTTP 400 and
``{"__type":"com.amazon.coral.service#SerializationException"}`` alone. It reads
the two bodies that are one object, with or without white space after it, and
answers them with ResourceNotFoundException, since the table named does not
exist. Each body was sent twice, signed, in us-east-1 on 2026-11-20, with the
same answer both times. It also reads a body with a number written with
leading zeros, as the decimal number the digits spell (the ``leading-zero``
rows, measured the same way on 2026-11-21), a number that ends in a point and
a minus sign on its own (the ``trailing-point`` and ``lone-minus`` rows, the
same day). It refuses ``+1``, ``.5`` and ``0x10`` as it refuses a syntax fault
(the ``plus-sign``, ``point-first`` and ``hex`` rows, the same day).

Dual-target: runs against the service and against ExtendDB.
"""

from __future__ import annotations

import uuid

import boto3
import pytest

from raw_signed_request import signed_post
from test_request_nesting_depth import (
    _is_messageless_serialization_error,
    _raw_put_body,
    _unauthenticated_post,
)

MISSING = f"extenddb-test-{uuid.uuid4().hex[:12]}".encode()
NAMED = b'{"TableName": "' + MISSING + b'"}'
TRUNCATED_10 = _raw_put_body(MISSING.decode(), "k", 10)[:-1]


def _item(s: bytes) -> bytes:
    """A PutItem body whose key attribute is the string `s`, as written."""
    return b'{"TableName": "' + MISSING + b'", "Item": {"pk": {"S": "' + s + b'"}}}'


# Rows: the operation, the body, and whether the service reads the body.
ROWS = {
    "one-object": ("DescribeTable", NAMED, True),
    "white-space-after-the-object": ("DescribeTable", NAMED + b"  \n", True),
    "empty": ("DescribeTable", b"", False),
    "white-space-only": ("DescribeTable", b"   ", False),
    "not-json": ("DescribeTable", b"{not json", False),
    "byte-order-mark": ("DescribeTable", b"\xef\xbb\xbf" + NAMED, False),
    "trailing-comma": ("DescribeTable", NAMED[:-1] + b",}", False),
    "nan": ("DescribeTable", NAMED[:-1] + b', "Limit": NaN}', False),
    "bad-literal": ("DescribeTable", NAMED[:-1] + b', "x": tru}', False),
    "control-byte": ("DescribeTable", NAMED[:-1] + b', "x": "\x01"}', False),
    "x-then-200-openers": ("PutItem", b"x" + b"[" * 200, False),
    "truncated-10": ("PutItem", TRUNCATED_10, False),
    "bracket-for-brace-10": ("PutItem", TRUNCATED_10 + b"]", False),
    "bad-escape": ("PutItem", _item(b"a\\qb"), False),
    "control-byte-in-item": ("PutItem", _item(b"a\x01b"), False),
    "leading-zero": ("DescribeTable", NAMED[:-1] + b', "x": 01}', True),
    "leading-zero-zero": ("DescribeTable", NAMED[:-1] + b', "x": 00}', True),
    "leading-zero-negative": ("DescribeTable", NAMED[:-1] + b', "x": -01}', True),
    "leading-zero-fraction": ("DescribeTable", NAMED[:-1] + b', "x": 01.5}', True),
    "leading-zero-zero-fraction": ("DescribeTable", NAMED[:-1] + b', "x": 00.5}', True),
    "leading-zero-exponent": ("DescribeTable", NAMED[:-1] + b', "x": 01e1}', True),
    "leading-zero-three": ("DescribeTable", NAMED[:-1] + b', "x": 0001}', True),
    "leading-zero-negative-zero": ("DescribeTable", NAMED[:-1] + b', "x": -00}', True),
    "leading-zero-list": ("DescribeTable", NAMED[:-1] + b', "x": [01, 02]}', True),
    "leading-zero-map": ("DescribeTable", NAMED[:-1] + b', "x": {"y": 01}}', True),
    "leading-zero-first": ("DescribeTable", b'{"x": 01, ' + NAMED[1:], True),
    "leading-zero-limit": ("Scan", NAMED[:-1] + b', "Limit": 01}', True),
    "trailing-point": ("DescribeTable", NAMED[:-1] + b', "x": 1.}', True),
    "trailing-point-limit": ("Scan", NAMED[:-1] + b', "Limit": 1.}', True),
    "lone-minus": ("DescribeTable", NAMED[:-1] + b', "x": -}', True),
    "plus-sign": ("DescribeTable", NAMED[:-1] + b', "x": +1}', False),
    "point-first": ("DescribeTable", NAMED[:-1] + b', "x": .5}', False),
    "hex": ("DescribeTable", NAMED[:-1] + b', "x": 0x10}', False),
}


@pytest.mark.parametrize("operation, body, read", list(ROWS.values()), ids=list(ROWS))
def test_a_body_with_a_syntax_fault_gets_no_message(
    dynamodb_client, operation, body, read
):
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    resp = signed_post(
        dynamodb_client.meta.endpoint_url,
        frozen.access_key,
        frozen.secret_key,
        dynamodb_client.meta.region_name,
        operation,
        body,
        session_token=frozen.token,
    )
    assert resp.status_code == 400, resp.text
    err = resp.json()
    if read:
        assert err["__type"].endswith("#ResourceNotFoundException"), resp.text
    else:
        assert err == {
            "__type": "com.amazon.coral.service#SerializationException"
        }, resp.text


# Rows: the body, and whether the service refuses it before authentication.
# Each body went to DescribeTable twice with no signature and twice signed for
# an access key that does not exist, in us-east-1 on 2026-11-20. Each body also
# went twice signed with the caller's key and a wrong secret: the empty body on
# 2026-11-20, the others on 2026-12-03. Each request got the same answer both
# times. A body refused first gets the SerializationException with no message.
# Every other body, the empty one included, gets the authentication error.
UNAUTHENTICATED_ROWS = {
    "empty": (b"", False),
    "one-space": (b" ", True),
    "white-space": (b"   \n\t", True),
    "newline": (b"\n", True),
    "open-brace": (b"{", True),
    "letter": (b"x", True),
    "byte-order-mark-alone": (b"\xef\xbb\xbf", True),
    "not-json": (b"{not json", True),
    "nul-byte": (b"\x00", True),
    "empty-object": (b"{}", False),
    "null": (b"null", False),
    "empty-array": (b"[]", False),
    "one-object": (NAMED, False),
    "string": (b'"x"', False),
    "number": (b"5", False),
    # The service reads only the syntax before authentication, so a string
    # with an invalid UTF-8 byte or a lone surrogate escape passes, also after
    # a number it reads loosely (measured 2026-12-25, 2 sends per row).
    "invalid-byte": (_item(b"a\xffb"), False),
    "invalid-lead-byte": (_item(b"a\xe2\x82b"), False),
    "lone-surrogate": (_item(b"a\\ud800b"), False),
    "lone-trailing-surrogate": (_item(b"a\\udc00b"), False),
    "invalid-byte-in-key-name": (
        b'{"TableName": "' + MISSING + b'", "Item": {"p\xffk": {"S": "a"}}}',
        False,
    ),
    "leading-zero-then-invalid-byte": (
        NAMED[:-1] + b', "x": 01, "y": "\xff"}',
        False,
    ),
    "trailing-point-then-surrogate": (
        NAMED[:-1] + b', "x": 1., "y": "\\ud800"}',
        False,
    ),
    "lone-minus-then-invalid-byte": (NAMED[:-1] + b', "x": -, "y": "\xff"}', False),
    "invalid-byte-then-syntax-fault": (NAMED[:-1] + b', "y": "\xff",}', True),
}

# The authentication error for each signing: the start of its type after the
# "#", and its message. For a missing signature, the service's answer to these
# bodies is not measured, so the type is compared by its start and the message
# is not compared.
AUTHENTICATION_ERRORS = {
    "unsigned": ("MissingAuthenticationToken", None),
    "unknown-key": (
        "UnrecognizedClientException",
        "The security token included in the request is invalid.",
    ),
    "bad-signature": (
        "InvalidSignatureException",
        "The request signature we calculated does not match the signature you"
        " provided. Check your AWS Secret Access Key and signing method. Consult"
        " the service documentation for details.",
    ),
}


@pytest.mark.parametrize("signing", list(AUTHENTICATION_ERRORS))
@pytest.mark.parametrize(
    "body, refused", list(UNAUTHENTICATED_ROWS.values()), ids=list(UNAUTHENTICATED_ROWS)
)
def test_which_bodies_are_refused_before_authentication(
    dynamodb_client, endpoint_url, body, refused, signing
):
    resp = _unauthenticated_post(
        dynamodb_client, endpoint_url, body, signing, "DescribeTable"
    )
    assert resp.status_code == 400, resp.text
    err = resp.json()
    if refused:
        assert _is_messageless_serialization_error(err), resp.text
    else:
        error_type, message = AUTHENTICATION_ERRORS[signing]
        assert err["__type"].rpartition("#")[2].startswith(error_type), resp.text
        if message is not None:
            assert err["message"] == message, resp.text


# Rows: the text before the bad sequence in the string of the key attribute
# `pk`, the sequence, and the offset in the message from the start of the
# string's text. Each row went twice, signed, to the service in us-east-1 on
# 2026-12-24 and 2026-12-25. Escapes count as the UTF-8 bytes they decode to;
# a lone surrogate escape counts 3.
OFFSET_ROWS = [
    (b"", b"\x80", 0),
    (b"", b"\xc0", 2),
    (b"", b"\xe2\x82", 2),
    (b"", b"\xf0", 3),
    (b"", b"\xff", 0),
    (b"\\u0041\\u0041", b"\xff", 2),
    (b"\\n\\n", b"\xff", 2),
    (b"\\u00e9", b"\xff", 2),
    (b"\\ud83d\\ude00", b"\xff", 4),
    (b"\\ud800", b"\xff", 3),
    (b"\\ud800\\u0041", b"\xff", 4),
    (b"\\u0041", b"\xf0", 4),
    (b"\xc3\xa9\\u0041b", b"\xff", 4),
]


@pytest.mark.parametrize(
    "before, sequence, offset",
    OFFSET_ROWS,
    ids=[str(i) for i in range(len(OFFSET_ROWS))],
)
def test_an_invalid_utf8_byte_names_its_offset(
    dynamodb_client, before, sequence, offset
):
    prefix = b'{"TableName": "' + MISSING + b'", "Key": {"pk": {"S": "'
    body = prefix + before + sequence + b'abc"}}}'
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    resp = signed_post(
        dynamodb_client.meta.endpoint_url,
        frozen.access_key,
        frozen.secret_key,
        dynamodb_client.meta.region_name,
        "GetItem",
        body,
        session_token=frozen.token,
    )
    assert resp.status_code == 400, resp.text
    err = resp.json()
    assert err["__type"].endswith("#SerializationException"), resp.text
    assert err["Message"] == f"malformed input around byte {len(prefix) + offset}", (
        resp.text
    )


def _deep(levels: int) -> bytes:
    return b"[" * levels + b"]" * levels


# Rows: the operation, the body, and the offset the message names, or None
# for the refusal with no message. Each row went twice, signed, to the service
# in us-east-1 on 2026-12-31. An escaped quote counts as written, in the bad
# byte's own string and in an earlier one. A first value that is not an object
# gets no message. Past the depth this server parses, the byte is still named.
BODY_ROWS = {
    "escaped-quotes-in-own-string": (
        "GetItem",
        b'{"TableName":"oracle-2884-a","Key":{"pk":{"S":"a\\"b\\"c\xffabc"}}}',
        52,
    ),
    "escaped-quote-in-key-name": (
        "GetItem",
        b'{"TableName":"oracle-2884-a","Key":{"q\\"x":{"S":"ab\xffabc"}}}',
        51,
    ),
    "escaped-quote-in-earlier-string": (
        "GetItem",
        b'{"TableName":"oracle-2884-a\\"","Key":{"pk":{"S":"ab\xffabc"}}}',
        51,
    ),
    "escaped-quotes-in-both": (
        "GetItem",
        b'{"TableName":"noarev-2884-a\\"b","Key":{"pk":{"S":"xy\\"z\xff"}}}',
        54,
    ),
    "white-space-before-the-object": (
        "DescribeTable",
        b'  {"TableName":"t\xff"}',
        17,
    ),
    "array": ("GetItem", b'["a\xff"]', None),
    "array-of-object": ("GetItem", b'[{"S":"a\xff"}]', None),
    "array-after-number": ("GetItem", b'[1,"a\xff"]', None),
    "array-describe-table": ("DescribeTable", b'["a\xff"]', None),
    "table-name-then-5300-levels": (
        "DescribeTable",
        b'{"TableName":"edbv-2884-a-\xfft","X":' + _deep(5300) + b"}",
        26,
    ),
    "table-name-then-20000-levels": (
        "DescribeTable",
        b'{"TableName":"edbv-2884-a-\xfft","X":' + _deep(20000) + b"}",
        26,
    ),
    "key-then-5300-levels": (
        "GetItem",
        b'{"TableName":"oracle-2884-a","Key":{"pk":{"S":"a\xffb"}},"X":'
        + _deep(5300)
        + b"}",
        48,
    ),
}


@pytest.mark.parametrize(
    "operation, body, offset", list(BODY_ROWS.values()), ids=list(BODY_ROWS)
)
def test_the_offset_follows_the_body(dynamodb_client, operation, body, offset):
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    resp = signed_post(
        dynamodb_client.meta.endpoint_url,
        frozen.access_key,
        frozen.secret_key,
        dynamodb_client.meta.region_name,
        operation,
        body,
        session_token=frozen.token,
    )
    assert resp.status_code == 400, resp.text
    err = resp.json()
    if offset is None:
        assert err == {
            "__type": "com.amazon.coral.service#SerializationException"
        }, resp.text
    else:
        assert err["__type"].endswith("#SerializationException"), resp.text
        assert err["Message"] == f"malformed input around byte {offset}", resp.text
