# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Bytes after the first value of a request body.

The service ignores every byte after a top-level object. A PutItem with
` tail` or `{}` after its closing brace stores the item, and a GetItem for a
table that does not exist answers ResourceNotFoundException with each tail in
TAILS. Before authentication it also ignores every byte after a top-level
array, and one byte after a top-level scalar; two or more bytes after a scalar
are a SerializationException with no message, signed or not. Signed, an array
or a scalar with a tail is a SerializationException. Measured in us-east-1 on
2026-11-12, 2026-11-13, 2026-11-16, 2026-12-23, 2026-12-24, 2026-12-30 and
2026-12-31, each request twice. SearchVectors is the one exception: a signed
body with bytes after its object is a SerializationException with no message.

Dual-target: runs against the service and against extenddb with the same
assertions.
"""

from __future__ import annotations

import json
import uuid

import pytest
from botocore.awsrequest import AWSRequest

from conftest import _is_real_dynamodb, scoped_table

# The newline row passes without the fix too: JSON allows whitespace there.
# A tail nested past the parse's depth ceiling (5200) is not read either.
TAILS = [b"\n", b" tail", b"{}", b"x", b"}", b"]", b",", b"\x00", b"1", b'{"a":1}', b"{", b'"',
         b"[" * 6000, b"{" * 6000]


def post_bytes(client, operation: str, payload: bytes, signed: bool = True) -> tuple[int, dict]:
    req = AWSRequest(method="POST", url=client.meta.endpoint_url, data=payload,
                     headers={"Content-Type": "application/x-amz-json-1.0",
                              "X-Amz-Target": f"DynamoDB_20120810.{operation}"})
    if signed:
        client._request_signer.sign(operation, req)
    resp = client._endpoint.http_session.send(req.prepare())
    return resp.status_code, json.loads(resp.content.decode("utf-8", "replace") or "{}")


def error_type(payload: dict) -> str:
    return payload["__type"].rsplit("#", 1)[-1]


def missing_get_body() -> bytes:
    return json.dumps({"TableName": f"extenddb-test-missing-{uuid.uuid4().hex[:12]}",
                       "Key": {"pk": {"S": "a"}}}).encode()


@pytest.mark.parametrize("tail", TAILS)
def test_a_missing_table_is_found_missing_beside_a_tail(dynamodb_client, tail):
    status, payload = post_bytes(dynamodb_client, "GetItem", missing_get_body() + tail)
    assert status == 400
    assert error_type(payload) == "ResourceNotFoundException"


@pytest.mark.parametrize("tail", [b" tail", b"{}", b"[" * 6000])
def test_an_unsigned_body_with_a_tail_reaches_authentication(dynamodb_client, tail):
    status, payload = post_bytes(dynamodb_client, "GetItem", missing_get_body() + tail, signed=False)
    assert status == 400
    assert error_type(payload) == "MissingAuthenticationTokenException"


@pytest.mark.parametrize("body", [b"[] x", b"[1] x", b"[]" + b"{" * 6000, b"1x", b"null}", b"null\x00"])
def test_an_unsigned_array_or_scalar_with_a_short_tail_reaches_authentication(dynamodb_client, body):
    status, payload = post_bytes(dynamodb_client, "GetItem", body, signed=False)
    assert status == 400
    assert error_type(payload) == "MissingAuthenticationTokenException"


@pytest.mark.parametrize("signed", [False, True])
@pytest.mark.parametrize("body", [b"1  ", b"1xyz", b"null x", b"1{}", b"1" + b"[" * 200])
def test_two_bytes_after_a_scalar_are_refused(dynamodb_client, body, signed):
    status, payload = post_bytes(dynamodb_client, "GetItem", body, signed=signed)
    assert status == 400
    assert payload == {"__type": "com.amazon.coral.service#SerializationException"}


@pytest.mark.parametrize("body", [b"[] x", b"[1] x", b"[]\x01"])
def test_a_signed_array_with_a_tail_is_refused(dynamodb_client, body):
    status, payload = post_bytes(dynamodb_client, "GetItem", body)
    assert status == 400
    assert payload == {"__type": "com.amazon.coral.service#SerializationException"}


# The service sends a message here (#2078), so only the type is compared.
@pytest.mark.parametrize("operation", ["GetItem", "PutItem", "DescribeLimits", "ExecuteStatement"])
@pytest.mark.parametrize("body", [b"1x", b"truex", b'"s"x', b"null}"])
def test_a_signed_scalar_with_one_trailing_byte_is_refused(dynamodb_client, operation, body):
    status, payload = post_bytes(dynamodb_client, operation, body)
    assert status == 400
    assert error_type(payload) == "SerializationException"


@pytest.mark.parametrize("fault", [b"1e", b'"\xff"', b'"\\ud800"', b"1\x0b", b'"\\u12G4"'])
def test_a_deep_tail_keeps_the_syntax_walk_before_authentication(dynamodb_client, fault):
    body = b'{"TableName": "t", "Limit": ' + fault + b"}" + b"[" * 200
    status, payload = post_bytes(dynamodb_client, "ListTables", body, signed=False)
    assert status == 400
    assert error_type(payload) == "MissingAuthenticationTokenException"


@pytest.mark.parametrize("tail", [b" tail", b"{}"])
def test_a_put_beside_a_tail_stores_the_item(dynamodb_client, tail):
    with scoped_table(dynamodb_client) as name:
        item = {"pk": {"S": "a"}, "v": {"S": "stored"}}
        body = json.dumps({"TableName": name, "Item": item}).encode()
        status, _ = post_bytes(dynamodb_client, "PutItem", body + tail)
        assert status == 200
        got = dynamodb_client.get_item(TableName=name, Key={"pk": {"S": "a"}}, ConsistentRead=True)
        assert got["Item"] == item


# SearchVectors keeps the answer it gave before bytes after an object were
# ignored. The service endpoint answers UnknownOperationException for it in
# us-east-1 and eu-north-1 (measured 2026-12-31), so the row runs on ExtendDB.
@pytest.mark.parametrize("tail", [b" x", b"{}", b"\x00"])
def test_a_signed_search_vectors_with_a_tail_is_refused(dynamodb_client, tail):
    if _is_real_dynamodb():
        pytest.skip("the service endpoint does not serve SearchVectors")
    body = json.dumps({"TableName": "t", "IndexName": "i", "SearchVector": [{"N": "1"}],
                       "TopK": 1}).encode()
    status, payload = post_bytes(dynamodb_client, "SearchVectors", body + tail)
    assert status == 400
    assert payload == {"__type": "com.amazon.coral.service#SerializationException"}
