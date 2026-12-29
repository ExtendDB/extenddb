# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Which Authorization headers the item operations read by position.

Measured against the service in us-east-1 on 2026-12-28 and 2026-12-29 with
PutItem and GetItem and a valid body, each request twice, with the same
answer each time. The item operations read the parts by position only when
the first ``Credential=`` that follows a space is followed by a key ID and a
``/``: ``AKIA``, ``ASIA`` or ``APKA``, a letter or a digit from 2 to 7, then
any 15 characters. They read other headers by key, as the other operations
do. The headers carry no valid signature, so no credentials are needed.
"""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import ssl
import time
from urllib.parse import urlparse

import pytest

_ALG = "AWS4-HMAC-SHA256"
_KEY = "AKIAIOSFODNN7EXAMPLE"
_C = f"Credential={_KEY}/20261228/us-east-1/dynamodb/aws4_request"
_S = "SignedHeaders=host;x-amz-target"
_G = "Signature=" + "0" * 64

_EQ = (
    "Invalid key=value pair (missing equal-sign) in Authorization header "
    "(hashed with SHA-256 and encoded with Base64): '{hash}'."
)


def _missing(*names: str) -> str:
    sentences = " ".join(f"Authorization header requires '{name}' parameter." for name in names)
    return sentences + " (Hashed with SHA-256 and encoded with Base64) Authorization={hash}"


_ROWS = [
    # No key ID after a space: read by key, so a part with no '=' is refused.
    pytest.param(f"foo, {_S}, Z", _EQ, id="no-key-id-last-bare"),
    pytest.param(f"foo, {_S}, {_G}", _EQ, id="no-key-id-first-bare"),
    pytest.param(f"garbage, junk, {_S}", _EQ, id="no-key-id-middle-bare"),
    pytest.param(f"k=v, {_G}, {_S}", _missing("Credential"), id="no-key-id-by-key"),
    pytest.param(f"{_S}, {_G}", _missing("Credential"), id="no-key-id-two-parts"),
    pytest.param(f", ,{_C}, junk, {_G}", _EQ, id="credential-after-comma"),
    pytest.param(f"garbage,{_C}, {_G}", _EQ, id="credential-right-after-comma"),
    pytest.param(f"garbage, Credential={_KEY}, {_G}", _EQ, id="key-id-without-slash"),
    pytest.param(f"garbage, Credential={_KEY}X/20261228, {_G}", _EQ, id="key-id-of-21"),
    pytest.param(f"garbage, Credential=AKIA0OSFODNN7EXAMPLE/20261228, {_G}", _EQ, id="key-id-digit-0"),
    pytest.param(f"garbage, Credential=AROAIOSFODNN7EXAMPLE/20261228, {_G}", _EQ, id="key-id-role-prefix"),
    pytest.param(f"garbage, Credential=a {_C}, {_G}", _EQ, id="first-credential-decides"),
    # A key ID after a space: read by position.
    pytest.param(f"garbage, {_S}, {_C}", _missing("Credential", "Signature"), id="key-id-third"),
    pytest.param(f"garbage, {_C}, {_G}", _missing("Credential", "SignedHeaders"), id="key-id-second"),
    pytest.param(f"garbage, Credential, {_C}", _missing("Credential", "Signature", "SignedHeaders"),
                 id="credential-name-second"),
    pytest.param(f", ,garbage, {_C}, {_G}", _missing("Credential", "Signature", "SignedHeaders"),
                 id="leading-parts-then-key-id"),
    pytest.param(f"garbage, Credential=ASIA7OSFODNN7EXAMPLE/20261228, {_G}",
                 _missing("Credential", "SignedHeaders"), id="key-id-session-digit-7"),
    pytest.param(f"garbage, Credential=APKAIOSFODNN7EXAMPLE/20261228, {_G}",
                 _missing("Credential", "SignedHeaders"), id="key-id-apka"),
    pytest.param(f"garbage, Credential={_KEY[:19]}-/20261228, {_G}",
                 _missing("Credential", "SignedHeaders"), id="key-id-any-last"),
    pytest.param(f"Cred, {_C}, {_G}", _EQ, id="first-part-starts-with-c"),
    pytest.param(f"c1, {_C}, {_G}", _missing("Credential", "SignedHeaders"), id="first-part-lower-c"),
    pytest.param(f"SignedHeaders, {_C}, {_G}", _missing("Credential", "SignedHeaders"),
                 id="first-part-starts-with-s"),
    pytest.param(f"{_C}, S1, {_G}", _EQ, id="second-part-starts-with-s"),
    pytest.param(f"{_C}, signedheaders, {_G}", _missing("SignedHeaders"), id="second-part-lower-s"),
    pytest.param(f"{_C}, Cred, {_G}", _missing("SignedHeaders"), id="second-part-starts-with-c"),
    pytest.param(f"{_C}, junk", _EQ, id="last-part-bare"),
]


@pytest.fixture
def url(endpoint_url):
    if endpoint_url and not os.environ.get("EXTENDDB_ADMIN_USER", "").strip():
        pytest.fail(
            "MISCONFIGURED: request check tests require auth-enabled extenddb "
            "(set EXTENDDB_ADMIN_USER to signal builtin auth mode)."
        )
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    return endpoint_url or f"https://dynamodb.{region}.amazonaws.com/", endpoint_url is not None


def _send(url: str, local: bool, operation: str, authorization: str) -> tuple[int, dict]:
    u = urlparse(url)
    ctx = ssl.create_default_context()
    if local:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    key = {"pk": {"S": "x"}}
    body = json.dumps(
        {"TableName": "no-such-table", "Item" if operation == "PutItem" else "Key": key}
    ).encode()
    conn = http.client.HTTPSConnection(u.hostname, u.port or 443, context=ctx, timeout=30)
    conn.putrequest("POST", "/", skip_host=True, skip_accept_encoding=True)
    for name, value in [
        ("Host", u.netloc),
        ("X-Amz-Target", f"DynamoDB_20120810.{operation}"),
        ("Content-Type", "application/x-amz-json-1.0"),
        ("X-Amz-Date", time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())),
        ("Authorization", authorization),
        ("Content-Length", str(len(body))),
    ]:
        conn.putheader(name, value)
    conn.endheaders(body)
    resp = conn.getresponse()
    text = resp.read().decode()
    conn.close()
    return resp.status, json.loads(text)


@pytest.mark.parametrize("operation", ["PutItem", "GetItem"])
@pytest.mark.parametrize("pairs,want", _ROWS)
def test_item_operation_reads_by_position_only_with_a_key_id(url, operation, pairs, want):
    header = f"{_ALG} {pairs}"
    status, payload = _send(*url, operation, header)
    assert status == 400, (status, payload)
    assert payload["__type"].endswith("#IncompleteSignatureException"), payload
    digest = base64.b64encode(hashlib.sha256(header.encode()).digest()).decode()
    assert payload["message"] == want.format(hash=digest), payload
