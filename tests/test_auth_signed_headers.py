# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The SignedHeaders host check: its names, its letter case rule, its place
among the other Authorization checks, and the signature over :authority.

These run against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset) and extenddb
(set) through the conftest.py dual-target pattern, as
test_auth_error_fidelity.py does, and reuse its request helpers.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from urllib.parse import urlparse

import pytest

from test_auth_error_fidelity import _ALG, _SIG, _UNSUPPORTED, _env_credentials
from test_auth_error_fidelity import TestRequestChecks as _RequestChecks

_HOST_NOT_SIGNED = "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization."


class TestSignedHeadersHost:
    """Each expected answer was measured against the service on 2026-12-25."""

    _describe = _RequestChecks._describe
    _raw_request = _RequestChecks._raw_request

    @pytest.fixture(autouse=True)
    def setup(self, endpoint_url):
        if endpoint_url and not os.environ.get("EXTENDDB_ADMIN_USER", "").strip():
            pytest.fail(
                "MISCONFIGURED: SignedHeaders tests require auth-enabled extenddb "
                "(set EXTENDDB_ADMIN_USER to signal builtin auth mode)."
            )
        self.endpoint_url = endpoint_url
        self.region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        self.url = endpoint_url or f"https://dynamodb.{self.region}.amazonaws.com/"

    @pytest.mark.parametrize(
        "operation,scope,algorithm,signed,stale,want",
        [
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "", False, "host", id="empty"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, ";", False, "host", id="separator-only"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "x-amz-date;x-amz-target", False, "host",
                         id="other-names"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "hosts", False, "host", id="hosts"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "x-host", False, "host", id="x-host"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "host:", False, "host", id="host-colon"),
            pytest.param("DescribeTable", "{other}/dynamodb", _ALG, "", False, "host", id="before-region"),
            pytest.param("DescribeTable", "{r}/s3", _ALG, "", False, "host", id="before-service"),
            pytest.param("DescribeTable", "{r}/dynamodb/x", _ALG, "", False, "host", id="before-credential-form"),
            pytest.param("DescribeTable", "{r}/dynamodb", "AWS4-HMAC-SHA512", "", False, "host",
                         id="before-algorithm"),
            pytest.param("DescribeTable", "{r}/dynamodb", "AWS4-HMAC-SHA512", "host", False, "algorithm",
                         id="algorithm-with-host"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "x-amz-date", True, "expired", id="after-date"),
            pytest.param("ListTables", "{r}/dynamodb", "AWS4-HMAC-SHA512", "", False, "host", id="list-tables"),
            pytest.param("GetItem", "{r}/dynamodb", _ALG, "x-amz-date;x-amz-target", False, "host",
                         id="get-item"),
            pytest.param("PutItem", "{r}/dynamodb", _ALG, "", False, "host", id="put-item"),
            pytest.param("PutItem", "{r}/dynamodb/x", _ALG, "", False, "host", id="put-item-credential-form"),
            pytest.param("PutItem", "{r}/dynamodb", "AWS4-HMAC-SHA512", "", False, "algorithm",
                         id="put-item-algorithm-first"),
            pytest.param("PutItem {}", "{r}/dynamodb", _ALG, ":AUTHORITY", False, "accepted",
                         id="put-item-empty-authority-upper-case"),
            pytest.param("PutItem {}", "{r}/dynamodb", _ALG, ":Authority", False, "accepted",
                         id="put-item-empty-authority-mixed-case"),
            pytest.param("PutItem {}", "{r}/dynamodb", _ALG, "host\xa0", False, "accepted",
                         id="put-item-empty-a0-after"),
            pytest.param("PutItem {}", "{r}/dynamodb", _ALG, "HOST\x85", False, "accepted",
                         id="put-item-empty-85-after"),
            pytest.param("PutItem {}", "{r}/dynamodb", _ALG, "\xa0", False, "host", id="put-item-empty-a0-only"),
            pytest.param("PutItem {}", "{r}/dynamodb", _ALG, "x-amz-date", False, "host",
                         id="put-item-empty-no-host"),
            pytest.param("PutItem", "{r}/dynamodb", _ALG, "host", False, "accepted", id="put-item-host"),
            pytest.param("PutItem", "{r}/dynamodb", _ALG, ":authority", False, "accepted", id="put-item-authority"),
            pytest.param("BatchWriteItem", "{r}/dynamodb", "AWS4-HMAC-SHA512", "", False, "algorithm",
                         id="batch-write-algorithm-first"),
            pytest.param("BatchWriteItem {}", "{r}/dynamodb", _ALG, ":AUTHORITY;x-amz-date", False, "accepted",
                         id="batch-write-empty-authority-upper-case"),
            pytest.param("BatchWriteItem {}", "{r}/dynamodb", _ALG, "x-amz-date", False, "host",
                         id="batch-write-empty-no-host"),
            pytest.param("BatchWriteItem", "{r}/dynamodb", _ALG, ":authority;x-amz-date", False, "accepted",
                         id="batch-write-authority"),
            pytest.param("BatchWriteItem", "{r}/dynamodb", _ALG, "host;x-amz-date", False, "accepted",
                         id="batch-write-host"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "HOST;x-amz-date", False, "accepted",
                         id="host-upper-case"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "hoSt", False, "accepted", id="host-mixed-case"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "x-amz-date;host", False, "accepted",
                         id="host-last"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, ";host", False, "accepted", id="empty-name-first"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "host;", False, "accepted", id="empty-name-last"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "host ", False, "accepted", id="space-after"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "host\xa0", False, "accepted", id="a0-after"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "host\x85", False, "accepted", id="85-after"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, "\xa0host", False, "missing-equal-sign",
                         id="a0-before"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, ":authority", False, "accepted", id="authority"),
            pytest.param("DescribeTable", "{r}/dynamodb", _ALG, ":AUTHORITY", False, "accepted",
                         id="authority-upper-case"),
        ],
    )
    def test_signed_headers_must_name_the_host(self, operation, scope, algorithm, signed, stale, want):
        # Measured against the service on 2026-12-25, 2026-12-29 and
        # 2026-12-30, each request twice, with an unknown key: SignedHeaders
        # must name host or :authority, in any letter case. The bytes A0 and
        # 85 after a name end it as a space does. The check comes after the
        # request date, before the Credential form, the scope and the key
        # lookup, and before the algorithm except where the parts are read by
        # position. An operation followed by {} sends that body.
        operation, _, raw = operation.partition(" ")
        other = "us-west-2" if self.region != "us-west-2" else "us-east-1"
        scope = scope.format(r=self.region, other=other)
        when = time.gmtime(time.time() - 3600) if stale else time.gmtime()
        header = (
            f"{algorithm} Credential=AKIAIOSFODNN7EXAMPLE/{time.strftime('%Y%m%d', when)}/{scope}/aws4_request, "
            f"SignedHeaders={signed}, {_SIG}"
        )
        status, payload = self._describe(header, "X-Amz-Date", operation, when, empty_body=raw == "{}")
        assert status == 400, (status, payload)
        kind = payload["__type"].rsplit("#", 1)[-1]
        if want == "host":
            assert (kind, payload["message"]) == ("InvalidSignatureException", _HOST_NOT_SIGNED), payload
        elif want == "accepted":
            assert kind == "UnrecognizedClientException", payload
        elif want == "algorithm":
            assert (kind, payload["message"]) == ("IncompleteSignatureException", _UNSUPPORTED.format(algorithm))
        elif want == "missing-equal-sign":
            assert kind == "IncompleteSignatureException", payload
            assert payload["message"].startswith("Invalid key=value pair (missing equal-sign)"), payload
        else:
            # The class differs from the service's, which names the dates.
            assert payload["message"].startswith("Signature expired"), payload

    @pytest.mark.parametrize("operation", ["PutItem", "GetItem"])
    @pytest.mark.parametrize(
        "signed",
        [
            pytest.param("content-type;host\x85;x-amz-date;x-amz-target", id="85-after"),
            pytest.param("content-type;host\xa0;x-amz-date;x-amz-target", id="a0-after"),
            pytest.param("\x85host;x-amz-date", id="85-before"),
        ],
    )
    def test_a_known_key_needs_host_as_a_whole_name(self, operation, signed):
        # Measured against the service on 2026-12-30, each request twice: a
        # known key with host cut at A0 or 85 is refused before the signature
        # is compared, so it never signs Host with an empty value.
        access_key, _, token = _env_credentials()
        today = time.strftime("%Y%m%d", time.gmtime())
        header = (
            f"{_ALG} Credential={access_key}/{today}/{self.region}/dynamodb/aws4_request, "
            f"SignedHeaders={signed}, {_SIG}"
        )
        extra = (("X-Amz-Security-Token", token),) if token else ()
        status, payload = self._describe(header, "X-Amz-Date", operation, extra=extra)
        assert status == 400, (status, payload)
        if self.endpoint_url:
            # The service gives IncompleteSignatureException here, as it reads
            # the parts by position; extenddb gives the answer main gave.
            assert payload["message"] == _HOST_NOT_SIGNED, payload
        else:
            assert payload["__type"].endswith("#IncompleteSignatureException"), payload

    def _signed_with_authority(
        self, signed: str, authority: str, hashed: str | None = None, operation: str = "DescribeTable"
    ) -> tuple[int, dict]:
        """DescribeTable or GetItem of a missing table signed with the environment's key.

        The canonical request lists the names ``hashed`` (``signed`` by
        default) in that order, and carries ``authority`` as the value of a
        signed ``:authority`` and each other signed name's header value.
        """
        hashed = hashed or signed
        access_key, secret_key, token = _env_credentials()
        u = urlparse(self.url)
        amz = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        headers = {
            "host": u.netloc,
            "x-amz-target": f"DynamoDB_20120810.{operation}",
            "content-type": "application/x-amz-json-1.0",
            "x-amz-date": amz,
        }
        if token:
            headers["x-amz-security-token"] = token
            signed += ";x-amz-security-token"
            hashed += ";x-amz-security-token"
        request = {"TableName": "no-such-table"}
        if operation == "GetItem":
            request["Key"] = {"pk": {"S": "x"}}
        body = json.dumps(request).encode()
        lines = "".join(
            f"{n.lower()}:{authority if n.lower() == ':authority' else headers[n.lower()]}\n"
            for n in hashed.split(";")
        )
        creq = "\n".join(["POST", "/", "", lines, hashed.lower(), hashlib.sha256(body).hexdigest()])
        scope = f"{amz[:8]}/{self.region}/dynamodb/aws4_request"
        sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
        key = ("AWS4" + secret_key).encode()
        for part in (amz[:8], self.region, "dynamodb", "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        sig = hmac.new(key, sts.encode(), hashlib.sha256).hexdigest()
        headers["authorization"] = (
            f"{_ALG} Credential={access_key}/{scope}, SignedHeaders={signed}, Signature={sig}"
        )
        status, text, _ = self._raw_request("POST", "/", list(headers.items()), body=body)
        return status, json.loads(text)

    @pytest.mark.parametrize(
        "signed,hashed,authority,served",
        [
            pytest.param(":authority;x-amz-date", None, "{host}", True, id="host-value"),
            pytest.param(":AUTHORITY;x-amz-date", None, "{host}", True, id="host-value-upper-case"),
            pytest.param(":authority;host;x-amz-date", None, "{host}", True, id="beside-host"),
            pytest.param(":authority;x-amz-date", None, "", False, id="empty"),
            pytest.param(":authority;host;x-amz-date", None, "", False, id="empty-beside-host"),
            pytest.param("host;:authority;x-amz-date", None, "{host}", False, id="unsorted-as-sent"),
            pytest.param("host;:authority;x-amz-date", ":authority;host;x-amz-date", "{host}", True,
                         id="unsorted-sorted"),
            pytest.param("x-amz-date;:authority", None, "{host}", False, id="last-as-sent"),
            pytest.param("x-amz-date;:authority", ":authority;x-amz-date", "{host}", True, id="last-sorted"),
            pytest.param(":authority;:authority;x-amz-date", None, "{host}", False, id="repeated-as-sent"),
            pytest.param(":authority;:authority;x-amz-date", ":authority;x-amz-date", "{host}", True,
                         id="repeated-once"),
            pytest.param(";:authority;x-amz-date;", ":authority;x-amz-date", "{host}", True, id="empty-names"),
        ],
    )
    def test_signed_authority_carries_the_host_value(self, signed, hashed, authority, served):
        # Measured against the service on 2026-12-25 and 2026-12-29, each
        # request twice: a signed :authority is canonicalized with the Host
        # value, and the signature covers the names sorted and once each.
        status, payload = self._signed_with_authority(
            signed, authority.format(host=urlparse(self.url).netloc), hashed
        )
        assert status == 400, (status, payload)
        if served:
            assert payload["__type"].endswith("#ResourceNotFoundException"), payload
        else:
            assert payload["__type"].endswith("#InvalidSignatureException"), payload
            assert payload["message"].startswith("The request signature we calculated does not match"), payload

    @pytest.mark.parametrize(
        "operation,hashed,served",
        [
            pytest.param("GetItem", None, True, id="get-item-as-sent"),
            pytest.param("GetItem", "host;x-amz-date", False, id="get-item-sorted"),
            pytest.param("DescribeTable", None, False, id="describe-table-as-sent"),
            pytest.param("DescribeTable", "host;x-amz-date", True, id="describe-table-sorted"),
        ],
    )
    def test_item_operations_sign_the_names_in_the_order_sent(self, operation, hashed, served):
        # Measured against the service on 2026-12-30, each request twice: with
        # a valid body GetItem signs the names in the order sent, and
        # DescribeTable signs them sorted.
        status, payload = self._signed_with_authority("x-amz-date;host", "", hashed, operation)
        assert status == 400, (status, payload)
        if served:
            assert payload["__type"].endswith("#ResourceNotFoundException"), payload
        else:
            assert payload["message"].startswith("The request signature we calculated does not match"), payload

    @pytest.mark.parametrize(
        "signed,want",
        [
            pytest.param("x-amz-date;x-amz-target", _HOST_NOT_SIGNED, id="no-host"),
            pytest.param("HOST;x-amz-date", None, id="host-upper-case"),
            pytest.param(":authority;x-amz-date", None, id="authority"),
        ],
    )
    def test_signed_headers_for_a_known_key(self, signed, want):
        # Measured against the service on 2026-12-25, each request twice: a
        # key the service knows gets the host text before the signature is
        # compared, and a zero signature over host or :authority mismatches.
        access_key, _, token = _env_credentials()
        today = time.strftime("%Y%m%d", time.gmtime())
        header = (
            f"{_ALG} Credential={access_key}/{today}/{self.region}/dynamodb/aws4_request, "
            f"SignedHeaders={signed}, {_SIG}"
        )
        extra = (("X-Amz-Security-Token", token),) if token else ()
        status, payload = self._describe(header, "X-Amz-Date", extra=extra)
        assert status == 400, (status, payload)
        assert payload["__type"].endswith("#InvalidSignatureException"), payload
        if want is None:
            assert payload["message"].startswith("The request signature we calculated does not match"), payload
        else:
            assert payload["message"] == want, payload
