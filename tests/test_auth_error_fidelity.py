# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Auth error fidelity tests — validate extenddb error responses match real DynamoDB.

These tests send intentionally bad credentials to the DynamoDB endpoint and
verify the error code, HTTP status, and message structure. They run against
both real DynamoDB (when EXTENDDB_TEST_ENDPOINT is unset) and extenddb (when set),
using the standard conftest.py dual-target pattern.

No management API access is needed — any bogus AKIA* key or wrong secret
produces the error responses we want to validate.

REQ-TEST-001, REQ-AUTH-001
"""

from __future__ import annotations

import base64
import email.utils
import hashlib
import json
import os
import time
from typing import Any
from urllib.parse import urlparse

import boto3
import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config as BotoConfig
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from conftest import scoped_table
from test_sigv4_scope_date import SCOPE_DATE_MESSAGE


def _make_client(endpoint_url: str | None, access_key: str, secret_key: str) -> Any:
    """Create a boto3 DynamoDB client with explicit credentials."""
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": region,
        "aws_access_key_id": access_key,
        "aws_secret_access_key": secret_key,
        "config": BotoConfig(retries={"max_attempts": 0}),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        # D4: Self-signed certs from ``extenddb init`` — disable SSL verification.
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)
class TestAuthErrorFidelity:
    """Validate auth error responses match real DynamoDB behavior.

    These tests exercise credential failure paths that work identically
    against real DynamoDB and extenddb — no management API required.

    When targeting extenddb, auth must be enabled (auth.provider = "builtin").
    In Mode 1 (auth.provider = "none"), extenddb accepts all requests regardless
    of credentials, so these tests are skipped.
    """

    @pytest.fixture(autouse=True)
    def setup(self, endpoint_url):
        # When targeting extenddb (endpoint_url is set), skip unless auth is enabled.
        # EXTENDDB_ADMIN_USER being set signals that extenddb is running with builtin auth.
        # When targeting real DynamoDB (endpoint_url is None), always run.
        if endpoint_url and not os.environ.get("EXTENDDB_ADMIN_USER", "").strip():
            pytest.fail(
                "MISCONFIGURED: Auth error fidelity tests require auth-enabled extenddb "
                "(set EXTENDDB_ADMIN_USER to signal builtin auth mode). "
                "These must be set by devtools/run-tests before test execution."
            )
        self.endpoint_url = endpoint_url

    def test_invalid_access_key_returns_unrecognized_client(self):
        """Completely bogus access key returns UnrecognizedClientException.

        Real DynamoDB returns HTTP 400 with __type ending in
        UnrecognizedClientException. extenddb must match.
        """
        client = _make_client(
            self.endpoint_url,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
        with pytest.raises(ClientError) as exc_info:
            client.list_tables()

        err = exc_info.value.response
        assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert err["Error"]["Code"] == "UnrecognizedClientException"

    def test_invalid_access_key_message_structure(self):
        """Error message for invalid access key mentions the key ID.

        Real DynamoDB: "The security token included in the request is invalid."
        """
        client = _make_client(
            self.endpoint_url,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
        with pytest.raises(ClientError) as exc_info:
            client.list_tables()

        msg = exc_info.value.response["Error"].get("Message", "")
        # Real DynamoDB says "The security token included in the request is invalid."
        assert "security token" in msg.lower() or "invalid" in msg.lower()

    def test_wrong_secret_key_returns_unrecognized_client(self):
        """Valid-format access key with wrong secret returns expected error.

        Both real DynamoDB and extenddb should return HTTP 400 with
        UnrecognizedClientException (the key doesn't exist in either case,
        so the error is the same as an invalid key).
        """
        client = _make_client(
            self.endpoint_url,
            "AKIA0000000000000000",
            "0000000000000000000000000000000000000000",
        )
        with pytest.raises(ClientError) as exc_info:
            client.list_tables()

        err = exc_info.value.response
        assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert err["Error"]["Code"] == "UnrecognizedClientException"

    def test_empty_access_key_rejected(self):
        """Empty access key is rejected with an auth error.

        boto3 may raise a different error for empty credentials, but if
        the request reaches the server, it must be rejected.
        """
        # boto3 with empty string credentials still sends a SigV4 header.
        client = _make_client(self.endpoint_url, "X", "X")
        with pytest.raises(ClientError) as exc_info:
            client.list_tables()

        err = exc_info.value.response
        # Either UnrecognizedClientException or InvalidSignatureException.
        assert err["Error"]["Code"] in (
            "UnrecognizedClientException",
            "InvalidSignatureException",
        )
        assert err["ResponseMetadata"]["HTTPStatusCode"] == 400


class TestSignedPayloadIntegrity:
    """The signature must cover the body the server receives.

    A SigV4 signature includes the SHA-256 of the request body. A server that
    takes that hash from the client's ``x-amz-content-sha256`` header instead
    of hashing the body it received lets anyone between client and server
    rewrite a signed request into a different request of the same operation.
    These tests sign one body, transmit another, and require the rejection.
    """

    @pytest.fixture(autouse=True)
    def setup(self, endpoint_url):
        if endpoint_url and not os.environ.get("EXTENDDB_ADMIN_USER", "").strip():
            pytest.fail(
                "MISCONFIGURED: signed payload tests require auth-enabled extenddb "
                "(set EXTENDDB_ADMIN_USER to signal builtin auth mode)."
            )
        self.endpoint_url = endpoint_url

    @pytest.fixture(scope="class")
    def table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def _post_signed_then_swapped(
        self, signed_body: dict, sent_body: dict, add_hash_header: bool
    ) -> requests.Response:
        """Sign ``signed_body``, then send ``sent_body`` under that signature.

        With ``add_hash_header`` the request also carries
        ``x-amz-content-sha256`` set to the hash of the signed body and signed
        as a header, the shape a forwarding proxy would produce. Credentials
        come from the environment, as in the other raw-request tests.
        """
        access_key = os.environ.get("AWS_ACCESS_KEY_ID", "")
        secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
        if not (access_key and secret_key):
            pytest.skip("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required to sign")
        token = os.environ.get("AWS_SESSION_TOKEN") or None
        region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        url = self.endpoint_url or f"https://dynamodb.{region}.amazonaws.com/"

        signed_bytes = json.dumps(signed_body).encode("utf-8")
        headers = {
            "X-Amz-Target": "DynamoDB_20120810.PutItem",
            "Content-Type": "application/x-amz-json-1.0",
        }
        if add_hash_header:
            headers["X-Amz-Content-SHA256"] = hashlib.sha256(signed_bytes).hexdigest()
        aws_req = AWSRequest(method="POST", url=url, data=signed_bytes, headers=headers)
        SigV4Auth(Credentials(access_key, secret_key, token), "dynamodb", region).add_auth(
            aws_req
        )

        return requests.post(
            url,
            data=json.dumps(sent_body).encode("utf-8"),
            headers=dict(aws_req.headers),
            # extenddb serves a self-signed certificate; the service does not.
            verify=self.endpoint_url is None,
        )

    @pytest.mark.parametrize(
        "add_hash_header",
        [False, True],
        ids=["no-hash-header", "hash-header-of-signed-body"],
    )
    def test_body_changed_after_signing_is_rejected(
        self, dynamodb_client, table, add_hash_header
    ):
        signed = {"TableName": table, "Item": {"pk": {"S": "signed"}}}
        sent = {
            "TableName": table,
            "Item": {"pk": {"S": "tampered"}, "injected": {"S": "yes"}},
        }

        resp = self._post_signed_then_swapped(signed, sent, add_hash_header)

        assert resp.status_code == 400, f"expected 400, got {resp.status_code}: {resp.text}"
        assert resp.json()["__type"].endswith("InvalidSignatureException"), resp.text
        for pk in ("signed", "tampered"):
            got = dynamodb_client.get_item(
                TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
            )
            assert "Item" not in got, f"item {pk!r} was stored from an unsigned body"

    def test_unchanged_body_is_accepted(self, dynamodb_client, table):
        body = {"TableName": table, "Item": {"pk": {"S": "intact"}}}

        resp = self._post_signed_then_swapped(body, body, add_hash_header=True)

        assert resp.status_code == 200, f"expected 200, got {resp.status_code}: {resp.text}"
        got = dynamodb_client.get_item(
            TableName=table, Key={"pk": {"S": "intact"}}, ConsistentRead=True
        )
        assert got["Item"]["pk"]["S"] == "intact"


def _env_credentials() -> tuple[str, str, str | None]:
    """Credentials to sign with: the environment first, then the SDK's chain."""
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    if access_key and secret_key:
        return access_key, secret_key, os.environ.get("AWS_SESSION_TOKEN") or None
    resolved = boto3.Session().get_credentials()
    if resolved is None:
        pytest.skip("no credentials available to sign the request")
    frozen = resolved.get_frozen_credentials()
    return frozen.access_key, frozen.secret_key, frozen.token


# The documentation's example key and a zero signature.
_ALG = "AWS4-HMAC-SHA256"
_CRED = "Credential=AKIAIOSFODNN7EXAMPLE/20261120/us-east-1/dynamodb/aws4_request"
_SH = "SignedHeaders=host;x-amz-target"
_SIG = "Signature=" + "0" * 64
# The same key with a scope date of the send day, filled in by the test.
_CRED_TODAY = "Credential=AKIAIOSFODNN7EXAMPLE/{today}/us-east-1/dynamodb/aws4_request"

# The service's texts for a malformed Authorization header. {hash} is the
# Base64 of the SHA-256 of the value without the spaces and tabs at its ends,
# with each byte read as a Latin-1 character. {header} is that value.
_PAIR = (
    "Invalid key=value pair ({}) in Authorization header "
    "(hashed with SHA-256 and encoded with Base64): '{{hash}}'."
)
_EQ = _PAIR.format("missing equal-sign")
_KEY = _PAIR.format("missing key")
_CASE = "Algorithm must start with 'AWS4-'; got '{header}'"
_UNSUPPORTED = "Unsupported AWS 'algorithm': '{}'. "
_HTTP_DATE = "Sat, 21 Nov 2026 01:36:16 GMT"
_BAD_DATE = "Date must be in ISO-8601 'basic format'. Got '{}'. See http://en.wikipedia.org/wiki/ISO_8601"
_DATE = _BAD_DATE.format(_HTTP_DATE)
# A date with a byte above 0x7F, which goes out as one byte.
_BYTE_DATE = "20261202T210318Z\x80"
_BYTE_DATE_TEXT = _BAD_DATE.format(_BYTE_DATE)
_UNKNOWN_KEY = "The security token included in the request is invalid."

# The forms of the request date, measured against the service on 2026-11-21
# and 2026-11-22 with the documented example key and a zero signature: the
# strftime template of X-Amz-Date, the shift of the time it shows in seconds
# (a zone offset or a stale clock), the scope date (the UTC day, the day
# before, or the day the shifted time shows) and the answer. "key" is the
# unknown-key error: the date was read and the scope matched, so the key was
# looked up. "format" is the basic format text with the value. "skew" is the
# refusal of a date outside the window, whose type and text are not compared
# here. The service checks each part against a limit (month 12, day 31, hour
# 24, minute 60, second 60, two digits of offset hours and minutes) and adds
# the parts up with no calendar check, so a row read that way is shifted to
# land outside the window at any hour: a midnight is the day before, 24:00:00
# is the day after, 31 November is next year's, month 00 is last year's
# January, and minute 60 is the day before (it reads as the top of the next
# hour, which is inside the window only during the last quarter of each hour).
_DATE_FORMS = [
    pytest.param("%Y-%m-%dT%H:%M:%SZ", 0, "utc", "key", id="extended"),
    pytest.param("%Y-%m-%dT%H:%M:%S.123Z", 0, "utc", "key", id="extended-fraction"),
    pytest.param("%Y-%m-%dT%H:%M:%S.123456Z", 0, "utc", "key", id="extended-microseconds"),
    pytest.param("%Y-%m-%dT%H:%M:%S+00:00", 0, "utc", "key", id="extended-utc-offset"),
    pytest.param("%Y-%m-%dT%H:%M:%S+01:00", 3600, "utc", "key", id="extended-plus-one"),
    pytest.param("%Y-%m-%dT%H:%M:%S", 0, "utc", "key", id="extended-no-zone"),
    pytest.param("%Y-%m-%dt%H:%M:%Sz", 0, "utc", "format", id="lower-case-t-and-z"),
    pytest.param("%Y-%m-%d %H:%M:%SZ", 0, "utc", "format", id="space-for-t"),
    pytest.param("%Y-%m-%d", -86400, "shown", "skew", id="date-only"),
    pytest.param("%Y%m%dT%H%M%S.123Z", 0, "utc", "key", id="basic-fraction"),
    pytest.param("%Y%m%dT%H%M%S", 0, "utc", "key", id="basic-no-zone"),
    pytest.param("%Y-%m-%dT%H%M%SZ", 0, "utc", "key", id="extended-date-basic-time"),
    pytest.param("%Y%m%dT%H:%M:%SZ", 0, "utc", "key", id="basic-date-extended-time"),
    pytest.param("%Y-%m-%dT%H:%M:%SZ", -20 * 60, "utc", "skew", id="extended-twenty-minutes-old"),
    pytest.param("%Y-%m-%dT%H:%M:%SZ", 0, "previous", "scope", id="extended-scope-day-before"),
    pytest.param("%Y%m%dT%H%M%SZ", 0, "utc", "key", id="basic"),
    pytest.param("%Y%m%dT%H%M%SZ", 0, "previous", "scope", id="basic-scope-day-before"),
    pytest.param("%Y-%m-%dT%H:%M:%S+03:00", 3 * 3600, "utc", "key", id="extended-plus-three"),
    pytest.param("%Y-%m-%dT%H:%M:%S+26:00", 26 * 3600, "shown", "scope", id="extended-offset-local-scope"),
    pytest.param("%Y-%m-%dT%H:%M:%S-05:00", -5 * 3600, "utc", "key", id="extended-minus-five"),
    pytest.param("%Y-%m-%dT%H:%M:%S+0100", 3600, "utc", "key", id="extended-offset-no-colon"),
    pytest.param("%Y-%m-%dT%H:%M:%S+01", 3600, "utc", "key", id="extended-offset-hours"),
    pytest.param("%Y-%m-%dT%H:%M:%S.Z", 0, "utc", "key", id="extended-empty-fraction"),
    pytest.param("%Y-%m-%dT%H:%MZ", 0, "utc", "format", id="extended-no-seconds"),
    pytest.param("%Y-%m%dT%H:%M:%SZ", 0, "utc", "format", id="half-extended-date-1"),
    pytest.param("%Y%m-%dT%H:%M:%SZ", 0, "utc", "format", id="half-extended-date-2"),
    pytest.param("%Y-%m-%dT%H:%M%SZ", 0, "utc", "format", id="half-extended-time"),
    pytest.param("%Y-%m-%dZ", 0, "utc", "format", id="date-and-zone"),
    pytest.param("%Y-%m-%dT", -86400, "shown", "skew", id="date-and-t"),
    pytest.param("%Y-%m-%dT%H:%M:%S,123Z", 0, "utc", "format", id="comma-fraction"),
    pytest.param("%Y%m%dT%H%MZ", 0, "utc", "format", id="basic-no-seconds"),
    pytest.param("%Y-%m-%dT%H:%M:%S+26:00", 26 * 3600, "utc", "key", id="offset-26-hours"),
    pytest.param("%Y-%m-%dT%H:%M:%S+01:60", 2 * 3600, "utc", "key", id="offset-01-60"),
    pytest.param("20261399T000000Z", 0, "utc", "format", id="month-13-day-99"),
    pytest.param("%Y%m%dT240000Z", 86400, "utc", "skew", id="hour-24"),
    pytest.param("%Y%m%dT%H6000Z", -86400, "utc", "skew", id="minute-60"),
    pytest.param("%Y%m%dT%H%M60Z", -60, "utc", "key", id="second-60"),
    pytest.param("2026-02-30T%H:%M:%SZ", 0, "utc", "skew", id="february-30"),
    pytest.param("%Y13%dT%H%M%SZ", 0, "utc", "format", id="month-13"),
    pytest.param("%Y%m99T%H%M%SZ", 0, "utc", "format", id="day-99"),
    pytest.param("%Y%m00T%H%M%SZ", 0, "utc", "skew", id="day-00"),
    pytest.param("%Y1131T%H%M%SZ", 366 * 86400, "utc", "skew", id="november-31"),
    pytest.param("%Y00%dT%H%M%SZ", -366 * 86400, "utc", "skew", id="month-00"),
    pytest.param("%Y%m%dT25%M%SZ", 0, "utc", "format", id="hour-25"),
    pytest.param("%Y%m%dT99%M%SZ", 0, "utc", "format", id="hour-99"),
    pytest.param("%Y%m%dT%H99%SZ", 0, "utc", "format", id="minute-99"),
    pytest.param("%Y%m%dT%H%M99Z", 0, "utc", "format", id="second-99"),
    pytest.param("%Y-%m-%dT%H:%M:%S+99:00", 0, "utc", "skew", id="offset-99-hours"),
    pytest.param("%Y-%m-%dT%H:%M:%S+00:99", 0, "utc", "skew", id="offset-99-minutes"),
    pytest.param("%Y-%m-%dT24:00:00Z", 86400, "utc", "skew", id="extended-hour-24"),
    # Five digits of time (measured 2026-11-22 00:52Z: `20261122T00524Z`).
    pytest.param("%Y%m%dT%H%M0Z", 0, "utc", "format", id="five-digit-time"),
    pytest.param("%Y-%m-%dTZ", 0, "utc", "format", id="t-and-zone"),
    # Measured 2026-12-03 13:05Z. The minus of an offset applies to the hours
    # only, so -03:30 is 2 h 30 min behind UTC and -00:30 is 30 min ahead.
    pytest.param("%Y-%m-%dT%H:%M:%S-03:30", -9000, "utc", "key", id="minus-three-thirty"),
    pytest.param("%Y%m%dT%H%M%S-0330", -9000, "utc", "key", id="basic-minus-three-thirty"),
    pytest.param("%Y-%m-%dT%H:%M:%S-00:30", 1800, "utc", "key", id="minus-zero-thirty"),
    pytest.param("%Y-%m-%dT%H:%M:%S.123456789Z", 0, "utc", "key", id="nine-digit-fraction"),
    pytest.param("%Y-%m-%dT%H:%M:%S.1234567890Z", 0, "utc", "format", id="ten-digit-fraction"),
    pytest.param("%Y%m%dT%H61%SZ", 0, "utc", "format", id="minute-61"),
    pytest.param("%Y%m%dT%H%M61Z", 0, "utc", "format", id="second-61"),
    pytest.param("%Y%m32T%H%M%SZ", 0, "utc", "format", id="day-32"),
    pytest.param("%Y-%m-%dT%H:%M:%S+5:30", 0, "utc", "format", id="one-digit-offset-hour"),
    pytest.param("%Y-%m-%dT%H:%M:%S+05:30:00", 0, "utc", "format", id="text-after-offset"),
    pytest.param("%Y-%m-%dT%H:%M:%S.12,3Z", 0, "utc", "format", id="comma-in-fraction"),
    pytest.param("0000%m%dT%H%M%SZ", 0, "utc", "format", id="year-0000"),
    pytest.param("%Y-%m-%dT%H:%M:%Sz", 0, "utc", "key", id="lower-case-z"),
]


def _missing(*names: str, date: bool = False) -> str:
    """The service's text for missing parameters and a missing date header."""
    sentences = [f"Authorization header requires '{name}' parameter." for name in names]
    if date:
        sentences.append(
            "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header."
        )
    return " ".join(sentences) + " (Hashed with SHA-256 and encoded with Base64) Authorization={hash}"


class TestRequestChecks:
    """Checks on the signed request other than the signature itself.

    Each expected message was measured against the service on 2026-09-16.
    """

    @pytest.fixture(autouse=True)
    def setup(self, endpoint_url):
        if endpoint_url and not os.environ.get("EXTENDDB_ADMIN_USER", "").strip():
            pytest.fail(
                "MISCONFIGURED: request check tests require auth-enabled extenddb "
                "(set EXTENDDB_ADMIN_USER to signal builtin auth mode)."
            )
        self.endpoint_url = endpoint_url
        self.region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        self.url = endpoint_url or f"https://dynamodb.{self.region}.amazonaws.com/"

    def _post(self, body: dict, *, headers: dict | None = None, region: str | None = None,
              token: str | None = "env", lead: str = "") -> requests.Response:
        """Sign and send one ListTables-style request with botocore's signer.

        ``headers`` are added before signing so they are covered. ``region``
        overrides the credential scope. ``token`` "env" uses the environment's
        session token, if any; None sends no token; a string sends that token.
        ``lead`` goes between the algorithm's space and the first part of the
        Authorization value, which the signature does not cover.
        """
        access_key, secret_key, env_token = _env_credentials()
        if token == "env":
            token = env_token
        body_bytes = json.dumps(body).encode("utf-8")
        hdrs = {
            "X-Amz-Target": "DynamoDB_20120810.ListTables",
            "Content-Type": "application/x-amz-json-1.0",
        }
        hdrs.update(headers or {})
        aws_req = AWSRequest(method="POST", url=self.url, data=body_bytes, headers=hdrs)
        SigV4Auth(Credentials(access_key, secret_key, token), "dynamodb", region or self.region).add_auth(aws_req)
        sent = dict(aws_req.headers)
        sent["Authorization"] = sent["Authorization"].replace(" ", " " + lead, 1)
        return requests.post(
            self.url,
            data=body_bytes,
            headers=sent,
            verify=self.endpoint_url is None,
        )

    @pytest.mark.parametrize("lead", [",", ",,", " ,"], ids=["comma", "two-commas", "space-and-comma"])
    def test_item_operation_parts_after_commas_authenticate(self, lead):
        # Measured against the service on 2026-12-07 on the nine item
        # operations that read the parts by position: commas before the first
        # part are skipped, so the request authenticates and the missing table
        # answers. A space after the commas is refused (the comma-and-space
        # row of test_item_operation_authorization_header).
        body = {"TableName": "no-such-table", "Item": {"pk": {"S": "x"}}}
        resp = self._post(body, headers={"X-Amz-Target": "DynamoDB_20120810.PutItem"}, lead=lead)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("#ResourceNotFoundException"), resp.text
        assert resp.json()["message"] == "Requested resource not found", resp.text

    def test_scope_for_another_region_is_rejected(self):
        other = "us-west-2" if self.region != "us-west-2" else "us-east-1"
        resp = self._post({}, region=other)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("InvalidSignatureException"), resp.text
        assert resp.json()["message"] == "Credential should be scoped to a valid region. "

    def test_scope_wrong_in_region_and_service_reports_both(self):
        access_key, secret_key, token = _env_credentials()
        other = "us-west-2" if self.region != "us-west-2" else "us-east-1"
        body_bytes = json.dumps({}).encode("utf-8")
        aws_req = AWSRequest(
            method="POST",
            url=self.url,
            data=body_bytes,
            headers={
                "X-Amz-Target": "DynamoDB_20120810.ListTables",
                "Content-Type": "application/x-amz-json-1.0",
            },
        )
        SigV4Auth(Credentials(access_key, secret_key, token), "s3", other).add_auth(aws_req)
        resp = requests.post(self.url, data=body_bytes, headers=dict(aws_req.headers), verify=self.endpoint_url is None)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("InvalidSignatureException"), resp.text
        assert resp.json()["message"] == (
            "Credential should be scoped to a valid region. "
            "Credential should be scoped to correct service: 'dynamodb'. "
        )

    def test_unknown_key_with_another_region_reports_the_scope(self):
        # Measured against the service on 2026-10-23: the scope is checked
        # before the access key is looked up, so an unknown key scoped to
        # another region gets the scope message, not the invalid-key error.
        other = "us-west-2" if self.region != "us-west-2" else "us-east-1"
        body_bytes = json.dumps({}).encode("utf-8")
        aws_req = AWSRequest(
            method="POST",
            url=self.url,
            data=body_bytes,
            headers={
                "X-Amz-Target": "DynamoDB_20120810.ListTables",
                "Content-Type": "application/x-amz-json-1.0",
            },
        )
        SigV4Auth(Credentials("AKIAEXAMPLEEXAMPLE01", "x" * 40, None), "dynamodb", other).add_auth(aws_req)
        resp = requests.post(self.url, data=body_bytes, headers=dict(aws_req.headers), verify=self.endpoint_url is None)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("InvalidSignatureException"), resp.text
        assert resp.json()["message"] == "Credential should be scoped to a valid region. "

    def test_duplicate_host_header_is_refused(self):
        # The service's front end refuses a request with two host headers
        # before it reaches signing (measured 2026-10-23 on POST /: 400,
        # Connection: close, and an HTML error page instead of a JSON
        # error). The body assertion runs against extenddb only, and it is
        # what separates the listener's refusal from the handler's
        # MissingAuthenticationToken, which answers 400 as well.
        u = urlparse(self.url)
        status, text, connection = self._raw_request(
            "POST",
            "/",
            [
                ("Host", u.netloc),
                ("Host", "evil.example.com"),
                ("X-Amz-Target", "DynamoDB_20120810.ListTables"),
                ("Content-Type", "application/x-amz-json-1.0"),
            ],
            body=b"{}",
        )
        assert status == 400, (status, text[:200])
        assert connection == "close", connection
        if self.endpoint_url is not None:
            assert text == "400 Bad Request", text[:200]

    def _raw_request(self, method: str, path: str, headers: list[tuple[str, str]], body: bytes = b""):
        """Send one request with each header on its own line, repeats included.

        Returns (status, body text, Connection header). http.client sends the
        headers in the order given, so a repeated name goes out twice.
        """
        import http.client  # noqa: PLC0415
        import ssl  # noqa: PLC0415
        from urllib.parse import urlparse  # noqa: PLC0415

        u = urlparse(self.url)
        ctx = ssl.create_default_context()
        if self.endpoint_url is not None:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(u.hostname, u.port or 443, context=ctx, timeout=30)
        conn.putrequest(method, path, skip_host=True, skip_accept_encoding=True)
        for k, v in headers:
            conn.putheader(k, v)
        if body or method == "POST":
            conn.putheader("Content-Length", str(len(body)))
        conn.endheaders()
        if body:
            conn.send(body)
        resp = conn.getresponse()
        text = resp.read().decode(errors="replace")
        connection = resp.getheader("Connection")
        conn.close()
        return resp.status, text, connection

    @pytest.mark.parametrize("path", ["/console/login", "/management/accounts", "/health"])
    def test_duplicate_host_header_is_refused_on_every_route(self, path):
        # The refusal is a property of the listener, not of the DynamoDB
        # route: the console, the management API and the health check get
        # the same 400 with the connection closed.
        if self.endpoint_url is None:
            pytest.skip("console and management routes exist on extenddb only")
        u = urlparse(self.url)
        status, text, connection = self._raw_request(
            "GET", path, [("Host", u.netloc), ("Host", "evil.example.com")]
        )
        assert status == 400, (path, status, text[:200])
        assert text == "400 Bad Request", (path, text[:200])
        assert connection == "close", (path, connection)

    @pytest.mark.parametrize("path", ["/console/login", "/management/accounts", "/health"])
    def test_duplicate_authorization_header_is_refused_on_every_route(self, path):
        if self.endpoint_url is None:
            pytest.skip("console and management routes exist on extenddb only")
        u = urlparse(self.url)
        status, text, connection = self._raw_request(
            "GET",
            path,
            [
                ("Host", u.netloc),
                ("Authorization", "Basic YWRtaW46eA=="),
                ("Authorization", "Basic YWRtaW46eQ=="),
            ],
        )
        assert status == 400, (path, status, text[:200])
        assert text == "400 Bad Request", (path, text[:200])
        assert connection == "close", (path, connection)

    def test_duplicate_authorization_header_is_refused_on_the_data_plane(self):
        # Measured against the service on 2026-10-23: two Authorization
        # headers get the front end's 400 Bad Request with the connection
        # closed, before authentication runs.
        u = urlparse(self.url)
        auth = (
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLEEXAMPLE01/20260101/us-east-1/dynamodb/aws4_request, "
            "SignedHeaders=host;x-amz-date;x-amz-target, Signature=" + "0" * 64
        )
        status, text, connection = self._raw_request(
            "POST",
            "/",
            [
                ("Host", u.netloc),
                ("X-Amz-Target", "DynamoDB_20120810.ListTables"),
                ("Content-Type", "application/x-amz-json-1.0"),
                ("X-Amz-Date", "20260101T000000Z"),
                ("Authorization", auth),
                ("Authorization", auth),
            ],
            body=b"{}",
        )
        assert status == 400, (status, text[:200])
        assert connection == "close", connection
        if self.endpoint_url is not None:
            assert text == "400 Bad Request", text[:200]

    def _describe(
        self, authorization: str | None, date: str | list | None, operation: str = "DescribeTable"
    ) -> tuple[int, dict]:
        """Send a DescribeTable, or a PutItem, of a table that does not exist.

        ``authorization`` goes out one byte per character, and None sends no
        Authorization header. ``date`` names a date header to send with the
        current time: "X-Amz-Date", "Date" or None. A list of (name, value)
        pairs sends those headers instead.
        """
        u = urlparse(self.url)
        headers = [
            ("Host", u.netloc),
            ("X-Amz-Target", f"DynamoDB_20120810.{operation}"),
            ("Content-Type", "application/x-amz-json-1.0"),
        ]
        if date == "X-Amz-Date":
            headers.append((date, time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())))
        elif date == "Date":
            headers.append((date, email.utils.formatdate(usegmt=True)))
        elif date is not None:
            headers.extend(date)
        if authorization is not None:
            headers.append(("Authorization", authorization))
        body = {"TableName": "no-such-table"}
        if operation == "PutItem":
            body["Item"] = {"pk": {"S": "x"}}
        status, text, _ = self._raw_request("POST", "/", headers, body=json.dumps(body).encode())
        return status, json.loads(text)

    @pytest.mark.parametrize(
        "date,header,want",
        [
            pytest.param(None, f"{_ALG} garbage", _EQ, id="no-equal-sign"),
            pytest.param(None, f"{_ALG} garbage, {_CRED}, {_SH}, {_SIG}", _EQ, id="no-equal-sign-first"),
            pytest.param(None, f"{_ALG} {_CRED}, {_SH}, {_SIG}, garbage", _EQ, id="no-equal-sign-last"),
            pytest.param(None, f"{_ALG} {_CRED}, garbage, {_SIG}", _EQ, id="no-equal-sign-middle"),
            pytest.param(None, f"{_ALG} Credential", _EQ, id="key-only"),
            pytest.param(None, f"{_ALG}\tgarbage", _EQ, id="tab-after-algorithm"),
            pytest.param(None, f"{_ALG} garbag\u00c3\u00a9", _EQ, id="utf-8-bytes"),
            pytest.param(None, f"{_ALG} garbag\u00e9", _EQ, id="latin-1-byte"),
            pytest.param(None, f"{_ALG} =x", _KEY, id="no-key"),
            pytest.param("X-Amz-Date", f"{_ALG} =x", _KEY, id="no-key-with-date"),
            pytest.param(None, _ALG, _missing("Credential", "Signature", "SignedHeaders", date=True),
                         id="algorithm-only"),
            pytest.param(None, f"{_ALG} ", _missing("Credential", "Signature", "SignedHeaders", date=True),
                         id="algorithm-and-space"),
            pytest.param(None, f"{_ALG} Foo=bar", _missing("Credential", "Signature", "SignedHeaders", date=True),
                         id="unknown-key"),
            pytest.param(None, f"{_ALG} {_CRED}, {_SH}", _missing("Signature", date=True), id="no-signature"),
            pytest.param(None, f"{_ALG} {_SH}, {_SIG}", _missing("Credential", date=True), id="no-credential"),
            pytest.param(None, f"{_ALG} {_CRED}, {_SIG}", _missing("SignedHeaders", date=True),
                         id="no-signed-headers"),
            pytest.param(None, f"{_ALG} {_CRED},{_SH},{_SIG}", _missing(date=True), id="no-date"),
            pytest.param(None, f"{_ALG} {_CRED}, {_SH}, {_SIG}, ", _missing(date=True), id="no-date-trailing-comma"),
            pytest.param(None, f"{_ALG} {_CRED} {_SH} {_SIG}", _missing(date=True), id="no-date-split-by-spaces"),
            pytest.param(None, f"{_ALG} Credential=x, {_SH}, {_SIG}", _missing(date=True),
                         id="no-date-bad-credential"),
            pytest.param("X-Amz-Date", _ALG, _missing("Credential", "Signature", "SignedHeaders"),
                         id="algorithm-only-with-date"),
            pytest.param("X-Amz-Date", f"{_ALG} Foo=bar", _missing("Credential", "Signature", "SignedHeaders"),
                         id="unknown-key-with-date"),
            pytest.param("X-Amz-Date", f"{_ALG} {_CRED}, {_SH}", _missing("Signature"),
                         id="no-signature-with-date"),
            pytest.param("X-Amz-Date", f"{_ALG} {_SH}, {_SIG}", _missing("Credential"),
                         id="no-credential-with-date"),
            pytest.param("X-Amz-Date", f"{_ALG} {_CRED}, {_SIG}", _missing("SignedHeaders"),
                         id="no-signed-headers-with-date"),
            pytest.param("Date", f"{_ALG} {_CRED}, {_SH}", _missing("Signature"), id="no-signature-with-http-date"),
            pytest.param("X-Amz-Date", f"{_ALG} Credential=, {_SH}, {_SIG}", _missing("Credential"),
                         id="empty-credential-with-date"),
            pytest.param("X-Amz-Date", f"{_ALG} {_CRED}, {_SH}, Signature=", _missing("Signature"),
                         id="empty-signature-with-date"),
            pytest.param("X-Amz-Date", f"{_ALG} {_CRED.replace('us-east-1', 'us-east-1 ')}, {_SH}, {_SIG}", _EQ,
                         id="space-in-credential-with-date"),
            pytest.param(
                "X-Amz-Date",
                f"{_ALG} Credential=x, {_SH}, {_SIG}",
                "Credential must have exactly 5 slash-delimited elements, "
                "e.g. keyid/date/region/service/term, got 'x'",
                id="bad-credential-with-date",
            ),
            pytest.param("X-Amz-Date", f"AWS4-HMAC-SHA512 {_CRED}, {_SH}, {_SIG}",
                         _UNSUPPORTED.format("AWS4-HMAC-SHA512"), id="other-algorithm"),
            pytest.param("X-Amz-Date", f"{_ALG}X {_CRED}, {_SH}, {_SIG}", _UNSUPPORTED.format(f"{_ALG}X"),
                         id="algorithm-with-suffix"),
            pytest.param("X-Amz-Date", "AWS4-X garbage", _EQ, id="no-equal-sign-other-algorithm"),
            pytest.param(None, "AWS4-X", _missing("Credential", "Signature", "SignedHeaders", date=True),
                         id="other-algorithm-only"),
            pytest.param(None, f"AWS4-HMAC-SHA512 {_CRED}, {_SH}, {_SIG}", _missing(date=True),
                         id="no-date-other-algorithm"),
            pytest.param("X-Amz-Date", "aws4-x garbage", _CASE, id="lowercase-prefix-no-equal-sign"),
            pytest.param("X-Amz-Date", "aws4-hmac-sha256", _CASE, id="lowercase-algorithm-only"),
            pytest.param("X-Amz-Date", "bearer abc", _EQ, id="lowercase-bearer-no-equal-sign"),
            pytest.param(None, "Bearer a=b", _missing("Credential", "Signature", "SignedHeaders", date=True),
                         id="bearer-unknown-key"),
            pytest.param(None, f"Bearer {_CRED}, {_SH}, {_SIG}", _missing(date=True), id="bearer-no-date"),
            pytest.param([("Date", _HTTP_DATE)], f"{_ALG} {_CRED}, {_SH}, {_SIG}", _DATE, id="http-date-header"),
            pytest.param([("X-Amz-Date", _HTTP_DATE)], f"{_ALG} {_CRED}, {_SH}, {_SIG}", _DATE,
                         id="http-x-amz-date"),
            pytest.param([("X-Amz-Date", _HTTP_DATE), ("Date", "20261121T013616Z")],
                         f"{_ALG} {_CRED}, {_SH}, {_SIG}", _DATE, id="x-amz-date-before-date"),
            pytest.param([("Date", _HTTP_DATE)], f"{_ALG} Credential=x, {_SH}, {_SIG}", _DATE,
                         id="http-date-before-credential"),
            pytest.param([("Date", _HTTP_DATE)], f"AWS4-X {_CRED}, {_SH}, {_SIG}", _DATE,
                         id="http-date-before-algorithm"),
            pytest.param([("Date", _HTTP_DATE)], f"Bearer {_CRED}, {_SH}, {_SIG}", _DATE,
                         id="http-date-before-bearer"),
            pytest.param([("Date", "")], f"{_ALG} {_CRED}, {_SH}, {_SIG}", _missing(date=True),
                         id="empty-date-header"),
            pytest.param([("X-Amz-Date", ""), ("Date", _HTTP_DATE)], f"{_ALG} {_CRED}, {_SH}, {_SIG}",
                         _missing(date=True), id="empty-x-amz-date-and-http-date"),
            pytest.param([("X-Amz-Date", _BYTE_DATE)], f"{_ALG} {_CRED}, {_SH}, {_SIG}", _BYTE_DATE_TEXT,
                         id="byte-above-0x7f-in-x-amz-date"),
            pytest.param([("Date", _BYTE_DATE)], f"{_ALG} {_CRED}, {_SH}, {_SIG}", _BYTE_DATE_TEXT,
                         id="byte-above-0x7f-in-date"),
            pytest.param([("X-Amz-Date", _BYTE_DATE), ("Date", "20261121T013616Z")],
                         f"{_ALG} {_CRED}, {_SH}, {_SIG}", _BYTE_DATE_TEXT, id="byte-above-0x7f-before-date"),
        ],
    )
    def test_malformed_authorization_header(self, date, header, want):
        # Measured against the service on 2026-11-20 and 2026-11-21, and on
        # 2026-12-02 and 2026-12-03 for the empty parameters and the space in
        # the credential. AWS4- in another case is refused first. A part with
        # no '=' or no key is named before any missing parameter. Every missing
        # parameter, an empty Credential or Signature included, and a missing
        # date header are named in one message. A date the service cannot read
        # comes next, before the Bearer answer, another algorithm and the
        # credential. The service reads Date only when the request has no
        # X-Amz-Date, and an empty value is no date. It reads each byte of a
        # date as a Latin-1 character (measured on 2026-12-02).
        status, payload = self._describe(header, date)
        assert status == 400, (status, payload)
        assert payload["__type"].endswith("#IncompleteSignatureException"), payload
        value = header.strip(" \t")
        digest = base64.b64encode(hashlib.sha256(value.encode()).digest()).decode()
        assert payload["message"] == want.format(hash=digest, header=value), payload

    @pytest.mark.parametrize(
        "date,header,reference",
        [
            pytest.param(None, "garbage", None, id="no-algorithm"),
            pytest.param("X-Amz-Date", "garbage", None, id="no-algorithm-with-date"),
            pytest.param(None, "", None, id="empty-value"),
            pytest.param(None, "   ", None, id="spaces-only"),
            pytest.param("X-Amz-Date", f"AWS4 {_CRED}, {_SH}, {_SIG}", None, id="aws4-without-dash"),
            pytest.param("X-Amz-Date", "Bearer", None, id="bearer-alone"),
            pytest.param("X-Amz-Date", "Bearer\tabc", None, id="bearer-and-tab"),
            pytest.param("X-Amz-Date", "Basic abc", None, id="basic"),
            pytest.param("X-Amz-Date", f"{_ALG} {_CRED} {_SH} {_SIG}", f"{_ALG} {_CRED}, {_SH}, {_SIG}",
                         id="split-by-spaces-with-date"),
        ],
    )
    def test_authorization_answered_as_another(self, date, header, reference):
        # Measured against the service on 2026-11-21: a value that starts with
        # neither AWS4- nor "Bearer ", ignoring ASCII case, gets the answer to a
        # request with no Authorization header. Pairs split by spaces get the
        # answer to the same pairs split by commas.
        assert self._describe(header, date) == self._describe(reference, date)

    def test_basic_date_header_is_the_request_date(self):
        # Measured against the service on 2026-11-21: with no X-Amz-Date, a
        # Date value in the basic format is the request date. Both requests
        # get the complaint about the scope date of _CRED.
        header = f"{_ALG} {_CRED}, {_SH}, {_SIG}"
        now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        assert self._describe(header, [("Date", now)]) == self._describe(header, "X-Amz-Date")

    @pytest.mark.parametrize("template,shift,scope,want", _DATE_FORMS)
    def test_request_date_forms(self, template, shift, scope, want):
        # Measured against the service on 2026-11-21 and 2026-12-03: X-Amz-Date
        # is read as an ISO-8601 date and time in the basic or the extended
        # form, with an optional fraction of up to nine digits and an optional
        # zone, and a date with no time as midnight UTC. The scope date is
        # compared with the UTC day of that instant. A lower-case t, a space
        # for T, a time with a zone and no seconds and a part over its limit
        # get the basic format text with the value.
        now = time.time()
        value = time.strftime(template, time.gmtime(now + shift))
        day = time.strftime("%Y%m%d", time.gmtime(
            {"utc": now, "previous": now - 86400, "shown": now + shift}[scope]))
        header = (f"{_ALG} Credential=AKIAIOSFODNN7EXAMPLE/{day}/{self.region}/dynamodb/aws4_request, "
                  f"SignedHeaders=host;x-amz-date;x-amz-target, {_SIG}")
        status, payload = self._describe(header, [("X-Amz-Date", value)])
        assert status == 400, (value, status, payload)
        if want == "key":
            assert payload["__type"].endswith("#UnrecognizedClientException"), (value, payload)
            assert payload["message"] == _UNKNOWN_KEY, (value, payload)
        elif want == "format":
            assert payload["__type"].endswith("#IncompleteSignatureException"), (value, payload)
            assert payload["message"] == _BAD_DATE.format(value), (value, payload)
        elif want == "scope":
            assert payload["__type"].endswith("#InvalidSignatureException"), (value, payload)
            assert payload["message"] == SCOPE_DATE_MESSAGE, (value, payload)
        else:
            # "Signature expired" for a date in the past, "Signature not yet
            # current" for one in the future.
            expired = ("Signature expired", "Signature not yet current")
            assert payload["message"].startswith(expired), (value, payload)

    @pytest.mark.parametrize("minutes", [-16, 16], ids=["16-minutes-before", "16-minutes-after"])
    def test_date_header_outside_the_window_is_refused(self, minutes):
        # Measured against the service on 2026-12-03: a request dated only by
        # Date, 16 minutes before or after now, gets the expiry answer before
        # the key lookup, as a request dated by X-Amz-Date does. The service's
        # type and text differ from extenddb's (#805), so the test checks the
        # start of the text.
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(time.time() + minutes * 60))
        header = f"{_ALG} Credential=AKIAIOSFODNN7EXAMPLE/{stamp[:8]}/us-east-1/dynamodb/aws4_request, {_SH}, {_SIG}"
        status, payload = self._describe(header, [("Date", stamp)])
        assert status == 400, (status, payload)
        assert payload["message"].startswith(("Signature expired", "Signature not yet current")), payload

    @pytest.mark.parametrize(
        "date,pairs,want",
        [
            pytest.param("X-Amz-Date", "garbage", _EQ, id="alone"),
            pytest.param("X-Amz-Date", f"{_CRED}, garbage", _EQ, id="second"),
            pytest.param("X-Amz-Date", f"{_CRED}, {_SH}, garbage", _EQ, id="third"),
            pytest.param("X-Amz-Date", f"garbage, {_CRED}, other", _EQ, id="first-and-third"),
            pytest.param("X-Amz-Date", f"garbage, {_CRED}, {_SH}, {_SIG}",
                         _missing("Credential", "Signature", "SignedHeaders"), id="first"),
            pytest.param(None, f"garbage, {_CRED}, {_SH}, {_SIG}",
                         _missing("Credential", "Signature", "SignedHeaders", date=True), id="first-no-date"),
            pytest.param("X-Amz-Date", f"{_CRED}, garbage, {_SH}, {_SIG}", _missing("Signature", "SignedHeaders"),
                         id="second-of-four"),
            pytest.param("X-Amz-Date", f"{_CRED}, garbage, {_SH}, other", _missing("Signature", "SignedHeaders"),
                         id="last-of-four"),
            pytest.param("X-Amz-Date", f"{_CRED},, {_SH}, {_SIG}", _missing("Signature", "SignedHeaders"),
                         id="empty-second"),
            pytest.param("X-Amz-Date", f"=x, {_CRED}, {_SH}, {_SIG}", _KEY, id="no-key-first"),
            pytest.param("X-Amz-Date", f"{_CRED}, {_SH}, =x", _KEY, id="no-key-third"),
            pytest.param("X-Amz-Date", f"Credential=, {_SH}, {_SIG}", _missing("Credential"), id="empty-credential"),
            pytest.param("X-Amz-Date", f"{_CRED.replace('us-east-1', 'us-east-1 ')}, {_SH}, {_SIG}",
                         _missing("Signature", "SignedHeaders"), id="space-in-credential"),
            pytest.param("X-Amz-Date", f"{_CRED_TODAY}, {_SH}, {_SIG}, garbage", None, id="after-signature"),
            pytest.param("X-Amz-Date", f", {_CRED_TODAY}, {_SH}, {_SIG}",
                         _missing("Credential", "Signature", "SignedHeaders"), id="comma-and-space"),
            pytest.param("X-Amz-Date", f"Credential, {_SH}, {_SIG}", _EQ, id="credential-name"),
            pytest.param("X-Amz-Date", f"{_CRED}, SignedHeaders, {_SIG}", _EQ, id="signed-headers-name"),
            pytest.param("X-Amz-Date", f"Signature, {_SH}, {_SIG}", _EQ, id="signature-name-first"),
            pytest.param("X-Amz-Date", f"{_SH}, Credential, {_SIG}", _EQ, id="credential-name-second"),
            pytest.param("X-Amz-Date", f"{_CRED}, Credential, {_SIG}", _missing("SignedHeaders"),
                         id="credential-name-after-credential"),
        ],
    )
    def test_item_operation_authorization_header(self, date, pairs, want):
        # Measured against the service on 2026-12-02, 2026-12-03 and
        # 2026-12-07 with PutItem and a valid body, as here. Then PutItem reads
        # the parts by position, as GetItem, DeleteItem, UpdateItem, Query,
        # Scan, BatchGetItem, TransactGetItems and TransactWriteItems do. The
        # third part is the rest of the value. A part with no '=' is named only
        # when a parameter is missing and the part is the last of the three or
        # starts with a parameter name, except Credential after the credential.
        # A part after the signature is part of the signature, and commas
        # before the first part are skipped unless a space follows them. With a
        # body that is not a valid request, DynamoDB reads the parts by key
        # (measured 2026-12-03), which ExtendDB does not do.
        header = f"{_ALG} {pairs}".format(today=time.strftime("%Y%m%d", time.gmtime()))
        status, payload = self._describe(header, date, "PutItem")
        assert status == 400, (status, payload)
        if want is None:
            assert payload["__type"].endswith("#UnrecognizedClientException"), payload
            assert payload["message"] == "The security token included in the request is invalid.", payload
            return
        assert payload["__type"].endswith("#IncompleteSignatureException"), payload
        digest = base64.b64encode(hashlib.sha256(header.encode()).digest()).decode()
        assert payload["message"] == want.format(hash=digest), payload

    def test_session_token_with_a_long_term_key_is_rejected(self):
        _, _, env_token = _env_credentials()
        if env_token:
            pytest.skip("the environment's credentials are temporary; this case needs a long-term key")
        resp = self._post({}, token="AQoDYXdzEJr-not-a-real-token")
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("UnrecognizedClientException"), resp.text
        assert resp.json()["message"] == "The security token included in the request is invalid"

    def test_repeated_signed_header_is_canonicalized_comma_joined(self):
        # botocore joins repeated header values with commas when signing; the
        # server must canonicalize the same way, or every such request fails.
        access_key, secret_key, token = _env_credentials()
        body_bytes = json.dumps({}).encode("utf-8")
        aws_req = AWSRequest(
            method="POST",
            url=self.url,
            data=body_bytes,
            headers={
                "X-Amz-Target": "DynamoDB_20120810.ListTables",
                "Content-Type": "application/x-amz-json-1.0",
            },
        )
        aws_req.headers.add_header("X-Amz-Meta-Dup", "first")
        aws_req.headers.add_header("X-Amz-Meta-Dup", "second")
        SigV4Auth(Credentials(access_key, secret_key, token), "dynamodb", self.region).add_auth(aws_req)
        # Send every header as its own line, including both X-Amz-Meta-Dup values.
        prepared_headers = list(aws_req.headers.items())
        import http.client  # noqa: PLC0415
        import ssl  # noqa: PLC0415
        from urllib.parse import urlparse  # noqa: PLC0415

        u = urlparse(self.url)
        ctx = ssl.create_default_context()
        if self.endpoint_url is not None:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(u.hostname, u.port or 443, context=ctx, timeout=30)
        conn.putrequest("POST", "/", skip_host=True, skip_accept_encoding=True)
        conn.putheader("Host", u.netloc)
        for k, v in prepared_headers:
            conn.putheader(k, v)
        conn.putheader("Content-Length", str(len(body_bytes)))
        conn.endheaders()
        conn.send(body_bytes)
        resp = conn.getresponse()
        text = resp.read().decode()
        conn.close()
        assert resp.status == 200, text

    @pytest.mark.parametrize(
        "name,second_value",
        [("X-Amz-Date", "20260101T000000Z"), ("X-Amz-Target", "DynamoDB_20120810.ListTables")],
    )
    def test_signed_header_repeated_after_signing_is_a_signature_mismatch(self, name, second_value):
        # Measured against the service on 2026-10-23: a request signed over one
        # X-Amz-Date or X-Amz-Target value and sent with that header twice gets
        # InvalidSignatureException with a request id. The front end does not
        # refuse these; the canonical headers join both values, so the
        # signature no longer matches. The second X-Amz-Target value is the
        # same string as the first.
        access_key, secret_key, token = _env_credentials()
        body_bytes = json.dumps({"Limit": 1}).encode("utf-8")
        aws_req = AWSRequest(
            method="POST",
            url=self.url,
            data=body_bytes,
            headers={
                "X-Amz-Target": "DynamoDB_20120810.ListTables",
                "Content-Type": "application/x-amz-json-1.0",
            },
        )
        SigV4Auth(Credentials(access_key, secret_key, token), "dynamodb", self.region).add_auth(aws_req)
        u = urlparse(self.url)
        headers = [("Host", u.netloc)]
        headers += [(k, v) for k, v in aws_req.headers.items() if k.lower() != "host"]
        headers.append((name, second_value))
        status, text, _ = self._raw_request("POST", "/", headers, body=body_bytes)
        assert status == 400, (status, text[:300])
        payload = json.loads(text)
        assert payload["__type"].endswith("InvalidSignatureException"), text
        assert payload["message"].startswith("The request signature we calculated does not match"), text

    def test_unsigned_payload_literal_is_a_plain_signature_mismatch(self):
        # A client that signs the payload line as the S3 literal fails with the
        # ordinary mismatch: the service does not special-case the literal.
        access_key, secret_key, token = _env_credentials()
        body_bytes = json.dumps({}).encode("utf-8")
        aws_req = AWSRequest(
            method="POST",
            url=self.url,
            data=body_bytes,
            headers={
                "X-Amz-Target": "DynamoDB_20120810.ListTables",
                "Content-Type": "application/x-amz-json-1.0",
                "X-Amz-Content-SHA256": "UNSIGNED-PAYLOAD",
            },
        )
        signer = SigV4Auth(Credentials(access_key, secret_key, token), "dynamodb", self.region)
        signer.payload = lambda request: "UNSIGNED-PAYLOAD"  # sign the literal, as such a client does
        signer.add_auth(aws_req)
        resp = requests.post(self.url, data=body_bytes, headers=dict(aws_req.headers), verify=self.endpoint_url is None)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("InvalidSignatureException"), resp.text
        assert resp.json()["message"].startswith("The request signature we calculated does not match"), resp.text
        assert "UNSIGNED-PAYLOAD" not in resp.json()["message"]

    def test_stalled_body_is_closed_by_the_server(self):
        """A Content-Length the client never delivers must not hold the connection.

        Runs against extenddb only. The server's `request_timeout_secs` bounds the
        wait; the test allows that plus ten seconds, reading the value from
        EXTENDDB_REQUEST_TIMEOUT_SECS (default 30).
        """
        if self.endpoint_url is None:
            pytest.skip("timeout behavior is a server property; not measured against the service")
        import http.client  # noqa: PLC0415
        import socket  # noqa: PLC0415
        import ssl  # noqa: PLC0415
        import time  # noqa: PLC0415
        from urllib.parse import urlparse  # noqa: PLC0415

        timeout = int(os.environ.get("EXTENDDB_REQUEST_TIMEOUT_SECS", "30"))
        u = urlparse(self.url)
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(u.hostname, u.port or 443, context=ctx, timeout=timeout + 10)
        conn.putrequest("POST", "/", skip_host=True, skip_accept_encoding=True)
        conn.putheader("Host", f"{u.hostname}:{u.port or 443}")
        conn.putheader("X-Amz-Target", "DynamoDB_20120810.ListTables")
        conn.putheader("Content-Type", "application/x-amz-json-1.0")
        conn.putheader("Content-Length", "100")
        conn.endheaders()
        conn.send(b"{}")  # 2 of the announced 100 bytes; nothing more follows
        started = time.monotonic()
        try:
            resp = conn.getresponse()
            status = resp.status
            resp.read()
        except (http.client.RemoteDisconnected, ConnectionResetError, socket.timeout) as e:
            status = type(e).__name__
        elapsed = time.monotonic() - started
        conn.close()
        assert status in (408, "RemoteDisconnected", "ConnectionResetError"), status
        assert elapsed < timeout + 10, f"server held the stalled connection for {elapsed:.0f}s"
