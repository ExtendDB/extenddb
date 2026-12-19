# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A request signed in the Authorization header whose query string carries
X-Amz-Algorithm is refused before it is authenticated.

Each request is signed by botocore for the URL without a query string, and
the query string is then added to the URL. The expectations are DynamoDB's
answers in us-east-1 on 2026-12-12, each request sent twice with the same
answer both times. The tests read no table and create none.
"""

from __future__ import annotations

import http.client
import json
import os
import ssl
from urllib.parse import quote, urlparse

import boto3
import pytest
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
REFUSED = {"__type": "com.amazon.coral.service#InvalidSignatureException"}
FOUND_BOTH = {
    "__type": "com.amazon.coral.service#InvalidSignatureException",
    "message": "Found both 'X-Amz-Algorithm' as a query-string param and "
    "'Authorization' as HTTP header.",
}
ALGORITHM = "X-Amz-Algorithm=AWS4-HMAC-SHA256"
# No table has this name: the requests that name it are refused before any
# table is read, or answer that it does not exist.
NO_TABLE = "presigned-query-no-such-table"


def _endpoint(endpoint_url: str | None, streams: bool) -> str:
    if endpoint_url:
        return endpoint_url.rstrip("/")
    service = "streams.dynamodb" if streams else "dynamodb"
    return f"https://{service}.{REGION}.amazonaws.com"


def _credentials() -> Credentials:
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    return Credentials(frozen.access_key, frozen.secret_key, frozen.token)


def _send(
    endpoint_url: str | None,
    target: str,
    body: bytes,
    query: str,
    credentials: Credentials | None = None,
    authorization: str | None = None,
) -> tuple[int, dict]:
    """Sign ``body`` for ``target`` at ``/``, then send it at ``/?query``.

    ``authorization`` replaces the signed Authorization header when given."""
    endpoint = _endpoint(endpoint_url, target.startswith("DynamoDBStreams_"))
    headers = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": target}
    request = AWSRequest(method="POST", url=endpoint + "/", data=body, headers=headers)
    SigV4Auth(credentials or _credentials(), "dynamodb", REGION).add_auth(request)
    signed = dict(request.headers)
    target_url = urlparse(endpoint)
    signed["Host"] = target_url.netloc
    path = "/" + (f"?{query.format(**_presigned(signed))}" if query else "")
    if authorization is not None:
        signed["Authorization"] = authorization
    # http.client sends the request target as written, so a percent-encoded
    # name reaches the server encoded.
    if target_url.scheme == "https":
        context = ssl.create_default_context()
        if endpoint_url:
            # D4: the self-signed certificate from `extenddb init`.
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(target_url.netloc, timeout=30, context=context)
    else:
        conn = http.client.HTTPConnection(target_url.netloc, timeout=30)
    try:
        conn.putrequest("POST", path, skip_host=True, skip_accept_encoding=True)
        for name, value in signed.items():
            conn.putheader(name, value)
        conn.putheader("Content-Length", str(len(body)))
        conn.endheaders(body)
        response = conn.getresponse()
        status, content = response.status, response.read()
    finally:
        conn.close()
    return status, json.loads(content.decode() or "{}")


def _presigned(signed: dict) -> dict:
    """The presigned query values that repeat the header's."""
    auth = signed["Authorization"]
    return {
        "credential": quote(auth.split("Credential=")[1].split(",")[0], safe=""),
        "date": signed["X-Amz-Date"],
        "signature": auth.split("Signature=")[1].strip(),
    }


SIX = (
    ALGORITHM + "&X-Amz-Credential={credential}&X-Amz-Date={date}"
    "&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Signature={signature}"
)
SIX_ZERO = SIX.replace("{signature}", "0" * 64)
LIST_TABLES = "DynamoDB_20120810.ListTables"
LIMIT_ONE = b'{"Limit":1}'


@pytest.mark.parametrize(
    "query",
    [
        SIX,
        SIX_ZERO,
        ALGORITHM,
        "X-Amz-Algorithm",
        "foo=bar&" + ALGORITHM,
        "X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256",
        "X%2dAmz%2dAlgorithm=AWS4-HMAC-SHA256",
    ],
)
def test_list_tables_is_refused_without_a_message(endpoint_url, query):
    assert _send(endpoint_url, LIST_TABLES, LIMIT_ONE, query) == (400, REFUSED)


def test_describe_table_is_refused_without_a_message(endpoint_url):
    body = json.dumps({"TableName": NO_TABLE}).encode()
    for query in (SIX, SIX_ZERO):
        assert _send(endpoint_url, "DynamoDB_20120810.DescribeTable", body, query) == (
            400,
            REFUSED,
        )


def test_list_streams_is_refused_without_a_message(endpoint_url):
    for query in (SIX, ALGORITHM):
        assert _send(
            endpoint_url, "DynamoDBStreams_20120810.ListStreams", LIMIT_ONE, query
        ) == (400, REFUSED)


def test_get_item_names_both_signatures(endpoint_url):
    body = json.dumps({"TableName": NO_TABLE, "Key": {"pk": {"S": "a"}}}).encode()
    for query in (SIX, ALGORITHM):
        assert _send(endpoint_url, "DynamoDB_20120810.GetItem", body, query) == (
            400,
            FOUND_BOTH,
        )


def test_an_unknown_access_key_is_refused_before_it_is_looked_up(endpoint_url):
    unknown = Credentials("AKIAZZZZZZZZZZZZZZZZ", "x" * 40)
    assert _send(endpoint_url, LIST_TABLES, LIMIT_ONE, ALGORITHM, unknown) == (
        400,
        REFUSED,
    )
    # Without the parameter the key is looked up and is unknown. Only the
    # error name is compared: the namespace ExtendDB sends here is #1303.
    status, body = _send(endpoint_url, LIST_TABLES, LIMIT_ONE, "", unknown)
    assert (status, body["__type"].rsplit("#", 1)[-1]) == (
        400,
        "UnrecognizedClientException",
    )


def test_an_empty_body_is_refused_by_the_query(endpoint_url):
    assert _send(endpoint_url, LIST_TABLES, b"", ALGORITHM) == (400, REFUSED)


def test_the_json_syntax_and_the_operation_answer_first(endpoint_url):
    assert _send(endpoint_url, LIST_TABLES, b'{"Limit":1', ALGORITHM) == (
        400,
        {"__type": "com.amazon.coral.service#SerializationException"},
    )
    assert _send(endpoint_url, "DynamoDB_20120810.NoSuchOp", LIMIT_ONE, ALGORITHM) == (
        400,
        {"__type": "com.amazon.coral.service#UnknownOperationException"},
    )


@pytest.mark.parametrize("query", ["", "X-Amz-Signature={signature}"])
def test_without_the_algorithm_parameter_the_request_is_served(endpoint_url, query):
    status, body = _send(endpoint_url, LIST_TABLES, LIMIT_ONE, query)
    assert status == 200, body
    assert isinstance(body["TableNames"], list)


ENCODED = "X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256"
GET_ITEM = "DynamoDB_20120810.GetItem"


def _get_item_body() -> bytes:
    return json.dumps({"TableName": NO_TABLE, "Key": {"pk": {"S": "a"}}}).encode()


def test_get_item_with_a_recognised_key_reads_the_name_as_sent(endpoint_url):
    # The encoded name is not the parameter here, so the request goes on to
    # authentication, which does not know the key. Only the error name is
    # compared: the namespace ExtendDB sends here is #1303.
    unknown = Credentials("AKIAEXTENDDBABCDEFGH", "x" * 40)
    status, body = _send(endpoint_url, GET_ITEM, _get_item_body(), ENCODED, unknown)
    assert (status, body["__type"].rsplit("#", 1)[-1]) == (
        400,
        "UnrecognizedClientException",
    )
    # With the name as sent as well, the refusal names both.
    assert _send(
        endpoint_url, GET_ITEM, _get_item_body(), ENCODED + "&" + ALGORITHM, unknown
    ) == (400, FOUND_BOTH)


@pytest.mark.parametrize(
    "authorization",
    [
        "AWS4-HMAC-SHA256 garbage",
        "AWS4-HMAC-SHA256 Credential=x/y, SignedHeaders=host, Signature=abc",
    ],
)
def test_get_item_without_a_recognised_key_decodes_the_name(endpoint_url, authorization):
    assert _send(
        endpoint_url, GET_ITEM, _get_item_body(), ENCODED, authorization=authorization
    ) == (400, REFUSED)


# Measured 2026-12-14, each request twice.
BAD_QUERY = {"__type": "com.amazon.coral.service#InvalidQueryStringException"}
MALFORMED = [
    "X-Amz-Algorithm=x%",
    "X-Amz-Algorithm=x%4",
    "X-Amz-Algorithm=x%zz",
    "foo=%zz&" + ALGORITHM,
]


@pytest.mark.parametrize("query", MALFORMED)
def test_a_malformed_escape_is_an_invalid_query_string(endpoint_url, query):
    describe = json.dumps({"TableName": NO_TABLE}).encode()
    assert _send(endpoint_url, LIST_TABLES, LIMIT_ONE, query) == (400, BAD_QUERY)
    assert _send(
        endpoint_url, "DynamoDB_20120810.DescribeTable", describe, query
    ) == (400, BAD_QUERY)
    assert _send(
        endpoint_url,
        GET_ITEM,
        _get_item_body(),
        query,
        authorization="AWS4-HMAC-SHA256 garbage",
    ) == (400, BAD_QUERY)


def test_a_well_formed_escape_keeps_the_refusal(endpoint_url):
    assert _send(endpoint_url, LIST_TABLES, LIMIT_ONE, "X-Amz-Algorithm=%41") == (
        400,
        REFUSED,
    )


@pytest.mark.parametrize("query", MALFORMED)
def test_a_malformed_escape_on_an_item_operation_names_both(endpoint_url, query):
    put = json.dumps({"TableName": NO_TABLE, "Item": {"pk": {"S": "a"}}}).encode()
    assert _send(endpoint_url, GET_ITEM, _get_item_body(), query) == (400, FOUND_BOTH)
    assert _send(endpoint_url, "DynamoDB_20120810.PutItem", put, query) == (
        400,
        FOUND_BOTH,
    )
