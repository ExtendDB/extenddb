# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The ten item operations accept a request date within 5 minutes of the clock.

Measured against dynamodb.us-east-1 on 2026-12-29 with signed requests that
name a table that does not exist, each sent twice: PutItem, GetItem,
DeleteItem, UpdateItem, Query, Scan, BatchGetItem, BatchWriteItem,
TransactGetItems and TransactWriteItems answer ResourceNotFoundException for a
date 298 seconds from the clock and refuse a date 305 seconds from it, before
or after. Every other operation measured (DescribeTable, ListTables,
DescribeLimits, DescribeEndpoints, DescribeTimeToLive, ExecuteStatement,
ListTagsOfResource, DescribeContinuousBackups, DeleteTable and UpdateTable)
accepts a date 14 minutes from the clock.

These tests need a key that exists, so they run against extenddb with builtin
auth and the management API.

REQ-TEST-001, REQ-AUTH-001
"""

from __future__ import annotations

import datetime
import json
import os
from unittest import mock

import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from test_sigv4_scope_date import auth_env, known_key  # noqa: F401  (fixtures)

_X = {"pk": {"S": "x"}}
_T = "no-such-table"
_ITEM_BODIES = {
    "PutItem": {"TableName": _T, "Item": _X},
    "GetItem": {"TableName": _T, "Key": _X},
    "DeleteItem": {"TableName": _T, "Key": _X},
    "UpdateItem": {"TableName": _T, "Key": _X},
    "Query": {
        "TableName": _T,
        "KeyConditionExpression": "pk = :v",
        "ExpressionAttributeValues": {":v": {"S": "x"}},
    },
    "Scan": {"TableName": _T},
    "BatchGetItem": {"RequestItems": {_T: {"Keys": [_X]}}},
    "BatchWriteItem": {"RequestItems": {_T: [{"PutRequest": {"Item": _X}}]}},
    "TransactGetItems": {"TransactItems": [{"Get": {"TableName": _T, "Key": _X}}]},
    "TransactWriteItems": {"TransactItems": [{"Put": {"TableName": _T, "Item": _X}}]},
}
_OTHER_BODIES = {
    "DescribeTable": {"TableName": _T},
    "DescribeTimeToLive": {"TableName": _T},
    "ListTables": {},
    "DescribeLimits": {},
}


_REAL = datetime.datetime


class _Clock(datetime.datetime):
    """``now`` shifted by ``offset``, which botocore signs the date from."""

    offset = datetime.timedelta(0)

    @classmethod
    def now(cls, tz=None):
        return _REAL.now(tz) + cls.offset

    @classmethod
    def utcnow(cls):
        return _REAL.utcnow() + cls.offset


def _message(answer: dict) -> str:
    return str(answer.get("message") or answer.get("Message") or "")


def _send(known_key, operation: str, body: dict, offset_secs: int) -> tuple[int, dict]:
    endpoint = os.environ["EXTENDDB_TEST_ENDPOINT"]
    access_key, secret = known_key
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    request = AWSRequest(
        method="POST",
        url=endpoint,
        data=json.dumps(body),
        headers={
            "X-Amz-Target": f"DynamoDB_20120810.{operation}",
            "Content-Type": "application/x-amz-json-1.0",
        },
    )
    _Clock.offset = datetime.timedelta(seconds=offset_secs)
    with mock.patch("botocore.auth.datetime.datetime", _Clock):
        SigV4Auth(Credentials(access_key, secret), "dynamodb", region).add_auth(request)
    resp = requests.post(
        endpoint,
        data=request.body,
        headers=dict(request.headers.items()),
        timeout=30,
        verify=not endpoint.startswith("https://"),
    )
    return resp.status_code, resp.json()


@pytest.mark.parametrize("operation", list(_ITEM_BODIES))
class TestItemOperations:
    @pytest.mark.parametrize("offset", [-360, 360])
    def test_a_date_over_five_minutes_from_the_clock_is_refused(
        self, known_key, operation, offset  # noqa: F811
    ):
        status, answer = _send(known_key, operation, _ITEM_BODIES[operation], offset)
        assert status == 400
        message = _message(answer)
        assert message.startswith(("Signature expired", "Signature not yet current")), answer

    @pytest.mark.parametrize("offset", [-240, 240])
    def test_a_date_under_five_minutes_from_the_clock_authenticates(
        self, known_key, operation, offset  # noqa: F811
    ):
        status, answer = _send(known_key, operation, _ITEM_BODIES[operation], offset)
        assert status == 400
        # The key has no policy, so a request that authenticates is denied.
        assert answer.get("__type", "").endswith("AccessDeniedException"), answer


@pytest.mark.parametrize("operation", list(_OTHER_BODIES))
@pytest.mark.parametrize("offset", [-840, 840])
def test_another_operation_keeps_the_fifteen_minute_window(
    known_key, operation, offset  # noqa: F811
):
    status, answer = _send(known_key, operation, _OTHER_BODIES[operation], offset)
    assert not _message(answer).startswith("Signature"), answer
