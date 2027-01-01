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

The 5 minute window applies only when the body reads as the operation's input
(every member of the JSON type its shape gives it, every required member
present, every attribute value well formed). A body that fails that read keeps
15 minutes and answers its own error. A body that reads and fails a later
check (a table name that is too short, an unknown member, an empty Key) gets
5 minutes. Measured on 2026-12-29, each request twice, 360 seconds from the
clock.

The refusal text is not pinned beyond its first words: the class and the full
text differ from the service and are tracked in #805.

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
# Raw JSON for bodies that repeat a name, which a dict cannot hold.
_S = '{"S":"x"}'
_XS = '{"pk":{"S":"x"}}'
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
    "BatchExecuteStatement": {"Statements": [{"Statement": f"SELECT * FROM {_T}"}]},
    "ExecuteTransaction": {"TransactStatements": [{"Statement": f"SELECT * FROM {_T}"}]},
    "ExecuteStatement": {"Statement": f"SELECT * FROM {_T}"},
}
# Bodies that fail the typed read of the operation: 15 minutes.
_UNTYPED_BODIES = {
    "empty attribute value": ("GetItem", {"TableName": _T, "Key": {"pk": {}}}),
    "two descriptors": ("GetItem", {"TableName": _T, "Key": {"pk": {"S": "x", "N": "1"}}}),
    "unknown descriptor": ("PutItem", {"TableName": _T, "Item": {"pk": {"Z": "x"}}}),
    "wrong member type": ("GetItem", {"TableName": 5, "Key": _X}),
    "string for a boolean": ("GetItem", {"TableName": _T, "Key": _X, "ConsistentRead": "yes"}),
    "binary that is not base64": ("PutItem", {"TableName": _T, "Item": {"pk": {"B": "x"}}}),
    "missing required member": ("GetItem", {}),
    "missing nested member": (
        "TransactGetItems",
        {"TransactItems": [{"Get": {"TableName": _T}}]},
    ),
    "empty batch write": ("BatchWriteItem", {}),
    "float limit": ("Query", {"TableName": _T, "Limit": 1.5}),
    # A repeated name, measured 2026-12-31: `Duplicate key found in payload`.
    "repeated key name": ("GetItem", f'{{"TableName":"{_T}","Key":{{"pk":{_S},"pk":{_S}}}}}'),
    "repeated item name": ("PutItem", f'{{"TableName":"{_T}","Item":{{"pk":{_S},"pk":{_S}}}}}'),
    "repeated value name": (
        "Query",
        f'{{"TableName":"{_T}","ExpressionAttributeValues":{{":v":{_S},":v":{_S}}}}}',
    ),
    "repeated name name": (
        "GetItem",
        f'{{"TableName":"{_T}","Key":{_XS},"ExpressionAttributeNames":{{"#a":"a","#a":"b"}}}}',
    ),
    "repeated table name": (
        "BatchGetItem",
        f'{{"RequestItems":{{"{_T}":{{"Keys":[{_XS}]}},"{_T}":{{"Keys":[{_XS}]}}}}}}',
    ),
}
# Bodies that read and fail a later check: 5 minutes.
_TYPED_BODIES = {
    "short table name": ("GetItem", {"TableName": "ab", "Key": _X}),
    "unknown member": ("GetItem", {"TableName": _T, "Key": _X, "NoSuchMember": 1}),
    "empty key": ("GetItem", {"TableName": _T, "Key": {}}),
    "zero limit": ("Query", {"TableName": _T, "Limit": 0}),
    "empty request items": ("BatchGetItem", {"RequestItems": {}}),
    "repeated name in a map value": (
        "PutItem",
        f'{{"TableName":"{_T}","Item":{{"pk":{_S},"m":{{"M":{{"a":{_S},"a":{_S}}}}}}}}}',
    ),
    "repeated name in a batch key": (
        "BatchGetItem",
        f'{{"RequestItems":{{"{_T}":{{"Keys":[{{"pk":{_S},"pk":{_S}}}]}}}}}}',
    ),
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


def _send(known_key, operation: str, body: dict | str, offset_secs: int) -> tuple[int, dict]:
    endpoint = os.environ["EXTENDDB_TEST_ENDPOINT"]
    access_key, secret = known_key
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    request = AWSRequest(
        method="POST",
        url=endpoint,
        data=body if isinstance(body, str) else json.dumps(body),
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
        # Whatever the key's policy answers, the clock check let it through.
        assert not _message(answer).startswith("Signature"), answer


@pytest.mark.parametrize("operation", list(_OTHER_BODIES))
@pytest.mark.parametrize("offset", [-840, 840])
def test_another_operation_keeps_the_fifteen_minute_window(
    known_key, operation, offset  # noqa: F811
):
    status, answer = _send(known_key, operation, _OTHER_BODIES[operation], offset)
    assert not _message(answer).startswith("Signature"), answer


@pytest.mark.parametrize("offset", [-360, 360])
@pytest.mark.parametrize("name", list(_UNTYPED_BODIES))
def test_an_item_operation_with_an_untyped_body_keeps_the_fifteen_minute_window(
    known_key, name, offset  # noqa: F811
):
    operation, body = _UNTYPED_BODIES[name]
    _, answer = _send(known_key, operation, body, offset)
    assert not _message(answer).startswith("Signature"), answer


@pytest.mark.parametrize("offset", [-360, 360])
@pytest.mark.parametrize("name", list(_TYPED_BODIES))
def test_an_item_operation_with_a_typed_body_that_fails_later_gets_five_minutes(
    known_key, name, offset  # noqa: F811
):
    operation, body = _TYPED_BODIES[name]
    status, answer = _send(known_key, operation, body, offset)
    assert status == 400
    assert _message(answer).startswith(("Signature expired", "Signature not yet current")), answer


@pytest.mark.parametrize("offset", [960, -960])
def test_an_item_operation_with_an_untyped_body_is_refused_past_fifteen_minutes(
    known_key, offset  # noqa: F811
):
    operation, body = _UNTYPED_BODIES["empty attribute value"]
    _, answer = _send(known_key, operation, body, offset)
    assert _message(answer).startswith("Signature"), answer
