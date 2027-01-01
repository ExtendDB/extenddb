# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetRecords from a caller that IAM denies, with a member of the wrong type.

The service reads the body before it authorizes the caller, so a Limit or a
ShardIterator of the wrong JSON type gets its SerializationException even when
the caller may not call GetRecords on the stream. Measured in us-east-1 on
2026-12-31 with an iterator of a stream in the caller's own account and an
explicit Deny of dynamodb:GetRecords on that stream (a resource policy), two
samples per body. {"Limit": "x", "ShardIterator": <it>} gave STRING_VALUE cannot
be converted to Integer, {"Limit": 5, "ShardIterator": 5} and
{"Limit": 0, "ShardIterator": 5} gave NUMBER_VALUE cannot be converted to
String, and {"Limit": 5, "ShardIterator": <it>} gave AccessDeniedException.

ExtendDB only: the users and their policies come from the management API.
"""

from __future__ import annotations

import json
import os
import uuid

import boto3
import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials

from conftest import wait_for_active, wait_for_deleted
from management_helpers import ManagementClient

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
ALLOW_ALL = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}],
}
DENY_GET_RECORDS = {
    "Version": "2012-10-17",
    "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
        {"Effect": "Deny", "Action": "dynamodb:GetRecords", "Resource": "*"},
    ],
}


def _user(mgmt, account: str, policy: dict | None) -> dict:
    name = f"u{uuid.uuid4().hex[:10]}"
    assert mgmt.create_user(account, name, "TestPass123!").status_code == 201
    if policy is not None:
        assert mgmt.put_user_policy(account, name, "p", policy).status_code == 204
    return mgmt.create_access_key(account, name).json()


def _client(service: str, endpoint: str, key: dict):
    return boto3.client(
        service,
        region_name=REGION,
        endpoint_url=endpoint,
        verify=False,
        aws_access_key_id=key["access_key_id"],
        aws_secret_access_key=key["secret_access_key"],
        config=Config(retries={"max_attempts": 1}),
    )


@pytest.fixture(scope="module")
def world():
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    password = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not (endpoint and admin and password):
        pytest.skip("needs an ExtendDB endpoint and its management credentials")
    mgmt = ManagementClient(endpoint, admin, password)
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"gr-{account}").status_code == 201
    try:
        owner = _user(mgmt, account, ALLOW_ALL)
        callers = {
            "no policy": _user(mgmt, account, None),
            "explicit deny": _user(mgmt, account, DENY_GET_RECORDS),
            "allowed": owner,
        }
        ddb = _client("dynamodb", endpoint, owner)
        streams = _client("dynamodbstreams", endpoint, owner)
        name = f"extenddb-denied-{uuid.uuid4().hex[:8]}"
        ddb.create_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
        )
        try:
            wait_for_active(ddb, name)
            arn = ddb.describe_table(TableName=name)["Table"]["LatestStreamArn"]
            shard = streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"][0]
            it = streams.get_shard_iterator(
                StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
            )["ShardIterator"]
            yield endpoint, callers, json.dumps(it)
        finally:
            ddb.delete_table(TableName=name)
            wait_for_deleted(ddb, name)
    finally:
        mgmt.delete_account(account)


def _get_records(endpoint: str, key: dict, body: str) -> tuple[int, str, str | None]:
    req = AWSRequest(
        method="POST",
        url=endpoint,
        data=body,
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "DynamoDBStreams_20120810.GetRecords",
        },
    )
    creds = Credentials(key["access_key_id"], key["secret_access_key"])
    SigV4Auth(creds, "dynamodb", REGION).add_auth(req)
    resp = requests.post(endpoint, data=body, headers=dict(req.headers), verify=False, timeout=30)
    doc = resp.json()
    return resp.status_code, doc.get("__type", "").split("#")[-1], doc.get("Message")


@pytest.mark.parametrize("caller", ["no policy", "explicit deny"])
@pytest.mark.parametrize(
    ("template", "message"),
    [
        ('{{"Limit": "x", "ShardIterator": {it}}}', "STRING_VALUE cannot be converted to Integer"),
        ('{{"ShardIterator": {it}, "Limit": "x"}}', "STRING_VALUE cannot be converted to Integer"),
        ('{{"Limit": 5, "ShardIterator": 5}}', "NUMBER_VALUE cannot be converted to String"),
        ('{{"Limit": 0, "ShardIterator": 5}}', "NUMBER_VALUE cannot be converted to String"),
    ],
)
def test_a_denied_caller_gets_the_type_answer(world, caller, template, message):
    endpoint, callers, it = world
    body = template.format(it=it)
    assert _get_records(endpoint, callers[caller], body) == (
        400,
        "SerializationException",
        message,
    ), body


@pytest.mark.parametrize("caller", ["no policy", "explicit deny"])
def test_a_denied_caller_with_a_valid_body_is_denied(world, caller):
    endpoint, callers, it = world
    body = f'{{"Limit": 5, "ShardIterator": {it}}}'
    status, kind, _ = _get_records(endpoint, callers[caller], body)
    assert (status, kind) == (400, "AccessDeniedException")


def test_an_allowed_caller_with_a_valid_body_is_served(world):
    endpoint, callers, it = world
    body = f'{{"Limit": 5, "ShardIterator": {it}}}'
    status, kind, _ = _get_records(endpoint, callers["allowed"], body)
    assert (status, kind) == (200, "")
