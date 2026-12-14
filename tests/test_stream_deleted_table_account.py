# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Deleting an account removes the streams its deleted tables kept.

A deleted table's stream stays describable for the retention window. Once
the account is deleted and created again under the same id, the new account
lists no stream, and DescribeStream and ListTagsOfResource on the old
stream's ARN answer ResourceNotFoundException.

Prerequisites:
  - extenddb running on EXTENDDB_TEST_ENDPOINT
  - Admin credentials in EXTENDDB_ADMIN_USER / EXTENDDB_ADMIN_PASSWORD
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, wait_for_active, wait_for_deleted
from management_helpers import ManagementClient

pytestmark = pytest.mark.skipif(
    _is_real_dynamodb(), reason="accounts are created through ExtendDB's management API"
)

ALLOW_ALL = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}],
}


def _clients(endpoint: str, mgmt: ManagementClient, account: str):
    user = f"u{uuid.uuid4().hex[:10]}"
    assert mgmt.create_user(account, user, "TestPass123!").status_code == 201
    r = mgmt.put_user_policy(account, user, "all", ALLOW_ALL)
    assert r.status_code in (200, 201, 204), r.text
    key = mgmt.create_access_key(account, user).json()
    return [
        boto3.client(
            service,
            endpoint_url=endpoint,
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
            aws_access_key_id=key["access_key_id"],
            aws_secret_access_key=key["secret_access_key"],
            verify=False,
            config=BotoConfig(retries={"max_attempts": 0}),
        )
        for service in ("dynamodb", "dynamodbstreams")
    ]


def _not_found(call, **kwargs) -> None:
    with pytest.raises(ClientError) as exc:
        call(**kwargs)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_a_recreated_account_has_none_of_the_old_streams():
    endpoint = os.environ["EXTENDDB_TEST_ENDPOINT"]
    mgmt = ManagementClient(
        endpoint, os.environ["EXTENDDB_ADMIN_USER"], os.environ["EXTENDDB_ADMIN_PASSWORD"]
    )
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"stream-acct-{account}").status_code == 201
    try:
        ddb, streams = _clients(endpoint, mgmt, account)
        name = f"stream-acct-{uuid.uuid4().hex[:8]}"
        ddb.create_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
        )
        wait_for_active(ddb, name)
        arn = ddb.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}})
        ddb.tag_resource(ResourceArn=arn, Tags=[{"Key": "k", "Value": "v"}])
        ddb.delete_table(TableName=name)
        wait_for_deleted(ddb, name)
        assert streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]

        r = mgmt.delete_account(account)
        assert r.status_code in (200, 204), r.text
        assert mgmt.create_account(account, f"stream-acct-{account}").status_code == 201
        ddb, streams = _clients(endpoint, mgmt, account)

        assert streams.list_streams()["Streams"] == []
        _not_found(streams.describe_stream, StreamArn=arn)
        _not_found(ddb.list_tags_of_resource, ResourceArn=arn)
    finally:
        mgmt.delete_account(account)
