# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The IAM decision before the stream checks of the tag operations.

On a stream ARN with an empty region field, DynamoDB answered an administrator
with the IAM denial for both a valid tag and an over-long key (us-east-1,
2026-12-09), so the IAM decision runs before the length bounds that
``test_tag_stream_lengths.py`` pins. A principal denied TagResource and
UntagResource gets the IAM AccessDeniedException for over-long members, and,
with the members in bounds, for a stream ARN whose table segment is outside
the pattern and for one with U+0000 in its label, where a principal allowed
the action gets ``Invalid StreamArn``. ListTagsOfResource answers those two
shapes the same way (us-east-1, 2026-12-10, a principal with no Allow on the
table, all three operations, twice each). A principal denied the three
operations by the table's and the stream's resource policies got the IAM
denial for a 129-character key on the stream ARN (2026-12-14, twice). On
ListTagsOfResource past the 1283 bound the IAM decision also comes first: a
stream ARN with an empty region field and 1300 more characters got the IAM
denial, not the length refusal (2026-12-14, twice). A principal denied that
action by its own policy was not measured on an ARN past the bound, as a
resource policy covers only the exact ARN it is attached to.

Prerequisites: extenddb with ``auth.provider = "builtin"`` on
EXTENDDB_TEST_ENDPOINT, admin credentials in EXTENDDB_ADMIN_USER and
EXTENDDB_ADMIN_PASSWORD.

REQ-TEST-001
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from conftest import wait_for_active
from management_helpers import ManagementClient

K129 = "k" * 129
ALLOW_ALL = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}],
}
DENY_TAGGING = {
    "Version": "2012-10-17",
    "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
        {
            "Effect": "Deny",
            "Action": ["dynamodb:TagResource", "dynamodb:UntagResource", "dynamodb:ListTagsOfResource"],
            "Resource": "*",
        },
    ],
}


def _require_auth_env() -> tuple[str, str, str]:
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not admin_user or not admin_pass:
        pytest.fail(
            "MISCONFIGURED: these tests require EXTENDDB_TEST_ENDPOINT, "
            "EXTENDDB_ADMIN_USER and EXTENDDB_ADMIN_PASSWORD, which "
            "devtools/run-tests sets."
        )
    return endpoint, admin_user, admin_pass


def _client(endpoint: str, access_key: str, secret_key: str, region: str) -> Any:
    kwargs: dict = dict(
        service_name="dynamodb",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=BotoConfig(retries={"max_attempts": 0}, parameter_validation=False),
    )
    if endpoint.startswith("https://"):
        kwargs["verify"] = False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module")
def principals():
    endpoint, admin_user, admin_pass = _require_auth_env()
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"taglen-{account}").status_code == 201
    clients = {}
    try:
        for who, policy in (("allowed", ALLOW_ALL), ("denied", DENY_TAGGING)):
            name = f"{who}-{uuid.uuid4().hex[:8]}"
            assert mgmt.create_user(account, name, "TestPass123!").status_code == 201
            key = mgmt.create_access_key(account, name)
            assert key.status_code == 201, key.text
            assert mgmt.put_user_policy(account, name, "p", policy).status_code == 204
            creds = key.json()
            clients[who] = _client(endpoint, creds["access_key_id"], creds["secret_access_key"], region)
        admin = clients["allowed"]
        table = f"taglen-{uuid.uuid4().hex[:8]}"
        admin.create_table(
            TableName=table,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
        )
        wait_for_active(admin, table)
        stream = admin.describe_table(TableName=table)["Table"]["LatestStreamArn"]
        yield {"clients": clients, "stream": stream, "table": table}
        admin.delete_table(TableName=table)
    finally:
        mgmt.delete_account(account)


def _shapes(p) -> dict[str, str]:
    stream = p["stream"]
    return {
        "stream": stream,
        "bad-table-segment": stream.replace(f"table/{p['table']}/", "table/bad!name/"),
        "nul-in-label": stream + "\u0000",
    }


def _code(call) -> tuple[str, str]:
    with pytest.raises(ClientError) as exc:
        call()
    err = exc.value.response["Error"]
    return err["Code"], err["Message"]


@pytest.mark.parametrize("shape", ["stream", "bad-table-segment", "nul-in-label"])
def test_a_denied_principal_gets_the_iam_denial_first(principals, shape):
    arn = _shapes(principals)[shape]
    client = principals["clients"]["denied"]
    for op, call in (
        ("TagResource", lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": K129, "Value": "v"}])),
        ("UntagResource", lambda: client.untag_resource(ResourceArn=arn, TagKeys=[K129])),
        ("ListTagsOfResource", lambda: client.list_tags_of_resource(ResourceArn=arn + "x" * 1300)),
    ):
        code, message = _code(call)
        assert code == "AccessDeniedException", (op, message)
        assert f"is not authorized to perform: dynamodb:{op}" in message, message


@pytest.mark.parametrize("shape", ["stream", "bad-table-segment", "nul-in-label"])
def test_an_allowed_principal_gets_the_length_bounds(principals, shape):
    arn = _shapes(principals)[shape]
    client = principals["clients"]["allowed"]
    code, message = _code(lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": K129, "Value": "v"}]))
    assert code == "ValidationException"
    assert message.startswith("1 validation error detected: Value 'k"), message


def test_a_bad_stream_arn_with_valid_tags_gets_the_iam_denial_first(principals):
    """With the members in bounds, a stream ARN whose table segment is outside
    the pattern or whose label carries U+0000 gets the IAM denial for a
    principal denied the action, and `Invalid StreamArn` for one allowed it."""
    shapes = _shapes(principals)
    for who in ("denied", "allowed"):
        client = principals["clients"][who]
        for shape in ("bad-table-segment", "nul-in-label"):
            arn = shapes[shape]
            for op, call in (
                ("TagResource", lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": "k", "Value": "v"}])),
                ("UntagResource", lambda: client.untag_resource(ResourceArn=arn, TagKeys=["k"])),
                ("ListTagsOfResource", lambda: client.list_tags_of_resource(ResourceArn=arn)),
            ):
                code, message = _code(call)
                if who == "denied":
                    assert code == "AccessDeniedException", (op, shape, message)
                    assert f"is not authorized to perform: dynamodb:{op}" in message, message
                else:
                    assert (code, message) == ("ValidationException", "Invalid StreamArn"), (op, shape)
