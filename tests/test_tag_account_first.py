# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag operation reads the account of its ResourceArn before its resource parts.

DynamoDB answers AccessDeniedException "Access is denied" to a ResourceArn
whose account field is not the caller's, whatever its service and resource
parts hold, once the ARN passes the service's syntax checks (those answer
first and are not covered here): a trailing slash, a table segment outside the name pattern, an
empty stream id, a repeated ``table/``, another service, an empty or
non-numeric account. In the caller's account a resource that is not a table
gets ValidationException "Provided Arn is not a DynamoDB resource arn" for
every service. TagResource, UntagResource and ListTagsOfResource answer alike.
Measured on DynamoDB in us-east-1 on 2026-12-28, each request twice.

REQ-TEST-001
"""

from __future__ import annotations

import pytest

from conftest import scoped_table
from test_tag_validation import assert_error

OTHER = "111111111111"
DENIED = ("AccessDeniedException", "Access is denied")
NOT_DYNAMODB = (
    "ValidationException",
    "One or more parameter values were invalid: Provided Arn is not a DynamoDB resource arn: {arn}",
)
OTHER_ACCOUNT_SHAPES = {
    "trailing-slash": "arn:aws:dynamodb:us-east-1:{o}:table/x/",
    "bad-table-segment": "arn:aws:dynamodb:us-east-1:{o}:table/bad!name",
    "not-a-table": "arn:aws:dynamodb:us-east-1:{o}:banana/x",
    "empty-stream-id": "arn:aws:dynamodb:us-east-1:{o}:table/x/stream/",
    "repeated-table": "arn:aws:dynamodb:us-east-1:{o}:table/a/stream/table/b",
    "other-service": "arn:aws:s3:us-east-1:{o}:x",
    "empty-account": "arn:aws:s3:::mybucket",
    "letters-account": "arn:aws:dynamodb:us-east-1:abc:table/x",
}
OWN_ACCOUNT_SHAPES = {
    "s3": "arn:aws:s3:us-east-1:{a}:x",
    "sns": "arn:aws:sns:us-east-1:{a}:topic",
    "not-a-table": "arn:aws:dynamodb:us-east-1:{a}:banana/x",
    "trailing-slash": "arn:aws:dynamodb:us-east-1:{a}:table/x/",
    "repeated-table": "arn:aws:dynamodb:us-east-1:{a}:table/a/stream/table/b",
    "sns-empty-stream-id": "arn:aws:sns:us-east-1:{a}:table/x/stream/",
}


@pytest.fixture(scope="module")
def account(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["TableArn"]
        yield arn.split(":")[4]


def calls(client, arn: str) -> dict:
    return {
        "TagResource": lambda: client.tag_resource(
            ResourceArn=arn, Tags=[{"Key": "ok", "Value": "v"}]
        ),
        "UntagResource": lambda: client.untag_resource(ResourceArn=arn, TagKeys=["ok"]),
        "ListTagsOfResource": lambda: client.list_tags_of_resource(ResourceArn=arn),
    }


OPS = ["TagResource", "UntagResource", "ListTagsOfResource"]


@pytest.mark.parametrize("op", OPS)
@pytest.mark.parametrize("shape", OTHER_ACCOUNT_SHAPES)
def test_another_accounts_arn_is_denied_in_every_shape(dynamodb_client, account, shape, op):
    arn = OTHER_ACCOUNT_SHAPES[shape].format(o=OTHER)
    assert_error(calls(dynamodb_client, arn)[op], *DENIED)


@pytest.mark.parametrize("op", OPS)
@pytest.mark.parametrize("shape", OWN_ACCOUNT_SHAPES)
def test_a_resource_that_is_not_a_table_in_the_callers_account(dynamodb_client, account, shape, op):
    arn = OWN_ACCOUNT_SHAPES[shape].format(a=account)
    code, message = NOT_DYNAMODB
    assert_error(calls(dynamodb_client, arn)[op], code, message.format(arn=arn))
