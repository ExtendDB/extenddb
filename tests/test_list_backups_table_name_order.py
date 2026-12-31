# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""ListBackups answers a refused TableName before a bad Limit or BackupType.

Each row was measured on DynamoDB in us-east-1 on 25 Dec 2026, twice, with
the same answer both times. The SDK refuses `Limit=0` and a short name before
sending, so the client has parameter validation off.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError
from conftest import scoped_table
from test_vector_index_query_scan import _signed_post

SHORT = (
    "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy "
    "constraint: Member must have length greater than or equal to 3"
)
EMPTY = (
    "2 validation errors detected: Value '' at 'tableName' failed to satisfy "
    "constraint: Member must have length greater than or equal to 3; Value '' at "
    "'tableName' failed to satisfy constraint: Member must satisfy regular "
    "expression pattern: [a-zA-Z0-9_.-]+"
)
LONG = (
    f"1 validation error detected: Value '{'a' * 256}' at 'tableName' failed to "
    "satisfy constraint: Member must have length less than or equal to 255"
)


@pytest.mark.parametrize(
    "request_members,message",
    [
        ({"TableName": "ab", "Limit": 0}, SHORT),
        ({"TableName": "", "Limit": 0}, EMPTY),
        ({"TableName": "a" * 256, "Limit": 0}, LONG),
        ({"TableName": "ab", "BackupType": "BAD"}, SHORT),
    ],
    ids=["short-limit-0", "empty-limit-0", "long-limit-0", "short-bad-type"],
)
def test_table_name_fault_comes_before_limit_and_backup_type(
    dynamodb_client_no_validation, request_members, message
):
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client_no_validation.list_backups(**request_members)
    error = exc_info.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == message


def test_an_arn_of_another_region_comes_before_the_limit_range(
    dynamodb_client, dynamodb_client_no_validation
):
    """The server's ARN gate passes this ARN on, so the engine's order decides
    the answer."""
    with scoped_table(dynamodb_client) as name:
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["TableArn"]
    region = arn.split(":")[3]
    other_region = "us-west-2" if region != "us-west-2" else "eu-west-1"
    other = arn.replace(f":{region}:", f":{other_region}:", 1)
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client_no_validation.list_backups(TableName=other, Limit=0)
    error = exc_info.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == f"1 validation error detected: Invalid AWS region in '{other}'"


@pytest.mark.parametrize(
    "body",
    [{"TableName": 5, "Limit": 0}, {"TableName": "ab", "Limit": "x"}],
    ids=["number-name-limit-0", "short-name-string-limit"],
)
def test_wrong_json_types_come_before_the_limit_range_and_the_name(body):
    """The service's texts (`NUMBER_VALUE cannot be converted to String`,
    `STRING_VALUE cannot be converted to Integer`) differ from ExtendDB's,
    which #1012 tracks, so only the class is checked."""
    resp = _signed_post("ListBackups", body)
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#SerializationException"), resp.text
