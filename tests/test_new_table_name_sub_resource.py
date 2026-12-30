# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A new table name that the service reads as a sub-resource path is denied (#797).

`ImportTable` and `RestoreTableFromBackup` build the resource `table/<name>`
from the new table's name. The service splits the name on `/`, drops the
trailing empty pieces and, with 2 pieces or 4 and more, denies the request
with no reason clause, to an admin and to a caller with no policy alike. A
table ARN, an index ARN and a stream ARN as the name all split that way.
Measured in us-east-1 on 2026-12-18, two samples per name, with an
`S3BucketSource` naming a bucket that does not exist and, for the restore, a
`BackupArn` the caller is allowed to use.
"""

from __future__ import annotations

import os
import uuid

import pytest

from management_helpers import ManagementClient
from raw_signed_request import signed_post

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
OTHER = "111122223333"
LENGTH = "TableName must be at least 3 characters long and at most 255 characters long"

SUB_RESOURCE_NAMES = [
    "a/b",
    "ab/c",
    "a/ ",
    "table/oracle-797-x",
    "*/x",
    "abc/d/",
    "abc/d/e/f",
    f"arn:aws:dynamodb:{REGION}:{OTHER}:table/t",
    f"arn:aws:dynamodb:eu-west-1:{OTHER}:table/t",
    f"arn:aws-cn:dynamodb:{REGION}:{OTHER}:table/t",
    f"arn:aws:dynamodb:{REGION}:{OTHER}:table/a/table/b",
    f"arn:aws:dynamodb:{REGION}:{OTHER}:table/t/stream/2026-01-01T00:00:00.000",
    f"arn:aws:dynamodb:{REGION}:{OTHER}:table/t\u0000x",
    "a" * 253 + "/b",
    "///",
    "////",
    "/" * 255,
]
ORDINARY_NAMES = ["a/b/c", "a//b", "abc/", "abc//", "oracle-797-x/", "table/", "oracle:x"]


@pytest.fixture(scope="module")
def callers():
    endpoint = os.environ["EXTENDDB_TEST_ENDPOINT"]
    mgmt = ManagementClient(
        endpoint, os.environ["EXTENDDB_ADMIN_USER"], os.environ["EXTENDDB_ADMIN_PASSWORD"]
    )
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"sub-{account}").status_code == 201
    try:
        out = {}
        for kind, actions in (("admin", "dynamodb:*"), ("nopolicy", "dynamodb:DescribeTable")):
            user = f"u{uuid.uuid4().hex[:10]}"
            assert mgmt.create_user(account, user, "TestPass123!").status_code == 201
            policy = {"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": actions, "Resource": "*"}]}
            assert mgmt.put_user_policy(account, user, "p", policy).status_code == 204
            out[kind] = (user, mgmt.create_access_key(account, user).json())
        yield endpoint, account, out
    finally:
        mgmt.delete_account(account)


def send(callers, kind: str, operation: str, body: dict):
    endpoint, _, users = callers
    key = users[kind][1]
    resp = signed_post(
        endpoint, key["access_key_id"], key["secret_access_key"], REGION, operation, body
    )
    return resp.status_code, resp.json()


def import_body(name: str) -> dict:
    return {
        "FileSource": {"Path": "/nonexistent/path/data.json"},
        "InputFormat": "DYNAMODB_JSON",
        "TableCreationParameters": {
            "TableName": name,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
        },
    }


def restore_body(account: str, name: str) -> dict:
    backup = f"arn:aws:dynamodb:{REGION}:{account}:table/src/backup/01700000000000-abcdef12"
    return {"TargetTableName": name, "BackupArn": backup}


DENIED_TYPE = "com.amazon.coral.service#AccessDeniedException"


def denial(user: str, account: str, action: str, name: str) -> str:
    return (
        f"User: arn:aws:iam::{account}:user/{user} is not authorized to perform: "
        f"dynamodb:{action} on resource: arn:aws:dynamodb:{REGION}:{account}:table/{name}"
    )


@pytest.mark.parametrize("kind", ["admin", "nopolicy"])
@pytest.mark.parametrize("name", SUB_RESOURCE_NAMES)
def test_import_denies_the_name_to_every_caller_without_a_reason(callers, kind, name):
    _, account, users = callers
    status, body = send(callers, kind, "ImportTable", import_body(name))
    assert status == 400, body
    assert body["__type"] == DENIED_TYPE, body
    assert body["Message"] == denial(users[kind][0], account, "ImportTable", name)


@pytest.mark.parametrize("name", SUB_RESOURCE_NAMES)
def test_restore_denies_the_target_on_scan_after_the_backup_is_authorized(callers, name):
    _, account, users = callers
    status, body = send(callers, "admin", "RestoreTableFromBackup", restore_body(account, name))
    assert status == 400, body
    assert body["__type"] == DENIED_TYPE, body
    assert body["Message"] == denial(users["admin"][0], account, "Scan", name)


def test_restore_keeps_the_backup_denial_for_a_caller_without_the_action(callers):
    _, account, users = callers
    status, body = send(
        callers, "nopolicy", "RestoreTableFromBackup", restore_body(account, "a/b")
    )
    assert status == 400, body
    assert body["__type"] == DENIED_TYPE, body
    assert "dynamodb:RestoreTableFromBackup on resource" in body["Message"], body
    assert body["Message"].endswith(
        "because no identity-based policy allows the dynamodb:RestoreTableFromBackup action"
    )


@pytest.mark.parametrize("backup", ["notarn", "table", None])
def test_restore_answers_a_bad_backup_arn_before_the_denial(callers, backup):
    # Live: "Invalid Backup ARN" for admin and ReadOnly, two samples each.
    _, account, _ = callers
    body = {"TargetTableName": "a/b"}
    if backup == "table":
        body["BackupArn"] = f"arn:aws:dynamodb:{REGION}:{account}:table/src"
    elif backup:
        body["BackupArn"] = backup
    for kind in ("admin", "nopolicy"):
        status, answer = send(callers, kind, "RestoreTableFromBackup", body)
        assert status == 400, answer
        assert answer["__type"].endswith("ValidationException"), answer
        assert answer["message"] == "Invalid Backup ARN", answer


@pytest.mark.parametrize("name", ORDINARY_NAMES)
def test_an_admin_gets_the_pattern_error_for_the_other_slash_names(callers, name):
    for operation, body, member in (
        ("ImportTable", import_body(name), "tableCreationParameters.tableName"),
        ("RestoreTableFromBackup", restore_body(callers[1], name), "targetTableName"),
    ):
        status, answer = send(callers, "admin", operation, body)
        assert status == 400, answer
        assert answer["__type"].endswith("ValidationException"), answer
        assert f"at '{member}' failed to satisfy constraint" in answer["message"], answer


@pytest.mark.parametrize("name", ["//", "a/", "/b", "a" * 254 + "/b", "/" * 256])
def test_the_length_check_answers_before_the_denial(callers, name):
    for kind in ("admin", "nopolicy"):
        status, body = send(callers, kind, "ImportTable", import_body(name))
        assert status == 400, body
        assert body["__type"].endswith("ValidationException"), body
        assert body["message"] == LENGTH


@pytest.mark.parametrize("suffix", ["table/t", "table/t/index/i"])
def test_an_own_account_arn_is_denied_like_any_other_sub_resource_name(callers, suffix):
    _, account, users = callers
    name = f"arn:aws:dynamodb:{REGION}:{account}:{suffix}"
    for kind in ("admin", "nopolicy"):
        status, body = send(callers, kind, "ImportTable", import_body(name))
        assert status == 400, body
        assert body["__type"] == DENIED_TYPE, body
        assert body["Message"] == denial(users[kind][0], account, "ImportTable", name)
    status, body = send(callers, "admin", "RestoreTableFromBackup", restore_body(account, name))
    assert status == 400, body
    assert body["__type"] == DENIED_TYPE, body
    assert body["Message"] == denial(users["admin"][0], account, "Scan", name)
    status, body = send(
        callers, "nopolicy", "RestoreTableFromBackup", restore_body(account, name)
    )
    assert body["__type"] == DENIED_TYPE, body
    assert "dynamodb:RestoreTableFromBackup on resource" in body["Message"], body
