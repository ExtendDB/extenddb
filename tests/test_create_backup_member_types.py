# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateBackup with a TableName or BackupName of another JSON type.

DynamoDB reads both members as strings before any other check: the first one
in body order that is neither a string nor null gets SerializationException
with the text of its JSON type, ahead of a missing member, a name outside its
pattern or bounds, a table ARN of another account or region, and the policy
decision. Measured in us-east-1 on 25 Dec 2026, each request twice, on a
table that does not exist.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest

from management_helpers import ManagementClient
from raw_signed_request import answer, signed_post

MISSING = "oracle-1553-missing"
NUMBER = "NUMBER_VALUE cannot be converted to String"
DECIMAL = "DECIMAL_VALUE cannot be converted to String"
STRUCTURE = "Start of structure or map found where not expected"
SERIALIZATION = (400, "SerializationException")


@pytest.fixture(scope="module")
def target(dynamodb_client):
    """The endpoint and region, and a poster of raw CreateBackup bodies."""
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    region = dynamodb_client.meta.region_name
    endpoint = endpoint or f"https://dynamodb.{region}.amazonaws.com/"
    creds = boto3.Session().get_credentials().get_frozen_credentials()

    def post(body, keys=(creds.access_key, creds.secret_key, creds.token)):
        access_key, secret_key, token = keys
        resp = signed_post(
            endpoint, access_key, secret_key, region, "CreateBackup", body, token,
        )
        status, code, _ = answer(resp)
        doc = resp.json()
        # None when the answer has no message key, as DynamoDB sends for an array.
        return status, code, doc.get("Message", doc.get("message"))

    return endpoint, region, post


def test_a_member_of_another_json_type_gets_the_text_of_its_type(target):
    post = target[2]
    values = [
        (5, NUMBER),
        (5.5, DECIMAL),
        (5.0, DECIMAL),
        (True, "TRUE_VALUE cannot be converted to String"),
        (False, "FALSE_VALUE cannot be converted to String"),
        ({}, STRUCTURE),
        ({"S": "x"}, STRUCTURE),
        ([], None),
        (["x"], None),
    ]
    for value, text in values:
        for body in (
            {"TableName": value, "BackupName": "bk1553"},
            {"TableName": MISSING, "BackupName": value},
            {"TableName": value},
            {"BackupName": value},
            {"TableName": "a!", "BackupName": value},
            {"TableName": value, "BackupName": "a!"},
        ):
            assert post(body) == (*SERIALIZATION, text), body


def test_a_number_token_is_named_as_written(target):
    """`-0` and integers past 64 bits are NUMBER_VALUE; `1e2` is a decimal."""
    post = target[2]
    rows = [("-0", NUMBER), ("18446744073709551616", NUMBER),
            ("-9223372036854775809", NUMBER), ("1e2", DECIMAL)]
    for token, text in rows:
        for body in (
            f'{{"TableName": {token}, "BackupName": "bk1553"}}',
            f'{{"TableName": "{MISSING}", "BackupName": {token}}}',
        ):
            assert post(body.encode()) == (*SERIALIZATION, text), body


def test_the_type_fault_comes_before_every_other_check(target):
    post = target[2]
    other_account = "arn:aws:dynamodb:us-east-1:111111111111:table/abc"
    rows = [
        ({"TableName": 5, "BackupName": True}, NUMBER),
        ({"BackupName": True, "TableName": 5}, "TRUE_VALUE cannot be converted to String"),
        ({"TableName": {}, "BackupName": 5}, STRUCTURE),
        ({"TableName": 5, "BackupName": "a!"}, NUMBER),
        ({"TableName": "a!", "BackupName": 5}, NUMBER),
        ({"BackupName": 5}, NUMBER),
        ({"TableName": 5}, NUMBER),
        ({"TableName": "ab", "BackupName": 5}, NUMBER),
        ({"TableName": "", "BackupName": 5}, NUMBER),
        ({"TableName": other_account, "BackupName": 5}, NUMBER),
        ({"X": 5, "TableName": 5, "BackupName": "bk1553"}, NUMBER),
        ({"X": {}, "TableName": MISSING, "BackupName": False},
         "FALSE_VALUE cannot be converted to String"),
        ({"TableName": 5, "BackupName": "bk1553", "X": 5}, NUMBER),
        ({"TableName": None, "BackupName": 5}, NUMBER),
        ({"BackupName": None, "TableName": 5}, NUMBER),
    ]
    for body, text in rows:
        assert post(body) == (*SERIALIZATION, text), body


def test_a_null_backup_name_is_read_as_absent(target):
    text = (
        "1 validation error detected: Value null at 'backupName' failed to "
        "satisfy constraint: Member must not be null"
    )
    body = {"TableName": MISSING, "BackupName": None}
    assert target[2](body) == (400, "ValidationException", text)


def test_the_type_fault_comes_before_the_policy_decision(target):
    """A user with no policy gets the type fault; a string pair is denied."""
    endpoint, _, post = target
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not (os.environ.get("EXTENDDB_TEST_ENDPOINT") and admin_user and admin_pass):
        pytest.skip("needs an ExtendDB endpoint and admin credentials")
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"cb1553-{account}").status_code == 201
    try:
        user = f"u{uuid.uuid4().hex[:10]}"
        assert mgmt.create_user(account, user, "TestPass123!").status_code == 201
        resp = mgmt.create_access_key(account, user)
        assert resp.status_code == 201, resp.text
        keys = (resp.json()["access_key_id"], resp.json()["secret_access_key"], None)
        rows = [
            (b'{"TableName": -5, "BackupName": "bk1553"}', NUMBER),
            (b'{"TableName": -0.0, "BackupName": "bk1553"}', DECIMAL),
            (f'{{"TableName": "{MISSING}", "BackupName": [[]]}}'.encode(), None),
            (b'{"X": {}, "TableName": 5, "BackupName": "bk1553"}', NUMBER),
        ]
        for body, text in rows:
            assert post(body, keys) == (*SERIALIZATION, text), body
        status, code, _ = post({"TableName": MISSING, "BackupName": "bk1553"}, keys)
        assert (status, code) == (400, "AccessDeniedException")
    finally:
        mgmt.delete_account(account)
