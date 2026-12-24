# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An ``SSESpecification`` holding the key ``$serde_json::private::RawValue``.

Amazon DynamoDB reads three members of an ``SSESpecification``, ``Enabled``,
``SSEType`` and ``KMSMasterKeyId``, and ignores any other member, the key
``$serde_json::private::RawValue`` included (measured in us-east-1 on
2026-12-13, each request twice):

- CreateTable with ``{"<key>": "{\\"Enabled\\":true}"}`` or ``{"<key>": 1}``
  makes a table that CreateTable and DescribeTable report with no
  ``SSEDescription``; with ``{"Enabled": true, "<key>": ...}`` one that both
  report ``ENABLED``.
- RestoreTableFromBackup reads an ``SSESpecificationOverride`` the same way:
  ``{"<key>": "x"}`` and ``{"<key>": "{\\"Enabled\\":true}"}`` restore a table
  with no ``SSEDescription``, ``{"Enabled": true, "Zz": {"<key>": "y"}}`` one
  reported ``ENABLED``.
- Each such table is described, backed up, restored and deleted as any other.
- An object or an array as the value of ``Enabled``, ``SSEType`` or
  ``KMSMasterKeyId``, the key in it or not, is refused by CreateTable and by
  the override with ``SerializationException``: the message ``Start of
  structure or map found where not expected`` for an object, none for an
  array (twice each, 2026-12-13).
- UpdateTable refuses the same member values the same way, alone or beside
  ``DeletionProtectionEnabled``, and changes nothing: a table with deletion
  protection on keeps it (twice each, 2026-12-15).
- CreateTable and UpdateTable refuse such a member value before the rest of
  the request: beside a ``BillingMode`` or ``TableThroughputMode`` outside its
  set, beside a ``StreamSpecification`` without ``StreamEnabled`` and with no
  ``TableName``, the answer is the same ``SerializationException``. The
  restore override is refused the same way beside a ``BillingModeOverride``
  outside its set (twice each, 2026-12-15).

Dual-target: runs against the service and against ExtendDB.
"""

from __future__ import annotations

import json
import time
import uuid

import pytest

from conftest import _poll_interval, wait_for_active
from test_backup_restore_fidelity import (
    RESTORE_TIMEOUT_S,
    _cleanup,
    _create_backup,
)
from test_raw_value_key import RAW, _post

# (SSESpecification text, the SSEDescription status DynamoDB reports)
SOURCES = {
    "text-of-enabled": (json.dumps({RAW: '{"Enabled":true}'}), None),
    "enabled-beside-the-key": (json.dumps({"Enabled": True, RAW: '{"Enabled":false}'}), "ENABLED"),
    "key-alone": (json.dumps({RAW: 1}), None),
}
# (SSESpecification or override text, the Message of the SerializationException)
REFUSED = {
    "key-in-an-object": (
        json.dumps({"Enabled": True, "KMSMasterKeyId": {RAW: "x"}}),
        "Start of structure or map found where not expected",
    ),
    "key-in-an-array": (json.dumps({"Enabled": [{RAW: "x"}]}), None),
}
# (UpdateTable SSESpecification text, the Message of the SerializationException)
UPDATE_REFUSED = {
    **REFUSED,
    "object-without-the-key": (json.dumps({"Enabled": {"a": 1}}), REFUSED["key-in-an-object"][1]),
    "array-without-the-key": (json.dumps({"Enabled": [1]}), None),
}
# The members beside the refused SSESpecification whose own fault DynamoDB
# answers only after it, for CreateTable and UpdateTable.
SECOND_FAULTS = {
    "billing-mode": '"BillingMode":"NOPE",',
    "stream-without-enabled": '"StreamSpecification":{"StreamViewType":"NEW_IMAGE"},',
    "throughput-mode": '"TableThroughputMode":"NOPE",',
}
# (SSESpecificationOverride text, the SSEDescription status DynamoDB reports)
OVERRIDES = {
    "text-of-enabled": (json.dumps({RAW: '{"Enabled":true}'}), None),
    "enabled-beside-the-key": (json.dumps({"Enabled": True, "Zz": {RAW: "y"}}), "ENABLED"),
    "key-alone": (json.dumps({RAW: "x"}), None),
}


def _status(description: dict) -> str | None:
    return (description.get("SSEDescription") or {}).get("Status")


def _create_table(client, name: str, sse: str) -> dict:
    body = json.dumps(
        {
            "TableName": name,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
        }
    )
    text = body[:-1] + f',"SSESpecification":{sse}}}'
    status, answer = _post(client, "CreateTable", text.encode())
    assert status == 200, answer
    return answer["TableDescription"]


def _wait_active(client, name: str, timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        table = client.describe_table(TableName=name)["Table"]
        if table["TableStatus"] == "ACTIVE":
            return table
        assert time.monotonic() < deadline, f"{name} not ACTIVE in {timeout}s"
        time.sleep(_poll_interval())


def test_a_table_whose_sse_specification_holds_the_key(dynamodb_client):
    client = dynamodb_client
    prefix = f"extenddb-test-{uuid.uuid4().hex[:8]}"
    sources = {case: f"{prefix}-{n}" for n, case in enumerate(SOURCES)}
    restored = {case: f"{name}-r" for case, name in sources.items()}
    backups: dict[str, str] = {}
    try:
        for case, name in sources.items():
            sse, expected = SOURCES[case]
            assert _status(_create_table(client, name, sse)) == expected, case
        for case, name in sources.items():
            wait_for_active(client, name)
            table = client.describe_table(TableName=name)["Table"]
            assert _status(table) == SOURCES[case][1], (case, table)
            client.put_item(TableName=name, Item={"pk": {"S": case}})
        for case, name in sources.items():
            backups[case] = _create_backup(client, name)
            details = client.describe_backup(BackupArn=backups[case])["BackupDescription"]
            assert details["BackupDetails"]["BackupStatus"] == "AVAILABLE"
        for case, arn in backups.items():
            override = OVERRIDES[case][0]
            body = json.dumps({"TargetTableName": restored[case], "BackupArn": arn})
            status, answer = _post(
                client,
                "RestoreTableFromBackup",
                (body[:-1] + f',"SSESpecificationOverride":{override}}}').encode(),
            )
            assert status == 200, (case, answer)
            assert _status(answer["TableDescription"]) == OVERRIDES[case][1], (case, answer)
        for case, name in restored.items():
            table = _wait_active(client, name, RESTORE_TIMEOUT_S)
            assert _status(table) == OVERRIDES[case][1], (case, table)
            item = client.get_item(TableName=name, Key={"pk": {"S": case}}, ConsistentRead=True)
            assert item.get("Item") == {"pk": {"S": case}}, (case, item)
        for name in list(restored.values()) + list(sources.values()):
            client.delete_table(TableName=name)
    finally:
        for case, name in sources.items():
            _cleanup(client, backups.get(case), restored[case], name)


@pytest.mark.parametrize("case", list(REFUSED))
def test_an_object_or_array_member_value_is_refused(dynamodb_client, case):
    client = dynamodb_client
    sse, message = REFUSED[case]
    name = f"extenddb-test-{uuid.uuid4().hex[:8]}"
    backup = None
    try:
        refused = name + "-x"
        body = json.dumps(
            {
                "TableName": refused,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST",
            }
        )
        status, answer = _post(
            client, "CreateTable", (body[:-1] + f',"SSESpecification":{sse}}}').encode()
        )
        assert (status, answer.get("__type", "").rpartition("#")[2]) == (
            400,
            "SerializationException",
        ), answer
        assert answer.get("Message") == message, answer
        with pytest.raises(client.exceptions.ResourceNotFoundException):
            client.describe_table(TableName=refused)
        _create_table(client, name, "{}")
        wait_for_active(client, name)
        backup = _create_backup(client, name)
        body = json.dumps({"TargetTableName": refused, "BackupArn": backup})
        status, answer = _post(
            client,
            "RestoreTableFromBackup",
            (body[:-1] + f',"SSESpecificationOverride":{sse}}}').encode(),
        )
        assert (status, answer.get("__type", "").rpartition("#")[2]) == (
            400,
            "SerializationException",
        ), answer
        assert answer.get("Message") == message, answer
    finally:
        _cleanup(client, backup, name + "-x", name)


def test_update_table_refuses_an_object_or_array_member_value(dynamodb_client):
    client = dynamodb_client
    name = f"extenddb-test-{uuid.uuid4().hex[:8]}"
    client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        DeletionProtectionEnabled=True,
    )
    try:
        wait_for_active(client, name)
        for case, (sse, message) in UPDATE_REFUSED.items():
            for beside in ("", '"DeletionProtectionEnabled":false,'):
                body = f'{{"TableName":{json.dumps(name)},{beside}"SSESpecification":{sse}}}'
                status, answer = _post(client, "UpdateTable", body.encode())
                assert (status, answer.get("__type", "").rpartition("#")[2]) == (
                    400,
                    "SerializationException",
                ), (case, beside, answer)
                assert answer.get("Message") == message, (case, beside, answer)
        table = client.describe_table(TableName=name)["Table"]
        assert table["DeletionProtectionEnabled"] is True, table
    finally:
        try:
            client.update_table(TableName=name, DeletionProtectionEnabled=False)
            wait_for_active(client, name)
        finally:
            _cleanup(client, None, name)


def _refused(reply: tuple[int, dict], message: str | None, *context) -> None:
    status, answer = reply
    assert (status, answer.get("__type", "").rpartition("#")[2]) == (
        400,
        "SerializationException",
    ), (*context, answer)
    assert answer.get("Message") == message, (*context, answer)


@pytest.mark.parametrize("case", list(UPDATE_REFUSED))
def test_create_table_refuses_the_member_value_before_the_other_checks(dynamodb_client, case):
    client = dynamodb_client
    sse, message = UPDATE_REFUSED[case]
    name = f"extenddb-test-{uuid.uuid4().hex[:8]}"
    definition = (
        '"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],'
        '"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]'
    )
    try:
        for fault, member in SECOND_FAULTS.items():
            billing = "" if fault == "billing-mode" else '"BillingMode":"PAY_PER_REQUEST",'
            body = (
                f'{{"TableName":{json.dumps(name)},{definition},{billing}{member}'
                f'"SSESpecification":{sse}}}'
            )
            _refused(_post(client, "CreateTable", body.encode()), message, fault)
        body = f'{{{definition},"BillingMode":"PAY_PER_REQUEST","SSESpecification":{sse}}}'
        _refused(_post(client, "CreateTable", body.encode()), message, "no-table-name")
        with pytest.raises(client.exceptions.ResourceNotFoundException):
            client.describe_table(TableName=name)
    finally:
        _cleanup(client, None, name)


def test_update_table_refuses_the_member_value_before_the_other_checks(dynamodb_client):
    client = dynamodb_client
    name = f"extenddb-test-{uuid.uuid4().hex[:8]}"
    client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        DeletionProtectionEnabled=True,
    )
    try:
        wait_for_active(client, name)
        for case, (sse, message) in UPDATE_REFUSED.items():
            for fault, member in SECOND_FAULTS.items():
                body = f'{{"TableName":{json.dumps(name)},{member}"SSESpecification":{sse}}}'
                _refused(_post(client, "UpdateTable", body.encode()), message, case, fault)
            body = f'{{"DeletionProtectionEnabled":false,"SSESpecification":{sse}}}'
            _refused(_post(client, "UpdateTable", body.encode()), message, case, "no-table-name")
        table = client.describe_table(TableName=name)["Table"]
        assert table["DeletionProtectionEnabled"] is True, table
        assert "StreamSpecification" not in table, table
    finally:
        try:
            client.update_table(TableName=name, DeletionProtectionEnabled=False)
            wait_for_active(client, name)
        finally:
            _cleanup(client, None, name)


def test_the_override_member_value_is_refused_before_the_billing_mode_override(
    dynamodb_client,
):
    client = dynamodb_client
    name = f"extenddb-test-{uuid.uuid4().hex[:8]}"
    backup = None
    try:
        _create_table(client, name, "{}")
        wait_for_active(client, name)
        backup = _create_backup(client, name)
        for case, (sse, message) in UPDATE_REFUSED.items():
            body = json.dumps(
                {"TargetTableName": name + "-x", "BackupArn": backup, "BillingModeOverride": "NOPE"}
            )
            text = body[:-1] + f',"SSESpecificationOverride":{sse}}}'
            _refused(_post(client, "RestoreTableFromBackup", text.encode()), message, case)
        with pytest.raises(client.exceptions.ResourceNotFoundException):
            client.describe_table(TableName=name + "-x")
    finally:
        _cleanup(client, backup, name + "-x", name)
