# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A restored table reports ItemCount 0 and TableSizeBytes 0 when it goes ACTIVE.

Measured on DynamoDB (us-east-1): a source table that reported ItemCount 20
and TableSizeBytes 2,110 was backed up and restored twice. The
RestoreTableFromBackup answer, DescribeTable while CREATING, at ACTIVE and
60 s after ACTIVE all reported 0 and 0 for the restored table, which held
the 20 items. The service rewrites the counts at its periodic refresh: two
tables restored from the same source reported 0 and 0 at 4.4 hours after
ACTIVE and 20 and 2,110 at 4.6 hours, in the same 10-minute poll window as
the source.

These are the table-level counts only. On a source with a GSI and an LSI
the service's restore answer and DescribeTable while CREATING carry the
source's index ItemCount (20) and a non-zero IndexSizeBytes, which become 0
at ACTIVE; ExtendDB reports 0 for every index at every point, and this test
does not check index counts.

Every backend, on the path the server is configured for: a store-backed
restore, or the in-catalog copy. The in-catalog copy restores every backup
on Cassandra, every backup written without a `[backup.store]` or with
`kind = "disabled"` on any backend, and an in-catalog backup that an earlier
release wrote before a store was configured. Both paths know the copied
count, so a path that writes it into the table fails here.
"""

from __future__ import annotations

import time
import uuid

from botocore.exceptions import ClientError

from conftest import _poll_interval, wait_for_active, wait_for_deleted

ITEMS = 25
BACKUP_TIMEOUT_S = 900.0
RESTORE_TIMEOUT_S = 1800.0


def _counts(table: dict) -> tuple:
    return table.get("ItemCount"), table.get("TableSizeBytes")


def _create_backup(client, table_name: str) -> str:
    """CreateBackup, retrying while a new table refuses it, then wait for AVAILABLE."""
    deadline = time.monotonic() + 60
    while True:
        try:
            arn = client.create_backup(TableName=table_name, BackupName=f"{table_name}-bkp")[
                "BackupDetails"
            ]["BackupArn"]
            break
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code != "ContinuousBackupsUnavailableException" or time.monotonic() >= deadline:
                raise
            time.sleep(0.5)
    deadline = time.monotonic() + BACKUP_TIMEOUT_S
    while True:
        details = client.describe_backup(BackupArn=arn)["BackupDescription"]["BackupDetails"]
        if details["BackupStatus"] == "AVAILABLE":
            return arn
        assert details["BackupStatus"] == "CREATING", details
        assert time.monotonic() < deadline, f"backup {arn} not AVAILABLE in time"
        time.sleep(_poll_interval())


def _count(client, table_name: str) -> int:
    total = 0
    kwargs: dict = {"TableName": table_name, "Select": "COUNT", "ConsistentRead": True}
    while True:
        resp = client.scan(**kwargs)
        total += resp["Count"]
        if "LastEvaluatedKey" not in resp:
            return total
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


def _drop(client, table_name: str) -> None:
    try:
        wait_for_active(client, table_name, timeout=RESTORE_TIMEOUT_S)
        client.delete_table(TableName=table_name)
        wait_for_deleted(client, table_name)
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceNotFoundException":
            raise


def test_restored_table_reports_zero_counts_at_active(dynamodb_client):
    client = dynamodb_client
    source = f"restore-count-{uuid.uuid4().hex[:10]}"
    restored = f"{source}-r"
    backup_arn = None
    try:
        client.create_table(
            TableName=source,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(client, source)
        for i in range(ITEMS):
            client.put_item(
                TableName=source, Item={"pk": {"S": f"p{i}"}, "v": {"S": "x" * 100}}
            )
        backup_arn = _create_backup(client, source)

        answer = client.restore_table_from_backup(
            TargetTableName=restored, BackupArn=backup_arn
        )["TableDescription"]
        assert answer["TableStatus"] == "CREATING"
        assert _counts(answer) == (0, 0), answer

        deadline = time.monotonic() + RESTORE_TIMEOUT_S
        while True:
            table = client.describe_table(TableName=restored)["Table"]
            if table["TableStatus"] == "ACTIVE":
                break
            assert table["TableStatus"] == "CREATING", table["TableStatus"]
            assert _counts(table) == (0, 0), _counts(table)
            assert time.monotonic() < deadline, f"{restored} not ACTIVE in time"
            time.sleep(_poll_interval())
        assert _counts(table) == (0, 0), "the restored table's counts at ACTIVE"
        # Liveness: the table holds every item, so 0 is not an empty copy.
        assert _count(client, restored) == ITEMS
    finally:
        _drop(client, restored)
        if backup_arn is not None:
            client.delete_backup(BackupArn=backup_arn)
        _drop(client, source)
