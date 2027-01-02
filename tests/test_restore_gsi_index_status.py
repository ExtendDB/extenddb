# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""DescribeTable of a RestoreTableFromBackup target while it is CREATING.

DynamoDB describes the target's GSIs with no IndexStatus while the target is
CREATING, and the first answer after CREATING has the table and every GSI
ACTIVE (measured in us-east-1 on 2026-12-29, two restores each of a
PROVISIONED table with two GSIs and an LSI and of an on-demand table with one
GSI; the targets read CREATING for 2 to 5 minutes).
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from conftest import _is_real_dynamodb, _poll_interval, wait_for_active
from test_backup_restore_fidelity import (
    RESTORE_TIMEOUT_S,
    _cleanup,
    _create_backup,
    _new_client,
)

PT = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}

# A restore of a one-item table can finish before the first DescribeTable on
# ExtendDB, so the source holds enough items for the copy to outlast it.
SOURCE_ITEMS = int(os.environ.get("EXTENDDB_TEST_RESTORE_GSI_ITEMS", "5000"))


def _s(name: str) -> dict:
    return {"AttributeName": name, "AttributeType": "S"}


def _key(name: str, kind: str = "HASH") -> dict:
    return {"AttributeName": name, "KeyType": kind}


SHAPES = {
    "provisioned": {
        "AttributeDefinitions": [_s("pk"), _s("sk"), _s("g"), _s("h"), _s("l")],
        "KeySchema": [_key("pk"), _key("sk", "RANGE")],
        "ProvisionedThroughput": PT,
        "GlobalSecondaryIndexes": [
            {"IndexName": "gs1", "KeySchema": [_key("g")], "Projection": {"ProjectionType": "ALL"},
             "ProvisionedThroughput": PT},
            {"IndexName": "gs2", "KeySchema": [_key("h"), _key("sk", "RANGE")],
             "Projection": {"ProjectionType": "KEYS_ONLY"}, "ProvisionedThroughput": PT},
        ],
        "LocalSecondaryIndexes": [
            {"IndexName": "ls1", "KeySchema": [_key("pk"), _key("l", "RANGE")],
             "Projection": {"ProjectionType": "ALL"}},
        ],
    },
    "on_demand": {
        "AttributeDefinitions": [_s("pk"), _s("g")],
        "KeySchema": [_key("pk")],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [
            {"IndexName": "gs1", "KeySchema": [_key("g")], "Projection": {"ProjectionType": "ALL"}},
        ],
    },
}


def _load(table: str, keep: set, n: int) -> None:
    local = threading.local()

    def write(start: int) -> None:
        if not hasattr(local, "client"):
            local.client = _new_client()
        requests = []
        for i in range(start, min(start + 25, n)):
            item = {"pk": f"item-{i:07d}", "sk": "s", "g": f"g{i % 50}", "h": f"h{i % 7}", "l": "z"}
            item = {k: {"S": v} for k, v in item.items() if k in keep}
            item["pad"] = {"S": "x" * 200}
            requests.append({"PutRequest": {"Item": item}})
        pending = {table: requests}
        while pending:
            pending = local.client.batch_write_item(RequestItems=pending).get("UnprocessedItems") or {}
            if pending:
                time.sleep(0.05)

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write, range(0, n, 25)))


def _restore_and_watch(client, backup_arn: str, target: str, shape: dict) -> int:
    """Restore ``backup_arn`` to ``target`` and read it until it is ACTIVE.
    Every answer while CREATING has the GSIs with no IndexStatus, and the
    first ACTIVE answer has every GSI ACTIVE. Returns how many DescribeTable
    answers read CREATING. GSI order is not part of this property (#2460),
    so names are compared sorted."""
    gsi_defs = {g["IndexName"]: g for g in shape["GlobalSecondaryIndexes"]}
    names = sorted(gsi_defs)
    table = client.restore_table_from_backup(TargetTableName=target, BackupArn=backup_arn)[
        "TableDescription"
    ]
    assert table["TableStatus"] == "CREATING", table
    described = 0
    deadline = time.monotonic() + RESTORE_TIMEOUT_S
    while table["TableStatus"] == "CREATING":
        gsis = table["GlobalSecondaryIndexes"]
        assert sorted(g["IndexName"] for g in gsis) == names, table
        for g in gsis:
            assert "IndexStatus" not in g, table
            assert g["IndexArn"].endswith(f":table/{target}/index/{g['IndexName']}"), table
            assert (g["ItemCount"], g["IndexSizeBytes"]) == (0, 0), table
            if "ProvisionedThroughput" in gsi_defs[g["IndexName"]]:
                got = g["ProvisionedThroughput"]
                assert (got["ReadCapacityUnits"], got["WriteCapacityUnits"]) == (1, 1), table
        assert time.monotonic() < deadline, "the restore target stayed CREATING"
        if described:
            time.sleep(max(_poll_interval(), 1.0) if _is_real_dynamodb() else _poll_interval())
        table = client.describe_table(TableName=target)["Table"]
        described += 1
    assert table["TableStatus"] == "ACTIVE", table
    gsis = table["GlobalSecondaryIndexes"]
    assert sorted(g["IndexName"] for g in gsis) == names, table
    assert [g.get("IndexStatus") for g in gsis] == ["ACTIVE"] * len(names), table
    return described - 1


@pytest.mark.parametrize("shape", SHAPES)
def test_a_restore_targets_gsis_have_no_status_while_it_is_creating(dynamodb_client, shape):
    client = dynamodb_client
    source = f"restore-gsi-status-{uuid.uuid4().hex[:10]}"
    targets = []
    client.create_table(TableName=source, **SHAPES[shape])
    backup_arn = None
    try:
        wait_for_active(client, source)
        keep = {a["AttributeName"] for a in SHAPES[shape]["AttributeDefinitions"]}
        _load(source, keep, SOURCE_ITEMS)
        backup_arn = _create_backup(client, source)
        targets.append(f"{source}-r0")
        assert _restore_and_watch(client, backup_arn, targets[-1], SHAPES[shape]), (
            "no DescribeTable read the restore target CREATING"
        )
    finally:
        for target in targets:
            try:
                wait_for_active(client, target, timeout=RESTORE_TIMEOUT_S)
            except Exception:
                pass
        _cleanup(client, backup_arn, *targets, source)
