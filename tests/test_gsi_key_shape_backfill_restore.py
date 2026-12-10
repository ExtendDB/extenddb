# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A GSI built over existing items leaves out an item whose key is empty or of
another type than the index declares.

Items written before the index exists can hold its key attributes as empty
values or as values of another type. When UpdateTable adds a GSI on them,
DynamoDB backfills only the items whose every key attribute is a non-empty
value of the declared type, and a restore of a backup of the table builds the
index with the same rule while the restored table keeps every item. Measured
on DynamoDB in us-east-1 on 2026-12-10, two runs per shape, after the backfill
and after the restore:

- hash `g` (S): Q and R are indexed; an empty string, a number and a boolean
  are left out, and a Query for the string "5" returns R alone.
- hash `bk` (B), range `s` (S): G1 and G2 are indexed; an empty binary, a
  string for the binary, a list for the binary, an empty string range, a
  number range and a missing range are left out, and a Query for `bk` = "x"
  returns G1 then G2.
"""

from __future__ import annotations

import time
import uuid

import pytest

from conftest import (
    _is_real_dynamodb,
    _poll_interval,
    configured_backend,
    wait_for_active,
    wait_for_deleted,
)

# On Cassandra the backfill of these items fails ("partition key must be S, N,
# or B" for the BOOL key, "Key may not be empty" for the empty string), and the
# index stays CREATING (measured 2026-12-10).
pytestmark = pytest.mark.skipif(
    configured_backend() == "cassandra",
    reason="Cassandra fails the backfill of an empty or wrong-typed key and the index stays CREATING",
)

# A backfill and a restore take minutes on the service.
TIMEOUT_S = 1800.0 if _is_real_dynamodb() else 120.0


def _b(raw: bytes) -> dict:
    return {"B": raw}


# Each shape: the GSI's key attribute definitions and key schema, the items
# written before it exists, the items the service indexes, and one Query with
# the keys it returns in order.
SHAPES = {
    "s_hash": {
        "definitions": [("g", "S")],
        "key_schema": [("g", "HASH")],
        "items": [
            {"pk": {"S": "Q"}, "g": {"S": "plain"}},
            {"pk": {"S": "R"}, "g": {"S": "5"}},
            {"pk": {"S": "E"}, "g": {"S": ""}},
            {"pk": {"S": "T"}, "g": {"N": "5"}},
            {"pk": {"S": "B"}, "g": {"BOOL": True}},
            {"pk": {"S": "M"}},
        ],
        "indexed": ["Q", "R"],
        "query": ("g = :v", {":v": {"S": "5"}}),
        "query_keys": ["R"],
    },
    "b_hash_s_range": {
        "definitions": [("bk", "B"), ("s", "S")],
        "key_schema": [("bk", "HASH"), ("s", "RANGE")],
        "items": [
            {"pk": {"S": "G1"}, "bk": _b(b"x"), "s": {"S": "a"}},
            {"pk": {"S": "G2"}, "bk": _b(b"x"), "s": {"S": "b"}},
            {"pk": {"S": "EB"}, "bk": _b(b""), "s": {"S": "a"}},
            {"pk": {"S": "WB"}, "bk": {"S": "x"}, "s": {"S": "a"}},
            {"pk": {"S": "ES"}, "bk": _b(b"x"), "s": {"S": ""}},
            {"pk": {"S": "WS"}, "bk": _b(b"x"), "s": {"N": "1"}},
            {"pk": {"S": "MS"}, "bk": _b(b"x"), "g": {"BS": [b"q"]}},
            {"pk": {"S": "LB"}, "bk": {"L": [_b(b"x")]}, "s": {"S": "a"}},
        ],
        "indexed": ["G1", "G2"],
        "query": ("bk = :v", {":v": _b(b"x")}),
        "query_keys": ["G1", "G2"],
    },
}
INDEX = "gsi1"


def _wait_built(client, table_name: str) -> None:
    """Wait until the table and every GSI are ACTIVE and none is backfilling."""
    deadline = time.monotonic() + TIMEOUT_S
    while True:
        table = client.describe_table(TableName=table_name)["Table"]
        gsis = table.get("GlobalSecondaryIndexes", [])
        if table["TableStatus"] == "ACTIVE" and all(
            g.get("IndexStatus") == "ACTIVE" and not g.get("Backfilling") for g in gsis
        ):
            return
        assert time.monotonic() < deadline, f"{table_name} not built in {TIMEOUT_S}s"
        time.sleep(_poll_interval() * 25)


def _scan_keys(client, table_name: str, index: str | None = None) -> list[str]:
    items: list[dict] = []
    kwargs = {"TableName": table_name}
    if index:
        kwargs["IndexName"] = index
    while True:
        resp = client.scan(**kwargs)
        items.extend(resp["Items"])
        if "LastEvaluatedKey" not in resp:
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return sorted(i["pk"]["S"] for i in items)


def _assert_index(client, table_name: str, shape: dict) -> None:
    assert _scan_keys(client, table_name, INDEX) == shape["indexed"]
    expression, values = shape["query"]
    resp = client.query(
        TableName=table_name,
        IndexName=INDEX,
        KeyConditionExpression=expression,
        ExpressionAttributeValues=values,
    )
    assert [i["pk"]["S"] for i in resp["Items"]] == shape["query_keys"]


def _drop_table(client, name: str) -> None:
    try:
        client.delete_table(TableName=name)
    except client.exceptions.ResourceNotFoundException:
        return
    wait_for_deleted(client, name, timeout=TIMEOUT_S)


@pytest.fixture(scope="module", params=sorted(SHAPES))
def source(request, dynamodb_client):
    """A table whose items predate its GSI `gsi1`; yields (name, shape)."""
    shape = SHAPES[request.param]
    name = f"extenddb-test-gsi-key-shape-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    )
    try:
        wait_for_active(dynamodb_client, name)
        for item in shape["items"]:
            dynamodb_client.put_item(TableName=name, Item=item)
        dynamodb_client.update_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}]
            + [{"AttributeName": a, "AttributeType": t} for a, t in shape["definitions"]],
            GlobalSecondaryIndexUpdates=[
                {
                    "Create": {
                        "IndexName": INDEX,
                        "KeySchema": [
                            {"AttributeName": a, "KeyType": k} for a, k in shape["key_schema"]
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }
            ],
        )
        _wait_built(dynamodb_client, name)
        yield name, shape
    finally:
        _drop_table(dynamodb_client, name)


@pytest.fixture(scope="module")
def backup_arn(dynamodb_client, source):
    name, _ = source
    arn = dynamodb_client.create_backup(TableName=name, BackupName=f"{name}-bkp")[
        "BackupDetails"
    ]["BackupArn"]
    deadline = time.monotonic() + TIMEOUT_S
    while (
        dynamodb_client.describe_backup(BackupArn=arn)["BackupDescription"]["BackupDetails"][
            "BackupStatus"
        ]
        != "AVAILABLE"
    ):
        assert time.monotonic() < deadline, f"backup {arn} not AVAILABLE in {TIMEOUT_S}s"
        time.sleep(_poll_interval() * 25)
    try:
        yield arn
    finally:
        dynamodb_client.delete_backup(BackupArn=arn)


def test_backfill_leaves_out_empty_and_wrong_type_keys(dynamodb_client, source):
    name, shape = source
    _assert_index(dynamodb_client, name, shape)


def test_restore_leaves_out_empty_and_wrong_type_keys(dynamodb_client, source, backup_arn):
    name, shape = source
    target = f"{name}-r"
    dynamodb_client.restore_table_from_backup(TargetTableName=target, BackupArn=backup_arn)
    try:
        _wait_built(dynamodb_client, target)
        _assert_index(dynamodb_client, target, shape)
        assert _scan_keys(dynamodb_client, target) == sorted(
            i["pk"]["S"] for i in shape["items"]
        )
    finally:
        _drop_table(dynamodb_client, target)
