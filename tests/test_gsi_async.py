# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Tests for async GSI propagation delay (D-4, Phase 24).

Verifies that GSI updates are applied asynchronously with a measurable
delay, simulating real DynamoDB eventual consistency behavior.

These tests are extenddb-specific — real DynamoDB does not expose GSI
propagation delay as a configurable setting.

Note: These tests require auth to be disabled (the default) for the
DynamoDB data plane operations. The settings functions use the extenddb CLI
directly and do not require HTTP auth.
"""

from __future__ import annotations

import os
import subprocess
import time
import uuid

import pytest

from conftest import wait_for_active, wait_for_deleted, wait_for_gsi_items
# EXTENDDB_TEST_ENDPOINT is required — devtools/run-tests validates this.
# Tests will use the default endpoint if the env var is missing.

ENDPOINT = os.environ.get("EXTENDDB_TEST_ENDPOINT", "http://localhost:18443").strip()
EXTENDDB_CONFIG = os.environ.get("EXTENDDB_CONFIG", "extenddb.toml")
def extenddb_settings_set(key: str, value: str) -> None:
    """Set a extenddb runtime setting via the CLI.

    Uses ``extenddb settings set`` which writes directly to the catalog
    database. The setting takes effect on the next read by the server.
    """
    result = subprocess.run(
        ["./target/release/extenddb", "settings", "--config", EXTENDDB_CONFIG,
         "set", key, value],
        capture_output=True, text=True, timeout=10,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Failed to set {key}={value}: {result.stderr.strip()}"
        )
def extenddb_settings_get(key: str) -> str:
    """Get a extenddb runtime setting via the CLI."""
    result = subprocess.run(
        ["./target/release/extenddb", "settings", "--config", EXTENDDB_CONFIG,
         "get", key],
        capture_output=True, text=True, timeout=10,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Failed to get {key}: {result.stderr.strip()}"
        )
    return result.stdout.strip()
class TestGsiAsyncPropagation:
    """Tests for GSI async propagation delay behavior."""

    @pytest.fixture()
    def gsi_table(self, dynamodb_client, unique_table_name):
        """Create a table with a GSI for async propagation tests."""
        table_name = unique_table_name
        dynamodb_client.create_table(
            TableName=table_name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gsi_pk", "AttributeType": "S"},
                {"AttributeName": "gsi_sk", "AttributeType": "N"},
            ],
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "test-gsi",
                    "KeySchema": [
                        {"AttributeName": "gsi_pk", "KeyType": "HASH"},
                        {"AttributeName": "gsi_sk", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                },
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(dynamodb_client, table_name)
        wait_for_gsi_active(dynamodb_client, table_name, "test-gsi")
        yield table_name
        try:
            dynamodb_client.delete_table(TableName=table_name)
        except Exception:
            pass
        else:
            wait_for_deleted(dynamodb_client, table_name)

    def test_gsi_update_is_eventually_consistent(
        self, dynamodb_client, gsi_table
    ):
        """GSI updates appear within the propagation delay.

        Writes items to the base table and measures the time until
        each item appears in the GSI. Whatever the propagation delay
        (0 by default on PostgreSQL and SQLite), items should appear
        within a few hundred ms.
        """
        table_name = gsi_table
        delays = []

        for i in range(5):
            pk = f"async-{uuid.uuid4().hex[:8]}"
            gsi_pk = f"gsi-partition-{i}"

            # Write to base table.
            dynamodb_client.put_item(
                TableName=table_name,
                Item={
                    "pk": {"S": pk},
                    "gsi_pk": {"S": gsi_pk},
                    "gsi_sk": {"N": str(i)},
                    "data": {"S": f"value-{i}"},
                },
            )

            # Measure time until item appears in GSI.
            start = time.monotonic()
            deadline = start + 15.0
            found = False
            while time.monotonic() < deadline:
                resp = dynamodb_client.query(
                    TableName=table_name,
                    IndexName="test-gsi",
                    KeyConditionExpression="gsi_pk = :pk",
                    ExpressionAttributeValues={
                        ":pk": {"S": gsi_pk},
                    },
                )
                if resp["Count"] > 0:
                    found = True
                    elapsed_ms = (time.monotonic() - start) * 1000
                    delays.append(elapsed_ms)
                    break
                time.sleep(0.005)  # 5ms poll interval

            assert found, f"Item {pk} did not appear in GSI within 15 seconds"

        # Print observed delays for human review.
        print(f"\n  GSI propagation delays (ms): {[f'{d:.1f}' for d in delays]}")
        print(f"  Min: {min(delays):.1f}ms, Max: {max(delays):.1f}ms, Avg: {sum(delays)/len(delays):.1f}ms")

        # All items should have appeared (already asserted above).
        assert len(delays) == 5

    def test_gsi_delete_is_eventually_consistent(
        self, dynamodb_client, gsi_table
    ):
        """Deleting a base table item removes it from the GSI within the
        propagation delay."""
        table_name = gsi_table
        pk = f"del-async-{uuid.uuid4().hex[:8]}"
        gsi_pk = "del-gsi-partition"

        # Write item.
        dynamodb_client.put_item(
            TableName=table_name,
            Item={
                "pk": {"S": pk},
                "gsi_pk": {"S": gsi_pk},
                "gsi_sk": {"N": "1"},
            },
        )

        # Wait for it to appear in GSI.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            resp = dynamodb_client.query(
                TableName=table_name,
                IndexName="test-gsi",
                KeyConditionExpression="gsi_pk = :pk",
                ExpressionAttributeValues={":pk": {"S": gsi_pk}},
            )
            if resp["Count"] > 0:
                break
            time.sleep(0.01)
        assert resp["Count"] == 1, "Item should appear in GSI before delete"

        # Delete from base table.
        dynamodb_client.delete_item(
            TableName=table_name,
            Key={"pk": {"S": pk}},
        )

        # Wait for removal from GSI.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            resp = dynamodb_client.query(
                TableName=table_name,
                IndexName="test-gsi",
                KeyConditionExpression="gsi_pk = :pk",
                ExpressionAttributeValues={":pk": {"S": gsi_pk}},
            )
            if resp["Count"] == 0:
                break
            time.sleep(0.01)
        assert resp["Count"] == 0, "Item should be removed from GSI after delete"

    def test_base_table_read_is_immediately_consistent(
        self, dynamodb_client, gsi_table
    ):
        """Base table reads are immediately consistent even when GSI is async."""
        table_name = gsi_table
        pk = f"base-{uuid.uuid4().hex[:8]}"

        dynamodb_client.put_item(
            TableName=table_name,
            Item={
                "pk": {"S": pk},
                "gsi_pk": {"S": "some-partition"},
                "gsi_sk": {"N": "1"},
                "data": {"S": "immediate"},
            },
        )

        # Base table read should be immediate — no polling needed.
        resp = dynamodb_client.get_item(
            TableName=table_name,
            Key={"pk": {"S": pk}},
        )
        assert "Item" in resp
        assert resp["Item"]["data"]["S"] == "immediate"

    def test_gsi_sync_path_with_zero_delay(
        self, dynamodb_client, gsi_table
    ):
        """When index_propagation_delay_ms=0, GSI updates are synchronous.

        Sets the system-wide delay to 0, writes an item, and asserts
        the GSI query returns the item immediately (single query, no
        polling loop). This validates the effective_delay==0 sync path.
        """
        table_name = gsi_table

        # Save original delay and set to 0 (sync mode).
        original_delay = extenddb_settings_get("index_propagation_delay_ms")
        extenddb_settings_set("index_propagation_delay_ms", "0")

        try:
            pk = f"sync-{uuid.uuid4().hex[:8]}"
            gsi_pk = f"sync-gsi-{uuid.uuid4().hex[:8]}"

            dynamodb_client.put_item(
                TableName=table_name,
                Item={
                    "pk": {"S": pk},
                    "gsi_pk": {"S": gsi_pk},
                    "gsi_sk": {"N": "42"},
                    "data": {"S": "sync-value"},
                },
            )

            # Single query — no polling. With delay=0, the GSI update
            # happens in the same transaction as the base table write.
            resp = dynamodb_client.query(
                TableName=table_name,
                IndexName="test-gsi",
                KeyConditionExpression="gsi_pk = :pk",
                ExpressionAttributeValues={":pk": {"S": gsi_pk}},
            )
            assert resp["Count"] == 1, (
                "With index_propagation_delay_ms=0, GSI should be "
                "immediately consistent"
            )
            assert resp["Items"][0]["data"]["S"] == "sync-value"
        finally:
            # Restore original delay.
            extenddb_settings_set("index_propagation_delay_ms", original_delay)

    def test_gsi_configured_delay_range(
        self, dynamodb_client, gsi_table
    ):
        """GSI propagation delay falls within the configured range.

        Sets index_propagation_delay_ms to 50, writes items, and measures
        the observed propagation delay. The delay should be within
        [1, 50]ms (the random range used by the worker).
        """
        table_name = gsi_table

        # Save original delay and set to 50ms.
        original_delay = extenddb_settings_get("index_propagation_delay_ms")
        extenddb_settings_set("index_propagation_delay_ms", "50")

        try:
            delays = []
            for i in range(5):
                pk = f"range-{uuid.uuid4().hex[:8]}"
                gsi_pk = f"range-gsi-{i}-{uuid.uuid4().hex[:8]}"

                dynamodb_client.put_item(
                    TableName=table_name,
                    Item={
                        "pk": {"S": pk},
                        "gsi_pk": {"S": gsi_pk},
                        "gsi_sk": {"N": str(i)},
                    },
                )

                start = time.monotonic()
                deadline = start + 5.0
                found = False
                while time.monotonic() < deadline:
                    resp = dynamodb_client.query(
                        TableName=table_name,
                        IndexName="test-gsi",
                        KeyConditionExpression="gsi_pk = :pk",
                        ExpressionAttributeValues={":pk": {"S": gsi_pk}},
                    )
                    if resp["Count"] > 0:
                        found = True
                        elapsed_ms = (time.monotonic() - start) * 1000
                        delays.append(elapsed_ms)
                        break
                    time.sleep(0.005)

                assert found, f"Item did not appear in GSI within 5 seconds"

            print(f"\n  Configured delay: 50ms")
            print(f"  Observed delays (ms): {[f'{d:.1f}' for d in delays]}")
            print(f"  Min: {min(delays):.1f}ms, Max: {max(delays):.1f}ms")

            # All items should have appeared.
            assert len(delays) == 5

            # Loose upper bound: all delays should be under 500ms (10x
            # configured max, accounting for scheduling jitter and poll
            # interval).
            assert all(d < 500 for d in delays), (
                f"Delays exceeded 500ms: {[f'{d:.1f}' for d in delays]}"
            )
        finally:
            extenddb_settings_set("index_propagation_delay_ms", original_delay)


def wait_for_gsi_active(client, table_name: str, index_name: str, timeout: float = 30.0) -> None:
    """Poll DescribeTable until the named GSI reaches ACTIVE status."""
    interval = 0.02 if os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip() else 0.2
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.describe_table(TableName=table_name)
        gsis = resp["Table"].get("GlobalSecondaryIndexes", [])
        for gsi in gsis:
            if gsi["IndexName"] == index_name and gsi["IndexStatus"] == "ACTIVE":
                return
        time.sleep(interval)
    raise TimeoutError(
        f"GSI '{index_name}' on '{table_name}' did not become ACTIVE within {timeout}s"
    )


class TestGsiAddToExistingTable:
    """Tests for adding a GSI to an existing table via UpdateTable.

    Covers the full lifecycle: CREATING initial state with async transition to
    ACTIVE, backfill of pre-existing items, and capture of writes that arrive
    after UpdateTable returns.
    """

    @pytest.fixture()
    def base_table(self, dynamodb_client, unique_table_name):
        """Empty base table with a single hash key."""
        name = unique_table_name
        dynamodb_client.create_table(
            TableName=name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
            ],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(dynamodb_client, name)
        yield name
        try:
            dynamodb_client.delete_table(TableName=name)
        except Exception:
            pass
        else:
            wait_for_deleted(dynamodb_client, name)

    def test_update_table_gsi_lifecycle(self, dynamodb_client, base_table):
        """UpdateTable response shows CREATING; GSI transitions to ACTIVE on its own."""
        resp = dynamodb_client.update_table(
            TableName=base_table,
            AttributeDefinitions=[
                {"AttributeName": "gsi_pk", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexUpdates=[{
                "Create": {
                    "IndexName": "new-gsi",
                    "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            }],
        )
        gsis = resp["TableDescription"].get("GlobalSecondaryIndexes", [])
        statuses = {g["IndexName"]: g["IndexStatus"] for g in gsis}
        # SQL backends create GSIs synchronously so they immediately go into ACTIVE. Cassandra
        # creates GSIs async, so GSIs are probably in CREATING immediately after table update.
        assert statuses.get("new-gsi") in ("CREATING", "ACTIVE"), (
            f"Expected CREATING or ACTIVE, got {statuses.get('new-gsi')!r}"
        )
        # Raises TimeoutError if the transition never arrives.
        wait_for_gsi_active(dynamodb_client, base_table, "new-gsi")

    def test_update_table_gsi_backfills_existing_items(self, dynamodb_client, base_table):
        """Items written before UpdateTable are visible through the GSI after it goes ACTIVE."""
        gsi_pk_value = f"backfill-{uuid.uuid4().hex[:8]}"

        # Write items before the GSI exists.
        for i in range(5):
            dynamodb_client.put_item(
                TableName=base_table,
                Item={
                    "pk": {"S": f"item-{i}"},
                    "gsi_pk": {"S": gsi_pk_value},
                },
            )

        dynamodb_client.update_table(
            TableName=base_table,
            AttributeDefinitions=[
                {"AttributeName": "gsi_pk", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexUpdates=[{
                "Create": {
                    "IndexName": "backfill-gsi",
                    "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            }],
        )
        wait_for_gsi_active(dynamodb_client, base_table, "backfill-gsi")

        resp = dynamodb_client.query(
            TableName=base_table,
            IndexName="backfill-gsi",
            KeyConditionExpression="gsi_pk = :v",
            ExpressionAttributeValues={":v": {"S": gsi_pk_value}},
        )
        assert resp["Count"] == 5, (
            f"Expected 5 backfilled items, got {resp['Count']}"
        )

    def test_update_table_gsi_captures_writes_after_creation(self, dynamodb_client, base_table):
        """Items written after UpdateTable returns are visible through the GSI once ACTIVE."""
        gsi_pk_value = f"post-write-{uuid.uuid4().hex[:8]}"

        dynamodb_client.update_table(
            TableName=base_table,
            AttributeDefinitions=[
                {"AttributeName": "gsi_pk", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexUpdates=[{
                "Create": {
                    "IndexName": "post-write-gsi",
                    "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            }],
        )

        # Write items after UpdateTable returns (GSI is CREATING).
        for i in range(3):
            dynamodb_client.put_item(
                TableName=base_table,
                Item={
                    "pk": {"S": f"post-{i}"},
                    "gsi_pk": {"S": gsi_pk_value},
                },
            )

        wait_for_gsi_active(dynamodb_client, base_table, "post-write-gsi")

        # Poll until all 3 items are visible (GSI is eventually consistent).
        def query_all():
            return dynamodb_client.query(
                TableName=base_table,
                IndexName="post-write-gsi",
                KeyConditionExpression="gsi_pk = :v",
                ExpressionAttributeValues={":v": {"S": gsi_pk_value}},
            )["Items"]

        items = wait_for_gsi_items(query_all, expected=3)
        assert len(items) == 3, f"Expected 3 items, got {len(items)}"
