# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Tests for TTL (Time To Live) subsystem (F-2, Phase 23).

Covers UpdateTimeToLive, DescribeTimeToLive, and item expiry deletion.
TTL + streams interaction is not yet covered (see debt section in
discussions/2026-04-19-P23-01-interactive-review.md).
"""

from __future__ import annotations

import os
import time
import uuid

import boto3
import pytest
from botocore.exceptions import ClientError

from conftest import configured_backend, _is_real_dynamodb, wait_for_active, wait_for_deleted


@pytest.fixture()
def ttl_table(dynamodb_client, unique_table_name):
    """Create a PAY_PER_REQUEST table for TTL tests."""
    dynamodb_client.create_table(
        TableName=unique_table_name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    wait_for_active(dynamodb_client, unique_table_name)
    yield unique_table_name
    try:
        dynamodb_client.delete_table(TableName=unique_table_name)
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
    else:
        wait_for_deleted(dynamodb_client, unique_table_name)


def wait_until_not_enabling(client, table_name: str, timeout: float = 120.0) -> None:
    """Poll DescribeTimeToLive while the status is ENABLING. Cassandra and
    PostgreSQL report it until the backfill lands and refuse a second
    UpdateTimeToLive until then; on a loaded server that outlasts a fixed wait."""
    deadline = time.monotonic() + timeout
    while (
        client.describe_time_to_live(TableName=table_name)["TimeToLiveDescription"][
            "TimeToLiveStatus"
        ]
        == "ENABLING"
    ):
        assert time.monotonic() < deadline, f"TTL still ENABLING after {timeout} s"
        time.sleep(0.5)


class TestUpdateTimeToLive:
    """UpdateTimeToLive operation tests."""

    def test_enable_ttl(self, dynamodb_client, ttl_table):
        resp = dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": True,
                "AttributeName": "expiry",
            },
        )
        spec = resp["TimeToLiveSpecification"]
        assert spec["Enabled"] is True
        assert spec["AttributeName"] == "expiry"

    def test_disable_ttl(self, dynamodb_client, ttl_table):
        # Enable first.
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": True,
                "AttributeName": "expiry",
            },
        )
        # DynamoDB rate-limits TTL modifications; wait before disabling.
        time.sleep(6)
        wait_until_not_enabling(dynamodb_client, ttl_table)
        # Disable.
        resp = dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": False,
                "AttributeName": "expiry",
            },
        )
        spec = resp["TimeToLiveSpecification"]
        assert spec["Enabled"] is False

    def test_enable_ttl_nonexistent_table(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_time_to_live(
                TableName="nonexistent-table-xyz-999",
                TimeToLiveSpecification={
                    "Enabled": True,
                    "AttributeName": "expiry",
                },
            )
        assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"

    def test_enable_ttl_with_a_gsi_is_applied_or_refused_as_a_client_error(
        self, dynamodb_client, unique_table_name
    ):
        """A table with a GSI: TTL is enabled on DynamoDB, PostgreSQL, SQLite,
        and MongoDB. On Cassandra it is enabled when the GSI is synchronous
        and refused with ValidationException naming the index when the GSI
        propagates asynchronously, which depends on the server's
        index_propagation_delay_ms; either way never a 5xx, which SDKs retry.
        The Cassandra refusal itself is pinned by the storage-level test
        test_ttl_on_a_table_with_an_async_gsi_is_refused_as_a_validation_error.
        """
        backend = None if _is_real_dynamodb() else configured_backend()
        may_refuse = backend == "cassandra" or (backend is None and not _is_real_dynamodb())
        print(f"backend under test: {backend or 'unknown'}; refusal allowed: {may_refuse}")
        dynamodb_client.create_table(
            TableName=unique_table_name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"},
            ],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "by_gpk",
                    "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        try:
            wait_for_active(dynamodb_client, unique_table_name)
            try:
                resp = dynamodb_client.update_time_to_live(
                    TableName=unique_table_name,
                    TimeToLiveSpecification={"Enabled": True, "AttributeName": "expiry"},
                )
            except ClientError as e:
                assert may_refuse, (backend, e.response)
                meta = e.response["ResponseMetadata"]
                assert e.response["Error"]["Code"] == "ValidationException", e.response
                assert meta["HTTPStatusCode"] == 400, meta
                assert meta.get("RetryAttempts", 0) == 0, meta
                msg = e.response["Error"]["Message"]
                assert "by_gpk" in msg and "asynchronously propagated" in msg, msg
                desc = dynamodb_client.describe_time_to_live(TableName=unique_table_name)
                assert desc["TimeToLiveDescription"]["TimeToLiveStatus"] == "DISABLED", desc
                print(f"TTL with an async GSI refused: {msg}")
            else:
                assert resp["TimeToLiveSpecification"] == {
                    "Enabled": True,
                    "AttributeName": "expiry",
                }
                desc = dynamodb_client.describe_time_to_live(TableName=unique_table_name)
                assert desc["TimeToLiveDescription"]["TimeToLiveStatus"] in (
                    "ENABLED",
                    "ENABLING",
                ), desc
                print("TTL with a GSI enabled")
        finally:
            try:
                dynamodb_client.delete_table(TableName=unique_table_name)
                wait_for_deleted(dynamodb_client, unique_table_name)
            except ClientError:
                pass


OTHER_ATTRIBUTE = (
    "TimeToLive is active on a different AttributeName: current AttributeName is ttl"
)


class TestUpdateTimeToLiveOnAnotherAttribute:
    """With TTL ENABLED on ``ttl``, an UpdateTimeToLive that names another
    attribute is refused in the enable and in the disable form, the message
    carries the stored name, and the comparison is case-sensitive (measured
    on DynamoDB 2026-11-21 in us-east-1).

    The rows with ``settle`` False send the request right after the enable,
    without waiting for ENABLING to end. PostgreSQL and Cassandra report
    ENABLING there until the backfill of the empty table lands, so the row
    checks the answer they give while they report ENABLING. SQLite and MongoDB
    report ENABLED at once. DynamoDB gave both rows the answers in the table
    when they were sent on 13 Dec 2026 in us-east-1, twice each on new tables.
    """

    @pytest.mark.parametrize(
        "enabled, attribute, message, settle",
        [
            (True, "expires", OTHER_ATTRIBUTE, True),
            (False, "other", OTHER_ATTRIBUTE, True),
            (True, "TTL", OTHER_ATTRIBUTE, True),
            (False, "TTL", OTHER_ATTRIBUTE, True),
            (True, "ttl", "TimeToLive is already enabled", True),
            (True, "expires", OTHER_ATTRIBUTE, False),
            (True, "ttl", "TimeToLive is already enabled", False),
        ],
    )
    def test_update_while_enabled_on_ttl_is_refused(
        self, dynamodb_client, ttl_table, enabled, attribute, message, settle
    ):
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"},
        )
        if settle:
            wait_until_not_enabling(dynamodb_client, ttl_table)
        row = f"Enabled={enabled} AttributeName={attribute!r} settle={settle}"
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_time_to_live(
                TableName=ttl_table,
                TimeToLiveSpecification={"Enabled": enabled, "AttributeName": attribute},
            )
        response = exc.value.response
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 400, (row, response)
        assert response["Error"]["Code"] == "ValidationException", (row, response)
        assert response["Error"]["Message"] == message, (row, response)
        desc = dynamodb_client.describe_time_to_live(TableName=ttl_table)
        description = desc["TimeToLiveDescription"]
        assert description["AttributeName"] == "ttl", (row, desc)
        expected = ("ENABLED",) if settle else ("ENABLED", "ENABLING")
        assert description["TimeToLiveStatus"] in expected, (row, desc)


class TestDescribeTimeToLive:
    """DescribeTimeToLive operation tests."""

    def test_describe_ttl_disabled(self, dynamodb_client, ttl_table):
        resp = dynamodb_client.describe_time_to_live(TableName=ttl_table)
        desc = resp["TimeToLiveDescription"]
        assert desc["TimeToLiveStatus"] == "DISABLED"

    def test_describe_ttl_enabled(self, dynamodb_client, ttl_table):
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": True,
                "AttributeName": "expiry",
            },
        )
        resp = dynamodb_client.describe_time_to_live(TableName=ttl_table)
        desc = resp["TimeToLiveDescription"]
        assert desc["TimeToLiveStatus"] in ("ENABLED", "ENABLING")
        assert desc.get("AttributeName") == "expiry"

    def test_describe_ttl_nonexistent_table(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.describe_time_to_live(
                TableName="nonexistent-table-xyz-999"
            )
        assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"
class TestTtlExpiry:
    """TTL item expiry tests.

    These tests insert items with TTL attributes set to the past and
    verify the TTL worker deletes them. The extenddb TTL worker runs every
    60 seconds, so we wait up to 90 seconds for deletion.
    """

    @pytest.mark.slow
    def test_expired_item_deleted(self, dynamodb_client, ttl_table):
        """Item with TTL in the past is eventually deleted."""
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": True,
                "AttributeName": "expiry",
            },
        )
        # Insert item with expiry in the past.
        past_epoch = int(time.time()) - 3600
        dynamodb_client.put_item(
            TableName=ttl_table,
            Item={
                "pk": {"S": "ttl-test-1"},
                "expiry": {"N": str(past_epoch)},
                "data": {"S": "should-be-deleted"},
            },
        )
        # Wait for TTL worker to delete it (worker runs every 60s).
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            resp = dynamodb_client.get_item(
                TableName=ttl_table, Key={"pk": {"S": "ttl-test-1"}}
            )
            if "Item" not in resp:
                return  # Success — item was deleted.
            time.sleep(5)
        pytest.fail("TTL worker did not delete expired item within 90 seconds")

    @pytest.mark.slow
    def test_non_expired_item_not_deleted(self, dynamodb_client, ttl_table):
        """Item with TTL in the future is NOT deleted.

        Best-effort negative test: we verify the item still exists after a
        short wait. This does not guarantee the TTL worker ran and chose to
        skip the item — only that the item was not deleted within the window.
        """
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": True,
                "AttributeName": "expiry",
            },
        )
        future_epoch = int(time.time()) + 86400  # 24 hours from now
        dynamodb_client.put_item(
            TableName=ttl_table,
            Item={
                "pk": {"S": "ttl-future"},
                "expiry": {"N": str(future_epoch)},
            },
        )
        # Wait a bit and verify item still exists.
        time.sleep(5)
        resp = dynamodb_client.get_item(
            TableName=ttl_table, Key={"pk": {"S": "ttl-future"}}
        )
        assert "Item" in resp

    def test_item_without_ttl_attribute_not_deleted(self, dynamodb_client, ttl_table):
        """Item missing the TTL attribute is not deleted."""
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={
                "Enabled": True,
                "AttributeName": "expiry",
            },
        )
        dynamodb_client.put_item(
            TableName=ttl_table,
            Item={
                "pk": {"S": "no-ttl-attr"},
                "data": {"S": "should-persist"},
            },
        )
        time.sleep(5)
        resp = dynamodb_client.get_item(
            TableName=ttl_table, Key={"pk": {"S": "no-ttl-attr"}}
        )
        assert "Item" in resp
        assert resp["Item"]["data"]["S"] == "should-persist"

    @pytest.mark.slow
    def test_expired_item_reached_by_fractional_add_is_deleted(
        self, dynamodb_client, ttl_table
    ):
        """An expiry time reached by adding fractions is an integer epoch.

        DynamoDB stores 1699999999.5 + 0.5 as 1700000000 (measured
        2026-12-10), so an item whose past expiry time was written that way
        expires like one written as an integer.
        """
        if configured_backend() == "postgres":
            pytest.skip(
                "PostgreSQL answers InternalServerError to a PutItem of a TTL "
                "value with a fraction once the TTL index exists (#1948)"
            )
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "expiry"},
        )
        past_epoch = int(time.time()) - 3600
        key = {"pk": {"S": "ttl-fractional-add"}}
        dynamodb_client.put_item(
            TableName=ttl_table,
            Item={**key, "expiry": {"N": f"{past_epoch - 1}.5"}},
        )
        resp = dynamodb_client.update_item(
            TableName=ttl_table,
            Key=key,
            UpdateExpression="ADD expiry :half",
            ExpressionAttributeValues={":half": {"N": "0.5"}},
            ReturnValues="ALL_NEW",
        )
        assert resp["Attributes"]["expiry"] == {"N": str(past_epoch)}
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if "Item" not in dynamodb_client.get_item(TableName=ttl_table, Key=key):
                return
            time.sleep(5)
        pytest.fail("TTL worker did not delete the item within 90 seconds")

    @pytest.mark.slow
    @pytest.mark.parametrize(
        "ahead", ["1000000000.5", "10000000000", "-1700000000"]
    )
    def test_expired_item_behind_values_that_sort_ahead_is_deleted(
        self, dynamodb_client, ttl_table, ahead
    ):
        """An expired item is deleted whatever the other items hold.

        Each of 250 items holds a TTL value whose text sorts ahead of the
        expired one and which is not an expiry time: a fraction more than
        five years past, an 11-digit future epoch, or a negative number.
        DynamoDB deletes the expired item and keeps the 250 (measured
        2026-12-12, two tables, each holding all three kinds), 28 to 30
        minutes after TTL is enabled, which is past this test's window.
        """
        if _is_real_dynamodb():
            pytest.skip(
                "DynamoDB deletes the item 28 to 30 minutes after TTL is "
                "enabled (measured 2026-12-12), past the 90-second window"
            )
        if configured_backend() == "postgres" and "." in ahead:
            pytest.skip(
                "PostgreSQL answers InternalServerError to a PutItem of a TTL "
                "value with a fraction once the TTL index exists (#1948)"
            )
        if configured_backend() == "sqlite" and "." in ahead:
            pytest.skip(
                "SQLite expires 1000000000.5, an epoch more than five years "
                "past, which DynamoDB keeps (#1914)"
            )
        dynamodb_client.update_time_to_live(
            TableName=ttl_table,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "expiry"},
        )
        wait_until_not_enabling(dynamodb_client, ttl_table)
        for start in range(0, 250, 25):
            resp = dynamodb_client.batch_write_item(
                RequestItems={
                    ttl_table: [
                        {
                            "PutRequest": {
                                "Item": {
                                    "pk": {"S": f"ahead-{i:03}"},
                                    "expiry": {"N": ahead},
                                }
                            }
                        }
                        for i in range(start, start + 25)
                    ]
                }
            )
            assert not resp.get("UnprocessedItems")
        key = {"pk": {"S": "expired"}}
        dynamodb_client.put_item(
            TableName=ttl_table,
            Item={**key, "expiry": {"N": str(int(time.time()) - 3600)}},
        )
        deadline = time.monotonic() + 90
        while "Item" in dynamodb_client.get_item(TableName=ttl_table, Key=key):
            if time.monotonic() >= deadline:
                pytest.fail("TTL worker did not delete the item within 90 seconds")
            time.sleep(5)
        resp = dynamodb_client.get_item(
            TableName=ttl_table, Key={"pk": {"S": "ahead-000"}}
        )
        assert resp["Item"]["expiry"] == {"N": ahead}

    @pytest.mark.slow
    # EXTENDDB_TEST_ENDPOINT is required — devtools/run-tests validates this.
    def test_ttl_expiry_generates_stream_record(self, dynamodb_client):
        """TTL item expiry generates a stream delete event (P24 item 13).

        Creates a table with streams enabled and TTL, inserts an expired item,
        waits for the TTL worker to delete it, then verifies a REMOVE event
        appears in the stream with the correct userIdentity.
        """
        endpoint_url = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
        kwargs: dict = dict(
            service_name="dynamodbstreams",
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
            endpoint_url=endpoint_url,
        )
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
        streams_client = boto3.client(**kwargs)
        table_name = f"extenddb-ttl-stream-{uuid.uuid4().hex[:8]}"
        try:
            dynamodb_client.create_table(
                TableName=table_name,
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                ],
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                ],
                BillingMode="PAY_PER_REQUEST",
                StreamSpecification={
                    "StreamEnabled": True,
                    "StreamViewType": "NEW_AND_OLD_IMAGES",
                },
            )
            wait_for_active(dynamodb_client, table_name)

            # Enable TTL.
            dynamodb_client.update_time_to_live(
                TableName=table_name,
                TimeToLiveSpecification={
                    "Enabled": True,
                    "AttributeName": "expiry",
                },
            )

            # Insert item with expiry in the past.
            past_epoch = int(time.time()) - 3600
            dynamodb_client.put_item(
                TableName=table_name,
                Item={
                    "pk": {"S": "ttl-stream-test"},
                    "expiry": {"N": str(past_epoch)},
                    "data": {"S": "will-expire"},
                },
            )

            # Wait for TTL worker to delete the item.
            deadline = time.monotonic() + 90
            deleted = False
            while time.monotonic() < deadline:
                resp = dynamodb_client.get_item(
                    TableName=table_name, Key={"pk": {"S": "ttl-stream-test"}}
                )
                if "Item" not in resp:
                    deleted = True
                    break
                time.sleep(5)

            if not deleted:
                pytest.fail("TTL worker did not delete expired item within 90 seconds")

            # Now check the stream for a REMOVE event.
            desc = dynamodb_client.describe_table(TableName=table_name)
            stream_arn = desc["Table"].get("LatestStreamArn")
            assert stream_arn, "Table should have a stream ARN"

            # Get stream description and shards.
            stream_desc = streams_client.describe_stream(
                StreamArn=stream_arn
            )
            shards = stream_desc["StreamDescription"]["Shards"]
            assert len(shards) > 0, "Stream should have at least one shard"

            # Read all records from all shards looking for a REMOVE event.
            ttl_remove_record = None
            for shard in shards:
                shard_id = shard["ShardId"]
                iter_resp = streams_client.get_shard_iterator(
                    StreamArn=stream_arn,
                    ShardId=shard_id,
                    ShardIteratorType="TRIM_HORIZON",
                )
                shard_iter = iter_resp["ShardIterator"]

                # Read up to 3 pages of records.
                for _ in range(3):
                    if not shard_iter:
                        break
                    records_resp = streams_client.get_records(
                        ShardIterator=shard_iter, Limit=100
                    )
                    for record in records_resp.get("Records", []):
                        if record["eventName"] == "REMOVE":
                            keys = record["dynamodb"].get("Keys", {})
                            if keys.get("pk", {}).get("S") == "ttl-stream-test":
                                ttl_remove_record = record
                                break
                    if ttl_remove_record:
                        break
                    shard_iter = records_resp.get("NextShardIterator")
                if ttl_remove_record:
                    break

            assert ttl_remove_record is not None, (
                "Expected a REMOVE stream record for TTL-expired item 'ttl-stream-test'"
            )

            # F-15: Verify userIdentity on TTL-originated stream records.
            identity = ttl_remove_record.get("userIdentity")
            assert identity is not None, (
                "TTL REMOVE stream record must include userIdentity"
            )
            assert identity.get("Type") == "Service", (
                f"userIdentity.Type should be 'Service', got {identity.get('Type')!r}"
            )
            assert identity.get("PrincipalId") == "dynamodb.amazonaws.com", (
                f"userIdentity.PrincipalId should be 'dynamodb.amazonaws.com', "
                f"got {identity.get('PrincipalId')!r}"
            )

            # Verify OldImage is present (NEW_AND_OLD_IMAGES view type).
            old_image = ttl_remove_record["dynamodb"].get("OldImage")
            assert old_image is not None, (
                "TTL REMOVE record should include OldImage with NEW_AND_OLD_IMAGES"
            )
            assert old_image.get("pk", {}).get("S") == "ttl-stream-test"
        finally:
            try:
                dynamodb_client.delete_table(TableName=table_name)
                wait_for_deleted(dynamodb_client, table_name)
            except Exception:
                pass
