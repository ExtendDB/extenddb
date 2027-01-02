# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Stream records for writes that leave the item as it was.

Amazon DynamoDB writes no stream record for a write whose item after the
write equals the item before it, on every write path and every view type.
Numbers compare by value, so `1.0` over `1` is no change. A change in list
order or in an attribute's type is a change and records a MODIFY.
"""

from __future__ import annotations

import os
import time

import boto3
import botocore.config
import pytest

from helpers import unique_name, wait_for_active, wait_for_deleted

ONE = {"N": "1"}


@pytest.fixture(scope="module")
def streams_client(endpoint_url):
    """DynamoDB Streams client pointing at the extenddb endpoint."""
    kwargs: dict = {
        "service_name": "dynamodbstreams",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": botocore.config.Config(retries={"max_attempts": 0}),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            ca_cert = os.environ.get("EXTENDDB_CA_CERT", "")
            kwargs["verify"] = ca_cert if ca_cert else False
    return boto3.client(**kwargs)


def _events_by_key(streams_client, stream_arn: str) -> dict[str, list[str]]:
    """The event names of every record, grouped by partition key in shard order."""
    events: dict[str, list[str]] = {}
    desc = streams_client.describe_stream(StreamArn=stream_arn)
    for shard in desc["StreamDescription"]["Shards"]:
        iterator = streams_client.get_shard_iterator(
            StreamArn=stream_arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        for _ in range(10):
            resp = streams_client.get_records(ShardIterator=iterator)
            for record in resp["Records"]:
                key = record["dynamodb"]["Keys"]["pk"]["S"]
                events.setdefault(key, []).append(record["eventName"])
            iterator = resp.get("NextShardIterator")
            if not iterator or not resp["Records"]:
                break
    return events


def _events_of(streams_client, stream_arn: str, expected: dict[str, list[str]]) -> dict[str, list[str]]:
    """The events of each expected key, read again for up to 10 s while they differ.

    Once they match, they are read once more 5 s later, so a record that
    arrives late on another shard is not missed.
    """
    for _ in range(10):
        time.sleep(1)
        events = _events_by_key(streams_client, stream_arn)
        got = {key: events.get(key, []) for key in expected}
        if got == expected:
            time.sleep(5)
            events = _events_by_key(streams_client, stream_arn)
            return {key: events.get(key, []) for key in expected}
    return got


def _put(client, table: str, key: str, **attrs) -> None:
    client.put_item(TableName=table, Item={"pk": {"S": key}, **attrs})


def _update(client, table: str, key: str, expression: str | None = None, **kwargs) -> None:
    if expression:
        kwargs["UpdateExpression"] = expression
    client.update_item(TableName=table, Key={"pk": {"S": key}}, **kwargs)


def _writes(client, table: str) -> dict[str, list[str]]:
    """Seed each key, send its second write, and return the events each must record."""
    expected: dict[str, list[str]] = {}

    def row(key: str, seed: dict | None, write, events: list[str]) -> None:
        if seed is not None:
            _put(client, table, key, **seed)
        write(key)
        expected[key] = events

    unchanged = ["INSERT"]
    row("put", {"v": ONE}, lambda k: _put(client, table, k, v=ONE), unchanged)
    row("put-1.0", {"v": ONE}, lambda k: _put(client, table, k, v={"N": "1.0"}), unchanged)
    row("put-1E2", {"v": {"N": "100"}}, lambda k: _put(client, table, k, v={"N": "1E2"}), unchanged)
    row("put-0.10", {"v": {"N": "0.1"}}, lambda k: _put(client, table, k, v={"N": "0.10"}), unchanged)
    row("put-neg0", {"v": {"N": "0"}}, lambda k: _put(client, table, k, v={"N": "-0"}), unchanged)
    row(
        "put-ns",
        {"s": {"NS": ["1", "2"]}},
        lambda k: _put(client, table, k, s={"NS": ["2", "1.0"]}),
        unchanged,
    )
    row(
        "put-nested",
        {"m": {"M": {"x": {"L": [{"M": {"n": ONE}}]}}}},
        lambda k: _put(client, table, k, m={"M": {"x": {"L": [{"M": {"n": {"N": "1.0E0"}}}]}}}),
        unchanged,
    )
    row(
        "put-expected",
        {"v": ONE},
        lambda k: client.put_item(
            TableName=table, Item={"pk": {"S": k}, "v": ONE}, Expected={"v": {"Value": ONE}}
        ),
        unchanged,
    )
    row(
        "upd-attr-put",
        {"v": ONE},
        lambda k: _update(client, table, k, AttributeUpdates={"v": {"Action": "PUT", "Value": ONE}}),
        unchanged,
    )
    row(
        "upd-attr-add0",
        {"v": ONE},
        lambda k: _update(
            client, table, k, AttributeUpdates={"v": {"Action": "ADD", "Value": {"N": "0"}}}
        ),
        unchanged,
    )
    row(
        "put-ss",
        {"s": {"SS": ["a", "b"]}},
        lambda k: _put(client, table, k, s={"SS": ["b", "a"]}),
        unchanged,
    )
    row(
        "put-bs",
        {"s": {"BS": [b"a", b"b"]}},
        lambda k: _put(client, table, k, s={"BS": [b"b", b"a"]}),
        unchanged,
    )
    row(
        "put-map",
        {"m": {"M": {"a": ONE, "b": {"S": "x"}}}},
        lambda k: _put(client, table, k, m={"M": {"b": {"S": "x"}, "a": ONE}}),
        unchanged,
    )
    row(
        "put-cond",
        {"v": ONE},
        lambda k: client.put_item(
            TableName=table,
            Item={"pk": {"S": k}, "v": ONE},
            ConditionExpression="v = :v",
            ExpressionAttributeValues={":v": ONE},
        ),
        unchanged,
    )
    row(
        "upd-set",
        {"v": ONE},
        lambda k: _update(client, table, k, "SET v = :v", ExpressionAttributeValues={":v": ONE}),
        unchanged,
    )
    row("upd-self", {"v": ONE}, lambda k: _update(client, table, k, "SET v = v"), unchanged)
    row("upd-remove", {"v": ONE}, lambda k: _update(client, table, k, "REMOVE w"), unchanged)
    row(
        "upd-add0",
        {"v": ONE},
        lambda k: _update(client, table, k, "ADD v :z", ExpressionAttributeValues={":z": {"N": "0"}}),
        unchanged,
    )
    row(
        "upd-delete",
        {"s": {"SS": ["a", "b"]}},
        lambda k: _update(client, table, k, "DELETE s :x", ExpressionAttributeValues={":x": {"SS": ["c"]}}),
        unchanged,
    )
    row("upd-bare", {"v": ONE}, lambda k: _update(client, table, k), unchanged)
    row("upd-bare-new", None, lambda k: _update(client, table, k), ["INSERT"])
    row("upd-remove-new", None, lambda k: _update(client, table, k, "REMOVE w"), [])
    row(
        "batch",
        {"v": ONE},
        lambda k: client.batch_write_item(
            RequestItems={table: [{"PutRequest": {"Item": {"pk": {"S": k}, "v": ONE}}}]}
        ),
        unchanged,
    )
    row(
        "txn-put",
        {"v": ONE},
        lambda k: client.transact_write_items(
            TransactItems=[{"Put": {"TableName": table, "Item": {"pk": {"S": k}, "v": ONE}}}]
        ),
        unchanged,
    )
    row(
        "txn-upd",
        {"v": ONE},
        lambda k: client.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": table,
                        "Key": {"pk": {"S": k}},
                        "UpdateExpression": "SET v = :v",
                        "ExpressionAttributeValues": {":v": ONE},
                    }
                }
            ]
        ),
        unchanged,
    )
    row(
        "partiql",
        {"v": ONE},
        lambda k: client.execute_statement(Statement=f"UPDATE \"{table}\" SET v = 1 WHERE pk = '{k}'"),
        unchanged,
    )
    row(
        "partiql-txn",
        {"v": ONE},
        lambda k: client.execute_transaction(
            TransactStatements=[{"Statement": f"UPDATE \"{table}\" SET v = 1 WHERE pk = '{k}'"}]
        ),
        unchanged,
    )
    row(
        "partiql-1.0",
        {"v": ONE},
        lambda k: client.execute_statement(Statement=f"UPDATE \"{table}\" SET v = 1.0 WHERE pk = '{k}'"),
        unchanged,
    )
    row(
        "partiql-map",
        {"m": {"M": {"a": ONE}}},
        lambda k: client.execute_statement(
            Statement=f"UPDATE \"{table}\" SET m = {{'a': 1.0}} WHERE pk = '{k}'"
        ),
        unchanged,
    )
    row(
        "partiql-batch",
        {"v": ONE},
        lambda k: client.batch_execute_statement(
            Statements=[{"Statement": f"UPDATE \"{table}\" SET v = 1 WHERE pk = '{k}'"}]
        ),
        unchanged,
    )
    changed = ["INSERT", "MODIFY"]
    row(
        "put-list",
        {"l": {"L": [ONE, {"S": "x"}]}},
        lambda k: _put(client, table, k, l={"L": [{"S": "x"}, ONE]}),
        changed,
    )
    row("put-type", {"v": ONE}, lambda k: _put(client, table, k, v={"S": "1"}), changed)
    row("put-value", {"v": ONE}, lambda k: _put(client, table, k, v={"N": "2"}), changed)
    return expected


@pytest.mark.parametrize("view_type", ["NEW_AND_OLD_IMAGES", "NEW_IMAGE", "OLD_IMAGE", "KEYS_ONLY"])
def test_a_write_that_leaves_the_item_as_it_was_records_nothing(
    dynamodb_client, streams_client, view_type
):
    name = unique_name("unchanged")
    resp = dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": view_type},
    )
    try:
        stream_arn = resp["TableDescription"]["LatestStreamArn"]
        wait_for_active(dynamodb_client, name)
        expected = _writes(dynamodb_client, name)
        got = _events_of(streams_client, stream_arn, expected)
        assert got == expected
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


def test_a_transaction_records_only_the_item_it_changed(dynamodb_client, streams_client):
    name = unique_name("unchanged")
    resp = dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    try:
        stream_arn = resp["TableDescription"]["LatestStreamArn"]
        wait_for_active(dynamodb_client, name)
        for key in ("same", "changed"):
            _put(dynamodb_client, name, key, v=ONE)
        dynamodb_client.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": name, "Item": {"pk": {"S": "same"}, "v": ONE}}},
                {"Put": {"TableName": name, "Item": {"pk": {"S": "changed"}, "v": {"N": "2"}}}},
            ]
        )
        expected = {"same": ["INSERT"], "changed": ["INSERT", "MODIFY"]}
        assert _events_of(streams_client, stream_arn, expected) == expected
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)
