# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The later of a single-item write and a TransactWriteItems write wins (#1832).

Each round sends one write of a fresh key, then a second write of the same
key as soon as the first answers, then a ConsistentRead GetItem. Every write
must answer 200 and the read must return what the second write left. On a
table with TTL enabled and on one without, DynamoDB did so in every round of
200, twice per table, for each pair below in both orders (measured
2026-12-10 in us-east-1).

On the Cassandra backend with TTL enabled, a single-item write stamped its
batch with the ExtendDB host's clock and a transaction stamped its cells with
the coordinator's Paxos ballot. With the ExtendDB server's clock 50 ms ahead
of the Cassandra node's, a TransactWriteItems Put, Update or Delete sent right
after a PutItem or UpdateItem answered 200 and the read returned the earlier
item in 100 of 100 rounds; with it 50 ms behind, a PutItem or UpdateItem sent
right after a transaction did. With the server's clock more than 1 s ahead,
a TransactWriteItems Put or Update right after a DeleteItem was lost too.
Where the server and the node read one clock, as in CI, these cases pass on
that code too: the pairs, DeleteItem then PutItem or UpdateItem among them,
then check that every backend answers as the service does.
"""

from __future__ import annotations

import os
import time
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig

from conftest import wait_for_active, wait_for_deleted

ROUNDS = 100
TABLE_PREFIX = "extenddb-write-order-"


def _client():
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": BotoConfig(retries={"max_attempts": 1, "mode": "standard"}),
    }
    if endpoint:
        kwargs["endpoint_url"] = endpoint
        if endpoint.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module", params=[True, False], ids=["ttl", "no-ttl"])
def table(request):
    client = _client()
    name = f"{TABLE_PREFIX}{uuid.uuid4().hex[:12]}"
    client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        wait_for_active(client, name)
        if request.param:
            client.update_time_to_live(
                TableName=name,
                TimeToLiveSpecification={"Enabled": True, "AttributeName": "expires_at"},
            )
            deadline = time.monotonic() + 120
            while (
                client.describe_time_to_live(TableName=name)["TimeToLiveDescription"][
                    "TimeToLiveStatus"
                ]
                != "ENABLED"
            ):
                assert time.monotonic() < deadline, "TTL not ENABLED after 120 s"
                time.sleep(0.5)
        yield client, name
    finally:
        client.delete_table(TableName=name)
        wait_for_deleted(client, name)


def _item(pk: str, v: str) -> dict:
    # An expiry a day out, so a TTL table queues the item and does not expire it.
    expires = str(int(time.time()) + 86_400)
    return {"pk": {"S": pk}, "v": {"S": v}, "expires_at": {"N": expires}}


def _write(client, table: str, kind: str, pk: str, v: str) -> None:
    key = {"pk": {"S": pk}}
    update = {
        "UpdateExpression": "SET v = :v",
        "ExpressionAttributeValues": {":v": {"S": v}},
    }
    if kind == "put":
        client.put_item(TableName=table, Item=_item(pk, v))
    elif kind == "update":
        client.update_item(TableName=table, Key=key, **update)
    elif kind == "delete":
        client.delete_item(TableName=table, Key=key)
    elif kind == "transact-put":
        client.transact_write_items(
            TransactItems=[{"Put": {"TableName": table, "Item": _item(pk, v)}}]
        )
    elif kind == "transact-update":
        client.transact_write_items(
            TransactItems=[{"Update": {"TableName": table, "Key": key, **update}}]
        )
    elif kind == "transact-delete":
        client.transact_write_items(TransactItems=[{"Delete": {"TableName": table, "Key": key}}])
    else:
        raise AssertionError(kind)


PAIRS = [
    ("put", "transact-put"),
    ("transact-put", "put"),
    ("update", "transact-update"),
    ("transact-update", "update"),
    ("put", "transact-delete"),
    ("transact-put", "delete"),
    ("delete", "transact-put"),
    ("delete", "transact-update"),
    ("transact-delete", "put"),
    ("delete", "put"),
    ("delete", "update"),
]


@pytest.mark.parametrize("first,second", PAIRS, ids=[f"{a}-then-{b}" for a, b in PAIRS])
def test_the_second_write_is_the_one_a_read_returns(table, first, second):
    client, name = table
    wrong = []
    for round_ in range(ROUNDS):
        pk = f"{first}-{second}-{round_}-{uuid.uuid4().hex[:8]}"
        _write(client, name, "put", pk, "seed")
        _write(client, name, first, pk, "first")
        _write(client, name, second, pk, "second")
        got = client.get_item(TableName=name, Key={"pk": {"S": pk}}, ConsistentRead=True)
        value = got.get("Item", {}).get("v", {}).get("S")
        expected = None if second.endswith("delete") else "second"
        if value != expected:
            wrong.append((round_, value))
    assert not wrong, (
        f"{len(wrong)} of {ROUNDS} rounds read the wrong item after {first} then "
        f"{second}; first five (round, v): {wrong[:5]}"
    )
