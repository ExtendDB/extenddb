# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Two concurrent UpdateTimeToLive enables on a table with TTL off.

The state afterwards names one attribute, so only one of the two requests may
be told that its attribute is enabled.
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from conftest import wait_for_active, wait_for_deleted

ROUNDS = 30
NAMES = ("ttl", "expires")


def _status(client, table):
    return client.describe_time_to_live(TableName=table)["TimeToLiveDescription"]


def _wait_until(client, table, predicate):
    for _ in range(200):
        d = _status(client, table)
        if predicate(d["TimeToLiveStatus"]):
            return d
        time.sleep(0.1)
    raise AssertionError("TTL status did not settle")


@pytest.fixture()
def table(dynamodb_client):
    name = f"ttl-race-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    wait_for_active(dynamodb_client, name)
    yield name
    try:
        dynamodb_client.delete_table(TableName=name)
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
    else:
        wait_for_deleted(dynamodb_client, name)


def _client(endpoint_url):
    kwargs = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": Config(retries={"max_attempts": 1, "mode": "standard"}),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def test_concurrent_enables_naming_different_attributes_do_not_both_succeed(
    dynamodb_client, endpoint_url, table
):
    # One client per thread, retries off, so a refused request is not replayed.
    clients = [_client(endpoint_url) for _ in NAMES]
    # Open each client's connection first, so the two enables start together.
    for c in clients:
        c.describe_time_to_live(TableName=table)
    barrier = threading.Barrier(len(NAMES))

    def enable(i):
        barrier.wait()
        try:
            clients[i].update_time_to_live(
                TableName=table,
                TimeToLiveSpecification={"Enabled": True, "AttributeName": NAMES[i]},
            )
            return 200
        except ClientError as e:
            return e.response["Error"]["Code"]

    both_ok = 0
    for _ in range(ROUNDS):
        barrier.reset()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(enable, range(2)))
        d = _wait_until(dynamodb_client, table, lambda s: s != "ENABLING")
        assert d["TimeToLiveStatus"] == "ENABLED", d
        if results == [200, 200]:
            both_ok += 1
        winners = [NAMES[i] for i, r in enumerate(results) if r == 200]
        assert winners, results
        assert d["AttributeName"] in winners, (results, d)
        dynamodb_client.update_time_to_live(
            TableName=table,
            TimeToLiveSpecification={
                "Enabled": False,
                "AttributeName": d["AttributeName"],
            },
        )
        _wait_until(dynamodb_client, table, lambda s: s == "DISABLED")
    assert both_ok == 0, f"both enables got 200 in {both_ok} of {ROUNDS} rounds"
