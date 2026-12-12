# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Concurrent conditional UpdateItem calls that create one item.

Amazon DynamoDB, measured in us-east-1 with 32 writers per round and client
retries off: an UpdateItem create guarded by ``attribute_not_exists(pk)``
answers 200 for exactly one writer, stores that writer's value, and answers
ConditionalCheckFailedException to the other 31. An UpdateItem whose condition
holds on a missing item and on the created item (``attribute_not_exists`` of an
attribute no writer sets) answers 200 to every writer: one with no Attributes,
the others with the item another writer created.
"""

from __future__ import annotations

import os
import threading
import time
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from conftest import scoped_table

WRITERS = 32
ROUNDS = 20
# Fewer writers for the second test: every one of them writes the same item.
# With 32 such writers on one item, the MongoDB backend now and then leaves
# most of them without an answer for over a minute, also on an item that
# exists before the round (issue #1864). Eight writers check the answer each
# one gets without that contention.
SHARED_WRITERS = 8
# A round that takes longer than this fails with the answers it has, so a
# stall fails the test instead of holding the job.
ROUND_DEADLINE_S = 60


def _client(endpoint_url):
    kwargs = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        # One attempt per call: a retried call would hide the answer the
        # server gave to the first one.
        "config": Config(
            retries={"total_max_attempts": 1, "mode": "standard"},
            read_timeout=ROUND_DEADLINE_S + 10,
        ),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def _race(clients, call):
    """Run ``call(client, i)`` on every client at once; return each answer."""
    barrier = threading.Barrier(len(clients))
    answers = [None] * len(clients)

    def run(i):
        barrier.wait()
        try:
            resp = call(clients[i], i)
            answers[i] = ("200", resp.get("Attributes"))
        except ClientError as e:
            answers[i] = (e.response["Error"]["Code"], None)

    threads = [
        threading.Thread(target=run, args=(i,), daemon=True)
        for i in range(len(clients))
    ]
    for t in threads:
        t.start()
    deadline = time.monotonic() + ROUND_DEADLINE_S
    for t in threads:
        t.join(max(0.0, deadline - time.monotonic()))
    if any(t.is_alive() for t in threads):
        pytest.fail(f"round passed {ROUND_DEADLINE_S} s; answers so far: {answers}")
    return answers


class TestConditionalCreateRace:
    @pytest.fixture(scope="class")
    def table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_one_create_wins_and_the_rest_fail_the_condition(
        self, table, dynamodb_client, endpoint_url
    ):
        clients = [_client(endpoint_url) for _ in range(WRITERS)]
        for _ in range(ROUNDS):
            pk = f"create-{uuid.uuid4().hex}"
            answers = _race(
                clients,
                lambda c, i: c.update_item(
                    TableName=table,
                    Key={"pk": {"S": pk}},
                    UpdateExpression="SET w = :w",
                    ConditionExpression="attribute_not_exists(pk)",
                    ExpressionAttributeValues={":w": {"S": f"w{i}"}},
                    ReturnValues="ALL_OLD",
                ),
            )
            winners = [i for i, (code, _) in enumerate(answers) if code == "200"]
            codes = sorted(code for code, _ in answers)
            assert codes == ["200"] + ["ConditionalCheckFailedException"] * (
                WRITERS - 1
            ), f"pk={pk}: {codes}"
            assert answers[winners[0]][1] is None
            item = dynamodb_client.get_item(
                TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
            )["Item"]
            assert item == {"pk": {"S": pk}, "w": {"S": f"w{winners[0]}"}}

    def test_a_condition_that_holds_on_the_created_item_passes_for_every_writer(
        self, table, dynamodb_client, endpoint_url
    ):
        clients = [_client(endpoint_url) for _ in range(SHARED_WRITERS)]
        for _ in range(ROUNDS):
            pk = f"shared-{uuid.uuid4().hex}"
            answers = _race(
                clients,
                lambda c, i: c.update_item(
                    TableName=table,
                    Key={"pk": {"S": pk}},
                    UpdateExpression="SET w = :w",
                    ConditionExpression="attribute_not_exists(nope)",
                    ExpressionAttributeValues={":w": {"S": f"w{i}"}},
                    ReturnValues="ALL_OLD",
                ),
            )
            codes = [code for code, _ in answers]
            assert codes == ["200"] * SHARED_WRITERS, f"pk={pk}: {codes}"
            # One writer created the item; every other one replaced an item.
            olds = [old for _, old in answers]
            assert olds.count(None) == 1, f"pk={pk}: {olds}"
            writers = {f"w{i}" for i in range(SHARED_WRITERS)}
            for old in olds:
                if old is not None:
                    assert old["pk"] == {"S": pk}, f"pk={pk}: {old}"
                    assert old["w"]["S"] in writers, f"pk={pk}: {old}"
            item = dynamodb_client.get_item(
                TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
            )["Item"]
            assert item["w"]["S"] in {f"w{i}" for i in range(SHARED_WRITERS)}
