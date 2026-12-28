# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Conditional DeleteItem calls that race PutItem calls on the same keys.

Amazon DynamoDB, measured in us-east-1 on a table with a string hash key
``pk``: a DeleteItem with ``attribute_not_exists(pk) OR attribute_exists(d)``
answers 200 with the old item for a stored item that has ``d``, and 200 with no
Attributes for an absent item. A DeleteItem with ``attribute_not_exists(pk) OR
d = :a`` and ``ReturnValuesOnConditionCheckFailure`` ALL_OLD on an item whose
``d`` is ``b`` answers ConditionalCheckFailedException with that item in
``Item``, and the item stays.

ExecuteStatement answers the same way for a PartiQL DELETE with a condition
beyond the key: ``DELETE FROM "t" WHERE pk = ? AND d IS NOT MISSING`` answers
200 with no Items for a stored item that has ``d`` and deletes it, and 200 for
an absent item. ``DELETE FROM "t" WHERE pk = ? AND d = ?`` with ``a`` and
``ReturnValuesOnConditionCheckFailure`` ALL_OLD on an item whose ``d`` is ``b``
answers ConditionalCheckFailedException with that item in ``Item``, and the
item stays; on an absent item it answers 200.

A condition is evaluated on the item the delete sees, so a condition that
holds whether or not the item exists never fails while other clients put the
item, and a condition that fails reports an item it fails on.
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

PUTTERS = 6
DELETERS = 6
KEYS = 3
# How long the putters and deleters run.
RACE_S = 4
# A race that is still running this long after its start fails with the
# answers it has, so a stall fails the test instead of holding the job.
RACE_DEADLINE_S = 60

HOLDS = "attribute_not_exists(pk) OR attribute_exists(d)"
FAILS_ON_B = "attribute_not_exists(pk) OR d = :a"
APIS = ["DeleteItem", "PartiQL"]


def _delete_holds(api, table):
    """A delete of ``pk`` whose condition holds on every item that has ``d``
    and on an absent item."""
    if api == "PartiQL":
        statement = f'DELETE FROM "{table}" WHERE pk = ? AND d IS NOT MISSING'
        return lambda c, pk: c.execute_statement(
            Statement=statement, Parameters=[{"S": pk}]
        )
    return lambda c, pk: c.delete_item(
        TableName=table, Key={"pk": {"S": pk}}, ConditionExpression=HOLDS
    )


def _delete_fails_on_b(api, table):
    """A delete of ``pk`` whose condition fails on an item whose ``d`` is
    ``b``, and holds on one whose ``d`` is ``a`` and on an absent item."""
    if api == "PartiQL":
        statement = f'DELETE FROM "{table}" WHERE pk = ? AND d = ?'
        return lambda c, pk: c.execute_statement(
            Statement=statement,
            Parameters=[{"S": pk}, {"S": "a"}],
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    return lambda c, pk: c.delete_item(
        TableName=table,
        Key={"pk": {"S": pk}},
        ConditionExpression=FAILS_ON_B,
        ExpressionAttributeValues={":a": {"S": "a"}},
        ReturnValuesOnConditionCheckFailure="ALL_OLD",
    )


def _client(endpoint_url):
    kwargs = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        # One attempt per call: a retried call would hide the answer the
        # server gave to the first one.
        "config": Config(
            retries={"total_max_attempts": 1, "mode": "standard"},
            read_timeout=RACE_DEADLINE_S,
        ),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def _race(endpoint_url, put, delete):
    """Run PUTTERS threads calling ``put(client, n)`` and DELETERS threads
    calling ``delete(client, n)`` for RACE_S seconds, where ``n`` counts the
    calls of each thread. Return the answer of every delete as
    ``(code, error item)``.
    """
    clients = [_client(endpoint_url) for _ in range(PUTTERS + DELETERS)]
    barrier = threading.Barrier(len(clients))
    stop = threading.Event()
    answers: list[tuple[str, dict | None]] = []
    put_errors: list[str] = []
    lock = threading.Lock()

    def putter(client):
        barrier.wait()
        n = 0
        while not stop.is_set():
            try:
                put(client, n)
            except ClientError as e:
                with lock:
                    put_errors.append(e.response["Error"]["Code"])
            n += 1

    def deleter(client):
        barrier.wait()
        n = 0
        while not stop.is_set():
            try:
                delete(client, n)
                answer = ("200", None)
            except ClientError as e:
                answer = (e.response["Error"]["Code"], e.response.get("Item"))
            with lock:
                answers.append(answer)
            n += 1

    threads = [
        threading.Thread(target=putter, args=(c,), daemon=True)
        for c in clients[:PUTTERS]
    ] + [
        threading.Thread(target=deleter, args=(c,), daemon=True)
        for c in clients[PUTTERS:]
    ]
    for t in threads:
        t.start()
    start = time.monotonic()
    time.sleep(RACE_S)
    stop.set()
    deadline = start + RACE_DEADLINE_S
    for t in threads:
        t.join(max(0.0, deadline - time.monotonic()))
    if any(t.is_alive() for t in threads):
        pytest.fail(f"race passed {RACE_DEADLINE_S} s; {len(answers)} answers")
    assert put_errors == [], f"put errors: {sorted(set(put_errors))}"
    assert answers, "no delete answered"
    return answers


class TestConditionalDeleteRace:
    @pytest.fixture(scope="class")
    def table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            yield name

    def test_the_condition_is_evaluated_on_a_stored_and_an_absent_item(
        self, table, dynamodb_client
    ):
        pk = f"one-{uuid.uuid4().hex}"
        dynamodb_client.put_item(
            TableName=table, Item={"pk": {"S": pk}, "d": {"S": "a"}}
        )
        resp = dynamodb_client.delete_item(
            TableName=table,
            Key={"pk": {"S": pk}},
            ConditionExpression=HOLDS,
            ReturnValues="ALL_OLD",
        )
        assert resp["Attributes"] == {"pk": {"S": pk}, "d": {"S": "a"}}
        resp = dynamodb_client.delete_item(
            TableName=table,
            Key={"pk": {"S": pk}},
            ConditionExpression=HOLDS,
            ReturnValues="ALL_OLD",
        )
        assert "Attributes" not in resp

        dynamodb_client.put_item(
            TableName=table, Item={"pk": {"S": pk}, "d": {"S": "b"}}
        )
        with pytest.raises(ClientError) as exc:
            dynamodb_client.delete_item(
                TableName=table,
                Key={"pk": {"S": pk}},
                ConditionExpression=FAILS_ON_B,
                ExpressionAttributeValues={":a": {"S": "a"}},
                ReturnValuesOnConditionCheckFailure="ALL_OLD",
            )
        assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        assert exc.value.response["Item"] == {"pk": {"S": pk}, "d": {"S": "b"}}
        item = dynamodb_client.get_item(
            TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
        )["Item"]
        assert item == {"pk": {"S": pk}, "d": {"S": "b"}}

    def test_a_partiql_delete_evaluates_its_where_on_a_stored_and_an_absent_item(
        self, table, dynamodb_client
    ):
        pk = f"pql-{uuid.uuid4().hex}"
        holds = _delete_holds("PartiQL", table)
        fails_on_b = _delete_fails_on_b("PartiQL", table)
        dynamodb_client.put_item(
            TableName=table, Item={"pk": {"S": pk}, "d": {"S": "a"}}
        )
        assert holds(dynamodb_client, pk)["Items"] == []
        assert "Item" not in dynamodb_client.get_item(
            TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
        )
        assert holds(dynamodb_client, pk)["Items"] == []

        dynamodb_client.put_item(
            TableName=table, Item={"pk": {"S": pk}, "d": {"S": "b"}}
        )
        with pytest.raises(ClientError) as exc:
            fails_on_b(dynamodb_client, pk)
        assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        assert exc.value.response["Item"] == {"pk": {"S": pk}, "d": {"S": "b"}}
        item = dynamodb_client.get_item(
            TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
        )["Item"]
        assert item == {"pk": {"S": pk}, "d": {"S": "b"}}
        assert fails_on_b(dynamodb_client, f"absent-{uuid.uuid4().hex}")["Items"] == []

    @pytest.mark.parametrize("api", APIS)
    def test_a_condition_that_holds_on_every_item_never_fails(
        self, table, endpoint_url, api
    ):
        keys = [f"holds-{uuid.uuid4().hex}" for _ in range(KEYS)]
        delete = _delete_holds(api, table)
        answers = _race(
            endpoint_url,
            lambda c, n: c.put_item(
                TableName=table,
                Item={"pk": {"S": keys[n % KEYS]}, "d": {"S": f"v{n}"}},
            ),
            lambda c, n: delete(c, keys[n % KEYS]),
        )
        failed = [code for code, _ in answers if code != "200"]
        assert failed == [], (
            f"{api}: {len(failed)} of {len(answers)} deletes failed: "
            f"{sorted(set(failed))}"
        )

    @pytest.mark.parametrize("api", APIS)
    def test_a_condition_that_fails_reports_an_item_it_fails_on(
        self, table, endpoint_url, api
    ):
        keys = [f"fails-{uuid.uuid4().hex}" for _ in range(KEYS)]
        delete = _delete_fails_on_b(api, table)
        answers = _race(
            endpoint_url,
            # Each putter alternates between an item the condition holds on
            # (d = a) and one it fails on (d = b).
            lambda c, n: c.put_item(
                TableName=table,
                Item={
                    "pk": {"S": keys[n % KEYS]},
                    "d": {"S": "a" if (n // KEYS) % 2 == 0 else "b"},
                },
            ),
            lambda c, n: delete(c, keys[n % KEYS]),
        )
        codes = {code for code, _ in answers}
        assert codes <= {"200", "ConditionalCheckFailedException"}, (
            f"{api}: {sorted(codes)}"
        )
        failures = [item for code, item in answers if code != "200"]
        wrong = [
            item
            for code, item in answers
            if code == "ConditionalCheckFailedException"
            and (
                item is None
                or item.get("d") != {"S": "b"}
                or item.get("pk", {}).get("S") not in keys
            )
        ]
        assert wrong == [], (
            f"{api}: {len(wrong)} of {len(failures)} failed deletes reported no "
            f"item or an item the condition holds on: {wrong[:3]}"
        )
