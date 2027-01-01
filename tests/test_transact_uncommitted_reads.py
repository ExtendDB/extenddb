# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Reads of keys a TransactWriteItems writes, while it runs.

Amazon DynamoDB answers a GetItem, BatchGetItem, Query, Scan or PartiQL
SELECT of a key an in-flight transaction writes with the committed image:
no item before the transaction commits a new key, the whole item after. It
never returns an item of a transaction that is cancelled, and never a part of
one. GetItem is serializable with TransactWriteItems: once a read shows one
member's write, a later read shows every member's.

With a Limit, a Query may count a key the transaction holds in ScannedCount
and against the Limit without returning it, and end the page at it; without
a Limit it counts only the items it returns.

Each of the first two tests sends a transaction of 99 members on new keys,
several times, while reader threads read the first of those keys and the
partition, on a table with a sort key and on one with a partition key only.
A read counts when it started after the transaction was sent and ended
before its answer came back.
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

ROUNDS = 5
MEMBERS = 99
LIMIT = 3


@pytest.fixture(scope="module")
def raw_client(endpoint_url):
    """A client that never retries, so every error a read answers is seen."""
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": Config(
            retries={"total_max_attempts": 1, "mode": "standard"},
            max_pool_connections=16,
        ),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


class Shape:
    """A table keyed on (pk, sk), or on pk only, with keys `<p>` and `NNN`."""

    def __init__(self, name: str, with_sort_key: bool):
        self.name = name
        self.with_sort_key = with_sort_key

    def key(self, p: str, n: str) -> dict:
        if self.with_sort_key:
            return {"pk": {"S": p}, "sk": {"S": n}}
        return {"pk": {"S": f"{p}-{n}"}}

    def partition(self, p: str) -> str:
        return p if self.with_sort_key else f"{p}-000"

    def of_round(self, item: dict, p: str) -> bool:
        return item["pk"]["S"] == p if self.with_sort_key else item["pk"]["S"].startswith(f"{p}-")


@pytest.fixture(scope="module", params=["sort-key", "hash-only"])
def table(request, dynamodb_client):
    with_sort_key = request.param == "sort-key"
    attrs = [{"AttributeName": "pk", "AttributeType": "S"}]
    schema = [{"AttributeName": "pk", "KeyType": "HASH"}]
    if with_sort_key:
        attrs.append({"AttributeName": "sk", "AttributeType": "S"})
        schema.append({"AttributeName": "sk", "KeyType": "RANGE"})
    with scoped_table(dynamodb_client, attribute_definitions=attrs, key_schema=schema) as name:
        yield Shape(name, with_sort_key)


def _read(client, shape: Shape, p: str, kind: str) -> dict:
    """One read of `kind` of the first key of round `p` or of its partition:
    the items of the round it returned, and Count, ScannedCount and whether it
    carried a LastEvaluatedKey where it has them."""
    t, first = shape.name, shape.key(p, "000")
    if kind == "GetItem":
        resp = client.get_item(TableName=t, Key=first)
        return {"items": [resp["Item"]] if "Item" in resp else []}
    if kind == "GetItem ConsistentRead":
        resp = client.get_item(TableName=t, Key=first, ConsistentRead=True)
        return {"items": [resp["Item"]] if "Item" in resp else []}
    if kind == "BatchGetItem":
        resp = client.batch_get_item(RequestItems={t: {"Keys": [first], "ConsistentRead": True}})
        return {"items": resp["Responses"].get(t, [])}
    if kind in ("Query", f"Query Limit {LIMIT}"):
        request = {
            "TableName": t,
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": shape.partition(p)}},
            "ConsistentRead": True,
        }
        if kind != "Query":
            request["Limit"] = LIMIT
        resp = client.query(**request)
        return {
            "items": resp["Items"],
            "count": resp["Count"],
            "scanned": resp["ScannedCount"],
            "key": "LastEvaluatedKey" in resp,
            "limit": request.get("Limit"),
        }
    if kind == "Scan":
        resp = client.scan(TableName=t, ConsistentRead=True)
        return {"items": [i for i in resp["Items"] if shape.of_round(i, p)]}
    if kind == "PartiQL":
        resp = client.execute_statement(
            Statement=f'SELECT * FROM "{t}" WHERE pk = ?',
            Parameters=[{"S": shape.partition(p)}],
            ConsistentRead=True,
        )
        return {"items": resp["Items"]}
    raise ValueError(kind)


READS = [
    "GetItem",
    "GetItem ConsistentRead",
    "BatchGetItem",
    "Query",
    f"Query Limit {LIMIT}",
    "Scan",
    "PartiQL",
]


def _run_rounds(client, shape: Shape, members, check_reply):
    """Send a transaction of `members(p)` ROUNDS times with readers running,
    and return what the reads answered while each transaction was in flight,
    as `(kind, answer or error code)`."""
    inside: list[tuple[str, object]] = []
    for _ in range(ROUNDS):
        p = f"p-{uuid.uuid4().hex[:12]}"
        stop = threading.Event()
        window: dict = {}
        answers: list[tuple[str, float, float, object]] = []

        def reader(kind: str) -> None:
            while not stop.is_set():
                start = time.monotonic()
                try:
                    got: object = _read(client, shape, p, kind)
                except ClientError as error:
                    got = error.response["Error"]["Code"]
                answers.append((kind, start, time.monotonic(), got))

        threads = [threading.Thread(target=reader, args=(kind,)) for kind in READS]
        for thread in threads:
            thread.start()
        try:
            time.sleep(0.2)
            window["sent"] = time.monotonic()
            try:
                reply: object = client.transact_write_items(TransactItems=members(p))
            except ClientError as error:
                reply = error
            window["answered"] = time.monotonic()
            time.sleep(0.2)
        finally:
            stop.set()
            for thread in threads:
                thread.join()
        check_reply(reply)
        inside.extend(
            (kind, got)
            for kind, start, end, got in answers
            if start >= window["sent"] and end <= window["answered"]
        )
    return inside


def _wrong_counts(inside) -> list:
    """Pages whose counts the service never answers: a page that counted more
    than it returned without a Limit, or with a Limit but without ending at
    the Limit with a LastEvaluatedKey."""
    wrong = []
    for kind, got in inside:
        if not isinstance(got, dict) or "scanned" not in got:
            continue
        if got["scanned"] > got["count"] and (
            got["limit"] is None or not got["key"] or got["scanned"] != got["limit"]
        ):
            wrong.append((kind, got))
    return wrong


def test_reads_never_return_an_item_of_a_cancelled_transaction(raw_client, table):
    """99 Puts of new keys and a ConditionCheck that fails: no read answers an
    item of the round, or an error, while the transaction runs."""

    def members(p: str) -> list[dict]:
        puts = [
            {"Put": {"TableName": table.name, "Item": {**table.key(p, f"{i:03d}"), "v": {"S": "cancelled"}}}}
            for i in range(MEMBERS)
        ]
        check = {
            "ConditionCheck": {
                "TableName": table.name,
                "Key": table.key(p, "zzz"),
                "ConditionExpression": "attribute_exists(pk)",
            }
        }
        return [*puts, check]

    def check_reply(reply: object) -> None:
        assert isinstance(reply, ClientError), f"the transaction was not cancelled: {reply}"
        assert reply.response["Error"]["Code"] == "TransactionCanceledException", reply.response
        reasons = [r["Code"] for r in reply.response["CancellationReasons"]]
        assert reasons == ["None"] * MEMBERS + ["ConditionalCheckFailed"], reasons

    inside = _run_rounds(raw_client, table, members, check_reply)
    assert inside, "no read ran while a transaction was in flight"
    wrong = [(kind, got) for kind, got in inside if not isinstance(got, dict) or got["items"]]
    assert not wrong, f"{len(wrong)} of {len(inside)} reads answered {wrong[:5]}"
    wrong = _wrong_counts(inside)
    assert not wrong, f"{len(wrong)} of {len(inside)} pages counted {wrong[:5]}"


def test_reads_return_no_part_of_an_update_of_new_keys(raw_client, table):
    """99 Updates that create new keys with `SET v = :v`: a read while the
    transaction runs answers no item, or the whole item with `v`."""

    def members(p: str) -> list[dict]:
        return [
            {
                "Update": {
                    "TableName": table.name,
                    "Key": table.key(p, f"{i:03d}"),
                    "UpdateExpression": "SET v = :v",
                    "ExpressionAttributeValues": {":v": {"S": "committed"}},
                }
            }
            for i in range(MEMBERS)
        ]

    def check_reply(reply: object) -> None:
        assert not isinstance(reply, ClientError), f"the transaction failed: {reply}"

    inside = _run_rounds(raw_client, table, members, check_reply)
    assert inside, "no read ran while a transaction was in flight"
    wrong = [
        (kind, got)
        for kind, got in inside
        if not isinstance(got, dict) or any(item.get("v") != {"S": "committed"} for item in got["items"])
    ]
    assert not wrong, f"{len(wrong)} of {len(inside)} reads answered {wrong[:5]}"
    wrong = _wrong_counts(inside)
    assert not wrong, f"{len(wrong)} of {len(inside)} pages counted {wrong[:5]}"


COMMIT_ROUNDS = 40
# Members of each kind per round; the reads check the last of each, which
# the transaction applies last.
WIDTH = 12


@pytest.fixture(scope="module")
def wide_table(dynamodb_client):
    """A table with three GSIs on `gk` and a stream, so a commit has index
    rows and a stream record to write for each member."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": f"gsi{j}",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
            for j in range(3)
        ],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    ) as name:
        yield name


def test_a_read_after_one_member_committed_sees_every_member(raw_client, wide_table):
    """Rounds of [Update e SET v = i, Puts of new keys n_i_j, Updates of
    stored keys m_i_j SET v = i] while readers GetItem e with ConsistentRead
    and, once e shows round i, the last n_i_j and m_i_j: neither is ever
    missing round i."""
    p = f"p-{uuid.uuid4().hex[:12]}"
    t = wide_table

    def key(sk: str) -> dict:
        return {"pk": {"S": p}, "sk": {"S": sk}}

    raw_client.put_item(TableName=t, Item={**key("e"), "v": {"N": "0"}, "gk": {"S": "g"}})
    for i in range(1, COMMIT_ROUNDS + 1):
        for j in range(WIDTH):
            raw_client.put_item(TableName=t, Item={**key(f"m{i:04d}-{j:02d}"), "v": {"N": "0"}, "gk": {"S": "g"}})
    last = f"{WIDTH - 1:02d}"
    stop = threading.Event()
    pairs: list[int] = []
    missed: list[tuple[int, dict, dict]] = []

    def reader() -> None:
        while not stop.is_set():
            try:
                e = raw_client.get_item(TableName=t, Key=key("e"), ConsistentRead=True)["Item"]
                i = int(e["v"]["N"])
                if i == 0:
                    continue
                n = raw_client.get_item(TableName=t, Key=key(f"n{i:04d}-{last}"), ConsistentRead=True)
                m = raw_client.get_item(TableName=t, Key=key(f"m{i:04d}-{last}"), ConsistentRead=True)
            except ClientError:
                continue
            pairs.append(i)
            if "Item" not in n or int(m.get("Item", {}).get("v", {}).get("N", "0")) < i:
                missed.append((i, n.get("Item", {}), m.get("Item", {})))

    threads = [threading.Thread(target=reader) for _ in range(6)]
    for thread in threads:
        thread.start()
    try:
        for i in range(1, COMMIT_ROUNDS + 1):
            v = {":v": {"N": str(i)}, ":g": {"S": f"g{i}"}}
            members = [
                {"Update": {"TableName": t, "Key": key("e"), "UpdateExpression": "SET v = :v, gk = :g", "ExpressionAttributeValues": v}}
            ]
            for j in range(WIDTH):
                members.append(
                    {"Put": {"TableName": t, "Item": {**key(f"n{i:04d}-{j:02d}"), "v": {"N": str(i)}, "gk": {"S": f"g{i}"}}}}
                )
            for j in range(WIDTH):
                members.append(
                    {"Update": {"TableName": t, "Key": key(f"m{i:04d}-{j:02d}"), "UpdateExpression": "SET v = :v, gk = :g", "ExpressionAttributeValues": v}}
                )
            raw_client.transact_write_items(TransactItems=members)
    finally:
        stop.set()
        for thread in threads:
            thread.join()
    assert pairs, "no read saw a round committed"
    assert not missed, f"{len(missed)} of {len(pairs)} reads missed a member: {missed[:3]}"
