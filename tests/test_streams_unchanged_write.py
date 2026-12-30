# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""DynamoDB Streams: a write that leaves the item unchanged gets no record.

Measured on the service (us-east-1, 2026-12-28, each row in two runs), on a
table of each view type. A write whose item equals the stored item adds no
stream record, whatever the operation, and a number or a set written in
another form counts as the same value, through every operation. A write that
changes the item adds a MODIFY record as before, through every operation and
for a change of any value type.

Dual-target: with EXTENDDB_TEST_ENDPOINT set, both clients use that endpoint;
without it, the streams client goes to the service's Streams endpoint of the
region.
"""

from __future__ import annotations

import os
import time
from contextlib import ExitStack

import boto3
import pytest
from conftest import _is_real_dynamodb, scoped_table

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
VIEWS = ("NEW_AND_OLD_IMAGES", "KEYS_ONLY", "NEW_IMAGE", "OLD_IMAGE")


def _put(item: dict) -> tuple:
    return ("put_item", {"Item": item})


def _update(expression: str, values: dict | None = None) -> tuple:
    kwargs: dict = {"UpdateExpression": expression}
    if values:
        kwargs["ExpressionAttributeValues"] = values
    return ("update_item", kwargs)


def _statement(op: str, assignment: str) -> tuple:
    """A PartiQL UPDATE of the row's key through `op`: statement,
    batch_statement or transaction_statement."""
    return (op, {"Set": assignment})


def _transact_update(expression: str, values: dict) -> tuple:
    return ("transact_update", {"UpdateExpression": expression,
                                "ExpressionAttributeValues": values})


# (row, writes on the row's key, the events of the key in sequence order)
X = {"a": {"S": "x"}}
Y = {"a": {"S": "y"}}
N1 = {"n": {"N": "1"}}
SAME_N = {":v": {"N": "1.0"}}
ROWS = [
    ("put-same", [_put(X), _put(X)], ["INSERT"]),
    ("put-number-forms", [_put({"n": {"N": "1"}}), _put({"n": {"N": "1.0"}}),
                          _put({"n": {"N": "1E0"}})], ["INSERT"]),
    ("put-set-order", [_put({"s": {"NS": ["1", "2"]}}), _put({"s": {"NS": ["2", "1.0"]}}),
                       _put({"s": {"NS": ["2", "1"]}})], ["INSERT"]),
    ("put-same-map", [_put({"m": {"M": {"x": {"N": "1"}, "y": {"L": [{"NULL": True}]}}}}),
                      _put({"m": {"M": {"y": {"L": [{"NULL": True}]}, "x": {"N": "1.00"}}}})],
     ["INSERT"]),
    ("put-same-binary", [_put({"b": {"B": b"\x00\x01"}}), _put({"b": {"B": b"\x00\x01"}})],
     ["INSERT"]),
    ("update-set-same", [_put(X), _update("SET a = :v", {":v": {"S": "x"}})], ["INSERT"]),
    ("update-remove-absent", [_put(X), _update("REMOVE b")], ["INSERT"]),
    ("update-add-present-member", [_put({"s": {"SS": ["a"]}}),
                                   _update("ADD s :v", {":v": {"SS": ["a"]}})], ["INSERT"]),
    ("update-add-zero", [_put({"n": {"N": "5"}}), _update("ADD n :z", {":z": {"N": "0"}})],
     ["INSERT"]),
    ("update-no-expression-twice", [("update_item", {}), ("update_item", {})], ["INSERT"]),
    ("batch-put-same", [_put(X), ("batch_put", {"Item": X})], ["INSERT"]),
    ("transact-put-same", [_put(X), ("transact_put", {"Item": X})], ["INSERT"]),
    ("transact-update-same", [_put(X), _transact_update("SET a = :v", {":v": {"S": "x"}})],
     ["INSERT"]),
    ("partiql-update-same", [_put(X), _statement("statement", "a='x'")], ["INSERT"]),
    ("batch-statement-same", [_put(X), _statement("batch_statement", "a='x'")], ["INSERT"]),
    ("transaction-statement-same", [_put(X), _statement("transaction_statement", "a='x'")],
     ["INSERT"]),
    # A number in another form, through every operation.
    ("update-number-form", [_put(N1), _update("SET n = :v", SAME_N)], ["INSERT"]),
    ("update-set-order", [_put({"s": {"NS": ["1", "2"]}}),
                          _update("SET s = :v", {":v": {"NS": ["2", "1.0"]}})], ["INSERT"]),
    ("batch-put-number-form", [_put(N1), ("batch_put", {"Item": {"n": {"N": "1.0"}}})],
     ["INSERT"]),
    ("transact-put-number-form", [_put(N1), ("transact_put", {"Item": {"n": {"N": "1E0"}}})],
     ["INSERT"]),
    ("transact-update-number-form", [_put(N1), _transact_update("SET n = :v", SAME_N)],
     ["INSERT"]),
    ("partiql-update-number-form", [_put(N1), _statement("statement", "n=1.0")], ["INSERT"]),
    ("batch-statement-number-form", [_put(N1), _statement("batch_statement", "n=1.0")],
     ["INSERT"]),
    ("transaction-statement-number-form",
     [_put(N1), _statement("transaction_statement", "n=1.0")], ["INSERT"]),
    ("update-delete-member-other-form", [_put({"s": {"NS": ["1", "2"]}}),
                                         _update("DELETE s :v", {":v": {"NS": ["1.0"]}})],
     ["INSERT", "MODIFY"]),
    # A change, through every operation.
    ("update-changed", [_put(X), _update("SET a = :v", {":v": {"S": "y"}})],
     ["INSERT", "MODIFY"]),
    ("batch-put-changed", [_put(X), ("batch_put", {"Item": Y})], ["INSERT", "MODIFY"]),
    ("transact-put-changed", [_put(X), ("transact_put", {"Item": Y})], ["INSERT", "MODIFY"]),
    ("transact-update-changed", [_put(X), _transact_update("SET a = :v", {":v": {"S": "y"}})],
     ["INSERT", "MODIFY"]),
    ("partiql-update-changed", [_put(X), _statement("statement", "a='y'")],
     ["INSERT", "MODIFY"]),
    ("batch-statement-changed", [_put(X), _statement("batch_statement", "a='y'")],
     ["INSERT", "MODIFY"]),
    ("transaction-statement-changed", [_put(X), _statement("transaction_statement", "a='y'")],
     ["INSERT", "MODIFY"]),
    # A change of one value of each type.
    ("put-number-changed", [_put(N1), _put({"n": {"N": "2"}})], ["INSERT", "MODIFY"]),
    ("put-number-38th-digit",
     [_put(N1), _put({"n": {"N": "1.0000000000000000000000000000000000001"}})],
     ["INSERT", "MODIFY"]),
    ("put-set-member-changed", [_put({"s": {"NS": ["1", "2"]}}), _put({"s": {"NS": ["1", "3"]}})],
     ["INSERT", "MODIFY"]),
    ("put-binary-changed", [_put({"b": {"B": b"\x00\x01"}}), _put({"b": {"B": b"\x00\x02"}})],
     ["INSERT", "MODIFY"]),
    ("put-nested-changed", [_put({"m": {"M": {"x": {"N": "1"}}}}),
                            _put({"m": {"M": {"x": {"N": "2"}}}})], ["INSERT", "MODIFY"]),
    ("put-list-order-changed", [_put({"l": {"L": [{"N": "1"}, {"N": "2"}]}}),
                                _put({"l": {"L": [{"N": "2"}, {"N": "1"}]}})],
     ["INSERT", "MODIFY"]),
    ("update-nested-changed", [_put({"m": {"M": {"x": {"N": "1"}}}}),
                               _update("SET m.x = :v", {":v": {"N": "2"}})],
     ["INSERT", "MODIFY"]),
    ("conditional-put-same", [_put(X), ("put_item", {"Item": X,
                                                     "ConditionExpression": "attribute_exists(pk)"})],
     ["INSERT"]),
    ("put-changed", [_put(X), _put({"a": {"S": "y"}})], ["INSERT", "MODIFY"]),
    ("same-then-changed", [_put(X), _put(X), _put({"a": {"S": "z"}})], ["INSERT", "MODIFY"]),
    ("added-then-same", [_put(X), _put({**X, "c": {"BOOL": True}}),
                         _put({**X, "c": {"BOOL": True}})], ["INSERT", "MODIFY"]),
]


def _client(service: str, endpoint_url: str | None):
    kwargs: dict = dict(service_name=service, region_name=REGION)
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module")
def streams_client(endpoint_url: str | None):
    return _client("dynamodbstreams", endpoint_url)


@pytest.fixture(scope="module")
def stream_tables(dynamodb_client):
    """One table per view type: {view type: (table name, stream ARN)}."""
    with ExitStack() as stack:
        names = {
            view: stack.enter_context(
                scoped_table(
                    dynamodb_client,
                    StreamSpecification={"StreamEnabled": True, "StreamViewType": view},
                )
            )
            for view in VIEWS
        }
        yield {
            view: (name, dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"])
            for view, name in names.items()
        }


def _write(client, table: str, pk: str, op: str, kwargs: dict) -> None:
    key = {"pk": {"S": pk}}
    if op == "put_item":
        client.put_item(TableName=table, **{**kwargs, "Item": {**key, **kwargs["Item"]}})
    elif op == "update_item":
        client.update_item(TableName=table, Key=key, **kwargs)
    elif op == "batch_put":
        client.batch_write_item(
            RequestItems={table: [{"PutRequest": {"Item": {**key, **kwargs["Item"]}}}]}
        )
    elif op == "transact_put":
        client.transact_write_items(
            TransactItems=[{"Put": {"TableName": table, "Item": {**key, **kwargs["Item"]}}}]
        )
    elif op == "transact_update":
        client.transact_write_items(
            TransactItems=[{"Update": {"TableName": table, "Key": key, **kwargs}}]
        )
    else:
        statement = f"UPDATE \"{table}\" SET {kwargs['Set']} WHERE pk='{pk}'"
        if op == "statement":
            client.execute_statement(Statement=statement)
        elif op == "batch_statement":
            response = client.batch_execute_statement(Statements=[{"Statement": statement}])
            assert "Error" not in response["Responses"][0]
        else:
            client.execute_transaction(TransactStatements=[{"Statement": statement}])


def _events(streams_client, arn: str, pk: str) -> list[str]:
    """The events of `pk` in sequence order, from every shard."""
    records: list[dict] = []
    shards: list[dict] = []
    start: dict = {}
    while True:
        description = streams_client.describe_stream(StreamArn=arn, **start)["StreamDescription"]
        shards += description["Shards"]
        if "LastEvaluatedShardId" not in description:
            break
        start = {"ExclusiveStartShardId": description["LastEvaluatedShardId"]}
    for shard in shards:
        iterator = streams_client.get_shard_iterator(
            StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        # The service may answer an empty page before a page with records, so
        # a shard is read until two pages in a row are empty.
        empty = 0
        for _ in range(20):
            page = streams_client.get_records(ShardIterator=iterator)
            records += [r for r in page["Records"] if r["dynamodb"]["Keys"]["pk"]["S"] == pk]
            iterator = page.get("NextShardIterator")
            empty = 0 if page["Records"] else empty + 1
            if not iterator or empty == 2:
                break
    records.sort(key=lambda r: int(r["dynamodb"]["SequenceNumber"]))
    return [r["eventName"] for r in records]


@pytest.mark.parametrize("view", VIEWS)
@pytest.mark.parametrize("row, writes, expected", ROWS, ids=[r[0] for r in ROWS])
def test_an_unchanged_write_adds_no_record(dynamodb_client, streams_client, stream_tables, view,
                                           row, writes, expected):
    table, arn = stream_tables[view]
    pk = f"{row}-{time.time_ns()}"
    for op, kwargs in writes:
        _write(dynamodb_client, table, pk, op, kwargs)
    # The service makes a record readable within about a second, so a record
    # past the expected ones gets two seconds more to show. ExtendDB stores the
    # record before it answers the write; the short re-read there catches a
    # backend that stores it later.
    deadline = time.monotonic() + 10
    while len(events := _events(streams_client, arn, pk)) < len(expected):
        if time.monotonic() > deadline:
            break
        time.sleep(1)
    time.sleep(2 if _is_real_dynamodb() else 0.2)
    events = _events(streams_client, arn, pk)
    assert events == expected
