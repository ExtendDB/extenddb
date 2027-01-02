# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Attribute names and map keys that are BSON extended JSON keys.

DynamoDB accepts `$oid`, `$date`, `$numberLong` and the other extended JSON
keys as attribute names and map keys, and returns the item as it was written.
Measured in us-east-1 on 2026-12-15, two runs, on a table with a stream
(NEW_AND_OLD_IMAGES) and a GSI projecting ALL: for each name below at the top
level, and in a map, a map in a map and a map in a list, PutItem (also with
ReturnValues ALL_OLD), GetItem, Query, BatchGetItem, TransactGetItems, a
PartiQL SELECT, UpdateItem SET and REMOVE of the name's path with ALL_NEW,
and DeleteItem with ReturnValues ALL_OLD return the item as written. A Scan of
the table and of the index returns every item, and the INSERT record of each
item carries it as its NewImage.
"""

from __future__ import annotations

import time

import boto3
import pytest

from conftest import _poll_interval, wait_for_active, wait_for_deleted

EXTENDED_JSON_KEYS = [
    "$oid", "$numberLong", "$numberInt", "$numberDouble", "$numberDecimal",
    "$date", "$binary", "$regularExpression", "$minKey", "$maxKey",
    "$timestamp", "$code", "$symbol", "$undefined", "$uuid", "$dbPointer",
    "$scope", "$numberDecimalBytes",
]
# Names next to them that DynamoDB and every backend already returned.
OTHER_NAMES = ["$regex", "$id", "$abc"]
INDEX = "gsi1"


def _s(v: str) -> dict:
    return {"S": v}


def _shapes() -> dict[str, tuple[str | None, bool, dict]]:
    """Each item by its key: the name it is about, whether the name is at the
    top level, and its attributes besides the key."""
    shapes: dict[str, tuple[str | None, bool, dict]] = {}
    for n in EXTENDED_JSON_KEYS + OTHER_NAMES:
        shapes[f"top{n}"] = (n, True, {n: _s("x"), "g": _s("g0")})
        shapes[f"nest{n}"] = (n, False, {
            "m": {"M": {n: _s("x"), "deep": {"M": {n: {"M": {n: {"N": "1"}}}}}}},
            "l": {"L": [{"M": {n: {"BOOL": True}}}]},
            "g": _s("g0"),
        })
    shapes["oid-and-x"] = (None, True, {
        "$oid": _s("507f1f77bcf86cd799439011"), "x": _s("y"), "g": _s("g0"),
    })
    shapes["nested-oid-string"] = (None, False, {
        "m": {"M": {"$oid": _s("507f1f77bcf86cd799439011")}}, "g": _s("g0"),
    })
    shapes["nested-code-scope"] = (None, False, {
        "m": {"M": {"$code": _s("c"), "$scope": {"M": {"a": _s("b")}}}}, "g": _s("g0"),
    })
    shapes["nested-date-number-long"] = (None, False, {
        "m": {"M": {"$date": {"M": {"$numberLong": _s("1")}}}}, "g": _s("g0"),
    })
    shapes["all-at-top"] = (None, True, {
        **{n: _s(n) for n in EXTENDED_JSON_KEYS}, "g": _s("g0"),
    })
    return shapes


def _streams_client(dynamodb_client):
    meta = dynamodb_client.meta
    kwargs = {"service_name": "dynamodbstreams", "region_name": meta.region_name}
    if meta.endpoint_url and "amazonaws.com" not in meta.endpoint_url:
        kwargs["endpoint_url"] = meta.endpoint_url
        kwargs["verify"] = False
    return boto3.client(**kwargs)


def _scan(client, **kwargs) -> list[dict]:
    items, request = [], dict(kwargs)
    while True:
        resp = client.scan(**request)
        items += resp["Items"]
        if "LastEvaluatedKey" not in resp:
            return sorted(items, key=lambda i: i["pk"]["S"])
        request["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


def _inserted_images(streams, arn: str, expected: int) -> dict[str, dict]:
    """The NewImage of each INSERT record, by key, once `expected` are read."""
    images: dict[str, dict] = {}
    deadline = time.monotonic() + 60
    while len(images) < expected and time.monotonic() < deadline:
        images.clear()
        shards = streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
        for shard in shards:
            it = streams.get_shard_iterator(
                StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
            ).get("ShardIterator")
            empty = 0
            while it and empty < 3:
                resp = streams.get_records(ShardIterator=it)
                for r in resp["Records"]:
                    if r["eventName"] == "INSERT":
                        images[r["dynamodb"]["Keys"]["pk"]["S"]] = r["dynamodb"]["NewImage"]
                empty = 0 if resp["Records"] else empty + 1
                it = resp.get("NextShardIterator")
        if len(images) < expected:
            time.sleep(_poll_interval() * 10)
    return images


def _item_checks(client, table: str, pk: str, name: str | None, top: bool, item: dict):
    """Every per-item request of the measurement; yields (op, got, want)."""
    key = {"pk": _s(pk)}
    yield "PutItem ALL_OLD", client.put_item(
        TableName=table, Item=item, ReturnValues="ALL_OLD"
    ).get("Attributes"), item
    yield "GetItem", client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item"), item
    yield "Query", client.query(
        TableName=table, KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": _s(pk)}, ConsistentRead=True,
    )["Items"], [item]
    yield "BatchGetItem", client.batch_get_item(
        RequestItems={table: {"Keys": [key], "ConsistentRead": True}}
    )["Responses"][table], [item]
    yield "TransactGetItems", [r.get("Item") for r in client.transact_get_items(
        TransactItems=[{"Get": {"TableName": table, "Key": key}}]
    )["Responses"]], [item]
    yield "ExecuteStatement", client.execute_statement(
        Statement=f'SELECT * FROM "{table}" WHERE pk = ?', Parameters=[_s(pk)],
        ConsistentRead=True,
    )["Items"], [item]
    current = item
    if name is not None:
        path = "#n" if top else "#m.#n"
        names = {"#n": name} if top else {"#n": name, "#m": "m"}
        if top:
            set_item = {**item, name: _s("x2")}
            removed = {k: v for k, v in item.items() if k != name}
        else:
            inner = item["m"]["M"]
            set_item = {**item, "m": {"M": {**inner, name: _s("x2")}}}
            removed = {**item, "m": {"M": {k: v for k, v in inner.items() if k != name}}}
        yield "UpdateItem SET", client.update_item(
            TableName=table, Key=key, UpdateExpression=f"SET {path} = :v",
            ExpressionAttributeNames=names, ExpressionAttributeValues={":v": _s("x2")},
            ReturnValues="ALL_NEW",
        )["Attributes"], set_item
        yield "UpdateItem REMOVE", client.update_item(
            TableName=table, Key=key, UpdateExpression=f"REMOVE {path}",
            ExpressionAttributeNames=names, ReturnValues="ALL_NEW",
        )["Attributes"], removed
        current = removed
    yield "DeleteItem ALL_OLD", client.delete_item(
        TableName=table, Key=key, ReturnValues="ALL_OLD"
    ).get("Attributes"), current
    yield "GetItem after DeleteItem", client.get_item(
        TableName=table, Key=key, ConsistentRead=True
    ).get("Item"), None


def test_items_named_with_extended_json_keys_round_trip(dynamodb_client, unique_table_name):
    client = dynamodb_client
    table = unique_table_name
    client.create_table(
        TableName=table,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[{
            "IndexName": INDEX,
            "KeySchema": [
                {"AttributeName": "g", "KeyType": "HASH"},
                {"AttributeName": "pk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    try:
        wait_for_active(client, table)
        shapes = _shapes()
        failures = []
        for pk, (name, top, attrs) in shapes.items():
            item = {"pk": _s(pk), **attrs}
            client.put_item(TableName=table, Item=item)
            try:
                for op, got, want in _item_checks(client, table, pk, name, top, item):
                    if got != want:
                        failures.append((pk, op, got))
            except client.exceptions.ClientError as e:
                failures.append((pk, "request", e.response["Error"]))
        assert failures == [], failures

        # Each item written once more, so the table and index hold them all.
        want = []
        for pk, (_, _, attrs) in shapes.items():
            item = {"pk": _s(pk), **attrs}
            client.put_item(TableName=table, Item=item)
            want.append(item)
        want.sort(key=lambda i: i["pk"]["S"])
        assert _scan(client, TableName=table, ConsistentRead=True) == want
        deadline = time.monotonic() + 30
        index = _scan(client, TableName=table, IndexName=INDEX)
        while index != want and time.monotonic() < deadline:
            time.sleep(_poll_interval() * 10)
            index = _scan(client, TableName=table, IndexName=INDEX)
        assert index == want

        arn = client.describe_table(TableName=table)["Table"]["LatestStreamArn"]
        images = _inserted_images(_streams_client(client), arn, len(want))
        assert images == {i["pk"]["S"]: i for i in want}
    finally:
        client.delete_table(TableName=table)
        wait_for_deleted(client, table)


def _write_item(pk: str, name: str) -> dict:
    return {
        "pk": _s(pk),
        name: _s("x"),
        "m": {"M": {name: _s("y"), "deep": {"M": {name: {"N": "1"}}}}},
        "l": {"L": [{"M": {name: {"BOOL": True}}}]},
        "plain": _s("p"),
        "n": {"N": "1"},
        "g": _s("g0"),
    }


def _refused(client, call, **kwargs) -> dict:
    """The error response of a request that must be refused."""
    try:
        call(**kwargs)
    except client.exceptions.ClientError as e:
        return e.response
    raise AssertionError(f"{call.__name__} was not refused")


def _write_checks(client, table: str, name: str):
    """The conditional, transactional, batch and PartiQL writes of an item
    holding `name`; yields (op, got, want)."""
    pk, other = f"w{name}", f"w2{name}"
    key, other_key = {"pk": _s(pk)}, {"pk": _s(other)}
    item = _write_item(pk, name)
    differs = {":z": _s("zz")}

    def get(k):
        return client.get_item(TableName=table, Key=k, ConsistentRead=True).get("Item")

    client.put_item(TableName=table, Item=item)
    yield "PutItem condition ALL_OLD", client.put_item(
        TableName=table, Item=item, ConditionExpression="attribute_exists(pk)",
        ReturnValues="ALL_OLD",
    ).get("Attributes"), item
    failed = _refused(
        client, client.put_item, TableName=table, Item=item,
        ConditionExpression="attribute_not_exists(pk)",
        ReturnValuesOnConditionCheckFailure="ALL_OLD",
    )
    yield "PutItem condition failure", (failed.get("Error", {}).get("Code"), failed.get("Item")), (
        "ConditionalCheckFailedException", item)

    current = {k: v for k, v in item.items() if k != "plain"}
    yield "UpdateItem REMOVE ALL_NEW", client.update_item(
        TableName=table, Key=key, UpdateExpression="REMOVE plain", ReturnValues="ALL_NEW",
    )["Attributes"], current
    client.update_item(
        TableName=table, Key=key, UpdateExpression="SET plain = :p",
        ExpressionAttributeValues={":p": _s("p")},
    )
    current = {**current, "plain": _s("p")}
    yield "UpdateItem SET", get(key), current
    current = {**current, "n": {"N": "2"}}
    yield "UpdateItem ADD ALL_NEW", client.update_item(
        TableName=table, Key=key, UpdateExpression="ADD n :one",
        ExpressionAttributeValues={":one": {"N": "1"}}, ReturnValues="ALL_NEW",
    )["Attributes"], current
    current = {**current, "n": {"N": "3"}}
    yield "UpdateItem SET n + 1 ALL_NEW", client.update_item(
        TableName=table, Key=key, UpdateExpression="SET n = n + :one",
        ExpressionAttributeValues={":one": {"N": "1"}}, ReturnValues="ALL_NEW",
    )["Attributes"], current
    current = {**current, "plain": _s("q")}
    yield "UpdateItem condition ALL_NEW", client.update_item(
        TableName=table, Key=key, UpdateExpression="SET plain = :q",
        ConditionExpression="attribute_exists(pk)",
        ExpressionAttributeValues={":q": _s("q")}, ReturnValues="ALL_NEW",
    )["Attributes"], current
    failed = _refused(
        client, client.update_item, TableName=table, Key=key,
        UpdateExpression="SET plain = :q", ConditionExpression="plain = :z",
        ExpressionAttributeValues={":q": _s("r"), **differs},
        ReturnValuesOnConditionCheckFailure="ALL_OLD",
    )
    yield "UpdateItem condition failure", (failed.get("Error", {}).get("Code"), failed.get("Item")), (
        "ConditionalCheckFailedException", current)
    failed = _refused(
        client, client.delete_item, TableName=table, Key=key,
        ConditionExpression="plain = :z", ExpressionAttributeValues=differs,
        ReturnValuesOnConditionCheckFailure="ALL_OLD",
    )
    yield "DeleteItem condition failure", (failed.get("Error", {}).get("Code"), failed.get("Item")), (
        "ConditionalCheckFailedException", current)

    client.transact_write_items(TransactItems=[{"Put": {
        "TableName": table, "Item": item, "ConditionExpression": "attribute_exists(pk)",
    }}])
    current = item
    yield "TransactWriteItems Put", get(key), current
    client.transact_write_items(TransactItems=[{"Update": {
        "TableName": table, "Key": key, "UpdateExpression": "SET plain = :q",
        "ConditionExpression": "attribute_exists(pk)",
        "ExpressionAttributeValues": {":q": _s("q")},
    }}])
    current = {**item, "plain": _s("q")}
    yield "TransactWriteItems Update", get(key), current
    client.transact_write_items(TransactItems=[
        {"ConditionCheck": {
            "TableName": table, "Key": key, "ConditionExpression": "attribute_exists(pk)",
        }},
        {"Put": {"TableName": table, "Item": _write_item(other, name)}},
    ])
    yield "TransactWriteItems ConditionCheck", get(other_key), _write_item(other, name)
    failed = _refused(client, client.transact_write_items, TransactItems=[
        {"ConditionCheck": {
            "TableName": table, "Key": key, "ConditionExpression": "plain = :z",
            "ExpressionAttributeValues": differs,
            "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
        }},
        {"Delete": {"TableName": table, "Key": other_key}},
    ])
    reason = (failed.get("CancellationReasons") or [{}])[0]
    yield "TransactWriteItems ConditionCheck failure", (
        failed.get("Error", {}).get("Code"), reason.get("Code"), reason.get("Item")), (
        "TransactionCanceledException", "ConditionalCheckFailed", current)
    client.transact_write_items(TransactItems=[{"Delete": {
        "TableName": table, "Key": other_key, "ConditionExpression": "attribute_exists(pk)",
    }}])
    yield "TransactWriteItems Delete", get(other_key), None

    client.batch_write_item(RequestItems={table: [
        {"PutRequest": {"Item": _write_item(other, name)}},
    ]})
    yield "BatchWriteItem Put", get(other_key), _write_item(other, name)
    client.batch_write_item(RequestItems={table: [{"DeleteRequest": {"Key": other_key}}]})
    yield "BatchWriteItem Delete", get(other_key), None

    inserted = {"pk": _s(other), name: _s("iv"), "m": {"M": {name: _s("im")}}}
    client.execute_statement(
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': ?, '{name}': 'iv', "
        f"'m': {{'{name}': 'im'}}}}",
        Parameters=[_s(other)],
    )
    yield "PartiQL INSERT", get(other_key), inserted
    current = {**current, "plain": _s("r")}
    yield "PartiQL UPDATE RETURNING", client.execute_statement(
        Statement=f"UPDATE \"{table}\" SET plain = 'r' WHERE pk = ? RETURNING ALL NEW *",
        Parameters=[_s(pk)],
    )["Items"], [current]
    yield "PartiQL DELETE RETURNING", client.execute_statement(
        Statement=f'DELETE FROM "{table}" WHERE pk = ? RETURNING ALL OLD *',
        Parameters=[_s(other)],
    )["Items"], [inserted]

    yield "DeleteItem condition ALL_OLD", client.delete_item(
        TableName=table, Key=key, ConditionExpression="attribute_exists(pk)",
        ReturnValues="ALL_OLD",
    ).get("Attributes"), current
    yield "GetItem after DeleteItem", get(key), None


@pytest.mark.parametrize("kind", ["stream_and_index", "plain"])
def test_writes_return_items_named_with_extended_json_keys(
    dynamodb_client, unique_table_name, kind
):
    """Each conditional, transactional, batch and PartiQL write of an item
    holding the name. The plain table, with no index and no stream, takes
    the shorter write paths a table with either does not."""
    client = dynamodb_client
    table = unique_table_name
    definitions = [{"AttributeName": "pk", "AttributeType": "S"}]
    extra: dict = {}
    if kind == "stream_and_index":
        definitions.append({"AttributeName": "g", "AttributeType": "S"})
        extra = {
            "GlobalSecondaryIndexes": [{
                "IndexName": INDEX,
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "pk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }],
            "StreamSpecification": {
                "StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES",
            },
        }
    client.create_table(
        TableName=table, BillingMode="PAY_PER_REQUEST", AttributeDefinitions=definitions,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}], **extra,
    )
    try:
        wait_for_active(client, table)
        failures = []
        for name in EXTENDED_JSON_KEYS + OTHER_NAMES:
            try:
                for op, got, want in _write_checks(client, table, name):
                    if got != want:
                        failures.append((name, op, got))
            except client.exceptions.ClientError as e:
                failures.append((name, "request", e.response["Error"]))
        assert failures == [], failures

        if kind == "stream_and_index":
            # The stream's shards hold the records of the writes above.
            client.put_item(TableName=table, Item=_write_item("last", "$oid"))
            arn = client.describe_table(TableName=table)["Table"]["LatestStreamArn"]
            streams = _streams_client(client)
            shards = streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
            for shard in shards:
                it = streams.get_shard_iterator(
                    StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="LATEST"
                )["ShardIterator"]
                assert streams.get_records(ShardIterator=it)["Records"] == []
            disabled = client.update_table(
                TableName=table, StreamSpecification={"StreamEnabled": False}
            )["TableDescription"]
            assert "StreamSpecification" not in disabled or not disabled[
                "StreamSpecification"]["StreamEnabled"], disabled.get("StreamSpecification")
            wait_for_active(client, table)
            status = streams.describe_stream(StreamArn=arn)["StreamDescription"]["StreamStatus"]
            assert status in ("DISABLING", "DISABLED"), status
    finally:
        client.delete_table(TableName=table)
        wait_for_deleted(client, table)


def _wait_backup(client, arn: str) -> None:
    deadline = time.monotonic() + 900
    while True:
        status = client.describe_backup(BackupArn=arn)["BackupDescription"][
            "BackupDetails"]["BackupStatus"]
        if status == "AVAILABLE":
            return
        assert status == "CREATING", status
        assert time.monotonic() < deadline, f"backup {arn} not AVAILABLE in time"
        time.sleep(_poll_interval() * 10)


def test_backup_restores_items_named_with_extended_json_keys(dynamodb_client, unique_table_name):
    """CreateBackup and RestoreTableFromBackup of a table of such items: the
    restored table returns every item as written. A server with a backup
    store reads the table through a snapshot, one without through a copy in
    its catalog."""
    client = dynamodb_client
    table, restored = unique_table_name, f"{unique_table_name}-r"
    arn = None
    client.create_table(
        TableName=table, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    )
    try:
        wait_for_active(client, table)
        want = sorted(
            ({"pk": _s(pk), **attrs} for pk, (_, _, attrs) in _shapes().items()),
            key=lambda i: i["pk"]["S"],
        )
        for item in want:
            client.put_item(TableName=table, Item=item)
        # A table just created can refuse CreateBackup for a short while.
        deadline = time.monotonic() + 120
        while arn is None:
            try:
                arn = client.create_backup(TableName=table, BackupName=f"{table}-b")[
                    "BackupDetails"]["BackupArn"]
            except client.exceptions.ContinuousBackupsUnavailableException:
                assert time.monotonic() < deadline, "CreateBackup still refused"
                time.sleep(_poll_interval() * 10)
        _wait_backup(client, arn)
        client.restore_table_from_backup(TargetTableName=restored, BackupArn=arn)
        wait_for_active(client, restored, timeout=1800)
        assert _scan(client, TableName=restored, ConsistentRead=True) == want
    finally:
        for name in (restored, table):
            deadline = time.monotonic() + 1800
            while True:
                try:
                    client.delete_table(TableName=name)
                    wait_for_deleted(client, name)
                    break
                except client.exceptions.ResourceNotFoundException:
                    break
                except client.exceptions.ResourceInUseException:
                    assert time.monotonic() < deadline, f"{name} still in use"
                    time.sleep(_poll_interval() * 10)
        if arn:
            try:
                _wait_backup(client, arn)
                client.delete_backup(BackupArn=arn)
            except client.exceptions.BackupNotFoundException:
                pass
