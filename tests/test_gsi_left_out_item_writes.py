# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Writes to an item that a GSI left out because its key for the index is
empty or of another type than the index declares.

Items written before the index exists can hold its key attribute `g` (S) as an
empty string, a number or a boolean. UpdateTable adds the GSI and leaves them
out. After the index is ACTIVE, measured on DynamoDB in us-east-1 on
2026-12-13, two runs with the same answers:

- UpdateItem, PutItem and TransactWriteItems that give such an item a string
  key succeed and index the item; UpdateItem that removes the key succeeds.
- DeleteItem, BatchWriteItem and TransactWriteItems delete such an item.
- UpdateItem that leaves the key as it is answers ValidationException: for a
  number or a boolean "The update expression attempted to update the secondary
  index key to unsupported type", and for an empty string a message that
  ends "The AttributeValue for a key attribute cannot contain an empty string
  value.".
- An item whose key was the number 5 and that UpdateItem gives the string "5"
  is returned by a Query of the index for "5".

DeleteItem of an item whose key is a list, and UpdateItem that gives such an
item a string key, were measured on 2026-12-13, two runs with the same
answers. The index with a number hash key and a string range key, and the
index with a binary key, were measured on 2026-12-13, two runs with the same
answers: UpdateItem that gives a left-out item a key of the declared type
indexes it (a string hash key becomes a number, a number range key becomes a
string, a string key becomes a binary value), DeleteItem of an item whose
range key is a binary value or whose key is a number for a binary key
succeeds, and UpdateItem that leaves an empty binary key as it is answers a
message that ends "The AttributeValue for a key attribute cannot contain an
empty binary value.".
"""

from __future__ import annotations

import time
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from conftest import (
    HandshakeRetryClient,
    _is_real_dynamodb,
    _poll_interval,
    wait_for_active,
    wait_for_deleted,
)

# The backfill takes minutes on the service.
TIMEOUT_S = 1800.0 if _is_real_dynamodb() else 120.0
INDEX = "gsi1"


def _s(value: str) -> dict:
    return {"S": value}


# Each item's `g` before the index exists. Names: U* updated to a string key,
# X* updated without touching the key, RB has the key removed, D*, WB and TE
# are deleted, PB is put again with a string key, TB is updated in a
# transaction, N5 is updated from the number 5 to the string "5", LD (a list)
# is deleted and LU (a list) is updated to a string key.
ITEMS = {
    "Q": _s("plain"),
    "UB": {"BOOL": True},
    "UE": _s(""),
    "XB": {"BOOL": True},
    "XE": _s(""),
    "XT": {"N": "5"},
    "RB": {"BOOL": True},
    "DB": {"BOOL": True},
    "DE": _s(""),
    "PB": {"BOOL": True},
    "WB": {"BOOL": True},
    "TB": {"BOOL": True},
    "TE": _s(""),
    "N5": {"N": "5"},
    "LD": {"L": [_s("a")]},
    "LU": {"L": [_s("b")]},
}


def _wait_built(client, table_name: str) -> None:
    deadline = time.monotonic() + TIMEOUT_S
    while True:
        table = client.describe_table(TableName=table_name)["Table"]
        gsis = table.get("GlobalSecondaryIndexes", [])
        if table["TableStatus"] == "ACTIVE" and all(
            g.get("IndexStatus") == "ACTIVE" and not g.get("Backfilling") for g in gsis
        ):
            return
        assert time.monotonic() < deadline, f"{table_name} not built in {TIMEOUT_S}s"
        time.sleep(_poll_interval() * 25)


def _scan(client, table_name: str, index: str | None = None) -> dict[str, dict | None]:
    kwargs = {"TableName": table_name, "ConsistentRead": False}
    if index:
        kwargs["IndexName"] = index
    items: dict[str, dict | None] = {}
    while True:
        resp = client.scan(**kwargs)
        for item in resp["Items"]:
            items[item["pk"]["S"]] = item.get("g")
        if "LastEvaluatedKey" not in resp:
            return items
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


def _wait_index(client, table_name: str, expected: dict) -> dict:
    """The index is eventually consistent: poll until it holds `expected`."""
    deadline = time.monotonic() + 60.0
    while True:
        got = _scan(client, table_name, INDEX)
        if got == expected or time.monotonic() > deadline:
            return got
        time.sleep(_poll_interval() * 5)


@pytest.fixture(scope="module")
def writer(dynamodb_client):
    """A client that does not retry, so an error a write answers reaches the
    test even when a retry of the request would succeed."""
    meta = dynamodb_client.meta
    kwargs = {
        "region_name": meta.region_name,
        "config": Config(retries={"total_max_attempts": 1, "mode": "standard"}),
    }
    if not _is_real_dynamodb():
        kwargs["endpoint_url"] = meta.endpoint_url
        if meta.endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return HandshakeRetryClient(boto3.client("dynamodb", **kwargs))


def _indexed_table(client, items: dict[str, dict], keys: list[tuple[str, str, str]]):
    """Create a table keyed on `pk` (S), put `items` (pk to the other
    attributes), add `gsi1` with `keys` (attribute, key type, declared type),
    wait until it is built, yield the name, and delete the table."""
    name = f"extenddb-test-gsi-left-out-{uuid.uuid4().hex[:8]}"
    client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    )
    try:
        wait_for_active(client, name)
        for pk, attrs in items.items():
            client.put_item(TableName=name, Item={"pk": _s(pk), **attrs})
        client.update_table(
            TableName=name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                *({"AttributeName": a, "AttributeType": t} for a, _, t in keys),
            ],
            GlobalSecondaryIndexUpdates=[
                {
                    "Create": {
                        "IndexName": INDEX,
                        "KeySchema": [{"AttributeName": a, "KeyType": k} for a, k, _ in keys],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }
            ],
        )
        _wait_built(client, name)
        yield name
    finally:
        try:
            client.delete_table(TableName=name)
            wait_for_deleted(client, name, timeout=TIMEOUT_S)
        except client.exceptions.ResourceNotFoundException:
            pass


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A table whose items predate its GSI `gsi1` on `g` (S)."""
    items = {pk: {"g": g} for pk, g in ITEMS.items()}
    yield from _indexed_table(dynamodb_client, items, [("g", "HASH", "S")])


def _set_g(client, name: str, pk: str, value: dict) -> None:
    client.update_item(
        TableName=name,
        Key={"pk": _s(pk)},
        UpdateExpression="SET g = :v",
        ExpressionAttributeValues={":v": value},
    )


def test_writes_to_left_out_items(dynamodb_client, writer, table):
    c = writer
    assert _scan(dynamodb_client, table, INDEX) == {"Q": _s("plain")}

    _set_g(c, table, "UB", _s("fromUB"))
    _set_g(c, table, "UE", _s("fromUE"))
    _set_g(c, table, "N5", _s("5"))
    c.update_item(TableName=table, Key={"pk": _s("RB")}, UpdateExpression="REMOVE g")
    c.delete_item(TableName=table, Key={"pk": _s("DB")})
    c.delete_item(TableName=table, Key={"pk": _s("DE")})
    c.delete_item(TableName=table, Key={"pk": _s("LD")})
    _set_g(c, table, "LU", _s("fromLU"))
    c.put_item(TableName=table, Item={"pk": _s("PB"), "g": _s("fromPB")})
    resp = c.batch_write_item(
        RequestItems={table: [{"DeleteRequest": {"Key": {"pk": _s("WB")}}}]}
    )
    assert resp["UnprocessedItems"] == {}
    c.transact_write_items(
        TransactItems=[
            {
                "Update": {
                    "TableName": table,
                    "Key": {"pk": _s("TB")},
                    "UpdateExpression": "SET g = :v",
                    "ExpressionAttributeValues": {":v": _s("fromTB")},
                }
            },
            {"Delete": {"TableName": table, "Key": {"pk": _s("TE")}}},
        ]
    )

    expected_index = {
        "Q": _s("plain"),
        "UB": _s("fromUB"),
        "UE": _s("fromUE"),
        "N5": _s("5"),
        "PB": _s("fromPB"),
        "TB": _s("fromTB"),
        "LU": _s("fromLU"),
    }
    c = dynamodb_client
    assert _wait_index(c, table, expected_index) == expected_index
    resp = c.query(
        TableName=table,
        IndexName=INDEX,
        KeyConditionExpression="g = :v",
        ExpressionAttributeValues={":v": _s("5")},
    )
    assert [i["pk"]["S"] for i in resp["Items"]] == ["N5"]
    assert _scan(c, table) == {
        **expected_index,
        "RB": None,
        "XB": {"BOOL": True},
        "XE": _s(""),
        "XT": {"N": "5"},
    }


UNSUPPORTED_TYPE = (
    "The update expression attempted to update the secondary index key to unsupported type"
)
EMPTY_STRING = (
    "One or more parameter values are not valid. The update expression attempted to "
    "update a secondary index key to a value that is not supported. The AttributeValue "
    "for a key attribute cannot contain an empty string value."
)


@pytest.mark.parametrize(
    "pk, message",
    [("XB", UNSUPPORTED_TYPE), ("XT", UNSUPPORTED_TYPE), ("XE", EMPTY_STRING)],
)
def test_update_leaving_an_unfit_key_is_refused(writer, table, pk, message):
    with pytest.raises(ClientError) as exc:
        writer.update_item(
            TableName=table,
            Key={"pk": _s(pk)},
            UpdateExpression="SET x = :v",
            ExpressionAttributeValues={":v": {"N": "1"}},
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == message


EMPTY_BINARY = EMPTY_STRING.replace("empty string value", "empty binary value")

# Indexes on other key types. `items` predate the index; `index_before` is
# what the backfill indexes; `updates` give a left-out item a key of the
# declared type; `refused` leaves an empty key as it is; `deletes` remove
# left-out items; `base_after` is the table at the end, as the service
# returns it (numbers normalized), and `index_after` the items the index
# then holds.
SHAPES = {
    "number_hash_string_range": {
        "keys": [("h", "HASH", "N"), ("r", "RANGE", "S")],
        "items": {
            "a": {"h": {"N": "1"}, "r": _s("b")},
            "b": {"h": {"N": "1.00"}, "r": _s("a")},
            "c": {"h": {"N": "1"}, "r": _s("")},
            "d": {"h": {"N": "1"}, "r": {"N": "5"}},
            "e": {"h": _s("1"), "r": _s("c")},
            "f": {"h": {"N": "1"}, "r": {"B": b"z"}},
        },
        "index_before": ["a", "b"],
        "updates": [("e", "h", {"N": "1.0"}), ("d", "r", _s("d"))],
        "refused": ("c", EMPTY_STRING),
        "deletes": ["f"],
        "index_after": ["a", "b", "d", "e"],
        "base_after": {
            "a": {"h": {"N": "1"}, "r": _s("b")},
            "b": {"h": {"N": "1"}, "r": _s("a")},
            "c": {"h": {"N": "1"}, "r": _s("")},
            "d": {"h": {"N": "1"}, "r": _s("d")},
            "e": {"h": {"N": "1"}, "r": _s("c")},
        },
    },
    "binary_hash": {
        "keys": [("g", "HASH", "B")],
        "items": {
            "B1": {"g": {"B": b"\x01"}},
            "BE": {"g": {"B": b""}},
            "SA": {"g": _s("AQ==")},
            "N1": {"g": {"N": "1"}},
            "B2": {"g": {"B": b"\x02"}},
        },
        "index_before": ["B1", "B2"],
        "updates": [("SA", "g", {"B": b"\x01"})],
        "refused": ("BE", EMPTY_BINARY),
        "deletes": ["BE", "N1"],
        "index_after": ["B1", "B2", "SA"],
        "base_after": {
            "B1": {"g": {"B": b"\x01"}},
            "B2": {"g": {"B": b"\x02"}},
            "SA": {"g": {"B": b"\x01"}},
        },
    },
}


@pytest.fixture(scope="module", params=sorted(SHAPES))
def shaped(request, dynamodb_client):
    shape = SHAPES[request.param]
    for name in _indexed_table(dynamodb_client, shape["items"], shape["keys"]):
        yield name, shape


def _scan_items(client, table_name: str, index: str | None = None) -> dict[str, dict]:
    kwargs = {"TableName": table_name, "ConsistentRead": False}
    if index:
        kwargs["IndexName"] = index
    items: dict[str, dict] = {}
    while True:
        resp = client.scan(**kwargs)
        for item in resp["Items"]:
            items[item["pk"]["S"]] = item
        if "LastEvaluatedKey" not in resp:
            return items
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


def test_writes_to_left_out_items_of_other_key_types(dynamodb_client, writer, shaped):
    name, shape = shaped
    c = writer
    assert sorted(_scan_items(dynamodb_client, name, INDEX)) == shape["index_before"]

    for pk, attr, value in shape["updates"]:
        c.update_item(
            TableName=name,
            Key={"pk": _s(pk)},
            UpdateExpression="SET #a = :v",
            ExpressionAttributeNames={"#a": attr},
            ExpressionAttributeValues={":v": value},
        )
    pk, message = shape["refused"]
    with pytest.raises(ClientError) as exc:
        c.update_item(
            TableName=name,
            Key={"pk": _s(pk)},
            UpdateExpression="SET x = :v",
            ExpressionAttributeValues={":v": {"N": "1"}},
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == message
    for pk in shape["deletes"]:
        c.delete_item(TableName=name, Key={"pk": _s(pk)})

    c = dynamodb_client
    deadline = time.monotonic() + 60.0
    while True:
        index = _scan_items(c, name, INDEX)
        if sorted(index) == shape["index_after"] or time.monotonic() > deadline:
            break
        time.sleep(_poll_interval() * 5)
    base = {pk: {"pk": _s(pk), **attrs} for pk, attrs in shape["base_after"].items()}
    assert index == {pk: base[pk] for pk in shape["index_after"]}
    assert _scan_items(c, name) == base
