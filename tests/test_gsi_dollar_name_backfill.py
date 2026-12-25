# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A GSI built over existing items whose attribute names begin with `$`.

DynamoDB accepts `$` at the start of an attribute name. When UpdateTable adds
a GSI to a table whose items hold such a name, as the index key or as any
other attribute, the index goes ACTIVE and holds every item that carries its
key. Measured on DynamoDB in us-east-1 on 2026-12-14, two runs per shape:

- hash `$abc`: three items, two with `$abc` = "g0"; a Query for "g0" returns
  those two.
- hash `h`, range `$r`: three items under one `h`; a Query for `$r` > "r0"
  returns the other two.
- hash `g`, every item also holding `$x`: a Query for `g` = "g0" returns the
  two items that hold it.
- table hash `$eq`, GSI hash `$ne`, so that every name is a MongoDB query
  operator: a Query for `$ne` = "g0" returns k0 and k2, and a Scan of the
  index returns all three items.
"""

from __future__ import annotations

import time
import uuid

import pytest

from conftest import _is_real_dynamodb, _poll_interval, wait_for_active, wait_for_deleted

# A backfill takes minutes on the service.
TIMEOUT_S = 1800.0 if _is_real_dynamodb() else 120.0
INDEX = "gsi1"


def _s(v: str) -> dict:
    return {"S": v}


# Each shape: the GSI's key attribute definitions and key schema, the items
# written before it exists, one Query on the index (expression, names,
# values) and the keys it returns. The table's hash key is `pk` unless the
# shape names another.
SHAPES = {
    "dollar_hash": {
        "definitions": [("$abc", "S")],
        "key_schema": [("$abc", "HASH")],
        "items": [{"pk": _s(f"k{i}"), "$abc": _s(f"g{i % 2}")} for i in range(3)],
        "query": ("#a = :v", {"#a": "$abc"}, {":v": _s("g0")}),
        "query_keys": ["k0", "k2"],
    },
    "dollar_range": {
        "definitions": [("h", "S"), ("$r", "S")],
        "key_schema": [("h", "HASH"), ("$r", "RANGE")],
        "items": [{"pk": _s(f"k{i}"), "h": _s("h0"), "$r": _s(f"r{i}")} for i in range(3)],
        "query": ("h = :h AND #r > :lo", {"#r": "$r"}, {":h": _s("h0"), ":lo": _s("r0")}),
        "query_keys": ["k1", "k2"],
    },
    "other_dollar": {
        "definitions": [("g", "S")],
        "key_schema": [("g", "HASH")],
        "items": [
            {"pk": _s(f"k{i}"), "g": _s(f"g{i % 2}"), "$x": _s("x")} for i in range(3)
        ],
        "query": ("#g = :v", {"#g": "g"}, {":v": _s("g0")}),
        "query_keys": ["k0", "k2"],
    },
    "operator_names": {
        "hash": "$eq",
        "definitions": [("$ne", "S")],
        "key_schema": [("$ne", "HASH")],
        "items": [{"$eq": _s(f"k{i}"), "$ne": _s(f"g{i % 2}")} for i in range(3)],
        "query": ("#n = :v", {"#n": "$ne"}, {":v": _s("g0")}),
        "query_keys": ["k0", "k2"],
        "scan_keys": ["k0", "k1", "k2"],
    },
}


def _wait_built(client, table_name: str) -> None:
    """Wait until the table and every GSI are ACTIVE and none is backfilling."""
    deadline = time.monotonic() + TIMEOUT_S
    while True:
        table = client.describe_table(TableName=table_name)["Table"]
        gsis = table.get("GlobalSecondaryIndexes", [])
        if table["TableStatus"] == "ACTIVE" and all(
            g.get("IndexStatus") == "ACTIVE" and not g.get("Backfilling") for g in gsis
        ):
            return
        statuses = [g.get("IndexStatus") for g in gsis]
        assert time.monotonic() < deadline, (
            f"{table_name} not built in {TIMEOUT_S}s; index status {statuses}"
        )
        time.sleep(_poll_interval() * 25)


@pytest.mark.parametrize("shape_name", sorted(SHAPES))
def test_gsi_backfills_items_with_dollar_names(dynamodb_client, shape_name):
    shape = SHAPES[shape_name]
    hash_key = shape.get("hash", "pk")
    name = f"extenddb-test-gsi-dollar-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": hash_key, "AttributeType": "S"}],
        KeySchema=[{"AttributeName": hash_key, "KeyType": "HASH"}],
    )
    try:
        wait_for_active(dynamodb_client, name)
        for item in shape["items"]:
            dynamodb_client.put_item(TableName=name, Item=item)
        dynamodb_client.update_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": hash_key, "AttributeType": "S"}]
            + [{"AttributeName": a, "AttributeType": t} for a, t in shape["definitions"]],
            GlobalSecondaryIndexUpdates=[
                {
                    "Create": {
                        "IndexName": INDEX,
                        "KeySchema": [
                            {"AttributeName": a, "KeyType": k} for a, k in shape["key_schema"]
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }
            ],
        )
        _wait_built(dynamodb_client, name)

        expression, names, values = shape["query"]
        resp = dynamodb_client.query(
            TableName=name,
            IndexName=INDEX,
            KeyConditionExpression=expression,
            ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )
        assert sorted(i[hash_key]["S"] for i in resp["Items"]) == shape["query_keys"]
        # Every projected attribute, `$` names included, comes back.
        by_key = {i[hash_key]["S"]: i for i in shape["items"]}
        for item in resp["Items"]:
            assert item == by_key[item[hash_key]["S"]]
        if "scan_keys" in shape:
            # The index holds every measured item; none was left out.
            scanned = dynamodb_client.scan(TableName=name, IndexName=INDEX)["Items"]
            assert sorted(i[hash_key]["S"] for i in scanned) == shape["scan_keys"]
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass
        else:
            wait_for_deleted(dynamodb_client, name, timeout=TIMEOUT_S)
