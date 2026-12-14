# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""How a secondary index key value over the size limits is sized, and which
index a write names when the item is over the limits of more than one.

Measured on DynamoDB in us-east-1 on 2026-12-13, two runs of each shape:

- A value is sized as the item size counts it: a number by its base-100
  digit pairs, a set, a list or a map by its whole size. A write that checks
  the sizes ahead of the types (PutItem) refuses such a value over the limit
  for its size; one within the limit gets the type sentence.
- PutItem, UpdateItem and TransactWriteItems name the first faulty index in
  name order. BatchWriteItem, ExecuteStatement, BatchExecuteStatement and
  ExecuteTransaction name the first in the order of a hash of the index name
  (`validation::IndexKeyOrder::NameHash`). On the table below that order is
  gsiM, zzP, zzR, aaH, gsiH.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active, wait_for_deleted

SIZE = "One or more parameter values were invalid: Size limit exceeded for Index Key"
AGGREGATE = (
    "One or more parameter values were invalid: Aggregate size for HASH key attributes "
    "[m1, m2] of index gsiM has exceeded limit 2048 bytes, with actual size {} bytes"
)
BIG = "x" * 2049


def _s(n: int) -> dict:
    return {"S": "x" * n}


def _over(attr: str, size: int, limit: int, index: str) -> str:
    return f"{SIZE} {attr} Actual Size: {size} bytes Max Size: {limit} bytes IndexName: {index}"


def _gsi(name: str, *keys: tuple[str, str]) -> dict:
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": a, "KeyType": k} for a, k in keys],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
    }


def _refused(call, **kwargs) -> ClientError:
    with pytest.raises(ClientError) as info:
        call(**kwargs)
    return info.value


def _message(err: ClientError) -> tuple[str, str]:
    return err.response["Error"]["Code"], err.response["Error"]["Message"]


def _reasons(err: ClientError) -> list[tuple[str, str | None]]:
    return [(r["Code"], r.get("Message")) for r in err.response["CancellationReasons"]]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    name = f"extenddb-test-gsi-key-size-o-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": a, "AttributeType": "S"}
            for a in ("pk", "a", "p", "g", "r", "m1", "m2")
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            _gsi("aaH", ("a", "HASH")),
            _gsi("gsiH", ("g", "HASH")),
            _gsi("gsiM", ("m1", "HASH"), ("m2", "HASH")),
            _gsi("zzP", ("p", "HASH")),
            _gsi("zzR", ("r", "HASH"), ("g", "RANGE")),
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


@pytest.mark.parametrize("number,size", [
    ("1", 2051), ("150", 2052), ("15000", 2052), ("-1.5E+10", 2053), ("0.015", 2052),
    ("123456789012", 2056), ("1E+125", 2051), ("-1234567890123456789012345678901234567.8", 2070),
])
def test_a_number_is_sized_by_its_digit_pairs(dynamodb_client, table, number, size):
    # m2 is declared S: the service sizes a key value whatever its type, and
    # PutItem checks the sizes ahead of the types.
    err = _refused(
        dynamodb_client.put_item,
        TableName=table,
        Item={"pk": {"S": f"n{number}"}, "m1": _s(2049), "m2": {"N": number}},
    )
    assert _message(err) == ("ValidationException", AGGREGATE.format(size))


@pytest.mark.parametrize("value,size", [
    pytest.param({"SS": [BIG]}, 2049, id="string-set"),
    pytest.param({"SS": ["x" * 1025, "y" * 1025]}, 2050, id="string-set-of-two"),
    pytest.param({"M": {"a": _s(2049)}}, 2054, id="map"),
    pytest.param({"L": [_s(2049)]}, 2053, id="list"),
    pytest.param({"BS": [b"y" * 2049]}, 2049, id="binary-set"),
])
def test_a_set_list_or_map_is_sized_by_its_whole_size(dynamodb_client, table, value, size):
    err = _refused(
        dynamodb_client.put_item, TableName=table, Item={"pk": {"S": "ns"}, "g": value}
    )
    assert _message(err) == ("ValidationException", _over("g", size, 2048, "gsiH"))


def test_a_set_within_the_limit_or_on_a_type_first_path_is_a_type_fault(dynamodb_client, table):
    # `a` is a key of aaH only, so the type fault names one index on every path.
    mismatch = (
        "ValidationException",
        "One or more parameter values were invalid: Type mismatch for Index Key a "
        "Expected: S Actual: SS IndexName: aaH",
    )
    err = _refused(
        dynamodb_client.put_item, TableName=table, Item={"pk": {"S": "ns"}, "a": {"SS": ["x"]}}
    )
    assert _message(err) == mismatch
    err = _refused(
        dynamodb_client.batch_write_item,
        RequestItems={table: [{"PutRequest": {"Item": {"pk": {"S": "nb"}, "a": {"SS": [BIG]}}}}]},
    )
    assert _message(err) == mismatch
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key={"pk": {"S": "nu"}},
        UpdateExpression="SET a = :v",
        ExpressionAttributeValues={":v": {"SS": [BIG]}},
    )
    assert _message(err) == mismatch


# Two shapes: `a` and `p` of 2049 bytes (two HASH-only indexes), and `g` of
# 2049 bytes (over the HASH limit of gsiH and the RANGE limit of zzR).
BY_NAME = {"ap": _over("a", 2049, 2048, "aaH"), "g": _over("g", 2049, 2048, "gsiH")}
BY_HASH = {"ap": _over("p", 2049, 2048, "zzP"), "g": _over("g", 2049, 1024, "zzR")}
ATTRS = {"ap": ("a", "p"), "g": ("g",)}


def _item(pk: str, shape: str) -> dict:
    item = {"pk": {"S": pk}}
    item.update({a: {"S": BIG} for a in ATTRS[shape]})
    return item


def _literal(pk: str, shape: str) -> str:
    return "{" + ", ".join([f"'pk': '{pk}'"] + [f"'{a}': '{BIG}'" for a in ATTRS[shape]]) + "}"


def _sets(shape: str) -> str:
    return ", ".join(f"{a} = '{BIG}'" for a in ATTRS[shape])


@pytest.mark.parametrize("shape", sorted(ATTRS))
def test_classic_writes_name_the_first_index_by_name(dynamodb_client, table, shape):
    err = _refused(dynamodb_client.put_item, TableName=table, Item=_item("o1", shape))
    assert _message(err) == ("ValidationException", BY_NAME[shape])
    attrs = ATTRS[shape]
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key={"pk": {"S": "o2"}},
        UpdateExpression="SET " + ", ".join(f"{a} = :{a}" for a in attrs),
        ExpressionAttributeValues={f":{a}": {"S": BIG} for a in attrs},
    )
    assert _message(err) == ("ValidationException", BY_NAME[shape])
    err = _refused(
        dynamodb_client.transact_write_items,
        TransactItems=[{"Put": {"TableName": table, "Item": _item("o3", shape)}}],
    )
    assert _reasons(err) == [("ValidationError", BY_NAME[shape])]


@pytest.mark.parametrize("shape", sorted(ATTRS))
def test_batch_and_partiql_writes_name_the_first_index_by_name_hash(
    dynamodb_client, table, shape
):
    err = _refused(
        dynamodb_client.batch_write_item,
        RequestItems={table: [{"PutRequest": {"Item": _item("h1", shape)}}]},
    )
    assert _message(err) == ("ValidationException", BY_HASH[shape])
    err = _refused(
        dynamodb_client.execute_statement,
        Statement=f"INSERT INTO \"{table}\" VALUE {_literal('h2', shape)}",
    )
    assert _message(err) == ("ValidationException", BY_HASH[shape])
    err = _refused(
        dynamodb_client.execute_statement,
        Statement=f"UPDATE \"{table}\" SET {_sets(shape)} WHERE pk = 'h3'",
    )
    assert _message(err) == ("ValidationException", BY_HASH[shape])
    got = dynamodb_client.batch_execute_statement(Statements=[
        {"Statement": f"INSERT INTO \"{table}\" VALUE {_literal('h4', shape)}"},
        {"Statement": f"UPDATE \"{table}\" SET {_sets(shape)} WHERE pk = 'h5'"},
    ])["Responses"]
    assert [(r["Error"]["Code"], r["Error"]["Message"]) for r in got] == [
        ("ValidationError", BY_HASH[shape])] * 2
    err = _refused(
        dynamodb_client.execute_transaction,
        TransactStatements=[
            {"Statement": f"INSERT INTO \"{table}\" VALUE {_literal('h6', shape)}"},
            {"Statement": f"UPDATE \"{table}\" SET {_sets(shape)} WHERE pk = 'h7'"},
        ],
    )
    assert _reasons(err) == [("ValidationError", BY_HASH[shape])] * 2


PATH = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' "
    "are not allowed: Key: r"
)


def test_a_literal_over_the_limit_comes_before_a_path_into_a_key(dynamodb_client, table):
    """Measured on DynamoDB in us-east-1 on 2026-12-14, two runs of each shape.
    `r` is the HASH key of zzR, so `r.x` is a path into a key attribute."""
    over = _over("a", 2049, 2048, "aaH")
    values = {":big": {"S": BIG}, ":v": {"S": "v"}}
    for update, condition in [
        ("SET a = :big, r.x = :v", None),
        ("SET r.x = :v, a = :big", None),
        ("SET a = :big", "r.x = :v"),
        ("SET a = :big, note = if_not_exists(r.x, :v)", None),
        ("SET a = :big REMOVE r.x", None),
    ]:
        used = update + (condition or "")
        request = {
            "TableName": table,
            "Key": {"pk": {"S": "k1"}},
            "UpdateExpression": update,
            "ExpressionAttributeValues": {k: v for k, v in values.items() if k in used},
        }
        if condition:
            request["ConditionExpression"] = condition
        err = _refused(dynamodb_client.update_item, **request)
        assert _message(err) == ("ValidationException", over), update
        err = _refused(dynamodb_client.transact_write_items, TransactItems=[{"Update": request}])
        assert _reasons(err) == [("ValidationError", over)], update
    # A value copied from the item is sized on the written item, after the path.
    copied = {
        "TableName": table,
        "Key": {"pk": {"S": "k1"}},
        "UpdateExpression": "SET a = src, r.x = :v",
        "ExpressionAttributeValues": {":v": {"S": "v"}},
    }
    err = _refused(dynamodb_client.update_item, **copied)
    assert _message(err) == ("ValidationException", PATH)
    err = _refused(dynamodb_client.transact_write_items, TransactItems=[{"Update": copied}])
    assert _reasons(err) == [("ValidationError", PATH)]
    # A Put reports an over-limit value in its item ahead of a path in its own
    # condition. In a transaction a key value of the wrong type comes after it.
    mismatch = (
        "One or more parameter values were invalid: Type mismatch for Index Key a "
        "Expected: S Actual: N IndexName: aaH"
    )
    zzp = _over("p", 2049, 2048, "zzP")
    for item, single, transacted in [
        ({"a": {"S": BIG}}, over, over),
        ({"a": {"N": "1"}}, mismatch, PATH),
        ({"a": {"N": "1"}, "p": {"S": BIG}}, zzp, zzp),
    ]:
        put = {
            "TableName": table,
            "Item": {"pk": {"S": "k2"}, **item},
            "ConditionExpression": "r.x = :v",
            "ExpressionAttributeValues": {":v": {"S": "v"}},
        }
        err = _refused(dynamodb_client.put_item, **put)
        assert _message(err) == ("ValidationException", single), item
        err = _refused(dynamodb_client.transact_write_items, TransactItems=[{"Put": put}])
        assert _reasons(err) == [("ValidationError", transacted)], item
    # An over-limit value in an earlier item comes before a path in a later one.
    err = _refused(
        dynamodb_client.transact_write_items,
        TransactItems=[
            {"Put": {"TableName": table, "Item": {"pk": {"S": "k3"}, "a": {"S": BIG}}}},
            {"Update": {
                "TableName": table,
                "Key": {"pk": {"S": "k4"}},
                "UpdateExpression": "SET r.x = :v",
                "ExpressionAttributeValues": {":v": {"S": "v"}},
            }},
        ],
    )
    assert _reasons(err) == [("ValidationError", over), ("None", None)]


def test_nothing_refused_was_written(dynamodb_client, table):
    """Runs last in the module."""
    assert dynamodb_client.scan(TableName=table, ConsistentRead=True)["Items"] == []
