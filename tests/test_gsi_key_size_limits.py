# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A secondary index key value over 2048 bytes (HASH) or 1024 bytes (RANGE).

DynamoDB refuses a write that would put such a value into a global or local
secondary index, and leaves an item that already holds one out of a GSI it
builds over existing items, by UpdateTable and by a restore. Measured on
DynamoDB in us-east-1 on 2026-12-13, two runs or more of each shape:

- A table keyed on `pk` holds H0 (`g` of 2048 bytes), H1 (`g` of 2049), S0
  (`s` of 1024), S1 (`s` of 1025), B0 (`b` of 2048 bytes), B1 (`b` of 2049)
  and OK. After UpdateTable adds `gsiH` (`g`), `gsiR` (`h`, `s`) and `gsiB`
  (`b`), and after a restore of a backup, `gsiH` holds every item but H1,
  `gsiR` every item but S1 and `gsiB` holds B0 alone. The restored table
  keeps all seven items.
- An UpdateItem on H1 that leaves `g` alone answers `The update expression
  attempted to update the secondary index key beyond allowed size limits`;
  one that sets `g` within the limit, or removes `s` from S1, is served.
- PutItem, BatchWriteItem, TransactWriteItems and PartiQL writes refuse an
  over-limit value with the sentences pinned below.
- An UpdateItem with only `Key` on H1 is served and leaves H1 out of `gsiH`,
  and on an item in `gsiH` leaves it in (scans at 3, 6, 9 and 12 s, two runs
  on 2026-12-14). On an absent item it creates the key-only item, and is
  refused with `Schema violation` when a GSI keys the 1500-byte table key as
  its RANGE key.
- A TransactWriteItems Update made only of `REMOVE` or `DELETE` on an absent
  item whose 1500-byte table key a GSI keys as its RANGE key is served (four
  runs on 2026-12-14); one that sets an attribute is cancelled.
"""

from __future__ import annotations

import time
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, _poll_interval, wait_for_active, wait_for_deleted

TIMEOUT_S = 1800.0 if _is_real_dynamodb() else 120.0
SIZE = "One or more parameter values were invalid: Size limit exceeded for Index Key"
COMPUTED = "The update expression attempted to update the secondary index key beyond allowed size limits"
SMALL = {"S": "v"}


def _s(n: int) -> dict:
    return {"S": "x" * n}


def _b(n: int) -> dict:
    return {"B": b"\x02" * n}


def _over(attr: str, size: int, limit: int, index: str) -> str:
    return f"{SIZE} {attr} Actual Size: {size} bytes Max Size: {limit} bytes IndexName: {index}"


def _gsi(name: str, *keys: tuple[str, str]) -> dict:
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": a, "KeyType": k} for a, k in keys],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
    }


def _defs(*pairs: tuple[str, str]) -> list[dict]:
    return [{"AttributeName": a, "AttributeType": t} for a, t in pairs]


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


def _scan_keys(client, table_name: str, index: str | None = None) -> list[str]:
    items: list[dict] = []
    kwargs = {"TableName": table_name}
    if index:
        kwargs["IndexName"] = index
    while True:
        resp = client.scan(**kwargs)
        items.extend(resp["Items"])
        if "LastEvaluatedKey" not in resp:
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return sorted(i["pk"]["S"] for i in items)


def _wait_for_key(client, table_name: str, index: str, pk: str) -> None:
    deadline = time.monotonic() + TIMEOUT_S
    while pk not in _scan_keys(client, table_name, index):
        assert time.monotonic() < deadline, f"{pk} not in {index} in {TIMEOUT_S}s"
        time.sleep(_poll_interval() * 5)


def _drop_table(client, name: str) -> None:
    try:
        client.delete_table(TableName=name)
    except client.exceptions.ResourceNotFoundException:
        return
    wait_for_deleted(client, name, timeout=TIMEOUT_S)


def _refused(call, **kwargs) -> ClientError:
    with pytest.raises(ClientError) as info:
        call(**kwargs)
    return info.value


def _message(err: ClientError) -> tuple[str, str]:
    return err.response["Error"]["Code"], err.response["Error"]["Message"]


# ---------------------------------------------------------------------------
# Backfill and restore
# ---------------------------------------------------------------------------

def _seed(pk: str, **attrs) -> dict:
    item = {"pk": {"S": pk}, "g": SMALL, "h": SMALL, "s": SMALL}
    item.update(attrs)
    return item


SEED = [
    _seed("H0", g=_s(2048)),
    _seed("H1", g=_s(2049)),
    _seed("S0", s=_s(1024)),
    _seed("S1", s=_s(1025)),
    _seed("OK"),
    _seed("B0", b=_b(2048)),
    _seed("B1", b=_b(2049)),
]
BUILT_INDEXES = {
    "gsiH": (("g", "HASH", "S"),),
    "gsiR": (("h", "HASH", "S"), ("s", "RANGE", "S")),
    "gsiB": (("b", "HASH", "B"),),
}
INDEXED = {
    "gsiH": ["B0", "B1", "H0", "OK", "S0", "S1"],
    "gsiR": ["B0", "B1", "H0", "H1", "OK", "S0"],
    "gsiB": ["B0"],
}
ALL_KEYS = sorted(i["pk"]["S"] for i in SEED)


@pytest.fixture(scope="module")
def built(dynamodb_client):
    """A table whose items predate its three GSIs."""
    name = f"extenddb-test-gsi-key-size-{uuid.uuid4().hex[:8]}"
    definitions = _defs(("pk", "S"))
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=definitions,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    )
    try:
        wait_for_active(dynamodb_client, name)
        for item in SEED:
            dynamodb_client.put_item(TableName=name, Item=item)
        for index, keys in BUILT_INDEXES.items():
            for attr, _, kind in keys:
                if attr not in [d["AttributeName"] for d in definitions]:
                    definitions = definitions + _defs((attr, kind))
            dynamodb_client.update_table(
                TableName=name,
                AttributeDefinitions=definitions,
                GlobalSecondaryIndexUpdates=[
                    {"Create": _gsi(index, *[(a, k) for a, k, _ in keys])}
                ],
            )
            _wait_built(dynamodb_client, name)
        yield name
    finally:
        _drop_table(dynamodb_client, name)


def _assert_built(client, name: str) -> None:
    for index, keys in INDEXED.items():
        assert _scan_keys(client, name, index) == keys, index
    assert _scan_keys(client, name) == ALL_KEYS


def test_backfill_leaves_out_an_over_limit_key(dynamodb_client, built):
    _assert_built(dynamodb_client, built)


def test_restore_leaves_out_an_over_limit_key(dynamodb_client, built):
    arn = dynamodb_client.create_backup(TableName=built, BackupName=f"{built}-bkp")[
        "BackupDetails"
    ]["BackupArn"]
    target = f"{built}-r"
    try:
        deadline = time.monotonic() + TIMEOUT_S
        while (
            dynamodb_client.describe_backup(BackupArn=arn)["BackupDescription"][
                "BackupDetails"
            ]["BackupStatus"]
            != "AVAILABLE"
        ):
            assert time.monotonic() < deadline, f"backup {arn} not AVAILABLE"
            time.sleep(_poll_interval() * 25)
        dynamodb_client.restore_table_from_backup(TargetTableName=target, BackupArn=arn)
        _wait_built(dynamodb_client, target)
        _assert_built(dynamodb_client, target)
    finally:
        _drop_table(dynamodb_client, target)
        dynamodb_client.delete_backup(BackupArn=arn)


def test_update_of_an_item_already_over_the_limit(dynamodb_client, built):
    """Runs after the backfill and restore tests, which read the seeded items."""
    for pk in ("H1", "S1", "B1"):
        err = _refused(
            dynamodb_client.update_item,
            TableName=built,
            Key={"pk": {"S": pk}},
            UpdateExpression="SET o = :o",
            ExpressionAttributeValues={":o": SMALL},
        )
        assert _message(err) == ("ValidationException", COMPUTED), pk
    # The legacy AttributeUpdates form gets another answer for the same item.
    for updates in (
        {"o": {"Action": "PUT", "Value": SMALL}},
        {"n": {"Action": "ADD", "Value": {"N": "1"}}},
    ):
        err = _refused(
            dynamodb_client.update_item,
            TableName=built,
            Key={"pk": {"S": "H1"}},
            AttributeUpdates=updates,
        )
        assert _message(err) == ("ValidationException", "Schema violation"), updates
    # A request that updates nothing is served and leaves the index rows as
    # they are: H1 stays out of gsiH and OK stays in it. F1 is written after
    # them, so once gsiH shows F1 it shows what the two requests did.
    for pk in ("H1", "OK"):
        dynamodb_client.update_item(TableName=built, Key={"pk": {"S": pk}})
    dynamodb_client.put_item(TableName=built, Item={"pk": {"S": "F1"}, "g": SMALL})
    _wait_for_key(dynamodb_client, built, "gsiH", "F1")
    assert _scan_keys(dynamodb_client, built, "gsiH") == sorted(INDEXED["gsiH"] + ["F1"])
    # A failing condition is reported first.
    err = _refused(
        dynamodb_client.update_item,
        TableName=built,
        Key={"pk": {"S": "H1"}},
        UpdateExpression="SET o = :o",
        ConditionExpression="attribute_exists(nope)",
        ExpressionAttributeValues={":o": SMALL},
    )
    assert err.response["Error"]["Code"] == "ConditionalCheckFailedException"
    dynamodb_client.update_item(
        TableName=built, Key={"pk": {"S": "S1"}}, UpdateExpression="REMOVE s"
    )
    dynamodb_client.update_item(
        TableName=built,
        Key={"pk": {"S": "H1"}},
        UpdateExpression="SET g = :g",
        ExpressionAttributeValues={":g": SMALL},
    )
    _wait_for_key(dynamodb_client, built, "gsiH", "H1")


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def table(dynamodb_client):
    """GSIs of single, composite, binary and multi-attribute keys, and an LSI."""
    name = f"extenddb-test-gsi-key-size-w-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=_defs(
            ("pk", "S"), ("sk", "S"), ("g", "S"), ("h", "S"), ("s", "S"),
            ("b", "B"), ("m1", "S"), ("m2", "S"), ("l", "S"),
        ),
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        LocalSecondaryIndexes=[_gsi("lsiL", ("pk", "HASH"), ("l", "RANGE"))],
        GlobalSecondaryIndexes=[
            _gsi("gsiH", ("g", "HASH")),
            _gsi("gsiR", ("h", "HASH"), ("s", "RANGE")),
            _gsi("gsiB", ("b", "HASH")),
            _gsi("gsiM", ("m1", "HASH"), ("m2", "HASH")),
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        _drop_table(dynamodb_client, name)


def _key(pk: str) -> dict:
    return {"pk": {"S": pk}, "sk": {"S": "s"}}


def _item(pk: str, **attrs) -> dict:
    item = _key(pk)
    item.update(attrs)
    return item


PUT_REFUSALS = {
    "hash": (dict(g=_s(2049)), _over("g", 2049, 2048, "gsiH")),
    "utf8_bytes": (dict(g={"S": "é" * 1025}), _over("g", 2050, 2048, "gsiH")),
    "range_without_hash": (dict(s=_s(1025)), _over("s", 1025, 1024, "gsiR")),
    "binary": (dict(b=_b(2049)), _over("b", 2049, 2048, "gsiB")),
    "lsi_range": (dict(l=_s(1025)), _over("l", 1025, 1024, "lsiL")),
    "multi_attribute": (
        dict(m1=_s(1025), m2=_s(1025)),
        "One or more parameter values were invalid: Aggregate size for HASH key attributes "
        "[m1, m2] of index gsiM has exceeded limit 2048 bytes, with actual size 2050 bytes",
    ),
    "size_before_a_wrong_type": (dict(b=SMALL, g=_s(2049)), _over("g", 2049, 2048, "gsiH")),
    "size_before_an_empty_key": (
        dict(g={"S": ""}, h=SMALL, s=_s(1025)),
        _over("s", 1025, 1024, "gsiR"),
    ),
    "index_name_order": (dict(g=_s(2049), s=_s(1025)), _over("g", 2049, 2048, "gsiH")),
}


@pytest.mark.parametrize("case", sorted(PUT_REFUSALS))
def test_put_item_refuses_an_over_limit_key(dynamodb_client, table, case):
    attrs, message = PUT_REFUSALS[case]
    err = _refused(dynamodb_client.put_item, TableName=table, Item=_item(f"p-{case}", **attrs))
    assert _message(err) == ("ValidationException", message)


def test_put_item_refuses_ahead_of_a_failing_condition(dynamodb_client, table):
    err = _refused(
        dynamodb_client.put_item,
        TableName=table,
        Item=_item("pc", g=_s(2049)),
        ConditionExpression="attribute_exists(nope)",
    )
    assert _message(err) == ("ValidationException", _over("g", 2049, 2048, "gsiH"))


def test_values_at_the_limits_are_indexed(dynamodb_client, table):
    dynamodb_client.put_item(TableName=table, Item=_item("at-g", g=_s(2048)))
    dynamodb_client.put_item(TableName=table, Item=_item("at-b", b=_b(2048)))
    dynamodb_client.put_item(TableName=table, Item=_item("at-l", l=_s(1024)))
    dynamodb_client.put_item(TableName=table, Item=_item("at-s", h=SMALL, s=_s(1024)))
    # Index reads are eventually consistent, so wait for each row.
    _wait_for_key(dynamodb_client, table, "gsiH", "at-g")
    _wait_for_key(dynamodb_client, table, "gsiB", "at-b")
    _wait_for_key(dynamodb_client, table, "lsiL", "at-l")
    _wait_for_key(dynamodb_client, table, "gsiR", "at-s")


def test_batch_write_item_checks_the_type_first(dynamodb_client, table):
    err = _refused(
        dynamodb_client.batch_write_item,
        RequestItems={table: [{"PutRequest": {"Item": _item("bw1", g=_s(2049))}}]},
    )
    assert _message(err) == ("ValidationException", _over("g", 2049, 2048, "gsiH"))
    err = _refused(
        dynamodb_client.batch_write_item,
        RequestItems={table: [{"PutRequest": {"Item": _item("bw2", b=SMALL, g=_s(2049))}}]},
    )
    assert _message(err) == (
        "ValidationException",
        "One or more parameter values were invalid: Type mismatch for Index Key b "
        "Expected: B Actual: S IndexName: gsiB",
    )
    err = _refused(
        dynamodb_client.batch_write_item,
        RequestItems={table: [{"PutRequest": {"Item": _item("bw3", b={"B": b""}, g=_s(2049))}}]},
    )
    assert _message(err) == ("ValidationException", _over("g", 2049, 2048, "gsiH"))


def test_update_item_literal_operand(dynamodb_client, table):
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key=_key("u1"),
        UpdateExpression="SET g = :g",
        ConditionExpression="attribute_exists(nope)",
        ExpressionAttributeValues={":g": _s(2049)},
    )
    assert _message(err) == ("ValidationException", _over("g", 2049, 2048, "gsiH"))
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key=_key("u2"),
        UpdateExpression="SET m1 = :a, m2 = :b",
        ExpressionAttributeValues={":a": _s(2049), ":b": SMALL},
    )
    assert _message(err) == (
        "ValidationException",
        "One or more parameter values were invalid: Aggregate size for HASH key attributes "
        "[m1, m2] of index gsiM has exceeded limit 2048 bytes, with actual size 2050 bytes",
    )
    # A literal of the wrong type is reported ahead of an over-limit literal.
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key=_key("u3"),
        UpdateExpression="SET g = :g, b = :s",
        ExpressionAttributeValues={":g": _s(2049), ":s": SMALL},
    )
    assert _message(err) == (
        "ValidationException",
        "One or more parameter values were invalid: Type mismatch for Index Key b "
        "Expected: B Actual: S IndexName: gsiB",
    )


def test_update_item_computed_value(dynamodb_client, table):
    dynamodb_client.put_item(TableName=table, Item=_item("x1", big=_s(2049)))
    err = _refused(
        dynamodb_client.update_item, TableName=table, Key=_key("x1"), UpdateExpression="SET g = big"
    )
    assert _message(err) == ("ValidationException", COMPUTED)
    # A literal inside if_not_exists is known only once the statement is applied.
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key=_key("x1"),
        UpdateExpression="SET g = if_not_exists(g, :g)",
        ExpressionAttributeValues={":g": _s(2049)},
    )
    assert _message(err) == ("ValidationException", COMPUTED)
    err = _refused(
        dynamodb_client.update_item,
        TableName=table,
        Key=_key("x1"),
        UpdateExpression="SET g = big",
        ConditionExpression="attribute_exists(nope)",
    )
    assert err.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_update_item_legacy_attribute_updates(dynamodb_client, table):
    cases = {
        "g": (_s(2049), "Size of hashkey has exceeded the maximum size limit of2048 bytes"),
        "s": (_s(1025), "Aggregated size of all range keys has exceeded the size limit of 1024 bytes"),
    }
    for attr, (value, sentence) in cases.items():
        err = _refused(
            dynamodb_client.update_item,
            TableName=table,
            Key=_key(f"lg-{attr}"),
            AttributeUpdates={attr: {"Action": "PUT", "Value": value}},
        )
        assert _message(err) == (
            "ValidationException",
            f"One or more parameter values were invalid: {sentence}",
        ), attr


@pytest.fixture(scope="module")
def keyed(dynamodb_client):
    """A table whose HASH key `pk` is the RANGE key of GSI `gsiR`."""
    name = f"extenddb-test-gsi-key-size-k-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=_defs(("pk", "S"), ("h", "S")),
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[_gsi("gsiR", ("h", "HASH"), ("pk", "RANGE"))],
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        _drop_table(dynamodb_client, name)


def _reasons(err: ClientError) -> list[tuple[str, str | None]]:
    assert err.response["Error"]["Code"] == "TransactionCanceledException"
    return [(r["Code"], r.get("Message")) for r in err.response["CancellationReasons"]]


def test_transact_write_items(dynamodb_client, table, keyed):
    err = _refused(
        dynamodb_client.transact_write_items,
        TransactItems=[
            {"ConditionCheck": {"TableName": table, "Key": _key("nope"),
                                "ConditionExpression": "attribute_exists(pk)"}},
            {"Put": {"TableName": table, "Item": _item("tw1", b=SMALL, g=_s(2049))}},
        ],
    )
    assert _reasons(err) == [("None", None), ("ValidationError", _over("g", 2049, 2048, "gsiH"))]
    err = _refused(
        dynamodb_client.transact_write_items,
        TransactItems=[{"Update": {
            "TableName": table, "Key": _key("tw2"), "UpdateExpression": "SET s = :v",
            "ExpressionAttributeValues": {":v": _s(1025)}}}],
    )
    assert _reasons(err) == [("ValidationError", _over("s", 1025, 1024, "gsiR"))]
    dynamodb_client.put_item(TableName=table, Item=_item("tw3", big=_s(2049)))
    err = _refused(
        dynamodb_client.transact_write_items,
        TransactItems=[{"Update": {
            "TableName": table, "Key": _key("tw3"), "UpdateExpression": "SET g = big"}}],
    )
    assert _reasons(err) == [("ValidationError", COMPUTED)]
    # A 1500-byte table key is over the RANGE limit of gsiR. An Update made
    # only of REMOVE or DELETE on the absent item writes nothing and is
    # served; one that sets an attribute creates the item and is cancelled.
    key = {"pk": _s(1500)}
    for update in (
        {"UpdateExpression": "REMOVE x"},
        {"UpdateExpression": "DELETE ss :v", "ExpressionAttributeValues": {":v": {"SS": ["a"]}}},
    ):
        dynamodb_client.transact_write_items(
            TransactItems=[{"Update": {"TableName": keyed, "Key": key, **update}}]
        )
    err = _refused(
        dynamodb_client.transact_write_items,
        TransactItems=[{"Update": {
            "TableName": keyed, "Key": key, "UpdateExpression": "SET o = :o",
            "ExpressionAttributeValues": {":o": SMALL}}}],
    )
    assert _reasons(err) == [("ValidationError", COMPUTED)]
    assert "Item" not in dynamodb_client.get_item(TableName=keyed, Key=key, ConsistentRead=True)


def test_update_with_no_update_of_an_absent_item(dynamodb_client, keyed):
    """An update with only Key creates the key-only item, so its key is sized."""
    key = {"pk": _s(1500)}
    err = _refused(dynamodb_client.update_item, TableName=keyed, Key=key)
    assert _message(err) == ("ValidationException", "Schema violation")
    assert "Item" not in dynamodb_client.get_item(TableName=keyed, Key=key, ConsistentRead=True)
    key = {"pk": {"S": "kq"}}
    dynamodb_client.update_item(TableName=keyed, Key=key)
    assert dynamodb_client.get_item(TableName=keyed, Key=key, ConsistentRead=True)["Item"] == key


def test_partiql_writes(dynamodb_client, table):
    big = "x" * 2049
    err = _refused(
        dynamodb_client.execute_statement,
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'pq1', 'sk': 's', 'g': '{big}'}}",
    )
    assert _message(err) == ("ValidationException", _over("g", 2049, 2048, "gsiH"))
    # An INSERT reports a wrong-typed key ahead of an over-limit one.
    err = _refused(
        dynamodb_client.execute_statement,
        Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'pq3', 'sk': 's', 'b': 'v', 'g': '{big}'}}",
    )
    assert _message(err) == (
        "ValidationException",
        "One or more parameter values were invalid: Type mismatch for Index Key b "
        "Expected: B Actual: S IndexName: gsiB",
    )
    dynamodb_client.put_item(TableName=table, Item=_item("pq2", big=_s(2049)))
    err = _refused(
        dynamodb_client.execute_statement,
        Statement=f"UPDATE \"{table}\" SET g = '{big}' WHERE pk = 'pq2' AND sk = 's'",
    )
    assert _message(err) == ("ValidationException", _over("g", 2049, 2048, "gsiH"))
    err = _refused(
        dynamodb_client.execute_statement,
        Statement=f"UPDATE \"{table}\" SET g = big WHERE pk = 'pq2' AND sk = 's'",
    )
    assert _message(err) == ("ValidationException", COMPUTED)


def test_nothing_refused_was_written(dynamodb_client, table):
    """Runs last in the module: only the seeded and at-limit items are stored."""
    stored = set(_scan_keys(dynamodb_client, table))
    assert stored <= {"at-g", "at-b", "at-l", "at-s", "x1", "tw3", "pq2"}, stored
