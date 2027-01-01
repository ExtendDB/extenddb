# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Item size on a table with local secondary indexes.

DynamoDB counts each local index entry of an item toward the 409,600-byte item
limit. An item has an entry only when it holds the index sort key. An ``ALL``
entry is the whole item. A ``KEYS_ONLY`` entry is the table partition key and
the index sort key, without the table sort key. An ``INCLUDE`` entry adds the
projected attributes the item holds, a key attribute named there again. An
update counts only the entries it changes, and such an entry holds the table
key, the index sort key and the projected attributes, each once. Measured in
us-east-1 on 2026-12-29, each boundary sent twice, by an accept and refuse pair
either side of the limit.

The item is ``pk`` (42 bytes), ``sk`` (6), ``ls`` (22), ``w`` (2) and ``v``
(1 plus the payload), so it is 73 bytes plus the payload.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import os

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

PUT_WORDING = "Item size has exceeded the maximum allowed size"
UPDATE_WORDING = "Item size to update has exceeded the maximum allowed size"
PK = "p" * 40
SK = "sxxx"
LS = "l" * 20
KEY = {"pk": {"S": PK}, "sk": {"S": SK}}

# MongoDB applies no item-size limit on updates and Cassandra sizes an item
# alone with the put wording, and with its local index entries with the update
# wording; see docs/differences-from-dynamodb.md.
on_default_backends_only = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_BACKEND", "") in {"mongodb", "cassandra"},
    reason="update sizing differs on MongoDB and Cassandra",
)


def _lsi(name, sort, projection):
    return {
        "IndexName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": sort, "KeyType": "RANGE"},
        ],
        "Projection": projection,
    }


def _gsi(hash_key):
    return {
        "IndexName": f"global_{hash_key}",
        "KeySchema": [{"AttributeName": hash_key, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }


def _table(client, *indexes):
    used = {"pk", "sk"} | {k["AttributeName"] for i in indexes for k in i["KeySchema"]}
    # A local index shares the table partition key; a global one here does not.
    lsis = [i for i in indexes if i["KeySchema"][0]["AttributeName"] == "pk"]
    gsis = [i for i in indexes if i["KeySchema"][0]["AttributeName"] != "pk"]
    return scoped_table(
        client,
        attribute_definitions=[{"AttributeName": a, "AttributeType": "S"} for a in sorted(used)],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        **({"LocalSecondaryIndexes": lsis} if lsis else {}),
        **({"GlobalSecondaryIndexes": gsis} if gsis else {}),
    )


def _item(payload, ls=True):
    item = {**KEY, "w": {"S": "z"}, "v": {"S": "x" * payload}}
    if ls:
        item["ls"] = {"S": LS}
    return item


def _refused(call):
    with pytest.raises(ClientError) as exc:
        call()
    return exc.value.response


def _get(client, table, key=KEY):
    return client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")


def _codes(err):
    return [r["Code"] for r in err["CancellationReasons"]]


KEYS_ONLY = _lsi("byls", "ls", {"ProjectionType": "KEYS_ONLY"})
INCLUDE_KEYS = _lsi("byls", "ls", {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["pk", "ls"]})


# (indexes, largest payload PutItem stores), measured on the service.
PUT_LIMITS = {
    "none": ((), 409_527),
    "gsi_only": ((_gsi("w"),), 409_527),
    "keys_only": ((KEYS_ONLY,), 409_463),
    # pk and ls count twice: once as keys, once as projected.
    "include_keys": ((INCLUDE_KEYS,), 409_399),
    "all": ((_lsi("byls", "ls", {"ProjectionType": "ALL"}),), 204_727),
    "include": (
        (_lsi("byls", "ls", {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["w", "absent"]}),),
        409_461,
    ),
    "two": (
        (
            _lsi("narrow", "w", {"ProjectionType": "KEYS_ONLY"}),
            _lsi("byls", "ls", {"ProjectionType": "ALL"}),
        ),
        204_705,
    ),
}


@pytest.mark.parametrize("shape", sorted(PUT_LIMITS))
def test_put_item_counts_each_local_index_entry(dynamodb_client, shape):
    indexes, largest = PUT_LIMITS[shape]
    with _table(dynamodb_client, *indexes) as table:
        dynamodb_client.put_item(TableName=table, Item=_item(largest))
        err = _refused(lambda: dynamodb_client.put_item(TableName=table, Item=_item(largest + 1)))
        assert err["Error"]["Code"] == "ValidationException"
        assert err["Error"]["Message"] == PUT_WORDING
        stored = dynamodb_client.get_item(TableName=table, Key=KEY, ConsistentRead=True)["Item"]
        assert len(stored["v"]["S"]) == largest


@pytest.fixture(scope="module")
def all_table(dynamodb_client):
    with _table(dynamodb_client, _lsi("byls", "ls", {"ProjectionType": "ALL"})) as table:
        yield table


LARGEST_ALL = 204_727
# A value over the limit with its ALL entry in any item of this file.
OVER_ALL = {"S": "x" * (LARGEST_ALL + 10)}


@pytest.mark.parametrize("shape", ["all", "keys_only", "include"])
def test_an_item_without_the_index_sort_key_has_no_entry(dynamodb_client, shape):
    # The item without ls is 51 bytes plus the payload.
    with _table(dynamodb_client, *PUT_LIMITS[shape][0]) as table:
        dynamodb_client.put_item(TableName=table, Item=_item(409_549, ls=False))
        err = _refused(
            lambda: dynamodb_client.put_item(TableName=table, Item=_item(409_550, ls=False))
        )
        assert (err["Error"]["Code"], err["Error"]["Message"]) == ("ValidationException", PUT_WORDING)
        assert len(_get(dynamodb_client, table)["v"]["S"]) == 409_549


def test_batch_write_counts_the_entry(dynamodb_client, all_table):
    put = lambda p: dynamodb_client.batch_write_item(  # noqa: E731
        RequestItems={all_table: [{"PutRequest": {"Item": _item(p)}}]}
    )
    assert put(LARGEST_ALL)["UnprocessedItems"] == {}
    err = _refused(lambda: put(LARGEST_ALL + 1))
    assert (err["Error"]["Code"], err["Error"]["Message"]) == ("ValidationException", PUT_WORDING)


def test_batch_write_is_refused_whole_by_one_entry(dynamodb_client, all_table):
    small = {**_item(1), "sk": {"S": "b1"}}
    err = _refused(
        lambda: dynamodb_client.batch_write_item(
            RequestItems={
                all_table: [
                    {"PutRequest": {"Item": small}},
                    {"PutRequest": {"Item": {**_item(1), "sk": {"S": "b2"}, "v": OVER_ALL}}},
                ]
            }
        )
    )
    assert (err["Error"]["Code"], err["Error"]["Message"]) == ("ValidationException", PUT_WORDING)
    assert _get(dynamodb_client, all_table, {"pk": KEY["pk"], "sk": {"S": "b1"}}) is None


def test_transacted_put_is_cancelled_by_the_entry(dynamodb_client, all_table):
    put = lambda p: dynamodb_client.transact_write_items(  # noqa: E731
        TransactItems=[{"Put": {"TableName": all_table, "Item": _item(p)}}]
    )
    put(LARGEST_ALL)
    err = _refused(lambda: put(LARGEST_ALL + 1))
    assert err["Error"]["Code"] == "TransactionCanceledException"
    assert err["CancellationReasons"] == [{"Code": "ValidationError", "Message": PUT_WORDING}]
    assert len(_get(dynamodb_client, all_table)["v"]["S"]) == LARGEST_ALL


def _put_member(table, sk, **values):
    item = {"pk": {"S": PK}, "sk": {"S": sk}, "ls": {"S": LS}, **values}
    return {"Put": {"TableName": table, "Item": item}}


def test_an_earlier_index_key_type_mismatch_wins_over_the_entry(dynamodb_client, all_table):
    err = _refused(
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                _put_member(all_table, "m1", ls={"N": "1"}),
                _put_member(all_table, "m2", v=OVER_ALL),
            ]
        )
    )
    assert _codes(err) == ["ValidationError", "None"]
    assert err["CancellationReasons"][0]["Message"] == (
        "One or more parameter values were invalid: Type mismatch for Index Key ls "
        "Expected: S Actual: N IndexName: byls"
    )


def test_a_transaction_reports_the_first_put_over_the_limit(dynamodb_client, endpoint_url, all_table):
    err = _refused(
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                _put_member(all_table, "f1", v=OVER_ALL),
                _put_member(all_table, "f2", v={"S": "x"}),
                _put_member(all_table, "f3", v=OVER_ALL),
            ]
        )
    )
    assert err["CancellationReasons"][0] == {"Code": "ValidationError", "Message": PUT_WORDING}
    # The service names one failing member, the first in 17 of 19 sends.
    if endpoint_url:
        assert _codes(err) == ["ValidationError", "None", "None"]


def test_a_put_over_the_limit_after_an_accepted_member_is_reported(
    dynamodb_client, endpoint_url, all_table
):
    err = _refused(
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                _put_member(all_table, "g1", v={"S": "x"}),
                _put_member(all_table, "g2", v=OVER_ALL),
            ]
        )
    )
    assert err["CancellationReasons"][1] == {"Code": "ValidationError", "Message": PUT_WORDING}
    if endpoint_url:
        assert _codes(err) == ["None", "ValidationError"]


def test_partiql_insert_counts_the_entry(dynamodb_client, all_table):
    def insert(p):
        dynamodb_client.delete_item(TableName=all_table, Key=KEY)
        return dynamodb_client.execute_statement(
            Statement=f"INSERT INTO \"{all_table}\" VALUE "
            f"{{'pk': '{PK}', 'sk': '{SK}', 'ls': '{LS}', 'w': 'z', 'v': ?}}",
            Parameters=[{"S": "x" * p}],
        )

    insert(LARGEST_ALL)
    err = _refused(lambda: insert(LARGEST_ALL + 1))
    assert (err["Error"]["Code"], err["Error"]["Message"]) == ("ValidationException", PUT_WORDING)


def test_batch_execute_insert_answers_the_entry_per_statement(dynamodb_client, all_table):
    dynamodb_client.delete_item(TableName=all_table, Key=KEY)
    stmt = f"INSERT INTO \"{all_table}\" VALUE {{'pk': '{PK}', 'sk': ?, 'ls': '{LS}', 'v': ?}}"
    out = dynamodb_client.batch_execute_statement(
        Statements=[
            {"Statement": stmt, "Parameters": [{"S": SK}, OVER_ALL]},
            {"Statement": stmt, "Parameters": [{"S": "e2"}, {"S": "x"}]},
        ]
    )["Responses"]
    assert out[0]["Error"]["Code"] == "ValidationError"
    assert out[0]["Error"]["Message"] == PUT_WORDING
    assert "Error" not in out[1]
    assert _get(dynamodb_client, all_table) is None


def test_execute_transaction_lists_every_insert_over_the_limit(dynamodb_client, all_table):
    stmt = f"INSERT INTO \"{all_table}\" VALUE {{'pk': '{PK}', 'sk': ?, 'ls': '{LS}', 'v': ?}}"
    err = _refused(
        lambda: dynamodb_client.execute_transaction(
            TransactStatements=[
                {"Statement": stmt, "Parameters": [{"S": "t1"}, OVER_ALL]},
                {"Statement": stmt, "Parameters": [{"S": "t2"}, OVER_ALL]},
            ]
        )
    )
    reasons = [(r["Code"], r.get("Message")) for r in err["CancellationReasons"]]
    assert reasons == [("ValidationError", PUT_WORDING)] * 2


@pytest.mark.parametrize("call", ["put_item", "batch_write_item", "execute_statement"])
def test_the_table_key_size_comes_before_the_entry(dynamodb_client, all_table, call):
    # Over the limit only with its entry, and the sort key is over 1,024 bytes.
    long_sk = "s" * 1025
    item = {**_item(204_000), "sk": {"S": long_sk}}
    calls = {
        "put_item": lambda: dynamodb_client.put_item(TableName=all_table, Item=item),
        "batch_write_item": lambda: dynamodb_client.batch_write_item(
            RequestItems={all_table: [{"PutRequest": {"Item": item}}]}
        ),
        "execute_statement": lambda: dynamodb_client.execute_statement(
            Statement=f"INSERT INTO \"{all_table}\" VALUE "
            f"{{'pk': '{PK}', 'sk': ?, 'ls': '{LS}', 'v': ?}}",
            Parameters=[{"S": long_sk}, item["v"]],
        ),
    }
    err = _refused(calls[call])
    assert err["Error"]["Code"] == "ValidationException"
    # A PartiQL INSERT sizes the entry first.
    assert err["Error"]["Message"] == (
        PUT_WORDING
        if call == "execute_statement"
        else "One or more parameter values were invalid: Aggregated size of all range keys "
        "has exceeded the size limit of 1024 bytes"
    )


def _update_item(client, table, p):
    client.put_item(TableName=table, Item=_item(1))
    return client.update_item(
        TableName=table,
        Key=KEY,
        UpdateExpression="SET v = :v",
        ExpressionAttributeValues={":v": {"S": "x" * p}},
    )


def _partiql_update(client, table, p):
    client.put_item(TableName=table, Item=_item(1))
    return client.execute_statement(
        Statement=f"UPDATE \"{table}\" SET v = ? WHERE pk = '{PK}' AND sk = '{SK}'",
        Parameters=[{"S": "x" * p}],
    )


def _attribute_updates(client, table, p):
    client.put_item(TableName=table, Item=_item(1))
    return client.update_item(
        TableName=table,
        Key=KEY,
        AttributeUpdates={"v": {"Action": "PUT", "Value": {"S": "x" * p}}},
    )


def _transacted_update(client, table, p):
    client.put_item(TableName=table, Item=_item(1))
    return client.transact_write_items(
        TransactItems=[
            {
                "Update": {
                    "TableName": table,
                    "Key": KEY,
                    "UpdateExpression": "SET v = :v",
                    "ExpressionAttributeValues": {":v": {"S": "x" * p}},
                }
            }
        ]
    )


UPDATES = [_update_item, _partiql_update, _attribute_updates, _transacted_update]
UPDATE_IDS = ["update_item", "partiql", "attribute_updates", "transacted"]


def _update_refusal(err):
    if err["Error"]["Code"] == "TransactionCanceledException":
        return err["CancellationReasons"]
    return (err["Error"]["Code"], err["Error"]["Message"])


def _update_wording(update):
    if update is _transacted_update:
        return [{"Code": "ValidationError", "Message": UPDATE_WORDING}]
    return ("ValidationException", UPDATE_WORDING)


@on_default_backends_only
@pytest.mark.parametrize("update", UPDATES, ids=UPDATE_IDS)
def test_update_counts_the_entry_of_the_finished_item(dynamodb_client, all_table, update):
    update(dynamodb_client, all_table, LARGEST_ALL)
    err = _refused(lambda: update(dynamodb_client, all_table, LARGEST_ALL + 1))
    assert _update_refusal(err) == _update_wording(update)
    assert len(_get(dynamodb_client, all_table)["v"]["S"]) == 1


@pytest.fixture(scope="module")
def keys_only_table(dynamodb_client):
    with _table(dynamodb_client, KEYS_ONLY) as table:
        yield table


@on_default_backends_only
@pytest.mark.parametrize("update", UPDATES, ids=UPDATE_IDS)
def test_an_update_that_leaves_the_entry_alone_does_not_count_it(
    dynamodb_client, keys_only_table, update
):
    # The item alone may reach the limit, although its entry is 64 bytes.
    update(dynamodb_client, keys_only_table, 409_527)
    assert len(_get(dynamodb_client, keys_only_table)["v"]["S"]) == 409_527
    err = _refused(lambda: update(dynamodb_client, keys_only_table, 409_528))
    assert _update_refusal(err) == _update_wording(update)


@on_default_backends_only
def test_a_small_update_beside_an_unchanged_entry_is_stored(dynamodb_client, keys_only_table):
    largest = PUT_LIMITS["keys_only"][1]
    dynamodb_client.put_item(TableName=keys_only_table, Item=_item(largest))
    dynamodb_client.update_item(
        TableName=keys_only_table,
        Key=KEY,
        UpdateExpression="SET x = :x, ls = :l",
        ExpressionAttributeValues={":x": {"S": "q"}, ":l": {"S": LS}},
    )
    assert _get(dynamodb_client, keys_only_table)["x"] == {"S": "q"}


# The changed entry holds pk (42), sk (6) and ls (22): 70 bytes, so the item
# without ls (51 + payload) takes ls for a payload of 409_457 and no more.
@on_default_backends_only
@pytest.mark.parametrize("shape", ["keys_only", "include_keys"])
def test_a_changed_entry_holds_the_table_key_once(dynamodb_client, shape):
    with _table(dynamodb_client, *PUT_LIMITS[shape][0]) as table:

        def add_ls(p):
            dynamodb_client.put_item(TableName=table, Item=_item(p, ls=False))
            return dynamodb_client.update_item(
                TableName=table,
                Key=KEY,
                UpdateExpression="SET ls = :l",
                ExpressionAttributeValues={":l": {"S": LS}},
            )

        add_ls(409_457)
        assert _get(dynamodb_client, table)["ls"] == {"S": LS}
        err = _refused(lambda: add_ls(409_458))
        assert _update_refusal(err) == ("ValidationException", UPDATE_WORDING)
        assert "ls" not in _get(dynamodb_client, table)


@on_default_backends_only
def test_a_new_item_from_an_update_counts_its_entry(dynamodb_client, keys_only_table):
    def upsert(p):
        dynamodb_client.delete_item(TableName=keys_only_table, Key=KEY)
        return dynamodb_client.update_item(
            TableName=keys_only_table,
            Key=KEY,
            UpdateExpression="SET ls = :l, w = :w, v = :v",
            ExpressionAttributeValues={
                ":l": {"S": LS},
                ":w": {"S": "z"},
                ":v": {"S": "x" * p},
            },
        )

    upsert(409_457)
    err = _refused(lambda: upsert(409_458))
    assert _update_refusal(err) == ("ValidationException", UPDATE_WORDING)
    assert _get(dynamodb_client, keys_only_table) is None


def test_an_update_that_removes_the_sort_key_drops_the_entry(dynamodb_client, all_table):
    dynamodb_client.put_item(TableName=all_table, Item=_item(1))
    dynamodb_client.update_item(
        TableName=all_table,
        Key=KEY,
        UpdateExpression="REMOVE ls SET v = :v",
        ExpressionAttributeValues={":v": {"S": "x" * 300_000}},
    )
    stored = _get(dynamodb_client, all_table)
    assert "ls" not in stored
    assert len(stored["v"]["S"]) == 300_000


@on_default_backends_only
def test_an_empty_index_key_comes_before_the_entry(dynamodb_client, all_table):
    dynamodb_client.put_item(TableName=all_table, Item=_item(300_000, ls=False))
    err = _refused(
        lambda: dynamodb_client.update_item(
            TableName=all_table,
            Key=KEY,
            UpdateExpression="SET ls = :l",
            ExpressionAttributeValues={":l": {"S": ""}},
        )
    )
    assert _update_refusal(err) == (
        "ValidationException",
        "One or more parameter values are not valid. The update expression attempted to "
        "update a secondary index key to a value that is not supported. The AttributeValue "
        "for a key attribute cannot contain an empty string value.",
    )


@on_default_backends_only
def test_an_update_that_adds_the_sort_key_is_refused(dynamodb_client, all_table):
    dynamodb_client.put_item(TableName=all_table, Item=_item(300_000, ls=False))
    err = _refused(
        lambda: dynamodb_client.update_item(
            TableName=all_table,
            Key=KEY,
            UpdateExpression="SET ls = :l",
            ExpressionAttributeValues={":l": {"S": LS}},
        )
    )
    assert _update_refusal(err) == ("ValidationException", UPDATE_WORDING)
    stored = _get(dynamodb_client, all_table)
    assert "ls" not in stored
    assert len(stored["v"]["S"]) == 300_000
