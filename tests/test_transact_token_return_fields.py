# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactWriteItems token replay and the two Return fields.

A ClientRequestToken replay is compared against the first request by
TransactItems, ReturnConsumedCapacity and ReturnItemCollectionMetrics. An
absent Return field is NONE. A replay that changes either field answers
IdempotentParameterMismatchException with the message

    Specified idempotent token was used with different request parameters
    within the idempotency window

On a table without a local secondary index, a replay with matching
fields answers 200 and reports the replay as a transactional read
(ReadCapacityUnits, no WriteCapacityUnits) when ReturnConsumedCapacity
asks for capacity, and carries no ItemCollectionMetrics. With
ReturnItemCollectionMetrics SIZE, a replay lists the same item
collections as the first request. An invalid enum value on the replay
is refused by validation before the token is compared.

The expected answers were measured against Amazon DynamoDB in us-east-1,
client retries off, on 2026-10-24 (17:31 UTC and 17:36 UTC), except as
follows. The answers and reads of
test_changed_items_with_the_same_return_field_is_a_mismatch were
measured on 2026-11-10, two sends for each parameter. Two other tests
read the changed key back and expect no item. The read in
test_changed_items_and_return_field_is_a_mismatch was measured on
2026-10-24. The read in test_changed_items_alone_is_a_mismatch was
measured on 2026-11-10, two sends. The answers and reads of
test_matching_replay_size_lists_the_item_collections were measured on
2026-12-17, two sends for each row. The tests run against both Amazon
DynamoDB and ExtendDB.

A replay is compared by the meaning of the request. A TransactWriteItems
request that writes the same members in another form replays, and its AND
and OR chains compare as nested from the right. An ExecuteTransaction
statement compares as the service reads it: its WHERE without the key
equality, each AND and OR chain nested from the left. NOT and a comparison
with TRUE or FALSE count as written. An UPDATE compares as attribute_exists
of the partition key AND that condition, a DELETE or an EXISTS as that
condition alone. An INSERT compares as the Put it runs as. So a statement
sent again as a TransactWriteItems member replays only when the member's
condition has that form. The rows of test_same_meaning_in_another_form were
measured on 2026-12-17, two sends each.
"""

from __future__ import annotations

import uuid
from string import Template

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table, wait_for_deleted
from raw_signed_request import client_post

MISMATCH = "IdempotentParameterMismatchException"
MISMATCH_MESSAGE = (
    "Specified idempotent token was used with different request parameters "
    "within the idempotency window"
)
RCC_ENUM_MESSAGE = (
    "1 validation error detected: Value '{value}' at 'returnConsumedCapacity' "
    "failed to satisfy constraint: Member must satisfy enum value set: "
    "[INDEXES, TOTAL, NONE]"
)
RICM_ENUM_MESSAGE = (
    "1 validation error detected: Value '{value}' at 'returnItemCollectionMetrics' "
    "failed to satisfy constraint: Member must satisfy enum value set: [SIZE, NONE]"
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


LSI_TABLE = {
    "attribute_definitions": [
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "S"},
        {"AttributeName": "lsi1sk", "AttributeType": "S"},
    ],
    "key_schema": [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ],
    "LocalSecondaryIndexes": [
        {
            "IndexName": "lsi1",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsi1sk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "KEYS_ONLY"},
        }
    ],
}


@pytest.fixture(scope="module")
def lsi_table(dynamodb_client):
    with scoped_table(dynamodb_client, **LSI_TABLE) as name:
        yield name


@pytest.fixture(scope="module")
def lsi_table2(dynamodb_client):
    with scoped_table(dynamodb_client, **LSI_TABLE) as name:
        yield name


def _items(table: str, pk: str) -> list[dict]:
    return [
        {
            "Update": {
                "TableName": table,
                "Key": {"pk": {"S": pk}},
                "UpdateExpression": "SET v = :v",
                "ExpressionAttributeValues": {":v": {"S": "x"}},
            }
        }
    ]


def _fresh() -> tuple[str, str]:
    """Return a new (pk, token) pair."""
    return uuid.uuid4().hex[:32], f"tok-{uuid.uuid4().hex}"


def _call(client, table: str, pk: str, token: str, **extra) -> dict:
    resp = client.transact_write_items(
        TransactItems=_items(table, pk), ClientRequestToken=token, **extra
    )
    resp.pop("ResponseMetadata", None)
    return resp


def _assert_mismatch(exc: pytest.ExceptionInfo) -> None:
    err = exc.value.response["Error"]
    assert err["Code"] == MISMATCH
    assert err["Message"] == MISMATCH_MESSAGE


# ---------------------------------------------------------------------------
# A changed Return field is a different request
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("first", "replay"),
    [
        pytest.param({}, {"ReturnConsumedCapacity": "TOTAL"}, id="none-then-rcc-total"),
        pytest.param(
            {}, {"ReturnItemCollectionMetrics": "SIZE"}, id="none-then-ricm-size"
        ),
        pytest.param({"ReturnConsumedCapacity": "TOTAL"}, {}, id="rcc-total-then-none"),
        pytest.param(
            {"ReturnConsumedCapacity": "TOTAL"},
            {"ReturnConsumedCapacity": "INDEXES"},
            id="rcc-total-then-indexes",
        ),
        pytest.param(
            {"ReturnConsumedCapacity": "INDEXES"},
            {"ReturnConsumedCapacity": "TOTAL"},
            id="rcc-indexes-then-total",
        ),
        pytest.param(
            {"ReturnItemCollectionMetrics": "SIZE"},
            {"ReturnItemCollectionMetrics": "NONE"},
            id="ricm-size-then-none",
        ),
        pytest.param(
            {},
            {"ReturnConsumedCapacity": "TOTAL", "ReturnItemCollectionMetrics": "SIZE"},
            id="none-then-both",
        ),
    ],
)
def test_changed_return_field_is_a_mismatch(dynamodb_client, table, first, replay):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token, **first)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk, token, **replay)
    _assert_mismatch(exc)


def test_changed_items_and_return_field_is_a_mismatch(dynamodb_client, table):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk + "-b", token, ReturnConsumedCapacity="TOTAL")
    _assert_mismatch(exc)
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": pk + "-b"}}, ConsistentRead=True
    )


def test_changed_items_alone_is_a_mismatch(dynamodb_client, table):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk + "-b", token)
    _assert_mismatch(exc)
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": pk + "-b"}}, ConsistentRead=True
    )


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({"ReturnConsumedCapacity": "TOTAL"}, id="rcc-total"),
        pytest.param({"ReturnItemCollectionMetrics": "SIZE"}, id="ricm-size"),
    ],
)
def test_changed_items_with_the_same_return_field_is_a_mismatch(
    dynamodb_client, table, fields
):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token, **fields)
    with pytest.raises(ClientError) as exc:
        _call(dynamodb_client, table, pk + "-b", token, **fields)
    _assert_mismatch(exc)
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": pk + "-b"}}, ConsistentRead=True
    )


# ---------------------------------------------------------------------------
# An absent Return field is NONE
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("first", "replay"),
    [
        pytest.param({}, {}, id="same-body"),
        pytest.param({}, {"ReturnConsumedCapacity": "NONE"}, id="none-then-rcc-none"),
        pytest.param(
            {}, {"ReturnItemCollectionMetrics": "NONE"}, id="none-then-ricm-none"
        ),
        pytest.param(
            {"ReturnConsumedCapacity": "NONE", "ReturnItemCollectionMetrics": "NONE"},
            {},
            id="both-none-then-absent",
        ),
    ],
)
def test_none_and_absent_replay(dynamodb_client, table, first, replay):
    pk, token = _fresh()
    assert _call(dynamodb_client, table, pk, token, **first) == {}
    assert _call(dynamodb_client, table, pk, token, **replay) == {}


# ---------------------------------------------------------------------------
# The matching replay's body
# ---------------------------------------------------------------------------


def test_matching_replay_total_reports_read_capacity(dynamodb_client, table):
    pk, token = _fresh()
    first = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="TOTAL")
    assert first["ConsumedCapacity"] == [
        {"TableName": table, "CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}
    ]
    replay = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="TOTAL")
    assert replay == {
        "ConsumedCapacity": [
            {"TableName": table, "CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}
        ]
    }


def test_matching_replay_indexes_reports_read_capacity(dynamodb_client, table):
    pk, token = _fresh()
    first = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="INDEXES")
    assert first["ConsumedCapacity"] == [
        {
            "TableName": table,
            "CapacityUnits": 2.0,
            "WriteCapacityUnits": 2.0,
            "Table": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0},
        }
    ]
    replay = _call(dynamodb_client, table, pk, token, ReturnConsumedCapacity="INDEXES")
    assert replay == {
        "ConsumedCapacity": [
            {
                "TableName": table,
                "CapacityUnits": 2.0,
                "ReadCapacityUnits": 2.0,
                "Table": {"CapacityUnits": 2.0, "ReadCapacityUnits": 2.0},
            }
        ]
    }


def test_matching_replay_size_carries_no_metrics(dynamodb_client, table):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token, ReturnItemCollectionMetrics="SIZE")
    replay = _call(dynamodb_client, table, pk, token, ReturnItemCollectionMetrics="SIZE")
    assert replay == {}


# The table of each member kind, as a key of the `tables` map of the test.
TABLE_OF = {
    "lsi": "lsi",
    "lsi2": "lsi2",
    "put": "lsi",
    "delete": "lsi",
    "check": "lsi",
    "plain": "plain",
}


def _member(kind: str, tables: dict, pk: str) -> dict:
    """One member: "lsi" and "lsi2" an Update on lsi_table and on lsi_table2,
    "put" a Put and "delete" a Delete of a missing item on lsi_table, "check"
    a ConditionCheck on it, "plain" an Update on the table without a local
    secondary index."""
    if kind == "plain":
        return _items(tables["plain"], pk)[0]
    target = {"TableName": tables[TABLE_OF[kind]]}
    key = {"pk": {"S": pk}, "sk": {"S": "x"}}
    if kind == "check":
        condition = {"ConditionExpression": "attribute_not_exists(pk)"}
        return {"ConditionCheck": {**target, "Key": key, **condition}}
    if kind == "put":
        return {"Put": {**target, "Item": {**key, "lsi1sk": {"S": pk}, "n": {"N": "1"}}}}
    if kind == "delete":
        return {"Delete": {**target, "Key": key}}
    return {
        "Update": {
            **target,
            "Key": key,
            "UpdateExpression": "SET lsi1sk = :l ADD n :one",
            "ExpressionAttributeValues": {":l": {"S": pk}, ":one": {"N": "1"}},
        }
    }


REPLAY_READ = {"CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}


def _collection_key(entry: dict) -> str:
    return entry["ItemCollectionKey"]["pk"]["S"]


# Each row: the members, the positions of the members whose item collection
# both answers list, the other Return field, and the replay's
# ConsumedCapacity for lsi_table.
@pytest.mark.parametrize(
    ("members", "listed", "fields", "replay_capacity"),
    [
        pytest.param(["lsi"], [0], {}, None, id="one-collection"),
        pytest.param(["lsi", "lsi"], [0, 1], {}, None, id="two-collections"),
        pytest.param(["lsi", "plain"], [0], {}, None, id="and-a-table-without-an-lsi"),
        pytest.param(["plain", "lsi"], [1], {}, None, id="after-a-table-without-an-lsi"),
        pytest.param(["check", "lsi"], [1], {}, None, id="after-a-condition-check"),
        pytest.param(["lsi", "lsi2"], [0, 1], {}, None, id="two-tables-with-an-lsi"),
        pytest.param(["put", "delete"], [0, 1], {}, None, id="a-put-and-a-delete"),
        pytest.param(
            ["lsi"],
            [0],
            {"ReturnConsumedCapacity": "INDEXES"},
            {**REPLAY_READ, "Table": REPLAY_READ},
            id="with-rcc-indexes",
        ),
    ],
)
def test_matching_replay_size_lists_the_item_collections(
    dynamodb_client, table, lsi_table, lsi_table2, members, listed, fields, replay_capacity
):
    tables = {"plain": table, "lsi": lsi_table, "lsi2": lsi_table2}
    keys = [uuid.uuid4().hex[:32] for _ in members]
    request = {
        "TransactItems": [_member(m, tables, k) for m, k in zip(members, keys)],
        "ClientRequestToken": f"tok-{uuid.uuid4().hex}",
        "ReturnItemCollectionMetrics": "SIZE",
        **fields,
    }
    collections: dict[str, list] = {}
    for i in listed:
        collections.setdefault(tables[TABLE_OF[members[i]]], []).append(
            {"ItemCollectionKey": {"pk": {"S": keys[i]}}, "SizeEstimateRangeGB": [0.0, 1.0]}
        )
    first = dynamodb_client.transact_write_items(**request)
    replay = dynamodb_client.transact_write_items(**request)
    replay.pop("ResponseMetadata", None)
    # DynamoDB lists the collections of one table in an order that follows
    # the keys, not the request, and the same order in both answers
    # (measured 2026-12-17), so only the first answer is sorted.
    metrics = first["ItemCollectionMetrics"]
    assert {t: sorted(e, key=_collection_key) for t, e in metrics.items()} == {
        t: sorted(e, key=_collection_key) for t, e in collections.items()
    }
    expected = {"ItemCollectionMetrics": metrics}
    if replay_capacity:
        expected["ConsumedCapacity"] = [{"TableName": lsi_table, **replay_capacity}]
    assert replay == expected
    # The items after the replay. An Update member's `n` is 1, so the replay
    # did not apply it again. A Put member's `n` is 1 and a Delete member
    # leaves no item, which a second Put or Delete would leave too.
    for i in listed:
        item = dynamodb_client.get_item(
            TableName=tables[TABLE_OF[members[i]]],
            Key={"pk": {"S": keys[i]}, "sk": {"S": "x"}},
            ConsistentRead=True,
        ).get("Item", {})
        assert item.get("n") == (None if members[i] == "delete" else {"N": "1"})


# DynamoDB answers this replay with no ItemCollectionMetrics and writes
# nothing (measured 2026-12-17, twice). The test deletes a table, so it runs
# against ExtendDB only.
@pytest.mark.skipif(_is_real_dynamodb(), reason="deletes a table: ExtendDB only")
def test_replay_leaves_out_a_table_created_again_with_an_lsi(dynamodb_client):
    pk = uuid.uuid4().hex[:32]
    plain = {
        "attribute_definitions": LSI_TABLE["attribute_definitions"][:2],
        "key_schema": LSI_TABLE["key_schema"],
    }
    with scoped_table(dynamodb_client, **plain) as name:
        request = {
            "TransactItems": [_member("lsi", {"lsi": name}, pk)],
            "ClientRequestToken": f"tok-{uuid.uuid4().hex}",
            "ReturnItemCollectionMetrics": "SIZE",
        }
        first = dynamodb_client.transact_write_items(**request)
        assert first["ItemCollectionMetrics"] == {}
    wait_for_deleted(dynamodb_client, name)
    with scoped_table(dynamodb_client, TableName=name, **LSI_TABLE):
        replay = dynamodb_client.transact_write_items(**request)
        replay.pop("ResponseMetadata", None)
        assert replay == {}
        assert "Item" not in dynamodb_client.get_item(
            TableName=name,
            Key={"pk": {"S": pk}, "sk": {"S": "x"}},
            ConsistentRead=True,
        )


# ---------------------------------------------------------------------------
# Validation of the Return fields runs before the token is compared
# ---------------------------------------------------------------------------


def _raw(client, table: str, pk: str, token: str, **extra) -> ClientError:
    with pytest.raises(ClientError) as exc:
        client.transact_write_items(
            TransactItems=_items(table, pk), ClientRequestToken=token, **extra
        )
    return exc.value


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        pytest.param("ReturnConsumedCapacity", "total", RCC_ENUM_MESSAGE, id="rcc-lowercase"),
        pytest.param("ReturnConsumedCapacity", "BOGUS", RCC_ENUM_MESSAGE, id="rcc-bogus"),
        pytest.param(
            "ReturnItemCollectionMetrics", "BOGUS", RICM_ENUM_MESSAGE, id="ricm-bogus"
        ),
    ],
)
def test_invalid_return_value_on_replay_is_a_validation_error(
    dynamodb_client, dynamodb_client_no_validation, table, field, value, message
):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    err = _raw(dynamodb_client_no_validation, table, pk, token, **{field: value})
    assert err.response["Error"]["Code"] == "ValidationException"
    assert err.response["Error"]["Message"] == message.format(value=value)


def test_invalid_return_value_wins_over_changed_items(
    dynamodb_client, dynamodb_client_no_validation, table
):
    pk, token = _fresh()
    _call(dynamodb_client, table, pk, token)
    err = _raw(
        dynamodb_client_no_validation,
        table,
        pk + "-b",
        token,
        ReturnConsumedCapacity="BOGUS",
    )
    assert err.response["Error"]["Code"] == "ValidationException"
    assert err.response["Error"]["Message"] == RCC_ENUM_MESSAGE.format(value="BOGUS")


def test_invalid_return_value_without_token(dynamodb_client_no_validation, table):
    pk = uuid.uuid4().hex[:32]
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.transact_write_items(
            TransactItems=_items(table, pk), ReturnConsumedCapacity="total"
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == RCC_ENUM_MESSAGE.format(value="total")


# ---------------------------------------------------------------------------
# A retry with the same meaning in another form
# ---------------------------------------------------------------------------


def _et(*statements):
    """ExecuteTransaction statements, each a string or a (string,
    ReturnValuesOnConditionCheckFailure) pair, $t naming the table and $pk
    the key."""
    return ("execute_transaction", statements)


def _twi(*members):
    """TransactWriteItems members, each a function of the table and the key."""
    return ("transact_write_items", members)


def _put(item=None, **extra):
    return lambda t, pk: {
        "Put": {"TableName": t, "Item": {"pk": {"S": pk}, **(item or {})}, **extra}
    }


def _update(expression, **extra):
    return lambda t, pk: {
        "Update": {
            "TableName": t,
            "Key": {"pk": {"S": pk}},
            "UpdateExpression": expression,
            **extra,
        }
    }


def _send(client, call, t, pk, token):
    operation, members = call
    if operation == "execute_transaction":
        statements = []
        for member in members:
            text, mode = member if isinstance(member, tuple) else (member, None)
            statement = {"Statement": Template(text).substitute(t=t, pk=pk)}
            if mode:
                statement["ReturnValuesOnConditionCheckFailure"] = mode
            statements.append(statement)
        resp = client.execute_transaction(
            TransactStatements=statements,
            ClientRequestToken=token,
            ReturnConsumedCapacity="TOTAL",
        )
    else:
        resp = client.transact_write_items(
            TransactItems=[member(t, pk) for member in members],
            ClientRequestToken=token,
            ReturnConsumedCapacity="TOTAL",
        )
    resp.pop("ResponseMetadata", None)
    return resp


def _add_n(number):
    return "UPDATE \"$t\" SET n = n + " + number + " WHERE pk = '$pk'"


def _nested_in_and(levels):
    """`AND` and `levels` levels of `(c AND a = 'x') = TRUE`, each `c` the
    level below and the last `a = 'x'`."""
    return " AND " + "(" * levels + "a = 'x'" + " AND a = 'x') = TRUE" * levels


INSERT = "INSERT INTO \"$t\" VALUE {'pk': '$pk'}"
INSERT_A = "INSERT INTO \"$t\" VALUE {'pk': '$pk', 'a': 1}"
SET_N = "UPDATE \"$t\" SET n = 1 WHERE pk = '$pk' AND n = 0"
EXISTS = "EXISTS(SELECT * FROM \"$t\" WHERE pk = '$pk' AND n = 0)"
INSERT_B = "INSERT INTO \"$t\" VALUE {'pk': '$pk-b'}"
N0 = {"n": {"N": "0"}}
X = {"S": "x"}
Y = {"S": "y"}
NOT_PK = "attribute_not_exists(pk)"
NOT_A = "attribute_not_exists(a)"
A, B, C, D = (f"attribute_not_exists({name})" for name in "abcd")
XYN = {"a": {"S": "x"}, "b": {"S": "y"}, "n": {"N": "5"}}
XYN_VALUES = {":v": {"S": "x"}, ":w": {"S": "y"}, ":o": {"N": "5"}}
XQN_VALUES = {":v": {"S": "x"}, ":w": {"S": "q"}, ":o": {"N": "1"}}
CHAIN = "a = 'x' AND b = 'y' AND n = 5"
CHAIN_REGROUPED = "a = 'x' AND (b = 'y' AND n = 5)"
OR_CHAIN = "(a = 'x' OR b = 'q' OR n = 1)"
OR_CHAIN_REGROUPED = "(a = 'x' OR (b = 'q' OR n = 1))"


def _cond(condition):
    return _twi(_put(ConditionExpression=condition))


def _set_c(where):
    return "UPDATE \"$t\" SET c = 'z' WHERE pk = '$pk' AND " + where


def _delete_where(where):
    return "DELETE FROM \"$t\" WHERE pk = '$pk' AND " + where


def _set_c_where(condition, values):
    return _update(
        "SET c = :z",
        ConditionExpression=condition,
        ExpressionAttributeValues={":z": {"S": "z"}, **values},
    )


def _delete(**extra):
    return lambda t, pk: {"Delete": {"TableName": t, "Key": {"pk": {"S": pk}}, **extra}}


def _check(condition, **extra):
    return lambda t, pk: {
        "ConditionCheck": {
            "TableName": t,
            "Key": {"pk": {"S": pk}},
            "ConditionExpression": condition,
            **extra,
        }
    }


def _put_b(t, pk):
    return {"Put": {"TableName": t, "Item": {"pk": {"S": f"{pk}-b"}}, "ConditionExpression": NOT_PK}}


def _set_a(placeholder="v", value=X, expression=None):
    expression = expression or f"SET a = :{placeholder}"
    return _update(expression, ExpressionAttributeValues={f":{placeholder}": value})


# (seed attributes, first request, second request, whether it replays)
SAME_MEANING = [
    pytest.param(N0, _et(_add_n("1")), _et(_add_n("1.0")), True, id="et-number-1-then-1.0"),
    pytest.param(N0, _et(_add_n("1.0")), _et(_add_n("1")), True, id="et-number-1.0-then-1"),
    pytest.param(N0, _et(_add_n("1")), _et(_add_n("1e0")), True, id="et-number-1-then-1e0"),
    pytest.param(
        None,
        _et(INSERT_A),
        _twi(_put({"a": {"N": "1"}}, ConditionExpression=NOT_PK)),
        True,
        id="et-insert-then-twi-put",
    ),
    pytest.param(None, _et(INSERT), _et((INSERT, "NONE")), True, id="et-insert-then-none"),
    pytest.param(None, _et(INSERT), _et((INSERT, "ALL_OLD")), False, id="et-insert-then-all-old"),
    pytest.param(None, _et((INSERT, "ALL_OLD")), _et(INSERT), False, id="et-all-old-then-insert"),
    pytest.param(N0, _et(SET_N), _et((SET_N, "ALL_OLD")), False, id="et-conditional-update-then-all-old"),
    pytest.param(
        N0, _et(EXISTS, INSERT_B), _et((EXISTS, "ALL_OLD"), INSERT_B), True, id="et-exists-then-all-old"
    ),
    pytest.param(
        N0, _et(EXISTS, INSERT_B), _et((EXISTS, "NONE"), INSERT_B), True, id="et-exists-then-none"
    ),
    pytest.param(
        N0,
        _et(_add_n("1")),
        _twi(
            _update(
                "SET n = n + :v",
                ConditionExpression="attribute_exists(pk)",
                ExpressionAttributeValues={":v": {"N": "1"}},
            )
        ),
        True,
        id="et-update-then-twi-update",
    ),
    pytest.param(N0, _et(_add_n("1")), _et(_add_n("2")), False, id="et-another-number"),
    pytest.param(None, _et(INSERT_A), _twi(_put({"a": {"N": "1"}})), False, id="et-insert-then-put-without-condition"),
    pytest.param(
        None,
        _et("INSERT INTO \"$t\" VALUE {'pk': '$pk', 'm': {'x': 1.0}}"),
        _et("INSERT INTO \"$t\" VALUE {'pk': '$pk', 'm': {'x': 1}}"),
        True,
        id="et-insert-nested-number-1.0-then-1",
    ),
    pytest.param(
        None,
        _twi(_put({"a": {"N": "1"}})),
        _twi(_put({"a": {"N": "1.0"}})),
        True,
        id="number-1-then-1.0",
    ),
    pytest.param(
        None,
        _twi(_put({"m": {"M": {"x": {"N": "1.0"}}}, "l": {"L": [{"N": "1.0"}]}})),
        _twi(_put({"m": {"M": {"x": {"N": "1"}}}, "l": {"L": [{"N": "1"}]}})),
        True,
        id="numbers-in-a-map-and-a-list",
    ),
    pytest.param(
        None,
        _twi(_put()),
        _twi(_put(ReturnValuesOnConditionCheckFailure="NONE")),
        True,
        id="return-values-none",
    ),
    pytest.param(
        None,
        _twi(_put({"a": X, "b": Y})),
        _twi(lambda t, pk: {"Put": {"TableName": t, "Item": {"b": Y, "a": X, "pk": {"S": pk}}}}),
        True,
        id="attributes-in-another-order",
    ),
    pytest.param(
        None,
        _twi(
            _update(
                "SET #a = :a, #b = :b",
                ExpressionAttributeNames={"#a": "a", "#b": "b"},
                ExpressionAttributeValues={":a": X, ":b": Y},
            )
        ),
        _twi(
            _update(
                "SET #a = :a, #b = :b",
                ExpressionAttributeNames={"#b": "b", "#a": "a"},
                ExpressionAttributeValues={":b": Y, ":a": X},
            )
        ),
        True,
        id="maps-in-another-order",
    ),
    pytest.param(
        None,
        _twi(_update("SET #x = :v", ExpressionAttributeNames={"#x": "a"}, ExpressionAttributeValues={":v": X})),
        _twi(_update("SET #y = :v", ExpressionAttributeNames={"#y": "a"}, ExpressionAttributeValues={":v": X})),
        True,
        id="name-placeholder-renamed",
    ),
    pytest.param(None, _twi(_set_a()), _twi(_set_a("w")), True, id="value-placeholder-renamed"),
    pytest.param(None, _twi(_set_a()), _twi(_set_a("w", Y)), False, id="value-placeholder-renamed-another-value"),
    pytest.param(
        None,
        _twi(_update("SET a = :v, b = :v", ExpressionAttributeValues={":v": X})),
        _twi(_update("SET a = :v, b = :w", ExpressionAttributeValues={":v": X, ":w": X})),
        True,
        id="one-value-under-two-placeholders",
    ),
    pytest.param(None, _twi(_set_a()), _twi(_set_a(expression="SET a=:v")), True, id="spacing"),
    pytest.param(None, _twi(_set_a()), _twi(_set_a(expression="set a = :v")), True, id="keyword-case"),
    pytest.param(
        None,
        _twi(_put(ConditionExpression=NOT_PK)),
        _twi(_put(ConditionExpression=f"({NOT_PK})")),
        True,
        id="parentheses",
    ),
    pytest.param(
        None,
        _twi(_put(ConditionExpression=NOT_PK)),
        _twi(_put(ConditionExpression="attribute_not_exists(#k)", ExpressionAttributeNames={"#k": "pk"})),
        True,
        id="name-alias",
    ),
    pytest.param(
        None,
        _twi(_put(ConditionExpression=NOT_PK)),
        _twi(_put(ConditionExpression="attribute_not_exists(#k)", ExpressionAttributeNames={"#k": "a"})),
        False,
        id="alias-of-another-attribute",
    ),
    pytest.param(
        None,
        _twi(_put(ConditionExpression=f"{NOT_PK} AND {NOT_A}")),
        _twi(_put(ConditionExpression=f"{NOT_A} AND {NOT_PK}")),
        False,
        id="and-terms-in-another-order",
    ),
    pytest.param(
        None,
        _twi(_put(ConditionExpression=f"{NOT_PK} OR {NOT_A}")),
        _twi(_put(ConditionExpression=f"{NOT_A} OR {NOT_PK}")),
        False,
        id="or-terms-in-another-order",
    ),
    pytest.param(
        None,
        _twi(
            _put(
                ConditionExpression=f"{NOT_A} OR a IN (:x, :y)",
                ExpressionAttributeValues={":x": X, ":y": Y},
            )
        ),
        _twi(
            _put(
                ConditionExpression=f"{NOT_A} OR a IN (:y, :x)",
                ExpressionAttributeValues={":x": X, ":y": Y},
            )
        ),
        False,
        id="in-operands-in-another-order",
    ),
    pytest.param(
        None,
        _twi(_update("SET a = :v, b = :w", ExpressionAttributeValues={":v": X, ":w": Y})),
        _twi(_update("SET b = :w, a = :v", ExpressionAttributeValues={":v": X, ":w": Y})),
        True,
        id="set-actions-in-another-order",
    ),
    pytest.param(
        {"b": {"S": "old"}},
        _twi(_update("SET a = :v REMOVE b", ExpressionAttributeValues={":v": X})),
        _twi(_update("REMOVE b SET a = :v", ExpressionAttributeValues={":v": X})),
        True,
        id="clauses-in-another-order",
    ),
    pytest.param(
        {"a": {"S": "old"}, "b": {"S": "old"}},
        _twi(_update("REMOVE a, b")),
        _twi(_update("REMOVE b, a")),
        True,
        id="remove-paths-in-another-order",
    ),
    pytest.param(
        {"n": {"N": "0"}, "m": {"N": "0"}},
        _twi(_update("ADD n :one, m :two", ExpressionAttributeValues={":one": {"N": "1"}, ":two": {"N": "2"}})),
        _twi(_update("ADD m :two, n :one", ExpressionAttributeValues={":one": {"N": "1"}, ":two": {"N": "2"}})),
        True,
        id="add-actions-in-another-order",
    ),
    pytest.param(
        {"s": {"SS": ["x", "q"]}, "t": {"SS": ["y", "q"]}},
        _twi(_update("DELETE s :x, t :y", ExpressionAttributeValues={":x": {"SS": ["x"]}, ":y": {"SS": ["y"]}})),
        _twi(_update("DELETE t :y, s :x", ExpressionAttributeValues={":x": {"SS": ["x"]}, ":y": {"SS": ["y"]}})),
        True,
        id="delete-actions-in-another-order",
    ),
    pytest.param(
        None, _twi(_put({"s": {"SS": ["x", "y"]}})), _twi(_put({"s": {"SS": ["y", "x"]}})), True, id="string-set-order"
    ),
    pytest.param(
        None, _twi(_put({"s": {"NS": ["1", "2"]}})), _twi(_put({"s": {"NS": ["2", "1"]}})), True, id="number-set-order"
    ),
    pytest.param(
        None, _twi(_put({"s": {"BS": [b"a", b"b"]}})), _twi(_put({"s": {"BS": [b"b", b"a"]}})), True, id="binary-set-order"
    ),
    pytest.param(
        None, _twi(_put({"s": {"SS": ["x", "y"]}})), _twi(_put({"s": {"SS": ["x", "z"]}})), False, id="another-set-member"
    ),
    pytest.param(
        None, _twi(_put({"a": {"N": "1"}})), _twi(_put({"a": {"N": "2"}})), False, id="another-number"
    ),
    pytest.param(
        N0,
        _twi(_update("SET n = n + :v", ExpressionAttributeValues={":v": {"N": "1"}})),
        _twi(_update("SET n = :v + n", ExpressionAttributeValues={":v": {"N": "1"}})),
        False,
        id="plus-operands-in-another-order",
    ),
    # An AND or OR chain compares as nested from the right.
    pytest.param(
        None, _cond(f"{A} AND {B} AND {C}"), _cond(f"{A} AND ({B} AND {C})"), True, id="and-chain-last-terms-grouped"
    ),
    pytest.param(
        None,
        _cond(f"{A} AND {B} AND {C} AND {D}"),
        _cond(f"{A} AND ({B} AND ({C} AND {D}))"),
        True,
        id="and-chain-nested-from-the-right",
    ),
    pytest.param(
        None, _cond(f"{A} AND {B} AND {C}"), _cond(f"({A} AND {B}) AND {C}"), False, id="and-chain-first-terms-grouped"
    ),
    pytest.param(
        None,
        _cond(f"{A} AND {B} AND {C} AND {D}"),
        _cond(f"({A} AND {B}) AND ({C} AND {D})"),
        False,
        id="and-chain-two-groups",
    ),
    pytest.param(
        None, _cond(f"{A} OR {B} OR {C}"), _cond(f"{A} OR ({B} OR {C})"), True, id="or-chain-last-terms-grouped"
    ),
    pytest.param(
        None,
        _cond(f"{A} OR {B} OR {C} OR {D}"),
        _cond(f"({A} OR {B}) OR ({C} OR {D})"),
        False,
        id="or-chain-two-groups",
    ),
    pytest.param(
        None, _cond(f"{A} OR {B} AND {C}"), _cond(f"{A} OR ({B} AND {C})"), True, id="and-ahead-of-or-grouped"
    ),
    pytest.param(None, _cond(f"{A} AND {B}"), _cond(f"({A}) AND {B}"), True, id="one-term-grouped"),
    pytest.param(
        None,
        _twi(_put()),
        _twi(_put(ExpressionAttributeNames={"#x": "a"})),
        True,
        id="names-with-no-expression",
    ),
    # An ExecuteTransaction statement compares as the service reads it: the
    # WHERE without its key equality, as written, a chain nested from the
    # left, an UPDATE as attribute_exists(pk) AND that, a DELETE and an EXISTS
    # as that alone.
    *(
        pytest.param(XYN, _et(_set_c(CHAIN)), _twi(_set_c_where(cond, XYN_VALUES)), replays, id=rid)
        for rid, cond, replays in (
            ("et-update-chain-then-flat", "attribute_exists(pk) AND a = :v AND b = :w AND n = :o", False),
            ("et-update-chain-then-last-terms-grouped", "attribute_exists(pk) AND (a = :v AND b = :w AND n = :o)", False),
            ("et-update-chain-then-nested-from-the-left", "attribute_exists(pk) AND ((a = :v AND b = :w) AND n = :o)", True),
        )
    ),
    *(
        pytest.param(XYN, _et(_set_c(OR_CHAIN)), _twi(_set_c_where(cond, XQN_VALUES)), replays, id=rid)
        for rid, cond, replays in (
            ("et-update-or-chain-then-flat", "attribute_exists(pk) AND (a = :v OR b = :w OR n = :o)", False),
            ("et-update-or-chain-then-nested-from-the-left", "attribute_exists(pk) AND ((a = :v OR b = :w) OR n = :o)", True),
        )
    ),
    *(
        pytest.param(XYN, _et(_set_c(where)), _twi(_set_c_where(cond, {})), replays, id=rid)
        for rid, where, cond, replays in (
            ("et-is-not-missing-then-exists", "a IS NOT MISSING", "attribute_exists(pk) AND attribute_exists(a)", False),
            ("et-not-is-missing-then-exists", "NOT a IS MISSING", "attribute_exists(pk) AND attribute_exists(a)", False),
            ("et-is-not-missing-then-not-not-exists", "a IS NOT MISSING", "attribute_exists(pk) AND NOT attribute_not_exists(a)", True),
            ("et-not-is-not-missing-then-not-exists", "NOT zz IS NOT MISSING", "attribute_exists(pk) AND attribute_not_exists(zz)", False),
        )
    ),
    *(
        pytest.param(XYN, _et(_delete_where(where)), _twi(_delete(ConditionExpression=cond, **extra)), replays, id=rid)
        for rid, where, cond, extra, replays in (
            ("et-delete-then-key-or-residual", "a = 'x'", f"{NOT_PK} OR a = :v", {"ExpressionAttributeValues": {":v": X}}, False),
            ("et-delete-then-residual", "a = 'x'", "a = :v", {"ExpressionAttributeValues": {":v": X}}, True),
            ("et-delete-is-missing-then-key-or-residual", "zz IS MISSING", f"{NOT_PK} OR attribute_not_exists(zz)", {}, False),
            ("et-delete-is-missing-then-residual", "zz IS MISSING", "attribute_not_exists(zz)", {}, True),
        )
    ),
    *(
        pytest.param(
            XYN,
            _et(f"EXISTS(SELECT * FROM \"$t\" WHERE pk = '$pk' AND {CHAIN})", INSERT_B),
            _twi(_check(cond, ExpressionAttributeValues=XYN_VALUES), _put_b),
            replays,
            id=rid,
        )
        for rid, cond, replays in (
            ("et-exists-chain-then-flat", "a = :v AND b = :w AND n = :o", False),
            ("et-exists-chain-then-nested-from-the-left", "(a = :v AND b = :w) AND n = :o", True),
        )
    ),
    # The key equality left out from between the other terms.
    *(
        pytest.param(
            XYN,
            _et("UPDATE \"$t\" SET c = 'z' WHERE a = 'x' AND pk = '$pk' AND b = 'y' AND n = 5"),
            _twi(_set_c_where(cond, XYN_VALUES)),
            replays,
            id=rid,
        )
        for rid, cond, replays in (
            ("et-update-key-in-the-middle-then-nested-from-the-left", "attribute_exists(pk) AND ((a = :v AND b = :w) AND n = :o)", True),
            ("et-update-key-in-the-middle-then-nested-from-the-right", "attribute_exists(pk) AND (a = :v AND (b = :w AND n = :o))", False),
        )
    ),
    pytest.param(
        XYN,
        _et("DELETE FROM \"$t\" WHERE a = 'x' AND pk = '$pk' AND b = 'y' AND n = 5"),
        _twi(_delete(ConditionExpression="(a = :v AND b = :w) AND n = :o", ExpressionAttributeValues=XYN_VALUES)),
        True,
        id="et-delete-key-in-the-middle-then-residual",
    ),
    # A comparison with TRUE or FALSE compares as written: neither a
    # TransactWriteItems member nor a statement without it replays it.
    pytest.param(
        XYN,
        _et(_delete_where("(a = 'x') = TRUE")),
        _twi(_delete(ConditionExpression="a = :v", ExpressionAttributeValues={":v": X})),
        False,
        id="et-delete-equal-true-then-delete",
    ),
    *(
        pytest.param(XYN, _et(_set_c(where)), _twi(_set_c_where(cond, {":v": {"S": v}})), False, id=rid)
        for rid, where, cond, v in (
            ("et-update-equal-true-then-update", "(a = 'x') = TRUE", "attribute_exists(pk) AND a = :v", "x"),
            ("et-update-equal-false-then-update-not", "(a = 'q') = FALSE", "attribute_exists(pk) AND NOT a = :v", "q"),
            ("et-update-not-equal-true-then-update-not", "(a = 'q') <> TRUE", "attribute_exists(pk) AND NOT a = :v", "q"),
            ("et-update-not-equal-false-then-update", "(a = 'x') <> FALSE", "attribute_exists(pk) AND a = :v", "x"),
        )
    ),
    *(
        pytest.param(XYN, _et(_set_c(first)), _et(_set_c(second)), False, id=rid)
        for rid, first, second in (
            ("et-update-equal-true-then-without", "(a = 'x') = TRUE", "a = 'x'"),
            ("et-update-equal-false-then-not", "(a = 'q') = FALSE", "NOT a = 'q'"),
            ("et-update-equal-true-then-not-equal-false", "(a = 'x') = TRUE", "(a = 'x') <> FALSE"),
            ("et-update-equal-true-then-not-equal-true", "(a = 'x') = TRUE", "(a = 'x') <> TRUE"),
            ("et-update-equal-true-then-equal-false", "(a = 'x') = TRUE", "(a = 'x') = FALSE"),
        )
    ),
    # A run of 155 comparisons with TRUE, sent again with 1.0 for 1, replays.
    pytest.param(
        XYN,
        _et("UPDATE \"$t\" SET n = n + 1 WHERE pk = '$pk' AND a = 'x'" + " = TRUE" * 155),
        _et("UPDATE \"$t\" SET n = n + 1.0 WHERE pk = '$pk' AND a = 'x'" + " = TRUE" * 155),
        True,
        id="et-update-155-equal-true-then-number-1.0",
    ),
    # An AND compared with TRUE that holds the one below, 74 to 99 levels
    # deep, sent again with 1.0 for 1, replays. 99 levels hold the 300
    # operators a WHERE may hold.
    *(
        pytest.param(
            XYN,
            _et(_add_n("1") + _nested_in_and(levels)),
            _et(_add_n("1.0") + _nested_in_and(levels)),
            True,
            id=f"et-update-{levels}-nested-equal-true-then-number-1.0",
        )
        for levels in (74, 75, 98, 99)
    ),
    # An UPDATE with 297 NOTs ahead of a = 'q', sent again with 1.0 for 1,
    # replays. The 297 NOTs, the comparison, the key equality and its AND are
    # the 300 operators a WHERE may hold, and the compared condition nests
    # 298 levels.
    pytest.param(
        XYN,
        _et(_add_n("1") + " AND " + "NOT " * 297 + "a = 'q'"),
        _et(_add_n("1.0") + " AND " + "NOT " * 297 + "a = 'q'"),
        True,
        id="et-update-297-not-then-number-1.0",
    ),
    # One ExecuteTransaction statement against another, the WHERE grouped
    # another way or NOT written another way (#2410).
    pytest.param(XYN, _et(_set_c(CHAIN)), _et(_set_c(CHAIN_REGROUPED)), False, id="et-update-chain-regrouped"),
    pytest.param(
        XYN, _et(_set_c(OR_CHAIN)), _et(_set_c(OR_CHAIN_REGROUPED)), False, id="et-update-or-chain-regrouped"
    ),
    pytest.param(
        XYN, _et(_set_c("NOT zz IS NOT MISSING")), _et(_set_c("zz IS MISSING")), False, id="et-not-is-not-missing-then-is-missing"
    ),
    pytest.param(
        XYN, _et(_delete_where(CHAIN)), _et(_delete_where(CHAIN_REGROUPED)), False, id="et-delete-chain-regrouped"
    ),
]


def _read(client, table: str, pk: str):
    return client.get_item(TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True).get("Item")


@pytest.mark.parametrize(("seed", "first", "second", "replays"), SAME_MEANING)
def test_same_meaning_in_another_form(dynamodb_client, table, seed, first, second, replays):
    pk, token = _fresh()
    if seed is not None:
        dynamodb_client.put_item(TableName=table, Item={"pk": {"S": pk}, **seed})
    _send(dynamodb_client, first, table, pk, token)
    before = _read(dynamodb_client, table, pk)
    if replays:
        units = 2.0 * len(second[1])
        want = {
            "ConsumedCapacity": [
                {"TableName": table, "CapacityUnits": units, "ReadCapacityUnits": units}
            ]
        }
        if second[0] == "execute_transaction":
            want["Responses"] = []
        assert _send(dynamodb_client, second, table, pk, token) == want
    else:
        with pytest.raises(ClientError) as exc:
            _send(dynamodb_client, second, table, pk, token)
        _assert_mismatch(exc)
    assert _read(dynamodb_client, table, pk) == before


def test_binary_value_without_its_padding_replays(dynamodb_client, table):
    """A Put sent again with its B value written without the `=` padding
    replays (measured 2026-12-17, three sends). boto3 always pads, so the
    second request is posted as written."""
    pk, token = _fresh()
    first = dynamodb_client.transact_write_items(
        TransactItems=[{"Put": {"TableName": table, "Item": {"pk": {"S": pk}, "b": {"B": b"a"}}}}],
        ClientRequestToken=token,
        ReturnConsumedCapacity="TOTAL",
    )
    assert first["ConsumedCapacity"][0]["WriteCapacityUnits"] == 2.0
    body = {
        "TransactItems": [{"Put": {"TableName": table, "Item": {"pk": {"S": pk}, "b": {"B": "YQ"}}}}],
        "ClientRequestToken": token,
        "ReturnConsumedCapacity": "TOTAL",
    }
    assert client_post(dynamodb_client, "TransactWriteItems", body) == (
        200,
        {"ConsumedCapacity": [{"TableName": table, "CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}]},
    )
