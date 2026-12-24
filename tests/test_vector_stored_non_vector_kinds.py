# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""More stored values that are not vectors, more changing actions, and a
projection other than ALL.

Measured on Amazon DynamoDB in us-east-1 on 15 Dec 2026, each request twice
on separate items with the same answer, on a table whose items were written
before UpdateTable added a three-dimension COSINE index ``vix`` on ``emb``,
once with an ALL projection, once with KEYS_ONLY and once with INCLUDE of
``extra``. The stored values are a map, a boolean, a number set, a string
set, a binary set, a binary, a list of four numbers, a list of a number, a
string and a number, and a list of strings, under INCLUDE also a string, and
under KEYS_ONLY a string, a map and the list of four numbers.

``SET extra = :o``, ``ADD cnt :one`` and ``DELETE tags :t`` each change the
item and get ``ValidationException`` ``Schema violation``; a
TransactWriteItems Update with ``ADD cnt :one`` is cancelled with a
``ValidationError`` reason whose message is ``One or more parameter values
were invalid``. ``SET extra = :o`` with the stored value changes nothing and
is served. On a stored list, ``SET emb[0] = :f`` with the element it holds
changes nothing and is served, and beside ``SET extra = :o`` or
``ADD cnt :one`` it is refused.

The module skips when the target backend does not support vector indexes.
"""

from __future__ import annotations

import pytest

from search_vectors_wire import (
    INDEX_NOT_SUPPORTED,
    delete_table,
    expect_vectors,
    message,
    signed_post,
    table_name,
    wait_active,
)

KINDS = {
    "map": {"M": {"a": {"N": "1"}}},
    "bool": {"BOOL": True},
    "ns": {"NS": ["1", "2", "3"]},
    "ss": {"SS": ["a", "b", "c"]},
    "bs": {"BS": ["AQ==", "Ag==", "Aw=="]},
    "binary": {"B": "AQID"},
    "long": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}, {"N": "0"}]},
    "mixed": {"L": [{"N": "1"}, {"S": "a"}, {"N": "0"}]},
    "strings": {"L": [{"S": "a"}, {"S": "b"}, {"S": "c"}]},
}
PROJECTED = {"ALL": list(KINDS), "INCLUDE": ["string", *KINDS], "KEYS_ONLY": ["string", "map", "long"]}
PROJECTIONS = {
    "ALL": {"ProjectionType": "ALL"},
    "INCLUDE": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["extra"]},
    "KEYS_ONLY": {"ProjectionType": "KEYS_ONLY"},
}
VALUES = {**KINDS, "string": {"S": "not a vector"}}
LISTS = [kind for kind, value in VALUES.items() if "L" in value]
SCHEMA_VIOLATION = "Schema violation"
TRANSACTION_REASON = {"Code": "ValidationError", "Message": "One or more parameter values were invalid"}
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]"
Z = {":o": {"S": "z"}}
ONE = {":one": {"N": "1"}}
# The changing actions: (name, expression, values).
CHANGES = [
    ("set", "SET extra = :o", Z),
    ("add", "ADD cnt :one", ONE),
    ("delete", "DELETE tags :t", {":t": {"SS": ["a"]}}),
]
USES = [change for change, _, _ in CHANGES] + ["noop", "tx", "e0", "e0set", "e0add"]


def key(pk: str) -> dict:
    return {"pk": {"S": pk}}


def original(kind: str, pk: str) -> dict:
    return {**key(pk), "emb": VALUES[kind], "extra": {"S": "x"}, "tags": {"SS": ["a", "b"]}}


def stored(name: str, pk: str) -> dict | None:
    resp = signed_post("GetItem", {"TableName": name, "Key": key(pk), "ConsistentRead": True})
    assert resp.status_code == 200, resp.text
    return resp.json().get("Item")


def refused(resp, text: str) -> None:
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#ValidationException"), resp.text
    assert message(resp) == text, resp.text


@pytest.fixture(scope="module", params=list(PROJECTED))
def table(request):
    """A table whose items were written before its vector index was added,
    and the index projection."""
    projection = request.param
    name = table_name()
    create = {
        "TableName": name,
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
    }
    resp = signed_post("CreateTable", create)
    assert resp.status_code == 200, resp.text
    try:
        wait_active(name)
        for kind in PROJECTED[projection]:
            for use in USES:
                item = original(kind, f"{kind}-{use}")
                resp = signed_post("PutItem", {"TableName": name, "Item": item})
                assert resp.status_code == 200, resp.text
        index = {
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "emb"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": PROJECTIONS[projection],
        }
        resp = signed_post("UpdateTable", {"TableName": name, "VectorIndexUpdates": [{"Create": index}]})
        if resp.status_code == 400 and message(resp) == INDEX_NOT_SUPPORTED:
            if expect_vectors() is True:
                pytest.fail("EXTENDDB_EXPECT_VECTORS=1 but the backend refuses vector indexes")
            pytest.skip("target backend does not support vector indexes")
        assert resp.status_code == 200, resp.text
        assert expect_vectors() is not False, "EXTENDDB_EXPECT_VECTORS=0 but the index was added"
        wait_active(name)
        yield name, projection
    finally:
        try:
            wait_active(name)
        finally:
            delete_table(name)


def update(name: str, pk: str, expression: str, values: dict):
    body = {
        "TableName": name,
        "Key": key(pk),
        "UpdateExpression": expression,
        "ExpressionAttributeValues": values,
    }
    return signed_post("UpdateItem", body)


def kinds(table) -> list[str]:
    return PROJECTED[table[1]]


def test_each_changing_action_is_a_schema_violation(table):
    name = table[0]
    for kind in kinds(table):
        for change, expression, values in CHANGES:
            pk = f"{kind}-{change}"
            refused(update(name, pk, expression, values), SCHEMA_VIOLATION)
            assert stored(name, pk) == original(kind, pk), pk


def test_a_transacted_add_is_cancelled(table):
    name = table[0]
    for kind in kinds(table):
        pk = f"{kind}-tx"
        body = {
            "TableName": name,
            "Key": key(pk),
            "UpdateExpression": "ADD cnt :one",
            "ExpressionAttributeValues": ONE,
        }
        resp = signed_post("TransactWriteItems", {"TransactItems": [{"Update": body}]})
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("#TransactionCanceledException"), resp.text
        assert message(resp) == CANCELLED, resp.text
        assert resp.json()["CancellationReasons"] == [TRANSACTION_REASON], resp.text
        assert stored(name, pk) == original(kind, pk), pk


def test_an_update_that_changes_nothing_is_served(table):
    name = table[0]
    for kind in kinds(table):
        pk = f"{kind}-noop"
        resp = update(name, pk, "SET extra = :o", {":o": {"S": "x"}})
        assert resp.status_code == 200, resp.text
        assert stored(name, pk) == original(kind, pk), pk


def test_a_list_element_set_to_the_value_it_holds(table):
    name = table[0]
    for kind in [kind for kind in kinds(table) if kind in LISTS]:
        first = {":f": VALUES[kind]["L"][0]}
        resp = update(name, f"{kind}-e0", "SET emb[0] = :f", first)
        assert resp.status_code == 200, resp.text
        assert stored(name, f"{kind}-e0") == original(kind, f"{kind}-e0")
        refused(update(name, f"{kind}-e0set", "SET emb[0] = :f, extra = :o", {**first, **Z}), SCHEMA_VIOLATION)
        refused(update(name, f"{kind}-e0add", "SET emb[0] = :f ADD cnt :one", {**first, **ONE}), SCHEMA_VIOLATION)
        for use in ("e0set", "e0add"):
            assert stored(name, f"{kind}-{use}") == original(kind, f"{kind}-{use}")
