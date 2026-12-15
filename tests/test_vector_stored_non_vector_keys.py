# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A secondary index key that an update computes, on an item that stores a
value other than a vector under a vector index attribute.

Measured on Amazon DynamoDB in us-east-1 on 15 Dec 2026, each request twice
on separate items with the same answer, on a table keyed on ``pk`` and
``sk`` with a global secondary index ``gix`` on the string ``g`` and a local
secondary index ``lix`` on the string ``lk``, both KEYS_ONLY, whose items
were written before UpdateTable added a three-dimension COSINE index ``vix``
on ``emb``. Each item holds the string ``x`` under ``emb``.

An update that copies a string holding the character U+0000 into ``g`` or
``lk``, alone or beside another change, gets ``ValidationException``
``Schema violation`` in UpdateItem, and a TransactWriteItems Update is
cancelled with a ``ValidationError`` reason whose message is ``One or more
parameter values were invalid``. A PartiQL ``UPDATE`` gets ``One or more
parameter values were invalid: Schema violation against backfilling index``
in ExecuteStatement and BatchExecuteStatement, and an ExecuteTransaction
member the same reason as TransactWriteItems.

An update that copies an empty string into ``g`` or ``lk`` gets the empty
key refusal instead, as a ``ValidationException`` in UpdateItem,
TransactWriteItems, ExecuteStatement and ExecuteTransaction, and as the
statement error in BatchExecuteStatement. No item changes.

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

NOT_A_VECTOR = {"S": "x"}
SOURCES = {"nul": {"S": "a\u0000b"}, "empty": {"S": ""}}
SCHEMA_VIOLATION = "Schema violation"
STATEMENT_SCHEMA_VIOLATION = "One or more parameter values were invalid: Schema violation against backfilling index"
TRANSACTION_REASON = {"Code": "ValidationError", "Message": "One or more parameter values were invalid"}
EMPTY_KEY = (
    "One or more parameter values are not valid. The update expression attempted to update a secondary index key "
    "to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value."
)
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]"
# (name, UpdateExpression, ExpressionAttributeValues, PartiQL SET clause).
UPDATES = [
    ("gsi", "SET g = s", None, "g = s"),
    ("lsi", "SET lk = s", None, "lk = s"),
    ("gsi-change", "SET extra = :o, g = s", {":o": {"S": "z"}}, "extra = 'z', g = s"),
]
USES = ["ui", "tx", "es", "bes", "et"]


def key(pk: str) -> dict:
    return {"pk": {"S": pk}, "sk": {"S": "s"}}


def original(pk: str) -> dict:
    source = pk.split("-")[0]
    return {**key(pk), "emb": NOT_A_VECTOR, "s": SOURCES[source], "extra": {"S": "x"}}


def pks() -> list[str]:
    return [f"{source}-{name}-{use}" for source in SOURCES for name, _, _, _ in UPDATES for use in USES]


@pytest.fixture(scope="module")
def name():
    name = table_name()
    keys_only = {"ProjectionType": "KEYS_ONLY"}
    create = {
        "TableName": name,
        "AttributeDefinitions": [{"AttributeName": a, "AttributeType": "S"} for a in ("pk", "sk", "g", "lk")],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        "GlobalSecondaryIndexes": [
            {"IndexName": "gix", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": keys_only}
        ],
        "LocalSecondaryIndexes": [
            {
                "IndexName": "lix",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lk", "KeyType": "RANGE"}],
                "Projection": keys_only,
            }
        ],
        "BillingMode": "PAY_PER_REQUEST",
    }
    resp = signed_post("CreateTable", create)
    assert resp.status_code == 200, resp.text
    try:
        wait_active(name)
        for pk in pks():
            resp = signed_post("PutItem", {"TableName": name, "Item": original(pk)})
            assert resp.status_code == 200, resp.text
        index = {
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "emb"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
        }
        resp = signed_post("UpdateTable", {"TableName": name, "VectorIndexUpdates": [{"Create": index}]})
        if resp.status_code == 400 and message(resp) == INDEX_NOT_SUPPORTED:
            if expect_vectors() is True:
                pytest.fail("EXTENDDB_EXPECT_VECTORS=1 but the backend refuses vector indexes")
            pytest.skip("target backend does not support vector indexes")
        assert resp.status_code == 200, resp.text
        assert expect_vectors() is not False, "EXTENDDB_EXPECT_VECTORS=0 but the index was added"
        wait_active(name)
        yield name
    finally:
        try:
            wait_active(name)
        finally:
            delete_table(name)


def stored(name: str, pk: str) -> dict | None:
    resp = signed_post("GetItem", {"TableName": name, "Key": key(pk), "ConsistentRead": True})
    assert resp.status_code == 200, resp.text
    return resp.json().get("Item")


def refused(resp, text: str) -> None:
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#ValidationException"), resp.text
    assert message(resp) == text, resp.text


def cancelled(resp, reason: dict) -> None:
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["__type"].endswith("#TransactionCanceledException"), resp.text
    assert message(resp) == CANCELLED, resp.text
    assert body["CancellationReasons"] == [reason], resp.text


def requests_for(name: str, source: str, update: tuple):
    """The UpdateItem, TransactWriteItems Update and PartiQL bodies of one
    update, each on its own item."""
    label, expression, values, sets = update
    pk = f"{source}-{label}"
    body = {"TableName": name, "Key": key(f"{pk}-ui"), "UpdateExpression": expression}
    if values:
        body["ExpressionAttributeValues"] = values
    member = {**body, "Key": key(f"{pk}-tx")}
    statements = {
        use: {"Statement": f"UPDATE \"{name}\" SET {sets} WHERE pk = '{pk}-{use}' AND sk = 's'"}
        for use in ("es", "bes", "et")
    }
    return pk, body, member, statements


@pytest.mark.parametrize("update", UPDATES, ids=[u[0] for u in UPDATES])
def test_a_nul_index_key_gets_the_schema_violation(name, update):
    pk, body, member, statements = requests_for(name, "nul", update)
    refused(signed_post("UpdateItem", body), SCHEMA_VIOLATION)
    cancelled(signed_post("TransactWriteItems", {"TransactItems": [{"Update": member}]}), TRANSACTION_REASON)
    refused(signed_post("ExecuteStatement", statements["es"]), STATEMENT_SCHEMA_VIOLATION)
    resp = signed_post("BatchExecuteStatement", {"Statements": [statements["bes"]]})
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": STATEMENT_SCHEMA_VIOLATION}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    cancelled(signed_post("ExecuteTransaction", {"TransactStatements": [statements["et"]]}), TRANSACTION_REASON)
    for use in USES:
        assert stored(name, f"{pk}-{use}") == original(f"{pk}-{use}"), use


@pytest.mark.parametrize("update", UPDATES, ids=[u[0] for u in UPDATES])
def test_an_empty_index_key_is_refused_before_the_stored_non_vector(name, update):
    pk, body, member, statements = requests_for(name, "empty", update)
    refused(signed_post("UpdateItem", body), EMPTY_KEY)
    refused(signed_post("TransactWriteItems", {"TransactItems": [{"Update": member}]}), EMPTY_KEY)
    refused(signed_post("ExecuteStatement", statements["es"]), EMPTY_KEY)
    resp = signed_post("BatchExecuteStatement", {"Statements": [statements["bes"]]})
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": EMPTY_KEY}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    refused(signed_post("ExecuteTransaction", {"TransactStatements": [statements["et"]]}), EMPTY_KEY)
    for use in USES:
        assert stored(name, f"{pk}-{use}") == original(f"{pk}-{use}"), use
