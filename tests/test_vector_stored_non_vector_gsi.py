# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A value that is not a vector beside a secondary index key of the wrong type
or an item past the size limit.

Measured on Amazon DynamoDB in us-east-1 on 14 Dec 2026, each request twice
with the same answer, on a table keyed on ``pk`` with a global secondary
index ``gix`` on the number attribute ``g`` and a three-dimension COSINE
vector index ``vix`` on ``emb``, against an item that stores a vector and a
missing item. A string assigned to ``emb`` beside a string assigned to ``g``
gets the vector error in UpdateItem and in a TransactWriteItems Update, in
either order of the two actions. A PartiQL UPDATE gets the index key error
instead, in ExecuteStatement, BatchExecuteStatement and ExecuteTransaction.

Measured on 15 Dec 2026, each request twice on separate items with the same
answer, against items written before UpdateTable added ``vix`` and holding
the string ``x`` under ``emb`` and the string ``str`` under ``s``. An update
that copies ``s`` into ``g`` gets the index key error for a computed value,
``The update expression attempted to update the secondary index key to
unsupported type``, alone or beside another change, in UpdateItem, a
TransactWriteItems Update, ExecuteStatement, BatchExecuteStatement and
ExecuteTransaction. On an item that also holds a 300000-byte attribute, a
150000-byte value makes the updated item too large, and the update gets
``Item size to update has exceeded the maximum allowed size`` on each of
those operations.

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

VECTOR = {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
NOT_A_VECTOR = {"S": "x"}
PAD = {"S": "p" * 300000}
BIG = {"S": "b" * 150000}
COMPUTED_KEY_ERROR = "The update expression attempted to update the secondary index key to unsupported type"
ITEM_SIZE_ERROR = "Item size to update has exceeded the maximum allowed size"
# The items written before the vector index exists, holding a string under
# emb, for each use.
STORED = ["computed", "computed-tx", "computed-plus", "computed-plus-tx", "computed-partiql",
          "big", "big-tx", "big-partiql"]
WRONG_KEY = {"S": "str"}
VECTOR_ERROR = (
    "One or more parameter values were invalid. Invalid type for parameter emb, "
    "Expected: 32-bit floating point number list IndexName: vix"
)
SIZE_ERROR = "One or more parameter values were invalid. Invalid size for parameter emb, Expected: 3, Actual: 2 IndexName: vix"
INDEX_KEY_ERROR = "One or more parameter values were invalid: Type mismatch for Index Key g Expected: N Actual: S IndexName: gix"
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]"


@pytest.fixture(scope="module")
def name():
    name = table_name()
    create = {
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "N"},
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [
                {
                    "IndexName": "gix",
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            ],
            "BillingMode": "PAY_PER_REQUEST",
    }
    resp = signed_post("CreateTable", {"TableName": name, **create})
    assert resp.status_code == 200, resp.text
    try:
        wait_active(name)
        for pk in STORED:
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
        item = {"pk": {"S": "v"}, "emb": VECTOR, "extra": {"S": "x"}}
        resp = signed_post("PutItem", {"TableName": name, "Item": item})
        assert resp.status_code == 200, resp.text
        yield name
    finally:
        try:
            wait_active(name)
        finally:
            delete_table(name)


def original(pk: str) -> dict:
    item = {"pk": {"S": pk}, "emb": NOT_A_VECTOR, "s": WRONG_KEY, "extra": {"S": "x"}}
    if pk.startswith("big"):
        item["pad"] = PAD
    return item


def refused(resp, text: str) -> None:
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#ValidationException"), resp.text
    assert message(resp) == text, resp.text


def cancelled(resp, text: str) -> None:
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["__type"].endswith("#TransactionCanceledException"), resp.text
    assert message(resp) == CANCELLED, resp.text
    assert body["CancellationReasons"] == [{"Code": "ValidationError", "Message": text}], resp.text


def stored(name: str, pk: str) -> dict | None:
    resp = signed_post("GetItem", {"TableName": name, "Key": {"pk": {"S": pk}}, "ConsistentRead": True})
    assert resp.status_code == 200, resp.text
    return resp.json().get("Item")


def update(name: str, pk: str, expression: str, emb: dict) -> dict:
    return {
        "TableName": name,
        "Key": {"pk": {"S": pk}},
        "UpdateExpression": expression,
        "ExpressionAttributeValues": {":s": emb, ":n": WRONG_KEY},
    }


@pytest.mark.parametrize("pk", ["v", "missing"])
def test_update_item_answers_the_vector_before_the_index_key(name, pk):
    before = stored(name, pk)
    for expression in ("SET emb = :s, g = :n", "SET g = :n, emb = :s"):
        refused(signed_post("UpdateItem", update(name, pk, expression, NOT_A_VECTOR)), VECTOR_ERROR)
        resp = signed_post("TransactWriteItems", {"TransactItems": [{"Update": update(name, pk, expression, NOT_A_VECTOR)}]})
        cancelled(resp, VECTOR_ERROR)
    short = {"L": [{"N": "1"}, {"N": "2"}]}
    refused(signed_post("UpdateItem", update(name, pk, "SET emb = :s, g = :n", short)), SIZE_ERROR)
    assert stored(name, pk) == before


@pytest.mark.parametrize("pk", ["v", "missing"])
def test_a_partiql_update_answers_the_index_key_before_the_vector(name, pk):
    before = stored(name, pk)
    for sets, parameters in (("emb = ?, g = ?", [NOT_A_VECTOR, WRONG_KEY]), ("g = ?, emb = ?", [WRONG_KEY, NOT_A_VECTOR])):
        body = {"Statement": f"UPDATE \"{name}\" SET {sets} WHERE pk = '{pk}'", "Parameters": parameters}
        refused(signed_post("ExecuteStatement", body), INDEX_KEY_ERROR)
        resp = signed_post("BatchExecuteStatement", {"Statements": [body]})
        assert resp.status_code == 200, resp.text
        error = {"Code": "ValidationError", "Message": INDEX_KEY_ERROR}
        assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
        cancelled(signed_post("ExecuteTransaction", {"TransactStatements": [body]}), INDEX_KEY_ERROR)
    assert stored(name, pk) == before


def test_a_computed_index_key_is_refused_before_the_stored_non_vector(name):
    for pk, expression in (("computed", "SET g = s"), ("computed-plus", "SET extra = :o, g = s")):
        body = {"TableName": name, "Key": {"pk": {"S": pk}}, "UpdateExpression": expression}
        if ":o" in expression:
            body["ExpressionAttributeValues"] = {":o": {"S": "z"}}
        refused(signed_post("UpdateItem", body), COMPUTED_KEY_ERROR)
        tx = {**body, "Key": {"pk": {"S": f"{pk}-tx"}}}
        cancelled(signed_post("TransactWriteItems", {"TransactItems": [{"Update": tx}]}), COMPUTED_KEY_ERROR)
    partiql(name, "g = s", "computed-partiql", [], COMPUTED_KEY_ERROR)
    for pk in STORED:
        assert stored(name, pk) == original(pk), pk


def test_the_item_size_is_refused_before_the_stored_non_vector(name):
    body = {
        "TableName": name,
        "Key": {"pk": {"S": "big"}},
        "UpdateExpression": "SET extra2 = :big",
        "ExpressionAttributeValues": {":big": BIG},
    }
    refused(signed_post("UpdateItem", body), ITEM_SIZE_ERROR)
    tx = {**body, "Key": {"pk": {"S": "big-tx"}}}
    cancelled(signed_post("TransactWriteItems", {"TransactItems": [{"Update": tx}]}), ITEM_SIZE_ERROR)
    partiql(name, "extra2 = ?", "big-partiql", [BIG], ITEM_SIZE_ERROR)
    for pk in ("big", "big-tx", "big-partiql"):
        assert stored(name, pk) == original(pk), pk


def partiql(name: str, sets: str, pk: str, parameters: list, text: str) -> None:
    """The same statement in ExecuteStatement, BatchExecuteStatement and ExecuteTransaction."""
    body = {"Statement": f"UPDATE \"{name}\" SET {sets} WHERE pk = '{pk}'"}
    if parameters:
        body["Parameters"] = parameters
    refused(signed_post("ExecuteStatement", body), text)
    resp = signed_post("BatchExecuteStatement", {"Statements": [body]})
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"Responses": [{"Error": {"Code": "ValidationError", "Message": text}, "TableName": name}]}, resp.text
    cancelled(signed_post("ExecuteTransaction", {"TransactStatements": [body]}), text)
