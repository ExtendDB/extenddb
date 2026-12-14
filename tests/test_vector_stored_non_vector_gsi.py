# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A value that is not a vector beside a secondary index key of the wrong type.

Measured on Amazon DynamoDB in us-east-1 on 14 Dec 2026, each request twice
with the same answer, on a table keyed on ``pk`` with a global secondary
index ``gix`` on the number attribute ``g`` and a three-dimension COSINE
vector index ``vix`` on ``emb``, against an item that stores a vector and a
missing item. A string assigned to ``emb`` beside a string assigned to ``g``
gets the vector error in UpdateItem and in a TransactWriteItems Update, in
either order of the two actions. A PartiQL UPDATE gets the index key error
instead, in ExecuteStatement, BatchExecuteStatement and ExecuteTransaction.

The module skips when the target backend does not support vector indexes.
"""

from __future__ import annotations

import pytest

from search_vectors_wire import (
    create_vector_table,
    delete_table,
    message,
    signed_post,
    table_name,
)

VECTOR = {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
NOT_A_VECTOR = {"S": "x"}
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
    create_vector_table(
        name,
        {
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
            "VectorIndexes": [
                {
                    "IndexName": "vix",
                    "VectorAttribute": {"AttributeName": "emb"},
                    "Dimensions": 3,
                    "DistanceFunction": "COSINE",
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
            "BillingMode": "PAY_PER_REQUEST",
        },
    )
    try:
        item = {"pk": {"S": "v"}, "emb": VECTOR, "extra": {"S": "x"}}
        resp = signed_post("PutItem", {"TableName": name, "Item": item})
        assert resp.status_code == 200, resp.text
        yield name
    finally:
        delete_table(name)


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
