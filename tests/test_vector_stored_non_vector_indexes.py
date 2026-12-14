# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Updates to an item that holds a non-vector under one of two vector indexes.

Measured on Amazon DynamoDB in us-east-1 on 13 Dec 2026, each request twice
with the same answer, on a table whose items were written before UpdateTable
added ``vix1`` on ``e1`` (three dimensions, COSINE, search schema HASH on
``tenant``) and then ``vix2`` on ``e2`` (three dimensions, COSINE).

An UpdateItem that changes the item and leaves a stored non-vector under the
attribute of either index gets ``ValidationException`` ``Schema violation``,
whether the change is to an unrelated attribute, to the other index's vector
attribute, or to the search schema attribute. A value placeholder assigned to
the other index's attribute that is not a vector gets that index's type error
first. With values refused by both indexes, UpdateItem and TransactWriteItems
report ``vix1``, the first by index name, whatever the order of the actions;
ExecuteStatement reports one index whatever the order of the actions. A TransactWriteItems Update over either index is cancelled with a
``ValidationError`` reason whose message is ``One or more parameter values
were invalid``.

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

V = {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
V2 = {"L": [{"N": "0"}, {"N": "1"}, {"N": "0"}]}
BAD = {"S": "not a vector"}
SCHEMA_VIOLATION = "Schema violation"
TRANSACTION_REASON = {"Code": "ValidationError", "Message": "One or more parameter values were invalid"}
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]"

# Every item the module writes before the indexes exist.
ITEMS = {
    "first": {"e1": BAD, "e2": V},
    "second": {"e1": V, "e2": BAD},
    "second-tx": {"e1": V, "e2": BAD},
    "other-valid": {"e1": BAD, "e2": V},
    "other-invalid": {"e1": BAD, "e2": V},
    "tenant": {"e1": BAD, "tenant": {"S": "t0"}},
}


def key(pk: str) -> dict:
    return {"pk": {"S": pk}}


def original(pk: str) -> dict:
    return {**key(pk), "extra": {"S": "x"}, **ITEMS[pk]}


def stored(name: str, pk: str) -> dict | None:
    resp = signed_post("GetItem", {"TableName": name, "Key": key(pk), "ConsistentRead": True})
    assert resp.status_code == 200, resp.text
    return resp.json().get("Item")


def refused(resp, text: str) -> None:
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#ValidationException"), resp.text
    assert message(resp) == text, resp.text


def index(name: str, attribute: str, schema: list | None = None) -> dict:
    body = {
        "IndexName": name,
        "VectorAttribute": {"AttributeName": attribute},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"},
    }
    if schema:
        body["SearchSchema"] = schema
    return body


@pytest.fixture(scope="module")
def name():
    """A table whose items were written before its two vector indexes."""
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
        for pk in ITEMS:
            resp = signed_post("PutItem", {"TableName": name, "Item": original(pk)})
            assert resp.status_code == 200, resp.text
        schema = [{"AttributeName": "tenant", "SearchSchemaElementType": "HASH"}]
        first = {
            "TableName": name,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"},
            ],
            "VectorIndexUpdates": [{"Create": index("vix1", "e1", schema)}],
        }
        resp = signed_post("UpdateTable", first)
        if resp.status_code == 400 and message(resp) == INDEX_NOT_SUPPORTED:
            if expect_vectors() is True:
                pytest.fail("EXTENDDB_EXPECT_VECTORS=1 but the backend refuses vector indexes")
            pytest.skip("target backend does not support vector indexes")
        assert resp.status_code == 200, resp.text
        assert expect_vectors() is not False, "EXTENDDB_EXPECT_VECTORS=0 but the index was added"
        wait_active(name)
        second = {"TableName": name, "VectorIndexUpdates": [{"Create": index("vix2", "e2")}]}
        resp = signed_post("UpdateTable", second)
        assert resp.status_code == 200, resp.text
        wait_active(name)
        yield name
    finally:
        try:
            wait_active(name)
        finally:
            delete_table(name)


def update(name: str, pk: str, expression: str, values: dict):
    return signed_post(
        "UpdateItem",
        {
            "TableName": name,
            "Key": key(pk),
            "UpdateExpression": expression,
            "ExpressionAttributeValues": values,
        },
    )


@pytest.mark.parametrize("pk", ["first", "second"])
def test_a_non_vector_under_either_index_is_a_schema_violation(name, pk):
    refused(update(name, pk, "SET extra = :z", {":z": {"S": "z"}}), SCHEMA_VIOLATION)
    assert stored(name, pk) == original(pk)


def test_a_change_to_the_other_vector_attribute_keeps_the_stored_value(name):
    refused(update(name, "other-valid", "SET e2 = :v", {":v": V2}), SCHEMA_VIOLATION)
    assert stored(name, "other-valid") == original("other-valid")
    refused(
        update(name, "other-invalid", "SET e2 = :b", {":b": BAD}),
        "One or more parameter values were invalid. Invalid type for parameter e2, "
        "Expected: 32-bit floating point number list IndexName: vix2",
    )
    assert stored(name, "other-invalid") == original("other-invalid")


@pytest.mark.parametrize("pk", ["second", "missing"])
def test_the_first_index_is_reported_whatever_the_order_of_the_actions(name, pk):
    """``vix1`` sorts first by name. A statement names the index the service
    lists first, which is not always the first by name or by creation, and
    the order of its actions does not change it."""
    before = stored(name, pk)
    short = {"L": [{"N": "1"}, {"N": "2"}]}
    classic = "One or more parameter values were invalid. Invalid size for parameter e1, Expected: 3, Actual: 2 IndexName: vix1"
    statement = "One or more parameter values are not valid. One or more parameter values were invalid . "
    statement_texts = {
        statement + "Invalid size for parameter e1, Expected: 3, Actual: 2. IndexName: vix1",
        statement + "Invalid type for parameter e2, Expected: L, Actual: S. IndexName: vix2",
    }
    answers = set()
    for sets in (("e2", "e1"), ("e1", "e2")):
        expression = "SET " + ", ".join(f"{a} = :{a}" for a in sets)
        values = {":e1": short, ":e2": BAD}
        refused(update(name, pk, expression, values), classic)
        member = {
            "Update": {
                "TableName": name,
                "Key": key(pk),
                "UpdateExpression": expression,
                "ExpressionAttributeValues": values,
            }
        }
        resp = signed_post("TransactWriteItems", {"TransactItems": [member]})
        assert resp.status_code == 400, resp.text
        assert resp.json()["CancellationReasons"] == [{"Code": "ValidationError", "Message": classic}], resp.text
        parameters = [{"e1": short, "e2": BAD}[a] for a in sets]
        sql = f"UPDATE \"{name}\" SET " + ", ".join(f"{a} = ?" for a in sets) + f" WHERE pk = '{pk}'"
        resp = signed_post("ExecuteStatement", {"Statement": sql, "Parameters": parameters})
        assert resp.status_code == 400, resp.text
        assert message(resp) in statement_texts, resp.text
        answers.add(message(resp))
    assert len(answers) == 1, answers
    assert stored(name, pk) == before


def test_a_change_to_the_search_schema_attribute_keeps_the_stored_value(name):
    refused(update(name, "tenant", "SET tenant = :t", {":t": {"S": "t1"}}), SCHEMA_VIOLATION)
    assert stored(name, "tenant") == original("tenant")


def test_a_transacted_update_over_the_second_index_is_cancelled(name):
    member = {
        "Update": {
            "TableName": name,
            "Key": key("second-tx"),
            "UpdateExpression": "SET extra = :z",
            "ExpressionAttributeValues": {":z": {"S": "z"}},
        }
    }
    resp = signed_post("TransactWriteItems", {"TransactItems": [member]})
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["__type"].endswith("#TransactionCanceledException"), resp.text
    assert message(resp) == CANCELLED.format("ValidationError"), resp.text
    assert body["CancellationReasons"] == [TRANSACTION_REASON], resp.text
    assert stored(name, "second-tx") == original("second-tx")
