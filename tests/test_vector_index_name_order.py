# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The vector index a refusal names when several refuse, with names that a
database collation sorts another way than their bytes.

Measured on Amazon DynamoDB in us-east-1 on 15 Dec 2026, each request twice
with the same answer, on a table created with the vector indexes ``vixa`` on
``a1``, ``vix_b`` on ``a2`` and ``Vzz`` on ``a3`` (three dimensions, COSINE,
in that order in CreateTable), against an item that stores a vector under
each. A string assigned to two or three of the attributes is refused for the
index whose name sorts first by its bytes, whatever the order of the
actions, in UpdateItem, a TransactWriteItems Update, ExecuteStatement,
BatchExecuteStatement and ExecuteTransaction.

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
INDEXES = {"a1": "vixa", "a2": "vix_b", "a3": "Vzz"}
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]"
# Each set of attributes given a string, and the index the service names.
SETS = [
    (("a1", "a2", "a3"), "a3"),
    (("a3", "a2", "a1"), "a3"),
    (("a1", "a2"), "a2"),
    (("a2", "a1"), "a2"),
    (("a2", "a3"), "a3"),
    (("a1", "a3"), "a3"),
]


def classic(attribute: str) -> str:
    return (
        f"One or more parameter values were invalid. Invalid type for parameter {attribute}, "
        f"Expected: 32-bit floating point number list IndexName: {INDEXES[attribute]}"
    )


def statement_text(attribute: str) -> str:
    return (
        "One or more parameter values are not valid. One or more parameter values were invalid . "
        f"Invalid type for parameter {attribute}, Expected: L, Actual: S. IndexName: {INDEXES[attribute]}"
    )


@pytest.fixture(scope="module")
def name():
    name = table_name()
    index = lambda index_name, attribute: {  # noqa: E731
        "IndexName": index_name,
        "VectorAttribute": {"AttributeName": attribute},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"},
    }
    create_vector_table(
        name,
        {
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "VectorIndexes": [index(n, a) for a, n in INDEXES.items()],
            "BillingMode": "PAY_PER_REQUEST",
        },
    )
    try:
        item = {"pk": {"S": "v"}, "a1": VECTOR, "a2": VECTOR, "a3": VECTOR}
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


@pytest.mark.parametrize(("attributes", "named"), SETS)
def test_update_item_names_the_first_index_by_the_bytes_of_its_name(name, attributes, named):
    update = {
        "TableName": name,
        "Key": {"pk": {"S": "v"}},
        "UpdateExpression": "SET " + ", ".join(f"{a} = :s" for a in attributes),
        "ExpressionAttributeValues": {":s": NOT_A_VECTOR},
    }
    refused(signed_post("UpdateItem", update), classic(named))
    cancelled(signed_post("TransactWriteItems", {"TransactItems": [{"Update": update}]}), classic(named))


@pytest.mark.parametrize(("attributes", "named"), SETS)
def test_a_partiql_update_names_the_first_index_by_the_bytes_of_its_name(name, attributes, named):
    sets = ", ".join(f"{a} = ?" for a in attributes)
    body = {
        "Statement": f"UPDATE \"{name}\" SET {sets} WHERE pk = 'v'",
        "Parameters": [NOT_A_VECTOR] * len(attributes),
    }
    refused(signed_post("ExecuteStatement", body), statement_text(named))
    resp = signed_post("BatchExecuteStatement", {"Statements": [body]})
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": statement_text(named)}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    cancelled(signed_post("ExecuteTransaction", {"TransactStatements": [body]}), statement_text(named))
