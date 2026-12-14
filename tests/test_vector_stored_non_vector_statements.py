# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A PartiQL UPDATE or an UpdateItem that assigns a value that is not a vector.

Measured on Amazon DynamoDB in us-east-1 on 14 Dec 2026, each request twice
with the same answer, on a table keyed on ``pk`` with a global secondary
index ``gix`` on the number attribute ``g`` and a three-dimension COSINE
vector index ``vix`` on ``emb``, against an item that stores a vector and a
missing item. A PartiQL UPDATE that assigns a value that is not a vector to
``emb``, as a parameter or a literal, gets the vector error in the
statement's words before its WHERE, on a missing item too, in
ExecuteStatement, BatchExecuteStatement and as the reason of an
ExecuteTransaction member. A parameter nested past 32 levels and a key
attribute update are answered first, and so is an index key of the wrong
type; a 32-level parameter, which only makes the item too deep, is answered
after, in ExecuteStatement and BatchExecuteStatement. UpdateItem answers a 32-level value after the vector error and after
an index key of the wrong type.

The module skips when the target backend does not support vector indexes.
"""

from __future__ import annotations

import pytest

from search_vectors_wire import create_vector_table, delete_table, message, signed_post, table_name
from test_vector_stored_non_vector import (
    INVALID,
    KEY_ERROR,
    NESTING,
    NOT_VECTORS,
    STATEMENT_ERRORS,
    STATEMENT_INVALID,
    TYPE_ERROR,
    VECTOR,
    cancelled,
    deep,
    refused,
    stored,
    update,
)

INDEX_KEY_ERROR = "One or more parameter values were invalid: Type mismatch for Index Key g Expected: N Actual: S IndexName: gix"
# The answer to a PartiQL UPDATE that assigns each literal to emb.
LITERAL_STATEMENT_ERRORS = {
    "'x'": STATEMENT_ERRORS["string"],
    "5": STATEMENT_ERRORS["number"],
    "[1, 2]": STATEMENT_ERRORS["short"],
    "[1, 'a', 0]": STATEMENT_INVALID
    + "Invalid type for parameter emb[1], Expected: 32-bit floating point number, Actual: S. IndexName: vix",
    "[3.50E38, 0, 0]": STATEMENT_INVALID
    + "Invalid value for parameter emb[0], Value: 3.50E+38 is outside valid range "
    "[-3.4028235E38, 3.4028235E38]. IndexName: vix",
}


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
        item = {"pk": {"S": "vector"}, "emb": VECTOR, "extra": {"S": "x"}}
        resp = signed_post("PutItem", {"TableName": name, "Item": item})
        assert resp.status_code == 200, resp.text
        yield name
    finally:
        delete_table(name)


@pytest.mark.parametrize("kind", STATEMENT_ERRORS)
def test_partiql_update_checks_a_parameter_for_the_vector_attribute_in_its_own_words(name, kind):
    """Before the WHERE: on a missing item and with a WHERE the item fails."""
    before = stored(name, "vector")
    text = STATEMENT_ERRORS[kind]
    for where in ("pk = 'missing'", "pk = 'vector' AND extra = 'nope'"):
        statement = f"UPDATE \"{name}\" SET emb = ? WHERE {where}"
        body = {"Statement": statement, "Parameters": [NOT_VECTORS[kind]]}
        refused(signed_post("ExecuteStatement", body), text)
        resp = signed_post("BatchExecuteStatement", {"Statements": [body]})
        assert resp.status_code == 200, resp.text
        error = {"Code": "ValidationError", "Message": text}
        assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
        cancelled(signed_post("ExecuteTransaction", {"TransactStatements": [body]}), [error])
    assert stored(name, "vector") == before
    assert stored(name, "missing") is None


@pytest.mark.parametrize(
    ("sent", "written", "classic"),
    [("1e39", "1E+39", "1E+39"), ("3.50E38", "3.50E+38", "3.5E+38"), ("35E37", "3.5E+38", "3.5E+38")],
)
def test_partiql_update_writes_a_component_out_of_range_as_sent(name, sent, written, classic):
    """UpdateItem writes the same component without its trailing zeros."""
    statement = f"UPDATE \"{name}\" SET emb = ? WHERE pk = 'missing'"
    value = {"L": [{"N": "0"}, {"N": sent}, {"N": "0"}]}
    text = (
        STATEMENT_INVALID + f"Invalid value for parameter emb[1], Value: {written} is outside valid "
        "range [-3.4028235E38, 3.4028235E38]. IndexName: vix"
    )
    body = {"Statement": statement, "Parameters": [value]}
    refused(signed_post("ExecuteStatement", body), text)
    resp = signed_post("ExecuteTransaction", {"TransactStatements": [body]})
    cancelled(resp, [{"Code": "ValidationError", "Message": text}])
    resp = update(name, "missing", "SET emb = :s", {":s": value})
    refused(
        resp,
        INVALID + f"Invalid value for parameter emb[1], Value: {classic} is outside valid range "
        "[-3.4028235E38, 3.4028235E38]. IndexName: vix",
    )


def test_a_transaction_member_beside_the_vector_member_has_no_reason(name):
    other = {"Statement": f"UPDATE \"{name}\" SET extra = 'y' WHERE pk = 'missing-other'"}
    body = {"Statement": f"UPDATE \"{name}\" SET emb = ? WHERE pk = 'missing'", "Parameters": [NOT_VECTORS["string"]]}
    resp = signed_post("ExecuteTransaction", {"TransactStatements": [other, body]})
    cancelled(resp, [{"Code": "None"}, {"Code": "ValidationError", "Message": STATEMENT_ERRORS["string"]}])
    assert stored(name, "missing-other") is None


def test_partiql_update_checks_the_nesting_limit_and_a_key_attribute_first(name):
    before = stored(name, "vector")
    nested = f"UPDATE \"{name}\" SET emb = ?, d = ? WHERE pk = 'vector'"
    resp = signed_post("ExecuteStatement", {"Statement": nested, "Parameters": [{"S": "x"}, deep(33)]})
    refused(resp, NESTING)
    keyed = f"UPDATE \"{name}\" SET emb = ?, pk = ? WHERE pk = '%s'"
    for pk in ("vector", "missing"):
        body = {"Statement": keyed % pk, "Parameters": [{"S": "x"}, {"S": "q"}]}
        refused(signed_post("ExecuteStatement", body), KEY_ERROR)
    body = {"Statement": keyed % "vector", "Parameters": [{"S": "x"}, {"S": "q"}]}
    resp = signed_post("ExecuteTransaction", {"TransactStatements": [body]})
    cancelled(resp, [{"Code": "ValidationError", "Message": KEY_ERROR}])
    body = {"Statement": nested, "Parameters": [{"S": "x"}, deep(33)]}
    refused(signed_post("ExecuteTransaction", {"TransactStatements": [body]}), NESTING)
    assert stored(name, "vector") == before
    assert stored(name, "missing") is None


@pytest.mark.parametrize("literal", LITERAL_STATEMENT_ERRORS)
def test_partiql_update_checks_a_literal_for_the_vector_attribute_in_its_own_words(name, literal):
    before = stored(name, "vector")
    text = LITERAL_STATEMENT_ERRORS[literal]
    for pk in ("missing", "vector"):
        statement = f"UPDATE \"{name}\" SET emb = {literal} WHERE pk = '{pk}' AND extra = 'nope'"
        refused(signed_post("ExecuteStatement", {"Statement": statement}), text)
    assert stored(name, "vector") == before
    assert stored(name, "missing") is None


@pytest.mark.parametrize("pk", ["vector", "missing"])
def test_a_literal_in_a_batch_or_a_transaction_gets_the_statement_words(name, pk):
    before = stored(name, pk)
    statement = f"UPDATE \"{name}\" SET emb = [1, 2] WHERE pk = '{pk}'"
    resp = signed_post("BatchExecuteStatement", {"Statements": [{"Statement": statement}]})
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": STATEMENT_ERRORS["short"]}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    statement = f"UPDATE \"{name}\" SET emb = 'x' WHERE pk = '{pk}'"
    resp = signed_post("ExecuteTransaction", {"TransactStatements": [{"Statement": statement}]})
    cancelled(resp, [{"Code": "ValidationError", "Message": STATEMENT_ERRORS["string"]}])
    assert stored(name, pk) == before


@pytest.mark.parametrize("pk", ["vector", "missing"])
def test_partiql_update_checks_the_vector_before_a_32_level_value(name, pk):
    before = stored(name, pk)
    statement = f"UPDATE \"{name}\" SET %s WHERE pk = '{pk}'"
    x = {"S": "x"}
    body = {"Statement": statement % "emb = ?, d = ?", "Parameters": [x, deep(32)]}
    refused(signed_post("ExecuteStatement", body), STATEMENT_ERRORS["string"])
    resp = signed_post("BatchExecuteStatement", {"Statements": [body]})
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": STATEMENT_ERRORS["string"]}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    body = {"Statement": statement % "emb = ?, d = ?", "Parameters": [NOT_VECTORS["short"], deep(32)]}
    refused(signed_post("ExecuteStatement", body), STATEMENT_ERRORS["short"])
    body = {"Statement": statement % "emb = ?, g = ?, d = ?", "Parameters": [x, x, deep(32)]}
    refused(signed_post("ExecuteStatement", body), INDEX_KEY_ERROR)
    body = {"Statement": statement % "emb = ?, pk = ?, d = ?", "Parameters": [x, x, deep(32)]}
    refused(signed_post("ExecuteStatement", body), KEY_ERROR)
    assert stored(name, pk) == before


@pytest.mark.parametrize("pk", ["vector", "missing"])
def test_update_item_answers_a_32_level_value_after_the_vector_and_the_index_key(name, pk):
    before = stored(name, pk)
    x = {"S": "x"}
    refused(update(name, pk, "SET emb = :s, d = :d", {":s": x, ":d": deep(32)}), TYPE_ERROR)
    values = {":s": x, ":g": x, ":d": deep(32)}
    refused(update(name, pk, "SET emb = :s, g = :g, d = :d", values), TYPE_ERROR)
    for expression in ("SET g = :g, d = :d", "SET d = :d, g = :g"):
        refused(update(name, pk, expression, {":g": x, ":d": deep(32)}), INDEX_KEY_ERROR)
    for expression in ("SET pk = :p, d = :d", "SET d = :d, pk = :p"):
        refused(update(name, pk, expression, {":p": x, ":d": deep(32)}), KEY_ERROR)
    resp = update(name, pk, "SET emb = :s, d = :d", {":s": x, ":d": deep(33)})
    assert resp.status_code == 400, resp.text
    assert message(resp).endswith(NESTING), resp.text
    assert stored(name, pk) == before

