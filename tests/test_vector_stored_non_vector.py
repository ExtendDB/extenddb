# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Writes to an item whose stored vector attribute is not a vector.

An item written before its table had a vector index can hold any value under
the attribute the index names. Measured on Amazon DynamoDB in us-east-1 on
13 Dec 2026, each request twice on separate items with the same answer, on a
table whose items were written before UpdateTable added a three-dimension
COSINE index on ``emb``. The stored values refused below are a string, a
number, a list of strings, a list of two numbers, an empty list, NULL, and a
list with a component outside the 32-bit float range; the service refused a
map, a boolean, a number set, a binary, a list of four numbers and a mixed
list the same way, and served a list it accepts as a vector, such as
``[1e-50, 0, 0]``, ``[0, 0, 0]`` under COSINE and ``[1.0, 0.00, 0]``.

An UpdateItem that changes the item and leaves the value under ``emb`` as it
is gets ``ValidationException`` ``Schema violation``. That covers an update
that names ``emb`` through a path, as ``SET emb = emb, extra = :z`` and
``SET emb = if_not_exists(emb, :v), extra = :z`` do, and one that copies it,
as ``SET copied = emb`` does. A value placeholder assigned to ``emb`` is
checked as a vector whatever the item holds, so ``SET emb = :s`` with the
stored value gets the vector type, size or range error, alone or beside a
change. That check comes after the nesting limit and a key attribute update
(measured 14 Dec 2026) and before the condition. A failing condition and an
expression evaluation error are answered before ``Schema violation``. An update that removes ``emb`` or gives it a vector is served, and so
is one that changes nothing. SearchVectors does not return an item whose
stored value the index cannot hold, and returns it once an update gives it a
vector. A TransactWriteItems Update is cancelled with a
``ValidationError`` reason whose message is ``One or more parameter values
were invalid``, and every member reports its own reason. A PartiQL UPDATE
gets ``One or more parameter values were invalid: Schema violation against
backfilling index``, in ExecuteStatement and in a BatchExecuteStatement
response; one that sets a value nested past the item limit gets the nesting
refusal instead. A PartiQL UPDATE that assigns a value that is not a vector to
``emb`` gets the vector error in the statement's words before its WHERE, on a
missing item too, in ExecuteStatement, BatchExecuteStatement and as the
reason of an ExecuteTransaction member (measured 14 Dec 2026). PutItem, DeleteItem, BatchWriteItem, and the Put, Delete
and ConditionCheck members of a transaction are served. The answers did not
change with the index projection (ALL, KEYS_ONLY, INCLUDE).

The module skips when the target backend does not support vector indexes.
"""

from __future__ import annotations

import time

import pytest

from search_vectors_wire import (
    ENDPOINT_VAR,
    INDEX_NOT_SUPPORTED,
    delete_table,
    expect_vectors,
    message,
    signed_post,
    table_name,
    wait_active,
)

VECTOR = {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
NOT_VECTORS = {
    "string": {"S": "not a vector"},
    "number": {"N": "5"},
    "strings": {"L": [{"S": "a"}, {"S": "b"}, {"S": "c"}]},
    "short": {"L": [{"N": "1"}, {"N": "2"}]},
    "empty": {"L": []},
    "null": {"NULL": True},
    "overflow": {"L": [{"N": "1" + "0" * 39}, {"N": "0"}, {"N": "0"}]},
}
SCHEMA_VIOLATION = "Schema violation"
TRANSACTION_REASON = {"Code": "ValidationError", "Message": "One or more parameter values were invalid"}
PARTIQL_MESSAGE = "One or more parameter values were invalid: Schema violation against backfilling index"
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]"
CCF = {"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"}
X = {":o": {"S": "x"}}
# The updates that change nothing: each is served whatever the item stores.
NO_OPS = (("SET emb = emb", None), ("REMOVE nope", None), ("SET extra = :o", X))
INVALID = "One or more parameter values were invalid. "
TYPE_ERROR = INVALID + "Invalid type for parameter emb, Expected: 32-bit floating point number list IndexName: vix"
# The answer to a value placeholder that assigns each stored value to emb.
LITERAL_ERRORS = {
    "string": TYPE_ERROR,
    "number": TYPE_ERROR,
    "strings": INVALID
    + "Invalid type for parameter emb[0], Expected: 32-bit floating point number, Actual: S. IndexName: vix",
    "short": INVALID + "Invalid size for parameter emb, Expected: 3, Actual: 2 IndexName: vix",
    "empty": INVALID + "Invalid size for parameter emb, Expected: 3, Actual: 0 IndexName: vix",
    "null": TYPE_ERROR,
    "overflow": INVALID
    + "Invalid value for parameter emb[0], Value: 1E+39 is outside valid range "
    "[-3.4028235E38, 3.4028235E38]. IndexName: vix",
}

KEY_ERROR = "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"
# The service prefixes this with "1 validation error detected: ".
NESTING = "Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit"
STATEMENT_INVALID = "One or more parameter values are not valid. One or more parameter values were invalid . "
# The answer to a PartiQL UPDATE that assigns each value to emb as a parameter.
STATEMENT_ERRORS = {
    "string": STATEMENT_INVALID + "Invalid type for parameter emb, Expected: L, Actual: S. IndexName: vix",
    "number": STATEMENT_INVALID + "Invalid type for parameter emb, Expected: L, Actual: N. IndexName: vix",
    "null": STATEMENT_INVALID + "Invalid type for parameter emb, Expected: L, Actual: NULL. IndexName: vix",
    "strings": STATEMENT_INVALID
    + "Invalid type for parameter emb[0], Expected: 32-bit floating point number, Actual: S. IndexName: vix",
    "short": STATEMENT_INVALID + "Invalid size for parameter emb, Expected: 3, Actual: 2. IndexName: vix",
    "overflow": STATEMENT_INVALID
    + "Invalid value for parameter emb[0], Value: 1" + "0" * 39 + " is outside valid range "
    "[-3.4028235E38, 3.4028235E38]. IndexName: vix",
}

# Every item the module writes before the index exists: (name, emb or None).
ITEMS = [(f"{kind}-{use}", value) for kind, value in NOT_VECTORS.items() for use in ("set", "tx")]
ITEMS += [(f"string-{use}", NOT_VECTORS["string"]) for use in (
    "allnew", "allold", "condpass", "condfail", "remove", "setvalid", "same",
    "selfchange", "legacy", "partiql", "partiqlbatch", "partiqltx", "txcond", "txtwo", "put", "delete", "batchput",
    "batchdelete", "txput", "txdelete", "txcheck", "ifne", "copied", "evalerr", "deep", "deepbatch", "deeptx",
    "literalccf", "cap1", "cap2", "cap3", "cap4",
)]
ITEMS += [(f"{kind}-same", value) for kind, value in NOT_VECTORS.items()]
ITEMS += [(f"{kind}-sameplus", value) for kind, value in NOT_VECTORS.items()]
ITEMS += [(f"{kind}-{use}", value) for kind, value in NOT_VECTORS.items() for use in ("noop", "search")]
ITEMS += [("vector", VECTOR), ("vector-tx", VECTOR), ("absent", None)]
ITEMS += [(f"vector-cap{i}", VECTOR) for i in range(1, 4)]


def key(pk: str) -> dict:
    return {"pk": {"S": pk}}


def stored(name: str, pk: str) -> dict | None:
    resp = signed_post("GetItem", {"TableName": name, "Key": key(pk), "ConsistentRead": True})
    assert resp.status_code == 200, resp.text
    return resp.json().get("Item")


def original(pk: str) -> dict:
    value = dict(ITEMS)[pk]
    item = {**key(pk), "extra": {"S": "x"}}
    if value is not None:
        item["emb"] = value
    return item


def found(name: str) -> set[str]:
    """The keys SearchVectors returns from ``vix`` for a search at VECTOR."""
    body = {"TableName": name, "IndexName": "vix", "SearchVector": VECTOR["L"], "TopK": 50}
    resp = signed_post("SearchVectors", body)
    assert resp.status_code == 200, resp.text
    return {result["Item"]["pk"]["S"] for result in resp.json()["SearchResults"]}


def found_with(name: str, pk: str) -> set[str]:
    """Search until the result holds ``pk`` or the deadline passes, because the
    index is eventually consistent."""
    deadline = time.monotonic() + (10.0 if ENDPOINT_VAR else 120.0)
    keys = found(name)
    while pk not in keys and time.monotonic() < deadline:
        time.sleep(0.2 if ENDPOINT_VAR else 2.0)
        keys = found(name)
    return keys


def refused(resp, text: str) -> None:
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#ValidationException"), resp.text
    assert message(resp) == text, resp.text


def cancelled(resp, reasons: list[dict]) -> None:
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["__type"].endswith("#TransactionCanceledException"), resp.text
    codes = ", ".join(r["Code"] for r in reasons)
    assert message(resp) == CANCELLED.format(codes), resp.text
    assert body["CancellationReasons"] == reasons, resp.text


@pytest.fixture(scope="module")
def name():
    """A table whose items were written before its vector index was added."""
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
        for pk, _ in ITEMS:
            resp = signed_post("PutItem", {"TableName": name, "Item": original(pk)})
            assert resp.status_code == 200, resp.text
        index = {
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "emb"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
        }
        resp = signed_post(
            "UpdateTable", {"TableName": name, "VectorIndexUpdates": [{"Create": index}]}
        )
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


def update(name: str, pk: str, expression: str, values: dict | None = None, **extra):
    body = {"TableName": name, "Key": key(pk), "UpdateExpression": expression, **extra}
    if values:
        body["ExpressionAttributeValues"] = values
    return signed_post("UpdateItem", body)


def transact_update(name: str, pk: str, expression: str = "SET extra = :z", **extra) -> dict:
    return {
        "Update": {
            "TableName": name,
            "Key": key(pk),
            "UpdateExpression": expression,
            "ExpressionAttributeValues": {":z": {"S": "z"}},
            **extra,
        }
    }


@pytest.mark.parametrize("kind", NOT_VECTORS)
def test_an_update_that_leaves_the_vector_alone_is_a_schema_violation(name, kind):
    pk = f"{kind}-set"
    refused(update(name, pk, "SET extra = :z", {":z": {"S": "z"}}), SCHEMA_VIOLATION)
    assert stored(name, pk) == original(pk)


@pytest.mark.parametrize("kind", NOT_VECTORS)
def test_a_transacted_update_that_leaves_the_vector_alone_is_cancelled(name, kind):
    pk = f"{kind}-tx"
    resp = signed_post("TransactWriteItems", {"TransactItems": [transact_update(name, pk)]})
    cancelled(resp, [TRANSACTION_REASON])
    assert stored(name, pk) == original(pk)


@pytest.mark.parametrize(
    ("pk", "extra"),
    [
        ("string-allnew", {"ReturnValues": "ALL_NEW"}),
        ("string-allold", {"ReturnValues": "ALL_OLD"}),
        ("string-condpass", {"ConditionExpression": "attribute_exists(pk)"}),
    ],
)
def test_return_values_and_a_passing_condition_do_not_change_the_answer(name, pk, extra):
    refused(update(name, pk, "SET extra = :z", {":z": {"S": "z"}}, **extra), SCHEMA_VIOLATION)
    assert stored(name, pk) == original(pk)


def test_a_failing_condition_wins(name):
    pk = "string-condfail"
    resp = update(
        name,
        pk,
        "SET extra = :z",
        {":z": {"S": "z"}},
        ConditionExpression="attribute_exists(nope)",
        ReturnValuesOnConditionCheckFailure="ALL_OLD",
    )
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("#ConditionalCheckFailedException"), resp.text
    assert resp.json()["Item"] == original(pk), resp.text
    assert stored(name, pk) == original(pk)
    pk = "string-txcond"
    resp = signed_post(
        "TransactWriteItems",
        {
            "TransactItems": [
                transact_update(
                    name,
                    pk,
                    ConditionExpression="attribute_exists(nope)",
                    ReturnValuesOnConditionCheckFailure="ALL_OLD",
                )
            ]
        },
    )
    cancelled(resp, [{**CCF, "Item": original(pk)}])
    assert stored(name, pk) == original(pk)


@pytest.mark.parametrize("kind", NOT_VECTORS)
def test_a_value_placeholder_for_the_vector_attribute_is_checked_as_a_vector(name, kind):
    value = NOT_VECTORS[kind]
    refused(update(name, f"{kind}-same", "SET emb = :s", {":s": value}), LITERAL_ERRORS[kind])
    assert stored(name, f"{kind}-same") == original(f"{kind}-same")
    pk = f"{kind}-sameplus"
    resp = update(name, pk, "SET emb = :s, extra = :z", {":s": value, ":z": {"S": "z"}})
    refused(resp, LITERAL_ERRORS[kind])
    assert stored(name, pk) == original(pk)


def test_a_value_placeholder_for_the_vector_attribute_is_checked_before_the_condition(name):
    other = {":s": {"S": "other"}, ":nope": {"S": "nope"}}
    pk = "string-literalccf"
    resp = update(name, pk, "SET emb = :s", other, ConditionExpression="extra = :nope")
    refused(resp, TYPE_ERROR)
    resp = update(name, "vector", "SET emb = :s", other, ConditionExpression="extra = :nope")
    refused(resp, TYPE_ERROR)
    resp = update(name, "missing", "SET emb = :s", {":s": {"S": "other"}}, ConditionExpression="attribute_exists(pk)")
    refused(resp, TYPE_ERROR)
    assert stored(name, pk) == original(pk)
    assert stored(name, "missing") is None


def test_a_key_attribute_update_and_the_nesting_limit_come_before_the_vector_check(name):
    before = stored(name, "vector")
    for pk in ("vector", "missing"):
        values = {":s": {"S": "other"}, ":p": {"S": "q"}}
        refused(update(name, pk, "SET emb = :s, pk = :p", values), KEY_ERROR)
        refused(update(name, pk, "SET pk = :p, emb = :s", values), KEY_ERROR)
        resp = update(name, pk, "SET emb = :s, d = :d", {":s": {"S": "other"}, ":d": deep(33)})
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("#ValidationException"), resp.text
        assert message(resp).endswith(NESTING), resp.text
    assert stored(name, "vector") == before
    assert stored(name, "missing") is None


def test_an_update_that_writes_the_vector_attribute_is_served(name):
    resp = update(name, "string-remove", "REMOVE emb")
    assert (resp.status_code, resp.json()) == (200, {}), resp.text
    assert stored(name, "string-remove") == {**key("string-remove"), "extra": {"S": "x"}}
    resp = update(name, "string-setvalid", "SET emb = :v", {":v": VECTOR})
    assert (resp.status_code, resp.json()) == (200, {}), resp.text
    assert stored(name, "string-setvalid") == {**original("string-setvalid"), "emb": VECTOR}


def test_naming_the_vector_attribute_beside_a_change_does_not_exempt_it(name):
    pk = "string-selfchange"
    refused(update(name, pk, "SET emb = emb, extra = :z", {":z": {"S": "z"}}), SCHEMA_VIOLATION)
    refused(update(name, pk, "SET emb = emb REMOVE extra"), SCHEMA_VIOLATION)
    assert stored(name, pk) == original(pk)


def test_a_path_or_a_copy_of_the_vector_attribute_does_not_exempt_it(name):
    refused(
        update(name, "string-ifne", "SET emb = if_not_exists(emb, :v), extra = :z", {":v": VECTOR, ":z": {"S": "z"}}),
        SCHEMA_VIOLATION,
    )
    assert stored(name, "string-ifne") == original("string-ifne")
    refused(update(name, "string-copied", "SET copied = emb"), SCHEMA_VIOLATION)
    assert stored(name, "string-copied") == original("string-copied")


def test_an_evaluation_error_is_answered_first(name):
    pk = "string-evalerr"
    resp = update(name, pk, "SET extra = nope + :one", {":one": {"N": "1"}})
    refused(resp, "The provided expression refers to an attribute that does not exist in the item")
    assert stored(name, pk) == original(pk)


@pytest.mark.parametrize("kind", NOT_VECTORS)
def test_an_update_that_changes_nothing_is_served(name, kind):
    pk = f"{kind}-noop"
    for expression, values in NO_OPS:
        resp = update(name, pk, expression, values)
        assert (resp.status_code, resp.json()) == (200, {}), resp.text
    assert stored(name, pk) == original(pk)


@pytest.mark.parametrize("kind", NOT_VECTORS)
def test_an_item_out_of_the_index_is_found_once_it_holds_a_vector(name, kind):
    pk = f"{kind}-search"
    for expression, values in NO_OPS:
        resp = update(name, pk, expression, values)
        assert (resp.status_code, resp.json()) == (200, {}), resp.text
    keys = found_with(name, "vector")
    assert "vector" in keys and pk not in keys, keys
    resp = update(name, pk, "SET emb = :v", {":v": VECTOR})
    assert (resp.status_code, resp.json()) == (200, {}), resp.text
    assert pk in found_with(name, pk)


def test_a_stored_vector_and_an_absent_attribute_are_served(name):
    for pk in ("vector", "absent"):
        resp = update(name, pk, "SET extra = :z", {":z": {"S": "z"}})
        assert (resp.status_code, resp.json()) == (200, {}), resp.text
        assert stored(name, pk) == {**original(pk), "extra": {"S": "z"}}


def test_attribute_updates_get_the_same_answer(name):
    resp = signed_post(
        "UpdateItem",
        {
            "TableName": name,
            "Key": key("string-legacy"),
            "AttributeUpdates": {"extra": {"Action": "PUT", "Value": {"S": "z"}}},
        },
    )
    refused(resp, SCHEMA_VIOLATION)
    assert stored(name, "string-legacy") == original("string-legacy")


def test_partiql_update(name):
    statement = f"UPDATE \"{name}\" SET extra = 'z' WHERE pk = '%s'"
    refused(
        signed_post("ExecuteStatement", {"Statement": statement % "string-partiql"}),
        PARTIQL_MESSAGE,
    )
    resp = signed_post(
        "BatchExecuteStatement", {"Statements": [{"Statement": statement % "string-partiqlbatch"}]}
    )
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": PARTIQL_MESSAGE}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    resp = signed_post(
        "ExecuteTransaction",
        {"TransactStatements": [{"Statement": statement % "string-partiqltx"}]},
    )
    cancelled(resp, [TRANSACTION_REASON])
    assert stored(name, "string-partiql") == original("string-partiql")
    assert stored(name, "string-partiqlbatch") == original("string-partiqlbatch")
    assert stored(name, "string-partiqltx") == original("string-partiqltx")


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


def test_a_batch_charges_a_refused_update_twice_the_units_it_would_use(name):
    """The refused statement is charged twice the write units of the larger of
    the stored and the updated item, in CapacityUnits alone and only when a
    statement on the table succeeded."""

    def batch(statements, granularity="TOTAL"):
        body = {"Statements": [{"Statement": s} for s in statements], "ReturnConsumedCapacity": granularity}
        resp = signed_post("BatchExecuteStatement", body)
        assert resp.status_code == 200, resp.text
        return resp.json()

    def st(pk, setter="extra = 'q'"):
        return f"UPDATE \"{name}\" SET {setter} WHERE pk = '{pk}'"

    body = batch([st("string-cap1"), st("vector-cap1")])
    assert body["ConsumedCapacity"] == [{"TableName": name, "CapacityUnits": 3.0}], body
    body = batch([st("vector-cap2"), st("string-cap2")], "INDEXES")
    assert body["ConsumedCapacity"] == [
        {"TableName": name, "CapacityUnits": 3.0, "Table": {"CapacityUnits": 1.0}}
    ], body
    body = batch([st("string-cap3")])
    assert "ConsumedCapacity" not in body, body
    grown = "extra = '" + "g" * 2500 + "'"
    body = batch([st("string-cap4", grown), st("vector-cap3")])
    assert body["ConsumedCapacity"] == [{"TableName": name, "CapacityUnits": 7.0}], body
    for pk in ("string-cap1", "string-cap2", "string-cap3", "string-cap4"):
        assert stored(name, pk) == original(pk)


def deep(levels: int) -> dict:
    value = {"S": "leaf"}
    for _ in range(levels):
        value = {"M": {"a": value}}
    return value


def test_partiql_update_past_the_nesting_limit_gets_the_nesting_refusal(name):
    nesting = "Nesting Levels have exceeded supported limits"
    statement = f"UPDATE \"{name}\" SET d = ? WHERE pk = '%s'"
    resp = signed_post(
        "ExecuteStatement", {"Statement": statement % "string-deep", "Parameters": [deep(32)]}
    )
    refused(resp, nesting)
    resp = signed_post(
        "BatchExecuteStatement",
        {"Statements": [{"Statement": statement % "string-deepbatch", "Parameters": [deep(32)]}]},
    )
    assert resp.status_code == 200, resp.text
    error = {"Code": "ValidationError", "Message": nesting}
    assert resp.json() == {"Responses": [{"Error": error, "TableName": name}]}, resp.text
    resp = signed_post(
        "ExecuteTransaction",
        {"TransactStatements": [{"Statement": statement % "string-deeptx", "Parameters": [deep(32)]}]},
    )
    cancelled(resp, [error])
    for pk in ("string-deep", "string-deepbatch", "string-deeptx"):
        assert stored(name, pk) == original(pk)


def test_every_member_of_a_transaction_reports_its_reason(name):
    check = {
        "ConditionCheck": {
            "TableName": name,
            "Key": key("vector"),
            "ConditionExpression": "attribute_exists(nope)",
        }
    }
    bad = transact_update(name, "string-txtwo")
    resp = signed_post("TransactWriteItems", {"TransactItems": [bad, check]})
    cancelled(resp, [TRANSACTION_REASON, CCF])
    resp = signed_post("TransactWriteItems", {"TransactItems": [check, bad]})
    cancelled(resp, [CCF, TRANSACTION_REASON])
    good = transact_update(name, "vector-tx")
    resp = signed_post("TransactWriteItems", {"TransactItems": [bad, good]})
    cancelled(resp, [TRANSACTION_REASON, {"Code": "None"}])
    assert stored(name, "string-txtwo") == original("string-txtwo")
    assert stored(name, "vector-tx") == original("vector-tx")


def test_writes_that_replace_or_delete_the_item_are_served(name):
    replacement = {**key("string-put"), "extra": {"S": "z"}}
    resp = signed_post("PutItem", {"TableName": name, "Item": replacement, "ReturnValues": "ALL_OLD"})
    assert (resp.status_code, resp.json()) == (200, {"Attributes": original("string-put")}), resp.text
    resp = signed_post(
        "DeleteItem", {"TableName": name, "Key": key("string-delete"), "ReturnValues": "ALL_OLD"}
    )
    assert (resp.status_code, resp.json()) == (
        200,
        {"Attributes": original("string-delete")},
    ), resp.text
    resp = signed_post(
        "BatchWriteItem",
        {
            "RequestItems": {
                name: [
                    {"PutRequest": {"Item": {**key("string-batchput"), "extra": {"S": "z"}}}},
                    {"DeleteRequest": {"Key": key("string-batchdelete")}},
                ]
            }
        },
    )
    assert (resp.status_code, resp.json()) == (200, {"UnprocessedItems": {}}), resp.text
    resp = signed_post(
        "TransactWriteItems",
        {
            "TransactItems": [
                {"Put": {"TableName": name, "Item": {**key("string-txput"), "extra": {"S": "z"}}}},
                {"Delete": {"TableName": name, "Key": key("string-txdelete")}},
                {
                    "ConditionCheck": {
                        "TableName": name,
                        "Key": key("string-txcheck"),
                        "ConditionExpression": "attribute_exists(pk)",
                    }
                },
            ]
        },
    )
    assert (resp.status_code, resp.json()) == (200, {}), resp.text
    assert stored(name, "string-put") == replacement
    assert stored(name, "string-batchput") == {**key("string-batchput"), "extra": {"S": "z"}}
    assert stored(name, "string-txput") == {**key("string-txput"), "extra": {"S": "z"}}
    for pk in ("string-delete", "string-batchdelete", "string-txdelete"):
        assert stored(name, pk) is None
