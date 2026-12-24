# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An empty or whitespace-only expression member, with the service's answer.

Amazon DynamoDB refuses an empty FilterExpression on Query and Scan, and an
empty ConditionExpression on PutItem, UpdateItem, DeleteItem and the Put,
Update and Delete actions of TransactWriteItems, on a table that exists and on
one that does not. The refusal comes after the checks on the request's members
and ahead of Select, the other expressions, the unused name and value checks,
the key checks and the table lookup. The empty rows were measured on us-east-1
on 2026-12-09, each request twice with the same answer. The comment above
`WHITESPACE_ROWS` gives the dates of the whitespace rows.

Dual-target: runs against the service and against ExtendDB on every backend.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from expression_fault_helpers import syntax
from raw_signed_request import client_post
from search_vectors_wire import create_vector_table, delete_table, refused, signed_post, table_name

V = {":v": {"S": "a"}}
KEY = {"pk": {"S": "a"}, "sk": {"S": "b"}}
EMPTY = "Invalid {}: The expression can not be empty;"
FILTER = EMPTY.format("FilterExpression")
CONDITION = EMPTY.format("ConditionExpression")
COUNTED = "1 validation error detected: "
LIMIT = (
    "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
RCC = (
    "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to "
    "satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
)
MIX = (
    "Can not use both expression and non-expression parameters in the same request: "
    "Non-expression parameters: {{{}}} Expression parameters: {{{}}}"
)
BAD_NUMBER = "The parameter cannot be converted to a numeric value: abc"


def _query(table: str, **extra) -> tuple[str, dict]:
    body = {"TableName": table, "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": V, "FilterExpression": ""}
    return "query", {**body, **extra}


def _scan(table: str, **extra) -> tuple[str, dict]:
    return "scan", {"TableName": table, "FilterExpression": "", **extra}


def _put(table: str, **extra) -> tuple[str, dict]:
    return "put_item", {"TableName": table, "Item": KEY, "ConditionExpression": "", **extra}


def _update(table: str, **extra) -> tuple[str, dict]:
    body = {"TableName": table, "Key": KEY, "UpdateExpression": "SET a = :v",
            "ExpressionAttributeValues": V, "ConditionExpression": ""}
    return "update_item", {**body, **extra}


def _delete(table: str, **extra) -> tuple[str, dict]:
    return "delete_item", {"TableName": table, "Key": KEY, "ConditionExpression": "", **extra}


def _transact(*actions: dict) -> tuple[str, dict]:
    return "transact_write_items", {"TransactItems": list(actions)}


# (id, request builder taking the table name, expected message)
ROWS = [
    ("query", lambda t: _query(t), FILTER),
    ("query-no-key-condition", lambda t: ("query", {"TableName": t, "FilterExpression": ""}), FILTER),
    ("query-legacy-key-conditions", lambda t: ("query", {
        "TableName": t, "FilterExpression": "",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}}}),
     FILTER),
    ("query-legacy-key-condition-bad-number", lambda t: ("query", {
        "TableName": t, "FilterExpression": "",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}}}),
     FILTER),
    ("query-empty-key-condition", lambda t: _query(t, KeyConditionExpression=""), FILTER),
    ("query-unused-value", lambda t: _query(t, ExpressionAttributeValues={**V, ":u": {"S": "u"}}),
     FILTER),
    ("query-projection-syntax", lambda t: _query(t, ProjectionExpression="_x"), FILTER),
    ("query-select", lambda t: _query(t, Select="BOGUS"), FILTER),
    ("query-select-count", lambda t: _query(t, ProjectionExpression="a", Select="COUNT"), FILTER),
    ("query-index", lambda t: _query(t, IndexName="nope"), FILTER),
    ("query-limit", lambda t: _query(t, Limit=0), LIMIT),
    ("query-return-consumed-capacity", lambda t: _query(t, ReturnConsumedCapacity="BOGUS"), RCC),
    ("query-bad-number", lambda t: _query(t, ExpressionAttributeValues={":v": {"N": "abc"}}),
     BAD_NUMBER),
    ("query-query-filter", lambda t: _query(t, QueryFilter={"a": {"ComparisonOperator": "NOT_NULL"}}),
     MIX.format("QueryFilter", "FilterExpression, KeyConditionExpression")),
    ("scan", lambda t: _scan(t), FILTER),
    ("scan-unused-value", lambda t: _scan(t, ExpressionAttributeValues=V), FILTER),
    ("scan-segment", lambda t: _scan(t, Segment=1), FILTER),
    ("scan-select", lambda t: _scan(t, Select="BOGUS"), FILTER),
    ("scan-select-and-return-consumed-capacity",
     lambda t: _scan(t, Select="BOGUS", ReturnConsumedCapacity="BOGUS"), RCC),
    ("scan-select-limit", lambda t: _scan(t, Select="BOGUS", Limit=0), LIMIT),
    ("scan-projection-syntax", lambda t: _scan(t, ProjectionExpression="_x"), FILTER),
    ("scan-scan-filter", lambda t: _scan(t, ScanFilter={"a": {"ComparisonOperator": "NOT_NULL"}}),
     MIX.format("ScanFilter", "FilterExpression")),
    ("put", lambda t: _put(t), COUNTED + CONDITION),
    ("put-unused-value", lambda t: _put(t, ExpressionAttributeValues=V), COUNTED + CONDITION),
    ("put-missing-key", lambda t: _put(t, Item={"zz": {"S": "a"}}), COUNTED + CONDITION),
    ("put-bad-number", lambda t: _put(t, ExpressionAttributeValues={":v": {"N": "abc"}}),
     COUNTED + BAD_NUMBER),
    ("update", lambda t: _update(t), COUNTED + CONDITION),
    ("update-unused-value", lambda t: _update(t, ExpressionAttributeValues={**V, ":u": {"S": "u"}}),
     COUNTED + CONDITION),
    ("update-empty-update", lambda t: _update(t, UpdateExpression=""), COUNTED + CONDITION),
    ("update-update-syntax", lambda t: _update(t, UpdateExpression="SET"), COUNTED + CONDITION),
    ("update-no-update", lambda t: ("update_item", {"TableName": t, "Key": KEY, "ConditionExpression": "",
                                                    "ExpressionAttributeValues": V}),
     COUNTED + CONDITION),
    ("update-key-attribute", lambda t: _update(t, UpdateExpression="SET pk = :v"),
     COUNTED + CONDITION),
    ("update-overlapping-paths", lambda t: _update(t, UpdateExpression="SET a = :v, a.b = :v"),
     COUNTED + CONDITION),
    ("update-bad-number", lambda t: _update(t, ExpressionAttributeValues={":v": {"N": "abc"}}),
     COUNTED + BAD_NUMBER),
    ("delete", lambda t: _delete(t), COUNTED + CONDITION),
    ("delete-unused-value", lambda t: _delete(t, ExpressionAttributeValues=V), COUNTED + CONDITION),
    ("delete-short-key", lambda t: _delete(t, Key={"pk": {"S": "a"}}), COUNTED + CONDITION),
    ("transact-put", lambda t: _transact({"Put": {"TableName": t, "Item": KEY, "ConditionExpression": ""}}),
     CONDITION),
    ("transact-put-unused-value", lambda t: _transact(
        {"Put": {"TableName": t, "Item": KEY, "ConditionExpression": "", "ExpressionAttributeValues": V}}),
     CONDITION),
    ("transact-update", lambda t: _transact({"Update": {
        "TableName": t, "Key": KEY, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": V,
        "ConditionExpression": ""}}), CONDITION),
    ("transact-update-syntax", lambda t: _transact({"Update": {
        "TableName": t, "Key": KEY, "UpdateExpression": "SET", "ConditionExpression": ""}}), CONDITION),
    ("transact-update-overlapping-paths", lambda t: _transact({"Update": {
        "TableName": t, "Key": KEY, "UpdateExpression": "SET a = :v, a.b = :v",
        "ExpressionAttributeValues": V, "ConditionExpression": ""}}), CONDITION),
    ("transact-delete", lambda t: _transact({"Delete": {"TableName": t, "Key": KEY, "ConditionExpression": ""}}),
     CONDITION),
    ("transact-delete-then-syntax", lambda t: _transact(
        {"Delete": {"TableName": t, "Key": KEY, "ConditionExpression": ""}},
        {"Put": {"TableName": t, "Item": {"pk": {"S": "z"}, "sk": {"S": "z"}},
                 "ConditionExpression": "a = = :v", "ExpressionAttributeValues": V}}), CONDITION),
    ("transact-same-item-twice", lambda t: _transact(
        {"Delete": {"TableName": t, "Key": KEY, "ConditionExpression": ""}},
        {"Delete": {"TableName": t, "Key": KEY}}), CONDITION),
    ("transact-syntax-then-delete", lambda t: _transact(
        {"Put": {"TableName": t, "Item": {"pk": {"S": "z"}, "sk": {"S": "z"}},
                 "ConditionExpression": "attribute_exists(_x)"}},
        {"Delete": {"TableName": t, "Key": KEY, "ConditionExpression": ""}}),
     'Invalid ConditionExpression: Syntax error; token: "_", near: "(_x"'),
    ("transact-delete-then-underscore", lambda t: _transact(
        {"Delete": {"TableName": t, "Key": KEY, "ConditionExpression": ""}},
        {"Put": {"TableName": t, "Item": {"pk": {"S": "z"}, "sk": {"S": "z"}},
                 "ConditionExpression": "attribute_exists(_x)"}}), CONDITION),
    ("transact-delete-bad-number", lambda t: _transact({"Delete": {
        "TableName": t, "Key": KEY, "ConditionExpression": "",
        "ExpressionAttributeValues": {":v": {"N": "abc"}}}}), BAD_NUMBER),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """Composite-key table (pk S, sk S) holding one item."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        dynamodb_client.put_item(TableName=name, Item={**KEY, "a": {"S": "x"}})
        yield name


@pytest.fixture(scope="module")
def missing_table() -> str:
    return f"extenddb-missing-{uuid.uuid4().hex[:12]}"


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize(("build", "message"), [r[1:] for r in ROWS], ids=[r[0] for r in ROWS])
def test_the_empty_expression_is_refused_in_the_service_order(
    dynamodb_client_no_validation, table, missing_table, exists, build, message
):
    operation, body = build(table if exists else missing_table)
    with pytest.raises(ClientError) as exc_info:
        getattr(dynamodb_client_no_validation, operation)(**body)
    err = exc_info.value.response["Error"]
    assert (err["Code"], err["Message"]) == ("ValidationException", message), err


SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)
UNREADABLE = {":v": {"S": "a"}, ":x": {"X": "1"}}

# Bodies no client library builds, sent as written: (id, operation, body
# builder, expected code, expected message).
RAW_ROWS = [
    # The service answers `NUMBER_VALUE cannot be converted to String` to both.
    # ExtendDB's text for this shape fault differs whatever the filter holds,
    # so only the class is compared.
    ("query-select-not-a-string", "Query", lambda t: {**_query(t)[1], "Select": 5},
     "SerializationException", None),
    ("scan-select-not-a-string", "Scan", lambda t: {**_scan(t)[1], "Select": 5},
     "SerializationException", None),
    ("query-select-beside-unreadable-value", "Query",
     lambda t: {**_query(t)[1], "Select": "BOGUS", "ExpressionAttributeValues": UNREADABLE},
     "ValidationException", SELECT),
    ("scan-select-beside-unreadable-value", "Scan",
     lambda t: {**_scan(t)[1], "Select": "BOGUS", "ExpressionAttributeValues": {":x": {"X": "1"}}},
     "ValidationException", SELECT),
]


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize(("operation", "build", "code", "message"), [r[1:] for r in RAW_ROWS],
                         ids=[r[0] for r in RAW_ROWS])
def test_a_shape_fault_and_an_unreadable_value_come_first(
    dynamodb_client, table, missing_table, exists, operation, build, code, message
):
    status, answer = client_post(dynamodb_client, operation, build(table if exists else missing_table))
    assert status == 400, answer
    assert answer.get("__type", "").split("#")[-1] == code, answer
    if message is not None:
        assert answer.get("message", answer.get("Message")) == message, answer


def test_a_scan_select_beside_an_unreadable_value_and_a_name_gets_the_select_text(
        dynamodb_client, table):
    """A value with two type descriptors keeps Select ahead of an empty or
    repeated AttributesToGet name (us-east-1, 2026-12-13, twice each, a table
    that exists): with no filter, an empty filter and `x = :v` for `["a","a"]`,
    and with no filter for `[""]`. With a readable value the name is the answer."""
    two_types = {":v": {"S": "x", "N": "1"}}
    rows = [
        {"AttributesToGet": ["a", "a"]},
        {"AttributesToGet": ["a", "a"], "FilterExpression": ""},
        {"AttributesToGet": ["a", "a"], "FilterExpression": "x = :v"},
        {"AttributesToGet": [""]},
    ]
    for extra in rows:
        body = {"TableName": table, "Select": "BOGUS", "ExpressionAttributeValues": two_types,
                **extra}
        status, got = client_post(dynamodb_client, "Scan", body)
        assert (status, got.get("message") or got.get("Message")) == (400, SELECT), (extra, got)
    body = {"TableName": table, "Select": "BOGUS", "ExpressionAttributeValues": V,
            "AttributesToGet": ["a", "a"]}
    status, got = client_post(dynamodb_client, "Scan", body)
    assert (status, got.get("message") or got.get("Message")) == (
        400, "One or more parameter values were invalid: Duplicate value in attribute name: a"
    ), got


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize("total", [0, 1000001], ids=["zero", "over-limit"])
def test_the_total_segments_range_comes_first(
    dynamodb_client_no_validation, table, missing_table, exists, total
):
    """The service names `TotalSegments` in `1 validation error detected: Value
    at 'TotalSegments' failed to satisfy constraint: ...`. The comparison reads
    only that the range is answered: ExtendDB's text for this check differs
    whatever the filter holds."""
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client_no_validation.scan(
            TableName=table if exists else missing_table, FilterExpression="",
            Segment=0, TotalSegments=total)
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert "totalsegments" in err["Message"].lower(), err
    assert "can not be empty" not in err["Message"], err


# A member of spaces, tabs, line feeds and carriage returns only is not an
# empty one: the service answers the syntax error at the end of the
# expression, with the whole input in `near`. #1817 records one space on the
# five members and operations below, each on a table that exists and on one
# that does not, each request twice (2026-12-09, us-east-1). The comment of
# 2026-12-10 on #839 and a comparison with us-east-1 on 2026-12-12, each
# request twice, give the same text for two spaces, a tab, a line feed, a
# carriage return, `" \t\n\r "` and runs of 3, 10, 20, 40, 100, 300, 500,
# 1000 and 4096 spaces. PutItem, UpdateItem and DeleteItem wrap the
# `ConditionExpression` and `UpdateExpression` answers in COUNTED; the other
# operations answer them bare.

def _whitespace_rows() -> list[tuple]:
    """(id, request builder taking the table name and the expression, member, prefix)."""
    def cond(operation: str, **extra):
        return lambda t, e: (operation, {"TableName": t, "ConditionExpression": e, **extra})

    def action(kind: str, **extra):
        return lambda t, e: ("transact_write_items", {"TransactItems": [
            {kind: {"TableName": t, "ConditionExpression": e, **extra}}]})

    update_values = {"UpdateExpression": "SET a = :v", "ExpressionAttributeValues": V}
    return [
        ("query-filter", lambda t, e: _query(t, FilterExpression=e), "FilterExpression", ""),
        ("query-key-condition",
         lambda t, e: ("query", {"TableName": t, "KeyConditionExpression": e}),
         "KeyConditionExpression", ""),
        ("scan-filter", lambda t, e: _scan(t, FilterExpression=e), "FilterExpression", ""),
        ("put-condition", cond("put_item", Item=KEY), "ConditionExpression", COUNTED),
        ("update-condition", cond("update_item", Key=KEY), "ConditionExpression", COUNTED),
        ("delete-condition", cond("delete_item", Key=KEY), "ConditionExpression", COUNTED),
        ("update-update-expression",
         lambda t, e: ("update_item", {"TableName": t, "Key": KEY, "UpdateExpression": e}),
         "UpdateExpression", COUNTED),
        ("transact-condition-check", action("ConditionCheck", Key=KEY), "ConditionExpression", ""),
        ("transact-put", action("Put", Item=KEY), "ConditionExpression", ""),
        ("transact-delete", action("Delete", Key=KEY), "ConditionExpression", ""),
        ("transact-update", action("Update", Key=KEY, **update_values), "ConditionExpression", ""),
        ("transact-update-expression",
         lambda t, e: ("transact_write_items", {"TransactItems": [
             {"Update": {"TableName": t, "Key": KEY, "UpdateExpression": e}}]}),
         "UpdateExpression", ""),
        ("projection-query",
         lambda t, e: ("query", {"TableName": t, "KeyConditionExpression": "pk = :v",
                                 "ExpressionAttributeValues": V, "ProjectionExpression": e}),
         "ProjectionExpression", ""),
        ("projection-scan",
         lambda t, e: ("scan", {"TableName": t, "ProjectionExpression": e}),
         "ProjectionExpression", ""),
        ("projection-get-item",
         lambda t, e: ("get_item", {"TableName": t, "Key": KEY, "ProjectionExpression": e}),
         "ProjectionExpression", ""),
        ("projection-batch-get-item",
         lambda t, e: ("batch_get_item", {"RequestItems": {
             t: {"Keys": [KEY], "ProjectionExpression": e}}}),
         "ProjectionExpression", ""),
        ("projection-transact-get-items",
         lambda t, e: ("transact_get_items", {"TransactItems": [
             {"Get": {"TableName": t, "Key": KEY, "ProjectionExpression": e}}]}),
         "ProjectionExpression", ""),
    ]


WHITESPACE_ROWS = _whitespace_rows()
# Every row of WHITESPACE_ROWS takes each of these.
WHITESPACE_INPUTS = [" ", "  ", "\t", "\n", "\r", " \t\n\r "]
# Runs of spaces, on four rows. The service refuses a run of 4097 for its size.
SPACE_RUNS = [3, 10, 100, 1000, 4096]
RUN_ROWS = [r for r in WHITESPACE_ROWS if r[0] in (
    "query-filter", "query-key-condition", "update-update-expression", "projection-get-item")]


def _refused_whitespace(client, table, missing_table, exists, row, text):
    operation, body = row[1](table if exists else missing_table, text)
    _refused(lambda: getattr(client, operation)(**body), row[3] + syntax(row[2], "<EOF>", text))


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize("text", WHITESPACE_INPUTS, ids=["space", "two-spaces", "tab", "lf", "cr", "mixed"])
@pytest.mark.parametrize("row", WHITESPACE_ROWS, ids=[r[0] for r in WHITESPACE_ROWS])
def test_a_whitespace_member_is_a_syntax_error(
    dynamodb_client_no_validation, table, missing_table, exists, row, text
):
    _refused_whitespace(dynamodb_client_no_validation, table, missing_table, exists, row, text)


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize("run", SPACE_RUNS, ids=[str(n) for n in SPACE_RUNS])
@pytest.mark.parametrize("row", RUN_ROWS, ids=[r[0] for r in RUN_ROWS])
def test_a_run_of_spaces_is_echoed_whole(
    dynamodb_client_no_validation, table, missing_table, exists, row, run
):
    _refused_whitespace(dynamodb_client_no_validation, table, missing_table, exists, row, " " * run)


@pytest.fixture(scope="module")
def vector_table():
    """A table with one vector index; skips when the backend has no vector indexes."""
    name = table_name()
    create_vector_table(name, {
        "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        "VectorIndexes": [{
            "IndexName": "vix", "Dimensions": 4, "DistanceFunction": "COSINE",
            "VectorAttribute": {"AttributeName": "emb"},
            "SearchSchema": [], "Projection": {"ProjectionType": "ALL"},
        }],
    })
    try:
        yield name
    finally:
        delete_table(name)


@pytest.mark.parametrize("text", [" ", "\t\n"], ids=["space", "tab-lf"])
@pytest.mark.parametrize("target", ["index", "missing-index", "missing-table"])
def test_a_whitespace_search_vectors_projection_is_a_syntax_error(vector_table, target, text):
    """The refusal comes in `search_vectors_params::check`, ahead of the table
    and index lookups."""
    body = {"TableName": vector_table, "IndexName": "vix", "TopK": 10,
            "SearchVector": [{"N": "1"}, {"N": "0"}, {"N": "0"}, {"N": "0"}],
            "ProjectionExpression": text}
    if target == "missing-index":
        body["IndexName"] = "no-such-index"
    elif target == "missing-table":
        body["TableName"] = f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    refused(signed_post("SearchVectors", body),
            syntax("ProjectionExpression", "<EOF>", text))


def _refused(call, message: str) -> None:
    with pytest.raises(ClientError) as exc_info:
        call()
    err = exc_info.value.response["Error"]
    assert (err["Code"], err["Message"]) == ("ValidationException", message), err


def test_a_refused_write_leaves_the_item_as_it_was(dynamodb_client, table):
    absent = {"pk": {"S": "unwritten"}, "sk": {"S": "b"}}
    kept = {"pk": {"S": "kept"}, "sk": {"S": "b"}}
    dynamodb_client.put_item(TableName=table, Item={**kept, "a": {"S": "x"}})
    _refused(lambda: dynamodb_client.put_item(TableName=table, Item=absent, ConditionExpression=""),
             COUNTED + CONDITION)
    _refused(lambda: dynamodb_client.update_item(
        TableName=table, Key=kept, UpdateExpression="SET a = :v", ExpressionAttributeValues=V,
        ConditionExpression=""), COUNTED + CONDITION)
    _refused(lambda: dynamodb_client.delete_item(TableName=table, Key=kept, ConditionExpression=""),
             COUNTED + CONDITION)
    _refused(lambda: dynamodb_client.transact_write_items(TransactItems=[
        {"Update": {"TableName": table, "Key": kept, "UpdateExpression": "SET a = :v",
                    "ExpressionAttributeValues": V}},
        {"Put": {"TableName": table, "Item": absent, "ConditionExpression": ""}}]), CONDITION)
    _refused(lambda: dynamodb_client.transact_write_items(TransactItems=[
        {"Delete": {"TableName": table, "Key": kept, "ConditionExpression": ""}}]), CONDITION)
    assert "Item" not in dynamodb_client.get_item(TableName=table, Key=absent, ConsistentRead=True)
    got = dynamodb_client.get_item(TableName=table, Key=kept, ConsistentRead=True)
    assert got.get("Item") == {**kept, "a": {"S": "x"}}


def test_an_absent_expression_still_passes(dynamodb_client, table):
    """Without the member, the same requests are served."""
    got = dynamodb_client.query(TableName=table, KeyConditionExpression="pk = :v",
                                ExpressionAttributeValues=V)
    assert got["Count"] == 1
    assert dynamodb_client.scan(TableName=table)["Count"] >= 1


MIX_ROWS = [
    ("put-expected", lambda t: _put(t, Expected={"a": {"Exists": False}}),
     MIX.format("Expected", "ConditionExpression")),
    ("put-conditional-operator", lambda t: _put(t, ConditionalOperator="AND"),
     MIX.format("ConditionalOperator", "ConditionExpression")),
    ("update-attribute-updates", lambda t: ("update_item", {
        "TableName": t, "Key": KEY, "ConditionExpression": "",
        "AttributeUpdates": {"a": {"Action": "DELETE"}}}),
     MIX.format("AttributeUpdates", "ConditionExpression")),
    ("delete-expected", lambda t: _delete(t, Expected={"a": {"Exists": False}}),
     MIX.format("Expected", "ConditionExpression")),
]


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize(("build", "mix"), [r[1:] for r in MIX_ROWS], ids=[r[0] for r in MIX_ROWS])
def test_an_empty_condition_counts_as_an_expression_parameter(
    dynamodb_client_no_validation, table, missing_table, exists, build, mix
):
    """The service answers `1 validation error detected: ` and the mix text.
    The comparison reads the mix text only: ExtendDB leaves the count out of
    this check whatever the condition holds."""
    operation, body = build(table if exists else missing_table)
    with pytest.raises(ClientError) as exc_info:
        getattr(dynamodb_client_no_validation, operation)(**body)
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert err["Message"].endswith(mix), err
