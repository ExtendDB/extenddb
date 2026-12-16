# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A B value that the standard base64 decoder refuses: a B, a BS member, a
value in an M or an L, a key, an ExpressionAttributeValues entry and a
PartiQL parameter.

The service reads such a value a second time, ahead of the table lookup,
and refuses it with a SerializationException or reads bytes from it. One
byte is too short, and a length in UTF-8 bytes that is not a multiple of 4
is named, except for "==", which gets no message. Up to two "=" at the end
are the padding. In the last group of four, a byte from "(" to DEL outside
the alphabet reads as all bits set, so Y=Q= is the bytes FF F4, and the
groups ahead of it must hold base64 characters only. A last character with
bits past the last byte is invalid, and any other value gets no message.
An item and an expression attribute value may leave the "=" padding out or
cut it short; a PartiQL parameter may not. A request reads its B texts and
BS members with one reader. When the reader that takes a missing padding
refuses one of them, the service reads each of them again with the reader
that requires the padding, in request order, and answers the first
refusal, so Y=Q= beside AA gets the length text of AA. Every answer below
was measured against the service in us-east-1 on 2026-11-20, 2026-11-21,
2026-11-25, 2026-12-13, 2026-12-15 and 2026-12-16, each request twice. The
table does not exist, so a value the service reads gets
ResourceNotFoundException. test_a_refused_write_stores_nothing sends the
refused writes of SPLIT_ROWS to a table that exists. On 2026-11-21 each
value with "=" or another byte inside, or with more "=" at the end than the
padding, went out as PutItem both to this missing table and to a table
that exists. Each got the same answer from both, apart from
ResourceNotFoundException for a value the service reads. boto3 encodes a
binary value itself, so the bodies go out as written.

Dual-target: runs against the service and against extenddb with the same
assertions, except the last test, which runs against extenddb only.
"""

from __future__ import annotations

import copy
import json
import uuid

import pytest

from conftest import _is_real_dynamodb, scoped_table
from raw_signed_request import client_post

MISSING = f"extenddb-test-missing-{uuid.uuid4().hex[:12]}"

SHORT = ("SerializationException", "Buffer is too short for base64 encoding")
LAST = ("SerializationException", "Invalid last non-pad Base64 character dectected")
NO_MESSAGE = ("SerializationException", None)
NOT_FOUND = ("ResourceNotFoundException", "Requested resource not found")


def length(n: int) -> tuple[str, str]:
    return ("SerializationException",
            f"Base64 encoded length is expected a multiple of 4 bytes but found: {n}")


def put(value: dict) -> tuple[str, str, dict]:
    body = {"TableName": MISSING, "Item": {"pk": {"S": "k"}, "b": value}}
    return f"PutItem {json.dumps(value)}", "PutItem", body


def get(value: dict) -> tuple[str, str, dict]:
    return f"GetItem key {json.dumps(value)}", "GetItem", {"TableName": MISSING,
                                                           "Key": {"pk": value}}


def query(value: dict, **extra) -> tuple[str, str, dict]:
    body = {"TableName": MISSING, "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": value}, **extra}
    return f"Query {json.dumps(value)} {json.dumps(extra)}", "Query", body


def update(value: dict) -> tuple[str, str, dict]:
    body = {"TableName": MISSING, "Key": {"pk": {"S": "k"}}, "UpdateExpression": "SET x = :c",
            "ExpressionAttributeValues": {":c": value}}
    return f"UpdateItem {json.dumps(value)}", "UpdateItem", body


def statement(value: dict) -> tuple[str, str, dict]:
    body = {"Statement": f'SELECT * FROM "{MISSING}" WHERE pk = ?', "Parameters": [value]}
    return f"ExecuteStatement {json.dumps(value)}", "ExecuteStatement", body


def request(label: str, operation: str, **members) -> tuple[str, str, dict]:
    """A request on the missing table with its members in the order given."""
    return f"{operation} {label}", operation, {"TableName": MISSING, **members}


def item(*members: tuple[str, dict]) -> dict:
    return {"pk": {"S": "k"}, **dict(members)}


YQ = {"B": "Y=Q="}
AA = {"B": "AA"}
KEY = {"pk": {"S": "k"}}
SK_YQ = {"pk": {"S": "k"}, "sk": YQ}
FILTER_AA = {"c": {"ComparisonOperator": "EQ", "AttributeValueList": [AA]}}


# (request, the service's error code and message, None for no message).
ROWS = [
    (put({"B": "YWJj"}), NOT_FOUND),
    (put({"B": "YQ=="}), NOT_FOUND),
    (put({"B": "YWE="}), NOT_FOUND),
    (put({"B": "YQ"}), NOT_FOUND),
    (put({"B": "YQ="}), NOT_FOUND),
    (put({"B": "YWJjZA"}), NOT_FOUND),
    (put({"B": "YWJjZA="}), NOT_FOUND),
    (put({"B": "YWJ"}), length(3)),
    (query({"B": "YQ"}), NOT_FOUND),
    # Measured 2026-12-13: an UpdateItem value without its padding, in an M
    # and in a BS.
    (update({"M": {"y": {"B": "YQ"}}}), NOT_FOUND),
    (update({"BS": ["YQ"]}), NOT_FOUND),
    (statement({"B": "YQ"}), length(2)),
    (put({"B": "a"}), SHORT),
    (put({"B": "Y"}), SHORT),
    (put({"B": "!"}), SHORT),
    (put({"B": "!!"}), length(2)),
    (put({"B": "YR"}), length(2)),
    (put({"B": "\u00e9"}), length(2)),
    (put({"B": "YQ==\n"}), length(5)),
    (put({"B": "Y Q=="}), length(5)),
    (put({"B": "abcde"}), length(5)),
    (put({"B": "YWJjZ"}), length(5)),
    (put({"B": "YQ==="}), length(5)),
    (put({"B": "YQ==YQ"}), length(6)),
    (put({"B": "Y==="}), LAST),
    (put({"B": "YR=="}), LAST),
    (put({"B": "YWF="}), LAST),
    (put({"B": "YWJjYR=="}), LAST),
    (put({"B": "YWJj===="}), LAST),
    # Measured 2026-11-25: a "/" or a "+" as the last character ahead of the
    # padding.
    (put({"B": "//=="}), LAST),
    (put({"B": "++=="}), LAST),
    # Measured 2026-11-20 from 17:14 to 17:15 UTC: values of up to six
    # characters that end in "=", and a BS with a member that gets no message.
    (put({"B": "AA=="}), NOT_FOUND),
    (put({"B": "AAA="}), NOT_FOUND),
    (put({"B": "="}), SHORT),
    (put({"B": "Y="}), length(2)),
    (put({"B": "!="}), length(2)),
    (put({"B": "==="}), length(3)),
    (put({"B": "A=="}), length(3)),
    (put({"B": "YR="}), length(3)),
    (put({"B": "====="}), length(5)),
    (put({"B": "======"}), length(6)),
    (put({"B": "===="}), LAST),
    (put({"B": "A==="}), LAST),
    (put({"B": "AB=="}), LAST),
    (put({"B": "AAB="}), LAST),
    (put({"BS": ["YQ==", "!!!!"]}), NO_MESSAGE),
    (put({"B": "!!!!"}), NO_MESSAGE),
    (put({"B": "=="}), NO_MESSAGE),
    (put({"B": "!!=="}), NO_MESSAGE),
    (put({"B": "YQ!="}), NO_MESSAGE),
    (put({"B": "YQ=A"}), NO_MESSAGE),
    (put({"B": "YWJ!"}), NO_MESSAGE),
    (put({"B": "YW!j"}), NO_MESSAGE),
    (put({"B": "!WJj"}), NO_MESSAGE),
    (put({"B": "-_-_"}), NO_MESSAGE),
    (put({"B": "YQ==YQ=="}), NO_MESSAGE),
    (put({"B": "YWJjYWJj!!!!"}), NO_MESSAGE),
    (put({"B": "\u00e9\u00e9"}), NO_MESSAGE),
    (put({"B": "\U0001F600"}), NO_MESSAGE),
    (put({"B": "YQ\u00e9"}), NO_MESSAGE),
    (put({"BS": ["YQ==", "!!"]}), length(2)),
    (put({"M": {"x": {"B": "!!"}}}), length(2)),
    (put({"L": [{"B": "!!"}]}), length(2)),
    (get({"B": "!!"}), length(2)),
    (query({"B": "!!"}), length(2)),
    (query({"B": "!!!!"}), NO_MESSAGE),
    (query({"B": "!!"}, Select="BOGUS"), length(2)),
    (query({"B": "!!", "N": "bob"}), length(2)),
    (query({"N": "bob", "B": "!!"}), length(2)),
    (statement({"B": "!!"}), length(2)),
    (statement({"B": "!!!!"}), NO_MESSAGE),
    # Measured 2026-11-21: "=" or another byte outside the alphabet inside a
    # value.
    (query({"B": "Y=Q="}), NOT_FOUND),
    (statement({"B": "Y=Q="}), NOT_FOUND),
    (put({"B": "=YQ="}), NOT_FOUND),
    (put({"B": ",YQ="}), NOT_FOUND),
    (put({"B": "@YQ="}), NOT_FOUND),
    (put({"B": "`YQ="}), NOT_FOUND),
    (put({"B": "=A=="}), NOT_FOUND),
    (put({"B": "=AA="}), NOT_FOUND),
    (put({"B": "Y=Q="}), NOT_FOUND),
    (put({"B": "A=Q="}), NOT_FOUND),
    (put({"B": "==Q="}), NOT_FOUND),
    (put({"B": "Y(Q="}), NOT_FOUND),
    (put({"B": "Y)Q="}), NOT_FOUND),
    (put({"B": "Y*Q="}), NOT_FOUND),
    (put({"B": "Y,Q="}), NOT_FOUND),
    (put({"B": "Y-Q="}), NOT_FOUND),
    (put({"B": "Y.Q="}), NOT_FOUND),
    (put({"B": "Y:Q="}), NOT_FOUND),
    (put({"B": "Y;Q="}), NOT_FOUND),
    (put({"B": "Y<Q="}), NOT_FOUND),
    (put({"B": "Y>Q="}), NOT_FOUND),
    (put({"B": "Y?Q="}), NOT_FOUND),
    (put({"B": "Y@Q="}), NOT_FOUND),
    (put({"B": "Y[Q="}), NOT_FOUND),
    (put({"B": "Y\\Q="}), NOT_FOUND),
    (put({"B": "Y]Q="}), NOT_FOUND),
    (put({"B": "Y^Q="}), NOT_FOUND),
    (put({"B": "Y_Q="}), NOT_FOUND),
    (put({"B": "Y`Q="}), NOT_FOUND),
    (put({"B": "Y{Q="}), NOT_FOUND),
    (put({"B": "Y|Q="}), NOT_FOUND),
    (put({"B": "Y}Q="}), NOT_FOUND),
    (put({"B": "Y~Q="}), NOT_FOUND),
    (put({"B": "Y\x7fQ="}), NOT_FOUND),
    (put({"B": "A=A="}), NOT_FOUND),
    (put({"B": "/=A="}), NOT_FOUND),
    (put({"B": "==A="}), NOT_FOUND),
    (put({"B": "YWJj=YQ="}), NOT_FOUND),
    (put({"B": "YWJj,YQ="}), NOT_FOUND),
    (put({"B": "YWJjY=Q="}), NOT_FOUND),
    (put({"B": "YWJjY-Q="}), NOT_FOUND),
    (put({"B": "YWJjYWJjY=Q="}), NOT_FOUND),
    (put({"B": "=Y"}), length(2)),
    (put({"B": "Y-"}), length(2)),
    (put({"B": "=YQ"}), length(3)),
    (put({"B": "Y=Q"}), length(3)),
    (put({"B": "Y-Q"}), length(3)),
    (put({"B": "YW=Jj"}), length(5)),
    (put({"B": "Y=Q=\n"}), length(5)),
    (put({"B": "\u00e9YQ="}), length(5)),
    (put({"B": "YWJjY="}), length(6)),
    (put({"B": "YWJj=YQ"}), length(7)),
    (put({"B": "YWJjY=Q"}), length(7)),
    (put({"B": "=Y=="}), LAST),
    (put({"B": "YW=="}), LAST),
    (put({"B": "A=B="}), LAST),
    (put({"B": "Y=R="}), LAST),
    (put({"B": "Y,=="}), LAST),
    (put({"B": "A,=="}), LAST),
    (put({"B": "A@=="}), LAST),
    (put({"B": "YQ,="}), LAST),
    (put({"B": "YQ@="}), LAST),
    (put({"B": "=YQA"}), NO_MESSAGE),
    (put({"B": "=AAA"}), NO_MESSAGE),
    (put({"B": "=///"}), NO_MESSAGE),
    (put({"B": "Y=QA"}), NO_MESSAGE),
    (put({"B": "A=AA"}), NO_MESSAGE),
    (put({"B": "A=//"}), NO_MESSAGE),
    (put({"B": "==QA"}), NO_MESSAGE),
    (put({"B": "==AA"}), NO_MESSAGE),
    (put({"B": "YQ=Q"}), NO_MESSAGE),
    (put({"B": "AA=A"}), NO_MESSAGE),
    (put({"B": "Y,QA"}), NO_MESSAGE),
    (put({"B": "YW-j"}), NO_MESSAGE),
    (put({"B": "Y=QAYWJj"}), NO_MESSAGE),
    (put({"B": "=YQAYWJj"}), NO_MESSAGE),
    (put({"B": "Y=QA=YQ="}), NO_MESSAGE),
    (put({"B": "YWJjY=QA"}), NO_MESSAGE),
    (put({"B": "YWJj=YQA"}), NO_MESSAGE),
    (put({"B": "Y=Q=YWJj"}), NO_MESSAGE),
    (put({"B": "Y-QAYWJj"}), NO_MESSAGE),
    (put({"B": "YWJjY,QA"}), NO_MESSAGE),
    (put({"B": "Y Q="}), NO_MESSAGE),
    (put({"B": "Y!Q="}), NO_MESSAGE),
    (put({"B": "Y\"Q="}), NO_MESSAGE),
    (put({"B": "Y#Q="}), NO_MESSAGE),
    (put({"B": "Y$Q="}), NO_MESSAGE),
    (put({"B": "Y%Q="}), NO_MESSAGE),
    (put({"B": "Y&Q="}), NO_MESSAGE),
    (put({"B": "Y'Q="}), NO_MESSAGE),
    (put({"B": "!YQ="}), NO_MESSAGE),
    (put({"B": "Y\x00Q="}), NO_MESSAGE),
    (put({"B": "Y\tQ="}), NO_MESSAGE),
    (put({"B": "Y\nQ="}), NO_MESSAGE),
    (put({"B": "Y\u00e9="}), NO_MESSAGE),
    # Measured 2026-12-15 and 2026-12-16: the groups ahead of the last are
    # read ahead of the last character check.
    (put({"B": "!!!!YR=="}), NO_MESSAGE),
    (put({"B": "YW-jYQ,="}), NO_MESSAGE),
    # Measured 2026-11-21: more "=" at the end than the padding.
    (put({"B": "YQ======"}), NO_MESSAGE),
    (put({"B": "========"}), NO_MESSAGE),
    (put({"B": "YWJjYQ======"}), NO_MESSAGE),
    (put({"B": "Y======="}), NO_MESSAGE),
    (put({"B": "AAAA===="}), LAST),
    (put({"B": "YWJjYWJj===="}), LAST),
    (put({"B": "YQ====="}), length(7)),
]

# A request that holds Y=Q=, which only the second reading reads, and a B
# without its padding. The service reads the request's B texts and BS
# members again with the reader that requires the padding, in request
# order, and answers the first refusal. Measured 2026-12-15 and 2026-12-16,
# each order of a pair in its own row. The last two rows hold only one kind
# of value and are read.
SPLIT_ROWS = [
    (request("x Y=Q=, y AA", "PutItem", Item=item(("x", YQ), ("y", AA))), length(2)),
    (request("y AA, x Y=Q=", "PutItem", Item=item(("y", AA), ("x", YQ))), length(2)),
    (request("y AA, x !!!!", "PutItem", Item=item(("y", AA), ("x", {"B": "!!!!"}))),
     length(2)),
    (request("BS [Y=Q=, AA]", "PutItem", Item=item(("s", {"BS": ["Y=Q=", "AA"]}))), length(2)),
    (request("BS [AA, Y=R=]", "PutItem", Item=item(("s", {"BS": ["AA", "Y=R="]}))), length(2)),
    (request("BS [AA, Y=Q=, //Q=]", "PutItem",
             Item=item(("s", {"BS": ["AA", "Y=Q=", "//Q="]}))), length(2)),
    (request("M {x Y=Q=, y AA}", "PutItem", Item=item(("m", {"M": {"x": YQ, "y": AA}}))),
     length(2)),
    (request("M {y AA, x Y=Q=}", "PutItem", Item=item(("m", {"M": {"y": AA, "x": YQ}}))),
     length(2)),
    (request("L [Y=Q=, AA]", "PutItem", Item=item(("l", {"L": [YQ, AA]}))), length(2)),
    (request("L [AA, Y=Q=]", "PutItem", Item=item(("l", {"L": [AA, YQ]}))), length(2)),
    (request("Item b Y=Q=, :c AA", "PutItem", Item=item(("b", YQ)),
             ConditionExpression="c = :c", ExpressionAttributeValues={":c": AA}), length(2)),
    (request(":c AA, Item b Y=Q=", "PutItem", ExpressionAttributeValues={":c": AA},
             ConditionExpression="c = :c", Item=item(("b", YQ))), length(2)),
    (request(":a Y=Q=, :b YQ=", "UpdateItem", Key=KEY, UpdateExpression="SET a = :a, b = :b",
             ExpressionAttributeValues={":a": YQ, ":b": {"B": "YQ="}}), length(3)),
    (request(":b YQ=, :a Y=Q=", "UpdateItem", Key=KEY, UpdateExpression="SET a = :a, b = :b",
             ExpressionAttributeValues={":b": {"B": "YQ="}, ":a": YQ}), length(3)),
    (request("Key sk Y=Q=, :v AA", "UpdateItem", Key=SK_YQ, UpdateExpression="SET x = :v",
             ExpressionAttributeValues={":v": AA}), length(2)),
    (request(":v AA, Key sk Y=Q=", "UpdateItem", ExpressionAttributeValues={":v": AA},
             UpdateExpression="SET x = :v", Key=SK_YQ), length(2)),
    (request("AttributeUpdates b Y=Q=, Expected c AA", "UpdateItem", Key=KEY,
             AttributeUpdates={"b": {"Action": "PUT", "Value": YQ}},
             Expected={"c": {"Value": AA}}), length(2)),
    (request("Expected c AA, AttributeUpdates b Y=Q=", "UpdateItem", Key=KEY,
             Expected={"c": {"Value": AA}},
             AttributeUpdates={"b": {"Action": "PUT", "Value": YQ}}), length(2)),
    (request("Key sk Y=Q=, :c AA", "DeleteItem", Key=SK_YQ, ConditionExpression="c = :c",
             ExpressionAttributeValues={":c": AA}), length(2)),
    (request(":p Y=Q=, ExclusiveStartKey AA", "Query", KeyConditionExpression="pk = :p",
             ExpressionAttributeValues={":p": YQ}, ExclusiveStartKey={"pk": AA}), length(2)),
    (request("ExclusiveStartKey AA, :p Y=Q=", "Query", ExclusiveStartKey={"pk": AA},
             KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": YQ}), length(2)),
    (request("Limit 0, :a Y=Q=, :b AA", "Query", KeyConditionExpression="pk = :a AND sk = :b",
             Limit=0, ExpressionAttributeValues={":a": YQ, ":b": AA}), length(2)),
    (request(":b Y=Q=, ScanFilter AA", "Scan", FilterExpression="b = :b",
             ExpressionAttributeValues={":b": YQ}, ScanFilter=FILTER_AA), length(2)),
    (request("ScanFilter AA, :b Y=Q=", "Scan", ScanFilter=FILTER_AA,
             FilterExpression="b = :b", ExpressionAttributeValues={":b": YQ}), length(2)),
    (("BatchGetItem keys Y=Q=, AA", "BatchGetItem",
      {"RequestItems": {MISSING: {"Keys": [{"pk": YQ}, {"pk": AA}]}}}), length(2)),
    (("BatchGetItem keys AA, Y=Q=", "BatchGetItem",
      {"RequestItems": {MISSING: {"Keys": [{"pk": AA}, {"pk": YQ}]}}}), length(2)),
    (("TransactWriteItems Put Y=Q=, Put AA", "TransactWriteItems", {"TransactItems": [
        {"Put": {"TableName": MISSING, "Item": {"pk": {"S": "a"}, "b": YQ}}},
        {"Put": {"TableName": MISSING, "Item": {"pk": {"S": "b"}, "b": AA}}}]}), length(2)),
    (("TransactWriteItems Put AA, Put Y=Q=", "TransactWriteItems", {"TransactItems": [
        {"Put": {"TableName": MISSING, "Item": {"pk": {"S": "b"}, "b": AA}}},
        {"Put": {"TableName": MISSING, "Item": {"pk": {"S": "a"}, "b": YQ}}}]}), length(2)),
    (request("x YQ, y YQ=", "PutItem", Item=item(("x", {"B": "YQ"}), ("y", {"B": "YQ="}))),
     NOT_FOUND),
    (request("x Y=Q=, y Y=Q=", "PutItem", Item=item(("x", YQ), ("y", YQ))), NOT_FOUND),
]


@pytest.mark.parametrize("row,expected", ROWS + SPLIT_ROWS,
                         ids=[row[0] for row, _ in ROWS + SPLIT_ROWS])
def test_the_answer_names_what_does_not_decode(dynamodb_client, row, expected):
    _, operation, body = row
    status, payload = client_post(dynamodb_client, operation, body)
    assert status == 400, payload
    code = payload.get("__type", "").rsplit("#", 1)[-1]
    assert (code, payload.get("message", payload.get("Message"))) == expected, payload


# The PutItem and UpdateItem rows of SPLIT_ROWS that the service refuses.
WRITES = [(row, expected) for row, expected in SPLIT_ROWS
          if row[1] in ("PutItem", "UpdateItem") and expected != NOT_FOUND]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A table keyed on pk (S) for the refused writes."""
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.mark.parametrize("row,expected", WRITES, ids=[row[0] for row, _ in WRITES])
def test_a_refused_write_stores_nothing(dynamodb_client, table, row, expected):
    """Each row, sent to a table that exists with a pk of its own, gets the
    answer it gets on the missing table, and GetItem then finds no item at
    that pk. On a table that exists the service refused the five requests
    of the review of #1355 and stored nothing (measured 2026-12-15). A
    base64 refusal comes ahead of the table lookup, so the other rows keep
    the texts measured on the missing table."""
    _, operation, body = row
    key = {"S": f"split-{uuid.uuid4().hex[:12]}"}
    body = copy.deepcopy(body)
    body["TableName"] = table
    body.get("Item", body.get("Key"))["pk"] = key
    status, payload = client_post(dynamodb_client, operation, body)
    code = payload.get("__type", "").rsplit("#", 1)[-1]
    answer = (status, code, payload.get("message", payload.get("Message")))
    assert answer == (400, *expected), payload
    get = {"TableName": table, "Key": {"pk": key}, "ConsistentRead": True}
    status, payload = client_post(dynamodb_client, "GetItem", get)
    assert (status, payload.get("Item")) == (200, None), payload


@pytest.mark.skipif(_is_real_dynamodb(), reason="extenddb_only: the stored bytes are not measured")
def test_update_and_insert_store_y_q_as_ff_f4(dynamodb_client, create_and_cleanup_table,
                                              unique_table_name):
    """Y=Q= written with UpdateItem SET and with an ExecuteStatement INSERT
    reads back as //Q=, the bytes FF F4. On the service, both writes read
    Y=Q= (ResourceNotFoundException on a table that does not exist, measured
    2026-12-02), but no table was created there to read the stored bytes
    back, so this test runs against extenddb only."""
    create_and_cleanup_table()
    table = unique_table_name
    writes = [
        ("u", "UpdateItem", {"TableName": table, "Key": {"pk": {"S": "u"}},
                             "UpdateExpression": "SET b = :v",
                             "ExpressionAttributeValues": {":v": {"B": "Y=Q="}}}),
        ("i", "ExecuteStatement", {
            "Statement": f"INSERT INTO \"{table}\" VALUE {{'pk': 'i', 'b': ?}}",
            "Parameters": [{"B": "Y=Q="}]}),
    ]
    for key, operation, body in writes:
        status, payload = client_post(dynamodb_client, operation, body)
        assert status == 200, (operation, payload)
        get = {"TableName": table, "Key": {"pk": {"S": key}}, "ConsistentRead": True}
        status, payload = client_post(dynamodb_client, "GetItem", get)
        stored = payload.get("Item", {}).get("b")
        assert (status, stored) == (200, {"B": "//Q="}), (operation, payload)
