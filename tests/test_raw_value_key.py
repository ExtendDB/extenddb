# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The key ``$serde_json::private::RawValue`` is an ordinary member.

Amazon DynamoDB reads the key as it reads any other member name, at the top
level of a body, nested in a member, in an item and in a map attribute
(measured in us-east-1 on 2026-12-13, each request twice, the same answer both
times):

- A ListTables body whose only member is the key, with a string, a number or
  the text ``{"Limit":0}`` for its value, lists the tables, as does the key
  written with an escape and the key nested in an unknown member. A ``Limit``
  whose value is an object holding the key is the ``SerializationException``
  of an object where a number belongs, as for any other object there.
- Unsigned, such a body gets ``MissingAuthenticationTokenException``, and
  signed with a wrong secret ``InvalidSignatureException``.
- An item with an attribute of that name, or a map attribute with a member of
  that name, is stored and returned as written by PutItem, UpdateItem,
  GetItem, Query (on the table and on a global secondary index), Scan,
  BatchGetItem, TransactGetItems, TransactWriteItems, the ``ReturnValues`` of
  UpdateItem and DeleteItem, and the images of a stream record.
- Such an item is copied by CreateBackup and RestoreTableFromBackup: the
  restored table returns it as written to a consistent GetItem and to a
  PartiQL SELECT (measured 2026-12-15, two on-demand backups of a one-item
  table).
- A ``Key``, an ``Item`` or an ``ExpressionAttributeValues`` whose only member
  is the key with a string value is refused as the same map with any other
  member name is (``SerializationException``), and so is an attribute value
  whose only member is the key (``Supplied AttributeValue is empty``).

Dual-target: runs against the service and against ExtendDB.
"""

from __future__ import annotations

import json
import time
import uuid

import boto3
import pytest

from conftest import scoped_table, wait_for_active
from raw_signed_request import signed_post
from test_backup_restore_fidelity import RESTORE_TIMEOUT_S, _cleanup, _create_backup
from test_request_nesting_depth import _unauthenticated_post

RAW = "$serde_json::private::RawValue"
SERIALIZATION = "SerializationException"
EMPTY_VALUE = (
    "Supplied AttributeValue is empty, must contain exactly one of the supported"
    " datatypes"
)


def _post(client, operation: str, body) -> tuple[int, dict]:
    """Send `body` (bytes as written, or JSON) signed with the caller's
    credentials, and return the status and the decoded answer."""
    frozen = boto3.Session().get_credentials().get_frozen_credentials()
    resp = signed_post(
        client.meta.endpoint_url,
        frozen.access_key,
        frozen.secret_key,
        client.meta.region_name,
        operation,
        body,
        session_token=frozen.token,
    )
    return resp.status_code, resp.json()


def _named(answer: tuple[int, dict], name: str) -> tuple[int, dict]:
    """`answer` with the key written as `name` in its message, so an answer
    that quotes the member name compares with the answer for `name`."""
    status, body = answer
    return status, {k: v.replace(RAW, name) for k, v in body.items()}


def _error(answer: tuple[int, dict]) -> tuple[int, str]:
    status, body = answer
    return status, body.get("__type", "").rpartition("#")[2]


# Rows: a ListTables body that the service answers with the table list.
LISTED = {
    "string": json.dumps({RAW: "x"}).encode(),
    "number": json.dumps({RAW: 1}).encode(),
    "text-of-a-limit": json.dumps({RAW: '{"Limit":0}'}).encode(),
    "text-cut-short": json.dumps({RAW: "{"}).encode(),
    "escaped": b'{"\\u0024serde_json::private::RawValue":"x"}',
    "nested": json.dumps({"x": {RAW: "x"}}).encode(),
    "nested-escaped": b'{"x":{"$serde_json::private::RawValu\\u0065":"{}"}}',
    "in-an-array": json.dumps({"x": [{RAW: "x"}]}).encode(),
}


@pytest.mark.parametrize("body", list(LISTED.values()), ids=list(LISTED))
def test_list_tables_reads_the_key_as_a_member(dynamodb_client, body):
    status, answer = _post(dynamodb_client, "ListTables", body)
    assert status == 200, answer
    assert isinstance(answer.get("TableNames"), list), answer


@pytest.fixture(scope="module")
def two_tables(dynamodb_client, table):
    """At least two tables, so a Limit of 1 or 2 is what bounds the page."""
    with scoped_table(dynamodb_client) as name:
        yield table, name


@pytest.mark.parametrize("limit", [1, 2])
def test_a_limit_beside_the_key_is_read(dynamodb_client, two_tables, limit):
    # Before and after the key: the key's text is not read as the body, and
    # the Limit beside it bounds the page.
    for body in ({"Limit": limit, RAW: "x"}, {RAW: '{"Limit":0}', "Limit": limit}):
        status, answer = _post(dynamodb_client, "ListTables", body)
        assert status == 200, answer
        assert len(answer["TableNames"]) == limit, answer
        if limit == 1:
            assert "LastEvaluatedTableName" in answer, answer


@pytest.mark.parametrize(
    "body",
    [
        json.dumps({"Limit": {RAW: "0"}}).encode(),
        b'{"Limit":{"\\u0024serde_json::private::RawValue":"0"}}',
    ],
    ids=["key", "escaped-key"],
)
def test_a_limit_holding_the_key_is_an_object(dynamodb_client, body):
    # The answer of any object where the number belongs.
    answer = _post(dynamodb_client, "ListTables", body)
    assert _error(answer) == (400, SERIALIZATION), answer
    assert answer == _post(dynamodb_client, "ListTables", {"Limit": {"a": "0"}})


UNAUTHENTICATED = {
    "string": LISTED["string"],
    "text-of-a-limit": LISTED["text-of-a-limit"],
    "limit-holding-the-key": json.dumps({"Limit": {RAW: "0"}}).encode(),
}
AUTHENTICATION_ERRORS = {
    "unsigned": "MissingAuthenticationTokenException",
    "bad-signature": "InvalidSignatureException",
}


@pytest.mark.parametrize("signing", list(AUTHENTICATION_ERRORS))
@pytest.mark.parametrize("body", list(UNAUTHENTICATED.values()), ids=list(UNAUTHENTICATED))
def test_the_key_is_read_before_authentication_as_a_member(
    dynamodb_client, endpoint_url, body, signing
):
    resp = _unauthenticated_post(dynamodb_client, endpoint_url, body, signing, "ListTables")
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].rpartition("#")[2] == AUTHENTICATION_ERRORS[signing], resp.text


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "by-g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    ) as name:
        yield name


def _map(value: dict) -> dict:
    """A map attribute whose one member is named with the key."""
    return {"M": {RAW: value}}


def _item(pk: str) -> dict:
    """An item with an attribute named with the key, a map whose one member is
    named with it, and such a map in a list."""
    return {
        "pk": {"S": pk},
        "g": {"S": f"g-{pk}"},
        RAW: {"S": "x"},
        "m": _map({"S": "y"}),
        "l": {"L": [_map({"N": "1"})]},
    }


def test_an_item_with_the_key_is_stored_and_returned(dynamodb_client, table):
    item = _item("p1")
    dynamodb_client.put_item(TableName=table, Item=item)
    key = {"pk": {"S": "p1"}}

    got = dynamodb_client.get_item(TableName=table, Key=key, ConsistentRead=True)
    assert got["Item"] == item
    query = dynamodb_client.query(
        TableName=table,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": "p1"}},
        ConsistentRead=True,
    )
    assert query["Items"] == [item]
    scan = dynamodb_client.scan(TableName=table, ConsistentRead=True)
    assert item in scan["Items"]
    batch = dynamodb_client.batch_get_item(RequestItems={table: {"Keys": [key]}})
    assert batch["Responses"][table] == [item]
    transact = dynamodb_client.transact_get_items(
        TransactItems=[{"Get": {"TableName": table, "Key": key}}]
    )
    assert transact["Responses"] == [{"Item": item}]

    # The index is eventually consistent.
    deadline = time.monotonic() + 30
    while True:
        index = dynamodb_client.query(
            TableName=table,
            IndexName="by-g",
            KeyConditionExpression="g = :g",
            ExpressionAttributeValues={":g": {"S": "g-p1"}},
        )
        if index["Items"] or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    assert index["Items"] == [item]


def test_a_backup_restores_an_item_with_the_key(dynamodb_client):
    # The item is copied into the backup and out of it into the restored
    # table, then read back by GetItem and by a PartiQL SELECT.
    client = dynamodb_client
    source = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    restored = f"{source}-r"
    backup = None
    item = _item("p4")
    try:
        client.create_table(
            TableName=source,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(client, source)
        client.put_item(TableName=source, Item=item)
        backup = _create_backup(client, source)
        client.restore_table_from_backup(TargetTableName=restored, BackupArn=backup)
        wait_for_active(client, restored, RESTORE_TIMEOUT_S)
        got = client.get_item(TableName=restored, Key={"pk": {"S": "p4"}}, ConsistentRead=True)
        assert got.get("Item") == item, got
        selected = client.execute_statement(
            Statement=f'SELECT * FROM "{restored}" WHERE pk = \'p4\'', ConsistentRead=True
        )
        assert selected["Items"] == [item], selected
    finally:
        _cleanup(client, backup, restored, source)


def test_update_and_delete_return_the_key(dynamodb_client, table):
    item = _item("p2")
    dynamodb_client.transact_write_items(TransactItems=[{"Put": {"TableName": table, "Item": item}}])
    key = {"pk": {"S": "p2"}}
    new = _map({"S": "z"})
    updated = dynamodb_client.update_item(
        TableName=table,
        Key=key,
        UpdateExpression="SET n = :v",
        ExpressionAttributeValues={":v": new},
        ReturnValues="ALL_NEW",
    )
    assert updated["Attributes"] == {**item, "n": new}
    old = dynamodb_client.update_item(
        TableName=table,
        Key=key,
        UpdateExpression="REMOVE n",
        ReturnValues="ALL_OLD",
    )
    assert old["Attributes"] == {**item, "n": new}
    deleted = dynamodb_client.delete_item(TableName=table, Key=key, ReturnValues="ALL_OLD")
    assert deleted["Attributes"] == item


def test_a_stream_record_carries_the_key(dynamodb_client, endpoint_url, table):
    item = _item("p3")
    dynamodb_client.put_item(TableName=table, Item=item)
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": "p3"}})
    kwargs: dict = {"region_name": dynamodb_client.meta.region_name}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    streams = boto3.client("dynamodbstreams", **kwargs)
    arn = dynamodb_client.describe_table(TableName=table)["Table"]["LatestStreamArn"]
    images: list[tuple[str, dict]] = []
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        images = []
        for shard in streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
            iterator = streams.get_shard_iterator(
                StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
            )["ShardIterator"]
            for record in streams.get_records(ShardIterator=iterator)["Records"]:
                data = record["dynamodb"]
                if data["Keys"] == {"pk": {"S": "p3"}}:
                    images.append(
                        (record["eventName"], data.get("NewImage") or data.get("OldImage"))
                    )
        if len(images) == 2:
            break
        time.sleep(1)
    assert images == [("INSERT", item), ("REMOVE", item)]


def test_a_map_whose_one_member_is_the_key_is_not_read_as_its_text(dynamodb_client, table):
    # Rows: the operation, a body whose map holds only the key with a string
    # value, and the same body with the name `x` in its place. Each pair gets
    # one answer. The service answers the first, second and fourth rows with
    # a `SerializationException`, and so does ExtendDB.
    text = '{"pk":{"S":"p1"}}'
    rows = [
        ("GetItem", {"TableName": table, "Key": {RAW: text}}, {"TableName": table, "Key": {"x": text}}),
        ("PutItem", {"TableName": table, "Item": {RAW: text}}, {"TableName": table, "Item": {"x": text}}),
        (
            "Query",
            {
                "TableName": table,
                "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": {RAW: '{":v":{"S":"p1"}}'},
            },
            {
                "TableName": table,
                "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": {"x": '{":v":{"S":"p1"}}'},
            },
        ),
        (
            "Query",
            {
                "TableName": table,
                "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": {":v": {"S": "p1"}},
                "Limit": {RAW: "1"},
            },
            {
                "TableName": table,
                "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": {":v": {"S": "p1"}},
                "Limit": {"x": "1"},
            },
        ),
        ("GetItem", {RAW: json.dumps({"TableName": table, "Key": {"pk": {"S": "p1"}}})}, {"x": "y"}),
    ]
    for operation, body, control in rows:
        answer = _post(dynamodb_client, operation, body)
        assert answer[0] == 400, (body, answer)
        assert _named(answer, "x") == _post(dynamodb_client, operation, control), body
    for operation, body, _ in [rows[0], rows[1], rows[3]]:
        assert _error(_post(dynamodb_client, operation, body)) == (400, SERIALIZATION), body


def test_an_attribute_value_whose_one_member_is_the_key_is_empty(dynamodb_client, table):
    status, answer = _post(
        dynamodb_client,
        "Query",
        {
            "TableName": table,
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {RAW: '{"S":"p1"}'}},
        },
    )
    assert status == 400, answer
    assert answer["__type"].endswith("#ValidationException"), answer
    assert answer["message"] == (
        f"ExpressionAttributeValues contains invalid value: {EMPTY_VALUE} for key :v"
    )
    # A key attribute is refused as an empty value too. The service's words
    # for an unknown type descriptor are not ExtendDB's, so only the answer of
    # the same value with another descriptor name is compared.
    key_body = {"TableName": table, "Key": {"pk": {RAW: '{"S":"p1"}'}}}
    answer = _post(dynamodb_client, "GetItem", key_body)
    assert answer[0] == 400, answer
    assert _named(answer, "X") == _post(
        dynamodb_client, "GetItem", {"TableName": table, "Key": {"pk": {"X": '{"S":"p1"}'}}}
    )


@pytest.fixture(scope="module")
def keyed_on_the_key(dynamodb_client):
    """A table whose partition key attribute is named with the key."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": RAW, "AttributeType": "S"}],
        key_schema=[{"AttributeName": RAW, "KeyType": "HASH"}],
    ) as name:
        yield name


def test_a_partiql_next_token_for_a_key_named_with_the_key(dynamodb_client, keyed_on_the_key):
    # The NextToken carries the last evaluated key, whose one member is then
    # named with the key; the next page follows from it.
    items = [{RAW: {"S": f"p{i}"}, "v": {"N": str(i)}} for i in range(3)]
    for item in items:
        dynamodb_client.put_item(TableName=keyed_on_the_key, Item=item)
    statement = f'SELECT * FROM "{keyed_on_the_key}"'
    pages, token = [], None
    for _ in range(10):
        kwargs = {"Statement": statement, "Limit": 1, "ConsistentRead": True}
        if token:
            kwargs["NextToken"] = token
        answer = dynamodb_client.execute_statement(**kwargs)
        pages.append(answer["Items"])
        token = answer.get("NextToken")
        if token is None:
            break
    assert token is None, pages
    assert len(pages) >= 3, pages
    read = sorted((i for page in pages for i in page), key=lambda i: i[RAW]["S"])
    assert read == items, pages
