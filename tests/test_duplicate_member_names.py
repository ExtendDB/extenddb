# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A member name written twice in an attribute value or a map of a request.

Amazon DynamoDB refuses an attribute value that names a type descriptor
twice, `{"S":"a","S":"b"}`, and a map of the item operations whose key
repeats (Item, Key, ExclusiveStartKey, ExpressionAttributeValues,
ExpressionAttributeNames, Expected, AttributeUpdates, the filter and key
condition maps, RequestItems), with HTTP 400 `SerializationException`
`Duplicate key found in payload`. It refuses the repeat ahead of every
validation fault of the request, such as an empty value or a number that does
not parse, and after authentication. It keeps the last value of a key written
twice in an `M` map, except in the parameters of a PartiQL statement, where it
refuses that too, and of a name written twice in an element of the `Keys` of
BatchGetItem, and it ignores a repeat inside a member it does not know.
Measured in us-east-1 on 2026-12-17, each body sent twice with the same answer.

The bodies are posted as written, because a JSON encoder cannot repeat a
name. Dual-target against Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

import boto3
import pytest
import requests

from conftest import scoped_table
from raw_signed_request import answer, signed_post

DUPLICATE = (400, "SerializationException", "Duplicate key found in payload")
K = '"pk":{"S":"k"},"sk":{"S":"1"}'
M = '{"M":{"k":{"S":"first"},"k":{"S":"second"}}}'


@pytest.fixture(scope="module")
def table(dynamodb_client):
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
        yield name


def _post(client, operation: str, body: str) -> requests.Response:
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    return signed_post(
        client.meta.endpoint_url,
        creds.access_key,
        creds.secret_key,
        client.meta.region_name,
        operation,
        body.encode("utf-8"),
        session_token=creds.token,
    )


REFUSED = [
    ("type-descriptor", "PutItem", '{"TableName":"$T","Item":{' + K + ',"x":{"S":"a","S":"b"}}}'),
    ("same-value", "PutItem", '{"TableName":"$T","Item":{' + K + ',"x":{"S":"a","S":"a"}}}'),
    ("escaped-name", "PutItem", '{"TableName":"$T","Item":{' + K + ',"x":{"S":"a","\\u0053":"b"}}}'),
    ("item-name", "PutItem", '{"TableName":"$T","Item":{' + K + ',"x":{"S":"a"},"x":{"S":"b"}}}'),
    ("inside-L", "PutItem", '{"TableName":"$T","Item":{' + K + ',"x":{"L":[{"S":"a","S":"b"}]}}}'),
    ("inside-M", "PutItem", '{"TableName":"$T","Item":{' + K + ',"x":{"M":{"k":{"S":"a","S":"c"}}}}}'),
    ("in-a-dropped-value", "PutItem",
     '{"TableName":"$T","Item":{' + K + ',"x":{"L":[{"S":"a","S":"b"}]},"x":{"S":"ok"}}}'),
    ("expected-value", "PutItem",
     '{"TableName":"$T","Item":{' + K + '},"Expected":{"q":{"Value":{"S":"a","S":"b"},'
     '"ComparisonOperator":"NE"}}}'),
    ("expected-map", "PutItem",
     '{"TableName":"$T","Item":{' + K + '},"Expected":{"q":{"Exists":false},"q":{"Exists":false}}}'),
    ("names-map", "GetItem",
     '{"TableName":"$T","Key":{' + K + '},"ProjectionExpression":"#a",'
     '"ExpressionAttributeNames":{"#a":"x","#a":"y"}}'),
    ("key", "GetItem", '{"TableName":"$T","Key":{"pk":{"S":"a"},"sk":{"S":"b"},"pk":{"S":"c"}}}'),
    ("issue-start-key", "Scan",
     '{"TableName":"$T","ExclusiveStartKey":{"pk":{"N":"bob"},"sk":{},"pk":{"S":"p"}}}'),
    ("issue-values", "Scan",
     '{"TableName":"$T","FilterExpression":"a = :a","ExpressionAttributeValues":{":a":{"S":"x"},":a":{}}}'),
    ("scan-names", "Scan",
     '{"TableName":"$T","ProjectionExpression":"#a","ExpressionAttributeNames":{"#a":"x","#a":"y"}}'),
    ("scan-filter", "Scan",
     '{"TableName":"$T","ScanFilter":{"a":{"ComparisonOperator":"NULL"},"a":{"ComparisonOperator":"NULL"}}}'),
    ("names-map-null-first", "Query",
     '{"TableName":"$T","KeyConditionExpression":"#a = :p","ExpressionAttributeNames":{"#a":null,"#a":"pk"},'
     '"ExpressionAttributeValues":{":p":{"S":"a"}}}'),
    ("key-conditions", "Query",
     '{"TableName":"$T","KeyConditions":{"pk":{"AttributeValueList":[{"S":"a","S":"b"}],'
     '"ComparisonOperator":"EQ"}}}'),
    ("attribute-updates", "UpdateItem",
     '{"TableName":"$T","Key":{' + K + '},"AttributeUpdates":{"q":{"Action":"DELETE"},"q":{"Action":"DELETE"}}}'),
    ("delete-key", "DeleteItem", '{"TableName":"$T","Key":{"pk":{"S":"a","S":"b"},"sk":{"S":"b"}}}'),
    ("batch-get-tables", "BatchGetItem",
     '{"RequestItems":{"$T":{"Keys":[{' + K + '}]},"$T":{"Keys":[{"pk":{"S":"a"},"sk":{"S":"c"}}]}}}'),
    ("keys-type-descriptor", "BatchGetItem",
     '{"RequestItems":{"$T":{"Keys":[{"pk":{"S":"a","S":"b"},"sk":{"S":"1"}}]}}}'),
    ("batch-write-item", "BatchWriteItem",
     '{"RequestItems":{"$T":[{"PutRequest":{"Item":{' + K + ',"x":{"S":"1"},"x":{"S":"2"}}}}]}}'),
    ("transact-update-values", "TransactWriteItems",
     '{"TransactItems":[{"Update":{"TableName":"$T","Key":{' + K + '},"UpdateExpression":"SET q = :v",'
     '"ExpressionAttributeValues":{":v":{"S":"1"},":v":{"S":"2"}}}}]}'),
    ("transact-get-key", "TransactGetItems",
     '{"TransactItems":[{"Get":{"TableName":"$T","Key":{"pk":{"S":"a","S":"b"},"sk":{"S":"b"}}}}]}'),
    ("statement-parameter", "ExecuteStatement",
     '{"Statement":"SELECT * FROM \\"$T\\" WHERE pk = ?","Parameters":[{"S":"a","S":"b"}]}'),
    ("statement-M-parameter", "ExecuteStatement",
     '{"Statement":"SELECT * FROM \\"$T\\" WHERE pk = ?","Parameters":[' + M + ']}'),
    ("batch-statement-M-parameter", "BatchExecuteStatement",
     '{"Statements":[{"Statement":"SELECT * FROM \\"$T\\" WHERE pk = ? AND sk = ?",'
     '"Parameters":[' + M + ',{"S":"b"}]}]}'),
    ("transaction-parameter", "ExecuteTransaction",
     '{"TransactStatements":[{"Statement":"SELECT * FROM \\"$T\\" WHERE pk = ? AND sk = ?",'
     '"Parameters":[{"S":"a","S":"b"},{"S":"b"}]}]}'),
    ("before-a-bad-table-name", "PutItem", '{"TableName":"!!","Item":{' + K + ',"x":{"S":"a","S":"b"}}}'),
    ("before-a-missing-table", "PutItem",
     '{"TableName":"$T-missing","Item":{' + K + ',"x":{"S":"a","S":"b"}}}'),
    ("before-an-empty-value", "PutItem", '{"TableName":"$T","Item":{' + K + ',"e":{},"x":{"S":"a","S":"b"}}}'),
    ("before-a-bad-expression", "Scan",
     '{"TableName":"$T","FilterExpression":"((","ExpressionAttributeValues":{":a":{"S":"x"},":a":{"S":"y"}}}'),
]


@pytest.mark.parametrize("operation, body", [r[1:] for r in REFUSED], ids=[r[0] for r in REFUSED])
def test_a_repeated_name_is_refused(dynamodb_client, table, operation, body):
    assert answer(_post(dynamodb_client, operation, body.replace("$T", table))) == DUPLICATE


def test_a_syntax_fault_answers_ahead_of_the_repeat(dynamodb_client, table):
    body = '{"TableName":"$T","Item":{' + K + ',"x":{"S":"a","S":"b"}},}'
    resp = _post(dynamodb_client, "PutItem", body.replace("$T", table))
    assert resp.status_code == 400
    assert resp.json() == {"__type": "com.amazon.coral.service#SerializationException"}


def test_the_repeat_is_checked_after_authentication(dynamodb_client, table):
    body = '{"TableName":"' + table + '","Item":{' + K + ',"x":{"S":"a","S":"b"}}}'
    resp = requests.post(
        dynamodb_client.meta.endpoint_url,
        data=body.encode("utf-8"),
        headers={
            "X-Amz-Target": "DynamoDB_20120810.PutItem",
            "Content-Type": "application/x-amz-json-1.0",
        },
        verify=False,
        timeout=30,
    )
    assert answer(resp)[:2] == (400, "MissingAuthenticationTokenException")


ACCEPTED = [
    ("unknown-member", "PutItem", '{"TableName":"$T","Foo":1,"Foo":2,"Item":{"pk":{"S":"u"},"sk":{"S":"1"}}}'),
    ("inside-an-unknown-member", "PutItem",
     '{"TableName":"$T","Foo":{"a":1,"a":2},"Item":{"pk":{"S":"u"},"sk":{"S":"2"}}}'),
    ("unknown-member-of-a-statement", "ExecuteStatement",
     '{"Statement":"SELECT * FROM \\"$T\\" WHERE pk = \'u\'","Zz":1,"Zz":2}'),
    ("M-in-a-filter", "Scan",
     '{"TableName":"$T","ScanFilter":{"q":{"AttributeValueList":[' + M + '],"ComparisonOperator":"NE"}}}'),
]


@pytest.mark.parametrize("operation, body", [r[1:] for r in ACCEPTED], ids=[r[0] for r in ACCEPTED])
def test_a_repeat_the_service_ignores_is_accepted(dynamodb_client, table, operation, body):
    assert _post(dynamodb_client, operation, body.replace("$T", table)).status_code == 200


@pytest.mark.parametrize(
    "sk, value, stored",
    [
        ("m1", M, {"M": {"k": {"S": "second"}}}),
        ("m2", '{"L":[' + M + "]}", {"L": [{"M": {"k": {"S": "second"}}}]}),
        ("m3", '{"M":{"k":{"N":"bob"},"k":{"N":"2"}}}', {"M": {"k": {"N": "2"}}}),
    ],
)
def test_a_repeated_key_of_an_M_map_keeps_the_last_value(dynamodb_client, table, sk, value, stored):
    body = '{"TableName":"$T","Item":{"pk":{"S":"m"},"sk":{"S":"' + sk + '"},"x":' + value + "}}"
    assert _post(dynamodb_client, "PutItem", body.replace("$T", table)).status_code == 200
    item = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": "m"}, "sk": {"S": sk}}, ConsistentRead=True
    )["Item"]
    assert item["x"] == stored


@pytest.mark.parametrize("first, last, found", [("zz", "kb", True), ("kb", "zz", False)])
def test_a_name_written_twice_in_a_keys_element_reads_the_last_value(
    dynamodb_client, table, first, last, found
):
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": "kb"}, "sk": {"S": "1"}})
    keys = '{"pk":{"S":"' + first + '"},"pk":{"S":"' + last + '"},"sk":{"S":"1"}}'
    body = '{"RequestItems":{"' + table + '":{"Keys":[' + keys + '],"ConsistentRead":true}}}'
    resp = _post(dynamodb_client, "BatchGetItem", body)
    assert resp.status_code == 200, resp.text
    items = resp.json()["Responses"].get(table, [])
    assert items == ([{"pk": {"S": "kb"}, "sk": {"S": "1"}}] if found else [])
