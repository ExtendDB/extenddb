# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The key that carries an error's message in the raw response body.

Amazon DynamoDB names it ``Message`` on TransactionCanceledException and
IdempotentParameterMismatchException, whose modeled member is ``Message``,
and ``message`` on ConditionalCheckFailedException and ValidationException
(raw bodies measured in us-east-1 on 2026-10-29, 2026-11-03 and 2026-11-19).
It also sends ``Message`` on TransactionInProgressException,
AccessDeniedException and SerializationException, and the
``com.amazon.coral.service`` namespace on AccessDeniedException (2026-12-24).
REQ-ERR-002 in
docs/design/01-requirements.md lists the errors measured. DynamoDB writes
``__type`` first in each of these bodies (2026-11-20), so the tests read the
keys in the order of the raw bytes. botocore reads
either key, so these tests read the raw body from botocore's ``before-parse``
event before it normalizes it.

With ``ReturnValuesOnConditionCheckFailure`` set to ``ALL_OLD``, DynamoDB
wrote ``__type``, ``Item``, ``message`` for a PutItem whose condition failed,
and ``__type``, ``CancellationReasons``, ``Message`` for a TransactWriteItems
whose ConditionCheck failed, with ``Code``, ``Item``, ``Message`` in the
reason (us-east-1, 2026-11-20, each request twice). These two requests need
a table, so they were not measured again for these tests.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import json
import uuid

import boto3
import pytest
from botocore import xform_name
from botocore.exceptions import ClientError

from conftest import scoped_table

# A table that is never created: a member of the wrong JSON type is refused
# before the table is read.
MISSING_TABLE = f"extenddb-test-{uuid.uuid4().hex[:12]}"


@pytest.fixture(scope="module")
def hash_table(dynamodb_client):
    """Hash-only table for the module, deleted on teardown."""
    with scoped_table(dynamodb_client) as name:
        yield name


def _error_code_and_body(client, operation: str, call) -> tuple[str, dict, int]:
    """Run ``call``, which must fail, and return the error code, the raw
    response body with its members in the order of the bytes, and the HTTP
    status."""
    raw: list[bytes] = []

    def capture(response_dict, **_kwargs):
        raw.append(response_dict["body"])

    event = f"before-parse.{client.meta.service_model.service_id.hyphenize()}.{operation}"
    client.meta.events.register(event, capture)
    try:
        with pytest.raises(ClientError) as exc_info:
            call()
    finally:
        client.meta.events.unregister(event, capture)
    response = exc_info.value.response
    return (
        response["Error"]["Code"],
        json.loads(raw[-1]),
        response["ResponseMetadata"]["HTTPStatusCode"],
    )


@pytest.mark.parametrize(
    "return_values, reason_keys",
    [
        ({}, ["Code", "Message"]),
        ({"ReturnValuesOnConditionCheckFailure": "ALL_OLD"}, ["Code", "Item", "Message"]),
    ],
    ids=["NONE", "ALL_OLD"],
)
def test_transaction_canceled_carries_message_under_capital_m(
    dynamodb_client, hash_table, return_values, reason_keys
):
    pk = f"held-{uuid.uuid4().hex}"
    dynamodb_client.put_item(TableName=hash_table, Item={"pk": {"S": pk}})
    code, body, _ = _error_code_and_body(
        dynamodb_client,
        "TransactWriteItems",
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "ConditionCheck": {
                        "TableName": hash_table,
                        "Key": {"pk": {"S": pk}},
                        "ConditionExpression": "attribute_not_exists(pk)",
                        **return_values,
                    }
                }
            ]
        ),
    )
    assert code == "TransactionCanceledException"
    assert list(body) == ["__type", "CancellationReasons", "Message"]
    assert [list(reason) for reason in body["CancellationReasons"]] == [reason_keys]


def test_idempotent_parameter_mismatch_carries_message_under_capital_m(
    dynamodb_client, hash_table
):
    token = uuid.uuid4().hex
    pk = f"token-{token}"

    def put(value: str):
        return dynamodb_client.transact_write_items(
            ClientRequestToken=token,
            TransactItems=[
                {"Put": {"TableName": hash_table, "Item": {"pk": {"S": pk}, "v": {"S": value}}}}
            ],
        )

    put("first")
    code, body, _ = _error_code_and_body(
        dynamodb_client, "TransactWriteItems", lambda: put("second")
    )
    assert code == "IdempotentParameterMismatchException"
    assert list(body) == ["__type", "Message"]


# Raw bodies measured in us-east-1 on 2026-11-20, each request sent twice,
# and for the ExecuteStatement parameter on 2026-11-18. With parameter
# validation off, the client sends each member as it is written here.
@pytest.mark.parametrize(
    "operation, params",
    [
        (
            "Query",
            {
                "TableName": MISSING_TABLE,
                "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": {":v": {"S": "k"}},
                "Limit": "0",
            },
        ),
        ("GetItem", {"TableName": MISSING_TABLE, "Key": {"pk": {"S": "k"}}, "ConsistentRead": "x"}),
        ("PutItem", {"TableName": MISSING_TABLE, "Item": {"pk": {"S": "k"}}, "ReturnValues": 5}),
        (
            "ExecuteStatement",
            {
                "Statement": f"SELECT * FROM \"{MISSING_TABLE}\" WHERE pk = ?",
                "Parameters": [{"S": 5}],
            },
        ),
    ],
)
def test_serialization_error_carries_message_under_capital_m(
    dynamodb_client_no_validation, operation, params
):
    client = dynamodb_client_no_validation
    call = getattr(client, xform_name(operation))
    code, body, status = _error_code_and_body(client, operation, lambda: call(**params))
    # The texts are not asserted: ExtendDB's texts differ from DynamoDB's (#1012, #884).
    assert status == 400
    assert code == "SerializationException"
    assert list(body) == ["__type", "Message"]


@pytest.mark.parametrize(
    "return_values, keys",
    [
        ({}, ["__type", "message"]),
        ({"ReturnValuesOnConditionCheckFailure": "ALL_OLD"}, ["__type", "Item", "message"]),
    ],
    ids=["NONE", "ALL_OLD"],
)
def test_conditional_check_failed_carries_message_under_lower_case(
    dynamodb_client, hash_table, return_values, keys
):
    pk = f"held-{uuid.uuid4().hex}"
    dynamodb_client.put_item(TableName=hash_table, Item={"pk": {"S": pk}})
    code, body, _ = _error_code_and_body(
        dynamodb_client,
        "PutItem",
        lambda: dynamodb_client.put_item(
            TableName=hash_table,
            Item={"pk": {"S": pk}},
            ConditionExpression="attribute_not_exists(pk)",
            **return_values,
        ),
    )
    assert code == "ConditionalCheckFailedException"
    assert list(body) == keys


def test_validation_error_carries_message_under_lower_case(dynamodb_client, hash_table):
    code, body, _ = _error_code_and_body(
        dynamodb_client,
        "GetItem",
        lambda: dynamodb_client.get_item(TableName=hash_table, Key={"pk": {"N": "1"}}),
    )
    assert code == "ValidationException"
    assert list(body) == ["__type", "message"]


# Raw bodies measured in us-east-1 on 2026-12-24, each request sent twice.
# No account 000000000000 or 111111111111 exists.
@pytest.mark.parametrize(
    "operation, params",
    [
        (
            "UpdateTable",
            {
                "TableName": "arn:aws:dynamodb:{region}:000000000000:table/t",
                "ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6},
            },
        ),
        (
            "RestoreTableFromBackup",
            {
                "TargetTableName": MISSING_TABLE,
                "BackupArn": "arn:aws:dynamodb:{region}:111111111111:table/x/backup/"
                "01700000000000-abcdef12",
            },
        ),
    ],
    ids=["UpdateTable", "RestoreTableFromBackup"],
)
def test_access_denied_is_sent_as_the_service_sends_it(dynamodb_client, operation, params):
    region = dynamodb_client.meta.region_name
    params = {
        key: value.format(region=region) if isinstance(value, str) else value
        for key, value in params.items()
    }
    call = getattr(dynamodb_client, xform_name(operation))
    code, body, status = _error_code_and_body(
        dynamodb_client, operation, lambda: call(**params)
    )
    assert (status, code) == (400, "AccessDeniedException")
    assert body == {
        "__type": "com.amazon.coral.service#AccessDeniedException",
        "Message": "Access is denied",
    }
    assert list(body) == ["__type", "Message"]


def test_access_denied_is_sent_as_the_service_sends_it_on_streams(endpoint_url, dynamodb_client):
    # Measured in us-east-1 on 2026-12-24, each request sent twice, for the
    # accounts 000000000000 and 999999999999.
    kwargs: dict = {"region_name": dynamodb_client.meta.region_name}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        kwargs["verify"] = not endpoint_url.startswith("https://")
    streams = boto3.client("dynamodbstreams", **kwargs)
    region = kwargs["region_name"]
    arn = (
        f"arn:aws:dynamodb:{region}:000000000000:table/{MISSING_TABLE}"
        "/stream/2026-01-01T00:00:00.000"
    )
    code, body, status = _error_code_and_body(
        streams, "DescribeStream", lambda: streams.describe_stream(StreamArn=arn)
    )
    assert (status, code) == (400, "AccessDeniedException")
    assert body == {
        "__type": "com.amazon.coral.service#AccessDeniedException",
        "Message": "Access is denied",
    }
    assert list(body) == ["__type", "Message"]
