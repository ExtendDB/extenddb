# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable capacity figures read from their text.

Each body is sent as written, so a figure keeps digits that a float would
drop. DynamoDB answered each row on 2026-12-31 in us-east-1, each request
twice with the same answer. The table does not exist, and every request is
refused, so no table is changed.
"""

from __future__ import annotations

import json

import pytest
from botocore.awsrequest import AWSRequest

ROWS = [
    ("rcu -9223372036854775809.0",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9223372036854775809.0,\"WriteCapacityUnits\":0}}",
     "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9223372036854775810.0",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9223372036854775810.0,\"WriteCapacityUnits\":0}}",
     "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9999999999999999999.9",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9999999999999999999.9,\"WriteCapacityUnits\":0}}",
     "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9.223372036854776e+18",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9.223372036854776e+18,\"WriteCapacityUnits\":0}}",
     "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9223372036854775808.0",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9223372036854775808.0,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-9223372036854775808' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9223372036854775808.5",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9223372036854775808.5,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-9223372036854775808' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9300000000000000000",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9300000000000000000,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-9223372036854775808' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9223372036854775807.5",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9223372036854775807.5,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-9223372036854775807' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -9007199254740993.5",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9007199254740993.5,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-9007199254740993' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -12345678901234567.9",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-12345678901234567.9,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-12345678901234567' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -0.000000000000000001e19",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-0.000000000000000001e19,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-10' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -1234567890123456789e-1",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-1234567890123456789e-1,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-123456789012345678' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -92233720368547758090e-1",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-92233720368547758090e-1,\"WriteCapacityUnits\":0}}",
     "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu 1.9999999999999999",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":1.9999999999999999,\"WriteCapacityUnits\":0}}",
     "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -1.",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-1.,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-1' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("rcu -00012.5",
     "{\"TableName\":\"oracle-2814-none\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-00012.5,\"WriteCapacityUnits\":0}}",
     "2 validation errors detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '-12' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
    ("gsi update rcu -9223372036854775809.0",
     "{\"TableName\":\"oracle-2814-none\",\"GlobalSecondaryIndexUpdates\":[{\"Update\":{\"IndexName\":\"g\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9223372036854775809.0,\"WriteCapacityUnits\":1}}}]}",
     "1 validation error detected: Value 'g' at 'globalSecondaryIndexUpdates.1.member.update.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"),
    ("gsi update rcu -9300000000000000000",
     "{\"TableName\":\"oracle-2814-none\",\"GlobalSecondaryIndexUpdates\":[{\"Update\":{\"IndexName\":\"g\",\"ProvisionedThroughput\":{\"ReadCapacityUnits\":-9300000000000000000,\"WriteCapacityUnits\":1}}}]}",
     "2 validation errors detected: Value 'g' at 'globalSecondaryIndexUpdates.1.member.update.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value '-9223372036854775808' at 'globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"),
]


def raw_post(client, operation: str, text: str) -> tuple[int, dict]:
    """POST ``text`` to ``operation`` as written, signed with ``client``'s
    credentials, and return the status and the decoded answer."""
    req = AWSRequest(method="POST", url=client.meta.endpoint_url, data=text.encode(),
                     headers={"Content-Type": "application/x-amz-json-1.0",
                              "X-Amz-Target": f"DynamoDB_20120810.{operation}"})
    client._request_signer.sign(operation, req)
    resp = client._endpoint.http_session.send(req.prepare())
    return resp.status_code, json.loads(resp.content.decode("utf-8", "replace") or "{}")


@pytest.mark.parametrize("name,text,message", ROWS, ids=[row[0] for row in ROWS])
def test_capacity_figure_text(dynamodb_client_no_validation, name, text, message):
    status, answer = raw_post(dynamodb_client_no_validation, "UpdateTable", text)
    assert status == 400, answer
    assert answer["__type"].split("#")[-1] == "ValidationException", answer
    assert (answer.get("message") or answer.get("Message")) == message
