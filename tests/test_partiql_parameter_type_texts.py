# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The SerializationException text of a PartiQL parameter of the wrong JSON type.

Measured on Amazon DynamoDB in us-east-1 on 2026-11-06: ExecuteStatement,
BatchExecuteStatement and ExecuteTransaction give one text for a value, alone,
inside an M or an L, and in a statement that is not the first. A classic request
with the same value is not measured, so its text is not pinned here.
"""

from __future__ import annotations

import json
import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from partiql_gsi_table import gsi_table

NUMBER_TO_STRING = "NUMBER_VALUE cannot be converted to String"
UNEXPECTED_TOKEN = "Unexpected token received from parser"
LENGTH_3 = "Base64 encoded length is expected a multiple of 4 bytes but found: 3"


def _deep_bool():
    value = {"BOOL": "x"}
    for _ in range(40):
        value = {"L": [value]}
    return value


CASES = [
    ({"BOOL": "x"}, UNEXPECTED_TOKEN),
    ({"BOOL": 1}, "NUMBER_VALUE cannot be converted to Boolean"),
    ({"NULL": "x"}, UNEXPECTED_TOKEN),
    ({"S": 1}, NUMBER_TO_STRING),
    ({"N": 1}, NUMBER_TO_STRING),
    ({"SS": [1]}, NUMBER_TO_STRING),
    ({"NS": [1]}, NUMBER_TO_STRING),
    ({"SS": [True]}, "TRUE_VALUE cannot be converted to String"),
    ({"SS": [{"S": "a"}]}, "Start of structure or map found where not expected"),
    ({"SS": "a"}, "Unexpected field type"),
    ({"L": "x"}, "Unexpected field type"),
    ({"M": []}, ""),
    ({"S": []}, ""),
    ({"BS": [1]}, "only base-64-encoded strings are convertible to bytes"),
    ({"B": "%%%"}, LENGTH_3),
    ({"B": "AQ="}, LENGTH_3),
    ("a", "Unexpected value type in payload"),
    ({"M": {"x": {"SS": [1]}}}, NUMBER_TO_STRING),
    ({"L": [{"BOOL": "x"}]}, UNEXPECTED_TOKEN),
    (_deep_bool(), UNEXPECTED_TOKEN),
]


@pytest.fixture(scope="module")
def gtable(dynamodb_client):
    with gsi_table(dynamodb_client, "extenddb-measure-884") as name:
        yield name


@pytest.fixture(scope="module")
def raw_client(endpoint_url):
    """A client that sends values botocore would refuse, as the service gets them."""
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    profile = os.environ.get("EXTENDDB_TEST_PROFILE") or None
    session = boto3.Session(profile_name=profile, region_name=region)
    kwargs: dict = {"service_name": "dynamodb", "config": Config(parameter_validation=False)}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return session.client(**kwargs)


def _send(client, operation, body):
    """`operation` with `body` as the request's JSON, as it is written."""
    payload = json.dumps(body).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = f"before-call.dynamodb.{operation}"
    client.meta.events.register(event, swap, unique_id="partiql-raw-body")
    stub = {
        "ExecuteStatement": {"Statement": "x"},
        "BatchExecuteStatement": {"Statements": [{"Statement": "x"}]},
        "ExecuteTransaction": {"TransactStatements": [{"Statement": "x"}]},
    }[operation]
    method = {
        "ExecuteStatement": client.execute_statement,
        "BatchExecuteStatement": client.batch_execute_statement,
        "ExecuteTransaction": client.execute_transaction,
    }[operation]
    try:
        with pytest.raises(ClientError) as excinfo:
            method(**stub)
    finally:
        client.meta.events.unregister(event, unique_id="partiql-raw-body")
    error = excinfo.value.response["Error"]
    return error["Code"], error["Message"], excinfo.value.response["ResponseMetadata"]["HTTPStatusCode"]


@pytest.mark.parametrize("value, message", CASES)
def test_a_parameter_of_the_wrong_json_type_gets_the_services_text(raw_client, gtable, value, message):
    update = f'UPDATE "{gtable}" SET v = ? WHERE pk = \'k\' AND sk = \'b\''
    insert = f"INSERT INTO \"{gtable}\" VALUE {{'pk': 'two', 'sk': 'b'}}"
    want = ("SerializationException", message, 400)
    statement = {"Statement": update, "Parameters": [value]}
    assert _send(raw_client, "ExecuteStatement", statement) == want
    assert _send(raw_client, "BatchExecuteStatement", {"Statements": [statement, {"Statement": insert}]}) == want
    assert _send(raw_client, "ExecuteTransaction", {"TransactStatements": [statement]}) == want
    second = {"TransactStatements": [{"Statement": update, "Parameters": [{"S": "a"}]}, statement]}
    assert _send(raw_client, "ExecuteTransaction", second) == want
