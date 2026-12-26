# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The SerializationException text of a PartiQL parameter of the wrong JSON type.

Measured on Amazon DynamoDB in us-east-1 on 2026-11-06 and 2026-12-10:
ExecuteStatement, BatchExecuteStatement and ExecuteTransaction give one text for
a value, alone, inside an M or an L, and in a statement that is not the first.
The service picks the text from the JSON token it found and the type the member
takes. PutItem and BatchWriteItem give the same texts (issue #1836, which
changes them); this file pins only that BatchWriteItem still answers as PutItem.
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
DECIMAL_TO_STRING = "DECIMAL_VALUE cannot be converted to String"
NOT_EXPECTED = "Start of structure or map found where not expected"
BYTES = "only base-64-encoded strings are convertible to bytes"
UNEXPECTED_VALUE = "Unexpected value type in payload"
LENGTH_3 = "Base64 encoded length is expected a multiple of 4 bytes but found: 3"


# json.dumps cannot write the integer token `-0`; _send swaps this one in.
NEG_ZERO = 987654321987654321987654321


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
    ({"SS": [{"S": "a"}]}, NOT_EXPECTED),
    ({"SS": "a"}, "Unexpected field type"),
    ({"L": "x"}, "Unexpected field type"),
    ({"M": []}, ""),
    ({"S": []}, ""),
    ({"BS": [1]}, BYTES),
    ({"B": "%%%"}, LENGTH_3),
    ({"B": "AQ="}, LENGTH_3),
    ("a", UNEXPECTED_VALUE),
    ({"M": {"x": {"SS": [1]}}}, NUMBER_TO_STRING),
    ({"L": [{"BOOL": "x"}]}, UNEXPECTED_TOKEN),
    (_deep_bool(), UNEXPECTED_TOKEN),
    # Measured 2026-12-10: the text follows the token found and the type taken.
    ({"S": True}, "TRUE_VALUE cannot be converted to String"),
    ({"N": True}, "TRUE_VALUE cannot be converted to String"),
    ({"SS": [False]}, "FALSE_VALUE cannot be converted to String"),
    ({"NS": [False]}, "FALSE_VALUE cannot be converted to String"),
    ({"S": 1.5}, DECIMAL_TO_STRING),
    ({"SS": [1.5]}, DECIMAL_TO_STRING),
    ({"BOOL": 1.5}, "DECIMAL_VALUE cannot be converted to Boolean"),
    ({"NULL": 1}, "NUMBER_VALUE cannot be converted to Boolean"),
    # Measured 2026-12-14: the text follows the token as written, not the parsed number.
    # An integer is NUMBER_VALUE however large, `-0` included.
    *[
        ({"S": token}, NUMBER_TO_STRING)
        for token in (
            9223372036854775808,
            18446744073709551616,
            123456789012345678901234567890,
            -9223372036854775809,
            NEG_ZERO,
        )
    ],
    ({"BOOL": 18446744073709551616}, "NUMBER_VALUE cannot be converted to Boolean"),
    ({"SS": [18446744073709551616]}, NUMBER_TO_STRING),
    # A fraction or an exponent makes it DECIMAL_VALUE.
    *[({"S": token}, DECIMAL_TO_STRING) for token in (-0.0, 1.0, 1e5, 1e20, 18446744073709551616.0)],
    *[({tag: {}}, NOT_EXPECTED) for tag in ("S", "N", "B", "BOOL", "NULL", "SS", "NS", "BS", "L")],
    ({"BS": [{}]}, NOT_EXPECTED),
    ({"BOOL": []}, ""),
    ({"NULL": []}, ""),
    ({"B": []}, ""),
    ({"BS": [[]]}, ""),
    ({"SS": [[1]]}, ""),
    ([], ""),
    ({"L": [[]]}, ""),
    ({"B": 1}, BYTES),
    ({"B": True}, BYTES),
    ({"BS": [True]}, BYTES),
    ({"SS": 1}, "Unexpected field type"),
    ({"SS": True}, "Unexpected field type"),
    ({"NS": 1}, "Unexpected field type"),
    ({"BS": 1}, "Unexpected field type"),
    ({"L": 1}, "Unexpected field type"),
    ({"L": True}, "Unexpected field type"),
    ({"M": 1}, "Unexpected field type"),
    ({"M": True}, "Unexpected field type"),
    (1, UNEXPECTED_VALUE),
    (True, UNEXPECTED_VALUE),
    (1.5, UNEXPECTED_VALUE),
    ({"L": [1]}, UNEXPECTED_VALUE),
    ({"M": {"x": 1}}, UNEXPECTED_VALUE),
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
    payload = json.dumps(body).replace(str(NEG_ZERO), "-0").encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = f"before-call.dynamodb.{operation}"
    client.meta.events.register(event, swap, unique_id="partiql-raw-body")
    stub = {
        "ExecuteStatement": {"Statement": "x"},
        "BatchExecuteStatement": {"Statements": [{"Statement": "x"}]},
        "ExecuteTransaction": {"TransactStatements": [{"Statement": "x"}]},
        "PutItem": {"TableName": "x", "Item": {}},
        "BatchWriteItem": {"RequestItems": {"x": []}},
    }[operation]
    method = {
        "ExecuteStatement": client.execute_statement,
        "BatchExecuteStatement": client.batch_execute_statement,
        "ExecuteTransaction": client.execute_transaction,
        "PutItem": client.put_item,
        "BatchWriteItem": client.batch_write_item,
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
    # The bad parameter is in the second statement of the batch: no statement runs.
    second_bad = {"Statements": [{"Statement": insert}, statement]}
    assert _send(raw_client, "BatchExecuteStatement", second_bad) == want


@pytest.mark.parametrize("value", [{"S": []}, {"N": []}, {"M": []}])
def test_batch_write_item_answers_as_put_item_for_a_value_of_the_wrong_json_type(
    raw_client, gtable, value
):
    """A fault of the JSON type that is not a base64 fault is the classic one, not the PartiQL text."""
    item = {"pk": {"S": "k"}, "v": value}
    put = {"TableName": gtable, "Item": item}
    batch = {"RequestItems": {gtable: [{"PutRequest": {"Item": item}}]}}
    want = _send(raw_client, "PutItem", put)
    assert want[2] == 400
    assert _send(raw_client, "BatchWriteItem", batch) == want
