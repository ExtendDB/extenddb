# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable refuses an index Create whose key types are out of order or over their count.

Measured against Amazon DynamoDB in us-east-1 on 2026-12-28, twice per
request, on a table name that does not exist. The service walks the key schema
in order and answers the first fault: a first element that is not HASH, a
HASH after a RANGE, a fifth HASH, a fifth RANGE. It answers before the table
is read, after the definition rules of the same Create, and before the stream
rules of the request. A later element's member rules answer first: an index
name length, a Create throughput below 1, an empty Create key schema. The key
types answer before a later element's undefined key and its two actions. A
valid earlier Create does not stop the check of a later one.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

NOT_HASH = "Invalid KeySchema: The first KeySchemaElement is not a HASH key type"
INVALID = "One or more parameter values were invalid: "
PRECEDE = INVALID + "All HASH key attributes must precede RANGE key attributes in the KeySchema"
HASH_MAX = INVALID + "The KeySchema exceeds the maximum allowed number of HASH key attributes"
RANGE_MAX = INVALID + "The KeySchema exceeds the maximum allowed number of RANGE key attributes"


def _schema(spec: str) -> list[dict]:
    return [
        {"AttributeName": name, "KeyType": "HASH" if kind == "H" else "RANGE"}
        for name, kind in (e.split(" ") for e in spec.split(", "))
    ]


def _create(spec: str, name: str = "gsi1597") -> dict:
    return {
        "Create": {
            "IndexName": name,
            "KeySchema": _schema(spec),
            "Projection": {"ProjectionType": "KEYS_ONLY"},
        }
    }


def _defs(spec: str) -> list[dict]:
    return [{"AttributeName": e.split(" ")[0], "AttributeType": "S"} for e in spec.split(", ")]


def _refusal(client, **kwargs) -> dict:
    with pytest.raises(ClientError) as exc:
        client.update_table(**kwargs)
    return exc.value.response["Error"]


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ("g R", NOT_HASH),
        ("b R, a H", NOT_HASH),
        ("r1 R, r2 R, r3 R, r4 R, r5 R", NOT_HASH),
        ("r R, h1 H, h2 H, h3 H, h4 H, h5 H", NOT_HASH),
        ("h1 H, r1 R, h2 H", PRECEDE),
        ("h1 H, r1 R, h2 H, h3 H, h4 H, h5 H", PRECEDE),
        ("h1 H, h2 H, h3 H, h4 H, r1 R, h5 H", PRECEDE),
        ("h1 H, r1 R, r2 R, r3 R, r4 R, h2 H, r5 R", PRECEDE),
        ("h1 H, h2 H, h3 H, h4 H, h5 H", HASH_MAX),
        ("h1 H, h2 H, h3 H, h4 H, h5 H, r1 R, h6 H", HASH_MAX),
        ("h1 H, r1 R, r2 R, r3 R, r4 R, r5 R", RANGE_MAX),
        ("h1 H, r1 R, r2 R, r3 R, r4 R, r5 R, h2 H", RANGE_MAX),
    ],
)
def test_the_first_key_type_fault_is_refused_before_a_missing_table_is_read(
    dynamodb_client_no_validation, unique_table_name, spec, expected
):
    err = _refusal(
        dynamodb_client_no_validation,
        TableName=unique_table_name,
        AttributeDefinitions=_defs(spec),
        GlobalSecondaryIndexUpdates=[_create(spec)],
    )
    assert (err["Code"], err["Message"]) == ("ValidationException", expected), err


def test_a_range_first_key_schema_is_refused_on_a_table_and_nothing_is_created(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    create_and_cleanup_table(unique_table_name)
    err = _refusal(
        dynamodb_client_no_validation,
        TableName=unique_table_name,
        AttributeDefinitions=_defs("b R, a H"),
        GlobalSecondaryIndexUpdates=[_create("b R, a H")],
    )
    assert (err["Code"], err["Message"]) == ("ValidationException", NOT_HASH), err
    table = dynamodb_client_no_validation.describe_table(TableName=unique_table_name)["Table"]
    assert "GlobalSecondaryIndexes" not in table, table.get("GlobalSecondaryIndexes")


def test_an_undefined_key_answers_before_the_key_types(
    dynamodb_client_no_validation, unique_table_name
):
    err = _refusal(
        dynamodb_client_no_validation,
        TableName=unique_table_name,
        AttributeDefinitions=_defs("x S"),
        GlobalSecondaryIndexUpdates=[_create("g R")],
    )
    assert err["Message"] == (
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [g], AttributeDefinitions: [x]"
    ), err


def test_the_key_types_answer_before_the_stream_rules_and_a_later_element(
    dynamodb_client_no_validation, unique_table_name
):
    defs = _defs("g S, y S")
    for extra in (
        {"StreamSpecification": {"StreamEnabled": True}},
        {"GlobalSecondaryIndexUpdates": [_create("g R"), _create("x H", "gsi2")]},
        {"GlobalSecondaryIndexUpdates": [_create("y H", "gsi2"), _create("g R")]},
        {
            "GlobalSecondaryIndexUpdates": [
                _create("g R"),
                {"Create": _create("g H", "gsi2")["Create"], "Delete": {"IndexName": "gsi3"}},
            ]
        },
    ):
        kwargs = {
            "TableName": unique_table_name,
            "AttributeDefinitions": defs,
            "GlobalSecondaryIndexUpdates": [_create("g R")],
            **extra,
        }
        err = _refusal(dynamodb_client_no_validation, **kwargs)
        assert (err["Code"], err["Message"]) == ("ValidationException", NOT_HASH), (extra, err)
