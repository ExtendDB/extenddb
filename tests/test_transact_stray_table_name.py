# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A top-level TableName in TransactGetItems and TransactWriteItems is ignored.

DynamoDB answers each request as the same request without the member
(measured in us-east-1, each request twice, with a missing table named inside
TransactItems). The member holds a value of any type.
"""

from __future__ import annotations

import json

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

STRAY_TABLE_NAMES = [
    "t",
    "ab",
    "a",
    "a*",
    "",
    "x" * 256,
    "x" * 1025,
    "t\u0000x",
    "arn:aws:dynamodb:us-east-1:111122223333:table/abc",
    "arn:aws:dynamodb:us-east-1:111122223333:table/",
    "arn:bad",
    5,
    True,
    {"a": 1},
    ["a"],
    None,
]

OPERATIONS = {
    "TransactGetItems": "transact_get_items",
    "TransactWriteItems": "transact_write_items",
}


def _members(operation, table):
    key = {"pk": {"S": "stray-1"}}
    if operation == "TransactGetItems":
        return {"TransactItems": [{"Get": {"TableName": table, "Key": key}}]}
    return {
        "TransactItems": [
            {"Put": {"TableName": table, "Item": {**key, "v": {"S": "x"}}}}
        ]
    }


def _answer(client, operation, members, body):
    """Status and error code of the call, with the body replaced before it is
    signed: botocore drops a member the model does not name."""
    payload = json.dumps(body).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = f"before-call.{client.meta.service_model.service_id.hyphenize()}.{operation}"
    client.meta.events.register(event, swap, unique_id="stray-table-name")
    try:
        response = getattr(client, OPERATIONS[operation])(**members)
    except ClientError as e:
        response = e.response
    finally:
        client.meta.events.unregister(event, unique_id="stray-table-name")
    code = response.get("Error", {}).get("Code")
    return response["ResponseMetadata"]["HTTPStatusCode"], code


@pytest.mark.parametrize("operation", list(OPERATIONS))
class TestTopLevelTableName:
    def test_missing_table_gets_the_answer_without_the_member(
        self, dynamodb_client, operation
    ):
        members = _members(operation, "no-such-table-1535")
        expected = _answer(dynamodb_client, operation, members, members)
        assert expected[0] == 400 and expected[1] != "SerializationException"
        for name in STRAY_TABLE_NAMES:
            body = {**members, "TableName": name}
            got = _answer(dynamodb_client, operation, members, body)
            assert got == expected, repr(name)

    def test_existing_table_request_succeeds(self, dynamodb_client, operation):
        with scoped_table(dynamodb_client) as table:
            members = _members(operation, table)
            for name in STRAY_TABLE_NAMES:
                body = {**members, "TableName": name}
                assert _answer(dynamodb_client, operation, members, body) == (
                    200,
                    None,
                ), repr(name)

    def test_another_unknown_member_is_still_refused(self, dynamodb_client, operation):
        members = _members(operation, "no-such-table-1535")
        status, code = _answer(
            dynamodb_client, operation, members, {**members, "NotAMember": "x"}
        )
        assert (status, code) == (400, "SerializationException")
