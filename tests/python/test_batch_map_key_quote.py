# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""BatchGetItem and BatchWriteItem: a RequestItems key outside the table name
pattern is refused with the whole RequestItems value quoted as compact JSON.

DynamoDB, measured 2026-12-24 in us-east-1 with two sends per row, writes the
members of each entry in name order, leaves out null and unknown members, and
escapes a string as JSON does (a control character as \\u0001, a quote and a
backslash with a backslash, `/`, `<`, `&` and non-ASCII characters as sent).
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

MAP_KEYS = (
    "Map keys must satisfy constraint: [Member must have length less than or equal to 255, "
    "Member must have length greater than or equal to 3, "
    "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)


def _message(call) -> str:
    with pytest.raises(ClientError) as exc:
        call()
    error = exc.value.response["Error"]
    assert error["Code"] == "ValidationException"
    return error["Message"]


def _quoted(value: str) -> str:
    return (
        f"1 validation error detected: Value '{value}' at 'requestItems' "
        f"failed to satisfy constraint: {MAP_KEYS}"
    )


@pytest.mark.parametrize(
    ("entry", "quoted"),
    [
        pytest.param(
            {"Keys": [{"pk": {"S": "a"}}]},
            '{"bad name":{"Keys":[{"pk":{"S":"a"}}]}}',
            id="keys",
        ),
        pytest.param(
            {
                "ProjectionExpression": "pk",
                "ConsistentRead": True,
                "ExpressionAttributeNames": {"#a": "pk"},
                "Keys": [{"pk": {"S": "a"}}],
            },
            '{"bad name":{"ConsistentRead":true,"ExpressionAttributeNames":{"#a":"pk"},'
            '"Keys":[{"pk":{"S":"a"}}],"ProjectionExpression":"pk"}}',
            id="member_order",
        ),
        pytest.param(
            {"Keys": [{"pk": {"S": 'q"\\/<&>\u0001\u00e9'}}]},
            '{"bad name":{"Keys":[{"pk":{"S":"q\\"\\\\/<&>\\u0001\u00e9"}}]}}',
            id="escapes",
        ),
    ],
)
def test_batch_get_item_quotes_the_whole_request_items(raw_client, entry, quoted):
    message = _message(lambda: raw_client.batch_get_item(RequestItems={"bad name": entry}))
    assert message == _quoted(quoted)


def test_batch_write_item_quotes_the_whole_request_items(raw_client):
    request_items = {
        "bad name": [
            {"PutRequest": {"Item": {"pk": {"S": "a"}}}},
            {
                "PutRequest": {"Item": {"pk": {"S": "a"}}},
                "DeleteRequest": {"Key": {"pk": {"S": "b"}}},
            },
        ]
    }
    message = _message(lambda: raw_client.batch_write_item(RequestItems=request_items))
    assert message == _quoted(
        '{"bad name":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}},'
        '{"DeleteRequest":{"Key":{"pk":{"S":"b"}}},"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}'
    )
