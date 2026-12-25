# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A batch outside its table, key or request counts that holds a B text.

DynamoDB decodes each B text and BS member while it reads the body, so a text
it does not decode is refused ahead of the count clause. A text without its
padding, such as YQ, is read, unless a later text is refused, which then gets
the length text of YQ. After a write request written as [] or as one or two
nulls, a refused text gets no message, unless a text without its padding came
ahead of that request: then it gets that text's length text. Measured in us-east-1 on 2026-12-25, each body twice, on
tables that do not exist.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name
from test_batch import _raw_batch

SHORT = "Buffer is too short for base64 encoding"
LENGTH_2 = "Base64 encoded length is expected a multiple of 4 bytes but found: 2"
LAST = "Invalid last non-pad Base64 character dectected"
COUNT = None


def _put(attributes: dict) -> dict:
    return {"PutRequest": {"Item": {"pk": {"S": "k0"}, **attributes}}}


@pytest.mark.parametrize(
    ("operation", "tables", "odd", "message"),
    [
        pytest.param("BatchWriteItem", 26, {5: [_put({"b": {"B": "!"}})]}, SHORT, id="write_short"),
        pytest.param("BatchWriteItem", 26, {5: [_put({"b": {"B": "=="}})]}, "", id="write_no_message"),
        pytest.param("BatchWriteItem", 26, {5: [_put({"b": {"B": "YR=="}})]}, LAST, id="write_last"),
        pytest.param(
            "BatchWriteItem", 26, {5: [_put({"b": {"BS": ["YQ==", "!"]}})]}, SHORT, id="write_bs"
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [{"DeleteRequest": {"Key": {"pk": {"B": "!"}}}}]},
            SHORT,
            id="write_delete_key",
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [_put({"b": {"B": "YQ"}, "c": {"B": "!"}})]},
            LENGTH_2,
            id="write_unpadded_then_short",
        ),
        pytest.param("BatchWriteItem", 26, {5: [_put({"b": {"B": "YQ"}})]}, COUNT, id="write_unpadded"),
        pytest.param(
            "BatchWriteItem", 26, {3: [[]], 5: [_put({"b": {"B": "!"}})]}, "", id="write_after_empty"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [_put({"b": {"B": "!"}})], 7: [[]]}, SHORT, id="write_ahead_of_empty"
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {2: [_put({"b": {"B": "YQ"}})], 3: [[]], 5: [_put({"b": {"B": "!"}})]},
            LENGTH_2,
            id="write_unpadded_ahead_of_empty",
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {3: [[]], 4: [_put({"b": {"B": "YQ"}})], 5: [_put({"b": {"B": "!"}})]},
            "",
            id="write_unpadded_after_empty",
        ),
        pytest.param(
            "BatchWriteItem", 26, {3: [{}], 5: [_put({"b": {"B": "!"}})]}, SHORT, id="write_after_object"
        ),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": [{"pk": {"B": "!"}}]}}, SHORT, id="get_short"
        ),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": [{"pk": {"B": "a!b@"}}]}}, "", id="get_no_message"
        ),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": [{"pk": {"B": "YQ"}}]}}, COUNT, id="get_unpadded"
        ),
    ],
)
def test_b_text_over_the_counts(raw_client, operation, tables, odd, message):
    normal = [_put({})] if operation == "BatchWriteItem" else {"Keys": [{"pk": {"S": "k0"}}]}
    request_items = {unique_name(): odd.get(i, normal) for i in range(tables)}
    with pytest.raises(ClientError) as exc:
        _raw_batch(raw_client, operation, request_items)
    error = exc.value.response["Error"]
    if message is COUNT:
        assert error["Code"] == "ValidationException", error
        limit = 25 if operation == "BatchWriteItem" else 100
        assert error["Message"].endswith(f"Member must have length less than or equal to {limit}")
    else:
        assert (error["Code"], error.get("Message") or "") == ("SerializationException", message)
