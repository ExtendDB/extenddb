# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A PutItem or BatchWriteItem value of the wrong JSON type.

Measured in us-east-1 on 2026-12-28, each request twice, on a table that does
not exist. The service reads the JSON of the whole request before it checks
any value, the table name or an enum member, so a set member that is not a
string answers SerializationException ahead of an empty value or a bad
ReturnValues. A BOOL or NULL payload written as the string "true" is read as
a boolean, so the empty value before it answers ValidationException. Only the
error code is compared: the message text is tracked in #1012.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

TABLE = "oracle-1104-missing"
KEY = {"pk": {"S": "k1"}}
BAD_SET = {"NS": [1]}


def put(client, item, **extra):
    return client.put_item(TableName=TABLE, Item={**KEY, **item}, **extra)


def batch(client, *requests):
    return client.batch_write_item(RequestItems={TABLE: list(requests)})


def code(call):
    with pytest.raises(ClientError) as exc:
        call()
    return exc.value.response["Error"]["Code"]


@pytest.mark.parametrize(
    ("item", "extra"),
    [
        ({"a": BAD_SET}, {}),
        ({"a": {}, "b": BAD_SET}, {}),
        ({"a": BAD_SET}, {"ReturnValues": "BOGUS"}),
        ({"a": BAD_SET}, {"ReturnConsumedCapacity": "X"}),
    ],
)
def test_put_item_wrong_json_type(raw_client, item, extra):
    assert code(lambda: put(raw_client, item, **extra)) == "SerializationException"


def test_batch_write_item_wrong_json_type(raw_client):
    put_request = {"PutRequest": {"Item": {**KEY, "a": {}, "b": BAD_SET}}}
    delete_request = {"DeleteRequest": {"Key": {"pk": BAD_SET}}}
    for request in (put_request, delete_request):
        assert code(lambda: batch(raw_client, request)) == "SerializationException"


@pytest.mark.parametrize("tag", ["BOOL", "NULL"])
def test_a_string_read_as_a_boolean_is_not_a_type_fault(raw_client, tag):
    item = {"a": {}, "b": {tag: "true"}}
    assert code(lambda: put(raw_client, item)) == "ValidationException"
    request = {"PutRequest": {"Item": {**KEY, **item}}}
    assert code(lambda: batch(raw_client, request)) == "ValidationException"
