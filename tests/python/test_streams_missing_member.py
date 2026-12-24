# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A DescribeStream or GetRecords request without its required member.

Measured on DynamoDB Streams in us-east-1 on 2026-12-18, each request twice,
SDK parameter validation off. A DescribeStream whose StreamArn is absent or
null answers 400 ValidationException "Invalid StreamArn", also beside a
Limit of 0, an ExclusiveStartShardId or a ShardFilter with a bad Type. A
GetRecords whose ShardIterator is absent or null answers 400
ValidationException "Invalid ShardIterator: Missing ShardIterator", also
beside a Limit of 0 or 5, and (2026-12-23) of 1.5. An empty ShardIterator
answers "Invalid ShardIterator". A Limit of the wrong JSON type answers
SerializationException before either missing member; on GetRecords the
message is "STRING_VALUE cannot be converted to Integer" for a string and
"TRUE_VALUE cannot be converted to Integer" for true. No stream is needed.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation

SHARD_ID = "shardId-00000000000000000000-00000000"
MISSING_SHARD_ITERATOR = "Invalid ShardIterator: Missing ShardIterator"


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"StreamArn": None},
        {"Limit": 0},
        {"ExclusiveStartShardId": SHARD_ID},
        {"StreamArn": None, "ShardFilter": {"Type": "bad"}, "Limit": 0},
    ],
)
def test_describe_stream_without_a_stream_arn(raw_streams_client, params):
    with pytest.raises(ClientError) as exc:
        raw_streams_client.describe_stream(**params)
    assert_validation(exc.value, "Invalid StreamArn")


@pytest.mark.parametrize(
    ("params", "message"),
    [
        ({}, MISSING_SHARD_ITERATOR),
        ({"ShardIterator": None}, MISSING_SHARD_ITERATOR),
        ({"Limit": 0}, MISSING_SHARD_ITERATOR),
        ({"Limit": 5}, MISSING_SHARD_ITERATOR),
        ({"Limit": 1.5}, MISSING_SHARD_ITERATOR),
        ({"ShardIterator": None, "Limit": 1.5}, MISSING_SHARD_ITERATOR),
        ({"ShardIterator": ""}, "Invalid ShardIterator"),
    ],
)
def test_get_records_without_a_shard_iterator(raw_streams_client, params, message):
    with pytest.raises(ClientError) as exc:
        raw_streams_client.get_records(**params)
    assert_validation(exc.value, message)


STRING_VALUE = "STRING_VALUE cannot be converted to Integer"


@pytest.mark.parametrize(
    ("method", "params", "message"),
    [
        ("describe_stream", {"Limit": "x"}, None),
        ("describe_stream", {"StreamArn": None, "Limit": "x"}, None),
        ("get_records", {"Limit": "x"}, STRING_VALUE),
        ("get_records", {"ShardIterator": None, "Limit": "x"}, STRING_VALUE),
        ("get_records", {"ShardIterator": "", "Limit": "x"}, STRING_VALUE),
        ("get_records", {"Limit": True}, "TRUE_VALUE cannot be converted to Integer"),
    ],
)
def test_wrong_type_limit_is_answered_before_the_missing_member(
    raw_streams_client, method, params, message
):
    with pytest.raises(ClientError) as exc:
        getattr(raw_streams_client, method)(**params)
    error = exc.value.response["Error"]
    assert error["Code"].endswith("SerializationException")
    if message is not None:
        assert error["Message"] == message
