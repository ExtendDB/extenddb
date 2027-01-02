# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetShardIterator with a SequenceNumber wider than the shard's records.

Measured on the service (us-east-1, 2026-12-28, each request sent twice, SDK
parameter validation off) on an open shard whose records have 22 digits:
AT_SEQUENCE_NUMBER and AFTER_SEQUENCE_NUMBER with 10^22, 10^22 + 1, 10^24,
10^25 and 10^25 + 1 answer 400 ValidationException "Invalid SequenceNumber
for the shard". ExtendDB does not refuse a number far from the shard's
numbers yet (see the comment in streams_sequence_number.rs), so it serves
the iterator, and the iterator must then read no record: every record is
below the number. On the same shard the service answered AT the last record
written with two leading zeros, or zero-padded to 40 characters, with that
record.

Dual-target: with EXTENDDB_TEST_ENDPOINT set, the clients use that endpoint;
without it, they use Amazon DynamoDB.
"""

from __future__ import annotations

import os
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import _poll_interval, scoped_table

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
KINDS = ["AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"]
FOR_SHARD = "Invalid SequenceNumber for the shard"


@pytest.fixture(scope="module")
def streams_client(endpoint_url: str):
    kwargs: dict = dict(
        service_name="dynamodbstreams",
        region_name=REGION,
        config=Config(retries={"max_attempts": 1}, parameter_validation=False),
    )
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def _read(streams_client, arn, shard_id, kind, number=None):
    """The sequence numbers an iterator of `kind` at `number` reads."""
    kw = {"SequenceNumber": number} if number is not None else {}
    it = streams_client.get_shard_iterator(
        StreamArn=arn, ShardId=shard_id, ShardIteratorType=kind, **kw
    )["ShardIterator"]
    seqs: list[str] = []
    for _ in range(4):
        page = streams_client.get_records(ShardIterator=it)
        seqs += [r["dynamodb"]["SequenceNumber"] for r in page["Records"]]
        it = page.get("NextShardIterator")
        if not it:
            break
    return seqs


@pytest.fixture(scope="module")
def records(dynamodb_client, streams_client):
    """Three records on one shard: (stream ARN, shard ID, their numbers)."""
    with scoped_table(
        dynamodb_client,
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
    ) as name:
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        for i in range(3):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "p"}, "v": {"S": str(i)}})
        deadline = time.monotonic() + 120
        while True:
            for s in streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
                got = _read(streams_client, arn, s["ShardId"], "TRIM_HORIZON")
                if len(got) == 3:
                    yield arn, s["ShardId"], got
                    return
            assert time.monotonic() < deadline, "three records on one shard not seen"
            time.sleep(_poll_interval())


def _wider(seqs):
    """Numbers with more digits than the records, each above all of them.
    10^w + 1 and 10^25 + 1 start with the digits `10` and then zeros, so as
    text they sort below a record of `w` digits that starts with `1` and a
    digit above `0`."""
    w = len(seqs[-1])
    return {
        "10^w": str(10**w),
        "10^w + 1": str(10**w + 1),
        "10^(w + 2)": str(10 ** (w + 2)),
        "10^25": str(10**25),
        "10^25 + 1": str(10**25 + 1),
        "10^w with leading zeros": "00" + str(10**w),
    }


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    "shape",
    ["10^w", "10^w + 1", "10^(w + 2)", "10^25", "10^25 + 1", "10^w with leading zeros"],
)
def test_a_number_wider_than_the_records_reads_none_of_them(streams_client, records, kind, shape):
    arn, sid, seqs = records
    number = _wider(seqs)[shape]
    assert int(number) > int(seqs[-1])
    try:
        got = _read(streams_client, arn, sid, kind, number)
    except ClientError as e:
        assert e.response["Error"]["Code"] == "ValidationException"
        assert e.response["Error"]["Message"] == FOR_SHARD
        return
    assert got == [], f"{kind} {number} read {got} of {seqs}"


@pytest.mark.parametrize("pad", [2, None])
def test_at_the_last_record_with_leading_zeros_reads_it(streams_client, records, pad):
    arn, sid, seqs = records
    number = "0" * pad + seqs[-1] if pad else seqs[-1].zfill(40)
    assert _read(streams_client, arn, sid, "AT_SEQUENCE_NUMBER", number) == seqs[-1:]


def test_after_the_first_record_zero_padded_to_40_reads_the_others(streams_client, records):
    arn, sid, seqs = records
    number = seqs[0].zfill(40)
    assert _read(streams_client, arn, sid, "AFTER_SEQUENCE_NUMBER", number) == seqs[1:]
