# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetShardIterator refuses a SequenceNumber of the wrong form.

Every expected value here was measured on the service (us-east-1,
2026-12-14, each request sent twice, SDK parameter validation off) on an open
shard, for AT_SEQUENCE_NUMBER and AFTER_SEQUENCE_NUMBER alike: a value of
21 to 40 characters that is not decimal digits with an optional leading "+"
answers 400 ValidationException "Invalid SequenceNumber
for the shard". A value over 40 characters answers the length constraint.
Leading zeros, one leading "+" and a decimal digit of any script below
U+10000 (Arabic-Indic, Devanagari, fullwidth, mixed) are accepted; a digit
outside the Basic Multilingual Plane, a superscript and a circled digit are
not. The refusal comes after the
shard lookup, so an unknown shard is still "Shard does not exist".

The service also refuses a number far from the numbers of the shard, in its
own number space, and each shard has its own range; ExtendDB does not apply
that bound (see the comment in streams_sequence_number.rs), so it is not
tested. The 2^128 limit is ExtendDB's u128: the service also refused 2^128 - 1.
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
TOO_LONG = (
    "1 validation error detected: Value at 'sequenceNumber' failed to satisfy "
    "constraint: Member must have length less than or equal to 40"
)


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


def _get(streams_client, shard, kind, number, shard_id=None):
    arn, sid = shard
    return streams_client.get_shard_iterator(
        StreamArn=arn,
        ShardId=shard_id or sid,
        ShardIteratorType=kind,
        SequenceNumber=number,
    )


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    "number",
    [
        "a" * 21,
        " " + "1" * 21,
        "1" * 21 + " ",
        "-" + "1" * 20,
        "1" * 21 + ".0",
        "0x" + "1" * 21,
        "1" + "0" * 19 + "\u00b2",
        "1" + "0" * 19 + "\u2460",
        "1" + "0" * 19 + "\u2166",
        "\U0001d7cf" + "\U0001d7ce" * 20,
        "\uff0b" + "1" + "0" * 20,
        "\uff0d" + "1" + "0" * 20,
        "++" + "1" * 20,
        str(2**128),
        str(2**128 - 1) + "0",
        "9" * 40,
    ],
)
def test_a_value_of_the_wrong_form_or_size_is_refused(streams_client, shard, kind, number):
    with pytest.raises(ClientError) as e:
        _get(streams_client, shard, kind, number)
    assert e.value.response["Error"]["Code"] == "ValidationException"
    assert e.value.response["Error"]["Message"] == FOR_SHARD
    assert e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


@pytest.mark.parametrize("kind", KINDS)
def test_a_value_over_40_characters_is_a_length_error(streams_client, shard, kind):
    with pytest.raises(ClientError) as e:
        _get(streams_client, shard, kind, "1" * 41)
    assert e.value.response["Error"]["Message"] == TOO_LONG


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("number", [
        "01" + "0" * 20,
        "+1" + "0" * 20,
        "000" + "1" + "0" * 20,
        "\u0661" + "\u0660" * 20,
        "\u0967" + "\u0966" * 20,
        "\uff11" + "\uff10" * 20,
        "1" + "\u0660" * 10 + "0" * 10,
        "+" + "\u0661" + "\u0660" * 20,
    ],
)
def test_leading_zeros_one_plus_and_unicode_digits_are_accepted(
    streams_client, shard, kind, number
):
    assert _get(streams_client, shard, kind, number)["ShardIterator"]


@pytest.mark.parametrize("kind", KINDS)
def test_an_unknown_shard_is_not_found_before_the_number_is_read(streams_client, shard, kind):
    with pytest.raises(ClientError) as e:
        _get(streams_client, shard, kind, "a" * 21, shard_id=shard[1][:-8] + "ffffffff")
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"
    assert e.value.response["Error"]["Message"] == "Requested resource not found: Shard does not exist"


ENUM_CLAUSE = (
    "Value at 'shardIteratorType' failed to satisfy constraint: Member must satisfy "
    "enum value set: [AFTER_SEQUENCE_NUMBER, LATEST, AT_TIMESTAMP, AT_SEQUENCE_NUMBER, "
    "TRIM_HORIZON]"
)


def test_the_length_clause_comes_before_the_other_clauses(streams_client, shard):
    arn, sid = shard
    with pytest.raises(ClientError) as e:
        streams_client.get_shard_iterator(
            StreamArn=arn, ShardId=sid, ShardIteratorType="BOGUS", SequenceNumber="1" * 41
        )
    assert e.value.response["Error"]["Message"] == (
        "2 validation errors detected: Value at 'sequenceNumber' failed to satisfy "
        "constraint: Member must have length less than or equal to 40; " + ENUM_CLAUSE
    )


@pytest.mark.parametrize(
    "kind, number, extra, message",
    [
        ("LATEST", "1" * 41, {}, TOO_LONG),
        (
            "LATEST",
            "a" * 21,
            {},
            "One or more parameter values were invalid: SequenceNumber should not be passed for this iterator type",
        ),
        (
            "TRIM_HORIZON",
            "a" * 21,
            {},
            "One or more parameter values were invalid: SequenceNumber should not be passed for this iterator type",
        ),
        (
            "AT_SEQUENCE_NUMBER",
            "a" * 21,
            {"Timestamp": 1792764148},
            "One or more parameter values were invalid: Timestamp should not be passed for this iterator type",
        ),
        (
            "AFTER_SEQUENCE_NUMBER",
            "a" * 21,
            {"Timestamp": 1792764148},
            "One or more parameter values were invalid: Timestamp should not be passed for this iterator type",
        ),
    ],
)
def test_other_iterator_types_and_timestamp_answer_their_own_refusals(
    streams_client, shard, kind, number, extra, message
):
    arn, sid = shard
    with pytest.raises(ClientError) as e:
        streams_client.get_shard_iterator(
            StreamArn=arn, ShardId=sid, ShardIteratorType=kind, SequenceNumber=number, **extra
        )
    assert e.value.response["Error"]["Message"] == message


@pytest.fixture(scope="module")
def records(dynamodb_client, streams_client):
    """Three records on one shard: (stream ARN, shard ID, their sequence numbers)."""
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
                got = _read(streams_client, arn, s["ShardId"], "TRIM_HORIZON", None)
                if len(got) == 3:
                    yield arn, s["ShardId"], got
                    return
            assert time.monotonic() < deadline, "three records on one shard not seen"
            time.sleep(_poll_interval())


@pytest.fixture(scope="module")
def shard(records):
    return records[:2]


def _read(streams_client, arn, shard_id, kind, number):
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


def _forms(number):
    return [number, "000" + number, "+" + number]


@pytest.mark.parametrize("form", range(3))
def test_after_a_number_in_any_accepted_form_reads_the_later_records(
    streams_client, records, form
):
    arn, sid, seqs = records
    number = _forms(seqs[0])[form]
    assert _read(streams_client, arn, sid, "AFTER_SEQUENCE_NUMBER", number) == seqs[1:]


@pytest.mark.parametrize("form", range(3))
def test_at_a_number_in_any_accepted_form_reads_from_that_record(streams_client, records, form):
    arn, sid, seqs = records
    number = _forms(seqs[1])[form]
    assert _read(streams_client, arn, sid, "AT_SEQUENCE_NUMBER", number) == seqs[1:]


@pytest.fixture(scope="module")
def start(streams_client, records):
    """The StartingSequenceNumber of the records' shard, read once. With one
    DescribeStream call for each case, the service answered ThrottlingException."""
    arn, sid, _ = records
    shards = streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
    shard = next(s for s in shards if s["ShardId"] == sid)
    return shard["SequenceNumberRange"]["StartingSequenceNumber"]


# Measured 2026-12-16 (us-east-1, each request sent twice). The shard of a new
# table's stream started at 100002994937782503360 and held records of 22
# digits. Each number read the shard's records from the first one, with
# AT_SEQUENCE_NUMBER and AFTER_SEQUENCE_NUMBER alike. 5 * 10^20 and 10^21 did
# the same on the shards of two other new tables, open and after a stream
# disable.
NEAR_START = {
    "start minus 1": lambda start: str(int(start) - 1).zfill(len(start)),
    "start minus 1 with no padding": lambda start: str(int(start) - 1),
    "start minus 1 in 40 digits": lambda start: str(int(start) - 1).zfill(40),
    "10^20": lambda start: "1" + "0" * 20,
    "start": lambda start: start,
    "start plus 1": lambda start: str(int(start) + 1).zfill(len(start)),
    "5 * 10^20": lambda start: "5" + "0" * 20,
    "10^21": lambda start: "1" + "0" * 21,
}


def test_a_new_tables_shard_starts_from_10_to_the_20_below_its_records(records, start):
    assert 10**20 <= int(start) < 10**21
    assert int(start) < int(records[2][0])


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("row", NEAR_START)
def test_a_number_at_or_just_below_the_start_reads_from_the_first_record(
    streams_client, records, start, kind, row
):
    arn, sid, seqs = records
    assert _read(streams_client, arn, sid, kind, NEAR_START[row](start)) == seqs
