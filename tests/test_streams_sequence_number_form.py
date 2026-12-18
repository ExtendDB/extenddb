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

The form of an iterator and the answers to edited iterators were measured on
the dates their comments give.
"""

from __future__ import annotations

import base64
import os
import re
import time
import uuid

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
    yield from _three_records(dynamodb_client, streams_client)


@pytest.fixture(scope="module")
def long_name_records(dynamodb_client, streams_client):
    """The same on a second table, whose name has 255 characters, the most
    that a table name can have."""
    name = f"extenddb-test-{uuid.uuid4().hex}".ljust(255, "x")
    yield from _three_records(dynamodb_client, streams_client, TableName=name)


def _three_records(dynamodb_client, streams_client, **create):
    with scoped_table(
        dynamodb_client,
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
        **create,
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


# The form of a shard iterator (#1936), measured on the service in us-east-1
# on 2026-12-16, each request sent twice: every iterator that GetShardIterator
# answers and every NextShardIterator is the stream ARN, "1" and a third
# segment in the base64 alphabet with "=" padding, joined by "|", and no two
# of them are the same string. For a table name of 255 characters the service
# gave the same form, each iterator within 2048 characters (measured on
# 2026-11-20 and 2026-11-21, each request sent twice).
THIRD_SEGMENT = re.compile(r"[A-Za-z0-9+/]+={0,2}")


@pytest.mark.parametrize("table", ["records", "long_name_records"])
def test_an_iterator_is_the_stream_arn_1_and_a_base64_segment(streams_client, request, table):
    arn, sid, seqs = request.getfixturevalue(table)
    tokens = []
    for kind, number in [
        ("TRIM_HORIZON", None),
        ("LATEST", None),
        ("AT_SEQUENCE_NUMBER", seqs[0]),
        ("AFTER_SEQUENCE_NUMBER", seqs[0]),
    ]:
        kw = {"SequenceNumber": number} if number is not None else {}
        for _ in range(2):
            tokens.append(
                streams_client.get_shard_iterator(
                    StreamArn=arn, ShardId=sid, ShardIteratorType=kind, **kw
                )["ShardIterator"]
            )
    tokens.append(streams_client.get_records(ShardIterator=tokens[0])["NextShardIterator"])
    for token in tokens:
        segments = token.split("|")
        assert segments[:2] == [arn, "1"] and len(segments) == 3, token
        assert THIRD_SEGMENT.fullmatch(segments[2]), token
        assert len(token) <= 2048, token
    assert len(set(tokens)) == len(tokens)


def _other_region(arn):
    return arn.replace(f":{REGION}:", ":us-west-2:" if REGION != "us-west-2" else ":us-east-1:")


def _other_label(arn):
    return arn[:-1] + ("1" if arn[-1] != "1" else "2")


def _no_table(arn):
    head, label = arn.rsplit("/stream/", 1)
    return f"{head}-none/stream/{label}"


# A stream ARN of an account that does not exist on the service (as in
# tests/test_stream_arn_scope.py) or here.
OTHER_ACCOUNT = "111111111111"


def _other_account(arn):
    account = arn.split(":")[4]
    return arn.replace(f":{account}:", f":{OTHER_ACCOUNT}:", 1)


def _earlier(arn):
    """An iterator in the form an earlier release of ExtendDB issued: base64
    of the shard, the type, the position, the creation time and `arn`."""
    fields = f"shardId-00000000000000000000-00000001|TRIM_HORIZON||{int(time.time())}|{arn}"
    return base64.standard_b64encode(fields.encode()).decode()


def _flip_last_random_byte(s):
    """`s` with the lowest bit of its fifth byte from the end flipped, which
    keeps it base64 of the same length. In an ExtendDB third segment that byte
    is the last hex digit of the random value, so only the checksum refuses
    the edit."""
    raw = bytearray(base64.standard_b64decode(s))
    raw[-5] ^= 1
    return base64.standard_b64encode(bytes(raw)).decode()


# The shape of an ExtendDB third segment whose last four bytes, the place of
# the checksum, are ASCII, so it decodes as UTF-8.
ASCII_THIRD = base64.standard_b64encode(
    b"shardId-00000000000000000000-00000001|AFTER_SEQUENCE_NUMBER|42|1000|"
    + b"0" * 32
    + b"abcd"
).decode()

INVALID = ("ValidationException", "Invalid ShardIterator")
DENIED = ("AccessDeniedException", "Access is denied")
ITERATOR_TOO_LONG = (
    "ValidationException",
    "1 validation error detected: Value at 'shardIterator' failed to satisfy "
    "constraint: Member must have length less than or equal to 2048",
)
TWO_ERRORS = (
    "ValidationException",
    "2 validation errors detected: Value at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1; Value at 'shardIterator' "
    "failed to satisfy constraint: Member must have length less than or equal to 2048",
)
READ = None


def _table_named(arn, name):
    table = arn.split(":table/", 1)[1].split("/stream/", 1)[0]
    return arn.replace(f":table/{table}/", f":table/{name}/", 1)


def _labelled(arn, label):
    return f"{arn.rsplit('/stream/', 1)[0]}/stream/{label}"

# Edits of a TRIM_HORIZON iterator `t` of the records' shard, whose stream ARN
# is `arn` and third segment `s`; `other` is the stream ARN of another table.
# Each row gives the Limit, the edit and the service's answer to GetRecords:
# READ for 200, else the error code and message, with HTTP 400. Measured in
# us-east-1, each request sent twice: the rows up to "version 2" on
# 2026-12-16, except the row of Limit 1001, on 2026-12-10; the three rows of
# the third segment cut, replaced by A or sent alone on 2026-11-20 and
# 2026-11-21; the rows after them up to "version +1" on 2026-12-16, and the
# rows from "A repeated 10000 times" on 2026-12-17.
EDITED = {
    "last character replaced": (
        10,
        lambda t, arn, s, other: t[:-1] + ("B" if t.endswith("A") else "A"),
        INVALID,
    ),
    "last character replaced, Limit 1001": (
        1001,
        lambda t, arn, s, other: t[:-1] + ("B" if t.endswith("A") else "A"),
        INVALID,
    ),
    "ARN of another table's stream": (10, lambda t, arn, s, other: f"{other}|1|{s}", INVALID),
    "ARN of a table that does not exist": (
        10,
        lambda t, arn, s, other: f"{_no_table(arn)}|1|{s}",
        INVALID,
    ),
    "ARN of a stream label the table never had": (
        10,
        lambda t, arn, s, other: f"{_other_label(arn)}|1|{s}",
        INVALID,
    ),
    "ARN in another Region": (10, lambda t, arn, s, other: f"{_other_region(arn)}|1|{s}", INVALID),
    "version 2": (10, lambda t, arn, s, other: f"{arn}|2|{s}", INVALID),
    "third segment without its first 11 characters": (
        10,
        lambda t, arn, s, other: f"{arn}|1|{s[11:]}",
        INVALID,
    ),
    "third segment of A to its length": (
        10,
        lambda t, arn, s, other: f"{arn}|1|{'A' * len(s)}",
        INVALID,
    ),
    "third segment alone": (10, lambda t, arn, s, other: s, INVALID),
    "a third segment ending in four ASCII bytes, alone": (
        10,
        lambda t, arn, s, other: ASCII_THIRD,
        INVALID,
    ),
    "a byte inside the third segment changed": (
        10,
        lambda t, arn, s, other: f"{arn}|1|{_flip_last_random_byte(s)}",
        INVALID,
    ),
    "earlier form, a stream ARN of another account": (
        10,
        lambda t, arn, s, other: _earlier(_other_account(arn)),
        INVALID,
    ),
    "earlier form, a stream ARN in another Region": (
        10,
        lambda t, arn, s, other: _earlier(_other_region(arn)),
        INVALID,
    ),
    "earlier form, a table ARN": (
        10,
        lambda t, arn, s, other: _earlier(arn.rsplit("/stream/", 1)[0]),
        INVALID,
    ),
    "earlier form, a stream ARN with DYNAMODB": (
        10,
        lambda t, arn, s, other: _earlier(arn.replace(":dynamodb:", ":DYNAMODB:", 1)),
        INVALID,
    ),
    "a stream ARN of another account and 1": (
        10,
        lambda t, arn, s, other: f"{_other_account(arn)}|1",
        DENIED,
    ),
    "a stream ARN of another account, a garbage third segment": (
        10,
        lambda t, arn, s, other: f"{_other_account(arn)}|1|garbage",
        DENIED,
    ),
    "a stream ARN of another account, four segments": (
        10,
        lambda t, arn, s, other: f"{_other_account(arn)}|1|{s}|x",
        DENIED,
    ),
    "padded with | to 2048 characters": (10, lambda t, arn, s, other: t.ljust(2048, "|"), READ),
    "padded with | to 2049 characters": (
        10,
        lambda t, arn, s, other: t.ljust(2049, "|"),
        ITERATOR_TOO_LONG,
    ),
    "one trailing |": (10, lambda t, arn, s, other: f"{t}|", READ),
    "two trailing |": (10, lambda t, arn, s, other: f"{t}||", READ),
    "three trailing |": (10, lambda t, arn, s, other: f"{t}|||", READ),
    "version 01": (10, lambda t, arn, s, other: f"{arn}|01|{s}", READ),
    "version 001": (10, lambda t, arn, s, other: f"{arn}|001|{s}", READ),
    "version +1": (10, lambda t, arn, s, other: f"{arn}|+1|{s}", READ),
    "A repeated 10000 times": (10, lambda t, arn, s, other: "A" * 10000, INVALID),
    "| repeated 2049 times": (10, lambda t, arn, s, other: "|" * 2049, INVALID),
    "x repeated 2049 times": (10, lambda t, arn, s, other: "x" * 2049, INVALID),
    "padded with A to 2049 characters": (10, lambda t, arn, s, other: t.ljust(2049, "A"), INVALID),
    "padded with x to 2049 characters": (10, lambda t, arn, s, other: t.ljust(2049, "x"), INVALID),
    "a garbage third segment, padded with | to 2049 characters": (
        10,
        lambda t, arn, s, other: f"{arn}|1|garbage".ljust(2049, "|"),
        INVALID,
    ),
    "a stream ARN of another account, a garbage third segment, padded to 2049 characters": (
        10,
        lambda t, arn, s, other: f"{_other_account(arn)}|1|garbage".ljust(2049, "|"),
        DENIED,
    ),
    "padded with | to 2049 characters, Limit 0": (
        0,
        lambda t, arn, s, other: t.ljust(2049, "|"),
        TWO_ERRORS,
    ),
    "a garbage third segment, Limit 0": (0, lambda t, arn, s, other: f"{arn}|1|garbage", INVALID),
    "a stream ARN of another account with the table name T": (
        10,
        lambda t, arn, s, other: f"{_table_named(_other_account(arn), 'T')}|1|garbage",
        INVALID,
    ),
    "a stream ARN of another account with the table name TT": (
        10,
        lambda t, arn, s, other: f"{_table_named(_other_account(arn), 'TT')}|1|garbage",
        INVALID,
    ),
    "a stream ARN of another account with the label x": (
        10,
        lambda t, arn, s, other: f"{_labelled(_other_account(arn), 'x')}|1|garbage",
        INVALID,
    ),
    "a stream ARN of another account with the table name Tab": (
        10,
        lambda t, arn, s, other: f"{_table_named(_other_account(arn), 'Tab')}|1|garbage",
        DENIED,
    ),
    "a stream ARN of another account with the table name Ta$b": (
        10,
        lambda t, arn, s, other: f"{_table_named(_other_account(arn), 'Ta$b')}|1|garbage",
        INVALID,
    ),
    "a stream ARN of another account with the table name Ta b": (
        10,
        lambda t, arn, s, other: f"{_table_named(_other_account(arn), 'Ta b')}|1|garbage",
        INVALID,
    ),
    "a stream ARN of another account with the table name Tab and an empty partition": (
        10,
        lambda t, arn, s, other: (
            f"{_table_named(_other_account(arn), 'Tab').replace('arn:aws:', 'arn::', 1)}|1|garbage"
        ),
        INVALID,
    ),
    "a stream ARN of another account with the table name Tab and an empty service": (
        10,
        lambda t, arn, s, other: (
            f"{_table_named(_other_account(arn), 'Tab').replace(':dynamodb:', '::', 1)}|1|garbage"
        ),
        INVALID,
    ),
    "a stream ARN with the table name Tab and an empty account": (
        10,
        lambda t, arn, s, other: (
            f"{_table_named(_other_account(arn), 'Tab').replace(f':{OTHER_ACCOUNT}:', '::', 1)}"
            "|1|garbage"
        ),
        INVALID,
    ),
    "a stream ARN of another account and a table that does not exist": (
        10,
        lambda t, arn, s, other: f"{_no_table(_other_account(arn))}|1|garbage",
        DENIED,
    ),
    "a stream ARN of another account and a label the table never had": (
        10,
        lambda t, arn, s, other: f"{_other_label(_other_account(arn))}|1|garbage",
        DENIED,
    ),
}


@pytest.mark.parametrize("row", EDITED)
def test_an_edited_iterator_gets_the_measured_answer(streams_client, shard, long_name_records, row):
    arn, sid = shard
    t = streams_client.get_shard_iterator(
        StreamArn=arn, ShardId=sid, ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    limit, edit, answer = EDITED[row]
    edited = edit(t, arn, t.rsplit("|", 1)[-1], long_name_records[0])
    if answer is READ:
        assert isinstance(
            streams_client.get_records(ShardIterator=edited, Limit=limit)["Records"], list
        )
        return
    with pytest.raises(ClientError) as e:
        streams_client.get_records(ShardIterator=edited, Limit=limit)
    error = e.value.response["Error"]
    assert (error["Code"], error["Message"]) == answer
    assert e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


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
