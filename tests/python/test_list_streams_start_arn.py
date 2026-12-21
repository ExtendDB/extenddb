# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`ListStreams` with an `ExclusiveStartStreamArn` that is not a stream ARN.

Measured on Amazon DynamoDB in us-east-1 with SDK parameter validation off,
each row twice. The records: #1333, #1334 and #1335 (2026-11-21) for `xyz`
with `Limit` 0, the 35 character shapes with a blank or U+0000 table segment,
and the 1025 character values (the padded stream and table ARNs and 1025
`x`); #1888 (2026-11-20) for 1024 characters (a stream ARN padded with `0`);
2026-12-12 for the rows that no issue has: 36 characters with `Limit` 0, 35
characters with a blank table segment beside `TableName`, `x` times 1024, the
`é` rows, 1025 characters with `Limit` 0 in either member order, 3000
characters, the three shapes over 1024 characters (spaces or U+0000 in the
table segment, U+0000 in the label), and `x` then 18 U+1F600, 19 U+1F600,
1023 `x` then U+1F600 and 513 U+1F600; 2026-12-13 for 18 and 512 U+1F600,
and for the 35 character value with U+0000 as the label, alone and beside
`Limit` 0; 2026-12-16 for 18 U+1F600 beside `Limit` 0.

A value of 37 to 1024 characters that is not a stream ARN is `Invalid
StreamArn`, 1024 included; under 37 characters it gets the model's length
sentence whatever its shape, including a table segment that fails the
pattern or carries U+0000; over 1024 characters it gets the maximum length
sentence, for any shape. Characters are counted, not bytes and not UTF-16
code units: 19 U+1F600 (38 code units) gets the minimum length sentence, and
513 U+1F600 (1026 code units) gets `Invalid StreamArn`. `Limit` 0 beside a
start ARN under 37 or over 1024 characters is answered with both sentences,
`limit` first, under `2 validation errors detected`; beside a table ARN it
is answered alone. U+0000 inside a stream ARN of 37 to 1024 characters
(table segment or label) is in test_nul_arn_shapes.py.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, list_streams, unique_name, wait_for_active, wait_for_deleted

NUL = "\u0000"
EMOJI = "\U0001F600"
INVALID_STREAM_ARN = "Invalid StreamArn"
LENGTH_37 = (
    "1 validation error detected: Value at 'exclusiveStartStreamArn' failed to satisfy "
    "constraint: Member must have length greater than or equal to 37"
)
LENGTH_1024 = (
    "1 validation error detected: Value at 'exclusiveStartStreamArn' failed to satisfy "
    "constraint: Member must have length less than or equal to 1024"
)
LIMIT_1_AND_LENGTH_37 = (
    "2 validation errors detected: Value at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1; Value at 'exclusiveStartStreamArn' "
    "failed to satisfy constraint: Member must have length greater than or equal to 37"
)
LIMIT_1_AND_LENGTH_1024 = (
    "2 validation errors detected: Value at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1; Value at 'exclusiveStartStreamArn' "
    "failed to satisfy constraint: Member must have length less than or equal to 1024"
)
LIMIT_1 = (
    "1 validation error detected: Value at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)


@pytest.fixture(scope="module")
def own(raw_client):
    """A table with a stream, and the ARNs built from it: `table`, `stream`,
    the ARN `prefix` up to `table/`, the stream `label`, the table `name` and
    its `region` and `account`, and `stream_1025` and `table_1025`, the stream
    and table ARNs padded with `x` to 1025 characters."""
    name = unique_name("lsarn")
    raw_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
    )
    wait_for_active(raw_client, name)
    table = raw_client.describe_table(TableName=name)["Table"]
    arn = table["TableArn"]
    stream = table["LatestStreamArn"]
    _, _, _, region, account, _ = arn.split(":", 5)
    yield {
        "name": name,
        "table": arn,
        "stream": stream,
        "label": table["LatestStreamLabel"],
        "stream_1025": stream + "x" * (1025 - len(stream)),
        "table_1025": arn + "x" * (1025 - len(arn)),
        "prefix": arn[: arn.index("table/") + len("table/")],
        "region": region,
        "account": account,
    }
    try:
        raw_client.delete_table(TableName=name)
        wait_for_deleted(raw_client, name)
    except Exception:
        pass


# (row, start ARN as a format string over the `own` fixture, other members, sentence)
REFUSED = [
    ("table arn", "{table}", {}, INVALID_STREAM_ARN),
    ("table arn, missing table", "{prefix}lsarn-missing", {}, INVALID_STREAM_ARN),
    ("table arn with nul", "{prefix}lsarn" + NUL + "name", {}, INVALID_STREAM_ARN),
    ("table arn with nul, missing table", "{prefix}lsarn-missing" + NUL + "x", {}, INVALID_STREAM_ARN),
    ("table arn with TableName", "{table}", {"TableName": "{name}"}, INVALID_STREAM_ARN),
    ("index arn", "{table}/index/gsi1", {}, INVALID_STREAM_ARN),
    ("backup arn", "{table}/backup/01700000000000-abcdef12", {}, INVALID_STREAM_ARN),
    ("stream arn with a trailing slash", "{stream}/", {}, INVALID_STREAM_ARN),
    ("37 characters, not an arn", "x" * 37, {}, INVALID_STREAM_ARN),
    ("40 characters, not an arn", "x" * 40, {}, INVALID_STREAM_ARN),
    ("arn of four fields", "arn:aws:dynamodb:us-east-1:" + "x" * 13, {}, INVALID_STREAM_ARN),
    ("36 characters, not an arn", "x" * 36, {}, LENGTH_37),
    ("xyz", "xyz", {}, LENGTH_37),
    ("x nul y", "x" + NUL + "y", {}, LENGTH_37),
    ("table arn with Limit 0", "{table}", {"Limit": 0}, LIMIT_1),
    ("xyz with Limit 0", "xyz", {"Limit": 0}, LIMIT_1_AND_LENGTH_37),
    ("36 characters with Limit 0", "x" * 36, {"Limit": 0}, LIMIT_1_AND_LENGTH_37),
    ("35 characters, blank table segment", "arn:aws:dynamodb:::table/ /stream/x", {}, LENGTH_37),
    ("35 characters, nul table segment", "arn:aws:dynamodb:::table/" + NUL + "/stream/x", {}, LENGTH_37),
    ("35 characters, stream label is a nul", "arn:aws:dynamodb:::table/t/stream/" + NUL, {}, LENGTH_37),
    ("35 characters, stream label is a nul, with Limit 0", "arn:aws:dynamodb:::table/t/stream/" + NUL, {"Limit": 0}, LIMIT_1_AND_LENGTH_37),
    ("35 characters, blank table segment, with TableName", "arn:aws:dynamodb:::table/ /stream/x", {"TableName": "{name}"}, LENGTH_37),
    ("1024 characters, not an arn", "x" * 1024, {}, INVALID_STREAM_ARN),
    ("36 multibyte characters", "\u00e9" * 36, {}, LENGTH_37),
    ("1024 multibyte characters", "\u00e9" * 1024, {}, INVALID_STREAM_ARN),
    ("1025 multibyte characters", "\u00e9" * 1025, {}, LENGTH_1024),
    ("x then 18 emoji", "x" + EMOJI * 18, {}, LENGTH_37),
    ("18 emoji", EMOJI * 18, {}, LENGTH_37),
    ("19 emoji", EMOJI * 19, {}, LENGTH_37),
    ("512 emoji", EMOJI * 512, {}, INVALID_STREAM_ARN),
    ("1023 x then an emoji", "x" * 1023 + EMOJI, {}, INVALID_STREAM_ARN),
    ("513 emoji", EMOJI * 513, {}, INVALID_STREAM_ARN),
    ("18 emoji with Limit 0", EMOJI * 18, {"Limit": 0}, LIMIT_1_AND_LENGTH_37),
    ("x then 18 emoji with Limit 0", "x" + EMOJI * 18, {"Limit": 0}, LIMIT_1_AND_LENGTH_37),
    ("19 emoji with Limit 0", EMOJI * 19, {"Limit": 0}, LIMIT_1_AND_LENGTH_37),
    ("1023 x then an emoji with Limit 0", "x" * 1023 + EMOJI, {"Limit": 0}, LIMIT_1),
    ("513 emoji with Limit 0", EMOJI * 513, {"Limit": 0}, LIMIT_1),
    ("1025 characters with Limit 0", "x" * 1025, {"Limit": 0}, LIMIT_1_AND_LENGTH_1024),
    ("1025 characters, not an arn", "x" * 1025, {}, LENGTH_1024),
    ("stream arn of the caller's account padded to 1025 characters", "{stream_1025}", {}, LENGTH_1024),
    ("table arn of the caller's account padded to 1025 characters", "{table_1025}", {}, LENGTH_1024),
    ("3000 characters, not an arn", "x" * 3000, {}, LENGTH_1024),
    ("over 1024 characters, spaces in the table segment", "{prefix}" + " " * 1000 + "/stream/{label}", {}, LENGTH_1024),
    ("over 1024 characters, nul in the label", "{stream}" + NUL + "x" * 1000, {}, LENGTH_1024),
    ("over 1024 characters, nul in the table segment", "{prefix}a" + NUL + "b" + "x" * 1000 + "/stream/{label}", {}, LENGTH_1024),
]

ACCEPTED = [
    ("own stream arn", "{stream}"),
    ("label the table never had", "{table}/stream/2020-01-01T00:00:00.000"),
    ("table the account never had", "{prefix}lsarn-missing/stream/{label}"),
    ("another region", "arn:aws:dynamodb:us-west-2:{account}:table/{name}/stream/{label}"),
    ("another account", "arn:aws:dynamodb:{region}:123456789012:table/{name}/stream/{label}"),
    ("another partition", "arn:aws-cn:dynamodb:{region}:{account}:table/{name}/stream/{label}"),
    ("another service", "arn:aws:s3:{region}:{account}:table/{name}/stream/{label}"),
    ("empty region", "arn:aws:dynamodb::{account}:table/{name}/stream/{label}"),
    ("empty account", "arn:aws:dynamodb:{region}::table/{name}/stream/{label}"),
]


@pytest.mark.parametrize(("row", "start", "extra", "sentence"), REFUSED, ids=[r[0] for r in REFUSED])
def test_a_start_arn_that_is_not_a_stream_arn_is_refused(raw_streams_client, own, row, start, extra, sentence):
    params = {k: v.format(**own) if isinstance(v, str) else v for k, v in extra.items()}
    with pytest.raises(ClientError) as exc:
        list_streams(raw_streams_client, ExclusiveStartStreamArn=start.format(**own), **params)
    assert_validation(exc.value, sentence)


@pytest.mark.parametrize(("row", "start"), ACCEPTED, ids=[r[0] for r in ACCEPTED])
def test_a_stream_arn_of_any_scope_is_accepted(raw_streams_client, own, row, start):
    resp = list_streams(raw_streams_client, ExclusiveStartStreamArn=start.format(**own))
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == 200, resp
    assert "Streams" in resp, resp
