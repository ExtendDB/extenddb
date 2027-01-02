# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""DynamoDB Streams: how many records one GetRecords page holds.

Every page split here was measured on the service (us-east-1, 2026-12-16,
each row in two runs or more). A page ends with the record that brings it to
about 512 KiB. An INSERT record counts the size of its item plus about 436
bytes (a KEYS_ONLY or OLD_IMAGE record like a NEW_IMAGE one). Six REMOVE records of
200,013-byte items share one page. The service sometimes ends a page sooner,
so the rows that read with a small `Limit` assert only what holds wherever
a page ends: no page holds more than `Limit` records, and every record
arrives once, in order. Each row writes its items on one partition key, so
the records land on one shard. It reads them from a LATEST iterator taken
before the writes. The REMOVE row then sends DeleteItem for the items and
reads the REMOVE records from after the INSERT records. The empty pages the
service sends between records are not counted.

Dual-target: with EXTENDDB_TEST_ENDPOINT set, both clients use that endpoint;
without it, the streams client goes to the service's Streams endpoint of the
region.
"""

from __future__ import annotations

import os
import time
from contextlib import ExitStack

import boto3
import pytest
from botocore.config import Config
from conftest import _is_real_dynamodb, _poll_interval, scoped_table

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")

# (row, stream view type, whether the items are then deleted, records, length
#  of each item's string pad, Limit, the records of each page that holds any,
#  or None where only the Limit and the order are asserted)
ROWS = [
    ("five-389k", "NEW_IMAGE", False, 5, 389_120, 1000, [2, 2, 1]),
    ("five-389k-keys", "KEYS_ONLY", False, 5, 389_120, 1000, [2, 2, 1]),
    ("five-389k-old", "OLD_IMAGE", False, 5, 389_120, 1000, [2, 2, 1]),
    ("three-300k", "NEW_IMAGE", False, 3, 300_000, 1000, [2, 1]),
    ("three-260k", "NEW_IMAGE", False, 3, 259_987, 1000, [3]),
    ("hundred-10k", "NEW_IMAGE", False, 100, 9_987, 1000, [51, 49]),
    # The REMOVE records of six 200,013-byte items (17-character sort keys).
    ("six-200k-remove", "KEYS_ONLY", True, 6, 199_988, 1000, [6]),
    ("three-260k-limit-2", "NEW_IMAGE", False, 3, 259_987, 2, None),
    ("twelve-small-limit-1", "NEW_IMAGE", False, 12, 100, 1, None),
    ("twelve-small-limit-5", "NEW_IMAGE", False, 12, 100, 5, None),
]


def _client(service: str, endpoint_url: str | None):
    kwargs: dict = dict(
        service_name=service,
        region_name=REGION,
        config=Config(retries={"total_max_attempts": 1}),
    )
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module")
def streams_client(endpoint_url: str):
    return _client("dynamodbstreams", endpoint_url)


def _enabled(streams_client, arn: str) -> str:
    """The stream ARN, once the stream is ENABLED and lists its shards."""
    deadline = time.monotonic() + 60
    while True:
        desc = streams_client.describe_stream(StreamArn=arn)["StreamDescription"]
        if desc["StreamStatus"] == "ENABLED" and desc["Shards"]:
            return arn
        assert time.monotonic() < deadline, f"stream {arn} is not ENABLED"
        time.sleep(_poll_interval())


@pytest.fixture(scope="module")
def stream_tables(dynamodb_client, streams_client):
    """One table per view type: {view type: (table name, stream ARN)}."""
    with ExitStack() as stack:
        names = {
            view: stack.enter_context(
                scoped_table(
                    dynamodb_client,
                    attribute_definitions=[
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "sk", "AttributeType": "S"},
                    ],
                    key_schema=[
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "sk", "KeyType": "RANGE"},
                    ],
                    StreamSpecification={"StreamEnabled": True, "StreamViewType": view},
                )
            )
            for view in ("NEW_IMAGE", "KEYS_ONLY", "OLD_IMAGE")
        }
        yield {
            view: (
                name,
                _enabled(
                    streams_client,
                    dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"],
                ),
            )
            for view, name in names.items()
        }


def _latest(streams_client, arn: str) -> dict[str, str]:
    """A LATEST iterator for each open shard of the stream."""
    shards = streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
    return {
        s["ShardId"]: streams_client.get_shard_iterator(
            StreamArn=arn, ShardId=s["ShardId"], ShardIteratorType="LATEST"
        )["ShardIterator"]
        for s in shards
        if "EndingSequenceNumber" not in s["SequenceNumberRange"]
    }


def _keys(page: dict) -> list[str]:
    return [r["dynamodb"]["Keys"]["sk"]["S"] for r in page["Records"]]


def _holds(streams_client, iterator: str, want: set[str]) -> bool:
    """Whether the first pages of the iterator's shard hold any of `want`."""
    for _ in range(3):
        page = streams_client.get_records(ShardIterator=iterator)
        if want.intersection(_keys(page)):
            return True
        iterator = page.get("NextShardIterator")
        if not iterator:
            return False
    return False


def _pages(
    streams_client, iterator: str, want: set[str], limit: int
) -> tuple[list[list[str]], str | None]:
    """The sort keys of each page that holds any, until all of `want` arrived,
    and the iterator after the last page read."""
    pages: list[list[str]] = []
    for _ in range(1000):
        page = streams_client.get_records(ShardIterator=iterator, Limit=limit)
        if _keys(page):
            pages.append(_keys(page))
        iterator = page.get("NextShardIterator")
        if want <= {k for p in pages for k in p} or not iterator:
            break
        if not page["Records"]:
            time.sleep(_poll_interval())
    return pages, iterator


def _read(
    streams_client, starts: dict[str, str], want: set[str], limit: int
) -> tuple[list[list[str]], dict[str, str | None]]:
    """The pages of the shard that holds `want`, read once they all arrived,
    and {that shard: the iterator after them}."""
    deadline = time.monotonic() + 60
    while True:
        for shard, iterator in starts.items():
            if not _holds(streams_client, iterator, want):
                continue
            pages, _ = _pages(streams_client, iterator, want, limit)
            if want <= {k for p in pages for k in p}:
                # Read again: the first read may have run while records arrived.
                pages, after = _pages(streams_client, iterator, want, limit)
                return pages, {shard: after}
        assert time.monotonic() < deadline, f"records {sorted(want)[:3]}... did not arrive"
        time.sleep(_poll_interval())


@pytest.mark.parametrize("row,view,remove,count,pad,limit,sizes", ROWS, ids=[r[0] for r in ROWS])
def test_a_page_ends_with_the_record_that_brings_it_to_512_kib(
    dynamodb_client, streams_client, stream_tables, row, view, remove, count, pad, limit, sizes
):
    name, arn = stream_tables[view]
    # About 500 write units a second on one partition key of the service.
    pause = pad / 500_000 if _is_real_dynamodb() else 0
    keys = [f"{row}-{i}" for i in range(count)]
    starts = _latest(streams_client, arn)
    for key in keys:
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "p"}, "sk": {"S": key}, "pad": {"S": "p" * pad}}
        )
        time.sleep(pause)
    pages, after = _read(streams_client, starts, set(keys), limit)
    if remove:
        for key in keys:
            dynamodb_client.delete_item(TableName=name, Key={"pk": {"S": "p"}, "sk": {"S": key}})
            time.sleep(pause)
        pages, _ = _read(streams_client, after, set(keys), limit)
    assert max(len(p) for p in pages) <= limit, pages
    assert [k for p in pages for k in p if k in set(keys)] == keys
    if sizes is not None:
        assert [len(p) for p in pages] == sizes
