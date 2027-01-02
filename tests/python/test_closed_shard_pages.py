# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetRecords pages of a closed shard.

Measured on Amazon DynamoDB Streams on 2026-12-24 (us-east-1, two samples,
table with a KEYS_ONLY stream and 12 items, stream disabled): a page that
holds Limit records carries NextShardIterator, a TRIM_HORIZON read with Limit
100 or 1000 returns every record of the shard in one page with no
NextShardIterator, and an iterator past the shard's last record gets an empty
page with no NextShardIterator at those Limits. At a smaller Limit the service
may also keep the member on empty pages and on short pages with records, by no
rule of Limit alone, so no test pins those pages; a chain at such a Limit
still reads every record of the shard. MongoDB and Cassandra keep
the member on every page of a closed shard, so the file skips there.
"""

from __future__ import annotations

import os
import time

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_BACKEND", "").strip() in ("mongodb", "cassandra"),
    reason="MongoDB and Cassandra keep NextShardIterator on a closed shard",
)


def _chain(streams, arn: str, shard: str, limit: int) -> list[dict]:
    it = streams.get_shard_iterator(
        StreamArn=arn, ShardId=shard, ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    pages = []
    for _ in range(80):
        page = streams.get_records(ShardIterator=it, Limit=limit)
        pages.append(page)
        it = page.get("NextShardIterator")
        if not it:
            return pages
    raise AssertionError("the chain of a closed shard did not end")


def _stream_table(table_factory, dynamodb_client, items: int) -> tuple[str, str]:
    name = table_factory(
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}
    )
    arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
    for start in range(0, items, 25):
        dynamodb_client.batch_write_item(
            RequestItems={
                name: [
                    {"PutRequest": {"Item": {"pk": {"S": f"k{i}"}}}}
                    for i in range(start, min(start + 25, items))
                ]
            }
        )
    return name, arn


def _close(dynamodb_client, streams, name: str, arn: str) -> dict:
    dynamodb_client.update_table(
        TableName=name, StreamSpecification={"StreamEnabled": False}
    )
    deadline = time.monotonic() + 120
    while True:
        desc = streams.describe_stream(StreamArn=arn)["StreamDescription"]
        if desc["StreamStatus"] == "DISABLED" or time.monotonic() > deadline:
            break
        time.sleep(2)
    assert desc["StreamStatus"] == "DISABLED"
    return desc


def _small_chain(streams, arn: str, shard: str, limit: int, held: int) -> int:
    """Records read at a Limit below 100, following the chain until it ends.

    The service may start such a chain with empty pages, and ExtendDB keeps
    NextShardIterator on every page, so the read also stops once it holds
    every record of the shard or after 80 pages.
    """
    it = streams.get_shard_iterator(
        StreamArn=arn, ShardId=shard, ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    got = 0
    for _ in range(80):
        page = streams.get_records(ShardIterator=it, Limit=limit)
        got += len(page["Records"])
        if len(page["Records"]) == limit:
            assert "NextShardIterator" in page, (shard, limit, page)
        it = page.get("NextShardIterator")
        if not it or got >= held:
            break
    return got


def _check_closed_stream(streams, arn: str, desc: dict, total: int, limits) -> int:
    """Read every shard at Limit 1000 and 100, and at each of `limits` below 100."""
    seen = 0
    biggest = 0
    for shard in desc["Shards"]:
        sid = shard["ShardId"]
        every = _chain(streams, arn, sid, 1000)
        assert len(every) == 1 and "NextShardIterator" not in every[0], (sid, every)
        held = len(every[0]["Records"])
        biggest = max(biggest, held)
        hundred = _chain(streams, arn, sid, 100)
        assert len(hundred) == 1 and len(hundred[0]["Records"]) == held, (sid, hundred)
        for limit in limits:
            assert _small_chain(streams, arn, sid, limit, held) == held, (sid, limit)
        seen += held
    assert seen == total
    return biggest


def test_a_small_limit_reads_every_record_and_a_large_limit_ends_the_shard(
    table_factory, dynamodb_client, raw_streams_client
):
    name, arn = _stream_table(table_factory, dynamodb_client, 6)
    desc = _close(dynamodb_client, raw_streams_client, name, arn)
    _check_closed_stream(raw_streams_client, arn, desc, 6, (1, 3, 4))


def test_a_closed_shard_of_more_than_one_storage_batch_ends_its_chain(
    table_factory, dynamodb_client, raw_streams_client
):
    """A shard of 17 or more records, which ExtendDB reads in batches of 16, 32."""
    name, arn = _stream_table(table_factory, dynamodb_client, 150)
    desc = _close(dynamodb_client, raw_streams_client, name, arn)
    biggest = _check_closed_stream(raw_streams_client, arn, desc, 150, (50,))
    assert biggest > 16, "no shard held more than 16 records"


def test_an_open_shard_keeps_its_iterator_on_every_page(
    table_factory, dynamodb_client, raw_streams_client
):
    """Measured 2026-12-24: every page of an open shard has NextShardIterator."""
    streams = raw_streams_client
    name, arn = _stream_table(table_factory, dynamodb_client, 6)
    desc = streams.describe_stream(StreamArn=arn)["StreamDescription"]
    for shard in desc["Shards"]:
        it = streams.get_shard_iterator(
            StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        for limit in (1000, 1000, 2):
            page = streams.get_records(ShardIterator=it, Limit=limit)
            assert "NextShardIterator" in page, (shard["ShardId"], limit, page)
            it = page["NextShardIterator"]
