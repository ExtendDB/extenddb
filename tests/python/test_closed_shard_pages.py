# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetRecords pages of a closed shard read with a small Limit.

Measured on Amazon DynamoDB Streams on 2026-12-24 (us-east-1, two samples,
table with a KEYS_ONLY stream and 12 items, stream disabled): a page that
holds Limit records carries NextShardIterator, a TRIM_HORIZON read with Limit
1000 returns every record of the shard in one page with no NextShardIterator,
and an iterator past the shard's last record gets an empty page with no
NextShardIterator. The service also keeps the member on a short page inside
the shard (it reads in time windows); ExtendDB drops it on the page that
reaches the end, so no test pins a short page with records.
"""

from __future__ import annotations

import time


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


def test_a_full_page_keeps_its_iterator_and_the_chain_ends_empty(
    table_factory, dynamodb_client, raw_streams_client
):
    streams = raw_streams_client
    name = table_factory(
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}
    )
    arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
    for i in range(6):
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": f"k{i}"}})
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
    total = 0
    for shard in desc["Shards"]:
        sid = shard["ShardId"]
        every = _chain(streams, arn, sid, 1000)
        assert len(every) == 1 and "NextShardIterator" not in every[0], (sid, every)
        held = len(every[0]["Records"])
        pages = _chain(streams, arn, sid, 1)
        assert sum(len(p["Records"]) for p in pages) == held, (sid, pages)
        assert not pages[-1]["Records"], (sid, pages[-1])
        for p in pages[:-1]:
            if len(p["Records"]) == 1:
                assert "NextShardIterator" in p, (sid, p)
        total += held
    assert total == 6
