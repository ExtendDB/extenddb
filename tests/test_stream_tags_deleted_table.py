# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Tag calls on a deleted table's stream ARN.

Measured on the service 2026-12-04 (us-east-1): once DescribeTable answers
ResourceNotFoundException, ListTagsOfResource on the table's stream ARN
answers 200 with the stream's tags, for a stream tagged before the delete,
one never tagged and one disabled before the delete. TagResource and
UntagResource on that ARN change the tags. The table ARN, a made-up label
and a real label under a table name that never existed answer
ResourceNotFoundException. After the name is used again, the old stream ARN
and the new table and stream keep their own tags.

On the service a tag write shows in ListTagsOfResource 1 to 2.5 s after it
returns, and a second write to the same table within seconds answers
LimitExceededException "Table tags are being updated". The helpers below
poll each List and retry that refusal.

Runs against ExtendDB and the service.
"""

from __future__ import annotations

import time
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _poll_interval, wait_for_active, wait_for_deleted

_TAG_DEADLINE = 60.0


def _create(client, name: str) -> tuple[str, str]:
    client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    wait_for_active(client, name)
    table = client.describe_table(TableName=name)["Table"]
    return table["TableArn"], table["LatestStreamArn"]


def _delete(client, name: str) -> None:
    deadline = time.monotonic() + 120
    while True:
        try:
            client.delete_table(TableName=name)
            break
        except client.exceptions.ResourceNotFoundException:
            return
        except client.exceptions.ResourceInUseException:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)
    wait_for_deleted(client, name)


def _tags(client, arn: str) -> dict[str, str]:
    return {t["Key"]: t["Value"] for t in client.list_tags_of_resource(ResourceArn=arn)["Tags"]}


def _expect_tags(client, arn: str, expected: dict[str, str]) -> None:
    deadline = time.monotonic() + _TAG_DEADLINE
    while (got := _tags(client, arn)) != expected and time.monotonic() < deadline:
        time.sleep(_poll_interval())
    assert got == expected, arn


def _write(call, **kwargs) -> None:
    delay = 1.0
    deadline = time.monotonic() + _TAG_DEADLINE
    while True:
        try:
            call(**kwargs)
            return
        except ClientError as e:
            error = e.response["Error"]
            busy = error["Code"] == "LimitExceededException" and (
                "Table tags are being updated" in error.get("Message", "")
            )
            if not busy or time.monotonic() > deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 8.0)


def _tag(client, arn: str, tags: dict[str, str]) -> None:
    _write(
        client.tag_resource,
        ResourceArn=arn,
        Tags=[{"Key": k, "Value": v} for k, v in tags.items()],
    )


def _untag(client, arn: str, keys: list[str]) -> None:
    _write(client.untag_resource, ResourceArn=arn, TagKeys=keys)


def _not_found(call, **kwargs) -> None:
    with pytest.raises(ClientError) as exc:
        call(**kwargs)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_deleted_table_stream_keeps_its_tags(dynamodb_client):
    client = dynamodb_client
    name = f"stream-tags-{uuid.uuid4().hex[:8]}"
    try:
        table_arn, arn = _create(client, name)
        _tag(client, arn, {"sk": "1", "sk2": "2"})
        _expect_tags(client, arn, {"sk": "1", "sk2": "2"})
        _delete(client, name)

        _expect_tags(client, arn, {"sk": "1", "sk2": "2"})
        _tag(client, arn, {"sk": "9", "sk3": "3"})
        _expect_tags(client, arn, {"sk": "9", "sk2": "2", "sk3": "3"})
        _untag(client, arn, ["sk"])
        _expect_tags(client, arn, {"sk2": "2", "sk3": "3"})
        _untag(client, arn, ["sk2", "sk3"])
        _expect_tags(client, arn, {})

        _not_found(client.list_tags_of_resource, ResourceArn=table_arn)
        _not_found(client.tag_resource, ResourceArn=table_arn, Tags=[{"Key": "tk", "Value": "1"}])
        made_up = arn.rsplit("/", 1)[0] + "/2020-01-01T00:00:00.000"
        _not_found(client.list_tags_of_resource, ResourceArn=made_up)
        _not_found(client.tag_resource, ResourceArn=made_up, Tags=[{"Key": "k", "Value": "v"}])
        _not_found(client.untag_resource, ResourceArn=made_up, TagKeys=["k"])
        other = arn.replace(f"table/{name}/", f"table/{name}-never/")
        _not_found(client.list_tags_of_resource, ResourceArn=other)
    finally:
        _delete(client, name)


@pytest.mark.parametrize("disable_first", [False, True], ids=["untagged", "disabled"])
def test_deleted_table_stream_tags_start_empty_or_kept(dynamodb_client, disable_first):
    client = dynamodb_client
    name = f"stream-tags-{uuid.uuid4().hex[:8]}"
    try:
        _, arn = _create(client, name)
        if disable_first:
            _tag(client, arn, {"dk": "1"})
            _expect_tags(client, arn, {"dk": "1"})
            client.update_table(TableName=name, StreamSpecification={"StreamEnabled": False})
            wait_for_active(client, name)
        _delete(client, name)

        if disable_first:
            _expect_tags(client, arn, {"dk": "1"})
        else:
            assert _tags(client, arn) == {}
            _tag(client, arn, {"uk": "1"})
            _expect_tags(client, arn, {"uk": "1"})
    finally:
        _delete(client, name)


def test_deleted_table_stream_tags_after_the_name_is_reused(dynamodb_client):
    client = dynamodb_client
    name = f"stream-tags-{uuid.uuid4().hex[:8]}"
    try:
        _, old = _create(client, name)
        _tag(client, old, {"sk": "1"})
        _expect_tags(client, old, {"sk": "1"})
        _delete(client, name)
        table_arn, new = _create(client, name)
        assert new != old

        _expect_tags(client, old, {"sk": "1"})
        _tag(client, table_arn, {"tk": "1"})
        _expect_tags(client, table_arn, {"tk": "1"})
        _tag(client, new, {"nk": "1"})
        _expect_tags(client, new, {"nk": "1"})
        _tag(client, old, {"sk": "9", "sk2": "2"})
        _expect_tags(client, old, {"sk": "9", "sk2": "2"})
        _untag(client, old, ["sk2"])
        _expect_tags(client, old, {"sk": "9"})

        assert _tags(client, table_arn) == {"tk": "1"}
        assert _tags(client, new) == {"nk": "1"}
    finally:
        _delete(client, name)
