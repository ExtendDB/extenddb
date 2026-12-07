# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Tag calls on a deleted table's stream ARN.

Measured on the service 2026-12-04 (us-east-1): once DescribeTable answers
ResourceNotFoundException, ListTagsOfResource on the table's stream ARN
answers 200 with the stream's tags, for a stream tagged before the delete,
one never tagged and one disabled before the delete. TagResource and
UntagResource on that ARN change the tags. The table ARN, a made-up label
and a real label under a table name that never existed answer
ResourceNotFoundException.

Runs against ExtendDB and the service.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active, wait_for_deleted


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
    try:
        client.delete_table(TableName=name)
    except client.exceptions.ResourceNotFoundException:
        return
    wait_for_deleted(client, name)


def _keys(client, arn: str) -> list[str]:
    return sorted(t["Key"] for t in client.list_tags_of_resource(ResourceArn=arn)["Tags"])


def _not_found(call, **kwargs) -> None:
    with pytest.raises(ClientError) as exc:
        call(**kwargs)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_deleted_table_stream_keeps_its_tags(dynamodb_client):
    name = f"stream-tags-{uuid.uuid4().hex[:8]}"
    try:
        table_arn, arn = _create(dynamodb_client, name)
        dynamodb_client.tag_resource(
            ResourceArn=arn, Tags=[{"Key": "sk", "Value": "1"}, {"Key": "sk2", "Value": "2"}]
        )
        _delete(dynamodb_client, name)

        assert _keys(dynamodb_client, arn) == ["sk", "sk2"]
        dynamodb_client.tag_resource(ResourceArn=arn, Tags=[{"Key": "sk3", "Value": "3"}])
        assert _keys(dynamodb_client, arn) == ["sk", "sk2", "sk3"]
        dynamodb_client.untag_resource(ResourceArn=arn, TagKeys=["sk"])
        assert _keys(dynamodb_client, arn) == ["sk2", "sk3"]
        dynamodb_client.untag_resource(ResourceArn=arn, TagKeys=["sk2", "sk3"])
        assert _keys(dynamodb_client, arn) == []

        _not_found(dynamodb_client.list_tags_of_resource, ResourceArn=table_arn)
        _not_found(
            dynamodb_client.tag_resource,
            ResourceArn=table_arn,
            Tags=[{"Key": "tk", "Value": "1"}],
        )
        made_up = arn.rsplit("/", 1)[0] + "/2020-01-01T00:00:00.000"
        _not_found(dynamodb_client.list_tags_of_resource, ResourceArn=made_up)
        _not_found(
            dynamodb_client.tag_resource, ResourceArn=made_up, Tags=[{"Key": "k", "Value": "v"}]
        )
        _not_found(dynamodb_client.untag_resource, ResourceArn=made_up, TagKeys=["k"])
        other = arn.replace(f"table/{name}/", f"table/{name}-never/")
        _not_found(dynamodb_client.list_tags_of_resource, ResourceArn=other)
    finally:
        _delete(dynamodb_client, name)


@pytest.mark.parametrize("disable_first", [False, True], ids=["untagged", "disabled"])
def test_deleted_table_stream_tags_start_empty_or_kept(dynamodb_client, disable_first):
    name = f"stream-tags-{uuid.uuid4().hex[:8]}"
    try:
        _, arn = _create(dynamodb_client, name)
        if disable_first:
            dynamodb_client.tag_resource(ResourceArn=arn, Tags=[{"Key": "dk", "Value": "1"}])
            dynamodb_client.update_table(
                TableName=name, StreamSpecification={"StreamEnabled": False}
            )
            wait_for_active(dynamodb_client, name)
        _delete(dynamodb_client, name)

        if disable_first:
            assert _keys(dynamodb_client, arn) == ["dk"]
        else:
            assert _keys(dynamodb_client, arn) == []
            dynamodb_client.tag_resource(ResourceArn=arn, Tags=[{"Key": "uk", "Value": "1"}])
            assert _keys(dynamodb_client, arn) == ["uk"]
    finally:
        _delete(dynamodb_client, name)


def test_deleted_table_stream_tags_after_the_name_is_reused(dynamodb_client):
    name = f"stream-tags-{uuid.uuid4().hex[:8]}"
    try:
        _, arn = _create(dynamodb_client, name)
        dynamodb_client.tag_resource(ResourceArn=arn, Tags=[{"Key": "sk", "Value": "1"}])
        _delete(dynamodb_client, name)
        dynamodb_client.create_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(dynamodb_client, name)

        assert _keys(dynamodb_client, arn) == ["sk"]
    finally:
        _delete(dynamodb_client, name)
