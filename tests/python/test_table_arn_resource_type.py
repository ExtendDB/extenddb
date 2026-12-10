# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A `TableName` ARN whose resource type is not `table`.

The texts were measured against the service in us-east-1 on 13, 14, 20 and 21
November 2026 and on 10 December 2026, each request sent twice. The control-plane
operations answer `Invalid resource type in '<arn>'`. The item operations and
transaction members answer `Invalid resource type` in the `tableName` frame.
A `global-table/` ARN has no region: DescribeTable answers `Invalid AWS region
in '<arn>'` and GetItem the `Valid ARN format is ...` frame.
"""

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, unique_name, wait_for_active, wait_for_deleted

FRAME = (
    "Valid ARN format is "
    "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
    "where Resource name must have length less than or equal to 255, "
    "Resource name must have length greater than or equal to 3, "
    "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
)


@pytest.fixture()
def parts(raw_client):
    name = unique_name("rtype")
    raw_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
    )
    wait_for_active(raw_client, name)
    arn = raw_client.describe_table(TableName=name)["Table"]["TableArn"]
    _, partition, service, region, account, _ = arn.split(":", 5)
    yield {"name": name, "base": f"arn:{partition}:{service}:{region}:{account}:",
           "global": f"arn:{partition}:{service}::{account}:global-table/{name}"}
    try:
        raw_client.delete_table(TableName=name)
        wait_for_deleted(raw_client, name)
    except Exception:
        pass


def _arns(parts):
    name = parts["name"]
    return [
        f"{parts['base']}backup/{name}",
        f"{parts['base']}import/01700000000000-abcdef12",
        f"{parts['base']}Table/{name}",
        f"{parts['base']}stream/{name}",
    ]


def _at(arn, location="tableName"):
    return (
        f"1 validation error detected: Value '{arn}' at '{location}' failed to satisfy "
        "constraint: Invalid resource type"
    )


class TestResourceType:
    def test_control_plane_operations(self, raw_client, parts):
        for arn in _arns(parts):
            for call in [
                lambda: raw_client.describe_table(TableName=arn),
                lambda: raw_client.describe_time_to_live(TableName=arn),
                lambda: raw_client.describe_continuous_backups(TableName=arn),
                lambda: raw_client.create_backup(TableName=arn, BackupName="planes"),
            ]:
                with pytest.raises(ClientError) as exc:
                    call()
                assert_validation(
                    exc.value,
                    f"1 validation error detected: Invalid resource type in '{arn}'",
                )

    def test_get_item(self, raw_client, parts):
        for arn in _arns(parts):
            with pytest.raises(ClientError) as exc:
                raw_client.get_item(TableName=arn, Key={"pk": {"S": "one"}})
            assert_validation(exc.value, _at(arn))

    def test_transact_get_items_member(self, raw_client, parts):
        arn = f"{parts['base']}stream/{parts['name']}"
        with pytest.raises(ClientError) as exc:
            raw_client.transact_get_items(
                TransactItems=[
                    {"Get": {"TableName": arn, "Key": {"pk": {"S": "one"}}}},
                    {"Get": {"TableName": parts["name"], "Key": {"pk": {"S": "one"}}}},
                ]
            )
        assert_validation(exc.value, _at(arn, "transactItems.1.member.get.tableName"))

    def test_global_table_arn_has_no_region(self, raw_client, parts):
        arn = parts["global"]
        with pytest.raises(ClientError) as exc:
            raw_client.describe_table(TableName=arn)
        assert_validation(
            exc.value, f"1 validation error detected: Invalid AWS region in '{arn}'"
        )
        with pytest.raises(ClientError) as exc:
            raw_client.get_item(TableName=arn, Key={"pk": {"S": "one"}})
        assert_validation(
            exc.value,
            f"1 validation error detected: Value '{arn}' at 'tableName' failed to "
            f"satisfy constraint: {FRAME}",
        )
