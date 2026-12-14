# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A `TableName` ARN whose resource type is not `table`.

The texts were measured against the service in us-east-1 on 13, 14, 20 and 21
November 2026 and on 10 December 2026, each request sent twice. The control-plane
operations answer `Invalid resource type in '<arn>'`. The item operations and
transaction members answer `Invalid resource type` in the `tableName` frame.
A `global-table/` ARN has no region: DescribeTable answers `Invalid AWS region
in '<arn>'` and GetItem the `Valid ARN format is ...` frame.

Review of #1963 (each sent to the service by the reviewer): a resource has a type
only with exactly one `/`, an empty partition keeps the frame, the region
characters come before the type on every operation, and an empty account comes
before the type on the item operations. An empty region comes before an empty
account (`arn:aws:dynamodb:::backup/<t>` keeps the frame on the item operations).
"""

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, unique_name, wait_for_active, wait_for_deleted

MAP_KEYS_ARN = (
    "Map keys must satisfy constraint: [Valid resource name or resource arn must be given. "
    "Valid resource arn format is "
    "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
    "where Resource name must have length less than or equal to 255, "
    "Resource name must have length greater than or equal to 3, "
    "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)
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


def _frame(arn, location="tableName"):
    return (
        f"1 validation error detected: Value '{arn}' at '{location}' failed to satisfy "
        f"constraint: {FRAME}"
    )


def _item_calls(raw_client, arn):
    key = {"pk": {"S": "one"}}
    return [
        lambda: raw_client.get_item(TableName=arn, Key=key),
        lambda: raw_client.put_item(TableName=arn, Item=key),
        lambda: raw_client.query(
            TableName=arn,
            KeyConditionExpression="pk = :v",
            ExpressionAttributeValues={":v": {"S": "one"}},
        ),
        lambda: raw_client.transact_get_items(
            TransactItems=[{"Get": {"TableName": arn, "Key": key}}]
        ),
        lambda: raw_client.transact_write_items(
            TransactItems=[{"Put": {"TableName": arn, "Item": key}}]
        ),
    ]


def _control_calls(raw_client, arn):
    return [
        lambda: raw_client.describe_table(TableName=arn),
        lambda: raw_client.describe_time_to_live(TableName=arn),
        lambda: raw_client.describe_continuous_backups(TableName=arn),
        lambda: raw_client.create_backup(TableName=arn, BackupName="planes"),
    ]


def _refused(call):
    with pytest.raises(ClientError) as exc:
        call()
    return exc.value


class TestShapesKeepingTheFrame:
    def test_resource_without_exactly_one_slash(self, raw_client, parts):
        name, base = parts["name"], parts["base"]
        arns = [
            f"{base}backup/{name}/extra",
            f"{base}backup/{name}/a/b",
            f"{base}backup//{name}",
            f"{base}backup/{name}/",
            f"{base}import/01700000000000-abcdef12/x",
            f"{base}stream/{name}/x",
            f"{base}Table/{name}/x",
            f"{base}global-table/{name}/x",
            parts["global"] + "/x",
        ]
        for arn in arns:
            for call in _control_calls(raw_client, arn) + _item_calls(raw_client, arn)[:3]:
                assert_validation(_refused(call), _frame(arn))
            exc = _refused(_item_calls(raw_client, arn)[3])
            assert_validation(exc, _frame(arn, "transactItems.1.member.get.tableName"))

    def test_empty_partition(self, raw_client, parts):
        name, base = parts["name"], parts["base"]
        arns = [
            "arn::" + base[len("arn:aws:"):] + f"backup/{name}",
            parts["global"].replace("arn:aws:", "arn::", 1),
        ]
        for arn in arns:
            for call in _control_calls(raw_client, arn) + _item_calls(raw_client, arn)[:3]:
                assert_validation(_refused(call), _frame(arn))


class TestChecksBeforeTheType:
    def test_region_characters(self, raw_client, parts):
        name, base = parts["name"], parts["base"]
        _, partition, service, region, account, _ = (base + "x").split(":", 5)
        for bad in ["US_east", "us-ea\u0000st-1"]:
            for resource in [f"backup/{name}", f"Table/{name}"]:
                arn = f"arn:{partition}:{service}:{bad}:{account}:{resource}"
                for call in _control_calls(raw_client, arn):
                    assert_validation(
                        _refused(call),
                        f"1 validation error detected: Invalid AWS region in '{arn}'",
                    )
                for call in _item_calls(raw_client, arn)[:3]:
                    assert_validation(
                        _refused(call),
                        "1 validation error detected: Value "
                        f"'{arn}' at 'tableName' failed to satisfy constraint: "
                        "Invalid AWS region",
                    )

    def test_empty_account_on_item_operations(self, raw_client, parts):
        base = parts["base"]
        arn = base[: base.rindex(":", 0, len(base) - 1) + 1] + f":backup/{parts['name']}"
        for call in _item_calls(raw_client, arn)[:3]:
            assert_validation(
                _refused(call),
                f"1 validation error detected: Value '{arn}' at 'tableName' failed to "
                "satisfy constraint: Invalid subscriber ID",
            )
        for i, call in enumerate(_item_calls(raw_client, arn)[3:]):
            member = ["get", "put"][i]
            assert_validation(
                _refused(call),
                f"1 validation error detected: Value '{arn}' at "
                f"'transactItems.1.member.{member}.tableName' failed to satisfy "
                "constraint: Invalid subscriber ID",
            )

    def test_empty_region_comes_before_empty_account(self, raw_client, parts):
        name, base = parts["name"], parts["base"]
        _, partition, service, _, _, _ = (base + "x").split(":", 5)
        for resource in [f"global-table/{name}", f"backup/{name}"]:
            arn = f"arn:{partition}:{service}:::{resource}"
            for call in _item_calls(raw_client, arn)[:3]:
                assert_validation(_refused(call), _frame(arn))
            for i, call in enumerate(_item_calls(raw_client, arn)[3:]):
                member = ["get", "put"][i]
                assert_validation(
                    _refused(call), _frame(arn, f"transactItems.1.member.{member}.tableName")
                )

    def test_bad_region_comes_before_empty_account(self, raw_client, parts):
        name, base = parts["name"], parts["base"]
        _, partition, service, _, _, _ = (base + "x").split(":", 5)
        arn = f"arn:{partition}:{service}:US_east::backup/{name}"
        for call in _item_calls(raw_client, arn)[:3]:
            assert_validation(
                _refused(call),
                f"1 validation error detected: Value '{arn}' at 'tableName' failed to "
                "satisfy constraint: Invalid AWS region",
            )
        for i, call in enumerate(_item_calls(raw_client, arn)[3:]):
            member = ["get", "put"][i]
            assert_validation(
                _refused(call),
                f"1 validation error detected: Value '{arn}' at "
                f"'transactItems.1.member.{member}.tableName' failed to satisfy "
                "constraint: Invalid AWS region",
            )

    def test_other_accounts_keep_the_type(self, raw_client, parts):
        base = parts["base"]
        head = base[: base.rindex(":", 0, len(base) - 1) + 1]
        for account in ["12345678901", "1234567890123", "12345678901x", "1234\u0000"]:
            arn = f"{head}{account}:backup/{parts['name']}"
            assert_validation(_refused(_item_calls(raw_client, arn)[0]), _at(arn))

    def test_batch_keys_keep_the_map_key_text(self, raw_client, parts):
        base, name = parts["base"], parts["name"]
        _, partition, service, region, _, _ = (base + "x").split(":", 5)
        for arn in [
            f"{base}backup/{name}",
            parts["global"],
            f"arn:{partition}:{service}:{region}::backup/{name}",
            f"arn:{partition}:{service}:{region}::Table/{name}",
            f"arn:{partition}:{service}:::global-table/{name}",
            f"arn:{partition}:{service}:::backup/{name}",
        ]:
            key = {"pk": {"S": "one"}}
            for call in [
                lambda arn=arn: raw_client.batch_get_item(
                    RequestItems={arn: {"Keys": [key]}}
                ),
                lambda arn=arn: raw_client.batch_write_item(
                    RequestItems={arn: [{"PutRequest": {"Item": key}}]}
                ),
            ]:
                exc = _refused(call)
                assert exc.response["Error"]["Code"] == "ValidationException"
                msg = exc.response["Error"]["Message"]
                assert msg.endswith(
                    f"' at 'requestItems' failed to satisfy constraint: {MAP_KEYS_ARN}"
                ), msg
