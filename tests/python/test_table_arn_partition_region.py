# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A `TableName` ARN of another partition or region.

Measured against the service in us-east-1 on 24 December 2026, each request
sent twice with the same answer. A partition other than `aws`, then a region
other than the server's, is answered ahead of the table segment, the account
and the resource type. The control-plane operations answer `Invalid AWS
partition in '<arn>'` or `Invalid AWS region in '<arn>'`; another account is
answered first there with `Access is denied`. The item operations and the
transaction members give `Invalid AWS partition` or `Invalid AWS region` in the
frame at the member's location, and the batch operations the map-key list. On
the item operations an empty region gets the `Valid ARN format is ...` frame
ahead of a bad partition or vendor.
"""

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted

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
KEY = {"pk": {"S": "a"}}


@pytest.fixture(scope="module")
def table(raw_client):
    name = unique_name("arnpr")
    raw_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
    )
    wait_for_active(raw_client, name)
    arn = raw_client.describe_table(TableName=name)["Table"]["TableArn"]
    _, _, _, region, account, _ = arn.split(":", 5)
    other = "eu-west-1" if region == "us-west-2" else "us-west-2"
    yield {"name": name, "region": region, "other": other, "account": account}
    try:
        raw_client.delete_table(TableName=name)
        wait_for_deleted(raw_client, name)
    except Exception:
        pass


def _cases(t):
    """(ARN, control-plane segment or None for the frame, item constraint)."""
    n, r, o, a = t["name"], t["region"], t["other"], t["account"]
    return [
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:foo:dynamodb:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:AWS:dynamodb:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{o}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/ab", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:backup/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:s3:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws:dynamodb:{o}:{a}:table/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{r.upper()}:{a}:table/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/ab", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/a*b", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/" + "x" * 256, "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:backup/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:s3:{o}:{a}:table/{n}", "vendor code", "Invalid vendor code"),
        (f"arn:aws:dynamodb::{a}:table/{n}", "AWS region", FRAME),
        (f"arn:aws:dynamodb::{a}:table/ab", "AWS region", FRAME),
        (f"arn:aws-cn:dynamodb::{a}:table/{n}", "AWS partition", FRAME),
        (f"arn:aws:s3::{a}:table/{n}", "vendor code", FRAME),
    ]


def _message(call):
    with pytest.raises(ClientError) as exc:
        call()
    err = exc.value.response
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert err["Error"]["Code"] == "ValidationException", err["Error"]
    return err["Error"]["Message"]


def _at(arn, location, constraint):
    return (
        f"1 validation error detected: Value '{arn}' at '{location}' failed to satisfy "
        f"constraint: {constraint}"
    )


def test_control_plane_operations_name_the_segment(raw_client, table):
    for arn, segment, _ in _cases(table):
        want = f"1 validation error detected: Invalid {segment} in '{arn}'"
        for call in [
            lambda: raw_client.describe_table(TableName=arn),
            lambda: raw_client.describe_time_to_live(TableName=arn),
            lambda: raw_client.describe_continuous_backups(TableName=arn),
            lambda: raw_client.update_table(TableName=arn, BillingMode="PAY_PER_REQUEST"),
            lambda: raw_client.list_backups(TableName=arn),
        ]:
            assert _message(call) == want


def test_item_operations_give_the_segment_at_table_name(raw_client, table):
    for arn, _, constraint in _cases(table):
        want = _at(arn, "tableName", constraint)
        for call in [
            lambda: raw_client.get_item(TableName=arn, Key=KEY),
            lambda: raw_client.put_item(TableName=arn, Item={"pk": {"S": "p"}}),
            lambda: raw_client.update_item(
                TableName=arn, Key=KEY, UpdateExpression="SET v = :v",
                ExpressionAttributeValues={":v": {"N": "1"}}),
            lambda: raw_client.delete_item(TableName=arn, Key=KEY),
            lambda: raw_client.query(
                TableName=arn, KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "a"}}),
            lambda: raw_client.scan(TableName=arn),
        ]:
            assert _message(call) == want


def test_transaction_members_give_the_segment_at_their_location(raw_client, table):
    for arn, _, constraint in _cases(table):
        get = "transactItems.1.member.get.tableName"
        assert _message(lambda: raw_client.transact_get_items(
            TransactItems=[{"Get": {"TableName": arn, "Key": KEY}}])) == _at(arn, get, constraint)
        check = "transactItems.1.member.conditionCheck.tableName"
        assert _message(lambda: raw_client.transact_write_items(TransactItems=[{
            "ConditionCheck": {"TableName": arn, "Key": KEY,
                               "ConditionExpression": "attribute_exists(pk)"}}])) == _at(
            arn, check, constraint)


def test_batch_keys_get_the_map_key_list(raw_client, table):
    for arn, _, _ in _cases(table):
        for call in [
            lambda: raw_client.batch_get_item(RequestItems={arn: {"Keys": [KEY]}}),
            lambda: raw_client.batch_write_item(
                RequestItems={arn: [{"PutRequest": {"Item": {"pk": {"S": "p"}}}}]}),
        ]:
            assert _message(call).endswith(f"at 'requestItems' failed to satisfy constraint: "
                                           f"{MAP_KEYS_ARN}")


def test_another_account_is_answered_first_on_the_control_plane_only(raw_client, table):
    n, o = table["name"], table["other"]
    for arn, constraint in [
        (f"arn:aws-cn:dynamodb:{table['region']}:111122223333:table/{n}", "Invalid AWS partition"),
        (f"arn:aws:dynamodb:{o}:111122223333:table/{n}", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}::table/{n}", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:12345:table/{n}", "Invalid AWS region"),
    ]:
        with pytest.raises(ClientError) as exc:
            raw_client.describe_table(TableName=arn)
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
        assert exc.value.response["Error"]["Message"] == "Access is denied"
        assert _message(lambda: raw_client.get_item(TableName=arn, Key=KEY)) == _at(
            arn, "tableName", constraint)
