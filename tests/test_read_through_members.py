# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A structure written as a JSON array and an enum written as a JSON object.

DynamoDB refuses both in a `CreateTable`, `UpdateTable`, `TagResource` or
`RestoreTableFromBackup` body with `SerializationException` while it reads the
body, ahead of the table name, the ARN, the backup ARN and the table lookup.
It gives no message for an array and `Start of structure or map found where
not expected` for an object. Measured in us-east-1 on 2026-12-24, each request
twice with the same answer both times (#1106). No SDK sends these forms, so
the bodies are posted as written.
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

OBJECT = "Start of structure or map found where not expected"
BACKUP_ARN = "arn:aws:dynamodb:us-east-1:123456789012:table/t/backup/01766000000000-abcdefab"


def _create(name: str, **members) -> dict:
    body = {
        "TableName": name,
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
    }
    body.update(members)
    return {k: v for k, v in body.items() if v is not None}


def _gsi(projection) -> list:
    return [{
        "IndexName": "gsi",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "Projection": projection,
    }]


CREATE = [
    pytest.param({"Tags": [["k", "v"]]}, None, id="tags-array"),
    pytest.param({"Tags": [{"Key": "a", "Value": "b"}, ["k", "v"]]}, None, id="tags-object-then-array"),
    pytest.param({"BillingMode": "PROVISIONED", "ProvisionedThroughput": [5, 5]}, None, id="throughput-array"),
    pytest.param({"KeySchema": [["pk", "HASH"]]}, None, id="key-schema-array"),
    pytest.param({"AttributeDefinitions": [["pk", "S"]]}, None, id="definitions-array"),
    pytest.param({"StreamSpecification": [True, "NEW_IMAGE"]}, None, id="stream-array"),
    pytest.param({"SSESpecification": [True]}, None, id="sse-array"),
    pytest.param({"OnDemandThroughput": [5, 5]}, None, id="on-demand-array"),
    pytest.param({"WarmThroughput": [12000, 4000]}, None, id="warm-array"),
    pytest.param({"GlobalSecondaryIndexes": _gsi(["ALL"])}, None, id="gsi-projection-array"),
    pytest.param({"GlobalSecondaryIndexes": _gsi({"ProjectionType": {"ALL": None}})}, OBJECT,
                 id="gsi-projection-type-object"),
    pytest.param({"BillingMode": {"PAY_PER_REQUEST": None}}, OBJECT, id="billing-mode-object"),
    pytest.param({"TableClass": {"STANDARD": None}}, OBJECT, id="table-class-object"),
    pytest.param({"KeySchema": [{"AttributeName": "pk", "KeyType": {"HASH": None}}]}, OBJECT,
                 id="key-type-object"),
    pytest.param({"StreamSpecification": {"StreamEnabled": True, "StreamViewType": {"NEW_IMAGE": None}}},
                 OBJECT, id="stream-view-type-object"),
    pytest.param({"TableName": "ab", "Tags": [["k", "v"]]}, None, id="short-name"),
    pytest.param({"TableName": "a*b", "Tags": [["k", "v"]]}, None, id="name-outside-pattern"),
    pytest.param({"KeySchema": None, "Tags": [["k", "v"]]}, None, id="missing-key-schema"),
]


def _refused(answer: tuple[int, dict], message: str | None) -> None:
    status, body = answer
    assert status == 400, body
    assert body.get("__type", "").endswith("#SerializationException"), body
    assert body.get("Message") == message, body


@pytest.mark.parametrize("members,message", CREATE)
def test_create_table_refuses_and_creates_nothing(dynamodb_client, members, message):
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    body = _create(name, **members)
    _refused(client_post(dynamodb_client, "CreateTable", body), message)
    listed = dynamodb_client.list_tables()["TableNames"]
    assert body["TableName"] not in listed


UPDATE = [
    pytest.param({"ProvisionedThroughput": [5, 5]}, None, id="throughput-array"),
    pytest.param({"BillingMode": {"PROVISIONED": None}}, OBJECT, id="billing-mode-object"),
    pytest.param({"StreamSpecification": [True, "NEW_IMAGE"]}, None, id="stream-array"),
    pytest.param({"GlobalSecondaryIndexUpdates": [{"Delete": ["x"]}]}, None, id="index-delete-array"),
    pytest.param({"TableClass": {"STANDARD": None}}, OBJECT, id="table-class-object"),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.mark.parametrize("exists", [True, False], ids=["existing", "missing"])
@pytest.mark.parametrize("members,message", UPDATE)
def test_update_table_refuses_ahead_of_the_table(dynamodb_client, table, exists, members, message):
    name = table if exists else f"extenddb-test-{uuid.uuid4().hex[:12]}"
    _refused(client_post(dynamodb_client, "UpdateTable", {"TableName": name, **members}), message)


@pytest.mark.parametrize("tags", [
    pytest.param([["k", "v"]], id="array"),
    pytest.param([{"Key": "k2", "Value": "v2"}, ["k", "v"]], id="object-then-array"),
])
def test_tag_resource_refuses_and_stores_nothing(dynamodb_client, table, tags):
    arn = dynamodb_client.describe_table(TableName=table)["Table"]["TableArn"]
    _refused(client_post(dynamodb_client, "TagResource", {"ResourceArn": arn, "Tags": tags}), None)
    assert dynamodb_client.list_tags_of_resource(ResourceArn=arn).get("Tags", []) == []
    missing = arn.rsplit("/", 1)[0] + f"/extenddb-test-{uuid.uuid4().hex[:12]}"
    for resource in (missing, "nope"):
        body = {"ResourceArn": resource, "Tags": tags}
        _refused(client_post(dynamodb_client, "TagResource", body), None)


def _index_override(**members) -> list:
    entry = {
        "IndexName": "gsi",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }
    entry.update(members)
    return [entry]


RESTORE = [
    pytest.param("ProvisionedThroughputOverride", [1, 1], None, id="throughput-array"),
    pytest.param("OnDemandThroughputOverride", [1, 1], None, id="on-demand-array"),
    pytest.param("SSESpecificationOverride", [True], None, id="sse-array"),
    pytest.param("GlobalSecondaryIndexOverride", [["gsi"]], None, id="index-entry-array"),
    pytest.param("GlobalSecondaryIndexOverride", _index_override(Projection=["ALL"]), None,
                 id="index-projection-array"),
    pytest.param("GlobalSecondaryIndexOverride", _index_override(KeySchema=[["pk", "HASH"]]), None,
                 id="index-key-schema-array"),
    pytest.param("GlobalSecondaryIndexOverride",
                 _index_override(Projection={"ProjectionType": {"ALL": None}}), OBJECT,
                 id="index-projection-type-object"),
    pytest.param("BillingModeOverride", {"PROVISIONED": None}, OBJECT, id="billing-mode-provisioned"),
    pytest.param("BillingModeOverride", {"PAY_PER_REQUEST": None}, OBJECT, id="billing-mode-on-demand"),
]


@pytest.mark.parametrize("target", ["a*", "ab", "extenddb-test-restore"])
@pytest.mark.parametrize("member,value,message", RESTORE)
def test_restore_refuses_ahead_of_the_backup_and_the_name(dynamodb_client, target, member, value, message):
    # The backup ARN is not valid, and the service refuses it after the read.
    body = {"BackupArn": BACKUP_ARN, "TargetTableName": target, member: value}
    _refused(client_post(dynamodb_client, "RestoreTableFromBackup", body), message)
