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

import os
import uuid

import pytest

from conftest import scoped_table
from management_helpers import ManagementClient
from raw_signed_request import client_post, signed_post
from test_tag_request_conditions import _user_with_key

OBJECT = "Start of structure or map found where not expected"
NUMBER = "NUMBER_VALUE cannot be converted to String"
STREAM = [True, "NEW_IMAGE"]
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
    pytest.param({"GlobalSecondaryIndexes": [None, _gsi(["ALL"])[0]]}, None, id="null-then-gsi-projection-array"),
    pytest.param({"KeySchema": [None, {"AttributeName": "pk", "KeyType": {"HASH": None}}]}, OBJECT,
                 id="null-then-key-type-object"),
    pytest.param({"GlobalSecondaryIndexes": _gsi({"ProjectionType": {"ALL": None}}) + [["x"]]}, OBJECT,
                 id="gsi-object-fault-then-array-entry"),
    pytest.param({"LocalSecondaryIndexes": [["lsi"]]}, None, id="lsi-entry-array"),
    pytest.param({"ProvisionedThroughput": []}, None, id="empty-throughput-array"),
    pytest.param({"Tags": [[]]}, None, id="empty-tag-array"),
    pytest.param({"SSESpecification": {"Enabled": {"x": None}}}, OBJECT, id="sse-enabled-object"),
    pytest.param({"StreamSpecification": {"StreamEnabled": {"x": None}}}, OBJECT, id="stream-enabled-object"),
    pytest.param({"VectorIndexes": [["v"]]}, None, id="vector-entry-array"),
    # A member of the wrong JSON type ahead of the form answers first, also
    # one that ExtendDB does not otherwise read (measured 2026-12-30).
    pytest.param({"GlobalTableSettingsReplicationMode": 5, "Tags": [["k", "v"]]}, NUMBER,
                 id="replication-mode-number-then-tags-array"),
    pytest.param({"GlobalTableSettingsReplicationMode": [1], "StreamSpecification": STREAM}, None,
                 id="replication-mode-array-then-stream-array"),
    pytest.param({"GlobalTableSettingsReplicationMode": True, "Tags": [["k", "v"]]},
                 "TRUE_VALUE cannot be converted to String", id="replication-mode-true-then-tags-array"),
    pytest.param({"GlobalTableSourceArn": 5, "Tags": [["k", "v"]]}, NUMBER, id="source-arn-number-then-tags-array"),
    pytest.param({"ResourcePolicy": 5, "Tags": [["k", "v"]]}, NUMBER, id="policy-number-then-tags-array"),
    pytest.param({"SSESpecification": "x", "Tags": [["k", "v"]]}, "Unexpected field type",
                 id="sse-string-then-tags-array"),
    pytest.param({"ProvisionedThroughput": {"ReadCapacityUnits": "x", "WriteCapacityUnits": 1},
                  "StreamSpecification": STREAM}, "STRING_VALUE cannot be converted to Long",
                 id="capacity-string-then-stream-array"),
    pytest.param({"DeletionProtectionEnabled": 5, "StreamSpecification": STREAM},
                 "NUMBER_VALUE cannot be converted to Boolean", id="flag-number-then-stream-array"),
    pytest.param({"Tags": ["x"], "StreamSpecification": STREAM}, "Unexpected value type in payload",
                 id="tag-string-then-stream-array"),
    pytest.param({"Tags": {}, "StreamSpecification": STREAM}, OBJECT, id="tags-object-then-stream-array"),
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
    pytest.param({"WarmThroughput": [1, 1]}, None, id="warm-array"),
    pytest.param({"ReplicaUpdates": [["r"]]}, None, id="replica-entry-array"),
    pytest.param({"GlobalSecondaryIndexUpdates": [{"Update": ["gsi"]}]}, None, id="index-update-array"),
    pytest.param({"GlobalSecondaryIndexUpdates": [
        None, {"Update": {"IndexName": "gsi", "ProvisionedThroughput": [1, 1]}}]}, None,
        id="null-then-index-update-throughput-array"),
    pytest.param({"MultiRegionConsistency": 5, "StreamSpecification": STREAM}, NUMBER,
                 id="consistency-number-then-stream-array"),
    pytest.param({"GlobalTableWitnessUpdates": "x", "StreamSpecification": STREAM}, "Unexpected field type",
                 id="witness-string-then-stream-array"),
    pytest.param({"DisassociationProtectionEnabled": "nope", "StreamSpecification": STREAM},
                 "Unexpected token received from parser", id="disassociation-string-then-stream-array"),
    pytest.param({"ReplicaUpdates": [5], "StreamSpecification": STREAM}, "Unexpected value type in payload",
                 id="replica-number-then-stream-array"),
    pytest.param({"StreamSpecification": {"StreamEnabled": True, "StreamViewType": {"NEW_IMAGE": None}}},
                 OBJECT, id="stream-view-type-object"),
    pytest.param({"BillingMode": {"PROVISIONED": None},
                  "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}},
                 OBJECT, id="billing-mode-object-with-throughput"),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.mark.parametrize("exists", [True, False], ids=["existing", "missing"])
@pytest.mark.parametrize("members,message", UPDATE)
def test_update_table_refuses_ahead_of_the_table(dynamodb_client, exists, members, message):
    # Each row gets its own table, so a row that writes cannot fail the rows after it.
    with scoped_table(dynamodb_client) as existing:
        name = existing if exists else f"extenddb-test-{uuid.uuid4().hex[:12]}"
        _refused(client_post(dynamodb_client, "UpdateTable", {"TableName": name, **members}), message)
        described = dynamodb_client.describe_table(TableName=existing)["Table"]
        assert described.get("BillingModeSummary", {}).get("BillingMode") == "PAY_PER_REQUEST", described
        assert "StreamSpecification" not in described, described


def test_another_accounts_arn_gets_the_read_refusal(dynamodb_client):
    arn = "arn:aws:dynamodb:us-east-1:111122223333:table/extenddb-test-foreign"
    _refused(client_post(dynamodb_client, "UpdateTable", {"TableName": arn, "StreamSpecification": STREAM}), None)
    _refused(client_post(dynamodb_client, "TagResource", {"ResourceArn": arn, "Tags": [["k", "v"]]}), None)


NULL_TAG = [
    pytest.param([None], "Tag cannot be null", id="null"),
    pytest.param([None, {"Key": "k!", "Value": "v"}], "Tag cannot be null", id="null-then-bad-key"),
    pytest.param([{"Key": "k!", "Value": "v"}, None], "The Tag Key provided is invalid, Key: k!",
                 id="bad-key-then-null"),
    pytest.param([{"Key": "k", "Value": "v"}, {"Key": "k", "Value": "v"}, None],
                 "Duplicate Tag Keys provided as input: Duplicate Tag Key found k", id="repeated-key-then-null"),
    pytest.param([{"Key": "k"}, None], "The Tag Value provided is invalid, Value: null", id="no-value-then-null"),
    pytest.param([{"Value": "v"}, None], "The Tag Key provided is invalid, Key: null", id="no-key-then-null"),
    pytest.param([{"Key": "k"}], "The Tag Value provided is invalid, Value: null", id="no-value"),
    pytest.param([{"Key": "k", "Value": None}], "The Tag Value provided is invalid, Value: null", id="null-value"),
    pytest.param([{}], "The Tag Key provided is invalid, Key: null", id="empty-tag"),
    pytest.param([{"Key": "k!"}], "The Tag Key provided is invalid, Key: k!", id="bad-key-no-value"),
    pytest.param([{"Key": "k", "Value": "v"}, {"Key": "k"}],
                 "The Tag Value provided is invalid, Value: null", id="repeated-key-no-value"),
    pytest.param([{"Key": "k", "Value": "v!"}, {"Value": "v"}],
                 "The Tag Value provided is invalid, Value: v!", id="bad-value-then-no-key"),
]


def _invalid(answer: tuple[int, dict], message: str) -> None:
    status, body = answer
    assert status == 400, body
    assert body.get("__type", "").endswith("#ValidationException"), body
    assert body.get("message", body.get("Message")) == message, body


@pytest.mark.parametrize("tags,message", NULL_TAG)
def test_a_null_tag_is_refused_among_the_tag_checks(dynamodb_client, table, tags, message):
    # Ahead of a TableClass outside its set, in either order (measured 2026-12-30).
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    for members in ({"Tags": tags, "TableClass": "BAD"}, {"TableClass": "BAD", "Tags": tags}):
        _invalid(client_post(dynamodb_client, "CreateTable", _create(name, **members)), message)
    assert name not in dynamodb_client.list_tables()["TableNames"]
    arn = dynamodb_client.describe_table(TableName=table)["Table"]["TableArn"]
    missing = arn.rsplit("/", 1)[0] + f"/extenddb-test-{uuid.uuid4().hex[:12]}"
    for resource in (arn, missing):
        _invalid(client_post(dynamodb_client, "TagResource", {"ResourceArn": resource, "Tags": tags}), message)
    assert dynamodb_client.list_tags_of_resource(ResourceArn=arn).get("Tags", []) == []


@pytest.mark.parametrize("skipped", [
    pytest.param({"GlobalTableSettingsReplicationMode": 5}, id="replication-mode-number"),
    pytest.param({"SSESpecification": "x"}, id="sse-string"),
])
def test_a_skipped_member_of_the_wrong_type_answers_ahead_of_a_null_tag(dynamodb_client, skipped):
    # Either order (measured 2026-12-31).
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    for members in ({**skipped, "Tags": [None]}, {"Tags": [None], **skipped}):
        status, body = client_post(dynamodb_client, "CreateTable", _create(name, **members))
        assert status == 400, body
        assert body.get("__type", "").endswith("#SerializationException"), body
    assert name not in dynamodb_client.list_tables()["TableNames"]


def test_a_null_index_entry_leaves_the_table_class_answer(dynamodb_client):
    body = _create(f"extenddb-test-{uuid.uuid4().hex[:12]}", TableClass="BAD", GlobalSecondaryIndexes=[None])
    _invalid(client_post(dynamodb_client, "CreateTable", body),
             "Invalid table-class parameter provided. Please try again with a valid table-class value: "
             "[STANDARD, STANDARD_INFREQUENT_ACCESS].")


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


@pytest.mark.parametrize("tags,message", [
    pytest.param([None, {"Key": 5, "Value": "v"}], "NUMBER_VALUE cannot be converted to String", id="null-then-number-key"),
    pytest.param([None, {"Key": "k", "Value": 5}], "NUMBER_VALUE cannot be converted to String", id="null-then-number-value"),
    pytest.param([None, "x"], "Unexpected value type in payload", id="null-then-string"),
    pytest.param([None, True], "Unexpected value type in payload", id="null-then-bool"),
    pytest.param([{"Key": "k"}, {"Key": 5, "Value": "v"}], "NUMBER_VALUE cannot be converted to String", id="no-value-then-number-key"),
    pytest.param([{"Key": "k"}, {"Key": "j", "Value": 5}], "NUMBER_VALUE cannot be converted to String", id="no-value-then-number-value"),
    pytest.param([{"Key": "k"}, "x"], "Unexpected value type in payload", id="no-value-then-string"),
    pytest.param([{"Value": 5}], "NUMBER_VALUE cannot be converted to String", id="no-key-number-value"),
    pytest.param([{"Key": "a", "Value": "1"}, {"Value": 5}], "NUMBER_VALUE cannot be converted to String", id="then-no-key-number-value"),
    pytest.param([{"Value": {}}], "Start of structure or map found where not expected", id="no-key-object-value"),
])
def test_tag_resource_answers_a_wrong_type_entry_ahead_of_the_tag_checks(dynamodb_client, table, tags, message):
    # Measured 2026-12-31 on an existing and a missing table, each twice.
    arn = dynamodb_client.describe_table(TableName=table)["Table"]["TableArn"]
    missing = arn.rsplit("/", 1)[0] + f"/extenddb-test-{uuid.uuid4().hex[:12]}"
    for resource in (arn, missing):
        status, body = client_post(dynamodb_client, "TagResource", {"ResourceArn": resource, "Tags": tags})
        assert status == 400, body
        assert body.get("__type", "").endswith("#SerializationException"), body
        assert body.get("message", body.get("Message")) == message, body
    assert dynamodb_client.list_tags_of_resource(ResourceArn=arn).get("Tags", []) == []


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
    pytest.param("LocalSecondaryIndexOverride", [["i"]], None, id="lsi-entry-array"),
    pytest.param("GlobalSecondaryIndexOverride", [None, {"IndexName": "gsi", "Projection": ["ALL"]}], None,
                 id="null-then-index-projection-array"),
    pytest.param("ProvisionedThroughputOverride", [], None, id="empty-throughput-array"),
]


@pytest.mark.parametrize("target", ["a*", "ab", "extenddb-test-restore"])
@pytest.mark.parametrize("member,value,message", RESTORE)
def test_restore_refuses_ahead_of_the_backup_and_the_name(dynamodb_client, target, member, value, message):
    # The backup ARN is not valid, and the service refuses it after the read.
    body = {"BackupArn": BACKUP_ARN, "TargetTableName": target, member: value}
    _refused(client_post(dynamodb_client, "RestoreTableFromBackup", body), message)


# A caller with no policy gets the read's refusal, not AccessDeniedException
# (measured with a caller denied each action).
DENIED = [
    pytest.param("CreateTable", _create("extenddb-test-denied", BillingMode={"PAY_PER_REQUEST": None}),
                 OBJECT, id="create-billing-mode-object"),
    pytest.param("CreateTable", _create("extenddb-test-denied", Tags=[["k", "v"]]), None,
                 id="create-tags-array"),
    pytest.param("UpdateTable", {"TableName": "extenddb-test-denied", "ProvisionedThroughput": [5, 5]}, None,
                 id="update-throughput-array"),
    pytest.param("UpdateTable", {"TableName": "extenddb-test-denied", "BillingMode": {"PROVISIONED": None}},
                 OBJECT, id="update-billing-mode-object"),
    pytest.param("RestoreTableFromBackup", {"BackupArn": BACKUP_ARN, "TargetTableName": "extenddb-test-denied",
                                            "BillingModeOverride": {"PROVISIONED": None}}, OBJECT,
                 id="restore-billing-mode-object"),
]


@pytest.fixture(scope="module")
def denied_caller():
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not (endpoint and admin_user and admin_pass):
        pytest.skip("needs an ExtendDB server and its admin credentials to make a user with no policy")
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    account_id = f"{uuid.uuid4().int % 10**12:012d}"
    resp = mgmt.create_account(account_id, f"read-through-{account_id}")
    assert resp.status_code == 201, resp.text
    name = f"none-{uuid.uuid4().hex[:8]}"
    keys = _user_with_key(mgmt, account_id, name)
    yield endpoint, keys
    mgmt.delete_user(account_id, name)
    mgmt.delete_account(account_id)


@pytest.mark.parametrize("operation,body,message", DENIED)
def test_a_caller_with_no_policy_gets_the_read_refusal(denied_caller, operation, body, message):
    endpoint, (access_key, secret_key) = denied_caller
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    resp = signed_post(endpoint, access_key, secret_key, region, operation, body)
    _refused((resp.status_code, resp.json()), message)


def test_a_lone_wrong_type_member_waits_for_authorization(denied_caller):
    # Only a read-through member answers ahead of authorization. DynamoDB answers a
    # lone BillingMode of 5 with SerializationException here (#3126).
    endpoint, (access_key, secret_key) = denied_caller
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    body = _create("extenddb-test-denied", BillingMode=5)
    resp = signed_post(endpoint, access_key, secret_key, region, "CreateTable", body)
    assert resp.status_code == 400, resp.text
    # Not pinned to AccessDenied: the fix for #3126 changes the answer.
    assert resp.json().get("__type", "").rsplit("#", 1)[-1] in {
        "AccessDeniedException",
        "SerializationException",
    }, resp.text
