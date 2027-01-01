# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A table name longer than 1024 characters.

DynamoDB checks the bound of the TableName member before every rule on the
name, before authorization, and answers it alone, whatever the name holds: a
table ARN included. The item operations write `Value at 'TableName'`. The
other operations with a top-level TableName quote the name at `tableName` and
count it in UTF-16 code units. BatchGetItem and BatchWriteItem name the key at
`RequestItems.<key>`, and the transact operations the member at
`TransactItems.<n>.member.<Op>.TableName`. Both count code points. An
operation that has no top-level TableName ignores a stray one, and a member of
the wrong JSON type is answered first. Measured in us-east-1 on 2026-12-28 and
2026-12-29, each request twice with the same answer.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig

from management_helpers import ManagementClient
from raw_signed_request import client_post
from search_vectors_wire import message, signed_post

BOUND = "Member must have length less than or equal to 1024"
KEY = {"pk": {"S": "a"}}
SMILE = "\U0001F600"


def _own_account() -> str:
    """The caller's account: on DynamoDB the test credentials' account."""
    account = os.environ.get("EXTENDDB_TEST_ACCOUNT_ID", "").strip()
    if account:
        return account
    if os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip():
        return "123456789012"
    return boto3.client("sts").get_caller_identity()["Account"]


ACCOUNT = _own_account()
LONG_ARN = f"arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/" + "x" * 1100
NAMES = {
    "1025-letters": "a" * 1025,
    "1024-letters-then-bang": "a" * 1024 + "!",
    "1025-bangs": "!" * 1025,
    "1101-with-spaces": "a b" * 367,
    "arn-of-1100-x": "arn:" + "x" * 1100,
    "own-table-arn": LONG_ARN,
}
ITEM = {
    "GetItem": {"Key": KEY},
    "PutItem": {"Item": KEY},
    "UpdateItem": {"Key": KEY},
    "DeleteItem": {"Key": KEY},
    "Query": {"KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": {":v": {"S": "a"}}},
    "Scan": {},
}
QUOTED = {
    "DescribeTable": {},
    "DeleteTable": {},
    "UpdateTable": {"BillingMode": "PAY_PER_REQUEST"},
    "CreateTable": {
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
    },
    "DescribeTimeToLive": {},
    "UpdateTimeToLive": {"TimeToLiveSpecification": {"Enabled": True, "AttributeName": "t"}},
    "DescribeContinuousBackups": {},
    "UpdateContinuousBackups": {
        "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True}
    },
    "CreateBackup": {"BackupName": "bk-name"},
    "ListBackups": {},
}
TRANSACT = {
    "TransactGetItems": ("Get", {"Key": KEY}),
    "TransactWriteItems-Put": ("Put", {"Item": KEY}),
    "TransactWriteItems-Delete": ("Delete", {"Key": KEY}),
    "TransactWriteItems-Update": (
        "Update",
        {"Key": KEY, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": {"S": "a"}}},
    ),
    "TransactWriteItems-ConditionCheck": (
        "ConditionCheck",
        {"Key": KEY, "ConditionExpression": "attribute_exists(pk)"},
    ),
}
ITEM_TEXT = f"1 validation error detected: Value at 'TableName' failed to satisfy constraint: {BOUND}"


def quoted(name: str) -> str:
    return f"1 validation error detected: Value '{name}' at 'tableName' failed to satisfy constraint: {BOUND}"


def member(location: str) -> str:
    return f"1 validation error detected: Value at '{location}' failed to satisfy constraint: {BOUND}"


def answer(operation: str, body: dict) -> tuple[int, str, str]:
    resp = signed_post(operation, body)
    return resp.status_code, resp.json().get("__type", "").split("#")[-1], message(resp)


def refused(operation: str, body: dict, text: str) -> None:
    assert answer(operation, body) == (400, "ValidationException", text)


def transact(operation: str, sub: str, extra: dict, *names: str) -> tuple[str, dict]:
    items = [{sub: {"TableName": name, **extra}} for name in names]
    return operation.split("-")[0], {"TransactItems": items}


@pytest.mark.parametrize("name", NAMES.values(), ids=NAMES.keys())
@pytest.mark.parametrize("operation", ITEM)
def test_item_operations_answer_the_member_bound_alone(operation, name):
    refused(operation, {"TableName": name, **ITEM[operation]}, ITEM_TEXT)


@pytest.mark.parametrize("name", NAMES.values(), ids=NAMES.keys())
@pytest.mark.parametrize("operation", QUOTED)
def test_other_operations_quote_the_name_with_the_member_bound(operation, name):
    refused(operation, {"TableName": name, **QUOTED[operation]}, quoted(name))


@pytest.mark.parametrize("name", NAMES.values(), ids=NAMES.keys())
def test_batch_keys_name_the_key(name):
    expected = member(f"RequestItems.{name}")
    refused("BatchGetItem", {"RequestItems": {"abc": {"Keys": [KEY]}, name: {"Keys": [KEY]}}}, expected)
    put = [{"PutRequest": {"Item": KEY}}]
    refused("BatchWriteItem", {"RequestItems": {"ab": put, name: put}}, expected)


@pytest.mark.parametrize("name", NAMES.values(), ids=NAMES.keys())
@pytest.mark.parametrize("shape", TRANSACT)
def test_transact_operations_name_the_member(shape, name):
    sub, extra = TRANSACT[shape]
    operation, body = transact(shape, sub, extra, "abc", name)
    refused(operation, body, member(f"TransactItems.1.member.{sub}.TableName"))


@pytest.mark.parametrize("operation", ["TransactGetItems", "TransactWriteItems"])
def test_transact_operations_list_each_member_over_the_bound(operation):
    sub = "Get" if operation == "TransactGetItems" else "Delete"
    long = "a" * 1025
    items = [{sub: {"TableName": n, "Key": KEY}} for n in ("abc", long, long + "z")]
    got = answer(operation, {"TransactItems": items})
    assert got[:2] == (400, "ValidationException")
    assert got[2] == (
        "2 validation errors detected: "
        f"Value at 'TransactItems.1.member.{sub}.TableName' failed to satisfy constraint: {BOUND}; "
        f"Value at 'TransactItems.2.member.{sub}.TableName' failed to satisfy constraint: {BOUND}"
    )


# The control plane counts UTF-16 code units, every other operation code points.
UNITS = {
    "513-astral": SMILE * 513,
    "1023-letters-then-astral": "a" * 1023 + SMILE,
}


@pytest.mark.parametrize("name", UNITS.values(), ids=UNITS.keys())
@pytest.mark.parametrize("operation", QUOTED)
def test_the_control_plane_counts_utf16_units(operation, name):
    refused(operation, {"TableName": name, **QUOTED[operation]}, quoted(name))


@pytest.mark.parametrize("name", UNITS.values(), ids=UNITS.keys())
@pytest.mark.parametrize("operation", ITEM)
def test_item_operations_count_code_points(operation, name):
    got = answer(operation, {"TableName": name, **ITEM[operation]})
    assert BOUND not in got[2], got


@pytest.mark.parametrize("operation", ["DescribeTable", "GetItem"])
def test_a_name_at_the_bound_goes_on_to_the_name_rules(operation):
    got = answer(operation, {"TableName": "a" * 1024, **ITEM.get(operation, {})})
    assert got[:2] == (400, "ValidationException")
    assert BOUND not in got[2], got


@pytest.mark.parametrize("name", ["a" * 1025, "a" * 1024 + "!"], ids=["letters", "bang"])
@pytest.mark.parametrize("operation", ["BatchGetItem", "BatchWriteItem", "TransactWriteItems", "TransactGetItems", "ListTables"])
def test_a_stray_top_level_name_is_ignored_where_the_operation_has_none(operation, name):
    put = [{"PutRequest": {"Item": KEY}}]
    bodies = {
        "BatchGetItem": {"RequestItems": {"oracle-1560-none": {"Keys": [KEY]}}},
        "BatchWriteItem": {"RequestItems": {"oracle-1560-none": put}},
        "TransactWriteItems": {"TransactItems": [{"Put": {"TableName": "oracle-1560-none", "Item": KEY}}]},
        "TransactGetItems": {"TransactItems": [{"Get": {"TableName": "oracle-1560-none", "Key": KEY}}]},
        "ListTables": {},
    }
    status, kind, text = answer(operation, {**bodies[operation], "TableName": name})
    assert BOUND not in text, (status, kind, text)


WRONG_TYPES = [
    ("GetItem", {"Key": "x"}),
    ("GetItem", {"Key": KEY, "ConsistentRead": "x"}),
    ("UpdateItem", {"Key": 5}),
    ("DeleteItem", {"Key": KEY, "ReturnValues": 5}),
    ("Query", {"Limit": "x"}),
    ("Scan", {"Segment": "x"}),
    ("CreateTable", {"BillingMode": 5}),
    ("UpdateTable", {"ProvisionedThroughput": "x"}),
    ("UpdateTimeToLive", {"TimeToLiveSpecification": "x"}),
    ("GetItem", {"Key": "missing field"}),
    ("GetItem", {"Key": "unknown variant"}),
    ("ListBackups", {"Limit": "x"}),
    ("ListBackups", {"BackupType": 5}),
    ("CreateBackup", {"BackupName": 5}),
    ("UpdateContinuousBackups", {"PointInTimeRecoverySpecification": "x"}),
]


@pytest.mark.parametrize(("operation", "extra"), WRONG_TYPES, ids=[f"{o}-{list(e)[0]}" for o, e in WRONG_TYPES])
@pytest.mark.parametrize("name", ["a" * 1025, "a" * 1024 + "!"], ids=["letters", "bang"])
def test_a_member_of_the_wrong_json_type_is_answered_ahead_of_the_bound(operation, extra, name):
    assert answer(operation, {"TableName": name, **extra})[:2] == (400, "SerializationException")


@pytest.mark.parametrize("items_first", [True, False], ids=["items-first", "capacity-first"])
def test_a_wrong_json_type_after_the_transact_items_is_answered_first(items_first):
    items = {"TransactItems": [{"Put": {"TableName": "a" * 1025}}]}
    capacity = {"ReturnConsumedCapacity": 5}
    body = {**items, **capacity} if items_first else {**capacity, **items}
    assert answer("TransactWriteItems", body) == (
        400,
        "SerializationException",
        "NUMBER_VALUE cannot be converted to String",
    )


@pytest.mark.parametrize("name", ["a" * 1025, "a" * 1024 + "!"], ids=["letters", "bang"])
def test_a_wrong_json_type_in_a_batch_or_transact_member_is_answered_first(name):
    for operation, body in [
        ("TransactGetItems", {"TransactItems": [{"Get": {"TableName": name, "Key": "x"}}]}),
        ("TransactWriteItems", {"TransactItems": [{"Put": {"TableName": name, "Item": "x"}}]}),
        ("BatchGetItem", {"RequestItems": {name: {"Keys": "x"}}}),
        ("BatchWriteItem", {"RequestItems": {name: "x"}}),
    ]:
        assert answer(operation, body)[:2] == (400, "SerializationException"), operation


@pytest.mark.parametrize("name", ["a" * 1025, "a" * 1024 + "!"], ids=["letters", "bang"])
def test_a_value_fault_of_another_member_does_not_join_the_bound(name):
    refused("PutItem", {"TableName": name, "Item": KEY, "ReturnValues": "BAD"}, ITEM_TEXT)
    refused("Query", {"TableName": name, "Select": "BAD", **ITEM["Query"]}, ITEM_TEXT)


@pytest.mark.parametrize("name", ["a" * 1025, "a" * 1024 + "!"], ids=["letters", "bang"])
def test_a_missing_member_or_an_unknown_variant_does_not_preempt_the_bound(name):
    refused("CreateTable", {"TableName": name, "BillingMode": "PAY_PER_REQUEST"}, quoted(name))
    refused("CreateTable", {"TableName": name, **QUOTED["CreateTable"], "BillingMode": "BAD"}, quoted(name))
    refused("UpdateTable", {"TableName": name, "BillingMode": "BAD"}, quoted(name))
    refused("UpdateTimeToLive", {"TableName": name}, quoted(name))


@pytest.mark.parametrize("region", ["us-east-1", "us-west-2"])
@pytest.mark.parametrize("operation", QUOTED)
def test_a_table_arn_of_another_account_is_refused_by_authorization(operation, region):
    arn = f"arn:aws:dynamodb:{region}:111122223333:table/" + "a" * 1000
    assert answer(operation, {"TableName": arn, **QUOTED[operation]})[:2] == (400, "AccessDeniedException")


@pytest.mark.parametrize("operation", QUOTED)
def test_a_table_arn_of_another_account_over_1600_bytes_gets_the_bound(operation):
    prefix = "arn:aws:dynamodb:us-east-1:999999999999:table/"
    for tail, expected in [
        ("a" * (1600 - len(prefix)), "AccessDeniedException"),
        ("a" * (1601 - len(prefix)), "ValidationException"),
        ("btab/foo/" + "a" * 1100, "AccessDeniedException"),
        ("a" * 1100 + "/index/", "AccessDeniedException"),
    ]:
        got = answer(operation, {"TableName": prefix + tail, **QUOTED[operation]})
        assert got[1] == expected, (tail[:12], len(prefix + tail), got[:2])
        if expected == "ValidationException":
            assert got[2] == quoted(prefix + tail)


@pytest.fixture(scope="module")
def denied_client():
    """A user in the test account that no policy allows anything."""
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    if not endpoint:
        pytest.skip("the denied caller is created through the ExtendDB management API")
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    account_id = os.environ.get("EXTENDDB_TEST_ACCOUNT_ID", "").strip()
    if not (admin_user and admin_pass and account_id):
        pytest.fail(
            "MISCONFIGURED: this test needs EXTENDDB_ADMIN_USER, EXTENDDB_ADMIN_PASSWORD "
            "and EXTENDDB_TEST_ACCOUNT_ID (set by devtools/run-tests)."
        )
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    user = f"member-bound-{uuid.uuid4().hex[:8]}"
    assert mgmt.create_user(account_id, user).status_code == 201
    try:
        resp = mgmt.create_access_key(account_id, user)
        assert resp.status_code == 201, resp.text
        creds = resp.json()
        yield boto3.client(
            "dynamodb",
            endpoint_url=endpoint,
            aws_access_key_id=creds["access_key_id"],
            aws_secret_access_key=creds["secret_access_key"],
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
            config=BotoConfig(parameter_validation=False, retries={"max_attempts": 0}),
            verify=not endpoint.startswith("https://"),
        )
    finally:
        mgmt.delete_user(account_id, user)


# Operations measured on live with a caller that the read-only role denies.
WRITES = [
    "PutItem", "UpdateItem", "DeleteItem", "CreateTable", "DeleteTable", "UpdateTable",
    "UpdateTimeToLive", "UpdateContinuousBackups", "CreateBackup",
]


def denied(client, operation: str, body: dict) -> tuple[int, str, str]:
    status, payload = client_post(client, operation, body)
    return status, payload.get("__type", "").split("#")[-1], payload.get("message", "")


@pytest.mark.parametrize("name", ["a" * 1025, "a" * 1024 + "!", "a" * 1025 + "!"], ids=["letters", "bang", "long-bang"])
def test_the_bound_is_refused_before_authorization(denied_client, name):
    for operation in WRITES:
        extra = {**ITEM, **QUOTED}[operation]
        got = denied(denied_client, operation, {"TableName": name, **extra})
        assert got[:2] == (400, "ValidationException"), (operation, got)
        assert BOUND in got[2], (operation, got)
    put = [{"PutRequest": {"Item": KEY}}]
    for operation, body in [
        ("BatchWriteItem", {"RequestItems": {name: put}}),
    ]:
        assert denied(denied_client, operation, body) == (400, "ValidationException", member(f"RequestItems.{name}"))
    for shape, (sub, extra) in TRANSACT.items():
        if sub == "Get":
            continue
        operation, body = transact(shape, sub, extra, name)
        got = denied(denied_client, operation, body)
        assert got == (400, "ValidationException", member(f"TransactItems.0.member.{sub}.TableName")), shape
