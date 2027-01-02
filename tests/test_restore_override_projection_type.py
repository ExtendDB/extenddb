# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""RestoreTableFromBackup refuses a `ProjectionType` outside its set in an
index override with a ValidationException that names the member path.

Each row is DynamoDB's answer, measured in us-east-1 on 25 Dec 2026, each
request twice with the same answer. The restore names a backup that does not
exist: the service lists these clauses before it reads the backup. A
`ProvisionedThroughputOverride` member below 1 comes first, then the
`BillingModeOverride` clause, then the LSI overrides, then the GSI
overrides. A `TargetTableName` of bad length, a missing one and a
`BackupArn` that is not an ARN are answered alone before them, and a
PROVISIONED override without throughput after them. A member of the wrong
JSON type answers first. Sent signed by hand, so that botocore sends every
value as written.
"""

from __future__ import annotations

import uuid

import pytest

from test_backup_restore_fidelity import _cleanup, _error, _signed, _simple_source

SET = "failed to satisfy constraint: Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]"
BILLING = (
    "Value 'BOGUS' at 'billingModeOverride' failed to satisfy constraint: "
    "Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]"
)
LENGTH = "TableName must be at least 3 characters long and at most 255 characters long"
THROUGHPUT = (
    "Value '0' at 'provisionedThroughputOverride.{}CapacityUnits' failed to satisfy "
    "constraint: Member must have value greater than or equal to 1"
)


def gsi(projection_type, name: str = "gsi1") -> dict:
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": projection_type},
    }


def lsi(projection_type) -> dict:
    return {
        "IndexName": "lsi1",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                      {"AttributeName": "l", "KeyType": "RANGE"}],
        "Projection": {"ProjectionType": projection_type},
    }


def clause(value: str, path: str) -> str:
    return f"Value '{value}' at '{path}.1.member.projection.projectionType' {SET}"


GSI_PATH = "globalSecondaryIndexOverride"
LSI_PATH = "localSecondaryIndexOverride"

# (id, override members, the message after "N validation error(s) detected: ")
CLAUSES = [
    ("gsi-lower-case", {"GlobalSecondaryIndexOverride": [gsi("all")]}, [clause("all", GSI_PATH)]),
    ("gsi-empty", {"GlobalSecondaryIndexOverride": [gsi("")]}, [clause("", GSI_PATH)]),
    (
        "gsi-every-attribute",
        {"GlobalSecondaryIndexOverride": [gsi("EVERY_ATTRIBUTE")]},
        [clause("EVERY_ATTRIBUTE", GSI_PATH)],
    ),
    ("lsi-lower-case", {"LocalSecondaryIndexOverride": [lsi("all")]}, [clause("all", LSI_PATH)]),
    ("lsi-empty", {"LocalSecondaryIndexOverride": [lsi("")]}, [clause("", LSI_PATH)]),
    (
        "lsi-before-gsi",
        {"GlobalSecondaryIndexOverride": [gsi("all")],
         "LocalSecondaryIndexOverride": [lsi("keys_only")]},
        [clause("keys_only", LSI_PATH), clause("all", GSI_PATH)],
    ),
    (
        "billing-first",
        {"BillingModeOverride": "BOGUS", "GlobalSecondaryIndexOverride": [gsi("all")],
         "LocalSecondaryIndexOverride": [lsi("x")]},
        [BILLING, clause("x", LSI_PATH), clause("all", GSI_PATH)],
    ),
    (
        "throughput-first",
        {"BillingModeOverride": "BOGUS",
         "ProvisionedThroughputOverride": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0},
         "GlobalSecondaryIndexOverride": [gsi("x")], "LocalSecondaryIndexOverride": [lsi("y")]},
        [THROUGHPUT.format("write"), THROUGHPUT.format("read"), BILLING,
         clause("y", LSI_PATH), clause("x", GSI_PATH)],
    ),
    (
        "read-throughput",
        {"ProvisionedThroughputOverride": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 5},
         "GlobalSecondaryIndexOverride": [gsi("x")]},
        [THROUGHPUT.format("read"), clause("x", GSI_PATH)],
    ),
    (
        "before-provisioned-without-throughput",
        {"BillingModeOverride": "PROVISIONED", "GlobalSecondaryIndexOverride": [gsi("x")]},
        [clause("x", GSI_PATH)],
    ),
    (
        "a-null-entry-is-skipped",
        {"GlobalSecondaryIndexOverride": [None, gsi("x", "gsi2")]},
        [f"Value 'x' at '{GSI_PATH}.2.member.projection.projectionType' {SET}"],
    ),
    *[
        (
            f"read-throughput-{tag}",
            {"BillingModeOverride": "PROVISIONED",
             "ProvisionedThroughputOverride": {"ReadCapacityUnits": sent, "WriteCapacityUnits": 5},
             "GlobalSecondaryIndexOverride": [gsi("all")]},
            [THROUGHPUT.format("read").replace("'0'", f"'{named}'"), clause("all", GSI_PATH)],
        )
        for tag, sent, named in (("half", 0.5, "0"), ("zero-point", 0.0, "0"),
                                 ("minus-one-and-a-half", -1.5, "-1"),
                                 ("past-the-range", -1e30, "-9223372036854775808"))
    ],
    (
        "second-entry",
        {"GlobalSecondaryIndexOverride": [gsi("ALL"), gsi("x", "gsi2")]},
        [f"Value 'x' at '{GSI_PATH}.2.member.projection.projectionType' {SET}"],
    ),
]


@pytest.fixture(scope="module")
def missing_backup(dynamodb_client):
    """A backup ARN of the caller's account that names no backup."""
    source = f"restore-pt-{uuid.uuid4().hex[:10]}"
    try:
        _simple_source(dynamodb_client, source)
        arn = dynamodb_client.describe_table(TableName=source)["Table"]["TableArn"]
        yield arn + "/backup/01700000000000-abcdef12"
    finally:
        _cleanup(dynamodb_client, None, source)


def restore(body: dict) -> tuple[int, tuple[str, str]]:
    resp = _signed("RestoreTableFromBackup", body)
    return resp.status_code, _error(resp)


@pytest.mark.parametrize(("members", "clauses"), [r[1:] for r in CLAUSES], ids=[r[0] for r in CLAUSES])
def test_a_projection_type_outside_its_set_is_named(missing_backup, members, clauses):
    count = f"{len(clauses)} validation error{'' if len(clauses) == 1 else 's'} detected: "
    body = {"TargetTableName": f"restore-pt-{uuid.uuid4().hex[:10]}", "BackupArn": missing_backup,
            **members}
    assert restore(body) == (400, ("ValidationException", count + "; ".join(clauses)))


@pytest.mark.parametrize(
    ("members", "message"),
    [
        ({"TargetTableName": "a" * 256}, LENGTH),
        ({"TargetTableName": None}, "The parameter 'TableName' is required but was not present in "
                                    "the request"),
        ({"BackupArn": "nope"}, "Invalid Backup ARN"),
    ],
    ids=["target-name-of-256", "target-name-missing", "backup-arn-not-an-arn"],
)
def test_the_target_name_and_the_arn_shape_come_first(missing_backup, members, message):
    body = {"TargetTableName": f"restore-pt-{uuid.uuid4().hex[:10]}", "BackupArn": missing_backup,
            "GlobalSecondaryIndexOverride": [gsi("x")], **members}
    body = {k: v for k, v in body.items() if v is not None}
    assert restore(body) == (400, ("ValidationException", message))


def test_a_bad_billing_mode_comes_after_a_short_target_name(missing_backup):
    body = {"TargetTableName": "ab", "BackupArn": missing_backup, "BillingModeOverride": "BOGUS"}
    assert restore(body) == (400, ("ValidationException", LENGTH))


@pytest.mark.parametrize(
    ("members", "message"),
    [
        ({"TargetTableName": "ab"}, LENGTH),
        ({"BackupArn": "nope"}, "Invalid Backup ARN"),
    ],
    ids=["target-name-of-2", "backup-arn-not-an-arn"],
)
def test_provisioned_without_throughput_comes_after_the_names(missing_backup, members, message):
    body = {"TargetTableName": f"restore-pt-{uuid.uuid4().hex[:10]}", "BackupArn": missing_backup,
            "BillingModeOverride": "PROVISIONED", **members}
    assert restore(body) == (400, ("ValidationException", message))


@pytest.mark.parametrize(
    "members",
    [
        {"GlobalSecondaryIndexOverride": [gsi("x")], "SSESpecificationOverride": {"Enabled": 5}},
        {"BillingModeOverride": "BOGUS", "SSESpecificationOverride": {"Enabled": 5}},
        {"BillingModeOverride": "BOGUS", "ProvisionedThroughputOverride": "zz"},
        {"GlobalSecondaryIndexOverride": [gsi("x")],
         "ProvisionedThroughputOverride": {"ReadCapacityUnits": "zz", "WriteCapacityUnits": 1}},
    ],
    ids=["sse-enabled-number", "billing-and-sse-enabled-number", "throughput-string",
         "read-units-string"],
)
def test_a_member_of_the_wrong_type_comes_first(missing_backup, members):
    body = {"TargetTableName": f"restore-pt-{uuid.uuid4().hex[:10]}", "BackupArn": missing_backup,
            **members}
    status, (error, _) = restore(body)
    assert (status, error) == (400, "SerializationException")
