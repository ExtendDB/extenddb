# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Continuous backups and point-in-time recovery surface.

ExtendDB deliberately diverges from real DynamoDB here (see
docs/differences-from-dynamodb.md): DescribeContinuousBackups always reports
PointInTimeRecoveryStatus DISABLED, UpdateContinuousBackups refuses to enable
recovery with ContinuousBackupsUnavailableException, and
RestoreTableToPointInTime refuses every request with
PointInTimeRecoveryUnavailableException. Point-in-time recovery is not in this
release, so the server refuses a restore before it authorizes the request or
reads any table: every caller and every request shape gets the same answer.
An enable is refused only once its table is found. These tests pin that
divergence, so they run only against ExtendDB.

The request validation of DescribeContinuousBackups and of UpdateContinuousBackups,
and its order, are the service's: a missing table name member and the table
name constraints, the missing recovery specification, the RecoveryPeriodInDays
range with the missing flag, a RecoveryPeriodInDays on a disable, and
TableNotFoundException for a missing table, an enable included. The expected
texts were measured on DynamoDB, two samples each, with client-side parameter
validation off (the RecoveryPeriodInDays rows and the enable on a missing table
in us-east-1 on 9 Dec 2026).
"""

from __future__ import annotations

import os
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import ENABLE_REFUSED, RESTORE_REFUSED

pytestmark = pytest.mark.skipif(
    not os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip(),
    reason="pins ExtendDB's documented divergence: point-in-time recovery is unsupported",
)

TABLE_NAME_REQUIRED = (
    "The parameter 'TableName' is required but was not present in the request"
)
SPECIFICATION_REQUIRED = (
    "1 validation error detected: Value null at 'pointInTimeRecoverySpecification' "
    "failed to satisfy constraint: Member must not be null"
)
FLAG_REQUIRED = (
    "1 validation error detected: Value null at "
    "'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' "
    "failed to satisfy constraint: Member must not be null"
)
NAME_PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
PERIOD_AT = (
    "at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy "
    "constraint: Member must have value"
)
PERIOD_BELOW = f"1 validation error detected: Value '0' {PERIOD_AT} greater than or equal to 1"
PERIOD_ABOVE = f"1 validation error detected: Value '36' {PERIOD_AT} less than or equal to 35"
PERIOD_ON_DISABLE = (
    "Invalid Request: Cannot specify RecoveryPeriodInDays when disabling point-in-time recovery."
)
SHORT_TABLE_NAME = (
    "1 validation error detected: Value 'a' at 'tableName' failed to satisfy "
    "constraint: Member must have length greater than or equal to 3"
)
EMPTY_TABLE_NAME = (
    "2 validation errors detected: Value '' at 'tableName' failed to satisfy "
    "constraint: Member must have length greater than or equal to 3; Value '' at "
    f"'tableName' failed to satisfy constraint: {NAME_PATTERN}"
)


def _missing_name() -> str:
    return f"extenddb-missing-{uuid.uuid4().hex[:12]}"


def _error(call, **params) -> dict:
    with pytest.raises(ClientError) as excinfo:
        call(**params)
    return excinfo.value.response["Error"]


def _assert_error(call, code: str, message: str, **params) -> None:
    err = _error(call, **params)
    assert (err["Code"], err["Message"]) == (code, message), params


def _table_not_found(name: str) -> tuple[str, str]:
    return "TableNotFoundException", f"Table not found: {name}"


def test_describe_continuous_backups_reports_recovery_disabled(
    dynamodb_client, create_and_cleanup_table, unique_table_name
):
    """ContinuousBackupsStatus is ENABLED, recovery is DISABLED, no window."""
    create_and_cleanup_table()
    resp = dynamodb_client.describe_continuous_backups(TableName=unique_table_name)
    desc = resp["ContinuousBackupsDescription"]
    assert desc["ContinuousBackupsStatus"] == "ENABLED"
    pitr = desc["PointInTimeRecoveryDescription"]
    assert pitr == {"PointInTimeRecoveryStatus": "DISABLED"}


def test_enable_point_in_time_recovery_is_refused(
    dynamodb_client, create_and_cleanup_table, unique_table_name
):
    """Enabling recovery fails with the typed exception and changes nothing."""
    create_and_cleanup_table()
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.update_continuous_backups(
            TableName=unique_table_name,
            PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True},
        )
    err = excinfo.value.response["Error"]
    assert (err["Code"], err["Message"]) == ENABLE_REFUSED

    resp = dynamodb_client.describe_continuous_backups(TableName=unique_table_name)
    assert (
        resp["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"][
            "PointInTimeRecoveryStatus"
        ]
        == "DISABLED"
    )


def test_disable_point_in_time_recovery_reports_disabled(
    dynamodb_client, create_and_cleanup_table, unique_table_name
):
    """Disabling recovery that was never enabled succeeds as a no-op."""
    create_and_cleanup_table()
    resp = dynamodb_client.update_continuous_backups(
        TableName=unique_table_name,
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": False},
    )
    desc = resp["ContinuousBackupsDescription"]
    assert desc["ContinuousBackupsStatus"] == "ENABLED"
    assert desc["PointInTimeRecoveryDescription"] == {
        "PointInTimeRecoveryStatus": "DISABLED"
    }


def test_a_missing_table_on_the_continuous_backups_operations(
    dynamodb_client,
):
    """TableNotFoundException with the service's text on a describe, a
    disable and an enable, with and without RecoveryPeriodInDays on the
    enable: the table is looked up before an enable is refused."""
    missing = _missing_name()
    _assert_error(
        dynamodb_client.describe_continuous_backups,
        *_table_not_found(missing),
        TableName=missing,
    )
    _assert_error(
        dynamodb_client.update_continuous_backups,
        *_table_not_found(missing),
        TableName=missing,
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": False},
    )
    for spec in (
        {"PointInTimeRecoveryEnabled": True},
        {"PointInTimeRecoveryEnabled": True, "RecoveryPeriodInDays": 7},
    ):
        _assert_error(
            dynamodb_client.update_continuous_backups,
            *_table_not_found(missing),
            TableName=missing,
            PointInTimeRecoverySpecification=spec,
        )


def test_the_recovery_period_is_checked_before_the_table_is_looked_up(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """RecoveryPeriodInDays outside 1 to 35 fails its constraint, before a
    missing flag and in one message with it, and a disable that gives it is
    refused: on a missing table and on one that exists. An enable within the
    range is refused on a table that exists."""
    create_and_cleanup_table()
    update = dynamodb_client_no_validation.update_continuous_backups
    flag_null = FLAG_REQUIRED.removeprefix("1 validation error detected: ")
    rows = [
        ({"PointInTimeRecoveryEnabled": True, "RecoveryPeriodInDays": 0}, PERIOD_BELOW),
        ({"PointInTimeRecoveryEnabled": True, "RecoveryPeriodInDays": 36}, PERIOD_ABOVE),
        ({"PointInTimeRecoveryEnabled": False, "RecoveryPeriodInDays": 0}, PERIOD_BELOW),
        ({"PointInTimeRecoveryEnabled": False, "RecoveryPeriodInDays": 36}, PERIOD_ABOVE),
        ({"PointInTimeRecoveryEnabled": False, "RecoveryPeriodInDays": 7}, PERIOD_ON_DISABLE),
        ({"RecoveryPeriodInDays": 7}, FLAG_REQUIRED),
        (
            {"RecoveryPeriodInDays": 0},
            f"2 validation errors detected: Value '0' {PERIOD_AT} greater than or equal "
            f"to 1; {flag_null}",
        ),
    ]
    for name in (_missing_name(), unique_table_name):
        for spec, message in rows:
            _assert_error(
                update,
                "ValidationException",
                message,
                TableName=name,
                PointInTimeRecoverySpecification=spec,
            )
    for days in (1, 35):
        _assert_error(
            update,
            *ENABLE_REFUSED,
            TableName=unique_table_name,
            PointInTimeRecoverySpecification={
                "PointInTimeRecoveryEnabled": True,
                "RecoveryPeriodInDays": days,
            },
        )
    # A null period is absent: a disable answers the description.
    resp = update(
        TableName=unique_table_name,
        PointInTimeRecoverySpecification={
            "PointInTimeRecoveryEnabled": False,
            "RecoveryPeriodInDays": None,
        },
    )
    assert resp["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"] == {
        "PointInTimeRecoveryStatus": "DISABLED"
    }


def test_a_numeric_period_is_read_as_a_32_bit_integer(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """A fractional RecoveryPeriodInDays is truncated toward zero and one
    outside the 32-bit range saturates, then the 1 to 35 check names that
    value; a value read as 1 to 35 is in range, so a disable gets the
    disable refusal. On a missing table and on one that exists, enable and
    disable alike (measured on DynamoDB in us-east-1 on 9 Dec 2026)."""
    create_and_cleanup_table()
    update = dynamodb_client_no_validation.update_continuous_backups
    below = f"1 validation error detected: Value '{{}}' {PERIOD_AT} greater than or equal to 1"
    above = f"1 validation error detected: Value '{{}}' {PERIOD_AT} less than or equal to 35"
    rows = [
        (0.5, below.format(0)),
        (-0.0, below.format(0)),
        (-1.5, below.format(-1)),
        (-2147483649, below.format(-2147483648)),
        (36.5, above.format(36)),
        (1e20, above.format(2147483647)),
        (2147483648, above.format(2147483647)),
        (2**63, above.format(2147483647)),
    ]
    missing = _missing_name()
    for name in (missing, unique_table_name):
        for flag in (True, False):
            for days, message in rows:
                _assert_error(
                    update,
                    "ValidationException",
                    message,
                    TableName=name,
                    PointInTimeRecoverySpecification={
                        "PointInTimeRecoveryEnabled": flag,
                        "RecoveryPeriodInDays": days,
                    },
                )
            _assert_error(
                update,
                *(_table_not_found(name) if name == missing else ENABLE_REFUSED)
                if flag
                else ("ValidationException", PERIOD_ON_DISABLE),
                TableName=name,
                PointInTimeRecoverySpecification={
                    "PointInTimeRecoveryEnabled": flag,
                    "RecoveryPeriodInDays": 35.5,
                },
            )


def test_a_period_that_is_not_a_number_is_a_serialization_error(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """A string, boolean, list or map RecoveryPeriodInDays is
    SerializationException, before the TableName and flag checks and the
    table lookup (measured on DynamoDB in us-east-1 on 9 Dec 2026)."""
    create_and_cleanup_table()
    update = dynamodb_client_no_validation.update_continuous_backups
    rows = [
        ("7", "STRING_VALUE cannot be converted to Integer"),
        (True, "TRUE_VALUE cannot be converted to Integer"),
        (False, "FALSE_VALUE cannot be converted to Integer"),
        ({}, "Start of structure or map found where not expected"),
    ]
    for days, message in rows:
        for name, flag in ((_missing_name(), True), (unique_table_name, False), ("a", True)):
            err = _error(
                update,
                TableName=name,
                PointInTimeRecoverySpecification={
                    "PointInTimeRecoveryEnabled": flag,
                    "RecoveryPeriodInDays": days,
                },
            )
            assert (err["Code"], err.get("Message", "")) == ("SerializationException", message), (
                name,
                days,
            )
    err = _error(
        update,
        TableName=unique_table_name,
        PointInTimeRecoverySpecification={"RecoveryPeriodInDays": [7]},
    )
    assert (err["Code"], err.get("Message", "")) == ("SerializationException", ""), err


def test_the_table_name_is_checked_before_an_enable(dynamodb_client_no_validation):
    """A TableName below the model's length fails its constraint on an
    enable, with or without a bad RecoveryPeriodInDays: the name is checked
    before the specification and the refusal."""
    for spec in (
        {"PointInTimeRecoveryEnabled": True},
        {"PointInTimeRecoveryEnabled": True, "RecoveryPeriodInDays": 0},
    ):
        _assert_error(
            dynamodb_client_no_validation.update_continuous_backups,
            "ValidationException",
            SHORT_TABLE_NAME,
            TableName="a",
            PointInTimeRecoverySpecification=spec,
        )


def test_the_recovery_specification_is_required_before_the_table_is_looked_up(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """A missing specification is refused for a missing table too, so it is
    checked first; an empty one names its missing flag."""
    create_and_cleanup_table()
    update = dynamodb_client_no_validation.update_continuous_backups
    for name in (_missing_name(), unique_table_name):
        _assert_error(update, "ValidationException", SPECIFICATION_REQUIRED, TableName=name)
    _assert_error(
        update,
        "ValidationException",
        FLAG_REQUIRED,
        TableName=unique_table_name,
        PointInTimeRecoverySpecification={},
    )


def test_a_missing_table_name_member_is_the_required_parameter_text(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """No TableName on a describe or a disable: the service's text. A null
    TableName is missing too, and another JSON type is a SerializationException
    (type only, #1012), sent by hand since botocore refuses it. An enable with
    such a TableName gets the SerializationException too, because the server
    refuses an enable only once its table is found."""
    from test_vector_index_query_scan import _error_message, _signed_post

    create_and_cleanup_table()
    client = dynamodb_client_no_validation
    _assert_error(
        client.describe_continuous_backups, "ValidationException", TABLE_NAME_REQUIRED
    )
    _assert_error(
        client.update_continuous_backups,
        "ValidationException",
        TABLE_NAME_REQUIRED,
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": False},
    )
    describe, ser = "DescribeContinuousBackups", "SerializationException"
    disable = {"PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": False}}
    rows = [(describe, {"TableName": name}, ser, None) for name in (5, True, {}, [], 5.5)]
    rows += [(describe, {"TableName": None}, "ValidationException", TABLE_NAME_REQUIRED),
             ("UpdateContinuousBackups", {"TableName": 5, **disable}, ser, None)]
    # No specification, and an enable. DynamoDB answers both with a
    # SerializationException (measured on 3 Dec 2026).
    enable = {"PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True}}
    rows += [("UpdateContinuousBackups", {"TableName": 5}, ser, None),
             ("UpdateContinuousBackups", {"TableName": 5, **enable}, ser, None)]
    for operation, body, code, message in rows:
        resp = _signed_post(operation, body)
        assert resp.status_code == 400, (operation, body, resp.text)
        assert resp.json()["__type"].endswith("#" + code), (operation, body, resp.text)
        if message is not None:
            assert _error_message(resp) == message, (operation, body, resp.text)


def test_an_empty_table_name_is_refused_before_the_table_is_looked_up(
    dynamodb_client_no_validation,
):
    """An empty TableName fails the length and pattern constraints on a
    describe and a disable (M335 probes 56 and 57), before any table is
    looked up."""
    client = dynamodb_client_no_validation
    _assert_error(
        client.describe_continuous_backups,
        "ValidationException",
        EMPTY_TABLE_NAME,
        TableName="",
    )
    _assert_error(
        client.update_continuous_backups,
        "ValidationException",
        EMPTY_TABLE_NAME,
        TableName="",
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": False},
    )


def test_the_recovery_flag_as_the_string_false_disables(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """PointInTimeRecoveryEnabled given as the JSON string "false" is taken as
    false: 200 with the description (M335 probe 54)."""
    create_and_cleanup_table()
    resp = dynamodb_client_no_validation.update_continuous_backups(
        TableName=unique_table_name,
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": "false"},
    )
    assert resp["ContinuousBackupsDescription"] == {
        "ContinuousBackupsStatus": "ENABLED",
        "PointInTimeRecoveryDescription": {"PointInTimeRecoveryStatus": "DISABLED"},
    }


def test_every_restore_gets_the_refusal(
    dynamodb_client, dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    """Every RestoreTableToPointInTime gets the same refusal: an existing
    source, a missing one, an index ARN, a source named twice or not at all,
    no target, bad names and bad time members."""
    create_and_cleanup_table()
    table_arn = dynamodb_client.describe_table(TableName=unique_table_name)["Table"][
        "TableArn"
    ]
    prefix = table_arn[: -len(unique_table_name)]
    target = f"{unique_table_name}-restored"
    missing = _missing_name()
    shapes = [
        {"SourceTableName": unique_table_name, "TargetTableName": target,
         "UseLatestRestorableTime": True},
        {"SourceTableArn": table_arn, "TargetTableName": target,
         "RestoreDateTime": 1_700_000_000},
        {"SourceTableName": missing, "TargetTableName": target, "UseLatestRestorableTime": True},
        {"SourceTableArn": prefix + missing, "TargetTableName": target,
         "UseLatestRestorableTime": True},
        {"SourceTableArn": f"{table_arn}/index/gsi1", "TargetTableName": target},
        {"SourceTableName": unique_table_name, "SourceTableArn": table_arn,
         "TargetTableName": target, "UseLatestRestorableTime": True},
        {"TargetTableName": target, "UseLatestRestorableTime": True},
        {"SourceTableName": unique_table_name, "UseLatestRestorableTime": True},
        {"SourceTableName": "", "TargetTableName": target, "UseLatestRestorableTime": True},
        {"SourceTableName": f"arn:aws:dynamodb:us-east-1:123456789012:table/{missing}",
         "TargetTableName": target, "UseLatestRestorableTime": True},
        {"SourceTableName": unique_table_name, "TargetTableName": target},
        {"SourceTableName": unique_table_name, "TargetTableName": target,
         "UseLatestRestorableTime": True, "RestoreDateTime": 1_700_000_000},
        {"SourceTableName": unique_table_name, "TargetTableName": unique_table_name,
         "UseLatestRestorableTime": True},
    ]
    restore = dynamodb_client_no_validation.restore_table_to_point_in_time
    for params in shapes:
        _assert_error(restore, *RESTORE_REFUSED, **params)
