// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    NO_RESTORE_TIME, SOURCE_NAMED_TWICE, TABLE_NAME_REQUIRED, TWO_RESTORE_TIMES,
    check_restore_time_members, default_continuous_backups_description,
    pitr_restore_unavailable_error, pitr_unsupported_error, point_in_time_recovery_enabled,
    recovery_period, refuse_before_authorization, restore_source_table_name, table_name_member,
};
use super::{check_restore_table_name, check_table_name};
use extenddb_core::error::DynamoDbError;
use serde_json::json;

const P: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/";

/// The message of every point-in-time recovery refusal.
const REFUSAL: &str = "Point-in-time recovery is not supported by this storage backend";

/// The model's table name length bounds, the deployment default.
const BOUNDS: (usize, usize) = (3, 255);

/// The specification's flag, with the period read as the handler reads it.
fn enabled(body: &serde_json::Value) -> Result<bool, DynamoDbError> {
    point_in_time_recovery_enabled(body, recovery_period(body)?)
}

fn validation_message(result: Result<impl std::fmt::Debug, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

/// The description reports continuous backups ENABLED (the service reports
/// this unconditionally) with point-in-time recovery DISABLED, and omits
/// both restorable-time fields on the wire: a disabled recovery has no
/// window, so serializing the members as null would diverge from the
/// service, which drops them entirely.
#[test]
fn the_continuous_backups_description_is_enabled_with_recovery_disabled() {
    let desc = default_continuous_backups_description();
    let wire = serde_json::to_value(&desc).expect("serializes");
    assert_eq!(wire["ContinuousBackupsStatus"], "ENABLED");
    let pitr = &wire["PointInTimeRecoveryDescription"];
    assert_eq!(pitr["PointInTimeRecoveryStatus"], "DISABLED");
    assert_eq!(
        pitr.as_object().map(serde_json::Map::len),
        Some(1),
        "a disabled recovery reports its status and nothing else: {pitr}"
    );
}

/// The enable refusal is the typed exception the service models on
/// `UpdateContinuousBackups`, on HTTP 400, under the standard `DynamoDB`
/// wire prefix, with a message naming the reason.
#[test]
fn the_enable_refusal_is_the_typed_continuous_backups_exception() {
    let err = pitr_unsupported_error();
    assert_eq!(err.status_code(), 400);
    assert_eq!(
        err.full_error_type(),
        "com.amazonaws.dynamodb.v20120810#ContinuousBackupsUnavailableException"
    );
    assert_eq!(err.message(), REFUSAL);
}

/// The restore refusal is the typed exception the service models on
/// `RestoreTableToPointInTime`, distinct from the enable refusal, with the
/// message of every point-in-time recovery refusal.
#[test]
fn the_restore_refusal_is_the_typed_point_in_time_recovery_exception() {
    let err = pitr_restore_unavailable_error();
    assert_eq!(err.status_code(), 400);
    assert_eq!(
        err.full_error_type(),
        "com.amazonaws.dynamodb.v20120810#PointInTimeRecoveryUnavailableException"
    );
    assert_eq!(err.message(), REFUSAL);
}

/// Before authorization, every restore is refused, whatever the request
/// names; an enable, a disable, a malformed specification and every other
/// operation go on to authorization.
#[test]
fn a_restore_is_refused_before_authorization() {
    let restores = [
        json!({}),
        json!({"SourceTableName": "Music", "TargetTableName": "Copy", "UseLatestRestorableTime": true}),
        json!({"SourceTableArn": "arn:aws:dynamodb:us-east-1:123456789012:table/Music/index/g",
               "TargetTableName": "Copy"}),
    ];
    for body in &restores {
        let err = refuse_before_authorization("RestoreTableToPointInTime").expect("refused");
        assert_eq!(
            err.full_error_type(),
            "com.amazonaws.dynamodb.v20120810#PointInTimeRecoveryUnavailableException",
            "{body}"
        );
        assert_eq!(err.message(), REFUSAL, "{body}");
    }
    let passed = [
        (
            "UpdateContinuousBackups",
            json!({"TableName": "Music",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": true}}),
        ),
        (
            "UpdateContinuousBackups",
            json!({"TableName": "Music",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": "true",
                                                 "RecoveryPeriodInDays": 7}}),
        ),
        (
            "UpdateContinuousBackups",
            json!({"TableName": "Music",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": false}}),
        ),
        ("UpdateContinuousBackups", json!({"TableName": "Music"})),
        (
            "UpdateContinuousBackups",
            json!({"TableName": "Music",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": 1}}),
        ),
        (
            "UpdateContinuousBackups",
            json!({"TableName": "Music",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": "TRUE"}}),
        ),
        ("DescribeContinuousBackups", json!({"TableName": "Music"})),
        (
            "ExportTableToPointInTime",
            json!({"TableArn": "arn:aws:dynamodb:us-east-1:123456789012:table/Music"}),
        ),
        ("RestoreTableFromBackup", json!({"TargetTableName": "Copy"})),
    ];
    for (operation, body) in &passed {
        assert!(
            refuse_before_authorization(operation).is_none(),
            "{operation} {body}"
        );
    }
}

/// A missing table name member is the service's routing text, not the model
/// validation text other backup operations give.
#[test]
fn a_missing_table_name_is_the_services_required_parameter_text() {
    assert_eq!(
        TABLE_NAME_REQUIRED,
        "The parameter 'TableName' is required but was not present in the request"
    );
    for body in [
        json!({}),
        json!({ "TableName": null }),
        json!({ "TableName": 7 }),
    ] {
        assert_eq!(
            validation_message(table_name_member(&body, "TableName")),
            TABLE_NAME_REQUIRED,
            "{body}"
        );
    }
    assert_eq!(
        table_name_member(&json!({ "TableName": "Music" }), "TableName").unwrap(),
        "Music"
    );
}

/// The specification and its flag are required; the service names the
/// missing one by its model path.
#[test]
fn the_recovery_specification_and_its_flag_are_required() {
    for body in [
        json!({ "TableName": "t" }),
        json!({ "TableName": "t", "PointInTimeRecoverySpecification": null }),
    ] {
        assert_eq!(
            validation_message(enabled(&body)),
            "1 validation error detected: Value null at 'pointInTimeRecoverySpecification' \
             failed to satisfy constraint: Member must not be null",
            "{body}"
        );
    }
    for spec in [json!({}), json!({ "PointInTimeRecoveryEnabled": null })] {
        let body = json!({ "TableName": "t", "PointInTimeRecoverySpecification": spec });
        assert_eq!(
            validation_message(enabled(&body)),
            "1 validation error detected: Value null at \
             'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' \
             failed to satisfy constraint: Member must not be null",
            "{body}"
        );
    }
    for flag in [true, false] {
        let body = json!({
            "TableName": "t",
            "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": flag },
        });
        assert_eq!(enabled(&body).unwrap(), flag);
    }
}

/// `RecoveryPeriodInDays` outside 1 to 35 fails its constraint, before a
/// missing flag and in one message with it; a numeric period on a disable is
/// refused; a null period is absent (measured on DynamoDB in us-east-1 on
/// 9 Dec 2026, two samples each).
#[test]
fn the_recovery_period_is_checked_with_the_flag() {
    let at = "at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy \
              constraint: Member must have value";
    let flag_null = "Value null at 'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' \
                     failed to satisfy constraint: Member must not be null";
    let on_disable = "Invalid Request: Cannot specify RecoveryPeriodInDays when disabling point-in-time recovery.";
    let rows = [
        (
            json!({"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": 0}),
            format!("1 validation error detected: Value '0' {at} greater than or equal to 1"),
        ),
        (
            json!({"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": 36}),
            format!("1 validation error detected: Value '36' {at} less than or equal to 35"),
        ),
        (
            json!({"PointInTimeRecoveryEnabled": false, "RecoveryPeriodInDays": 0}),
            format!("1 validation error detected: Value '0' {at} greater than or equal to 1"),
        ),
        (
            json!({"PointInTimeRecoveryEnabled": false, "RecoveryPeriodInDays": 36}),
            format!("1 validation error detected: Value '36' {at} less than or equal to 35"),
        ),
        (
            json!({"RecoveryPeriodInDays": 0}),
            format!(
                "2 validation errors detected: Value '0' {at} greater than or equal to 1; {flag_null}"
            ),
        ),
        (
            json!({"RecoveryPeriodInDays": 7}),
            format!("1 validation error detected: {flag_null}"),
        ),
        (
            json!({"PointInTimeRecoveryEnabled": false, "RecoveryPeriodInDays": 7}),
            on_disable.to_owned(),
        ),
        (
            json!({"PointInTimeRecoveryEnabled": false, "RecoveryPeriodInDays": 35}),
            on_disable.to_owned(),
        ),
        (
            json!({"PointInTimeRecoveryEnabled": "false", "RecoveryPeriodInDays": 7}),
            on_disable.to_owned(),
        ),
    ];
    for (spec, expected) in rows {
        let body = json!({ "TableName": "t", "PointInTimeRecoverySpecification": spec });
        assert_eq!(validation_message(enabled(&body)), expected, "{body}");
    }
    for (spec, expected) in [
        (
            json!({"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": 1}),
            true,
        ),
        (
            json!({"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": 35}),
            true,
        ),
        (
            json!({"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": null}),
            true,
        ),
        (
            json!({"PointInTimeRecoveryEnabled": false, "RecoveryPeriodInDays": null}),
            false,
        ),
    ] {
        let body = json!({ "TableName": "t", "PointInTimeRecoverySpecification": spec });
        assert_eq!(enabled(&body).unwrap(), expected, "{body}");
    }
}

/// A numeric period is read as the service reads it: truncated toward zero,
/// then saturated to the 32-bit range, and named by that value; a value read
/// as 1 to 35 is in range, also on a disable (measured on DynamoDB in
/// us-east-1 on 9 Dec 2026, two samples each, enable and disable alike).
#[test]
fn a_numeric_period_is_read_as_a_32_bit_integer() {
    let at = "at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy \
              constraint: Member must have value";
    let below = |v: &str| {
        format!("1 validation error detected: Value '{v}' {at} greater than or equal to 1")
    };
    let above =
        |v: &str| format!("1 validation error detected: Value '{v}' {at} less than or equal to 35");
    let rows = [
        ("0.5", below("0")),
        ("0.99", below("0")),
        ("-0", below("0")),
        ("-0.0", below("0")),
        ("-0.5", below("0")),
        ("-1.5", below("-1")),
        ("-2147483648", below("-2147483648")),
        ("-2147483649", below("-2147483648")),
        ("-9223372036854775809", below("-2147483648")),
        ("36.0", above("36")),
        ("36.5", above("36")),
        ("100.5", above("100")),
        ("1000.0", above("1000")),
        ("1e20", above("2147483647")),
        ("1e30", above("2147483647")),
        ("2147483647", above("2147483647")),
        ("2147483648", above("2147483647")),
        ("9223372036854775808", above("2147483647")),
    ];
    let on_disable = "Invalid Request: Cannot specify RecoveryPeriodInDays when disabling point-in-time recovery.";
    for flag in [true, false] {
        for (days, expected) in &rows {
            let body: serde_json::Value = serde_json::from_str(&format!(
                r#"{{"TableName":"t","PointInTimeRecoverySpecification":{{"PointInTimeRecoveryEnabled":{flag},"RecoveryPeriodInDays":{days}}}}}"#
            ))
            .expect("parses");
            assert_eq!(&validation_message(enabled(&body)), expected, "{body}");
        }
        for days in ["1", "1.0", "1e1", "35", "35.5", "35.9"] {
            let body: serde_json::Value = serde_json::from_str(&format!(
                r#"{{"TableName":"t","PointInTimeRecoverySpecification":{{"PointInTimeRecoveryEnabled":{flag},"RecoveryPeriodInDays":{days}}}}}"#
            ))
            .expect("parses");
            if flag {
                assert!(enabled(&body).unwrap(), "{body}");
            } else {
                assert_eq!(validation_message(enabled(&body)), on_disable, "{body}");
            }
        }
    }
}

/// A period that is not a number is the service's `SerializationException`,
/// whatever else the request holds; absent, null and numeric periods pass
/// (measured on DynamoDB in us-east-1 on 9 Dec 2026, two samples each).
#[test]
fn a_period_that_is_not_a_number_is_a_serialization_error() {
    let rows = [
        (json!("7"), "STRING_VALUE cannot be converted to Integer"),
        (json!("x"), "STRING_VALUE cannot be converted to Integer"),
        (json!(true), "TRUE_VALUE cannot be converted to Integer"),
        (json!(false), "FALSE_VALUE cannot be converted to Integer"),
        (json!([7]), ""),
        (json!([]), ""),
        (
            json!({"a": 1}),
            "Start of structure or map found where not expected",
        ),
        (
            json!({}),
            "Start of structure or map found where not expected",
        ),
    ];
    for (days, expected) in rows {
        for body in [
            json!({"TableName": "t", "PointInTimeRecoverySpecification":
                   {"PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": days}}),
            json!({"TableName": "a", "PointInTimeRecoverySpecification":
                   {"PointInTimeRecoveryEnabled": false, "RecoveryPeriodInDays": days}}),
            json!({"PointInTimeRecoverySpecification": {"RecoveryPeriodInDays": days}}),
        ] {
            match recovery_period(&body).map(|_| ()) {
                Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, expected, "{body}"),
                other => panic!("expected SerializationException, got {other:?} for {body}"),
            }
        }
    }
    for body in [
        json!({"TableName": "t"}),
        json!({"PointInTimeRecoverySpecification": "x"}),
        json!({"PointInTimeRecoverySpecification": {"RecoveryPeriodInDays": null}}),
        json!({"PointInTimeRecoverySpecification": {"RecoveryPeriodInDays": 0.5}}),
    ] {
        assert!(recovery_period(&body).map(|_| ()).is_ok(), "{body}");
    }
}

/// The flag given as the JSON string `"true"` or `"false"` is taken as the
/// boolean: the service answers 200 for `"false"` (M335 probe 54). Any other
/// value that is not a boolean is refused as a missing flag.
#[test]
fn the_recovery_flag_as_a_true_or_false_string_is_the_boolean() {
    for (flag, expected) in [("true", true), ("false", false)] {
        let body = json!({
            "TableName": "t",
            "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": flag },
        });
        assert_eq!(enabled(&body).unwrap(), expected, "{flag}");
    }
    for flag in [
        json!("TRUE"),
        json!("yes"),
        json!("FALSE"),
        json!("no"),
        json!(""),
        json!(1),
        json!([true]),
    ] {
        let body = json!({
            "TableName": "t",
            "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": flag },
        });
        assert_eq!(
            validation_message(enabled(&body)),
            "1 validation error detected: Value null at \
             'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' \
             failed to satisfy constraint: Member must not be null",
            "{body}"
        );
    }
}

/// `TableName` on the two continuous-backups operations takes the model's
/// constraints before the table is looked up: an empty name fails both, in
/// the service's text (M335 probes 56 and 57). A name that starts with
/// `arn:` is left to the lookup.
#[test]
fn the_table_name_takes_the_models_constraints_before_the_lookup() {
    assert_eq!(
        validation_message(check_table_name("", BOUNDS)),
        "2 validation errors detected: Value '' at 'tableName' failed to satisfy \
         constraint: Member must have length greater than or equal to 3; Value '' at \
         'tableName' failed to satisfy constraint: Member must satisfy regular expression \
         pattern: [a-zA-Z0-9_.-]+"
    );
    assert_eq!(
        validation_message(check_table_name("ab", BOUNDS)),
        "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy \
         constraint: Member must have length greater than or equal to 3"
    );
    assert_eq!(
        validation_message(check_table_name("a b", BOUNDS)),
        "1 validation error detected: Value 'a b' at 'tableName' failed to satisfy \
         constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
    );
    // The deployment's bounds, as CreateTable and CreateBackup take them.
    assert_eq!(
        validation_message(check_table_name("abcd", (5, 10))),
        "1 validation error detected: Value 'abcd' at 'tableName' failed to satisfy \
         constraint: Member must have length greater than or equal to 5"
    );
    assert_eq!(
        validation_message(check_table_name("", (0, 10))),
        "1 validation error detected: Value '' at 'tableName' failed to satisfy \
         constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
    );
    for ok in [
        "Music",
        "a.b-c_D",
        &format!("{P}Music"),
        &format!("{P}Music/index/i"),
    ] {
        assert!(check_table_name(ok, BOUNDS).is_ok(), "{ok}");
    }
}

/// A table that `describe_table` does not find is `TableNotFoundException`
/// `Table not found: <name>` on `DescribeContinuousBackups` and on an enable
/// and a disable of `UpdateContinuousBackups`: with the engine's
/// `TableNotFound`, and with a backend's own `ResourceNotFoundException`.
#[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
#[tokio::test]
async fn a_table_the_backend_does_not_find_is_table_not_found() {
    use std::sync::Arc;

    use extenddb_storage::error::StorageError;

    use super::{handle_describe_continuous_backups, handle_update_continuous_backups};
    use crate::backup::tests::Fake;

    let update = |enabled: bool| {
        json!({
            "TableName": "Music",
            "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": enabled },
        })
    };
    let backend_not_found = StorageError::Service(DynamoDbError::ResourceNotFoundException(
        "Requested resource not found".to_owned(),
    ));
    for read_error in [None, Some(backend_not_found)] {
        // The double has no tables, so `describe_table` answers
        // `TableNotFound`, or `read_error` when it is set.
        let ctx = || {
            let fake = Arc::new(Fake::default());
            *fake.describe_error.lock().unwrap() = read_error.clone();
            crate::test_context::context_on(fake, "123456789012")
        };
        let answers = [
            handle_describe_continuous_backups(json!({ "TableName": "Music" }), &ctx()).await,
            handle_update_continuous_backups(update(true), &ctx()).await,
            handle_update_continuous_backups(update(false), &ctx()).await,
        ];
        for got in answers {
            match got {
                Err(DynamoDbError::TableNotFoundException(m)) => {
                    assert_eq!(m, "Table not found: Music", "{read_error:?}");
                }
                other => panic!("{read_error:?}: expected TableNotFoundException, got {other:?}"),
            }
        }
    }
}

/// `SourceTableName` on the restore: a length outside the bounds is the
/// service's "TableName must be at least ..." text (M335 probe 58, an empty
/// name), and a name that fails the pattern is the model's constraint text at
/// `sourceTableName` (probe 46, a table ARN as the name). Both come after
/// the member checks and before the lookup. `TargetTableName` takes the same
/// checks at its own path. The length counts UTF-16 code units, and the
/// member constraints count characters (measured on DynamoDB on 20 Nov 2026).
#[test]
fn the_restore_source_name_is_checked_for_length_then_pattern() {
    let length = "TableName must be at least 3 characters long and at most 255 characters long";
    for name in [String::new(), "ab".to_owned(), "x".repeat(256)] {
        assert_eq!(
            validation_message(check_restore_table_name(&name, "sourceTableName", BOUNDS)),
            length,
            "{name:?}"
        );
        assert_eq!(
            validation_message(restore_source_table_name(
                &json!({ "SourceTableName": name }),
                BOUNDS
            )),
            length,
            "{name:?}"
        );
    }
    let e = "\u{1F600}";
    let target = |name: &str| check_restore_table_name(name, "targetTableName", BOUNDS);
    for name in ["a*".into(), e.into(), "\u{e9}\u{e9}".into(), e.repeat(128)] {
        assert_eq!(validation_message(target(&name)), length, "{name:?}");
    }
    let at = |name: &str, c: &str| {
        format!("Value '{name}' at 'targetTableName' failed to satisfy constraint: {c}")
    };
    let one = |name: &str, c: &str| format!("1 validation error detected: {}", at(name, c));
    let short = "Member must have length greater than or equal to 3";
    let pattern = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
    let (two, wide) = (e.repeat(2), e.repeat(64));
    let both = format!(
        "2 validation errors detected: {}; {}",
        at(&two, short),
        at(&two, pattern)
    );
    for (name, answer) in [(two.as_str(), both), (wide.as_str(), one(&wide, pattern))] {
        assert_eq!(validation_message(target(name)), answer, "{name:?}");
    }
    assert!(target(&"x".repeat(255)).is_ok());
    assert_eq!(
        validation_message(check_restore_table_name("ab", "sourceTableName", (5, 10))),
        "TableName must be at least 5 characters long and at most 10 characters long"
    );
    let arn = format!("{P}Music");
    assert_eq!(
        validation_message(restore_source_table_name(
            &json!({ "SourceTableName": arn }),
            BOUNDS
        )),
        format!(
            "1 validation error detected: Value '{arn}' at 'sourceTableName' failed to \
             satisfy constraint: Member must satisfy regular expression pattern: \
             [a-zA-Z0-9_.-]+"
        )
    );
    // Giving both members is reported before either is checked.
    assert_eq!(
        validation_message(restore_source_table_name(
            &json!({ "SourceTableName": "", "SourceTableArn": arn }),
            BOUNDS
        )),
        SOURCE_NAMED_TWICE
    );
}

/// The source is named by exactly one member; a table ARN names it as the
/// name does, and an ARN of an index is refused with the service's text.
#[test]
fn the_restore_source_is_one_member_and_an_arn_must_name_a_table() {
    assert_eq!(
        restore_source_table_name(&json!({ "SourceTableName": "Music" }), BOUNDS).unwrap(),
        "Music"
    );
    assert_eq!(
        restore_source_table_name(&json!({ "SourceTableArn": format!("{P}Music") }), BOUNDS)
            .unwrap(),
        "Music"
    );
    assert_eq!(
        validation_message(restore_source_table_name(
            &json!({ "SourceTableArn": format!("{P}Music/index/byArtist") }),
            BOUNDS
        )),
        "Invalid Request: Table ARN is invalid."
    );
    for other in ["Music", "Albums"] {
        assert_eq!(
            validation_message(restore_source_table_name(
                &json!({
                    "SourceTableName": "Music",
                    "SourceTableArn": format!("{P}{other}"),
                }),
                BOUNDS
            )),
            SOURCE_NAMED_TWICE
        );
    }
    assert_eq!(
        validation_message(restore_source_table_name(&json!({}), BOUNDS)),
        TABLE_NAME_REQUIRED
    );
}

/// Exactly one restore time: `RestoreDateTime`, or `UseLatestRestorableTime`
/// true. False counts as not given.
#[test]
fn the_restore_takes_exactly_one_time_member() {
    let date = 1_700_000_000.0;
    for body in [json!({}), json!({ "UseLatestRestorableTime": false })] {
        assert_eq!(
            validation_message(check_restore_time_members(&body)),
            NO_RESTORE_TIME,
            "{body}"
        );
    }
    assert_eq!(
        validation_message(check_restore_time_members(
            &json!({ "RestoreDateTime": date, "UseLatestRestorableTime": true })
        )),
        TWO_RESTORE_TIMES
    );
    for body in [
        json!({ "UseLatestRestorableTime": true }),
        json!({ "RestoreDateTime": date }),
    ] {
        assert!(check_restore_time_members(&body).is_ok(), "{body}");
    }
}
