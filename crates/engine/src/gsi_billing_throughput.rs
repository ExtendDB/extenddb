// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The throughput of an `UpdateTable` `GlobalSecondaryIndexUpdates` `Create`
//! against the table's billing mode, checked once the table is read.
//!
//! Measured against Amazon DynamoDB in us-east-1 on 2026-12-17, on a
//! PROVISIONED table and a PAY_PER_REQUEST table, each keyed on `pk` and
//! holding one GSI, with requests that carry no `BillingMode`. Each request
//! was sent twice, and the two answers matched except where this list says
//! otherwise:
//!
//! - A `Create` without `ProvisionedThroughput` on the PROVISIONED table
//!   answers `ValidationException` "One or more parameter values were invalid:
//!   Both ReadCapacityUnits and WriteCapacityUnits must be specified for index:
//!   <name>". An `OnDemandThroughput` or `WarmThroughput` on the `Create` does
//!   not stand in for it.
//! - A `Create` with `ProvisionedThroughput` on the PAY_PER_REQUEST table
//!   answers "One or more parameter values were invalid: Neither
//!   ReadCapacityUnits nor WriteCapacityUnits can be specified for index:
//!   <name> when BillingMode is PAY_PER_REQUEST".
//! - Both come after the member constraints (an index name, an empty key
//!   schema, a throughput below 1 or missing one of its two units, in any
//!   element), the rule of one update per index, the table lookup (a missing
//!   table answers `ResourceNotFoundException`), a missing
//!   `AttributeDefinitions`, an undefined key attribute and a stream change
//!   beside the `Create` ("You cannot create or delete index while changing
//!   stream status").
//! - Both come after the status of a table that is CREATING or DELETING
//!   (`ResourceInUseException`). On a PROVISIONED table that is UPDATING, the
//!   PROVISIONED sentence answers first: inside a throughput change (where a
//!   `Create` with throughput answers "Can't create or delete indexes while
//!   table IOPS are being updated"), inside a stream change, and while a GSI
//!   builds (before the online index limit).
//! - The PROVISIONED sentence answers before a `Create` of an index the table
//!   has and before the online index limit (a `Create` beside a `Delete`).
//!   With two `Create` elements without throughput, the service names one of
//!   them, not always the same one for the same request and not always the
//!   first in request order. ExtendDB names the first in request order.
//! - The PAY_PER_REQUEST sentence answers after a `Create` of an index the
//!   table has ("Attempting to create an index which already exists") and
//!   after the online index limit (two `Create` elements, or a `Create`
//!   beside a `Delete`). ExtendDB names the first `Create` with throughput.
//! - A `Create` with throughput and three HASH keys on the PROVISIONED table
//!   was accepted on the first send; the second send met the index the first
//!   created.
//!
//! In `handle_update_table` the PROVISIONED rule runs after the stream state
//! refusals and the companion sentences (a stream change beside the `Create`),
//! after a CREATING or DELETING status (checked only when the rule would
//! refuse), and before the held index, the projected attribute total, the bare
//! index Update and the `WarmThroughput` rules. The PAY_PER_REQUEST rule runs inside the capacity
//! branch, after the table status and held index refusals of
//! `refuse_ahead_of_the_maxima` and before the provisioned maxima.
//!
//! A request that carries `BillingMode` is checked against that mode, before
//! the table is read, by `refuse_create_against_request_billing_mode`, and
//! the unit test `a_request_with_billing_mode_is_left_to_the_other_rules`
//! pins that the two rules above leave it.
//!
//! The stores check the same two rules again, with the same functions from
//! `extenddb_core::validation::gsi_create_billing`, against the billing mode
//! they read under their own lock or transaction.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{BillingModeSummary, UpdateTableInput};
use extenddb_core::validation::gsi_create_billing as rule;
#[cfg(test)]
use extenddb_core::validation::gsi_create_billing::{throughput_forbidden, throughput_required};

/// Whether the request carries no `BillingMode` and a `Create` without
/// `ProvisionedThroughput`, so the table must be read to know whether the
/// `Create` needs one.
#[must_use]
pub(crate) fn has_create_without_throughput(input: &UpdateTableInput) -> bool {
    input.billing_mode.is_none()
        && input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter_map(|u| u.create.as_ref())
            .any(|c| c.provisioned_throughput.is_none())
}

/// Refuse an index `Create` against the request's `BillingMode`: with
/// `PROVISIONED`, the first `Create` without `ProvisionedThroughput` ("is not
/// specified for index"), and with `PAY_PER_REQUEST`, the first `Create` with
/// it ("should not be specified for index ... when BillingMode is
/// PAY_PER_REQUEST"). Measured in us-east-1 on 2026-12-20, twice per request,
/// on a PROVISIONED table at 1/1, a PAY_PER_REQUEST table and a table that does
/// not exist, with the same answers on all three: these answer before the
/// table is read, before a table `ProvisionedThroughput`, `SSESpecification`,
/// `TableClass` or `DeletionProtectionEnabled` beside the `Create`, before a
/// `StreamSpecification` (a disable, an enable with or without a view type), a
/// table or index `WarmThroughput`, a bare index `Update` and an undefined key
/// attribute, and after a missing `AttributeDefinitions`, the rule of one
/// action per element, the rule of one update per index and the index name
/// constraints. With two `Create` elements of which one breaks the rule,
/// that one is named, the first or the second; a request with two that break
/// it is not measured.
///
/// # Errors
///
/// `ValidationException` naming the index.
pub(crate) fn refuse_create_against_request_billing_mode(
    input: &UpdateTableInput,
) -> Result<(), DynamoDbError> {
    use extenddb_core::types::BillingMode;
    let mut creates = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.create.as_ref());
    let message = match input.billing_mode {
        Some(BillingMode::Provisioned) => {
            creates
                .find(|c| c.provisioned_throughput.is_none())
                .map(|c| {
                    format!(
                        "One or more parameter values were invalid: ProvisionedThroughput is not \
                     specified for index: {}",
                        c.index_name
                    )
                })
        }
        Some(BillingMode::PayPerRequest) => creates
            .find(|c| c.provisioned_throughput.is_some())
            .map(|c| {
                format!(
                    "One or more parameter values were invalid: ProvisionedThroughput should not \
                     be specified for index: {} when BillingMode is PAY_PER_REQUEST",
                    c.index_name
                )
            }),
        None => None,
    };
    match message {
        Some(message) => Err(DynamoDbError::ValidationException(message)),
        None => Ok(()),
    }
}

/// Refuse an index `Create` beside a table member that the service answers
/// first: a table
/// `ProvisionedThroughput` ("You cannot create or delete index while updating
/// table IOPS"), then `SSESpecification`, `TableClass` and
/// `DeletionProtectionEnabled` with their only-operation sentences, in that
/// order. Measured in us-east-1 on 2026-12-19, twice per request, on a
/// PROVISIONED table and a PAY_PER_REQUEST table with no GSI and on a table
/// that does not exist, with a `Create` with and without
/// `ProvisionedThroughput`: the same sentence on both modes and on the missing
/// table, so it is checked before the table is read, ahead of both billing
/// mode rules below. A table `OnDemandThroughput` beside the `Create` is not
/// one of these members. A request with a `StreamSpecification` is left to
/// the stream rules. With `BillingMode` in the request, a `Create` that
/// `refuse_create_against_request_billing_mode` leaves gets the same
/// sentences, on both stored modes and on a missing table (measured
/// 2026-12-20): with `PROVISIONED` the table `ProvisionedThroughput` it
/// requires answers the IOPS sentence, and with `PAY_PER_REQUEST` the member
/// sentences answer in the order above.
///
/// # Errors
///
/// `ValidationException` with the sentence of the first such member.
pub(crate) fn refuse_create_beside_table_change(
    input: &UpdateTableInput,
) -> Result<(), DynamoDbError> {
    use extenddb_core::validation::{
        DELETION_PROTECTION_MUST_BE_ONLY_OPERATION, SSE_MUST_BE_ONLY_OPERATION,
        TABLE_CLASS_MUST_BE_ONLY_OPERATION,
    };
    let creates = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .any(|u| u.create.is_some());
    // A stream change beside them is answered by the stream rules.
    if input.stream_specification.is_some() || !creates {
        return Ok(());
    }
    let sentence = if input.provisioned_throughput.is_some() {
        CREATE_WHILE_UPDATING_IOPS
    } else if input.sse_specification.is_some() {
        SSE_MUST_BE_ONLY_OPERATION
    } else if input.table_class.is_some() {
        TABLE_CLASS_MUST_BE_ONLY_OPERATION
    } else if input.deletion_protection_enabled.is_some() {
        DELETION_PROTECTION_MUST_BE_ONLY_OPERATION
    } else {
        return Ok(());
    };
    Err(DynamoDbError::ValidationException(sentence.to_owned()))
}

/// The service's refusal of an index `Create` beside a table
/// `ProvisionedThroughput`.
const CREATE_WHILE_UPDATING_IOPS: &str = "One or more parameter values were invalid: \
     You cannot create or delete index while updating table IOPS";

/// Refuse a `Create` without `ProvisionedThroughput` on a table whose stored
/// billing mode `stored` is PROVISIONED, when the request carries no `BillingMode`.
///
/// # Errors
///
/// `ValidationException` naming the first such `Create`.
pub(crate) fn refuse_create_without_throughput(
    input: &UpdateTableInput,
    stored: Option<&BillingModeSummary>,
) -> Result<(), DynamoDbError> {
    let pay_per_request = crate::gsi_updates::pay_per_request_after(input, stored);
    match rule::create_without_throughput_refusal(input, pay_per_request) {
        Some(message) => Err(DynamoDbError::ValidationException(message)),
        None => Ok(()),
    }
}

/// Refuse a `Create` with `ProvisionedThroughput` on a table whose stored
/// billing mode `stored` is PAY_PER_REQUEST, when the request carries no `BillingMode`.
///
/// # Errors
///
/// `ValidationException` naming the first such `Create`.
pub(crate) fn refuse_create_with_throughput(
    input: &UpdateTableInput,
    stored: Option<&BillingModeSummary>,
) -> Result<(), DynamoDbError> {
    let pay_per_request = crate::gsi_updates::pay_per_request_after(input, stored);
    match rule::create_with_throughput_refusal(input, pay_per_request) {
        Some(message) => Err(DynamoDbError::ValidationException(message)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn input(updates: Value, billing_mode: Option<&str>) -> UpdateTableInput {
        let mut body = json!({
            "TableName": "t",
            "AttributeDefinitions": [
                { "AttributeName": "h", "AttributeType": "S" },
                { "AttributeName": "i", "AttributeType": "S" },
            ],
            "GlobalSecondaryIndexUpdates": updates,
        });
        if let Some(mode) = billing_mode {
            body["BillingMode"] = json!(mode);
        }
        serde_json::from_value(body).unwrap()
    }

    fn table(billing_mode: Option<&str>) -> Option<BillingModeSummary> {
        billing_mode.map(|mode| serde_json::from_value(json!({ "BillingMode": mode })).unwrap())
    }

    fn create(name: &str, key: &str, throughput: bool) -> Value {
        let mut c = json!({
            "IndexName": name,
            "KeySchema": [{ "AttributeName": key, "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "KEYS_ONLY" },
        });
        if throughput {
            c["ProvisionedThroughput"] = json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
        }
        json!({ "Create": c })
    }

    fn message(result: Result<(), DynamoDbError>) -> String {
        match result.expect_err("refused") {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_provisioned_table_needs_the_create_s_throughput() {
        for stored in [None, Some("PROVISIONED")] {
            let r = input(json!([create("gsin", "h", false)]), None);
            assert!(has_create_without_throughput(&r));
            assert_eq!(
                message(refuse_create_without_throughput(&r, table(stored).as_ref())),
                throughput_required("gsin"),
                "{stored:?}"
            );
            refuse_create_with_throughput(&r, table(stored).as_ref()).unwrap();
        }
    }

    #[test]
    fn the_first_create_without_throughput_is_named() {
        let r = input(
            json!([create("gsia", "h", true), create("gsib", "i", false)]),
            None,
        );
        assert_eq!(
            message(refuse_create_without_throughput(&r, None)),
            throughput_required("gsib")
        );
        let r = input(
            json!([create("gsia", "h", false), create("gsiz", "i", false)]),
            None,
        );
        assert_eq!(
            message(refuse_create_without_throughput(&r, None)),
            throughput_required("gsia")
        );
    }

    #[test]
    fn an_on_demand_table_refuses_the_create_s_throughput() {
        let stored = table(Some("PAY_PER_REQUEST"));
        let stored = stored.as_ref();
        let r = input(
            json!([create("gsia", "h", false), create("gsin", "i", true)]),
            None,
        );
        assert_eq!(
            message(refuse_create_with_throughput(&r, stored)),
            throughput_forbidden("gsin")
        );
        refuse_create_without_throughput(&r, stored).unwrap();
        let several = input(
            json!([
                create("gsia", "h", false),
                create("gsib", "h", true),
                create("gsic", "i", true),
            ]),
            None,
        );
        assert_eq!(
            message(refuse_create_with_throughput(&several, stored)),
            throughput_forbidden("gsib")
        );
        let bare = input(json!([create("gsin", "h", false)]), None);
        refuse_create_with_throughput(&bare, stored).unwrap();
        refuse_create_without_throughput(&bare, stored).unwrap();
    }

    #[test]
    fn a_provisioned_create_with_throughput_passes() {
        let r = input(json!([create("gsin", "h", true)]), None);
        assert!(!has_create_without_throughput(&r));
        refuse_create_without_throughput(&r, None).unwrap();
        refuse_create_with_throughput(&r, None).unwrap();
    }

    #[test]
    fn a_create_beside_a_table_change_answers_that_change() {
        use extenddb_core::validation::{
            DELETION_PROTECTION_MUST_BE_ONLY_OPERATION, SSE_MUST_BE_ONLY_OPERATION,
            TABLE_CLASS_MUST_BE_ONLY_OPERATION,
        };
        let pt = json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
        let dp = ("DeletionProtectionEnabled", json!(false));
        let tc = ("TableClass", json!("STANDARD"));
        let sse = ("SSESpecification", json!({ "Enabled": false }));
        let tpt = ("ProvisionedThroughput", pt);
        for (members, want) in [
            (vec![dp.clone()], DELETION_PROTECTION_MUST_BE_ONLY_OPERATION),
            (vec![tc.clone()], TABLE_CLASS_MUST_BE_ONLY_OPERATION),
            (vec![sse.clone()], SSE_MUST_BE_ONLY_OPERATION),
            (vec![tpt.clone()], CREATE_WHILE_UPDATING_IOPS),
            (
                vec![dp.clone(), tc.clone()],
                TABLE_CLASS_MUST_BE_ONLY_OPERATION,
            ),
            (vec![dp.clone(), sse.clone()], SSE_MUST_BE_ONLY_OPERATION),
            (vec![tc.clone(), sse.clone()], SSE_MUST_BE_ONLY_OPERATION),
            (vec![dp.clone(), tpt.clone()], CREATE_WHILE_UPDATING_IOPS),
            (vec![tc.clone(), tpt.clone()], CREATE_WHILE_UPDATING_IOPS),
            (vec![sse.clone(), tpt.clone()], CREATE_WHILE_UPDATING_IOPS),
        ] {
            for throughput in [false, true] {
                let mut body = json!({
                    "TableName": "t",
                    "GlobalSecondaryIndexUpdates": [create("gsin", "h", throughput)],
                });
                for (k, v) in &members {
                    body[*k] = v.clone();
                }
                let r: UpdateTableInput = serde_json::from_value(body).unwrap();
                assert_eq!(
                    message(refuse_create_beside_table_change(&r)),
                    want,
                    "{members:?} {throughput}"
                );
            }
        }
        // No Create, a Delete only, a table OnDemandThroughput or a stream
        // change: left to the other rules.
        let stream = json!({
            "TableName": "t",
            "DeletionProtectionEnabled": false,
            "StreamSpecification": { "StreamEnabled": false },
            "GlobalSecondaryIndexUpdates": [create("gsin", "h", false)],
        });
        refuse_create_beside_table_change(&serde_json::from_value(stream).unwrap()).unwrap();
        let mut delete = input(json!([{ "Delete": { "IndexName": "g" } }]), None);
        delete.deletion_protection_enabled = Some(false);
        refuse_create_beside_table_change(&delete).unwrap();
        let mut body = json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": [create("gsin", "h", false)],
        });
        body["OnDemandThroughput"] =
            json!({ "MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 10 });
        refuse_create_beside_table_change(&serde_json::from_value(body).unwrap()).unwrap();
        // With BillingMode: PROVISIONED carries the table throughput it
        // requires, so the IOPS sentence; PAY_PER_REQUEST the member's.
        let mut provisioned = input(json!([create("gsin", "h", true)]), Some("PROVISIONED"));
        provisioned.deletion_protection_enabled = Some(false);
        provisioned.provisioned_throughput = Some(extenddb_core::types::ProvisionedThroughput {
            read_capacity_units: 1,
            write_capacity_units: 1,
        });
        assert_eq!(
            message(refuse_create_beside_table_change(&provisioned)),
            CREATE_WHILE_UPDATING_IOPS
        );
        for (member, want) in [
            (
                "DeletionProtectionEnabled",
                DELETION_PROTECTION_MUST_BE_ONLY_OPERATION,
            ),
            ("TableClass", TABLE_CLASS_MUST_BE_ONLY_OPERATION),
            ("SSESpecification", SSE_MUST_BE_ONLY_OPERATION),
        ] {
            let mut body = json!({
                "TableName": "t",
                "BillingMode": "PAY_PER_REQUEST",
                "GlobalSecondaryIndexUpdates": [create("gsin", "h", false)],
            });
            body[member] = match member {
                "DeletionProtectionEnabled" => json!(false),
                "TableClass" => json!("STANDARD"),
                _ => json!({ "Enabled": false }),
            };
            let r: UpdateTableInput = serde_json::from_value(body).unwrap();
            assert_eq!(
                message(refuse_create_beside_table_change(&r)),
                want,
                "{member}"
            );
        }
    }

    #[test]
    fn a_create_against_the_request_s_billing_mode_is_named() {
        let both = json!([create("gsia", "h", true), create("gsib", "i", false)]);
        let swapped = json!([create("gsia", "h", false), create("gsib", "i", true)]);
        assert_eq!(
            message(refuse_create_against_request_billing_mode(&input(
                both.clone(),
                Some("PROVISIONED")
            ))),
            "One or more parameter values were invalid: ProvisionedThroughput is not specified \
             for index: gsib"
        );
        assert_eq!(
            message(refuse_create_against_request_billing_mode(&input(
                swapped,
                Some("PAY_PER_REQUEST")
            ))),
            "One or more parameter values were invalid: ProvisionedThroughput should not be \
             specified for index: gsib when BillingMode is PAY_PER_REQUEST"
        );
        // A Create that fits the mode, and a request without BillingMode, pass.
        let fits = json!([create("gsin", "h", true)]);
        refuse_create_against_request_billing_mode(&input(fits, Some("PROVISIONED"))).unwrap();
        let fits = json!([create("gsin", "h", false)]);
        refuse_create_against_request_billing_mode(&input(fits, Some("PAY_PER_REQUEST"))).unwrap();
        refuse_create_against_request_billing_mode(&input(both, None)).unwrap();
    }

    #[test]
    fn a_request_with_billing_mode_is_left_to_the_other_rules() {
        for mode in ["PROVISIONED", "PAY_PER_REQUEST"] {
            let r = input(
                json!([create("gsia", "h", false), create("gsin", "i", true)]),
                Some(mode),
            );
            assert!(!has_create_without_throughput(&r));
            for stored in [None, Some("PAY_PER_REQUEST")] {
                refuse_create_without_throughput(&r, table(stored).as_ref()).unwrap();
                refuse_create_with_throughput(&r, table(stored).as_ref()).unwrap();
            }
        }
    }
}
