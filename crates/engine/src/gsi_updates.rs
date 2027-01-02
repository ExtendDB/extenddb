// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The per-element rules for `UpdateTable`'s `GlobalSecondaryIndexUpdates`,
//! checked before any storage read.
//!
//! Measured against Amazon DynamoDB on 2026-10-23 (rows V1a, V1b, T3b, V3c,
//! T3d, T3e):
//!
//! - An element with two or more of `Create`, `Update`, `Delete`:
//!   "Only one global secondary index action is allowed per
//!   GlobalSecondaryIndexUpdate object" (V1a Update plus Create, V1b Create
//!   plus Delete).
//! - Two actions naming the same index, in one element or in two: "Only one
//!   global secondary index update per index is allowed simultaneously.
//!   Index: <name>" (T3b one element, V3c two). It is checked before the
//!   one-action rule, so an Update and a Delete of one index answer it.
//! - An `Update` that carries `WarmThroughput` beside `ProvisionedThroughput`
//!   or `OnDemandThroughput`: "WarmThroughput must be the only operation in
//!   the request for index: <name>", on an on-demand table, on a provisioned
//!   table, and in the request that switches an on-demand table to
//!   PROVISIONED (measured 2026-11-03). It does not depend on the billing
//!   mode, so it is checked here, before the table is read.
//! - An `Update` without `WarmThroughput` on a table that is, or that the
//!   request makes, on-demand, carrying a `ProvisionedThroughput` or nothing
//!   at all: "The only Updates for index: <name> when TableThroughputMode is
//!   PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput" (T3d,
//!   T3e). The stored billing mode is known only once the table is read, so
//!   [`refuse_bare_updates`] runs after the read. ExtendDB does not change an
//!   index's throughput, so every other `Update` without `WarmThroughput` (one
//!   carrying only `OnDemandThroughput`, any on a provisioned table, the
//!   index update of a switch to PROVISIONED) is refused as not yet
//!   supported, as before this rule existed.
//!
//! A `Create` has a valid name, (when given) a throughput of at least 1 unit
//! each, and the key schema [`crate::gsi_create_keys`] checks; a `Delete` has
//! a valid name.

use extenddb_core::validation::{IndexList, NullProjectionType, UNKNOWN_PROJECTION_TYPE_NULL};
use std::collections::HashSet;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{BillingMode, BillingModeSummary, UpdateTableInput};

/// Row V1a and V1b, whole.
pub const ONE_ACTION_PER_ELEMENT: &str = "One or more parameter values were invalid: Only one \
     global secondary index action is allowed per GlobalSecondaryIndexUpdate object";

/// Rows T3b and V3c: the sentence for `name`.
#[must_use]
pub fn one_update_per_index(name: &str) -> String {
    format!(
        "One or more parameter values were invalid: Only one global secondary index update per \
         index is allowed simultaneously. Index: {name}"
    )
}

/// Rows T3d and T3e: the sentence for an on-demand table's index `name`.
#[must_use]
pub fn on_demand_update_members(name: &str) -> String {
    format!(
        "One or more parameter values were invalid: The only Updates for index: {name} when \
         TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
    )
}

/// Measured 2026-11-03: an `Update` carrying `WarmThroughput` beside
/// `ProvisionedThroughput` or `OnDemandThroughput`, the sentence for `name`.
#[must_use]
pub fn index_warm_throughput_only_operation(name: &str) -> String {
    format!(
        "One or more parameter values were invalid: WarmThroughput must be the only operation \
         in the request for index: {name}"
    )
}

/// Whether any `Update` element carries no `WarmThroughput`: nothing but its
/// index name, or a throughput ExtendDB does not apply to an index. Such an
/// element needs the table's billing mode for its sentence, so the caller
/// reads the table first.
#[must_use]
pub(crate) fn has_bare_update(input: &UpdateTableInput) -> bool {
    input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .any(|u| {
            u.update
                .as_ref()
                .is_some_and(|a| a.warm_throughput.is_none())
        })
}

/// Refuse every `Update` element that carries no `WarmThroughput`, by the
/// first one in the list. `pay_per_request` is the billing mode the table has
/// after the request: the request's `BillingMode` when it carries one, the
/// stored mode otherwise.
///
/// Under PAY_PER_REQUEST an element carrying `ProvisionedThroughput` or
/// nothing at all answers the measured sentence (rows T3d, T3e). Every other
/// such element (only `OnDemandThroughput`, which that sentence names as
/// allowed, or any element under PROVISIONED, where the service changes the
/// index's throughput) answers ExtendDB's own "not yet supported". With
/// `measured_only`, the first element is refused only when it answers the
/// measured sentence, and the other kind is left to a later call.
///
/// # Errors
///
/// `ValidationException`.
pub(crate) fn refuse_bare_updates(
    input: &UpdateTableInput,
    pay_per_request: bool,
    measured_only: bool,
) -> Result<(), DynamoDbError> {
    if let Some(upd) = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.update.as_ref())
        .find(|a| a.warm_throughput.is_none())
    {
        let on_demand_rule = pay_per_request
            && (upd.provisioned_throughput.is_some() || upd.on_demand_throughput.is_none());
        if measured_only && !on_demand_rule {
            return Ok(());
        }
        return Err(DynamoDbError::ValidationException(if on_demand_rule {
            on_demand_update_members(&upd.index_name)
        } else {
            "UpdateGlobalSecondaryIndex is not yet supported".to_owned()
        }));
    }
    Ok(())
}

/// Whether the table is PAY_PER_REQUEST after `input`: the request's
/// `BillingMode` when it carries one, else the stored mode. A request that
/// leaves PAY_PER_REQUEST is not held to the on-demand rule of
/// [`refuse_bare_updates`].
pub(crate) fn pay_per_request_after(
    input: &UpdateTableInput,
    stored: Option<&BillingModeSummary>,
) -> bool {
    match input.billing_mode {
        Some(mode) => mode == BillingMode::PayPerRequest,
        None => stored.is_some_and(|s| s.billing_mode == BillingMode::PayPerRequest),
    }
}

/// `validate_index_name` at the member path of an `action` (`create`,
/// `update` or `delete`) in element `position` (0-based) of
/// `GlobalSecondaryIndexUpdates`, as the service reports each clause
/// (measured 2026-10-24 and 2026-11-18).
fn validate_update_index_name(
    name: &str,
    position: usize,
    action: &str,
) -> Result<(), DynamoDbError> {
    extenddb_core::validation::validate_index_name(
        name,
        &format!(
            "globalSecondaryIndexUpdates.{}.member.{action}.indexName",
            position + 1
        ),
    )
}

/// Check the index name of every action in every element.
/// `handle_update_table` runs this before the table's capacity bound, when
/// the request carries a table `ProvisionedThroughput`. [`validate_gsi_updates`]
/// checks the names again in its own order, so a request without a table
/// figure keeps the order of the element rules.
///
/// # Errors
///
/// `ValidationException` naming the first name that fails.
pub(crate) fn validate_gsi_update_names(input: &UpdateTableInput) -> Result<(), DynamoDbError> {
    let updates = input.global_secondary_index_updates.iter().flatten();
    for (position, update) in updates.enumerate() {
        for (action, name) in [
            ("create", update.create.as_ref().map(|c| &c.index_name)),
            ("update", update.update.as_ref().map(|u| &u.index_name)),
            ("delete", update.delete.as_ref().map(|d| &d.index_name)),
        ] {
            if let Some(name) = name {
                validate_update_index_name(name, position, action)?;
            }
        }
    }
    Ok(())
}

/// Apply the element rules to `input`.
///
/// # Errors
///
/// `ValidationException` with the measured sentence (or the existing
/// ExtendDB sentence where the service's was not measured).
#[cfg(test)]
pub(crate) fn validate_gsi_updates(input: &UpdateTableInput) -> Result<(), DynamoDbError> {
    validate_gsi_updates_with(input, &[])
}

/// [`validate_gsi_updates`], where `null_projections` are the Creates whose
/// `ProjectionType` the request sent as null or left out: each answers after
/// its own key schema rules and before the next element's (measured
/// 2026-12-25).
pub(crate) fn validate_gsi_updates_with(
    input: &UpdateTableInput,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    let Some(updates) = &input.global_secondary_index_updates else {
        return Ok(());
    };
    // The member rules of every element come first, before any other rule of
    // any element (measured 2026-12-09): an index name, a Create's throughput
    // minimum and an empty Create key schema in a later element answer before
    // an earlier element's two actions, undefined key or key schema length,
    // and before the per-index rule.
    for (position, update) in updates.iter().enumerate() {
        if let Some(create) = &update.create {
            validate_update_index_name(&create.index_name, position, "create")?;
            extenddb_core::validation::validate_index_throughput_minimum(
                &create.index_name,
                create.provisioned_throughput.as_ref(),
            )?;
            crate::gsi_create_keys::refuse_empty_key_schema(create)?;
        }
        if let Some(upd) = &update.update {
            validate_update_index_name(&upd.index_name, position, "update")?;
        }
        if let Some(delete) = &update.delete {
            validate_update_index_name(&delete.index_name, position, "delete")?;
        }
    }
    // Rows T3b and V3c: the per-index rule is applied to every name in every
    // element before any element is looked at on its own, so an element that
    // names one index twice (an Update and a Delete of `gsi`, row T3b) answers
    // it rather than the one-action rule; two actions on different indexes
    // (rows V1a, V1b) pass this and reach the one-action rule below. The names
    // are kept in a set, so the rule costs one probe per name.
    let mut seen: HashSet<&str> = HashSet::new();
    for update in updates {
        for name in [
            update.create.as_ref().map(|c| c.index_name.as_str()),
            update.update.as_ref().map(|u| u.index_name.as_str()),
            update.delete.as_ref().map(|d| d.index_name.as_str()),
        ]
        .into_iter()
        .flatten()
        {
            if !seen.insert(name) {
                return Err(DynamoDbError::ValidationException(one_update_per_index(
                    name,
                )));
            }
        }
    }
    // Measured 2026-12-29 (issue-1518 rows F17, F18, F20, F21, F27 to F29): a
    // ReadCapacityUnits or WriteCapacityUnits of any Update that is absent, not
    // a number or below 1 answers its member clauses ahead of both
    // PAY_PER_REQUEST rules below. shortcut: those clauses are not written
    // here, so such a request keeps the answer it had; revisit when the member
    // faults of an index Update are checked before this function (#1809).
    let on_demand = input.billing_mode == Some(BillingMode::PayPerRequest)
        && updates
            .iter()
            .filter_map(|u| u.update.as_ref()?.provisioned_throughput.as_ref())
            .all(|t| {
                ["ReadCapacityUnits", "WriteCapacityUnits"].iter().all(|m| {
                    t.get(m)
                        .and_then(serde_json::Value::as_f64)
                        .is_some_and(|v| v >= 1.0)
                })
            });
    let mut defined =
        crate::gsi_create_keys::DefinedNames::new(input.attribute_definitions.as_deref());
    for (position, update) in updates.iter().enumerate() {
        let actions = usize::from(update.create.is_some())
            + usize::from(update.update.is_some())
            + usize::from(update.delete.is_some());
        if actions > 1 {
            return Err(DynamoDbError::ValidationException(
                ONE_ACTION_PER_ELEMENT.to_owned(),
            ));
        }
        if actions == 0 {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: GlobalSecondaryIndexUpdate must \
                 contain Create, Update, or Delete"
                    .to_owned(),
            ));
        }
        if let Some(upd) = &update.update {
            // Measured 2026-12-29 (rows R1, R3, R7, R9, F16): under
            // PAY_PER_REQUEST an Update with ProvisionedThroughput is refused
            // before the table is read, ahead of the WarmThroughput rule
            // below, in element order.
            if on_demand && upd.provisioned_throughput.is_some() {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: ProvisionedThroughput cannot not \
                     be specified for index: {} when BillingMode is PAY_PER_REQUEST",
                    upd.index_name
                )));
            }
            // An Update carrying only WarmThroughput is stored (checked against
            // the index's current values once the table is read). One carrying
            // a throughput beside it is refused here, in every billing mode,
            // and so is one in a request that sets BillingMode to
            // PAY_PER_REQUEST (rows R10, F2, F3, F14, F15, F25); one without it
            // is refused by [`refuse_bare_updates`] once the table's billing
            // mode is known.
            if upd.warm_throughput.is_some() && (upd.carries_throughput() || on_demand) {
                return Err(DynamoDbError::ValidationException(
                    index_warm_throughput_only_operation(&upd.index_name),
                ));
            }
        }
        if let Some(create) = &update.create {
            crate::gsi_create_keys::validate_create_key_schema(create, &mut defined)?;
            let at = NullProjectionType {
                list: IndexList::Global,
                position,
            };
            if null_projections.contains(&at) {
                return Err(DynamoDbError::ValidationException(
                    UNKNOWN_PROJECTION_TYPE_NULL.to_owned(),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    pub(super) fn input(updates: Value) -> UpdateTableInput {
        serde_json::from_value(json!({
            "TableName": "t",
            "AttributeDefinitions": [{ "AttributeName": "g", "AttributeType": "S" }],
            "GlobalSecondaryIndexUpdates": updates,
        }))
        .unwrap()
    }

    pub(super) fn message(result: Result<(), DynamoDbError>) -> String {
        match result.expect_err("refused") {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("{other:?}"),
        }
    }

    pub(super) fn create(name: &str) -> Value {
        json!({ "Create": {
            "IndexName": name,
            "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" },
        }})
    }

    pub(super) fn warm_update(name: &str) -> Value {
        json!({ "Update": { "IndexName": name, "WarmThroughput": { "ReadUnitsPerSecond": 12000 } } })
    }

    /// Rows V1a and V1b: an element with two actions, whichever two, and the
    /// Create or Delete in it is never reached (the Create here keys on an
    /// undefined attribute and would otherwise be refused differently).
    #[test]
    fn an_element_with_two_actions_is_refused_before_its_parts_are_checked() {
        let mut mixed = warm_update("gsi");
        mixed["Create"] = json!({
            "IndexName": "bad",
            "KeySchema": [{ "AttributeName": "nope", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" },
        });
        assert_eq!(
            message(validate_gsi_updates(&input(json!([mixed])))),
            ONE_ACTION_PER_ELEMENT
        );
        let mut update_delete = warm_update("gsi");
        update_delete["Delete"] = json!({ "IndexName": "other" });
        assert_eq!(
            message(validate_gsi_updates(&input(json!([update_delete])))),
            ONE_ACTION_PER_ELEMENT
        );
        let mut create_delete = create("gsi-two");
        create_delete["Delete"] = json!({ "IndexName": "gsi" });
        assert_eq!(
            message(validate_gsi_updates(&input(json!([create_delete])))),
            ONE_ACTION_PER_ELEMENT
        );
    }

    /// Row T3b: one element carrying an Update and a Delete of the same index
    /// answers the per-index sentence, not the one-action sentence.
    #[test]
    fn one_element_naming_an_index_twice_answers_the_per_index_sentence() {
        let mut same = warm_update("gsi");
        same["Delete"] = json!({ "IndexName": "gsi" });
        assert_eq!(
            message(validate_gsi_updates(&input(json!([same])))),
            one_update_per_index("gsi")
        );
    }

    /// Rows T3b and V3c: two elements on one index.
    #[test]
    fn two_elements_on_one_index_are_refused() {
        let msg = message(validate_gsi_updates(&input(json!([
            { "Delete": { "IndexName": "gsi" } },
            warm_update("gsi"),
        ]))));
        assert_eq!(
            msg,
            "One or more parameter values were invalid: Only one global secondary index update \
             per index is allowed simultaneously. Index: gsi"
        );
        validate_gsi_updates(&input(json!([
            { "Delete": { "IndexName": "gsi" } },
            warm_update("other"),
        ])))
        .expect("different indexes");
    }

    /// Measured 2026-11-03: an Update carrying WarmThroughput beside
    /// ProvisionedThroughput, OnDemandThroughput or both answers the
    /// only-operation sentence before the table is read, so the answer is
    /// the same under either billing mode and the throughput is never
    /// dropped with a 200.
    #[test]
    fn a_throughput_beside_warm_throughput_is_refused_in_either_billing_mode() {
        let warm = json!({ "ReadUnitsPerSecond": 12000, "WriteUnitsPerSecond": 4000 });
        let provisioned = json!({ "ReadCapacityUnits": 9, "WriteCapacityUnits": 9 });
        let on_demand = json!({ "MaxReadRequestUnits": 100 });
        for members in [
            json!({ "ProvisionedThroughput": provisioned }),
            json!({ "OnDemandThroughput": on_demand }),
            json!({ "ProvisionedThroughput": provisioned, "OnDemandThroughput": on_demand }),
        ] {
            let mut update = json!({ "IndexName": "gsi", "WarmThroughput": warm });
            update
                .as_object_mut()
                .unwrap()
                .extend(members.as_object().unwrap().clone());
            for mode in [None, Some("PROVISIONED"), Some("PAY_PER_REQUEST")] {
                let mut request = input(json!([{ "Update": update }]));
                request.billing_mode = mode.map(|m| serde_json::from_value(json!(m)).unwrap());
                if mode == Some("PAY_PER_REQUEST") && update.get("ProvisionedThroughput").is_some()
                {
                    continue;
                }
                assert_eq!(
                    message(validate_gsi_updates(&request)),
                    "One or more parameter values were invalid: WarmThroughput must be the only \
                     operation in the request for index: gsi",
                    "{update} with BillingMode {mode:?}"
                );
            }
        }
    }

    /// An Update without WarmThroughput: on an on-demand table one carrying
    /// ProvisionedThroughput or nothing answers the measured sentence (rows
    /// T3d, T3e); one carrying only OnDemandThroughput, and every one on a
    /// provisioned table (the index update of a switch to PROVISIONED
    /// included), answers ExtendDB's "not yet supported".
    #[test]
    fn an_update_without_warm_throughput_answers_by_the_billing_mode_after_the_request() {
        let provisioned = json!({ "ReadCapacityUnits": 3, "WriteCapacityUnits": 3 });
        let on_demand = json!({ "MaxReadRequestUnits": 100 });
        let on_demand_sentence = "One or more parameter values were invalid: The only Updates \
             for index: gsi when TableThroughputMode is PAY_PER_REQUEST can be to \
             OnDemandThroughput, WarmThroughput";
        let not_yet = "UpdateGlobalSecondaryIndex is not yet supported";
        for (update, pay_per_request, expected) in [
            (json!({ "IndexName": "gsi" }), true, on_demand_sentence),
            (
                json!({ "IndexName": "gsi", "ProvisionedThroughput": provisioned }),
                true,
                on_demand_sentence,
            ),
            (
                json!({ "IndexName": "gsi", "ProvisionedThroughput": provisioned, "OnDemandThroughput": on_demand }),
                true,
                on_demand_sentence,
            ),
            (
                json!({ "IndexName": "gsi", "OnDemandThroughput": on_demand }),
                true,
                not_yet,
            ),
            (json!({ "IndexName": "gsi" }), false, not_yet),
            (
                json!({ "IndexName": "gsi", "ProvisionedThroughput": provisioned }),
                false,
                not_yet,
            ),
            (
                json!({ "IndexName": "gsi", "OnDemandThroughput": on_demand }),
                false,
                not_yet,
            ),
        ] {
            let request = input(json!([{ "Update": update }]));
            validate_gsi_updates(&request).expect("the element rules pass; the mode decides");
            assert!(has_bare_update(&request));
            assert_eq!(
                message(refuse_bare_updates(&request, pay_per_request, false)),
                expected,
                "{update} pay_per_request={pay_per_request}"
            );
            // With measured_only, only the measured sentence is answered.
            assert_eq!(
                refuse_bare_updates(&request, pay_per_request, true).is_err(),
                expected == on_demand_sentence,
                "{update} pay_per_request={pay_per_request} measured_only"
            );
        }
    }

    /// The mode an Update without WarmThroughput is answered by is the one the
    /// table has after the request. On a PAY_PER_REQUEST table the switch to
    /// PROVISIONED that the service requires (BillingMode PROVISIONED, the
    /// table's and the index's ProvisionedThroughput 3/3) gets "not yet
    /// supported"; the same Update without BillingMode gets the on-demand
    /// sentence.
    #[test]
    fn the_billing_mode_after_the_request_decides_a_bare_updates_answer() {
        let stored = BillingModeSummary {
            billing_mode: BillingMode::PayPerRequest,
            last_update_to_pay_per_request_date_time: None,
        };
        let update = json!([{ "Update": {
            "IndexName": "gsi",
            "ProvisionedThroughput": { "ReadCapacityUnits": 3, "WriteCapacityUnits": 3 },
        }}]);
        let switch: UpdateTableInput = serde_json::from_value(json!({
            "TableName": "t",
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": { "ReadCapacityUnits": 3, "WriteCapacityUnits": 3 },
            "GlobalSecondaryIndexUpdates": update,
        }))
        .unwrap();
        assert!(!pay_per_request_after(&switch, Some(&stored)));
        assert_eq!(
            message(refuse_bare_updates(
                &switch,
                pay_per_request_after(&switch, Some(&stored)),
                false
            )),
            "UpdateGlobalSecondaryIndex is not yet supported"
        );
        let stay = input(update);
        assert!(pay_per_request_after(&stay, Some(&stored)));
        assert_eq!(
            message(refuse_bare_updates(
                &stay,
                pay_per_request_after(&stay, Some(&stored)),
                false
            )),
            "One or more parameter values were invalid: The only Updates for index: gsi when \
             TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
        );
        assert!(!pay_per_request_after(&stay, None));
    }

    /// Rows T3d and T3e: an Update with nothing but the index name on an
    /// on-demand table answers the measured sentence; on a provisioned table
    /// ExtendDB's own.
    #[test]
    fn a_bare_update_is_refused_with_the_billing_mode_sentence() {
        let bare = input(json!([{ "Update": { "IndexName": "gsi" } }]));
        validate_gsi_updates(&bare).expect("the element rules pass; the mode decides");
        assert!(has_bare_update(&bare));
        assert!(!has_bare_update(&input(json!([warm_update("gsi")]))));
        assert_eq!(
            message(refuse_bare_updates(&bare, true, false)),
            "One or more parameter values were invalid: The only Updates for index: gsi when \
             TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
        );
        assert!(message(refuse_bare_updates(&bare, false, false)).contains("not yet supported"));
        refuse_bare_updates(&input(json!([warm_update("gsi")])), true, false).expect("warm update");
    }

    #[test]
    fn a_created_gsi_throughput_below_one_is_refused() {
        for (read, write) in [(0, 0), (0, 1), (1, 0), (-1, 5)] {
            let mut c = create("gix");
            c["Create"]["ProvisionedThroughput"] =
                json!({ "ReadCapacityUnits": read, "WriteCapacityUnits": write });
            let m = message(validate_gsi_updates(&input(json!([c]))));
            assert!(m.ends_with("for index: gix"), "({read}, {write}): {m}");
        }
        let mut ok = create("gix");
        ok["Create"]["ProvisionedThroughput"] =
            json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
        validate_gsi_updates(&input(json!([ok]))).unwrap();
    }

    #[test]
    fn an_empty_element_and_an_undefined_key_attribute_are_refused() {
        assert!(message(validate_gsi_updates(&input(json!([{}])))).contains("must contain"));
        let mut c = create("gix");
        c["Create"]["KeySchema"] = json!([{ "AttributeName": "nope", "KeyType": "HASH" }]);
        assert!(
            message(validate_gsi_updates(&input(json!([c]))))
                .contains("Some index key attributes are not defined")
        );
    }

    /// A created index whose key attribute is not in AttributeDefinitions is
    /// refused with the sentence the service picks by the member's shape
    /// (measured 2026-10-25, 2026-10-26 and 2026-11-25): absent names the
    /// index, then fewer definitions than the index has keys, a HASH and a
    /// RANGE on one name, a name defined twice, and last the sentence that
    /// lists every key of the index and every definition.
    #[test]
    fn a_created_gsi_on_an_undefined_key_attribute_is_refused_by_member_shape() {
        const FEWER: &str = "Invalid KeySchema: Some index key attribute have no definition";
        const SAME_NAME: &str =
            "Both the Hash Key and the Range Key element in the KeySchema have the same name";
        const LISTED: &str = "One or more parameter values were invalid: Some index key \
                              attributes are not defined in AttributeDefinitions. Keys: [r, g], \
                              AttributeDefinitions: [r, pk]";
        const LISTED_PK_G: &str = "One or more parameter values were invalid: Some index key \
                                   attributes are not defined in AttributeDefinitions. Keys: \
                                   [r, g], AttributeDefinitions: [pk, g]";
        const ABSENT: &str = "One or more parameter values were invalid: AttributeDefinitions \
                              is not specified for index: gix";
        let input = |keys: [&str; 2], defs: Option<&str>| -> UpdateTableInput {
            let mut v = serde_json::json!({
                "TableName": "t",
                "GlobalSecondaryIndexUpdates": [{ "Create": {
                    "IndexName": "gix",
                    "KeySchema": [
                        { "AttributeName": keys[0], "KeyType": "HASH" },
                        { "AttributeName": keys[1], "KeyType": "RANGE" },
                    ],
                    "Projection": { "ProjectionType": "ALL" },
                }}],
            });
            if let Some(d) = defs {
                v["AttributeDefinitions"] = d
                    .split_whitespace()
                    .map(|n| serde_json::json!({ "AttributeName": n, "AttributeType": "S" }))
                    .collect();
            }
            serde_json::from_value(v).unwrap()
        };
        // Definitions as space-separated names; `None` leaves the member out.
        let cases = [
            (["g", "r"], None, ABSENT),
            (["g", "r"], Some(""), FEWER),
            (["g", "r"], Some("g"), FEWER),
            (["g", "r"], Some("other"), FEWER),
            (["r", "g"], Some("r pk"), LISTED),
            (["g", "r"], Some("pk g"), LISTED_PK_G),
            (["g", "r"], Some("g g"), "Attribute Name is duplicated: g"),
            (["g", "g"], Some("g"), FEWER),
            (["g", "g"], Some("g g"), SAME_NAME),
            (["g", "g"], Some("g x"), SAME_NAME),
        ];
        for (keys, defs, expected) in cases {
            assert_eq!(
                message(validate_gsi_updates(&input(keys, defs))),
                expected,
                "keys {keys:?}, definitions {defs:?}"
            );
        }
        validate_gsi_updates(&input(["g", "r"], Some("g r"))).unwrap();
    }

    #[test]
    fn a_key_schema_naming_one_attribute_twice_is_refused_before_the_definitions_are_read() {
        // Rows of #1509, measured in us-east-1 on 2026-11-25.
        let key =
            |name: &str, key_type: &str| json!({ "AttributeName": name, "KeyType": key_type });
        let rows = [
            (vec![key("g", "HASH"), key("g", "HASH")], vec!["x", "y"]),
            (vec![key("g", "HASH"), key("g", "HASH")], vec!["x", "x"]),
            (
                vec![key("a", "HASH"), key("b", "HASH"), key("a", "RANGE")],
                vec!["pk", "a", "b"],
            ),
            (
                vec![key("g", "HASH"), key("h", "HASH"), key("g", "RANGE")],
                vec!["x", "y", "z"],
            ),
        ];
        for (keys, definitions) in rows {
            let mut c = create("gix");
            c["Create"]["KeySchema"] = json!(keys);
            let defined: Vec<Value> = definitions
                .iter()
                .map(|n| json!({ "AttributeName": n, "AttributeType": "S" }))
                .collect();
            let request: UpdateTableInput = serde_json::from_value(json!({
                "TableName": "t",
                "AttributeDefinitions": defined,
                "GlobalSecondaryIndexUpdates": [c],
            }))
            .unwrap();
            assert_eq!(
                message(validate_gsi_updates(&request)),
                extenddb_core::validation::DUPLICATE_KEY_ATTRIBUTE,
                "{keys:?} {definitions:?}"
            );
        }
    }

    #[test]
    fn a_repeated_name_with_too_few_definitions_gets_the_count_sentence() {
        // Rows measured by a reviewer on 2026-12-08: `[g HASH, g HASH]` with
        // `g` defined, with `[]`, and with no `AttributeDefinitions` at all.
        let mut c = create("gix");
        c["Create"]["KeySchema"] = json!([
            { "AttributeName": "g", "KeyType": "HASH" },
            { "AttributeName": "g", "KeyType": "HASH" },
        ]);
        for defined in [
            json!([{ "AttributeName": "g", "AttributeType": "S" }]),
            json!([]),
        ] {
            let request: UpdateTableInput = serde_json::from_value(json!({
                "TableName": "t",
                "AttributeDefinitions": defined,
                "GlobalSecondaryIndexUpdates": [c.clone()],
            }))
            .unwrap();
            assert_eq!(
                message(validate_gsi_updates(&request)),
                extenddb_core::validation::TOO_FEW_DEFINITIONS
            );
        }
        let request: UpdateTableInput = serde_json::from_value(json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": [c],
        }))
        .unwrap();
        assert_eq!(
            message(validate_gsi_updates(&request)),
            "One or more parameter values were invalid: AttributeDefinitions is not specified for index: gix"
        );
    }

    #[test]
    fn an_index_name_is_refused_at_its_member_path() {
        // One clause per failed constraint, the length first. DynamoDB's
        // answers were measured 2026-10-24 (the U+0000 rows), 2026-11-14
        // (#1021, the emoji rows of Create) and 2026-11-18 (the rest), and
        // list two clauses of one member in either order.
        const SHORT: &str = "Member must have length greater than or equal to 3";
        const LONG: &str = "Member must have length less than or equal to 255";
        const PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
        let update = |name: &str| {
            json!({ "Update": {
                "IndexName": name,
                "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 },
            }})
        };
        let delete = |name: &str| json!({ "Delete": { "IndexName": name } });
        let emoji2 = "\u{1F600}".repeat(2);
        let emoji128 = "\u{1F600}".repeat(128);
        let a256 = "a".repeat(256);
        // (1-based position of the element, its action, the name, the clauses)
        let rows: [(usize, &str, &str, &[&str]); 17] = [
            (1, "create", "g\u{0}2", &[PATTERN]),
            (2, "delete", "g\u{0}2", &[PATTERN]),
            (1, "create", &emoji2, &[SHORT, PATTERN]),
            (1, "create", &emoji128, &[PATTERN]),
            (1, "create", "ab", &[SHORT]),
            (1, "create", &a256, &[LONG]),
            (1, "create", "", &[SHORT, PATTERN]),
            (1, "update", "ab", &[SHORT]),
            (1, "update", &a256, &[LONG]),
            (1, "update", &emoji2, &[SHORT, PATTERN]),
            (1, "update", &emoji128, &[PATTERN]),
            (1, "update", "", &[SHORT, PATTERN]),
            (1, "delete", "ab", &[SHORT]),
            (1, "delete", &a256, &[LONG]),
            (1, "delete", &emoji2, &[SHORT, PATTERN]),
            (1, "delete", &emoji128, &[PATTERN]),
            (1, "delete", "", &[SHORT, PATTERN]),
        ];
        for (position, action, name, clauses) in rows {
            let mut updates = vec![delete("gix"); position - 1];
            updates.push(match action {
                "create" => create(name),
                "update" => update(name),
                _ => delete(name),
            });
            let path = format!("globalSecondaryIndexUpdates.{position}.member.{action}.indexName");
            let at =
                |c: &str| format!("Value '{name}' at '{path}' failed to satisfy constraint: {c}");
            let expected = match clauses {
                [one] => format!("1 validation error detected: {}", at(one)),
                [first, second] => format!(
                    "2 validation errors detected: {}; {}",
                    at(first),
                    at(second)
                ),
                _ => unreachable!("{clauses:?}"),
            };
            assert_eq!(
                message(validate_gsi_update_names(&input(Value::Array(updates)))),
                expected,
                "{path}, {} characters",
                name.chars().count()
            );
        }
    }
}

#[cfg(test)]
#[path = "gsi_updates_on_demand_tests.rs"]
mod on_demand_tests;
