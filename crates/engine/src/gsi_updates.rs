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
//!   [`refuse_bare_updates`] runs after the read. An `Update` carrying
//!   `ProvisionedThroughput` and no `OnDemandThroughput` on a table that is
//!   PROVISIONED before and after the request is applied: the backend stores
//!   it as the index's throughput, and the server's index buckets take the
//!   new rate from the response. Every other `Update` without
//!   `WarmThroughput` (one carrying `OnDemandThroughput` on a provisioned
//!   table, the index update of a switch to PROVISIONED) is refused as not
//!   yet supported, as before this rule existed.
//! - The units of an `Update`'s `ProvisionedThroughput` (measured 2026-11-25
//!   on a table name that does not exist, each request twice): a missing or
//!   null unit is `Value null at '<path>' failed to satisfy constraint: Member
//!   must not be null`, a unit below 1 is `Value '<n>' at '<path>' failed to
//!   satisfy constraint: Member must have value greater than or equal to 1`,
//!   with `<path>`
//!   `globalSecondaryIndexUpdates.<n>.member.update.provisionedThroughput.<unit>`,
//!   the write units listed before the read units, ahead of the table read.
//!   A unit is read as a table's units are read: a fraction is truncated,
//!   so `0.5` gets the clause for `0` and `1.5` is accepted as 1. The
//!   clauses of every element are answered in one message, in element
//!   order, and ahead of the per-index rule (measured 2027-01-01).
//!
//! A `Create` has a valid name, (when given) a throughput of at least 1 unit
//! each, and the key schema [`crate::gsi_create_keys`] checks; a `Delete` has
//! a valid name.

use std::collections::HashSet;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    BillingMode, BillingModeSummary, TableDescription, UpdateGsiAction, UpdateTableInput,
};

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
/// index name, or a throughput. Such an element needs the table's billing
/// mode for its answer, so the caller reads the table first.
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
/// first one in the list, except one carrying `ProvisionedThroughput` and no
/// `OnDemandThroughput` on a table that `stays_provisioned` (PROVISIONED
/// before and after the request), which the backend stores.
/// `pay_per_request` is the billing mode the table has after the request:
/// the request's `BillingMode` when it carries one, the stored mode
/// otherwise.
///
/// Under PAY_PER_REQUEST an element carrying `ProvisionedThroughput` or
/// nothing at all answers the measured sentence (rows T3d, T3e). Every other
/// refused element (only `OnDemandThroughput`, which that sentence names as
/// allowed, or any other element under PROVISIONED) answers ExtendDB's own
/// "not yet supported". With `measured_only`, the first element is refused
/// only when it answers the measured sentence, and the other kind is left to
/// a later call.
///
/// # Errors
///
/// `ValidationException`.
pub(crate) fn refuse_bare_updates(
    input: &UpdateTableInput,
    pay_per_request: bool,
    stays_provisioned: bool,
    measured_only: bool,
) -> Result<(), DynamoDbError> {
    if let Some(upd) = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.update.as_ref())
        .find(|a| {
            let stored = stays_provisioned
                && a.provisioned_throughput.is_some()
                && a.on_demand_throughput.is_none();
            a.warm_throughput.is_none() && !stored
        })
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

/// The `Update` elements of `input` that carry `ProvisionedThroughput`.
fn throughput_updates(input: &UpdateTableInput) -> impl Iterator<Item = &UpdateGsiAction> {
    input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.update.as_ref())
        .filter(|u| u.provisioned_throughput.is_some())
}

/// Refuse an `Update` carrying `ProvisionedThroughput` that names a local
/// secondary index of `existing`. Measured 2027-01-01 on a PAY_PER_REQUEST
/// table, where it answers ahead of the PAY_PER_REQUEST sentence of
/// [`refuse_bare_updates`], so `UpdateTable` checks it first.
///
/// # Errors
///
/// `ValidationException` naming the first such index.
pub(crate) fn refuse_updates_of_local_indexes(
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Result<(), DynamoDbError> {
    let is_lsi = |name: &str| {
        existing
            .local_secondary_indexes
            .iter()
            .flatten()
            .any(|l| l.index_name == name)
    };
    match throughput_updates(input).find(|u| is_lsi(&u.index_name)) {
        Some(upd) => Err(DynamoDbError::ValidationException(format!(
            "Cannot update an index that is not a GlobalSecondaryIndex: {}",
            upd.index_name
        ))),
        None => Ok(()),
    }
}

/// Refuse an `Update` whose `ProvisionedThroughput` holds the units the
/// global secondary index of `existing` holds now, so a request that also
/// changes another index applies nothing. The sentence was measured
/// 2027-01-01 on an index at 1/1.
///
/// # Errors
///
/// `ValidationException` naming the first such index.
pub(crate) fn refuse_unchanged_index_units(
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Result<(), DynamoDbError> {
    for upd in throughput_updates(input) {
        let Some(units) = upd.provisioned_throughput_units() else {
            continue;
        };
        let current = existing
            .global_secondary_indexes
            .iter()
            .flatten()
            .find(|g| g.index_name == upd.index_name)
            .and_then(|g| g.provisioned_throughput.as_ref());
        if let Some(now) = current
            && now.read_capacity_units == units.read_capacity_units
            && now.write_capacity_units == units.write_capacity_units
        {
            let (name, read, write) = (
                &upd.index_name,
                now.read_capacity_units,
                now.write_capacity_units,
            );
            return Err(DynamoDbError::ValidationException(format!(
                "The provisioned throughput for the index {name} will not change. The requested \
                 value equals the current value. Current ReadCapacityUnits provisioned for index \
                 {name}: {read}. Requested ReadCapacityUnits: {read}. Current WriteCapacityUnits \
                 provisioned for index {name}: {write}. Requested WriteCapacityUnits: {write}. \
                 Refer to the Amazon DynamoDB Developer Guide for current limits and how to \
                 request higher limits."
            )));
        }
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

/// Push the clauses of the units of the `ProvisionedThroughput` of the
/// `Update` at `position` (0-based) onto `clauses`: a missing or null unit,
/// and a unit below 1 once read as a table's units are read, the write units
/// first (module doc). A member that is not an object, or a unit that is not
/// a number, is answered as the request's deserializer answers a malformed
/// throughput.
fn update_throughput_clauses(
    throughput: &serde_json::Value,
    position: usize,
    clauses: &mut Vec<String>,
) -> Result<(), DynamoDbError> {
    let before = clauses.len();
    if throughput.is_object() {
        for (key, member) in [
            ("WriteCapacityUnits", "writeCapacityUnits"),
            ("ReadCapacityUnits", "readCapacityUnits"),
        ] {
            let path = format!(
                "globalSecondaryIndexUpdates.{}.member.update.provisionedThroughput.{member}",
                position + 1
            );
            match throughput.get(key) {
                None | Some(serde_json::Value::Null) => clauses.push(format!(
                    "Value null at '{path}' failed to satisfy constraint: Member must not be null"
                )),
                Some(units) => {
                    if let Ok(n) = extenddb_core::serde_helpers::deserialize_capacity_units(units)
                        && n < 1
                    {
                        clauses.push(format!(
                            "Value '{n}' at '{path}' failed to satisfy constraint: Member must \
                             have value greater than or equal to 1"
                        ));
                    }
                }
            }
        }
    }
    if clauses.len() == before {
        serde_json::from_value::<extenddb_core::types::ProvisionedThroughput>(throughput.clone())
            .map_err(crate::deserialize_error)?;
    }
    Ok(())
}

/// Apply the element rules to `input`.
///
/// # Errors
///
/// `ValidationException` with the measured sentence (or the existing
/// ExtendDB sentence where the service's was not measured).
pub(crate) fn validate_gsi_updates(input: &UpdateTableInput) -> Result<(), DynamoDbError> {
    let Some(updates) = &input.global_secondary_index_updates else {
        return Ok(());
    };
    // The member rules of every element come first, before any other rule of
    // any element (measured 2026-12-09): an index name, a Create's throughput
    // minimum and an empty Create key schema in a later element answer before
    // an earlier element's two actions, undefined key or key schema length,
    // and before the per-index rule.
    let mut unit_clauses = Vec::new();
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
            if let Some(throughput) = &upd.provisioned_throughput {
                update_throughput_clauses(throughput, position, &mut unit_clauses)?;
            }
        }
        if let Some(delete) = &update.delete {
            validate_update_index_name(&delete.index_name, position, "delete")?;
        }
    }
    if !unit_clauses.is_empty() {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::error::validation_errors_detected(&unit_clauses),
        ));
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
    let mut defined =
        crate::gsi_create_keys::DefinedNames::new(input.attribute_definitions.as_deref());
    for update in updates {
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
            // An Update carrying only WarmThroughput is stored (checked against
            // the index's current values once the table is read). One carrying
            // a throughput beside it is refused here, in every billing mode;
            // one without it is refused by [`refuse_bare_updates`] once the
            // table's billing mode is known.
            if upd.warm_throughput.is_some() && upd.carries_throughput() {
                return Err(DynamoDbError::ValidationException(
                    index_warm_throughput_only_operation(&upd.index_name),
                ));
            }
        }
        if let Some(create) = &update.create {
            crate::gsi_create_keys::validate_create_key_schema(create, &mut defined)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn input(updates: Value) -> UpdateTableInput {
        serde_json::from_value(json!({
            "TableName": "t",
            "AttributeDefinitions": [{ "AttributeName": "g", "AttributeType": "S" }],
            "GlobalSecondaryIndexUpdates": updates,
        }))
        .unwrap()
    }

    fn message(result: Result<(), DynamoDbError>) -> String {
        match result.expect_err("refused") {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("{other:?}"),
        }
    }

    /// The `ValidationException` text of a refusal, `None` when accepted.
    fn refusal(result: Result<(), DynamoDbError>) -> Option<String> {
        result.is_err().then(|| message(result))
    }

    fn create(name: &str) -> Value {
        json!({ "Create": {
            "IndexName": name,
            "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" },
        }})
    }

    fn warm_update(name: &str) -> Value {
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
    /// T3d, T3e); on a provisioned table one carrying ProvisionedThroughput
    /// alone is accepted (`None`), and one carrying only OnDemandThroughput
    /// or nothing answers ExtendDB's "not yet supported", as does any on an
    /// on-demand table carrying only OnDemandThroughput.
    #[test]
    fn an_update_without_warm_throughput_answers_by_the_billing_mode_after_the_request() {
        let provisioned = json!({ "ReadCapacityUnits": 3, "WriteCapacityUnits": 3 });
        let on_demand = json!({ "MaxReadRequestUnits": 100 });
        let on_demand_sentence = "One or more parameter values were invalid: The only Updates \
             for index: gsi when TableThroughputMode is PAY_PER_REQUEST can be to \
             OnDemandThroughput, WarmThroughput";
        let not_yet = Some("UpdateGlobalSecondaryIndex is not yet supported");
        let on_demand_sentence = Some(on_demand_sentence);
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
                None,
            ),
            (
                json!({ "IndexName": "gsi", "ProvisionedThroughput": provisioned, "OnDemandThroughput": on_demand }),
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
                refusal(refuse_bare_updates(
                    &request,
                    pay_per_request,
                    !pay_per_request,
                    false
                )),
                expected.map(str::to_owned),
                "{update} pay_per_request={pay_per_request}"
            );
            // With measured_only, only the measured sentence is answered.
            assert_eq!(
                refuse_bare_updates(&request, pay_per_request, !pay_per_request, true).is_err(),
                expected == on_demand_sentence,
                "{update} pay_per_request={pay_per_request} measured_only"
            );
        }
    }

    /// The units of an Update's ProvisionedThroughput, measured 2026-11-25 on
    /// a table name that does not exist (each request twice): each row the
    /// throughput sent and the answer, or `None` for none (the service then
    /// answered ResourceNotFoundException).
    #[test]
    fn an_update_throughput_is_checked_with_the_measured_member_sentences() {
        let at = |unit: &str| {
            format!("'globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.{unit}'")
        };
        let below = |n: i64, unit: &str| {
            format!(
                "1 validation error detected: Value '{n}' at {} failed to satisfy constraint: \
                 Member must have value greater than or equal to 1",
                at(unit)
            )
        };
        let null = |unit: &str| {
            format!(
                "Value null at {} failed to satisfy constraint: Member must not be null",
                at(unit)
            )
        };
        let rows = [
            (
                json!({ "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 }),
                None,
            ),
            (
                json!({ "ReadCapacityUnits": 1_000_000_000, "WriteCapacityUnits": 5 }),
                None,
            ),
            (
                json!({ "ReadCapacityUnits": 0, "WriteCapacityUnits": 5 }),
                Some(below(0, "readCapacityUnits")),
            ),
            (
                json!({ "ReadCapacityUnits": 5, "WriteCapacityUnits": 0 }),
                Some(below(0, "writeCapacityUnits")),
            ),
            (
                json!({ "ReadCapacityUnits": -1, "WriteCapacityUnits": 5 }),
                Some(below(-1, "readCapacityUnits")),
            ),
            (
                json!({ "ReadCapacityUnits": 5 }),
                Some(format!(
                    "1 validation error detected: {}",
                    null("writeCapacityUnits")
                )),
            ),
            (
                json!({}),
                Some(format!(
                    "2 validation errors detected: {}; {}",
                    null("writeCapacityUnits"),
                    null("readCapacityUnits")
                )),
            ),
        ];
        // Measured 2027-01-01: a fraction is truncated, and a null unit and
        // the other unit below 1 are answered together.
        let rows = rows.into_iter().chain([
            (
                json!({ "ReadCapacityUnits": 0.5, "WriteCapacityUnits": 5 }),
                Some(below(0, "readCapacityUnits")),
            ),
            (
                json!({ "ReadCapacityUnits": 1.5, "WriteCapacityUnits": 5 }),
                None,
            ),
            (
                json!({ "ReadCapacityUnits": 0 }),
                Some(format!(
                    "2 validation errors detected: {}; Value '0' at {} failed to satisfy \
                     constraint: Member must have value greater than or equal to 1",
                    null("writeCapacityUnits"),
                    at("readCapacityUnits")
                )),
            ),
        ]);
        for (throughput, expected) in rows {
            let request = input(json!([{ "Update": {
                "IndexName": "gsi",
                "ProvisionedThroughput": throughput,
            }}]));
            assert_eq!(
                refusal(validate_gsi_updates(&request)),
                expected,
                "{throughput}"
            );
        }
    }

    /// A provisioned table `t` with the GSI `gsi` at `read`/`write` and the
    /// LSI `lsi1`.
    fn table_with_indexes(read: i64, write: i64) -> TableDescription {
        let index = |name: &str| {
            json!({
                "IndexName": name,
                "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" },
                "IndexSizeBytes": 0,
                "ItemCount": 0,
                "IndexArn": "",
            })
        };
        let mut gsi = index("gsi");
        gsi["IndexStatus"] = json!("ACTIVE");
        gsi["ProvisionedThroughput"] = json!({
            "ReadCapacityUnits": read,
            "WriteCapacityUnits": write,
            "NumberOfDecreasesToday": 0,
        });
        TableDescription {
            table_name: "t".to_owned(),
            global_secondary_indexes: Some(vec![serde_json::from_value(gsi).unwrap()]),
            local_secondary_indexes: Some(vec![serde_json::from_value(index("lsi1")).unwrap()]),
            ..Default::default()
        }
    }

    fn units_update(name: &str, read: i64, write: i64) -> Value {
        json!({ "Update": {
            "IndexName": name,
            "ProvisionedThroughput": { "ReadCapacityUnits": read, "WriteCapacityUnits": write },
        }})
    }

    /// Measured 2027-01-01: an Update carrying ProvisionedThroughput that
    /// names an LSI is refused with the LSI's name.
    #[test]
    fn an_update_of_a_local_index_is_refused() {
        let existing = table_with_indexes(1, 1);
        assert_eq!(
            message(refuse_updates_of_local_indexes(
                &input(json!([
                    units_update("gsi", 2, 2),
                    units_update("lsi1", 5, 5)
                ])),
                &existing
            )),
            "Cannot update an index that is not a GlobalSecondaryIndex: lsi1"
        );
        refuse_updates_of_local_indexes(&input(json!([units_update("gsi", 2, 2)])), &existing)
            .expect("a GSI");
    }

    /// Measured 2027-01-01 on an index at 1/1: an Update to the index's
    /// current units is refused, beside a change of another index too; a
    /// change of one unit is accepted.
    #[test]
    fn an_update_to_the_current_units_is_refused() {
        let existing = table_with_indexes(1, 1);
        assert_eq!(
            message(refuse_unchanged_index_units(
                &input(json!([units_update("gsi", 1, 1)])),
                &existing
            )),
            "The provisioned throughput for the index gsi will not change. The requested value \
             equals the current value. Current ReadCapacityUnits provisioned for index gsi: 1. \
             Requested ReadCapacityUnits: 1. Current WriteCapacityUnits provisioned for index \
             gsi: 1. Requested WriteCapacityUnits: 1. Refer to the Amazon DynamoDB Developer \
             Guide for current limits and how to request higher limits."
        );
        refuse_unchanged_index_units(
            &input(json!([
                units_update("other", 2, 2),
                units_update("gsi", 1, 1)
            ])),
            &existing,
        )
        .expect_err("the unchanged index refuses the request");
        refuse_unchanged_index_units(&input(json!([units_update("gsi", 1, 2)])), &existing)
            .expect("a change");
    }

    /// Measured 2027-01-01 on a table name that does not exist: the unit
    /// clauses of two elements are one message, and the clause of a second
    /// Update of one index answers ahead of the per-index rule.
    #[test]
    fn the_unit_clauses_of_every_update_are_answered_together() {
        let clause = |n: usize, unit: &str| {
            format!(
                "Value '0' at 'globalSecondaryIndexUpdates.{n}.member.update.provisionedThroughput.\
                 {unit}' failed to satisfy constraint: Member must have value greater than or \
                 equal to 1"
            )
        };
        let update = |name: &str, read: i64, write: i64| {
            json!({ "Update": {
                "IndexName": name,
                "ProvisionedThroughput": { "ReadCapacityUnits": read, "WriteCapacityUnits": write },
            }})
        };
        assert_eq!(
            message(validate_gsi_updates(&input(json!([
                update("zz1", 1, 0),
                update("aa2", 0, 1),
            ])))),
            format!(
                "2 validation errors detected: {}; {}",
                clause(1, "writeCapacityUnits"),
                clause(2, "readCapacityUnits")
            )
        );
        assert_eq!(
            message(validate_gsi_updates(&input(json!([
                update("zz1", 5, 5),
                update("zz1", 0, 1),
            ])))),
            format!(
                "1 validation error detected: {}",
                clause(2, "readCapacityUnits")
            )
        );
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
                false,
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
                false,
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
            message(refuse_bare_updates(&bare, true, false, false)),
            "One or more parameter values were invalid: The only Updates for index: gsi when \
             TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
        );
        assert!(
            message(refuse_bare_updates(&bare, false, true, false)).contains("not yet supported")
        );
        refuse_bare_updates(&input(json!([warm_update("gsi")])), true, false, false)
            .expect("warm update");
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
