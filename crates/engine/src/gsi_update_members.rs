// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member constraints of `UpdateTable`'s table `ProvisionedThroughput`
//! and `GlobalSecondaryIndexUpdates`, answered together before the billing
//! mode rules, the capacity bound and the element rules, and so before the
//! table is read.
//!
//! Measured against Amazon DynamoDB in us-east-1 on 2026-12-17, twice per
//! request, on a table name that does not exist:
//!
//! - An index `Update` whose `ProvisionedThroughput` has a figure below 1
//!   answers `Value '<n>' at 'globalSecondaryIndexUpdates.<i>.member.update.
//!   provisionedThroughput.writeCapacityUnits' failed to satisfy constraint:
//!   Member must have value greater than or equal to 1`, and the same for
//!   `readCapacityUnits`, write first, beside `OnDemandThroughput`,
//!   `WarmThroughput`, `BillingMode` `PAY_PER_REQUEST` or `PROVISIONED`
//!   without a table throughput, a stream specification without a view type,
//!   a second action on the same index, an earlier element with two actions,
//!   an earlier `Create` of 9 key elements, and a table throughput above the
//!   per-table maximum or past the 10^12 bound.
//! - The clauses of all members go into one message: the table's
//!   `provisionedThroughput` first, then each element in order, and in an
//!   element the `create` index name, the `update` index name, the `update`
//!   throughput, then the `delete` index name. Six such `Update` elements list
//!   the first 10 clauses. The cut is checked before each figure and each
//!   name, so it can fall between the write and the read figure of one
//!   throughput, and a name with two clauses can bring the count to 11.
//! - A missing or `null` figure of an index `Update` throughput answers
//!   `Value null at '...provisionedThroughput.<unit>' failed to satisfy
//!   constraint: Member must not be null` in its place, write first. A figure
//!   with a fraction or an exponent is truncated toward zero, and one below
//!   -2^63 is read as -2^63.
//! - A table throughput below 1 beside `BillingMode` `PAY_PER_REQUEST`
//!   answers its clauses, not the sentence for a throughput on an on-demand
//!   table, and an index name of a bad length or pattern answers before
//!   `BillingMode` `PROVISIONED` without a table throughput.
//!
//! The service lists a `Create`'s throughput below 1 and an empty `Create`
//! key schema among these clauses too (measured 2026-12-18), and ExtendDB
//! answers those two with its own sentences in
//! [`crate::gsi_updates::validate_gsi_updates`]. A request that carries one of
//! them skips this check ([`create_keeps_its_sentence`]), so it keeps the
//! answer of the earlier rules: the table figures, the index names and the
//! `Create` sentence, each alone and in their earlier place (#2455).
//!
//! The same holds for a `Create` key `AttributeName` of 0 or more than 255
//! characters. The service lists `Value '<name>' at 'globalSecondaryIndexUpdates.
//! <i>.member.create.keySchema.<k>.member.attributeName' failed to satisfy
//! constraint: Member must have length ...` in the element's place among
//! these clauses (measured 2026-12-19 at 0 and 256 characters, before and
//! after an `Update` at 0 and 0). ExtendDB does not check that length in
//! `UpdateTable` (#2271), so such a request skips this check too and keeps
//! the undefined key sentence it answered before.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::UpdateTableInput;
use extenddb_core::validation::{INDEX_NAME_BOUNDS, KEY_ATTRIBUTE_NAME_BOUNDS, MemberFaults};
use serde_json::Value;

/// Whether an index `Create` of `input` has a throughput below 1, an empty
/// key schema, or a key `AttributeName` outside 1 to 255 characters. The
/// first two follow the rules [`crate::gsi_updates::validate_gsi_updates`]
/// applies to a `Create`: a `ProvisionedThroughput` with a figure below 1 (a
/// `Create` without one passes), and a `KeySchema` with no element. The
/// length is counted in characters, as `CreateTable` counts it. When one
/// holds, `handle_update_table` does not call [`refuse_member_faults`].
pub(crate) fn create_keeps_its_sentence(input: &UpdateTableInput) -> bool {
    input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|update| update.create.as_ref())
        .any(|create| {
            extenddb_core::validation::validate_index_throughput_minimum(
                &create.index_name,
                create.provisioned_throughput.as_ref(),
            )
            .is_err()
                || crate::gsi_create_keys::refuse_empty_key_schema(create).is_err()
                || create.key_schema.iter().any(|key| {
                    let (min, max) = KEY_ATTRIBUTE_NAME_BOUNDS;
                    !(min..=max).contains(&key.attribute_name.chars().count())
                })
        })
}

/// Refuse the request when a member constraint of its table throughput or
/// of an index update fails, naming every failed one.
///
/// # Errors
///
/// `ValidationException` listing up to 10 clauses.
pub(crate) fn refuse_member_faults(input: &UpdateTableInput) -> Result<(), DynamoDbError> {
    let mut faults = MemberFaults::default();
    if let Some(tp) = &input.provisioned_throughput {
        faults.capacity_below_one(
            tp.read_capacity_units,
            tp.write_capacity_units,
            "provisionedThroughput",
        );
    }
    let updates = input.global_secondary_index_updates.iter().flatten();
    for (position, update) in updates.enumerate() {
        let at = |action: &str, member: &str| {
            format!(
                "globalSecondaryIndexUpdates.{}.member.{action}.{member}",
                position + 1
            )
        };
        if let Some(create) = &update.create {
            faults.name(
                &create.index_name,
                &at("create", "indexName"),
                INDEX_NAME_BOUNDS,
                true,
            );
        }
        if let Some(upd) = &update.update {
            faults.name(
                &upd.index_name,
                &at("update", "indexName"),
                INDEX_NAME_BOUNDS,
                true,
            );
            if let Some(Value::Object(tp)) = &upd.provisioned_throughput {
                update_throughput_faults(&mut faults, tp, &at("update", "provisionedThroughput"));
            }
        }
        if let Some(delete) = &update.delete {
            faults.name(
                &delete.index_name,
                &at("delete", "indexName"),
                INDEX_NAME_BOUNDS,
                true,
            );
        }
    }
    faults.into_result()
}

/// The clauses of an index Update's `ProvisionedThroughput`, which the request
/// keeps as JSON. A figure that is missing or JSON `null` gets the not-null
/// clause, and a number is read as the table's figures are read
/// ([`extenddb_core::validation::capacity_figure`]): `0.5` and `-0` are 0,
/// `-1.5` is -1, and `-1e20` is -2^63 (measured 2026-12-17). A figure of
/// another JSON type is treated here as present and at least 1: it gets no
/// clause, and the other figure's clauses still answer. The service answers
/// such a request with `SerializationException` instead; that type fault is
/// tracked separately (#1012).
fn update_throughput_faults(
    faults: &mut MemberFaults,
    tp: &serde_json::Map<String, Value>,
    prefix: &str,
) {
    let figure = |member: &str| match tp.get(member) {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => Some(extenddb_core::validation::capacity_figure(n)),
        Some(_) => Some(1),
    };
    faults.capacity_figures(
        figure("ReadCapacityUnits"),
        figure("WriteCapacityUnits"),
        prefix,
    );
}

#[cfg(test)]
#[path = "gsi_update_members_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "gsi_update_members_create_tests.rs"]
mod create_tests;
