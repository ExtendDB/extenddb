// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A global secondary index (GSI) of a PROVISIONED `CreateTable` that carries
//! no `ProvisionedThroughput`, and a GSI of a PAY_PER_REQUEST one that carries
//! a `ProvisionedThroughput` (the last paragraphs).
//!
//! DynamoDB refuses it with `ValidationException` `One or more parameter
//! values were invalid: ProvisionedThroughput is not specified for index:
//! <name>`, naming the first such index in request order, whether
//! `BillingMode` is `PROVISIONED` or absent (measured in us-east-1 on
//! 2026-12-09, each request twice). A `WarmThroughput` or
//! `OnDemandThroughput` on the index does not stand in for it.
//!
//! Where it sits among the other `CreateTable` checks that ExtendDB makes
//! (same measurements, and the vector index and order rows of 2026-12-09):
//!
//! - After the checks `validate_create_table_constraints` makes (the table's
//!   own throughput, a throughput below 1, an index name), after a tag key
//!   prefixed `aws:`, after a name defined twice in `AttributeDefinitions`,
//!   and after the table's own key schema shape.
//! - After an empty key schema of any GSI, and after the member constraints of
//!   a vector index (a missing `Projection`, its name, `Dimensions` below 1,
//!   an empty vector attribute name). Its other rules (`Dimensions` above
//!   4096, the search schema, the count, the billing mode, conflicting
//!   dimensions, a defined vector attribute) come after.
//! - After an undefined key attribute of the table, which the service also
//!   reports before the local secondary index faults and the GSIs listed
//!   before this one.
//! - After the faults of the local secondary indexes, in this order: their
//!   key schema, their count, a table without a range key, an undefined key,
//!   and their projection. A key attribute named twice in an LSI answers
//!   before its key schema checks (measured on 2026-12-08, recorded in
//!   `tests/test_key_schema_repeated_attribute.py`). On 2026-12-10, beside a
//!   GSI without throughput, an LSI `[pk HASH, pk HASH]` got the repeated-name
//!   sentence (recorded in `tests/test_provisioned_gsi_throughput.py`). Its
//!   second element is not RANGE, so that LSI also breaks the LSI key schema
//!   rule: on 2026-12-16 (2 of 2 each), `[pk HASH, g HASH]` without the repeat
//!   got the sentence for a second element that is not RANGE, and with the
//!   repeat the request got the repeated-name sentence. So the repeat answers
//!   before the LSI key schema check as well as before the throughput
//!   sentence. Its place against the other faults in this list is not
//!   measured.
//! - After the faults of each GSI listed before it, index by index: its key
//!   schema shape, an undefined key, and its projection. A key attribute named
//!   twice in such a GSI answers before this sentence (measured on 2026-12-10,
//!   with a GSI whose key schema is two HASH elements of one name, a valid GSI
//!   key shape, recorded in `tests/test_provisioned_gsi_throughput.py`) and
//!   before its own shape checks (measured on 2026-12-08, recorded in
//!   `tests/test_key_schema_repeated_attribute.py`, and on 2026-12-13 beside a
//!   GSI without throughput, for `[g RANGE, g RANGE]` and
//!   `[a HASH, b RANGE, a HASH]`, 2 of 2 each); its place against the other
//!   faults in this list is not measured. With a first GSI `[g HASH, h HASH]`
//!   that has throughput, listed before the GSI without throughput, the
//!   request gets the throughput sentence for the GSI without throughput
//!   (measured on 2026-12-13, 2 of 2).
//! - Before the faults of the index it names: its key schema shape, a key
//!   attribute with no definition, a key attribute named twice, and its
//!   projection.
//! - Before an unused attribute definition, a repeated index name, the GSI
//!   count, the stream specification, and the account's throughput limits.
//!
//! The service also reports some faults first that ExtendDB does not check at
//! all, so ExtendDB answers this sentence for them: a table
//! `OnDemandThroughput` on a PROVISIONED table, a `ResourcePolicy` that is
//! not JSON, and more than 20 `NonKeyAttributes` on one index.
//!
//! A GSI of a `PAY_PER_REQUEST` `CreateTable` that carries a
//! `ProvisionedThroughput` gets `ProvisionedThroughput should not be
//! specified for index: <name> when BillingMode is PAY_PER_REQUEST` at the
//! same place (measured in us-east-1 on 2026-12-28, each request twice):
//! after an undefined table key, the faults of the local secondary indexes
//! (their key schema, a repeated key name, a table without a range key, an
//! undefined key, their projection), and the shape, an undefined key, a
//! repeated key name and the projection of each GSI listed before it. It
//! answers before the shape, an undefined key and a repeated key name of the
//! index it names, before that index's projection, and before the stream
//! specification. A GSI listed after it with a shape fault does not answer
//! first. A repeated key name of an LSI or of an earlier GSI answers first
//! when the two elements have one key type. A HASH and a RANGE of one name
//! answer "Both the Hash Key and the Range Key element in the KeySchema have
//! the same name" first on DynamoDB, and ExtendDB answers the PAY_PER_REQUEST
//! sentence instead (#1073, #1596).
//! Two local secondary indexes of one name answer "Duplicate index name"
//! first on DynamoDB (measured 2026-12-28, 2 of 2), and ExtendDB does not
//! (#2976). An LSI that carries the name of an earlier GSI answers
//! "Duplicate index name" first on both billing modes, and ExtendDB does not
//! (#2976). Repeated `NonKeyAttributes` on an earlier GSI answer first on
//! DynamoDB (#3026), and on PROVISIONED so does an `OnDemandThroughput` on an
//! earlier GSI (#1824); ExtendDB answers neither first. An empty key schema of
//! a GSI is a member constraint on DynamoDB that ExtendDB lacks (#1109,
//! #2814). With one on the request, the key schema checks run as before this
//! rule and check the throughput of their own index only.
//! The place against the vector index member constraints is not measured. An
//! empty `NonKeyAttributes`, more than 20 of them, and on PROVISIONED a
//! throughput below 1 on an earlier GSI are member constraints on DynamoDB
//! (#2916, #2953, #1109).

use super::vector_members::validate_vector_index_member_constraints;
use super::{
    check_projection, validate_gsi_billing, validate_gsi_key_schema_list,
    validate_index_key_definitions, validate_local_index_faults,
};
use crate::error::DynamoDbError;
use crate::limits::LimitsConfig;
use crate::types::{BillingMode, CreateTableInput};

/// Refuse a PROVISIONED `CreateTable` whose GSI has no
/// `ProvisionedThroughput`, or a `PAY_PER_REQUEST` one whose GSI has one,
/// after the checks the service makes first (see the module documentation).
/// Any other request passes unchanged.
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub(super) fn validate_gsi_throughput_specified(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
) -> Result<(), DynamoDbError> {
    let on_demand = input.billing_mode == Some(BillingMode::PayPerRequest);
    let gsis = input
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default();
    let Some(position) = gsis
        .iter()
        .position(|g| g.provisioned_throughput.is_some() == on_demand)
    else {
        return Ok(());
    };
    // An empty GSI key schema is a member constraint the service reports
    // before this rule; `validate_gsi_key_schemas` answers it, as before.
    if gsis.iter().any(|g| g.key_schema.is_empty()) {
        return Ok(());
    }

    validate_vector_index_member_constraints(input)?;

    validate_local_index_faults(input, limits, refuse_repeated_key_attribute)?;

    // Each GSI listed before it, in turn: its key schema shape, its key
    // definitions, its projection.
    let recorded = !refuse_repeated_key_attribute;
    for gsi in &gsis[..position] {
        validate_gsi_key_schema_list(
            input,
            limits,
            std::slice::from_ref(gsi),
            refuse_repeated_key_attribute,
        )?;
        validate_index_key_definitions(&gsi.key_schema, &input.attribute_definitions, recorded)?;
        check_projection(&gsi.projection)?;
    }

    if on_demand {
        return validate_gsi_billing(&gsis[position], BillingMode::PayPerRequest);
    }
    Err(DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: ProvisionedThroughput is not specified \
         for index: {}",
        gsis[position].index_name
    )))
}

#[cfg(test)]
mod tests;
