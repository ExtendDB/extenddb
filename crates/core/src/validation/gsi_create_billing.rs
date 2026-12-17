// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The throughput of an `UpdateTable` `GlobalSecondaryIndexUpdates` `Create`
//! against the table's billing mode, for a request that carries no
//! `BillingMode`.
//!
//! The engine applies the two rules at their places in the order of the
//! refusals, against the table it reads before the store's write. Each store
//! applies them again against the billing mode it reads under its own lock or
//! transaction, so that a billing mode switch that commits between the two
//! reads cannot store an index against the mode the table then has. Both use
//! the functions here, so the sentences are the same.

use crate::types::{CreateGsiAction, UpdateTableInput};

/// The sentence for a PROVISIONED table's `Create` without
/// `ProvisionedThroughput`, naming `index`.
#[must_use]
pub fn throughput_required(index: &str) -> String {
    format!(
        "One or more parameter values were invalid: Both ReadCapacityUnits and \
         WriteCapacityUnits must be specified for index: {index}"
    )
}

/// The sentence for a PAY_PER_REQUEST table's `Create` with
/// `ProvisionedThroughput`, naming `index`.
#[must_use]
pub fn throughput_forbidden(index: &str) -> String {
    format!(
        "One or more parameter values were invalid: Neither ReadCapacityUnits nor \
         WriteCapacityUnits can be specified for index: {index} when BillingMode is \
         PAY_PER_REQUEST"
    )
}

fn creates(input: &UpdateTableInput) -> impl Iterator<Item = &CreateGsiAction> {
    input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.create.as_ref())
}

/// The refusal of the first `Create` without `ProvisionedThroughput`, when the
/// request carries no `BillingMode` and the table is PROVISIONED
/// (`pay_per_request` false).
#[must_use]
pub fn create_without_throughput_refusal(
    input: &UpdateTableInput,
    pay_per_request: bool,
) -> Option<String> {
    if input.billing_mode.is_some() || pay_per_request {
        return None;
    }
    creates(input)
        .find(|c| c.provisioned_throughput.is_none())
        .map(|c| throughput_required(&c.index_name))
}

/// The refusal of the first `Create` with `ProvisionedThroughput`, when the
/// request carries no `BillingMode` and the table is PAY_PER_REQUEST
/// (`pay_per_request` true).
#[must_use]
pub fn create_with_throughput_refusal(
    input: &UpdateTableInput,
    pay_per_request: bool,
) -> Option<String> {
    if input.billing_mode.is_some() || !pay_per_request {
        return None;
    }
    creates(input)
        .find(|c| c.provisioned_throughput.is_some())
        .map(|c| throughput_forbidden(&c.index_name))
}

/// Either refusal, for a store that checks a request the engine passed. Only
/// one of the two can apply to a given mode.
#[must_use]
pub fn create_throughput_refusal(
    input: &UpdateTableInput,
    pay_per_request: bool,
) -> Option<String> {
    create_without_throughput_refusal(input, pay_per_request)
        .or_else(|| create_with_throughput_refusal(input, pay_per_request))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn input(updates: Value, billing_mode: Option<&str>) -> UpdateTableInput {
        let mut body = json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": updates,
        });
        if let Some(mode) = billing_mode {
            body["BillingMode"] = json!(mode);
        }
        serde_json::from_value(body).unwrap()
    }

    fn create(name: &str, throughput: bool) -> Value {
        let mut c = json!({
            "IndexName": name,
            "KeySchema": [{ "AttributeName": "h", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "KEYS_ONLY" },
        });
        if throughput {
            c["ProvisionedThroughput"] = json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
        }
        json!({ "Create": c })
    }

    #[test]
    fn a_store_refuses_against_the_mode_it_reads() {
        let without = input(json!([create("gsin", false)]), None);
        assert_eq!(
            create_throughput_refusal(&without, false),
            Some(throughput_required("gsin"))
        );
        assert_eq!(create_throughput_refusal(&without, true), None);
        let with = input(json!([create("gsin", true)]), None);
        assert_eq!(
            create_throughput_refusal(&with, true),
            Some(throughput_forbidden("gsin"))
        );
        assert_eq!(create_throughput_refusal(&with, false), None);
    }

    #[test]
    fn a_request_with_billing_mode_is_not_refused_here() {
        for mode in ["PROVISIONED", "PAY_PER_REQUEST"] {
            let r = input(
                json!([create("gsia", false), create("gsin", true)]),
                Some(mode),
            );
            assert_eq!(create_throughput_refusal(&r, false), None);
            assert_eq!(create_throughput_refusal(&r, true), None);
        }
    }

    #[test]
    fn the_first_create_with_throughput_is_named() {
        let r = input(
            json!([
                create("gsia", false),
                create("gsib", true),
                create("gsic", true)
            ]),
            None,
        );
        assert_eq!(
            create_with_throughput_refusal(&r, true),
            Some(throughput_forbidden("gsib"))
        );
    }
}
