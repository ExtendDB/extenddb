// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The two rules of `validate_gsi_updates` for a request that sets
//! BillingMode to PAY_PER_REQUEST (issue 1518, measured on 2026-12-29 against
//! a table name that does not exist, two sends per row).

use serde_json::{Value, json};

use super::tests::{create, input, message, warm_update};
use super::{ONE_ACTION_PER_ELEMENT, index_warm_throughput_only_operation, validate_gsi_updates};
use extenddb_core::types::UpdateTableInput;

fn with_mode(updates: Value, mode: Option<&str>) -> UpdateTableInput {
    let mut request = input(updates);
    request.billing_mode = mode.map(|m| serde_json::from_value(json!(m)).unwrap());
    request
}

fn pt_update(name: &str, throughput: Value) -> Value {
    json!({ "Update": { "IndexName": name, "ProvisionedThroughput": throughput } })
}

fn on_demand_sentence(name: &str) -> String {
    format!(
        "One or more parameter values were invalid: ProvisionedThroughput cannot not be \
         specified for index: {name} when BillingMode is PAY_PER_REQUEST"
    )
}

/// Measured 2026-12-29 (issue-1518 rows R1, R3, R4, R5, R7, R12, F16, F19, T4):
/// under BillingMode PAY_PER_REQUEST an Update with ProvisionedThroughput
/// is refused with the index named, ahead of the WarmThroughput rule and
/// in element order. Without BillingMode, or with PROVISIONED and a table
/// throughput, the request goes on to the table read.
#[test]
fn a_provisioned_throughput_on_an_update_is_refused_when_the_request_is_on_demand() {
    let five = json!({ "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 });
    let ppr = Some("PAY_PER_REQUEST");
    let plain = json!([pt_update("gsi", five.clone())]);
    assert_eq!(
        message(validate_gsi_updates(&with_mode(plain.clone(), ppr))),
        on_demand_sentence("gsi")
    );
    for mode in [None, Some("PROVISIONED")] {
        validate_gsi_updates(&with_mode(plain.clone(), mode)).expect("goes to the table read");
    }
    let mut beside_warm = pt_update("gup", five.clone());
    beside_warm["Update"]["WarmThroughput"] = json!({ "ReadUnitsPerSecond": 12000 });
    assert_eq!(
        message(validate_gsi_updates(&with_mode(json!([beside_warm]), ppr))),
        on_demand_sentence("gup")
    );
    let fraction = json!({ "ReadCapacityUnits": 1.5, "WriteCapacityUnits": 5, "Extra": 1 });
    assert_eq!(
        message(validate_gsi_updates(&with_mode(
            json!([pt_update("gs1", fraction)]),
            ppr
        ))),
        on_demand_sentence("gs1")
    );
    assert_eq!(
        message(validate_gsi_updates(&with_mode(
            json!([pt_update("gs1", five.clone()), warm_update("gs2")]),
            ppr
        ))),
        on_demand_sentence("gs1")
    );
    let mut two_actions = pt_update("gs2", five.clone());
    two_actions["Delete"] = json!({ "IndexName": "gs3" });
    assert_eq!(
        message(validate_gsi_updates(&with_mode(
            json!([pt_update("gs1", five.clone()), two_actions]),
            ppr
        ))),
        on_demand_sentence("gs1")
    );
    let mut undefined = create("gs1");
    undefined["Create"]["KeySchema"][0]["AttributeName"] = json!("nope");
    assert_ne!(
        message(validate_gsi_updates(&with_mode(
            json!([undefined, pt_update("gs2", five)]),
            ppr
        ))),
        on_demand_sentence("gs2")
    );
}

/// Measured 2026-12-29 (issue-1518 rows R10, F2, F3, F14, F15, F25, F26,
/// F32, F33, G9, G10): under BillingMode PAY_PER_REQUEST an Update carrying only
/// WarmThroughput gets the only-operation sentence, in element order with
/// the PAY_PER_REQUEST throughput rule, after the empty-element and
/// one-action rules of the same element. Without BillingMode it is stored.
#[test]
fn a_warm_throughput_update_is_refused_when_the_request_is_on_demand() {
    let five = json!({ "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 });
    let ppr = Some("PAY_PER_REQUEST");
    let warm_sentence = index_warm_throughput_only_operation("gsi1");
    let mut two_actions = pt_update("gsi2", five.clone());
    two_actions["Delete"] = json!({ "IndexName": "gsi3" });
    for updates in [
        json!([warm_update("gsi1")]),
        json!([warm_update("gsi1"), pt_update("gsi2", five.clone())]),
        json!([warm_update("gsi1"), {}]),
        json!([warm_update("gsi1"), two_actions.clone()]),
        json!([warm_update("gsi1"), create("gc1")]),
    ] {
        assert_eq!(
            message(validate_gsi_updates(&with_mode(updates.clone(), ppr))),
            warm_sentence,
            "{updates}"
        );
    }
    validate_gsi_updates(&with_mode(json!([warm_update("gsi1")]), None)).expect("stored");
    let mut undefined = create("gc1");
    undefined["Create"]["KeySchema"][0]["AttributeName"] = json!("nope");
    assert_ne!(
        message(validate_gsi_updates(&with_mode(
            json!([undefined, warm_update("gsi1")]),
            ppr
        ))),
        warm_sentence
    );
    assert_eq!(
        message(validate_gsi_updates(&with_mode(
            json!([{}, pt_update("gs2", five.clone())]),
            ppr
        ))),
        "One or more parameter values were invalid: GlobalSecondaryIndexUpdate must contain \
         Create, Update, or Delete"
    );
    let mut first = warm_update("gs1");
    first["Delete"] = json!({ "IndexName": "gs2" });
    assert_eq!(
        message(validate_gsi_updates(&with_mode(
            json!([first, pt_update("gs3", five.clone())]),
            ppr
        ))),
        ONE_ACTION_PER_ELEMENT
    );
    for mut same in [pt_update("gs1", five), warm_update("gs1")] {
        same["Delete"] = json!({ "IndexName": "gs2" });
        assert_eq!(
            message(validate_gsi_updates(&with_mode(json!([same]), ppr))),
            ONE_ACTION_PER_ELEMENT
        );
    }
}

/// Measured 2026-12-29 (issue-1518 rows R2, F17, F18, F20, F21, F27 to
/// F29, G12, G15, N19): a ReadCapacityUnits or WriteCapacityUnits of any
/// Update that is absent, not a number or below 1 answers its member
/// clauses on the service, ahead of both PAY_PER_REQUEST rules, so neither
/// rule answers such a request here.
#[test]
fn a_member_fault_in_any_update_throughput_is_not_answered_with_an_on_demand_rule() {
    let five = json!({ "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 });
    for fault in [
        json!({ "ReadCapacityUnits": 0, "WriteCapacityUnits": 5 }),
        json!({ "ReadCapacityUnits": 5, "WriteCapacityUnits": 0 }),
        json!({ "ReadCapacityUnits": 0.5, "WriteCapacityUnits": 5 }),
        json!({ "ReadCapacityUnits": "5", "WriteCapacityUnits": 5 }),
        json!({ "ReadCapacityUnits": 5 }),
        json!({ "WriteCapacityUnits": 5 }),
        json!({ "ReadCapacityUnits": null, "WriteCapacityUnits": 5 }),
        json!({}),
        json!([]),
    ] {
        for updates in [
            json!([pt_update("gsi1", fault.clone())]),
            json!([
                pt_update("gsi1", five.clone()),
                pt_update("gsi2", fault.clone())
            ]),
            json!([warm_update("gsi1"), pt_update("gsi2", fault.clone())]),
            json!([pt_update("gsi1", fault.clone()), warm_update("gsi2")]),
        ] {
            validate_gsi_updates(&with_mode(updates.clone(), Some("PAY_PER_REQUEST")))
                .unwrap_or_else(|e| panic!("{updates}: {e:?}"));
        }
    }
}
