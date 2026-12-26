// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A PutItem that loses its version check on every attempt (#802).
//!
//! The service commits every unconditional put that races another on one
//! key, so the put must not answer `TransactionConflict`. After the 20 sleeps
//! of its retry loop it answers `Transient`, which the engine sends as 503
//! `ServiceUnavailable` and the SDKs retry.

use crate::helpers::{isolated_account, isolated_engine};
use crate::update_item_retry::claim_table;
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement};
use extenddb_core::types::AttributeValue;
use extenddb_storage::DataEngine as _;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::test_hooks;

/// Each case: a table with a sort key, and a put with a condition that holds
/// on the stored item. The two write arms of `put_item_impl_inner` and a
/// conditional put each end in `Transient`.
const CASES: [(&str, bool, bool); 3] = [
    ("hash key, unconditional", false, false),
    ("sort key, unconditional", true, false),
    ("hash key, attribute_exists(id)", false, true),
];

#[tokio::test]
async fn a_put_that_loses_every_version_check_answers_transient() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let isolated = isolated_engine("plr1").await;
    let id_exists = Expr::Function {
        name: "attribute_exists".to_owned(),
        args: vec![Expr::Path(vec![PathElement::Attribute("id".to_owned())])],
    };
    for (case, sort_key, conditional) in CASES {
        let (input, mut item) = claim_table(sort_key);
        let account = isolated_account(&isolated, input).await;
        let key_info = &account.key_info;
        let maps = ExpressionMaps::default();
        isolated
            .engine
            .put_item(key_info, item.clone(), false, None, &maps, None)
            .await
            .unwrap_or_else(|e| panic!("{case}: the first put: {e:?}"));
        item.insert("n".to_string(), AttributeValue::N("1".to_string()));
        let condition = conditional.then_some(&id_exists);
        test_hooks::record_update_item_sleeps(&key_info.account_id);
        test_hooks::lose_update_item_writes(&key_info.account_id, usize::MAX);

        let result = isolated
            .engine
            .put_item(key_info, item, false, condition, &maps, None)
            .await;

        test_hooks::clear_update_item_losses(&key_info.account_id);
        let windows = test_hooks::take_update_item_sleeps(&key_info.account_id);
        assert!(
            matches!(result, Err(StorageError::Transient(_))),
            "{case}: a put that loses every version check must answer Transient, got {result:?}"
        );
        assert_eq!(
            windows,
            [4, 8, 16, 32, 64, 128]
                .into_iter()
                .chain([256; 14])
                .collect::<Vec<u64>>(),
            "{case}"
        );
    }
}
