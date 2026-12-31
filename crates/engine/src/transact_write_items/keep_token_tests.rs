// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token a failed transactional write keeps.

use super::keep_token_of_cancelled;
use crate::batch_write_item::scripted::Scripted;
use extenddb_core::error::DynamoDbError;
use extenddb_storage::error::StorageError;

async fn answer(token: Option<&str>, e: StorageError) -> (DynamoDbError, Vec<String>) {
    let store = Scripted::new(Vec::new());
    let answer = keep_token_of_cancelled(&store, "acct", token, || "fp".to_owned(), e).await;
    (answer, store.kept())
}

fn cancelled() -> StorageError {
    StorageError::TransactionCanceled(Vec::new())
}

#[tokio::test]
async fn a_cancellation_keeps_its_token_in_the_stored_form_and_still_answers() {
    // The double fails every record, as a storage that cannot keep it.
    let (answer, kept) = answer(Some(r"a\b"), cancelled()).await;
    assert!(matches!(
        answer,
        DynamoDbError::TransactionCanceledException { .. }
    ));
    assert_eq!(kept, [r"a\\b/fp"]);
}

#[tokio::test]
async fn only_a_cancellation_with_a_token_keeps_one() {
    let (_, kept) = answer(None, cancelled()).await;
    assert!(kept.is_empty());
    let other = StorageError::Internal("down".to_owned());
    let (_, kept) = answer(Some("t"), other).await;
    assert!(kept.is_empty());
}
