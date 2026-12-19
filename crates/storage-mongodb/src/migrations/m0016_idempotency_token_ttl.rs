// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Migration 16, `idempotency_token_ttl`, MongoDB: keep the documents of the
//! data database's `idempotency_tokens` collection for the 10 minutes the
//! service keeps a `TransactWriteItems` token. Migration 1 gave the
//! collection a TTL index of 540 s on `created_at`, so the TTL monitor could
//! delete a token from 540 s on, and a retry inside the 10 minutes ran again
//! as a new request (#2485).
//!
//! The body creates a TTL index of 600 s on `created_at` in descending
//! order, `created_at_-1`, and then drops migration 1's `created_at_1`. The
//! new index has another key because `--reconverge` runs migration 1's data
//! body again: its request to create `created_at_1` with 540 s fails with
//! IndexOptionsConflict (code 85) on an index of that key with other
//! options. With the other key it creates `created_at_1` again, and this
//! body, which runs after it, drops it again. Until it does, the TTL monitor
//! can delete a token older than 540 s.
//!
//! Every request is safe to send again: creating an index that exists with
//! the same key and options succeeds, and dropping an index that does not
//! exist fails with IndexNotFound (code 27), which is accepted by its code.
//!
//! The checksum test pins this file once the migration is released. The
//! module is excluded from rustfmt and clippy so neither can require an
//! edit, and keeps its collection and index names here instead of reading
//! the crate's, which may change.

use std::time::Duration;

use async_trait::async_trait;
use bson::{Document, doc};
use extenddb_storage::migrations::{CodeBody, Done, MigrationError};
use mongodb::IndexModel;
use mongodb::options::IndexOptions;

use super::MongoStores;

/// This module, whose SHA-256 the checksum test pins.
pub(crate) const SOURCE: &str = include_str!("m0016_idempotency_token_ttl.rs");

/// Recorded as this migration's checksum. Changes only with a new migration.
const FINGERPRINT: &str = "0016_idempotency_token_ttl/mongodb/1";

/// IndexNotFound: `dropIndexes` of an index that does not exist.
const INDEX_NOT_FOUND: i32 = 27;

/// The collection, and the TTL index migration 1 created on it.
const COLLECTION: &str = "idempotency_tokens";
const BASELINE_INDEX: &str = "created_at_1";

/// Migration 16's data body.
pub(crate) struct IdempotencyTokenTtl;

#[async_trait]
impl CodeBody<MongoStores> for IdempotencyTokenTtl {
    fn fingerprint(&self) -> &'static str {
        FINGERPRINT
    }

    /// Nothing this migration finds stops it.
    async fn detect(&self, _stores: &MongoStores) -> Result<Vec<String>, MigrationError> {
        Ok(Vec::new())
    }

    async fn run(&self, stores: &MongoStores) -> Result<Done, MigrationError> {
        let db = &stores.data;
        let tokens = db.collection::<Document>(COLLECTION);
        let options = IndexOptions::builder().expire_after(Duration::from_secs(600)).build();
        let model = IndexModel::builder().keys(doc! { "created_at": -1 }).options(options).build();
        stores
            .request(format!("create the index created_at_-1 on {}.{COLLECTION}", db.name()), async {
                tokens.create_index(model).await.map(|_| ())
            })
            .await?;
        stores
            .request(format!("drop the index {BASELINE_INDEX} on {}.{COLLECTION}", db.name()), async {
                match tokens.drop_index(BASELINE_INDEX).await {
                    Err(e) if command_code(&e) == Some(INDEX_NOT_FOUND) => Ok(()),
                    other => other,
                }
            })
            .await?;
        Ok(Done::default())
    }
}

/// The server's error code of a failed command, if it reported one.
fn command_code(error: &mongodb::error::Error) -> Option<i32> {
    match error.kind.as_ref() {
        mongodb::error::ErrorKind::Command(command) => Some(command.code),
        _ => None,
    }
}
