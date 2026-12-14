// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Migration 14, `deleted_table_streams`, MongoDB: the catalog collection
//! `deleted_table_streams`, where DeleteTable keeps what a deleted table's
//! stream needs to stay describable and readable for the retention window,
//! with an index on `{account_id, table_name}`, which the stream readers
//! look a stream ARN's table up by. A second run changes nothing.
//!
//! The checksum test pins this file once the migration is released. The
//! module is excluded from rustfmt and clippy so neither can require an
//! edit.

use async_trait::async_trait;
use bson::{Document, doc};
use extenddb_storage::migrations::{CodeBody, Done, MigrationError};
use mongodb::IndexModel;

use super::MongoStores;

/// This module, whose SHA-256 the checksum test pins.
pub(crate) const SOURCE: &str = include_str!("m0014_deleted_table_streams.rs");

/// Recorded as this migration's checksum. Changes only with a new migration.
const FINGERPRINT: &str = "0014_deleted_table_streams/mongodb/1";

/// The server's answer to creating a collection that exists.
const NAMESPACE_EXISTS: i32 = 48;

/// The collection this migration creates.
const CREATED: &str = "deleted_table_streams";

/// Migration 14's catalog body.
pub(crate) struct DeletedTableStreams;

#[async_trait]
impl CodeBody<MongoStores> for DeletedTableStreams {
    fn fingerprint(&self) -> &'static str {
        FINGERPRINT
    }

    async fn detect(&self, _stores: &MongoStores) -> Result<Vec<String>, MigrationError> {
        Ok(Vec::new())
    }

    async fn run(&self, stores: &MongoStores) -> Result<Done, MigrationError> {
        let db = &stores.catalog;
        stores
            .request(format!("create the collection {}.{CREATED}", db.name()), async {
                match db.create_collection(CREATED).await {
                    Err(e) if command_code(&e) == Some(NAMESPACE_EXISTS) => Ok(()),
                    other => other,
                }
            })
            .await?;
        let model = IndexModel::builder().keys(doc! { "account_id": 1, "table_name": 1 }).build();
        let created = db.collection::<Document>(CREATED);
        stores
            .request(
                format!("create the index {{ account_id: 1, table_name: 1 }} on {}.{CREATED}", db.name()),
                async { created.create_index(model).await.map(|_| ()) },
            )
            .await?;
        Ok(Done::default())
    }
}

fn command_code(error: &mongodb::error::Error) -> Option<i32> {
    match error.kind.as_ref() {
        mongodb::error::ErrorKind::Command(command) => Some(command.code),
        _ => None,
    }
}
