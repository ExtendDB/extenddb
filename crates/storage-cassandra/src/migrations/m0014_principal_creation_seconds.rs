// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Migration 14, `principal_creation_seconds`, Cassandra: the creation time
//! of every user and role, in whole seconds.
//!
//! The `aws:userid` of a user or role hashes the RFC 3339 text of its
//! creation time (`extenddb_auth::policy::principal_id`). Earlier releases
//! read a Cassandra timestamp in whole seconds. This release reads it to the
//! millisecond (#1831), so a row stored with a nonzero millisecond would
//! read as other text and give the principal another id. The body sets each
//! such `created_at` to the second that earlier releases read: the
//! milliseconds divided by 1000, toward zero, as they divided them.
//! `time`'s `Rfc3339` format writes a whole second with no fraction, so the
//! row reads as the text those releases hashed and keeps its id. A row
//! created after the migration keeps its milliseconds.
//!
//! The body reads every row of `iam_users` and `iam_roles`, which hold the
//! users and roles of every account. Each write is a lightweight transaction
//! conditioned on the value read, so it does not create a row deleted since
//! the read or change a row created again since. A row in whole seconds is
//! not written, so a second run writes nothing, and a run stopped part way
//! runs again from the start.
//!
//! The checksum test pins this file (`SOURCE`) once the migration is
//! released. The module is excluded from rustfmt and clippy so neither can
//! require an edit.

use async_trait::async_trait;
use cdrs_tokio::consistency::Consistency;
use extenddb_storage::migrations::{CodeBody, Done, MigrationError};

use super::CassandraStores;
use super::connect::{column, nullable, rows};
use super::locks::lwt;

/// This module, whose SHA-256 the checksum test pins.
pub(crate) const SOURCE: &str = include_str!("m0014_principal_creation_seconds.rs");

/// Recorded as this migration's checksum. Changes only with a new migration.
const FINGERPRINT: &str = "0014_principal_creation_seconds/cassandra/1";

/// The tables of users and roles, each with the column that names a row in
/// its account.
const TABLES: [(&str, &str); 2] = [("iam_users", "user_name"), ("iam_roles", "role_name")];

/// Migration 14's catalog body.
pub(crate) struct PrincipalCreationSeconds;

#[async_trait]
impl CodeBody<CassandraStores> for PrincipalCreationSeconds {
    fn fingerprint(&self) -> &'static str {
        FINGERPRINT
    }

    /// Nothing this migration finds stops it.
    async fn detect(&self, _stores: &CassandraStores) -> Result<Vec<String>, MigrationError> {
        Ok(Vec::new())
    }

    async fn run(&self, stores: &CassandraStores) -> Result<Done, MigrationError> {
        let catalog = stores.catalog_keyspace();
        let mut notes = Vec::new();
        for (table, name) in TABLES {
            let written = to_whole_seconds(stores, &catalog, table, name).await?;
            if written > 0 {
                notes.push(format!(
                    "set created_at of {written} row(s) of {table} to whole seconds"
                ));
            }
        }
        Ok(Done { notes })
    }
}

/// Set `created_at` of every row of `table` whose creation time has a
/// nonzero millisecond to [`whole_seconds`] of it; returns how many rows were
/// written. A row whose write does not apply (deleted, or created again,
/// since the read) is left as it is.
async fn to_whole_seconds(
    stores: &CassandraStores,
    catalog: &str,
    table: &str,
    name: &str,
) -> Result<u32, MigrationError> {
    let context = format!("set the creation times of {table} to whole seconds");
    let found = rows(
        &stores.session,
        &format!("SELECT account_id, {name}, created_at FROM {catalog}.{table}"),
        cdrs_tokio::query_values!(),
        Consistency::Quorum,
        &context,
    )
    .await?;
    stores.progress();
    let mut written = 0_u32;
    for row in found {
        let Some(millis) = nullable::<i64>(&row, "created_at", &context)? else {
            continue;
        };
        let seconds = whole_seconds(millis);
        if seconds == millis {
            continue;
        }
        let account_id: String = column(&row, "account_id", &context)?;
        let principal: String = column(&row, name, &context)?;
        stores.check()?;
        let update = format!(
            "UPDATE {catalog}.{table} SET created_at = ? WHERE account_id = ? AND {name} = ? \
             IF created_at = ?"
        );
        let values =
            cdrs_tokio::query_values!(seconds, account_id.as_str(), principal.as_str(), millis);
        let (done, _) = lwt(&stores.session, &update, values, &context).await?;
        stores.progress();
        written += u32::from(done);
    }
    Ok(written)
}

/// The creation time, in milliseconds, that an earlier release read for one
/// stored as `millis`: whole seconds, divided toward zero as `millis / 1000`
/// divides.
pub(super) fn whole_seconds(millis: i64) -> i64 {
    millis / 1000 * 1000
}
