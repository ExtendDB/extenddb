// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PasswordHashStore` implementation for `CassandraCatalogStore`.
//!
//! Both reads run at `LOCAL_QUORUM`. The writes that change or remove these
//! hashes (`delete_admin`, `change_admin_password`, `delete_user`,
//! `change_user_password`) also commit at `LOCAL_QUORUM`, so a read issued
//! after one of them returns sees its result in the same datacenter.

use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::rows::Row;
use extenddb_storage::management_store::{OpError, OpResult, PasswordHashStore};
use futures::future::BoxFuture;

use crate::catalog_store::CassandraCatalogStore;

impl PasswordHashStore for CassandraCatalogStore {
    fn get_admin_password_hash(&self, admin_name: &str) -> BoxFuture<'_, OpResult<Option<String>>> {
        let admin_name = admin_name.to_owned();
        let session = self.session().clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            if names_no_principal(&[&admin_name]) {
                return Ok(None);
            }
            let query = format!(
                "SELECT password_hash FROM {catalog_keyspace}.admin_users WHERE admin_name = ?"
            );
            let rows = crate::cassandra_util::query_rows(
                &session,
                &query,
                cdrs_tokio::query_values!(admin_name.as_str()),
                "get_admin_password_hash",
            )
            .await?;
            password_hash_of(rows, "get_admin_password_hash")
        })
    }

    fn get_user_password_hash(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>> {
        let account_id = account_id.to_owned();
        let user_name = user_name.to_owned();
        let session = self.session().clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            if names_no_principal(&[&account_id, &user_name]) {
                return Ok(None);
            }
            let query = format!(
                "SELECT password_hash FROM {catalog_keyspace}.iam_users \
                 WHERE account_id = ? AND user_name = ?"
            );
            let rows = crate::cassandra_util::query_rows(
                &session,
                &query,
                cdrs_tokio::query_values!(account_id.as_str(), user_name.as_str()),
                "get_user_password_hash",
            )
            .await?;
            let hash = password_hash_of(rows, "get_user_password_hash")?;
            // A user of a deleted account has no password: its console
            // sessions end and it cannot log in.
            if hash.is_some() && !self.account_exists_quorum(&account_id).await? {
                return Ok(None);
            }
            Ok(hash)
        })
    }
}

/// Whether a login name with these parts names no admin or IAM user before
/// any lookup. An empty admin name, account id or user name names nobody: no
/// create accepts one. Cassandra refuses an empty partition key ("Key may not
/// be empty"), so the lookups answer "no such principal" for such a name
/// without a query, as the other backends do with one. An empty user name
/// is a clustering key, which Cassandra accepts and answers with no row;
/// the check covers it too, which saves that query.
pub(crate) fn names_no_principal(parts: &[&str]) -> bool {
    parts.iter().any(|part| part.is_empty())
}

/// The `password_hash` column of the first row: `None` when there is no row
/// or the column is null.
fn password_hash_of(rows: Vec<Row>, context: &str) -> OpResult<Option<String>> {
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    row.get_by_name("password_hash").map_err(|e| {
        tracing::error!("{context} parse password_hash: {e}");
        OpError::Internal("Database error".to_owned())
    })
}

#[cfg(test)]
mod tests {
    use super::names_no_principal;

    #[test]
    fn a_name_with_an_empty_part_names_no_principal() {
        assert!(names_no_principal(&[""]));
        assert!(names_no_principal(&["", "nobody"]));
        assert!(names_no_principal(&["123456789012", ""]));
        assert!(names_no_principal(&["", ""]));
        assert!(!names_no_principal(&["admin"]));
        assert!(!names_no_principal(&["123456789012", "alice"]));
        assert!(!names_no_principal(&["/"]));
    }
}
