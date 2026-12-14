// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Account management operations for `CassandraCatalogStore`.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use cdrs_tokio::types::IntoRustByName;
use extenddb_storage::management_store::{AccountDetail, OpError, OpResult};

use crate::catalog_store::CassandraCatalogStore;

impl CassandraCatalogStore {
    /// Create the account's keyspace and run every account migration on it,
    /// then write its `accounts` row. The catalog's status reads the account
    /// keyspaces from `accounts`, so a call that stops between the two (a
    /// killed server) leaves a keyspace no status counts, and the status
    /// stays `Current`. A retried call completes it: the keyspace is created
    /// with `IF NOT EXISTS`, the migrations its ledger records do not run
    /// again, and the row is written. A call for an account that exists
    /// finds its keyspace complete and answers `AlreadyExists`.
    pub(crate) async fn create_account_impl(
        &self,
        account_id: &str,
        account_name: &str,
    ) -> OpResult<()> {
        self.ensure_account_keyspace(account_id).await?;
        self.test_stop()?;

        let catalog_keyspace = self.catalog_keyspace();
        let query = format!(
            "INSERT INTO {catalog_keyspace}.accounts (account_id, account_name, created_at) VALUES (?, ?, toTimestamp(now())) IF NOT EXISTS"
        );

        let result = self
            .session()
            .run(
                Stmt::Lwt,
                &query,
                cdrs_tokio::query_values!(account_id, account_name),
            )
            .await
            .map_err(|e| {
                tracing::error!("create_account query failed: {e}");
                OpError::Internal("Database error".to_owned())
            })?;

        // Check LWT result
        let body = result.response_body().map_err(|e| {
            tracing::error!("create_account response_body failed: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        let applied = if let Some(rows) = body.into_rows() {
            if let Some(row) = rows.first() {
                row.get_r_by_name("[applied]").unwrap_or(false)
            } else {
                false
            }
        } else {
            false
        };

        if !applied {
            return Err(OpError::AlreadyExists("Account already exists".to_owned()));
        }

        // An account deleted before deletes removed them could have left its
        // IAM rows under this id. If they cannot be removed, remove the new
        // `accounts` row again, so that a retry is not refused while they
        // stay; the retry finds the keyspace complete.
        let cleared = self.delete_account_iam(account_id).await;
        if cleared.is_err()
            && let Err(e) = crate::cassandra_util::apply_lwt::<OpError>(
                self.session(),
                &format!("DELETE FROM {catalog_keyspace}.accounts WHERE account_id = ? IF EXISTS"),
                cdrs_tokio::query_values!(account_id),
                "create_account undo",
            )
            .await
        {
            tracing::error!("create_account: remove the new account after a failed clear: {e:?}");
        }
        cleared
    }

    pub(crate) async fn delete_account_impl(&self, account_id: &str) -> OpResult<()> {
        if !self.account_exists(account_id).await? {
            return Err(OpError::NotFound("Account not found".to_owned()));
        }

        let catalog_keyspace = self.catalog_keyspace();

        // Check if account has tables
        let tables_query = format!(
            "SELECT table_name FROM {catalog_keyspace}.tables WHERE account_id = ? LIMIT 1"
        );

        let has_tables = crate::cassandra_util::query_optional(
            self.session(),
            &tables_query,
            cdrs_tokio::query_values!(account_id),
            "delete_account",
        )
        .await?
        .is_some();

        if has_tables {
            return Err(OpError::HasDependents(
                "Cannot delete account with existing tables. Delete all tables first.".to_owned(),
            ));
        }

        // The account's users, groups, roles and everything they own go
        // first, as the foreign keys to `accounts` remove them on SQLite and
        // PostgreSQL. Left behind, a user could still sign in, and an account
        // created later with the same id would get them all.
        self.delete_account_iam(account_id).await?;

        // Backups outlive their source table, but cannot outlive the account
        // keyspace that stores their payload. Remove every denormalized and
        // authoritative catalog row before dropping that keyspace.
        let backup_query = format!(
            "SELECT backup_arn, table_name, created_at FROM {catalog_keyspace}.backups_by_account WHERE account_id = ?"
        );
        let backup_rows = crate::cassandra_util::query_rows::<OpError>(
            self.session(),
            &backup_query,
            cdrs_tokio::query_values!(account_id),
            "delete_account_backups",
        )
        .await?;
        for row in backup_rows {
            let backup_arn: String = row
                .get_r_by_name("backup_arn")
                .map_err(|e| OpError::Internal(format!("Parse backup ARN: {e}")))?;
            let table_name: String = row
                .get_r_by_name("table_name")
                .map_err(|e| OpError::Internal(format!("Parse backup table: {e}")))?;
            let created_at: i64 = row
                .get_r_by_name("created_at")
                .map_err(|e| OpError::Internal(format!("Parse backup timestamp: {e}")))?;
            // backups_by_table uses plain INSERT — plain DELETE is safe
            crate::cassandra_util::execute::<OpError>(
                self.session(),
                &format!(
                    "DELETE FROM {catalog_keyspace}.backups_by_table WHERE account_id = ? AND table_name = ? AND created_at = ? AND backup_arn = ?"
                ),
                cdrs_tokio::query_values!(account_id, table_name, created_at, backup_arn.as_str()),
                "delete_account_table_backup",
            )
            .await?;
            // backups_by_arn uses IF NOT EXISTS — must use IF EXISTS
            crate::cassandra_util::apply_lwt(
                self.session(),
                &format!(
                    "DELETE FROM {catalog_keyspace}.backups_by_arn WHERE account_id = ? AND backup_arn = ? IF EXISTS"
                ),
                cdrs_tokio::query_values!(account_id, backup_arn),
                "delete_account_backup",
            )
            .await?;
        }
        // backups_by_account uses plain INSERT — plain DELETE is safe
        crate::cassandra_util::execute::<OpError>(
            self.session(),
            &format!("DELETE FROM {catalog_keyspace}.backups_by_account WHERE account_id = ?"),
            cdrs_tokio::query_values!(account_id),
            "delete_account_backup_index",
        )
        .await?;

        // The streams the account's deleted tables kept. Their shards and
        // records go with the account keyspace below.
        crate::cassandra_util::execute::<OpError>(
            self.session(),
            &format!("DELETE FROM {catalog_keyspace}.deleted_table_streams WHERE account_id = ?"),
            cdrs_tokio::query_values!(account_id),
            "delete_account_deleted_table_streams",
        )
        .await?;

        // Quorum commit, so the console's quorum reads see the account gone.
        crate::cassandra_util::apply_lwt(
            self.session(),
            &format!("DELETE FROM {catalog_keyspace}.accounts WHERE account_id = ? IF EXISTS"),
            cdrs_tokio::query_values!(account_id),
            "delete_account",
        )
        .await?;

        // Drop account keyspace
        self.drop_account_keyspace(account_id).await?;

        Ok(())
    }

    pub(crate) async fn list_all_accounts_impl(&self) -> OpResult<Vec<(String, String)>> {
        let catalog_keyspace = self.catalog_keyspace();
        let query = format!("SELECT account_id, account_name FROM {catalog_keyspace}.accounts");

        let rows = crate::cassandra_util::query_rows(
            self.session(),
            &query,
            cdrs_tokio::query_values!(),
            "list_all_accounts",
        )
        .await?;

        let mut accounts = crate::cassandra_util::map_rows(
            rows,
            |row| {
                use crate::cassandra_util::get_column;
                Ok::<_, OpError>((
                    get_column::<String, _>(row, "account_id", "list_all_accounts")?,
                    get_column::<String, _>(row, "account_name", "list_all_accounts")?,
                ))
            },
            "list_all_accounts",
        )?;

        accounts.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(accounts)
    }

    pub(crate) async fn list_all_accounts_full_impl(
        &self,
    ) -> OpResult<Vec<(String, String, time::OffsetDateTime)>> {
        let catalog_keyspace = self.catalog_keyspace();
        let query =
            format!("SELECT account_id, account_name, created_at FROM {catalog_keyspace}.accounts");

        let rows = crate::cassandra_util::query_rows(
            self.session(),
            &query,
            cdrs_tokio::query_values!(),
            "list_all_accounts_full",
        )
        .await?;

        let mut accounts = crate::cassandra_util::map_rows(
            rows,
            |row| {
                use crate::cassandra_util::{get_column, get_timestamp};
                Ok::<_, OpError>((
                    get_column::<String, _>(row, "account_id", "list_all_accounts_full")?,
                    get_column::<String, _>(row, "account_name", "list_all_accounts_full")?,
                    get_timestamp(row, "created_at", "list_all_accounts_full")?,
                ))
            },
            "list_all_accounts_full",
        )?;

        accounts.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(accounts)
    }

    pub(crate) async fn list_accounts_for_impl(
        &self,
        account_id: &str,
    ) -> OpResult<Vec<(String, String)>> {
        let catalog_keyspace = self.catalog_keyspace();
        let query = format!(
            "SELECT account_id, account_name FROM {catalog_keyspace}.accounts WHERE account_id = ?"
        );

        let rows = crate::cassandra_util::query_rows(
            self.session(),
            &query,
            cdrs_tokio::query_values!(account_id),
            "list_accounts_for",
        )
        .await?;

        crate::cassandra_util::map_rows(
            rows,
            |row| {
                use crate::cassandra_util::get_column;
                Ok::<_, OpError>((
                    get_column::<String, _>(row, "account_id", "list_accounts_for")?,
                    get_column::<String, _>(row, "account_name", "list_accounts_for")?,
                ))
            },
            "list_accounts_for",
        )
    }

    pub(crate) async fn get_account_detail_impl(
        &self,
        account_id: &str,
    ) -> OpResult<Option<AccountDetail>> {
        let catalog_keyspace = self.catalog_keyspace();

        // Get account name
        let account_query =
            format!("SELECT account_name FROM {catalog_keyspace}.accounts WHERE account_id = ?");

        let account_row = crate::cassandra_util::query_optional(
            self.session(),
            &account_query,
            cdrs_tokio::query_values!(account_id),
            "get_account_detail",
        )
        .await?;

        let Some(row) = account_row else {
            return Ok(None);
        };

        let account_name: String =
            crate::cassandra_util::get_column(&row, "account_name", "get_account_detail")?;

        // Get users
        let users_query =
            format!("SELECT user_name FROM {catalog_keyspace}.iam_users WHERE account_id = ?");

        let users_rows = crate::cassandra_util::query_rows(
            self.session(),
            &users_query,
            cdrs_tokio::query_values!(account_id),
            "get_account_detail",
        )
        .await?;

        let mut users = crate::cassandra_util::map_rows(
            users_rows,
            |row| {
                use crate::cassandra_util::get_column;
                get_column::<String, _>(row, "user_name", "get_account_detail")
            },
            "get_account_detail",
        )?;
        users.sort();

        // Get groups
        let groups_query =
            format!("SELECT group_name FROM {catalog_keyspace}.iam_groups WHERE account_id = ?");

        let groups_rows = crate::cassandra_util::query_rows(
            self.session(),
            &groups_query,
            cdrs_tokio::query_values!(account_id),
            "get_account_detail",
        )
        .await?;

        let mut groups = crate::cassandra_util::map_rows(
            groups_rows,
            |row| {
                use crate::cassandra_util::get_column;
                get_column::<String, _>(row, "group_name", "get_account_detail")
            },
            "get_account_detail",
        )?;
        groups.sort();

        // Get roles
        let roles_query =
            format!("SELECT role_name FROM {catalog_keyspace}.iam_roles WHERE account_id = ?");

        let roles_rows = crate::cassandra_util::query_rows(
            self.session(),
            &roles_query,
            cdrs_tokio::query_values!(account_id),
            "get_account_detail",
        )
        .await?;

        let mut roles = crate::cassandra_util::map_rows(
            roles_rows,
            |row| {
                use crate::cassandra_util::get_column;
                get_column::<String, _>(row, "role_name", "get_account_detail")
            },
            "get_account_detail",
        )?;
        roles.sort();

        Ok(Some(AccountDetail {
            account_name,
            users,
            groups,
            roles,
        }))
    }

    pub(crate) async fn dashboard_counts_impl(&self) -> OpResult<(i64, i64)> {
        let catalog_keyspace = self.catalog_keyspace();

        // Count accounts
        let accounts_query = format!("SELECT account_id FROM {catalog_keyspace}.accounts");
        let accounts_rows = crate::cassandra_util::query_rows(
            self.session(),
            &accounts_query,
            cdrs_tokio::query_values!(),
            "dashboard_counts",
        )
        .await?;
        #[allow(clippy::cast_possible_wrap)]
        let account_count = accounts_rows.len() as i64;

        // Count admins
        let admins_query = format!("SELECT admin_name FROM {catalog_keyspace}.admin_users");
        let admins_rows = crate::cassandra_util::query_rows(
            self.session(),
            &admins_query,
            cdrs_tokio::query_values!(),
            "dashboard_counts",
        )
        .await?;
        #[allow(clippy::cast_possible_wrap)]
        let admin_count = admins_rows.len() as i64;

        Ok((account_count, admin_count))
    }

    pub(crate) async fn get_default_account_id_impl(&self) -> OpResult<Option<String>> {
        let keyspace = self.catalog_keyspace();
        let query =
            format!("SELECT value FROM {keyspace}.settings WHERE key = 'default_account_id'");
        let rows = crate::cassandra_util::query_rows::<extenddb_storage::error::StorageError>(
            self.session(),
            &query,
            cdrs_tokio::query_values!(),
            "default_account_id",
        )
        .await
        .map_err(|e| {
            tracing::error!("default_account_id: {e}");
            extenddb_storage::management_store::OpError::Internal("Database error".to_owned())
        })?;
        Ok(rows.into_iter().next().and_then(|row| {
            crate::cassandra_util::get_column::<String, extenddb_storage::error::StorageError>(
                &row,
                "value",
                "default_account_id",
            )
            .ok()
        }))
    }
}
