// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! User management operations for `PostgresCatalogStore`.

use extenddb_storage::management_store::{OpError, OpResult, UserDetail};

use super::database_error;
use super::policies::{delete_login_history, delete_principal_attachments};
use crate::catalog_store::PostgresCatalogStore;
use crate::pg_util::{is_fk_violation, is_unique_violation};

impl PostgresCatalogStore {
    pub(crate) async fn create_user_impl(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: Option<&str>,
    ) -> OpResult<()> {
        let user_arn = format!("arn:aws:iam::{account_id}:user/{user_name}");

        let mut tx = self.pool().begin().await.map_err(|e| {
            tracing::error!("create_user begin transaction: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        let result = sqlx::query(
            "INSERT INTO iam_users (account_id, user_name, user_arn, password_hash) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(account_id)
        .bind(user_name)
        .bind(&user_arn)
        .bind(password_hash)
        .execute(&mut *tx)
        .await;

        match result {
            Ok(_) => {}
            Err(e) if is_unique_violation(&e) => {
                return Err(OpError::AlreadyExists("IAM user already exists".to_owned()));
            }
            Err(e) if is_fk_violation(&e) => {
                return Err(OpError::NotFound("Account not found".to_owned()));
            }
            Err(e) => {
                tracing::error!("create_user failed: {e}");
                return Err(OpError::Internal("Database error".to_owned()));
            }
        }

        // A user deleted before deletes removed these could have left its
        // inline policies and boundary under this name.
        delete_principal_attachments(&mut tx, account_id, "user", user_name).await?;
        delete_login_history(
            &mut tx,
            extenddb_storage::CatalogStore::secret_keys(self),
            account_id,
            user_name,
        )
        .await?;

        // Seed default self-service policy.
        let self_service_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": [
                    "iam:CreateAccessKey",
                    "iam:DeleteAccessKey",
                    "iam:ListAccessKeys",
                    "iam:ChangePassword"
                ],
                "Resource": format!("arn:aws:iam::{account_id}:user/{user_name}")
            }]
        });

        if let Err(e) = sqlx::query(
            "INSERT INTO iam_policies (account_id, principal_type, principal_name, policy_name, policy_document) \
             VALUES ($1, 'user', $2, 'SelfServicePolicy', $3) ON CONFLICT DO NOTHING",
        )
        .bind(account_id)
        .bind(user_name)
        .bind(&self_service_policy)
        .execute(&mut *tx)
        .await
        {
            tracing::error!("seed self-service policy failed: {e}");
            return Err(OpError::Internal("Database error".to_owned()));
        }

        tx.commit().await.map_err(|e| {
            tracing::error!("create_user commit: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        Ok(())
    }

    pub(crate) async fn delete_user_impl(&self, account_id: &str, user_name: &str) -> OpResult<()> {
        let mut tx = self.pool().begin().await.map_err(|e| {
            tracing::error!("delete_user begin transaction: {e}");
            OpError::Internal("Database error".to_owned())
        })?;
        // The foreign keys remove the user's access keys, tags and group
        // memberships. Its inline policies and boundary have none.
        let result = sqlx::query("DELETE FROM iam_users WHERE account_id = $1 AND user_name = $2")
            .bind(account_id)
            .bind(user_name)
            .execute(&mut *tx)
            .await;
        match result {
            Ok(r) if r.rows_affected() == 0 => {
                return Err(OpError::NotFound("IAM user not found".to_owned()));
            }
            Ok(_) => {}
            Err(e) => {
                tracing::error!("delete_user failed: {e}");
                return Err(OpError::Internal("Database error".to_owned()));
            }
        }
        delete_principal_attachments(&mut tx, account_id, "user", user_name).await?;
        delete_login_history(
            &mut tx,
            extenddb_storage::CatalogStore::secret_keys(self),
            account_id,
            user_name,
        )
        .await?;
        tx.commit().await.map_err(|e| {
            tracing::error!("delete_user commit: {e}");
            OpError::Internal("Database error".to_owned())
        })
    }

    pub(crate) async fn list_users_impl(
        &self,
        account_id: &str,
    ) -> OpResult<Vec<(String, String, String, bool, time::OffsetDateTime)>> {
        let rows: Vec<(String, String, String, Option<String>, time::OffsetDateTime)> =
            sqlx::query_as(
                "SELECT account_id, user_name, user_arn, password_hash, created_at \
                 FROM iam_users WHERE account_id = $1 ORDER BY user_name",
            )
            .bind(account_id)
            .fetch_all(self.pool())
            .await
            .map_err(|e| database_error("list_users", &e))?;
        Ok(rows
            .into_iter()
            .map(|(aid, un, arn, pw, ca)| (aid, un, arn, pw.is_some(), ca))
            .collect())
    }

    pub(crate) async fn get_user_detail_impl(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> OpResult<Option<UserDetail>> {
        let exists: Option<(String,)> = sqlx::query_as(
            "SELECT user_name FROM iam_users WHERE account_id = $1 AND user_name = $2",
        )
        .bind(account_id)
        .bind(user_name)
        .fetch_optional(self.pool())
        .await
        .map_err(|e| {
            tracing::error!("get_user_detail exists: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        if exists.is_none() {
            return Ok(None);
        }

        let keys: Vec<(String, bool)> = sqlx::query_as(
            "SELECT access_key_id, is_active FROM access_keys \
             WHERE account_id = $1 AND user_name = $2 ORDER BY access_key_id",
        )
        .bind(account_id)
        .bind(user_name)
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            tracing::error!("get_user_detail keys: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        let policies: Vec<(String,)> = sqlx::query_as(
            "SELECT policy_name FROM iam_policies \
             WHERE account_id = $1 AND principal_type = 'user' AND principal_name = $2 \
             ORDER BY policy_name",
        )
        .bind(account_id)
        .bind(user_name)
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            tracing::error!("get_user_detail policies: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        let tags: Vec<(String, String)> = sqlx::query_as(
            "SELECT tag_key, tag_value FROM iam_user_tags \
             WHERE account_id = $1 AND user_name = $2 ORDER BY tag_key",
        )
        .bind(account_id)
        .bind(user_name)
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            tracing::error!("get_user_detail tags: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        let groups: Vec<(String,)> = sqlx::query_as(
            "SELECT group_name FROM iam_group_members \
             WHERE account_id = $1 AND user_name = $2 ORDER BY group_name",
        )
        .bind(account_id)
        .bind(user_name)
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            tracing::error!("get_user_detail groups: {e}");
            OpError::Internal("Database error".to_owned())
        })?;

        Ok(Some(UserDetail {
            keys,
            policies: policies.into_iter().map(|(n,)| n).collect(),
            tags,
            groups: groups.into_iter().map(|(n,)| n).collect(),
        }))
    }

    pub(crate) async fn verify_iam_user_password_impl(
        &self,
        account_id: &str,
        user_name: &str,
        password: &str,
    ) -> OpResult<bool> {
        // PostgreSQL refuses U+0000 as a bound value, and no user can hold
        // it, so a name with it names no user and gets the fixed-hash check
        // below, as an unknown user does.
        let row: Option<(String,)> = if account_id.contains('\0') || user_name.contains('\0') {
            None
        } else {
            sqlx::query_as(
                "SELECT password_hash FROM iam_users \
                 WHERE account_id = $1 AND user_name = $2 AND password_hash IS NOT NULL",
            )
            .bind(account_id)
            .bind(user_name)
            .fetch_optional(self.pool())
            .await
            .map_err(|e| {
                tracing::error!("verify_iam_user_password: {e}");
                OpError::Internal("Database error".to_owned())
            })?
        };

        // `None` when the user is absent or has no console password, which
        // still runs one bcrypt check (see `verify_stored_password`), as a
        // wrong password does.
        let hash = row.map(|(hash,)| hash);
        extenddb_storage::password::verify_stored_password(password.to_owned(), hash).await
    }

    pub(crate) async fn change_user_password_impl(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: &str,
    ) -> OpResult<()> {
        let result = sqlx::query(
            "UPDATE iam_users SET password_hash = $1 WHERE account_id = $2 AND user_name = $3",
        )
        .bind(password_hash)
        .bind(account_id)
        .bind(user_name)
        .execute(self.pool())
        .await;
        match result {
            Ok(r) if r.rows_affected() == 0 => {
                Err(OpError::NotFound("IAM user not found".to_owned()))
            }
            Ok(_) => Ok(()),
            Err(e) => {
                tracing::error!("change_user_password failed: {e}");
                Err(OpError::Internal("Database error".to_owned()))
            }
        }
    }

    // ── User tags ──────────────────────────────────────────────────

    pub(crate) async fn tag_user_impl(
        &self,
        account_id: &str,
        user_name: &str,
        tags: &[(String, String)],
    ) -> OpResult<()> {
        let mut tx = self.pool().begin().await.map_err(|e| {
            tracing::error!("tag_user begin: {e}");
            OpError::Internal("Database error".to_owned())
        })?;
        for (key, value) in tags {
            let result = sqlx::query(
                "INSERT INTO iam_user_tags (account_id, user_name, tag_key, tag_value) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (account_id, user_name, tag_key) DO UPDATE SET tag_value = EXCLUDED.tag_value",
            )
            .bind(account_id)
            .bind(user_name)
            .bind(key)
            .bind(value)
            .execute(&mut *tx)
            .await;
            match result {
                Ok(_) => {}
                Err(e) if is_fk_violation(&e) => {
                    return Err(OpError::NotFound("IAM user not found".to_owned()));
                }
                Err(e) => {
                    tracing::error!("tag_user failed: {e}");
                    return Err(OpError::Internal("Database error".to_owned()));
                }
            }
        }
        tx.commit().await.map_err(|e| {
            tracing::error!("tag_user commit: {e}");
            OpError::Internal("Database error".to_owned())
        })
    }

    pub(crate) async fn untag_user_impl(
        &self,
        account_id: &str,
        user_name: &str,
        tag_keys: &[String],
    ) -> OpResult<()> {
        let mut tx = self.pool().begin().await.map_err(|e| {
            tracing::error!("untag_user begin: {e}");
            OpError::Internal("Database error".to_owned())
        })?;
        for key in tag_keys {
            sqlx::query(
                "DELETE FROM iam_user_tags WHERE account_id = $1 AND user_name = $2 AND tag_key = $3",
            )
            .bind(account_id)
            .bind(user_name)
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                tracing::error!("untag_user failed: {e}");
                OpError::Internal("Database error".to_owned())
            })?;
        }
        tx.commit().await.map_err(|e| {
            tracing::error!("untag_user commit: {e}");
            OpError::Internal("Database error".to_owned())
        })
    }

    pub(crate) async fn list_user_tags_impl(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> OpResult<Vec<(String, String)>> {
        sqlx::query_as(
            "SELECT tag_key, tag_value FROM iam_user_tags \
             WHERE account_id = $1 AND user_name = $2 ORDER BY tag_key",
        )
        .bind(account_id)
        .bind(user_name)
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            tracing::error!("list_user_tags: {e}");
            OpError::Internal("Database error".to_owned())
        })
    }
}
