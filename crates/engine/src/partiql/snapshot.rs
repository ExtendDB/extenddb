// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog snapshot the members of a batch or a transaction run against.

use std::future::Future;
use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::TableKeyInfo;
use extenddb_storage::error::StorageError;

use crate::create_table::{is_missing_table, storage_err_to_dynamo};
use crate::{AuthorizedKeyInfo, OperationContext};

/// `ctx` with `authorized_key_info` as its catalog snapshot.
pub(super) fn context_with_key_info(
    ctx: &OperationContext,
    authorized_key_info: AuthorizedKeyInfo,
) -> OperationContext {
    OperationContext {
        storage: Arc::clone(&ctx.storage),
        #[cfg(not(target_arch = "wasm32"))]
        backup: Arc::clone(&ctx.backup),
        limits: Arc::clone(&ctx.limits),
        region: Arc::clone(&ctx.region),
        account_id: Arc::clone(&ctx.account_id),
        import_paths: Arc::clone(&ctx.import_paths),
        export_paths: Arc::clone(&ctx.export_paths),
        authorized_key_info,
        auth_cache: ctx.auth_cache.clone(),
        table_key_info_lookup: ctx.table_key_info_lookup.clone(),
        item_authorizer: ctx.item_authorizer.clone(),
    }
}

/// The context an `ExecuteStatement` runs in: `ctx` with `table` read once,
/// as a single-table request reads it, and added to its catalog snapshot,
/// with what the read gave (`None` for a missing table). The statement is
/// authorized against that read, and every later lookup of the table in the
/// request resolves from it.
///
/// # Errors
///
/// Returns a failed catalog read other than a missing table, mapped as the
/// classic handlers map it.
pub(super) async fn pinned_context(
    ctx: &OperationContext,
    table: &str,
) -> Result<(OperationContext, Option<TableKeyInfo>), DynamoDbError> {
    let info = match ctx.table_key_info(table).await {
        Ok(info) => Some(info),
        Err(e) if is_missing_table(&e) => None,
        Err(e) => return Err(storage_err_to_dynamo(e)),
    };
    let mut snapshot = ctx.authorized_key_info.clone();
    snapshot.insert(table.to_owned(), info.clone());
    Ok((context_with_key_info(ctx, snapshot), info))
}

/// The context the members of a batch or a transaction run in: `ctx` with
/// every table of `tables` read once and added to its catalog snapshot.
/// Every later lookup of those tables, in the PartiQL layer and in the
/// classic requests it builds, then resolves from that one read, as the
/// catalog rule on [`OperationContext`] asks. A table is read as the classic
/// batch and transaction handlers read it, with `table_key_info_uncached`,
/// and a missing one stays missing for the rest of the request.
///
/// # Errors
///
/// Returns a failed catalog read other than a missing table, mapped as the
/// classic handlers map it.
pub(super) async fn snapshot_context(
    ctx: &OperationContext,
    tables: &[&str],
) -> Result<OperationContext, DynamoDbError> {
    let snapshot = resolve_tables(&ctx.authorized_key_info, tables, |table| {
        ctx.table_key_info_uncached(table)
    })
    .await?;
    Ok(context_with_key_info(ctx, snapshot))
}

/// `known` with every table of `tables` it does not hold read once with
/// `read`: its key info, or `None` when the table is missing.
async fn resolve_tables<'t, F, R>(
    known: &AuthorizedKeyInfo,
    tables: &[&'t str],
    mut read: F,
) -> Result<AuthorizedKeyInfo, DynamoDbError>
where
    F: FnMut(&'t str) -> R,
    R: Future<Output = Result<TableKeyInfo, StorageError>>,
{
    let mut snapshot = known.clone();
    for &table in tables {
        if snapshot.contains_key(table) {
            continue;
        }
        let entry = match read(table).await {
            Ok(info) => Some(info),
            Err(e) if is_missing_table(&e) => None,
            Err(e) => return Err(storage_err_to_dynamo(e)),
        };
        snapshot.insert(table.to_owned(), entry);
    }
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    fn block_on<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn info(table: &str) -> TableKeyInfo {
        TableKeyInfo {
            table_name: table.to_owned(),
            ..TableKeyInfo::default()
        }
    }

    /// The not-found a backend classified itself, which a statement on a
    /// missing table gets from such a backend.
    fn backend_not_found() -> StorageError {
        StorageError::Service(DynamoDbError::ResourceNotFoundException(
            "Requested resource not found".to_owned(),
        ))
    }

    #[test]
    fn each_table_is_read_once_and_a_missing_one_is_recorded() {
        let reads = RefCell::new(Vec::new());
        let mut known = AuthorizedKeyInfo::new();
        known.insert("authorized".to_owned(), Some(info("authorized")));
        // "gone" is missing to a backend that answers its own not-found.
        let tables = [
            "a",
            "gone",
            "b",
            "a",
            "missing",
            "authorized",
            "b",
            "missing",
            "gone",
        ];
        let snapshot = block_on(resolve_tables(&known, &tables, |table| {
            reads.borrow_mut().push(table.to_owned());
            async move {
                match table {
                    "missing" => Err(StorageError::TableNotFound(table.to_owned())),
                    "gone" => Err(backend_not_found()),
                    _ => Ok(info(table)),
                }
            }
        }))
        .unwrap();
        assert_eq!(*reads.borrow(), ["a", "gone", "b", "missing"]);
        assert_eq!(snapshot.len(), 5);
        assert_eq!(snapshot["a"].as_ref().unwrap().table_name, "a");
        assert_eq!(
            snapshot["authorized"].as_ref().unwrap().table_name,
            "authorized"
        );
        assert!(snapshot["missing"].is_none());
        assert!(snapshot["gone"].is_none());
    }

    /// An `ExecuteStatement` on a table the backend answers its own not-found
    /// for is authorized as one on a missing table: a caller the statement's
    /// authorization refuses gets the refusal, and one it allows gets the
    /// not-found.
    #[test]
    fn a_statement_on_a_table_the_backend_does_not_find_is_authorized() {
        use crate::ItemAuthorizer;
        use crate::partiql::PartiqlExecutor;
        use crate::partiql::test_context::{self, Fixed};

        struct NotFound;
        impl extenddb_storage::TableKeyInfoLookup for NotFound {
            fn lookup<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
            ) -> extenddb_storage::BoxedFuture<'a, Result<TableKeyInfo, StorageError>> {
                Box::pin(async { Err(backend_not_found()) })
            }
        }
        let answer = |authorizer: Arc<dyn ItemAuthorizer>| {
            test_context::block_on(async {
                let mut ctx = test_context::context(Some(authorizer)).await;
                ctx.table_key_info_lookup = Some(Arc::new(NotFound));
                let sql = "SELECT * FROM \"gone\" WHERE pk = 'a'";
                ctx.execute_statement(serde_json::json!({ "Statement": sql }))
                    .await
                    .map(|result| result.body)
            })
        };
        let refused = answer(Fixed::refusing());
        assert!(
            matches!(refused, Err(DynamoDbError::AccessDeniedException(_))),
            "{refused:?}"
        );
        let allowed = answer(Fixed::allowing());
        assert!(
            matches!(allowed, Err(DynamoDbError::ResourceNotFoundException(_))),
            "{allowed:?}"
        );
    }

    #[test]
    fn every_rebuilt_context_keeps_the_item_authorizer() {
        use crate::ItemAuthorizer;
        use crate::partiql::test_context::{self, Fixed};
        test_context::block_on(async {
            let authorizer: Arc<dyn ItemAuthorizer> = Fixed::allowing();
            let ctx = test_context::context(Some(Arc::clone(&authorizer))).await;
            let keeps = |rebuilt: &OperationContext| {
                rebuilt
                    .item_authorizer
                    .as_ref()
                    .is_some_and(|kept| Arc::ptr_eq(kept, &authorizer))
            };
            assert!(keeps(&context_with_key_info(
                &ctx,
                AuthorizedKeyInfo::new()
            )));
            // "t" is missing in the context's snapshot, so neither of these
            // reads the catalog.
            let (pinned, info) = pinned_context(&ctx, "t").await.unwrap();
            assert!(info.is_none());
            assert!(keeps(&pinned));
            assert!(keeps(&snapshot_context(&ctx, &["t"]).await.unwrap()));
            assert!(keeps(&crate::partiql::translation_context(&ctx)));
        });
    }

    #[test]
    fn a_failed_read_fails_the_request() {
        // A lost connection is a retryable fault, not a missing table.
        let result = block_on(resolve_tables(
            &AuthorizedKeyInfo::new(),
            &["a"],
            |_| async { Err(StorageError::Connection("connection lost".to_owned())) },
        ));
        assert!(matches!(result, Err(DynamoDbError::ServiceUnavailable(_))));
    }
}
