// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! `DeleteTable` racing the TTL index build that `UpdateTimeToLive` starts.
//!
//! The build is `CREATE INDEX CONCURRENTLY`. When its last step lands at the
//! moment a `DROP TABLE` of the same table runs, the server fails the drop
//! with `XX000 tuple concurrently updated`. `DeleteTable` used to return that
//! as an internal error and left the table `ACTIVE`. It now takes its
//! asynchronous path, as for any other failed lock wait, and leaves the row
//! `DELETING` for the control plane to drop.
//!
//! The collision is a race of a few milliseconds, so the test sweeps the
//! delay between the build's start and the delete over many tables. On the
//! unfixed code it fails in most runs, not in every one.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING` (see `ttl_index_drop_lock.rs`).
//! Without it the test reports a skip and passes.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::time::Duration;

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::MetadataEngine;
use extenddb_storage::error::StorageError;
use fixture::*;

const ROUNDS: u64 = 40;
const PARALLEL: u64 = 4;

#[tokio::test(flavor = "multi_thread")]
async fn delete_table_during_the_ttl_index_build_never_fails_and_never_stays_active() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    for round in 0..ROUNDS {
        let tasks: Vec<_> = (0..PARALLEL)
            .map(|k| {
                let engine = s.engine.clone();
                let db = s.db.clone();
                let table = format!("t_race_{round}_{k}");
                let wait = Duration::from_millis((round * PARALLEL + k) % 40);
                let name = table.clone();
                let task = tokio::spawn(async move {
                    engine
                        .create_table(ACCOUNT, table_input(&name, false))
                        .await?;
                    sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_name = $1")
                        .bind(&name)
                        .execute(&db)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    engine.update_ttl(ACCOUNT, &name, "exp", true).await?;
                    let build = {
                        let (engine, name) = (engine.clone(), name.clone());
                        tokio::spawn(async move {
                            let _ = engine.create_ttl_index(ACCOUNT, &name, "exp").await;
                        })
                    };
                    tokio::time::sleep(wait).await;
                    let out = engine
                        .delete_table(ACCOUNT, DeleteTableInput { table_name: name })
                        .await;
                    build.await.expect("the build task");
                    out.map(|_| ())
                });
                (table, task)
            })
            .collect();
        for (table, task) in tasks {
            task.await
                .expect("the round task")
                .unwrap_or_else(|e| panic!("DeleteTable of {table} answered {e:?}"));
            let status: Option<String> =
                sqlx::query_scalar("SELECT table_status FROM tables WHERE table_name = $1")
                    .bind(&table)
                    .fetch_optional(&s.db)
                    .await
                    .expect("read the row");
            assert!(
                status.as_deref() != Some("ACTIVE"),
                "{table} is still ACTIVE after a DeleteTable that answered 200"
            );
        }
    }
    s.cleanup().await;
}
