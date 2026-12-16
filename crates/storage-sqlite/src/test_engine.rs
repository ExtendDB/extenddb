// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A file-backed engine for the crate's tests, with the catalog migrated, the
//! two control-plane settings written and one account registered.

use crate::SqliteEngine;

/// Opens a file-backed engine on `path` with a pool of `pool_size`
/// connections, sets `control_plane_delay_seconds` to
/// `control_plane_delay_seconds` and `index_propagation_delay_ms` to 0, and
/// registers `account`.
pub(crate) async fn file_engine(
    path: &std::path::Path,
    pool_size: u32,
    control_plane_delay_seconds: u32,
    account: &str,
) -> SqliteEngine {
    let engine = SqliteEngine::new(
        path.to_str().expect("UTF-8 path"),
        pool_size,
        "us-east-1",
        409_600,
    )
    .await
    .expect("file engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    let delay = control_plane_delay_seconds.to_string();
    for (key, value) in [
        ("control_plane_delay_seconds", delay.as_str()),
        ("index_propagation_delay_ms", "0"),
    ] {
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES (?, ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(&engine.pool)
        .await
        .expect("setting");
    }
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(account)
        .execute(&engine.pool)
        .await
        .expect("account");
    engine
}
