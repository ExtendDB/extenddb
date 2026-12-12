// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_ttl` on an ACTIVE table whose TTL state is not the one the engine
//! checked the request against returns `ConditionFailed`, so the engine reads
//! the state again and answers as if the request had arrived second.
//!
//! Requires Cassandra at the contact point in
//! `EXTENDDB_TEST_CASSANDRA_CONTACT_POINT` (default 127.0.0.1:9042). Skipped
//! without a node unless `EXTENDDB_TEST_CASSANDRA=required`.

#[path = "common/mod.rs"]
mod helpers;

use extenddb_core::types::TimeToLiveStatus;
use extenddb_storage::MetadataEngine;
use extenddb_storage::error::StorageError;

use crate::helpers::setup_engine;

async fn activate_tables(engine: &extenddb_storage_cassandra::CassandraEngine) {
    tokio::time::sleep(std::time::Duration::from_millis(350)).await;
    engine
        .process_control_plane_transitions()
        .await
        .expect("process table transitions");
}

#[tokio::test]
async fn a_second_enable_or_disable_is_refused_as_a_state_change() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = crate::helpers::TestTable::new(&engine, "TtlUpdateState", false).await;
    let account = table.key_info.account_id.as_str();
    let name = table.key_info.table_name.as_str();

    // A table that is not ACTIVE yet keeps TableNotActive, so the engine does
    // not read the TTL state again and answer a retry.
    for enabled in [true, false] {
        let r = engine.update_ttl(account, name, "ttl", enabled).await;
        assert!(matches!(r, Err(StorageError::TableNotActive(_))), "{r:?}");
    }
    activate_tables(&engine).await;

    engine
        .update_ttl(account, name, "ttl", true)
        .await
        .expect("first enable");
    let second = engine.update_ttl(account, name, "expires", true).await;
    assert!(
        matches!(second, Err(StorageError::ConditionFailed(_))),
        "{second:?}"
    );
    let d = engine.describe_ttl(account, name).await.expect("describe");
    assert_eq!(d.attribute_name.as_deref(), Some("ttl"));

    engine
        .update_ttl(account, name, "ttl", false)
        .await
        .expect("first disable");
    let second = engine.update_ttl(account, name, "ttl", false).await;
    assert!(
        matches!(second, Err(StorageError::ConditionFailed(_))),
        "{second:?}"
    );
    let d = engine.describe_ttl(account, name).await.expect("describe");
    assert_ne!(d.time_to_live_status, TimeToLiveStatus::Enabled, "{d:?}");
}
