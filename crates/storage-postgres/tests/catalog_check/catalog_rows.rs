// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog consistency checks: index rows whose table has no catalog
//! row, and tables stuck in `CREATING` or `DELETING`.

use extenddb_storage::diagnostics::{DiagnosticsStore, StuckTable};

use crate::support::{Deployment, TABLE, base_conn, skip};

/// Removes the foreign key from `indexes` to `tables`, so the test can write
/// an index row without a table row, as a catalog written before the key
/// existed, or edited by hand, can hold.
async fn drop_index_table_key(d: &Deployment) {
    sqlx::query("ALTER TABLE indexes DROP CONSTRAINT indexes_table_id_fkey")
        .execute(&d.catalog)
        .await
        .expect("drop the foreign key");
}

/// An index row whose table id no table row has is reported by name; the
/// index rows of a table that has its row are not.
#[tokio::test]
async fn an_index_row_without_its_table_row_is_reported() {
    let test = "an_index_row_without_its_table_row_is_reported";
    if base_conn().is_none() {
        return skip(test);
    }
    let d = Deployment::new().await;
    d.create_table_with_indexes(TABLE).await;
    assert_eq!(
        d.diagnostics.orphaned_index_entries().await.expect("check"),
        Vec::<String>::new()
    );

    drop_index_table_key(&d).await;
    sqlx::query(
        "INSERT INTO indexes (table_id, index_name, index_type, key_schema, projection) \
         VALUES ('no-such-table', 'orphan_gsi', 'GSI', '[]', '{}')",
    )
    .execute(&d.catalog)
    .await
    .expect("write an index row without a table row");
    assert_eq!(
        d.diagnostics.orphaned_index_entries().await.expect("check"),
        vec!["orphan_gsi".to_owned()]
    );
}

/// A table in `CREATING` or `DELETING` whose status changed more than 10
/// minutes ago is reported with its status; one that changed 9 minutes ago,
/// and an `ACTIVE` table whose change is older, are not.
#[tokio::test]
async fn a_table_in_transition_for_over_10_minutes_is_reported() {
    let test = "a_table_in_transition_for_over_10_minutes_is_reported";
    if base_conn().is_none() {
        return skip(test);
    }
    let d = Deployment::new().await;
    for name in ["creating", "deleting", "recent", "active"] {
        d.create_table_with_indexes(name).await;
    }
    assert_eq!(
        d.diagnostics.stuck_transitions().await.expect("check"),
        Vec::<StuckTable>::new()
    );

    for (name, status, minutes) in [
        ("creating", "CREATING", 11),
        ("deleting", "DELETING", 11),
        ("recent", "CREATING", 9),
        ("active", "ACTIVE", 11),
    ] {
        sqlx::query(
            "UPDATE tables SET table_status = $1, \
             status_transition_at = NOW() - make_interval(mins => $2) \
             WHERE table_name = $3",
        )
        .bind(status)
        .bind(minutes)
        .bind(name)
        .execute(&d.catalog)
        .await
        .expect("set the status");
    }
    let mut stuck = d.diagnostics.stuck_transitions().await.expect("check");
    stuck.sort_by(|a, b| a.table_name.cmp(&b.table_name));
    assert_eq!(
        stuck,
        vec![
            StuckTable {
                table_name: "creating".to_owned(),
                status: "CREATING".to_owned(),
            },
            StuckTable {
                table_name: "deleting".to_owned(),
                status: "DELETING".to_owned(),
            },
        ]
    );
}
