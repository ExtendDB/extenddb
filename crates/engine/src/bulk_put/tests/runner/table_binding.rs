// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;

// Table binding.

/// A table deleted while an operation runs ends it `FAILED` with the
/// deleted-table failure at the next boundary. A control-plane delay of 0
/// drops the table; a delay of 3600 s leaves it `DELETING` with its data
/// table, which the key metadata read still finds. The delete lands while
/// the second batch is read (before line 7) or at the end-of-file read
/// after line 14, when every row is written. The rows staged since the
/// last checkpoint are written on the way out while the data table exists,
/// so a delete before line 7 counts 10 rows with the table `DELETING` and
/// 5 with it dropped.
async fn a_table_deleted_mid_run_fails_with_resource_not_found_case(backend: Backend) {
    // (line the delete lands before, control-plane delay, processed count)
    let rows: [(u64, &str, i64); 4] = [
        (7, "0", 5),
        (15, "0", 15),
        (7, "3600", 10),
        (15, "3600", 15),
    ];
    let mut got = Vec::new();
    for (at, delay, _) in rows {
        let h = Harness::on(backend).await;
        h.write_input("part-000.json", &file_of(&plain_rows(15)));
        let files = h.enumerate().await;
        let op = h.start(files, input_config(false), both_reports()).await;
        let record = h.claim("runner-1", Duration::from_secs(60)).await;
        // No control-plane worker runs here to finish a delayed delete.
        let storage = Arc::clone(&h.storage);
        let catalog = Arc::clone(&h.catalog);
        let action: LineAction = Arc::new(move || {
            let storage = Arc::clone(&storage);
            let catalog = Arc::clone(&catalog);
            Box::pin(async move {
                catalog
                    .set_setting("control_plane_delay_seconds", delay)
                    .await
                    .expect("set delay");
                storage
                    .delete_table(
                        ACCOUNT,
                        DeleteTableInput {
                            table_name: TABLE.to_owned(),
                        },
                    )
                    .await
                    .expect("delete table");
            })
        });
        let source = Arc::new(ActAtSource {
            inner: h.fs_source(),
            at,
            handed: Arc::new(AtomicU64::new(0)),
            fired: Arc::new(AtomicBool::new(false)),
            action,
        });
        let mut cfg = config();
        cfg.batch_size = 5;
        let deps = h.deps_with("runner-1", cfg, source, Arc::new(h.fs_sink()));
        runner::run(&deps, record).await.expect("runner run");
        let record = h.record(&op).await;
        got.push((
            at,
            delay,
            record.status.clone(),
            record.failure_code.clone(),
            record.failure_message.clone(),
            record.processed_item_count,
        ));
        h.cleanup().await;
    }
    let want: Vec<_> = rows
        .iter()
        .map(|&(at, delay, processed)| {
            (
                at,
                delay,
                "FAILED".to_owned(),
                Some("DynamoDBResourceNotFoundException".to_owned()),
                Some(TABLE_NOT_FOUND.to_owned()),
                processed,
            )
        })
        .collect();
    assert_eq!(got, want);
}

on_both_backends!(
    a_table_deleted_mid_run_fails_with_resource_not_found_case,
    a_table_deleted_mid_run_fails_with_resource_not_found,
    a_table_deleted_mid_run_fails_with_resource_not_found_on_postgres
);

#[tokio::test]
async fn a_table_recreated_under_the_same_name_is_never_written() {
    let h = Harness::new().await;
    h.write_input("part-000.json", &file_of(&plain_rows(15)));
    let files = h.enumerate().await;
    let op = h.start(files, input_config(false), both_reports()).await;
    let record = h.claim("runner-1", Duration::from_secs(60)).await;

    // Mid-run the table is deleted and a new one is created under the same
    // name. The binding is by table id, so the operation must fail rather
    // than write into the impostor.
    let storage = Arc::clone(&h.storage);
    let action: LineAction = Arc::new(move || {
        let storage = Arc::clone(&storage);
        Box::pin(async move {
            storage
                .delete_table(
                    ACCOUNT,
                    DeleteTableInput {
                        table_name: TABLE.to_owned(),
                    },
                )
                .await
                .expect("delete table");
            Harness::create_table(&storage, TABLE).await;
        })
    });
    let source = Arc::new(ActAtSource {
        inner: h.fs_source(),
        at: 7,
        handed: Arc::new(AtomicU64::new(0)),
        fired: Arc::new(AtomicBool::new(false)),
        action,
    });
    let mut cfg = config();
    cfg.batch_size = 5;
    let deps = h.deps_with("runner-1", cfg, source, Arc::new(h.fs_sink()));
    runner::run(&deps, record).await.expect("runner run");

    let record = h.record(&op).await;
    assert_eq!(record.status, "FAILED");
    assert_eq!(
        record.failure_code.as_deref(),
        Some("DynamoDBResourceNotFoundException")
    );
    assert_eq!(record.failure_message.as_deref(), Some(TABLE_NOT_FOUND));
    assert_eq!(
        h.count_items().await,
        0,
        "the recreated table holds nothing: the operation never wrote to it"
    );
}
