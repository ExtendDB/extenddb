// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Transaction helpers shared by the write path and transactions module:
//! in-transaction item fetch/upsert/delete, monotonic stream sequencing,
//! atomic stream-record capture, and idempotency-token checks.
//!
//! There is no `SELECT ... FOR UPDATE`: the engine's `write_lock` serializes
//! all writers (design decision D1), so an in-transaction read followed by a
//! write is already atomic with respect to other writers.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use extenddb_core::types::{
    AttributeValue, Item, StreamEventName, StreamRecord, StreamRecordData, TableKeyInfo,
    item_size_bytes,
};
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{pk_to_text, sk_column, sk_info};

use super::{
    bind_sk_execute, bind_sk_fetch_optional, bind_sk_only_execute, data_table_name, json_to_item,
};
use crate::sqlite_util::format_timestamp;

/// Fetch a single item within a transaction by primary key.
pub(super) async fn fetch_item_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    key_info: &TableKeyInfo,
    key: &Item,
) -> Result<Option<Item>, StorageError> {
    let ddb_table = data_table_name(&key_info.table_id);
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_value = key
        .get(pk_name)
        .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
    let pk_text = pk_to_text(pk_value)?;

    let json_opt = if let Some((sk_name, sk_type)) =
        sk_info(&key_info.key_schema, &key_info.attribute_definitions)
    {
        let sk_value = key
            .get(sk_name)
            .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
        let sk = extenddb_storage::util::parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = ? AND {sk_col} = ?");
        let row: Option<(serde_json::Value,)> =
            bind_sk_fetch_optional!(sqlx::AssertSqlSafe(sql), pk_text.as_ref(), &sk, &mut **tx)?;
        row.map(|(v,)| v)
    } else {
        let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = ?");
        let row: Option<(serde_json::Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        row.map(|(v,)| v)
    };

    json_opt.map(json_to_item).transpose()
}

/// Fetch for write. SQLite has no `FOR UPDATE`; the engine write lock provides
/// the serialization, so this is the same as `fetch_item_in_tx`.
pub(super) async fn fetch_item_for_update(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    key_info: &TableKeyInfo,
    key: &Item,
) -> Result<Option<Item>, StorageError> {
    fetch_item_in_tx(tx, key_info, key).await
}

/// Insert or replace an item within a transaction.
pub(crate) async fn upsert_item_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    key_info: &TableKeyInfo,
    item: &Item,
) -> Result<(), StorageError> {
    let ddb_table = data_table_name(&key_info.table_id);
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_value = item
        .get(pk_name)
        .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
    let pk_text = pk_to_text(pk_value)?;
    let item_json =
        serde_json::to_string(item).map_err(|e| StorageError::Internal(e.to_string()))?;

    if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions)
    {
        let sk_value = item
            .get(sk_name)
            .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
        let sk = extenddb_storage::util::parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!(
            "INSERT INTO {ddb_table} (pk, {sk_col}, item_data) VALUES (?, ?, ?) \
             ON CONFLICT (pk, {sk_col}) DO UPDATE SET item_data = excluded.item_data"
        );
        bind_sk_execute!(
            sqlx::AssertSqlSafe(sql),
            pk_text.as_ref(),
            &sk,
            &item_json,
            &mut **tx
        )?;
    } else {
        let sql = format!(
            "INSERT INTO {ddb_table} (pk, item_data) VALUES (?, ?) \
             ON CONFLICT (pk) DO UPDATE SET item_data = excluded.item_data"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .bind(&item_json)
            .execute(&mut **tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
    }
    Ok(())
}

/// Delete an item by key within a transaction.
pub(super) async fn delete_item_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    key_info: &TableKeyInfo,
    key: &Item,
) -> Result<(), StorageError> {
    let ddb_table = data_table_name(&key_info.table_id);
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_value = key
        .get(pk_name)
        .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
    let pk_text = pk_to_text(pk_value)?;

    if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions)
    {
        let sk_value = key
            .get(sk_name)
            .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
        let sk = extenddb_storage::util::parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!("DELETE FROM {ddb_table} WHERE pk = ? AND {sk_col} = ?");
        bind_sk_only_execute!(sqlx::AssertSqlSafe(sql), pk_text.as_ref(), &sk, &mut **tx)?;
    } else {
        let sql = format!("DELETE FROM {ddb_table} WHERE pk = ?");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .execute(&mut **tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
    }
    Ok(())
}

/// Allocate the next monotonic stream sequence number within a transaction.
async fn next_stream_seq(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
) -> Result<i64, StorageError> {
    sqlx::query("UPDATE seq_counters SET value = value + 1 WHERE name = 'stream'")
        .execute(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let value: i64 = sqlx::query_scalar("SELECT value FROM seq_counters WHERE name = 'stream'")
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(value)
}

/// Write a stream record in the same transaction as the data write, so capture
/// is atomic with the mutation (a hard requirement for correct streams).
pub(super) async fn write_stream_record_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    key_info: &TableKeyInfo,
    capture: &StreamCapture,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> Result<(), StorageError> {
    let event_name = match (old_item, new_item) {
        (None, Some(_)) => StreamEventName::Insert,
        (Some(_), Some(_)) => StreamEventName::Modify,
        (Some(_), None) => StreamEventName::Remove,
        (None, None) => return Ok(()),
    };
    let source = new_item.or(old_item).expect("one image present");

    // Keys are the primary-key attributes from whichever image is present.
    let keys: Item = key_info
        .key_schema
        .iter()
        .filter_map(|ks| {
            source
                .get(&ks.attribute_name)
                .map(|v| (ks.attribute_name.clone(), v.clone()))
        })
        .collect();

    let size_bytes = i64::try_from(item_size_bytes(source)).unwrap_or(i64::MAX);

    // Hash the partition key to a shard.
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_str = source
        .get(pk_name)
        .map(|v| match v {
            AttributeValue::S(s) => s.clone(),
            AttributeValue::N(n) => n.clone(),
            AttributeValue::B(b) => BASE64.encode(b),
            _ => String::new(),
        })
        .unwrap_or_default();

    // Only the open shards: they belong to the table's enabled stream. A
    // disabled stream's shards are closed and take no new records, so a write
    // that read the table's key info before a disable records nothing.
    let shards: Vec<(String,)> = sqlx::query_as(
        "SELECT shard_id FROM stream_shards \
         WHERE table_id = ? AND ending_sequence_number IS NULL ORDER BY shard_id",
    )
    .bind(&key_info.table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    if shards.is_empty() {
        return Ok(()); // Streams not enabled for this table.
    }
    let idx = (crc32fast::hash(pk_str.as_bytes()) as usize) % shards.len();
    let shard_id = shards[idx].0.clone();

    // The shard's stream decides the view type, not the capture, which can
    // come from key info cached before the stream was replaced.
    let view_type = extenddb_storage::stream_lineage::shard_view_type(&shard_id, capture.view_type);
    let (old_image, new_image) =
        extenddb_storage::stream_lineage::images_for(view_type, old_item, new_item);

    let seq = format!("{:021}", next_stream_seq(tx).await?);
    // One wall-clock read feeds both the record's ApproximateCreationDateTime
    // and the created_at column, so the two never disagree.
    let created_at_ms = i64::try_from(
        web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(i64::MAX);
    let approximate_creation_date_time = created_at_ms.div_euclid(1_000);

    let record = StreamRecord {
        event_id: uuid::Uuid::new_v4().to_string(),
        event_name,
        event_version: "1.1".to_owned(),
        event_source: "aws:dynamodb".to_owned(),
        aws_region: capture.region.to_string(),
        dynamodb: StreamRecordData {
            approximate_creation_date_time,
            keys,
            new_image,
            old_image,
            sequence_number: seq.clone(),
            size_bytes,
            stream_view_type: view_type,
        },
        user_identity: capture.user_identity.clone(),
    };
    let record_json =
        serde_json::to_string(&record).map_err(|e| StorageError::Internal(e.to_string()))?;

    sqlx::query(
        "INSERT INTO stream_records (shard_id, sequence_number, table_id, event_name, record_data, created_at) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(&shard_id)
    .bind(&seq)
    .bind(&key_info.table_id)
    .bind(format!("{:?}", record.event_name))
    .bind(&record_json)
    .bind(crate::sqlite_util::format_epoch_millis(created_at_ms))
    .execute(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(())
}

/// Check (and record) an idempotency token within a transaction. Tokens are
/// valid for 10 minutes; the cutoff is computed in Rust as RFC 3339 so it
/// compares correctly against the stored RFC 3339 `created_at`.
pub(super) async fn check_idempotency_token_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    let cutoff = format_timestamp(time::OffsetDateTime::now_utc() - time::Duration::minutes(10));
    let existing: Option<(String, String)> = sqlx::query_as(
        "SELECT fingerprint, created_at FROM idempotency_tokens \
         WHERE account_id = ? AND token = ? AND created_at > ?",
    )
    .bind(account_id)
    .bind(token)
    .bind(&cutoff)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;

    // The token of a cancelled send with these parameters is free: the
    // upsert below takes it.
    if let Some((stored_fp, created_at)) = existing
        .filter(|(stored, _)| *stored != extenddb_storage::cancelled_fingerprint(fingerprint))
    {
        return if stored_fp == fingerprint {
            // Epoch seconds, as `TableKeyInfo::creation_date_time` holds them;
            // `None` for text that does not parse (the helper answers 0).
            let created_at = Some(crate::sqlite_util::timestamp_epoch_seconds(&created_at))
                .filter(|secs| *secs > 0.0);
            Err(StorageError::IdempotentReplay { created_at })
        } else {
            Err(StorageError::IdempotentMismatch)
        };
    }

    let now = format_timestamp(time::OffsetDateTime::now_utc());
    sqlx::query(
        "INSERT INTO idempotency_tokens (account_id, token, fingerprint, created_at) \
         VALUES (?, ?, ?, ?) \
         ON CONFLICT (account_id, token) DO UPDATE SET fingerprint = excluded.fingerprint, \
         created_at = excluded.created_at",
    )
    .bind(account_id)
    .bind(token)
    .bind(fingerprint)
    .bind(&now)
    .execute(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod idempotency_tests {
    use super::check_idempotency_token_in_tx;
    use extenddb_storage::error::StorageError;
    use sqlx::sqlite::SqlitePool;

    async fn pool_with_schema() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::query(
            "CREATE TABLE idempotency_tokens (\
                 account_id  TEXT NOT NULL,\
                 token       TEXT NOT NULL,\
                 fingerprint TEXT NOT NULL,\
                 created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),\
                 PRIMARY KEY (account_id, token)\
             )",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    async fn check(
        pool: &SqlitePool,
        account: &str,
        token: &str,
        fp: &str,
    ) -> Result<(), StorageError> {
        let mut tx = pool.begin().await.unwrap();
        let r = check_idempotency_token_in_tx(&mut tx, account, token, fp).await;
        tx.commit().await.unwrap();
        r
    }

    #[tokio::test]
    async fn idempotency_is_scoped_per_account() {
        let pool = pool_with_schema().await;

        // First use of (acctA, tok) records it.
        check(&pool, "acctA", "tok", "fpX").await.unwrap();

        // Same account + token + fingerprint = idempotent replay.
        assert!(matches!(
            check(&pool, "acctA", "tok", "fpX").await,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ));

        // Same account + token, different fingerprint = mismatch.
        assert!(matches!(
            check(&pool, "acctA", "tok", "fpY").await,
            Err(StorageError::IdempotentMismatch)
        ));

        // Regression: a DIFFERENT account reusing the same token value must be
        // independent — not a replay and not a mismatch.
        check(&pool, "acctB", "tok", "fpX").await.unwrap();
    }
}

#[cfg(test)]
mod replay_time_tests {
    use super::check_idempotency_token_in_tx;
    use crate::sqlite_util::format_timestamp;
    use extenddb_storage::error::StorageError;
    use time::OffsetDateTime;

    const ACCOUNT: &str = "000000000000";

    /// An instant of the last second whose epoch seconds differ between the
    /// two conversions this crate has used, `unix_timestamp_nanos() / 1e9`
    /// and `timestamp_epoch_seconds`, so a read path that leaves the shared
    /// function gives the token and the table two values.
    #[allow(clippy::cast_precision_loss)]
    fn discriminating_instant() -> String {
        let now = OffsetDateTime::now_utc().unix_timestamp_nanos();
        (0..10_000)
            .map(|n| OffsetDateTime::from_unix_timestamp_nanos(now - n).expect("instant"))
            .find(|t| {
                let nanos = t.unix_timestamp_nanos() as f64 / 1e9;
                let parts = t.unix_timestamp() as f64 + f64::from(t.nanosecond()) / 1e9;
                nanos.to_bits() != parts.to_bits()
            })
            .map(format_timestamp)
            .expect("an instant where the two conversions differ")
    }

    /// The token and the table written at one instant read as one time, so
    /// the engine keeps the table on a replay.
    #[tokio::test]
    async fn a_token_and_a_table_of_one_instant_read_as_one_time() {
        let dir = tempfile::tempdir().expect("dir");
        let engine =
            crate::test_engine::file_engine(&dir.path().join("c.sqlite"), 1, 0, ACCOUNT).await;
        let instant = discriminating_instant();
        sqlx::query(
            "INSERT INTO tables (account_id, table_name, key_schema, attribute_definitions, \
             table_status, creation_date_time, table_arn, table_id) \
             VALUES (?, 't', '[]', '[]', 'ACTIVE', ?, 'arn', 'tid')",
        )
        .bind(ACCOUNT)
        .bind(&instant)
        .execute(&engine.pool)
        .await
        .expect("table");
        sqlx::query(
            "INSERT INTO idempotency_tokens (account_id, token, fingerprint, created_at) \
             VALUES (?, 'tok', 'fp', ?)",
        )
        .bind(ACCOUNT)
        .bind(&instant)
        .execute(&engine.pool)
        .await
        .expect("token");

        let table = engine
            .fetch_table_key_info(ACCOUNT, "t")
            .await
            .expect("key info")
            .creation_date_time;
        let mut tx = engine.pool.begin().await.expect("tx");
        let replay = check_idempotency_token_in_tx(&mut tx, ACCOUNT, "tok", "fp").await;
        let Err(StorageError::IdempotentReplay {
            created_at: Some(token),
        }) = replay
        else {
            panic!("expected a replay with a time, got {replay:?}");
        };
        assert_eq!(table.to_bits(), token.to_bits(), "{instant}");
    }
}

#[cfg(test)]
mod stream_clock_tests {
    //! The stored `created_at` and the record's own `ApproximateCreationDateTime`
    //! come from one clock read on the engine write path.

    use std::collections::BTreeMap;
    use std::sync::Arc;

    use extenddb_core::expression::ExpressionMaps;
    use extenddb_core::types::{AttributeValue, Item, StreamViewType};
    use extenddb_storage::{DataEngine, StreamCapture, TableEngine};
    use serde_json::json;

    use crate::SqliteEngine;

    const ACCOUNT: &str = "123456789012";

    async fn engine() -> SqliteEngine {
        let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        // The migrations seed no settings, so the row is written, not updated.
        sqlx::query(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')",
        )
        .execute(&engine.pool)
        .await
        .expect("delay");
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
            .bind(ACCOUNT)
            .execute(&engine.pool)
            .await
            .expect("account");
        engine
    }

    #[tokio::test]
    async fn stored_created_at_matches_the_record_timestamp() {
        let engine = engine().await;
        let input: extenddb_core::types::CreateTableInput = serde_json::from_value(json!({
            "TableName": "t_clock",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}
        }))
        .expect("input");
        engine.create_table(ACCOUNT, input).await.expect("create");
        let key_info = engine
            .table_key_info(ACCOUNT, "t_clock")
            .await
            .expect("key info");
        let capture = StreamCapture {
            view_type: StreamViewType::NewAndOldImages,
            user_identity: None,
            region: Arc::from("us-east-1"),
        };
        let maps = ExpressionMaps::default();
        for v in ["one", "two", "three"] {
            let item: Item = BTreeMap::from([
                ("pk".to_owned(), AttributeValue::S("k".to_owned())),
                ("v".to_owned(), AttributeValue::S(v.to_owned())),
            ]);
            engine
                .put_item(&key_info, item, false, None, &maps, Some(&capture))
                .await
                .expect("put");
        }
        // Expiry of the item deletes it with a service identity, the TTL
        // worker's shape, through the same helper.
        engine
            .delete_item(
                &key_info,
                &BTreeMap::from([("pk".to_owned(), AttributeValue::S("k".to_owned()))]),
                false,
                None,
                &maps,
                Some(&StreamCapture {
                    view_type: StreamViewType::NewAndOldImages,
                    user_identity: Some(extenddb_core::types::UserIdentity {
                        identity_type: "Service".to_owned(),
                        principal_id: "dynamodb.amazonaws.com".to_owned(),
                    }),
                    region: Arc::from("us-east-1"),
                }),
            )
            .await
            .expect("delete");

        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT created_at, record_data FROM stream_records ORDER BY sequence_number",
        )
        .fetch_all(&engine.pool)
        .await
        .expect("read back");
        assert_eq!(rows.len(), 4, "{rows:?}");
        for (created_at, data) in &rows {
            // Same shape as the column default: 24 characters, millisecond
            // fraction, trailing Z.
            assert_eq!(created_at.len(), 24, "{created_at}");
            let record: serde_json::Value = serde_json::from_str(data).expect("record json");
            let approx = record["dynamodb"]["ApproximateCreationDateTime"]
                .as_i64()
                .expect("ApproximateCreationDateTime");
            let stored_secs = crate::sqlite_util::timestamp_epoch_seconds(created_at).floor();
            #[allow(clippy::cast_possible_truncation)]
            let stored_secs = stored_secs as i64;
            assert_eq!(
                stored_secs, approx,
                "created_at {created_at} second must equal ApproximateCreationDateTime {approx}"
            );
        }
    }
}
