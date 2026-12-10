// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Transaction helper functions: item fetch/upsert/delete within a transaction,
//! stream record writing, and idempotency token checking.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use extenddb_core::types::{
    AttributeValue, Item, StreamEventName, StreamRecord, StreamRecordData, StreamViewType,
    TableKeyInfo, item_size_bytes,
};
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, sk_column, sk_info};

use super::index::db_error;
use super::key_text::{parse_sk, pk_to_text};
use super::{data_table_name, item_to_json, json_to_item};

/// Fetch a single item within an existing transaction.
pub(super) async fn fetch_item_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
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
        let sk = parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = $1 AND {sk_col} = $2");
        let row: Option<(serde_json::Value,)> =
            bind_sk_fetch_optional!(sqlx::AssertSqlSafe(sql), pk_text.as_ref(), &sk, &mut **tx)?;
        row.map(|(v,)| v)
    } else {
        let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = $1");
        let row: Option<(serde_json::Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_error)?;
        row.map(|(v,)| v)
    };

    json_opt.map(json_to_item).transpose()
}

/// Fetch a single item with `FOR UPDATE` lock within a transaction.
pub(super) async fn fetch_item_for_update(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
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
        let sk = parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql =
            format!("SELECT item_data FROM {ddb_table} WHERE pk = $1 AND {sk_col} = $2 FOR UPDATE");
        let row: Option<(serde_json::Value,)> =
            bind_sk_fetch_optional!(sqlx::AssertSqlSafe(sql), pk_text.as_ref(), &sk, &mut **tx)?;
        row.map(|(v,)| v)
    } else {
        let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = $1 FOR UPDATE");
        let row: Option<(serde_json::Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_error)?;
        row.map(|(v,)| v)
    };

    json_opt.map(json_to_item).transpose()
}

/// Upsert an item within a transaction.
pub(super) async fn upsert_item_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    item: &Item,
) -> Result<(), StorageError> {
    let ddb_table = data_table_name(&key_info.table_id);
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_value = item
        .get(pk_name)
        .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
    let pk_text = pk_to_text(pk_value)?;
    let item_json = item_to_json(item)?;

    if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions)
    {
        let sk_value = item
            .get(sk_name)
            .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
        let sk = parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!(
            "INSERT INTO {ddb_table} (pk, {sk_col}, item_data) VALUES ($1, $2, $3) \
             ON CONFLICT (pk, {sk_col}) DO UPDATE SET item_data = EXCLUDED.item_data"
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
            "INSERT INTO {ddb_table} (pk, item_data) VALUES ($1, $2) \
             ON CONFLICT (pk) DO UPDATE SET item_data = EXCLUDED.item_data"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .bind(&item_json)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
    }
    Ok(())
}

/// Insert an item within a transaction only when its row does not exist yet,
/// returning whether the insert won.
///
/// `fetch_item_for_update` cannot lock a row that does not exist, so two
/// transactions writing the same NEW item can both read "absent" and both
/// pass their condition checks. This helper is the atomic arbiter for that
/// create race: `ON CONFLICT DO NOTHING` blocks on a concurrent uncommitted
/// insert; if that writer commits it reports zero rows affected (we lost), and
/// if that writer aborts our insert proceeds and wins. A loser's caller then
/// re-reads the now-committed (and lockable) state and re-evaluates its
/// condition instead of silently overwriting the winner.
pub(super) async fn insert_item_if_absent_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    item: &Item,
) -> Result<bool, StorageError> {
    let ddb_table = data_table_name(&key_info.table_id);
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_value = item
        .get(pk_name)
        .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
    let pk_text = pk_to_text(pk_value)?;
    let item_json = item_to_json(item)?;

    let rows_affected = if let Some((sk_name, sk_type)) =
        sk_info(&key_info.key_schema, &key_info.attribute_definitions)
    {
        let sk_value = item
            .get(sk_name)
            .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
        let sk = parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!(
            "INSERT INTO {ddb_table} (pk, {sk_col}, item_data) VALUES ($1, $2, $3) \
             ON CONFLICT (pk, {sk_col}) DO NOTHING"
        );
        bind_sk_execute!(
            sqlx::AssertSqlSafe(sql),
            pk_text.as_ref(),
            &sk,
            &item_json,
            &mut **tx
        )?
        .rows_affected()
    } else {
        let sql = format!(
            "INSERT INTO {ddb_table} (pk, item_data) VALUES ($1, $2) \
             ON CONFLICT (pk) DO NOTHING"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .bind(&item_json)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?
            .rows_affected()
    };
    Ok(rows_affected == 1)
}

/// Delete an item by key within a transaction. Returns the rows deleted.
pub(super) async fn delete_item_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    key: &Item,
) -> Result<u64, StorageError> {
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
        let sk = parse_sk(sk_value, sk_type)?;
        let sk_col = sk_column(sk_type);
        let sql = format!("DELETE FROM {ddb_table} WHERE pk = $1 AND {sk_col} = $2");
        let deleted = match &sk {
            SortKeyValue::S(s) => {
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(pk_text.as_ref())
                    .bind(s)
                    .execute(&mut **tx)
                    .await
            }
            SortKeyValue::N(n) => {
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(pk_text.as_ref())
                    .bind(n)
                    .execute(&mut **tx)
                    .await
            }
            SortKeyValue::B(b) => {
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(pk_text.as_ref())
                    .bind(b)
                    .execute(&mut **tx)
                    .await
            }
        }
        .map_err(db_error)?;
        Ok(deleted.rows_affected())
    } else {
        let sql = format!("DELETE FROM {ddb_table} WHERE pk = $1");
        let deleted = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(pk_text.as_ref())
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        Ok(deleted.rows_affected())
    }
}

/// Write a stream record within an existing transaction.
///
/// Builds the stream record from the old/new items and the `StreamCapture`
/// parameters, assigns a shard ([`stream_record_shard_in_tx`]), and stores the
/// record in `stream_pending` ([`write_stream_record_to_shard_in_tx`]), all
/// within the caller's transaction. The record gets its sequence number
/// after the transaction commits (`number_shard_batch` in `stream_engine.rs`).
///
/// The event type is determined from the old/new items:
/// - old=None, new=Some → Insert
/// - old=Some, new=Some → Modify
/// - old=Some, new=None → Remove
///
/// For Delete operations where the item didn't exist, no stream record is written.
pub(super) async fn write_stream_record_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    capture: &StreamCapture,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> Result<(), StorageError> {
    let Some(shard_id) = stream_record_shard_in_tx(tx, key_info, old_item, new_item).await? else {
        return Ok(());
    };
    write_stream_record_to_shard_in_tx(tx, key_info, capture, old_item, new_item, &shard_id).await
}

/// The open shard that receives the stream record of a write. `None` when
/// the write records nothing: no item changed (a delete of an item that did
/// not exist), or the table has no open shard. This reads the shard rows in
/// the caller's transaction without a lock.
/// [`write_stream_record_to_shard_in_tx`] locks the chosen shard and checks
/// that it is still open.
pub(super) async fn stream_record_shard_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> Result<Option<String>, StorageError> {
    // No stream record if nothing changed (e.g., delete of non-existent item).
    let Some(source) = new_item.or(old_item) else {
        return Ok(None);
    };

    // Assign shard within the transaction.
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
    //
    // The open set is read without a lock, and only the shard this record
    // goes to is locked, FOR KEY SHARE, re-checking that it is still open
    // (`write_stream_record_to_shard_in_tx`). Locking every open row
    // FOR SHARE made concurrent writers to one table extend the same
    // MultiXacts on all four rows for a record that goes into one.
    let mut shards: Vec<(String,)> = sqlx::query_as(
        "SELECT shard_id FROM stream_shards \
         WHERE table_id = $1 AND ending_sequence_number IS NULL \
         ORDER BY shard_id",
    )
    .bind(&key_info.table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;

    if shards.is_empty() {
        // No shards — streams may not be fully set up yet. Skip silently.
        return Ok(None);
    }

    let hash = crc32fast::hash(pk_str.as_bytes());
    #[allow(clippy::cast_possible_truncation)]
    let idx = (hash as usize) % shards.len();
    Ok(Some(shards.swap_remove(idx).0))
}

/// Store the stream record of a write in `stream_pending`, in shard
/// `shard_id` ([`stream_record_shard_in_tx`]), within the caller's
/// transaction. Records nothing when no item changed, or when a disable
/// closed the shard after [`stream_record_shard_in_tx`] chose it.
///
/// This locks the shard's row FOR KEY SHARE and checks again that the shard
/// is open. A disable locks the open rows FOR UPDATE before it takes the
/// ending numbers (`close_stream_shards`), and that mode conflicts with this
/// lock. The write therefore commits before the close takes the ending
/// number, or it waits here, finds the row closed and records nothing. A
/// transaction that stores several records stores them in shard id order,
/// the order in which the disable locks the rows
/// (`transact_write_items_impl`).
pub(super) async fn write_stream_record_to_shard_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    capture: &StreamCapture,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    shard_id: &str,
) -> Result<(), StorageError> {
    // No stream record if nothing changed (e.g., delete of non-existent item).
    let source_item = new_item.or(old_item);
    let Some(source) = source_item else {
        return Ok(());
    };

    // Determine the correct event type from old/new state.
    let event = match (old_item, new_item) {
        (None, Some(_)) => StreamEventName::Insert,
        (Some(_), Some(_)) => StreamEventName::Modify,
        (Some(_), None) => StreamEventName::Remove,
        // Unreachable: early return above handles (None, None).
        (None, None) => return Ok(()),
    };

    // Extract key attributes.
    let keys: std::collections::BTreeMap<String, AttributeValue> = key_info
        .key_schema
        .iter()
        .filter_map(|ks| {
            source
                .get(&ks.attribute_name)
                .map(|v| (ks.attribute_name.clone(), v.clone()))
        })
        .collect();

    // Build images based on view type.
    let new_image = match capture.view_type {
        StreamViewType::NewImage | StreamViewType::NewAndOldImages => new_item.cloned(),
        _ => None,
    };
    let old_image = match capture.view_type {
        StreamViewType::OldImage | StreamViewType::NewAndOldImages => old_item.cloned(),
        _ => None,
    };

    let size = source_item.map_or(0, |i| i64::try_from(item_size_bytes(i)).unwrap_or(i64::MAX));

    let still_open: Option<(String,)> = sqlx::query_as(
        "SELECT shard_id FROM stream_shards \
         WHERE shard_id = $1 AND ending_sequence_number IS NULL FOR KEY SHARE",
    )
    .bind(shard_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if still_open.is_none() {
        // Closed between the read and the lock: the stream is disabled.
        return Ok(());
    }

    // The record's one clock read: clock_timestamp() is the database clock
    // when this statement runs, after the write's locking reads, while the
    // column default (NOW()) is the transaction start, which in a long
    // transaction sits seconds before the record. created_at and
    // ApproximateCreationDateTime both derive from this reading, and the
    // retention sweep compares created_at with the database's NOW(), so the
    // retention window is measured on the database clock alone.
    let (created_at,): (time::OffsetDateTime,) = sqlx::query_as("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
    let approximate_creation_date_time = created_at.unix_timestamp();

    let record = StreamRecord {
        event_id: uuid::Uuid::new_v4().to_string(),
        event_name: event,
        event_version: "1.1".to_owned(),
        event_source: "aws:dynamodb".to_owned(),
        aws_region: capture.region.to_string(),
        dynamodb: StreamRecordData {
            approximate_creation_date_time,
            keys,
            new_image,
            old_image,
            // Set when the record is numbered, after this write commits.
            sequence_number: String::new(),
            size_bytes: size,
            stream_view_type: capture.view_type,
        },
        user_identity: capture.user_identity.clone(),
    };

    // The record's JSON text, sent once: the database parses it into the
    // jsonb column, and its length in bytes is stored beside it. A numbering
    // batch adds up that length (`NUMBER_BATCH_BYTES` in stream_engine.rs).
    // It is the record's size before TOAST compresses it, which is what the
    // numbering copies and rewrites; `pg_column_size` would give the
    // compressed size. The text is that of the stored form
    // (`catalog_json::to_catalog_json`), since jsonb refuses the `\u0000`
    // escape, so the length counts the escaped strings.
    let record_text = crate::catalog_json::to_catalog_json(&record)?.to_string();
    let record_bytes = i64::try_from(record_text.len()).unwrap_or(i64::MAX);

    // The record waits in stream_pending, with no sequence number, until this
    // transaction commits. A reader of the shard, or the numbering worker,
    // then moves it to stream_records under the next number
    // (`number_shard_batch` in stream_engine.rs). A number drawn here with
    // nextval would be handed out at once, in call order, and this write
    // could commit after a write that drew a higher number. A reader that had
    // already read the higher number would then never return this record
    // (#808).
    sqlx::query(
        "INSERT INTO stream_pending \
         (shard_id, table_id, event_name, record_data, record_bytes, created_at) \
         VALUES ($1, $2, $3, $4::jsonb, $5, $6)",
    )
    .bind(shard_id)
    .bind(&key_info.table_id)
    .bind(format!("{:?}", record.event_name))
    .bind(&record_text)
    .bind(record_bytes)
    .bind(created_at)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;

    Ok(())
}

/// Check an idempotency token within an existing transaction.
///
/// The token is scoped to `account_id`: the same token value from different
/// accounts is stored and matched independently. Returns `Ok(())` for new
/// tokens (inserted), `Err(IdempotentReplay)` for matching replays,
/// `Err(IdempotentMismatch)` for fingerprint conflicts.
///
/// A token that committed answers from its row, read without a lock, as
/// a replay or a mismatch. Otherwise a send that finds the token held by a
/// concurrent send, one whose transaction has not ended, answers
/// `TransactionInProgress` at once, as the service does, or
/// `IdempotentMismatch` when its fingerprint differs from the holder's.
///
/// The holder of a token is the send that holds the exclusive
/// transaction-scoped advisory lock on the account and token. Every send
/// first takes a shared lock on its request (account, token and
/// fingerprint), which no send takes exclusively, so it never fails and no
/// send masks another. A send that cannot take the token lock reads
/// `pg_locks` for the backend that holds it: when that backend also holds
/// this send's request lock, the request in flight is this one
/// (`TransactionInProgress`); otherwise it is another
/// (`IdempotentMismatch`). The holder takes its request lock before the
/// token lock, so a backend seen holding the token lock already holds its
/// request lock. When no backend holds the token lock any more (its
/// transaction ended between the two reads), the send starts again; after
/// [`HOLDER_PASSES`] such passes it answers `TransactionInProgress`. The
/// locks end with the holder's transaction, so a send after a commit reads
/// the committed row, and a send after a rollback takes the token and runs.
/// A send that took the token lock runs the token statement, which still
/// replays when the holder committed after the first read.
pub(super) async fn check_idempotency_token_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    let (request_key, token_key) = token_lock_keys(account_id, token, fingerprint);
    for _ in 0..HOLDER_PASSES {
        if let Some(stored) = committed_fingerprint(tx, account_id, token).await? {
            return Err(if stored == fingerprint {
                StorageError::IdempotentReplay
            } else {
                StorageError::IdempotentMismatch
            });
        }
        sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, $2))")
            .bind(&request_key)
            .bind(TOKEN_LOCK_SEED)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        let taken: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, $2))")
                .bind(&token_key)
                .bind(TOKEN_LOCK_SEED)
                .fetch_one(&mut **tx)
                .await
                .map_err(db_error)?;
        if taken {
            return check_idempotency_token_passes(tx, account_id, token, fingerprint, 3).await;
        }
        match holder_holds_request(tx, &token_key, &request_key).await? {
            Some(true) => return Err(StorageError::TransactionInProgress),
            Some(false) => return Err(StorageError::IdempotentMismatch),
            None => {}
        }
    }
    Err(StorageError::TransactionInProgress)
}

/// How many times a send that lost the token lock looks again when the
/// holder it lost to has ended before `pg_locks` was read.
const HOLDER_PASSES: usize = 4;

/// The fingerprint of the committed row of the token, if one is in the
/// idempotency window.
async fn committed_fingerprint(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
) -> Result<Option<String>, StorageError> {
    sqlx::query_scalar(
        "SELECT fingerprint FROM idempotency_tokens WHERE account_id = $1 AND token = $2 \
         AND created_at > NOW() - INTERVAL '10 minutes'",
    )
    .bind(account_id)
    .bind(token)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)
}

/// Whether the backend that holds the exclusive lock on `token_key` also
/// holds the lock on `request_key`; `None` when no backend holds the token
/// lock. `pg_locks` shows a bigint advisory key with its high half in
/// `classid`, its low half in `objid` and `objsubid` 1.
async fn holder_holds_request(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    token_key: &str,
    request_key: &str,
) -> Result<Option<bool>, StorageError> {
    let (holders, same): (i64, bool) = sqlx::query_as(
        r"WITH k AS (
            SELECT hashtextextended($1, $3) AS t, hashtextextended($2, $3) AS r,
                   (SELECT oid FROM pg_database WHERE datname = current_database()) AS db
          ),
          holder AS (
            SELECT l.pid FROM pg_locks l, k
            WHERE l.locktype = 'advisory' AND l.database = k.db AND l.objsubid = 1
              AND l.granted AND l.mode = 'ExclusiveLock'
              AND l.classid = ((k.t >> 32) & 4294967295)::oid
              AND l.objid = (k.t & 4294967295)::oid
          )
          SELECT (SELECT count(*) FROM holder),
                 EXISTS (
                   SELECT 1 FROM pg_locks l, k, holder h
                   WHERE l.pid = h.pid AND l.locktype = 'advisory' AND l.database = k.db
                     AND l.objsubid = 1 AND l.granted
                     AND l.classid = ((k.r >> 32) & 4294967295)::oid
                     AND l.objid = (k.r & 4294967295)::oid
                 )",
    )
    .bind(token_key)
    .bind(request_key)
    .bind(TOKEN_LOCK_SEED)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok((holders > 0).then_some(same))
}

/// The seed of the advisory-lock keys of `ClientRequestToken`s in the data
/// database.
const TOKEN_LOCK_SEED: i64 = 0x0045_4454; // 'E', 'D', 'T'

/// The advisory-lock keys of a send: on the account, token and fingerprint,
/// and on the account and token. PostgreSQL text holds no U+0000, so the
/// keys carry the lengths of their fields instead of a separator.
fn token_lock_keys(account_id: &str, token: &str, fingerprint: &str) -> (String, String) {
    (
        format!(
            "request:{}:{account_id}:{}:{fingerprint}:{token}",
            account_id.len(),
            fingerprint.len()
        ),
        format!("token:{}:{account_id}:{token}", account_id.len()),
    )
}

/// [`check_idempotency_token_in_tx`] with at most `passes` runs of the
/// statement, for the tests of the bound.
pub(super) async fn check_idempotency_token_passes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
    passes: usize,
) -> Result<(), StorageError> {
    for _ in 0..passes {
        let row: Option<(String, bool)> = sqlx::query_as(
            r"WITH ins AS (
            INSERT INTO idempotency_tokens (account_id, token, fingerprint)
            VALUES ($1, $2, $3)
            ON CONFLICT (account_id, token) DO UPDATE
                SET fingerprint = $3, created_at = NOW()
                WHERE idempotency_tokens.created_at <= NOW() - INTERVAL '10 minutes'
            RETURNING fingerprint, TRUE AS inserted
          )
          SELECT fingerprint, inserted FROM ins
          UNION ALL
          SELECT fingerprint, FALSE AS inserted
          FROM idempotency_tokens
          WHERE account_id = $1
            AND token = $2
            AND created_at > NOW() - INTERVAL '10 minutes'
            AND NOT EXISTS (SELECT 1 FROM ins)
          LIMIT 1",
        )
        .bind(account_id)
        .bind(token)
        .bind(fingerprint)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?;

        match row {
            Some((_, true)) => return Ok(()),
            Some((stored, false)) if stored == fingerprint => {
                return Err(StorageError::IdempotentReplay);
            }
            Some((_, false)) => return Err(StorageError::IdempotentMismatch),
            None => {}
        }
    }
    Err(StorageError::Transient(
        "the idempotency token row was neither inserted nor read".to_owned(),
    ))
}
