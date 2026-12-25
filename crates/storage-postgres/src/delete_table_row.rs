// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog row read that starts every `DeleteTable` on PostgreSQL, with a
//! bounded wait for the row lock.
//!
//! Other sessions hold the row for a while:
//!
//! - a `CreateBackup` (and a table snapshot on the separate data database
//!   layout) holds it `FOR SHARE` from its first catalog read until its data
//!   snapshot is pinned;
//! - an `UpdateTable` holds it `FOR UPDATE` for its catalog transaction;
//! - a TTL index drop holds it `FOR UPDATE` across its bounded retries of
//!   `DROP INDEX` (`drop_ttl_index_bounded` in `metadata_engine.rs`): the
//!   `UpdateTimeToLive` disable (`drop_ttl_index`), the drop of a leftover
//!   index before a rebuild (`create_ttl_index`) and the TTL worker's pass
//!   (`drop_leftover_ttl_indexes`). While a reader holds the data table, that
//!   hold lasts the whole drop budget and one more attempt;
//! - a `DeleteTable` of the same table holds it `FOR UPDATE` until it
//!   commits;
//! - a control-plane pass holds a `DELETING` row from its claim to its commit.
//!
//! The locked read waits for each while it holds a catalog pool connection, so
//! the wait is bounded by [`ROW_LOCK_TIMEOUT`], which is longer than the
//! longest of these holds that the code bounds itself.
//!
//! A `DeleteTable` of the same table is the exception. Its hold covers the
//! delete of the table's index queue rows, which waits for a worker's claim
//! with no timeout, so it can outlast the bound. Two `DeleteTable`s of one
//! table are therefore serialized on a transaction-scoped advisory lock
//! ([`delete_lock_key`]) taken first and waited for with no bound: the second
//! sees what the first committed (the row `DELETING`, or gone) and answers as
//! it did before the bound, `ResourceInUseException` or
//! `ResourceNotFoundException`, without waiting for the row. Only
//! `DeleteTable` takes that lock, so every other holder stays behind the
//! bound, and the bound is one budget per request, measured from the start
//! of the advisory wait: `DeleteTable`s queued behind one that is waiting out
//! a backup's hold each give up within about [`ROW_LOCK_TIMEOUT`] of their
//! own start, not one bound after another. The lock ends with the
//! transaction: the commit, an explicit rollback, or the rollback the pool
//! runs when a transaction is dropped on an early return.

use std::time::{Duration, Instant};

use extenddb_storage::error::StorageError;

use crate::backup_engine::RESTORE_LOCK_SEED;
use crate::delete_table::SYNC_DROP_LOCK_TIMEOUT;
use crate::metadata_engine::{TTL_DROP_BUDGET, TTL_DROP_RETRY_PAUSE};
use crate::table_helpers::TableRow;

/// `a + b`, in a constant expression.
const fn add(a: Duration, b: Duration) -> Duration {
    match a.checked_add(b) {
        Some(sum) => sum,
        None => panic!("duration overflow"),
    }
}

/// The longest a TTL index drop holds the row while a reader holds the data
/// table: it retries until [`TTL_DROP_BUDGET`] has passed, and an attempt
/// that fails just before then is followed by one more pause and one more
/// attempt of up to [`SYNC_DROP_LOCK_TIMEOUT`].
const TTL_DROP_ROW_HOLD: Duration = add(
    add(TTL_DROP_BUDGET, TTL_DROP_RETRY_PAUSE),
    SYNC_DROP_LOCK_TIMEOUT,
);

/// What [`ROW_LOCK_TIMEOUT`] allows above [`TTL_DROP_ROW_HOLD`] for the
/// statements a TTL drop runs around its attempts and for a loaded server.
const ROW_LOCK_MARGIN: Duration = Duration::from_secs(4);

/// How long `DeleteTable` waits for another session's lock on the table's
/// catalog row: the TTL index drop's hold plus [`ROW_LOCK_MARGIN`], 10.25 s
/// with the values above. The other holds end in milliseconds when nothing
/// else is slow; a backup's hold also covers its wait for a data connection
/// and for `ACCESS SHARE` on the data table. A wait that runs out answers
/// [`StorageError::Transient`] (HTTP 503 `ServiceUnavailable`, which the SDKs
/// retry) and changes nothing: the service answers a `DeleteTable` sent right
/// after a `CreateBackup` with 200 `DELETING` (measured 2026-12-18, twice), so
/// the request is to be retried, not refused. The bound also limits how long
/// `pool_size` such requests can hold every catalog connection.
pub const ROW_LOCK_TIMEOUT: Duration = add(TTL_DROP_ROW_HOLD, ROW_LOCK_MARGIN);

/// The least `statement_timeout` the locked read runs under: what the read
/// may take when the budget is spent and it waits for no lock.
const STATEMENT_FLOOR: Duration = Duration::from_millis(500);

/// The advisory-lock key that serializes `DeleteTable`s of `table_name` in
/// `account_id`, hashed with `hashtextextended(key, RESTORE_LOCK_SEED)` into
/// the single-`bigint` key space the backup and restore job locks use. The
/// `delete_table:` prefix keeps the text apart from theirs (`backup:<id>`,
/// `<account>/<table>` and `backup_maintenance`), so two keys meet only on a
/// 64-bit hash collision, which would make one `DeleteTable` wait for an
/// unrelated one and change no answer.
fn delete_lock_key(account_id: &str, table_name: &str) -> String {
    format!("delete_table:{account_id}/{table_name}")
}

/// Read the table's catalog row `FOR UPDATE` on `tx`, after any `DeleteTable`
/// of the same table that is under way has ended, waiting for the row lock
/// at most what is left of [`ROW_LOCK_TIMEOUT`] since this call started.
///
/// A row already `DELETING` is refused before the locked read, as
/// `UpdateTable` refuses it: the service answers a `DeleteTable` of a table
/// being deleted with `ResourceInUseException` (measured 2026-10-25,
/// 2026-10-30, 2026-11-30 and 2026-12-18), and a control-plane pass holding
/// the row would otherwise delay that answer for its whole pass. The check
/// runs after the advisory wait, so a `DeleteTable` queued behind another one
/// sees the `DELETING` row that one committed. Any other status, or a
/// missing row, is left to the locked read.
///
/// When the advisory wait has used up the budget, the locked read still
/// runs, with a 1 ms `lock_timeout` (0 would disable it): it takes a row
/// nobody holds, and finds no row when the first `DeleteTable` removed it.
///
/// The `lock_timeout` and `statement_timeout` are local to `tx` and are reset
/// to their defaults after the read, so the statements the caller runs next
/// under the row lock are not bounded by them. On an error the caller rolls `tx` back, which ends the
/// advisory lock before the answer goes out.
pub(crate) async fn lock_table_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    table_name: &str,
) -> Result<Option<TableRow>, StorageError> {
    let internal = |e: sqlx::Error| StorageError::Internal(e.to_string());
    let started = Instant::now();

    // Behind another DeleteTable of this table, with no bound (module doc).
    // The session's lock_timeout is still the default here.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
        .bind(delete_lock_key(account_id, table_name))
        .bind(RESTORE_LOCK_SEED)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;

    let early_status: Option<String> = sqlx::query_scalar(
        "SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2",
    )
    .bind(account_id)
    .bind(table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?;
    if early_status.as_deref() == Some("DELETING") {
        return Err(StorageError::TableBeingDeleted(table_name.to_owned()));
    }

    // PostgreSQL times each lock wait of a statement on its own: a read
    // queued on the row's tuple lock behind another waiter, which then waits
    // for the holder, would get `lock_timeout` twice. `statement_timeout`
    // bounds the read as a whole, never below `STATEMENT_FLOOR`, so a read
    // with no budget left that waits for nothing is not cancelled.
    let left = ROW_LOCK_TIMEOUT.saturating_sub(started.elapsed());
    // Whole milliseconds, as the server is given it, so the comparison in
    // `own_statement_timeout` is against the value the server's timer uses.
    let statement_bound = Duration::from_millis(
        u64::try_from(left.max(STATEMENT_FLOOR).as_millis()).unwrap_or(u64::MAX),
    );
    crate::data::set_lock_timeout(tx, left)
        .await
        .map_err(internal)?;
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(format!("{}ms", statement_bound.as_millis()))
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    // A DELETING row is fetched too, so a table that became DELETING while
    // this read waited is refused as the service refuses it, not answered as
    // a table that does not exist.
    let read_started = Instant::now();
    let row: Option<TableRow> = sqlx::query_as(
        r"SELECT table_name, key_schema, attribute_definitions, billing_mode,
                  provisioned_throughput, stream_specification, table_status,
                  EXTRACT(EPOCH FROM date_trunc('milliseconds', creation_date_time))::FLOAT8
                      as creation_epoch,
                  table_size_bytes, item_count, table_arn, table_id,
                  deletion_protection_enabled, stream_label,
                  table_class, sse_specification, on_demand_throughput,
                  warm_throughput
           FROM tables WHERE account_id = $1 AND table_name = $2
             AND table_status IN ('ACTIVE', 'CREATING', 'DELETING')
           FOR UPDATE",
    )
    .bind(account_id)
    .bind(table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| {
        if crate::data::lock_not_available(&e)
            || own_statement_timeout(&e, read_started.elapsed(), statement_bound)
        {
            StorageError::Transient(format!(
                "DeleteTable of {table_name}: the table's catalog row was still held by another \
                 operation after this request had waited {} ms of its {} ms limit; nothing was \
                 changed",
                started.elapsed().as_millis(),
                ROW_LOCK_TIMEOUT.as_millis()
            ))
        } else {
            StorageError::Internal(e.to_string())
        }
    })?;
    for reset in [
        "SET LOCAL lock_timeout TO DEFAULT",
        "SET LOCAL statement_timeout TO DEFAULT",
    ] {
        sqlx::query(reset)
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
    }
    Ok(row)
}

/// Whether `e` is the read's own `statement_timeout`: SQLSTATE
/// `query_canceled` (57014) after the read has run at least `bound`, the
/// `statement_timeout` it was given.
///
/// An operator's `pg_cancel_backend` raises the same SQLSTATE, and its answer
/// stays `Internal`, as before the bound. The message text tells the two
/// apart only in English ("due to statement timeout", "due to user
/// request"): the server words it in its `lc_messages`, which a session
/// without superuser rights cannot set. The elapsed time tells them apart
/// in any language: the server starts the statement's timer after this
/// process sent the statement and fires it no earlier than `bound` later, so
/// its own timeout is seen here at least `bound` after the send. A cancel is
/// seen earlier, unless it reaches the server within one round trip of the
/// timer, and then it gets the timeout's answer.
fn own_statement_timeout(e: &sqlx::Error, elapsed: Duration, bound: Duration) -> bool {
    elapsed >= bound
        && e.as_database_error()
            .and_then(sqlx::error::DatabaseError::code)
            .is_some_and(|c| c == "57014")
}

/// On `tx`, a catalog transaction that is about to remove the `DELETING` row
/// a `DeleteTable` committed (separate data database layout), wait for the
/// `DeleteTable`s of the table queued on [`delete_lock_key`] before it, at
/// most [`ROW_LOCK_TIMEOUT`]. Each of those sees the `DELETING` row and is
/// refused at once, so all of them answer `ResourceInUseException`, as they
/// did when they queued on the row lock, rather than the later ones finding
/// the row gone. The lock is held to the end of `tx`, so a `DeleteTable` sent
/// after the removal started waits for it and finds no row.
///
/// `Ok(false)`: the wait ran out, and `tx` is to be rolled back with nothing
/// removed.
pub(crate) async fn wait_for_queued_deletes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    table_name: &str,
) -> Result<bool, sqlx::Error> {
    crate::data::set_lock_timeout(tx, ROW_LOCK_TIMEOUT).await?;
    match sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
        .bind(delete_lock_key(account_id, table_name))
        .bind(RESTORE_LOCK_SEED)
        .execute(&mut **tx)
        .await
    {
        Ok(_) => {}
        Err(e) if crate::data::lock_not_available(&e) => return Ok(false),
        Err(e) => return Err(e),
    }
    sqlx::query("SET LOCAL lock_timeout TO DEFAULT")
        .execute(&mut **tx)
        .await?;
    Ok(true)
}
