// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Data table operations for Cassandra.

use crate::cassandra_util::CassandraSession;
use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::Item;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::SortKeyValue;
use index::sk_to_value;

mod condition;
mod data_engine;
pub mod ddl;
mod delete_effects;
mod delete_item;
pub mod index;
mod marked_rows;
mod put_get_item;
mod query;
mod query_helpers;
mod rows;
mod scan;
mod sk_range;
mod split_write_marker;
mod transact_stream;
pub mod transaction_ledger;
mod transactions;
pub(crate) mod ttl;
mod update_item;
pub mod version;
pub mod write_batches;
mod write_effects;

use condition::check_condition;
use extenddb_core::expression;

/// Resolve an expression (placeholder) to an `AttributeValue`.
pub(crate) fn resolve_expr_to_av(
    expr: &expression::Expr,
    maps: &ExpressionMaps,
) -> Result<extenddb_core::types::AttributeValue, StorageError> {
    match expr {
        expression::Expr::Placeholder(name) => maps
            .resolve_value(name)
            .cloned()
            .map_err(|e| StorageError::Validation(e.to_string())),
        _ => Err(StorageError::Internal(
            "expected placeholder in key condition".to_owned(),
        )),
    }
}

/// Deserialize an `item_data` text value into an `Item`.
pub(crate) fn json_to_item(text: String) -> Result<Item, StorageError> {
    serde_json::from_str(&text).map_err(|e| StorageError::Internal(e.to_string()))
}

/// Convert a DynamoDB numeric value (`BigDecimal`) into the `cdrs_tokio`
/// `Decimal` wire type.
///
/// DynamoDB's `N` type is an arbitrary-precision decimal. Cassandra's `decimal`
/// type is encoded as a 4-byte `scale` followed by the two's-complement
/// `unscaled` value (a varint), representing `unscaled * 10^(-scale)`.
/// `BigDecimal::as_bigint_and_exponent()` yields exactly that pair (the exponent
/// is the scale), so the mapping is lossless for arbitrary precision.
///
/// bigdecimal's `BigInt` is num-bigint 0.4 and the driver's is num-bigint 0.5,
/// so this function converts the unscaled value through its two's-complement
/// bytes.
pub(crate) fn bigdecimal_to_cql_decimal(
    n: &bigdecimal::BigDecimal,
) -> cdrs_tokio::types::decimal::Decimal {
    let (unscaled, scale) = n.as_bigint_and_exponent();
    #[allow(clippy::cast_possible_truncation)]
    let scale_i32 = scale as i32;
    let unscaled = num_bigint::BigInt::from_signed_bytes_be(&unscaled.to_signed_bytes_be());
    cdrs_tokio::types::decimal::Decimal::new(unscaled, scale_i32)
}

/// Bind a `DynamoDB` numeric value (`BigDecimal`) as a Cassandra `decimal` bound
/// parameter `Value`.
///
/// This replaces the previous workaround that bound `N` values as strings,
/// which the Cassandra `decimal` column rejected ("Expected 0 or at least 4
/// bytes") and which broke column-level numeric comparisons.
pub(crate) fn decimal_to_value(n: &bigdecimal::BigDecimal) -> cdrs_tokio::types::value::Value {
    cdrs_tokio::types::value::Value::from(bigdecimal_to_cql_decimal(n))
}

impl crate::CassandraEngine {
    /// `result`, or `TableNotFound` when it failed because `DeleteTable`
    /// dropped the data table of one of `tables` under the request.
    ///
    /// `DeleteTable` drops the base data table, then each index table, and
    /// removes the catalog rows last. A request that read the table's key
    /// info before then meets the drop: Cassandra fails the statement ("table
    /// ... does not exist", "Unknown CF", a write timeout), or the index
    /// lookup finds no row. The service answers ResourceNotFoundException for
    /// that part of the DELETING window, never a 500 (measured 2026-12-18).
    /// An error that may be the drop is checked against the schema: when the
    /// base data table is gone the request answers not found, else the error
    /// stands. Errors that are answers (a failed condition, a validation)
    /// pass unchecked.
    pub(crate) async fn table_gone<T>(
        &self,
        tables: &[&extenddb_core::types::TableKeyInfo],
        result: Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let Err(error) = result else {
            return result;
        };
        if !may_be_dropped(&error) {
            return Err(error);
        }
        let mut checked: Vec<&str> = Vec::new();
        for key_info in tables {
            if checked.contains(&key_info.table_id.as_str()) {
                continue;
            }
            checked.push(&key_info.table_id);
            if !self.data_table_exists(key_info).await {
                return Err(StorageError::TableNotFound(key_info.table_name.clone()));
            }
        }
        Err(error)
    }

    /// Whether the schema still holds `key_info`'s base data table. A failed
    /// read counts as present, so the caller keeps its own error.
    async fn data_table_exists(&self, key_info: &extenddb_core::types::TableKeyInfo) -> bool {
        let query = "SELECT table_name FROM system_schema.tables \
                     WHERE keyspace_name = ? AND table_name = ?";
        crate::cassandra_util::system_read::<StorageError>(
            &self.session_arc(),
            query,
            cdrs_tokio::query_values!(
                self.account_keyspace(&key_info.account_id),
                ddl::data_table_name(&key_info.table_id)
            ),
            "data_table_exists",
        )
        .await
        .map_or(true, |rows| !rows.is_empty())
    }
}

/// Whether `error` can be the failure of a statement on a dropped table: a
/// driver failure, a missing index, or a transaction cancelled with an
/// internal reason.
fn may_be_dropped(error: &StorageError) -> bool {
    match error {
        StorageError::Internal(_) | StorageError::Transient(_) | StorageError::IndexNotFound(_) => {
            true
        }
        StorageError::TransactionCanceled(reasons) => reasons
            .iter()
            .any(|reason| reason.code == "ValidationError"),
        _ => false,
    }
}

#[cfg(test)]
mod may_be_dropped_tests {
    use super::*;
    use extenddb_core::types::CancellationReason;

    // The Transient arm is pinned by this unit test only. No drop was shown to
    // produce it (stress and the direct test pass without it).
    #[test]
    fn only_failures_that_a_drop_can_cause_are_checked() {
        assert!(may_be_dropped(&StorageError::Internal(String::new())));
        assert!(may_be_dropped(&StorageError::Transient(String::new())));
        assert!(may_be_dropped(&StorageError::IndexNotFound(String::new())));
        assert!(may_be_dropped(&StorageError::TransactionCanceled(vec![
            CancellationReason::validation_error("Database error".to_owned())
        ])));
        assert!(!may_be_dropped(&StorageError::TransactionCanceled(vec![
            CancellationReason::none()
        ])));
        assert!(!may_be_dropped(&StorageError::ConditionFailed(None)));
        assert!(!may_be_dropped(&StorageError::Validation(String::new())));
        assert!(!may_be_dropped(&StorageError::TableNotFound(String::new())));
    }
}

/// Run `query` with `values` as a statement of `kind`, at the level the
/// consistency policy gives that kind ([`crate::cassandra_util::params`]).
async fn run(
    session: &CassandraSession,
    query: &str,
    kind: Stmt,
    values: cdrs_tokio::query::QueryValues,
) -> Result<cdrs_tokio::frame::Envelope, StorageError> {
    use crate::cassandra_util::FromDbError as _;

    session
        .run(kind, query, values)
        .await
        .map_err(|e| StorageError::from_driver(format!("Query failed: {e}"), kind, &e))
}

/// Execute a statement of `kind` with `(pk, sk)` bound parameters.
pub(crate) async fn query_with_pk_sk(
    session: &CassandraSession,
    query: &str,
    kind: Stmt,
    pk: &str,
    sk: &SortKeyValue,
) -> Result<cdrs_tokio::frame::Envelope, StorageError> {
    run(
        session,
        query,
        kind,
        cdrs_tokio::query_values!(pk, sk_to_value(sk)),
    )
    .await
}

/// Execute an LWT with `(pk, sk, txn_id_bytes)` bound parameters.
///
/// Used for: rollback DELETE, commit DELETE.
pub(crate) async fn query_with_pk_sk_txnid(
    session: &CassandraSession,
    query: &str,
    pk: &str,
    sk: &SortKeyValue,
    txn_id: cdrs_tokio::types::value::Bytes,
) -> Result<cdrs_tokio::frame::Envelope, StorageError> {
    run(
        session,
        query,
        Stmt::Lwt,
        cdrs_tokio::query_values!(pk, sk_to_value(sk), txn_id),
    )
    .await
}

/// Execute an LWT with `(pk, sk, item_text, txn_id_bytes, txn_timestamp)`
/// bound parameters.
///
/// Used for: prepare INSERT new item.
pub(crate) async fn query_with_pk_sk_item_txnid_ts(
    session: &CassandraSession,
    query: &str,
    pk: &str,
    sk: &SortKeyValue,
    item_text: &str,
    txn_id: cdrs_tokio::types::value::Bytes,
    txn_timestamp: i64,
) -> Result<cdrs_tokio::frame::Envelope, StorageError> {
    run(
        session,
        query,
        Stmt::Lwt,
        cdrs_tokio::query_values!(pk, sk_to_value(sk), item_text, txn_id, txn_timestamp),
    )
    .await
}

/// Execute a SELECT query by primary key (pk only, or pk + sort key).
///
/// Builds the appropriate query based on whether a sort key is present,
/// executes it at `LOCAL_QUORUM`, and returns the first row if any.
pub(crate) async fn select_by_pk(
    session: &CassandraSession,
    keyspace: &str,
    table: &str,
    columns: &str,
    pk: &str,
    sk: Option<&SortKeyValue>,
    sk_col: Option<&str>,
) -> Result<Option<cdrs_tokio::types::rows::Row>, StorageError> {
    select_by_pk_at(
        session,
        keyspace,
        table,
        columns,
        pk,
        sk,
        sk_col,
        Stmt::Read,
    )
    .await
}

/// [`select_by_pk`] as a read of `kind`: [`Stmt::Read`] (`LOCAL_QUORUM`) or
/// [`Stmt::SerialRead`] (`LOCAL_SERIAL`). A read at `LOCAL_SERIAL` sees every
/// LWT that has committed, and completes one still in progress, before it
/// answers.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn select_by_pk_at(
    session: &CassandraSession,
    keyspace: &str,
    table: &str,
    columns: &str,
    pk: &str,
    sk: Option<&SortKeyValue>,
    sk_col: Option<&str>,
    kind: Stmt,
) -> Result<Option<cdrs_tokio::types::rows::Row>, StorageError> {
    let (query, values) = if let (Some(sk), Some(sk_col)) = (sk, sk_col) {
        (
            format!("SELECT {columns} FROM {keyspace}.{table} WHERE pk = ? AND {sk_col} = ?"),
            cdrs_tokio::query_values!(pk, sk_to_value(sk)),
        )
    } else {
        (
            format!("SELECT {columns} FROM {keyspace}.{table} WHERE pk = ?"),
            cdrs_tokio::query_values!(pk),
        )
    };
    let result = run(session, &query, kind, values).await?;

    let rows = result
        .response_body()
        .map_err(|e| StorageError::Internal(e.to_string()))?
        .into_rows()
        .unwrap_or_default();

    Ok(rows.into_iter().next())
}

#[cfg(test)]
mod decimal_tests {
    use super::bigdecimal_to_cql_decimal;

    /// Each row: the DynamoDB number text, the unscaled value the Cassandra
    /// `decimal` must carry (its sign included) and the scale. The rows cover
    /// the sign, zero, the 38 significant digits DynamoDB allows and both ends
    /// of its exponent range (1E-130 to 9.9999999999999999999999999999999999999E+125).
    const CASES: &[(&str, &str, i32)] = &[
        ("0", "0", 0),
        ("1", "1", 0),
        ("-1", "-1", 0),
        ("-42.5", "-425", 1),
        ("123.456", "123456", 3),
        ("-0.0000000001", "-1", 10),
        (
            "99999999999999999999999999999999999999",
            "99999999999999999999999999999999999999",
            0,
        ),
        (
            "-99999999999999999999999999999999999999",
            "-99999999999999999999999999999999999999",
            0,
        ),
        ("1E-130", "1", 130),
        ("-1E-130", "-1", 130),
        (
            "9.9999999999999999999999999999999999999E+125",
            "99999999999999999999999999999999999999",
            -88,
        ),
        (
            "-9.9999999999999999999999999999999999999E+125",
            "-99999999999999999999999999999999999999",
            -88,
        ),
        // -128 and -32768 have the top bit set in their first byte, so an
        // unsigned read of the bytes would give 128 and 32768. 128 needs a
        // leading zero byte.
        ("-128", "-128", 0),
        ("128", "128", 0),
        ("-32768", "-32768", 0),
    ];

    #[test]
    fn bigdecimal_to_cql_decimal_keeps_sign_digits_and_scale() {
        for (text, unscaled, scale) in CASES {
            let n: bigdecimal::BigDecimal = text.parse().expect(text);
            let d = bigdecimal_to_cql_decimal(&n);
            assert_eq!(
                d.unscaled.to_string(),
                *unscaled,
                "unscaled value of {text}"
            );
            assert_eq!(d.scale, *scale, "scale of {text}");
            // The wire bytes are the two's-complement form of the unscaled
            // value, which bigdecimal and the driver must agree on.
            let (u, _) = n.as_bigint_and_exponent();
            assert_eq!(
                d.unscaled.to_signed_bytes_be(),
                u.to_signed_bytes_be(),
                "bytes of {text}"
            );
        }
    }
}
