// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The statements a claimed or held delete runs against its base row.

use cdrs_tokio::query::QueryValues;

/// The base row a claimed delete removes, by its table and key.
pub(in crate::data) struct ClaimedRow<'a> {
    pub(in crate::data) keyspace: &'a str,
    pub(in crate::data) table: &'a str,
    pub(in crate::data) pk_text: &'a str,
    /// The sort key value and its column, on a table with a sort key.
    pub(in crate::data) sk: Option<(&'a extenddb_storage::util::SortKeyValue, &'static str)>,
}

impl ClaimedRow<'_> {
    /// The row's key in a `WHERE` clause, its values appended to `values`.
    pub(in crate::data) fn key(&self, values: &mut Vec<cdrs_tokio::types::value::Value>) -> String {
        values.push(cdrs_tokio::types::value::Value::from(self.pk_text));
        match self.sk {
            Some((sk, sk_col)) => {
                values.push(crate::data::index::sk_to_value(sk));
                format!("pk = ? AND {sk_col} = ?")
            }
            None => "pk = ?".to_owned(),
        }
    }

    /// `DELETE <columns> FROM` the row, every column when `columns` is empty.
    pub(in crate::data) fn delete(&self, columns: &str) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let mut values = Vec::new();
        let key = self.key(&mut values);
        let cql = format!("DELETE {columns}FROM {keyspace}.{table} WHERE {key}");
        (cql, QueryValues::SimpleValues(values))
    }

    /// The row's delete, the owner with it.
    pub(in crate::data) fn delete_row(&self) -> (String, QueryValues) {
        self.delete("")
    }

    /// The row's delete at `stamp`, which keeps the cells written after it.
    pub(in crate::data) fn delete_row_at(&self, stamp: i64) -> (String, QueryValues) {
        self.delete_at("", stamp)
    }

    /// `DELETE <columns> FROM` the row `USING TIMESTAMP stamp`, every column
    /// when `columns` is empty.
    pub(in crate::data) fn delete_at(&self, columns: &str, stamp: i64) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let mut values = Vec::new();
        let key = self.key(&mut values);
        let cql =
            format!("DELETE {columns}FROM {keyspace}.{table} USING TIMESTAMP {stamp} WHERE {key}");
        (cql, QueryValues::SimpleValues(values))
    }

    /// The item's image and version, with the owner kept.
    pub(in crate::data) fn delete_image(&self) -> (String, QueryValues) {
        self.delete("item_data, version ")
    }

    /// The lightweight transaction that makes `owner` the row's owner if the
    /// row is at `version` and has none, for as long as a TTL claim lasts.
    pub(in crate::data) fn hold(
        &self,
        version: Option<i64>,
        owner: uuid::Uuid,
    ) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let seconds = crate::data::write_batches::fault::hold_seconds(
            keyspace,
            crate::data::delete_item::TTL_REQUEST_CLAIM_SECONDS,
        );
        let mut values = vec![
            cdrs_tokio::types::value::Value::from(cdrs_tokio::types::value::Bytes::new(
                owner.as_bytes().to_vec(),
            )),
            cdrs_tokio::types::value::Value::from(chrono::Utc::now().timestamp_millis()),
        ];
        let key = self.key(&mut values);
        values.push(crate::data::version::fence_value(version));
        let cql = format!(
            "UPDATE {keyspace}.{table} USING TTL {seconds} \
             SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
             WHERE {key} IF version = ? AND prepared_txn_id = null"
        );
        (cql, QueryValues::SimpleValues(values))
    }
}

#[cfg(test)]
#[path = "claimed_row_tests.rs"]
mod tests;
