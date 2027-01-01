// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use serde::{Deserialize, Serialize};

/// The default `max_item_size_bytes` (400 KB as `DynamoDB` sizes items), the
/// largest item the backup format's line cap is sized for: the backup job
/// measures the data file line of an item over this size and of no item
/// within it.
pub const DEFAULT_MAX_ITEM_SIZE_BYTES: usize = 409_600;

/// All configurable limits with DynamoDB-compatible defaults.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsConfig {
    #[serde(default = "default_max_item_size")]
    pub max_item_size_bytes: usize,
    #[serde(default = "default_max_pk_size")]
    pub max_partition_key_size_bytes: usize,
    #[serde(default = "default_max_sk_size")]
    pub max_sort_key_size_bytes: usize,
    #[serde(default = "default_max_tables")]
    pub max_tables_per_account: usize,
    #[serde(default = "default_max_gsis")]
    pub max_gsis_per_table: usize,
    #[serde(default = "default_max_lsis")]
    pub max_lsis_per_table: usize,
    #[serde(default = "default_list_tables_max")]
    pub list_tables_max_per_page: i32,
    #[serde(default = "default_max_table_name_len")]
    pub max_table_name_length: usize,
    #[serde(default = "default_min_table_name_len")]
    pub min_table_name_length: usize,
    #[serde(default = "default_per_table_max_rcu")]
    pub per_table_max_rcu: u64,
    #[serde(default = "default_per_table_max_wcu")]
    pub per_table_max_wcu: u64,
    #[serde(default = "default_per_account_max_rcu")]
    pub per_account_max_rcu: u64,
    #[serde(default = "default_per_account_max_wcu")]
    pub per_account_max_wcu: u64,
    /// Preview extension: allow multi-part (composite) keys on base tables.
    /// When `false` (default), base tables follow standard `DynamoDB` rules
    /// (1 HASH + optional 1 RANGE). GSIs always allow multi-part keys.
    #[serde(default)]
    pub allow_multipart_table_keys: bool,
    /// REQ-LIM-004: Maximum attribute name size in bytes.
    #[serde(default = "default_max_attribute_name_bytes")]
    pub max_attribute_name_bytes: usize,
    /// Maximum number of tokens in a single expression (condition, update, projection, key-condition).
    #[serde(default = "default_max_expression_tokens")]
    pub max_expression_tokens: usize,
    /// Maximum size in bytes of a single expression string, measured on the
    /// raw text before `#name` / `:value` substitution (DynamoDB: 4096).
    #[serde(default = "default_max_expression_length_bytes")]
    pub max_expression_length_bytes: usize,
    /// Maximum size in bytes of a request's `ExpressionAttributeValues`, each
    /// placeholder counted with its value as an item counts an attribute
    /// (`DynamoDB`: 2 MiB).
    #[serde(default = "default_max_expression_values_bytes")]
    pub max_expression_values_bytes: usize,
    /// Maximum size in bytes of a condition or filter: its text plus, for each
    /// `#name` and `:value` it holds, the name or the value it stands for
    /// (`DynamoDB`: 1 MiB).
    #[serde(default = "default_max_resolved_expression_bytes")]
    pub max_resolved_expression_bytes: usize,
    /// Maximum nesting depth in condition and update expressions: parentheses,
    /// NOT and a function call read as an operand in a condition, parentheses
    /// and function calls in an update.
    #[serde(default = "default_max_expression_depth")]
    pub max_expression_depth: usize,
    /// Maximum operators in a condition, filter or key condition expression
    /// (DynamoDB: 300). Each comparison, `AND`, `OR`, `NOT`, `BETWEEN`, `IN`
    /// and function call counts one.
    #[serde(default = "default_max_expression_operators")]
    pub max_expression_operators: usize,
    /// Maximum policy document size in bytes (before JSON parsing).
    #[serde(default = "default_max_policy_document_bytes")]
    pub max_policy_document_bytes: usize,
    /// Maximum import file size in bytes.
    #[serde(default = "default_max_import_file_bytes")]
    pub max_import_file_bytes: u64,
    /// Maximum number of items in an import.
    #[serde(default = "default_max_import_item_count")]
    pub max_import_item_count: u64,
    /// Maximum export item count.
    #[serde(default = "default_max_export_item_count")]
    pub max_export_item_count: u64,
    /// Reject bare reserved keywords in expressions (DynamoDB-compatible default: true).
    #[serde(default = "default_enforce_reserved_keywords")]
    pub enforce_reserved_keywords: bool,
    /// Whether a condition takes a condition function other than `size` as
    /// an operand of a comparison, BETWEEN or IN, as the BOOL its condition
    /// gives. Set only for the requests a `PartiQL` statement is translated
    /// into. It is not read from the configuration.
    #[serde(skip)]
    pub condition_function_operands: bool,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_item_size_bytes: default_max_item_size(),
            max_partition_key_size_bytes: default_max_pk_size(),
            max_sort_key_size_bytes: default_max_sk_size(),
            max_tables_per_account: default_max_tables(),
            max_gsis_per_table: default_max_gsis(),
            max_lsis_per_table: default_max_lsis(),
            list_tables_max_per_page: default_list_tables_max(),
            max_table_name_length: default_max_table_name_len(),
            min_table_name_length: default_min_table_name_len(),
            per_table_max_rcu: default_per_table_max_rcu(),
            per_table_max_wcu: default_per_table_max_wcu(),
            per_account_max_rcu: default_per_account_max_rcu(),
            per_account_max_wcu: default_per_account_max_wcu(),
            allow_multipart_table_keys: false,
            max_attribute_name_bytes: default_max_attribute_name_bytes(),
            max_expression_tokens: default_max_expression_tokens(),
            max_expression_length_bytes: default_max_expression_length_bytes(),
            max_expression_values_bytes: default_max_expression_values_bytes(),
            max_resolved_expression_bytes: default_max_resolved_expression_bytes(),
            max_expression_depth: default_max_expression_depth(),
            max_expression_operators: default_max_expression_operators(),
            max_policy_document_bytes: default_max_policy_document_bytes(),
            max_import_file_bytes: default_max_import_file_bytes(),
            max_import_item_count: default_max_import_item_count(),
            max_export_item_count: default_max_export_item_count(),
            enforce_reserved_keywords: default_enforce_reserved_keywords(),
            condition_function_operands: false,
        }
    }
}

fn default_max_item_size() -> usize {
    DEFAULT_MAX_ITEM_SIZE_BYTES
}
fn default_max_pk_size() -> usize {
    2048
}
fn default_max_sk_size() -> usize {
    1024
}
fn default_max_tables() -> usize {
    2500
}
fn default_max_gsis() -> usize {
    20
}
fn default_max_lsis() -> usize {
    5
}
fn default_list_tables_max() -> i32 {
    100
}
fn default_max_table_name_len() -> usize {
    255
}
fn default_min_table_name_len() -> usize {
    3
}
fn default_per_table_max_rcu() -> u64 {
    40_000
}
fn default_per_table_max_wcu() -> u64 {
    40_000
}
fn default_per_account_max_rcu() -> u64 {
    80_000
}
fn default_per_account_max_wcu() -> u64 {
    80_000
}
fn default_max_attribute_name_bytes() -> usize {
    65_535
}
fn default_max_expression_tokens() -> usize {
    4096
}
fn default_max_expression_length_bytes() -> usize {
    4096
}
fn default_max_expression_values_bytes() -> usize {
    2 * 1024 * 1024
}
fn default_max_resolved_expression_bytes() -> usize {
    1024 * 1024
}
fn default_max_expression_depth() -> usize {
    150
}
fn default_max_expression_operators() -> usize {
    crate::expression::MAX_EXPRESSION_OPERATORS
}

/// The default `max_policy_document_bytes`: the AWS IAM limit of 6,144 bytes
/// for an inline policy.
pub const DEFAULT_MAX_POLICY_DOCUMENT_BYTES: usize = 6_144;

fn default_max_policy_document_bytes() -> usize {
    DEFAULT_MAX_POLICY_DOCUMENT_BYTES
}
fn default_max_import_file_bytes() -> u64 {
    // 10 GB default.
    10_737_418_240
}
fn default_max_import_item_count() -> u64 {
    10_000_000
}
fn default_max_export_item_count() -> u64 {
    10_000_000
}
fn default_enforce_reserved_keywords() -> bool {
    true
}

/// The page size a request's `Limit` asks for: `limit` as a `usize`, at least
/// 1, and `usize::MAX` for a limit too large for `usize`.
///
/// On `wasm32`, where `usize` is 32 bits, a limit above `u32::MAX` does not
/// convert. Saturating keeps it larger than any list that target can hold, so
/// the page holds the whole list, as a 64-bit target's page does for such a
/// limit.
// Not part of this crate's API: extenddb-storage calls it.
#[doc(hidden)]
#[must_use]
pub fn page_size(limit: i64) -> usize {
    if limit < 1 {
        1
    } else {
        usize::try_from(limit).unwrap_or(usize::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::page_size;

    /// Runs as a native `#[test]` and, on `wasm32`, where `usize` is 32 bits,
    /// as a `wasm_bindgen_test` under Node.
    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn page_size_is_at_least_one_and_never_below_the_limit_it_can_hold() {
        for limit in [i64::MIN, -1, 0, 1] {
            assert_eq!(page_size(limit), 1, "Limit {limit}");
        }
        assert_eq!(page_size(100), 100);
        let u32_max = usize::try_from(u32::MAX).expect("usize holds u32::MAX on every target");
        assert_eq!(page_size(i64::from(u32::MAX)), u32_max);
        // A 64-bit `usize` holds each of these exactly; a 32-bit one holds
        // none of them, and the page is then as large as a page can be.
        for limit in [4_294_967_296, 4_294_967_297, i64::MAX] {
            let size = page_size(limit);
            assert!(size >= u32_max, "Limit {limit} gave a page of {size}");
            assert!(
                size == usize::MAX || i64::try_from(size) == Ok(limit),
                "Limit {limit} gave a page of {size}"
            );
        }
    }
}
