// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `CreateTable` rule that a key uses every attribute definition.

use crate::error::{DynamoDbError, ErrorMessageKey, error_message};
use crate::map_order::{hash_set_order, presized_buckets};
use crate::types::CreateTableInput;

/// Refuse an attribute definition that no key uses. A key is a key of the
/// table or of a global or local secondary index, or a `SearchSchema`
/// element of a vector index, `HASH` or `INLINE_FILTER`. A table with no index
/// gets the `KeySchema` count text. A table with an index gets the service's
/// text, which lists the definitions and the keys used (measured in us-east-1
/// on 2026-12-17). The service lists the definitions as a set sized up front
/// for them, and the keys used as a set with 16 buckets at first, to which it
/// adds the table's keys, then the LSI keys, then the GSI keys, then the
/// `SearchSchema` elements.
pub(super) fn validate_attribute_definitions_used(
    input: &CreateTableInput,
) -> Result<(), DynamoDbError> {
    let gsis = input
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default();
    let lsis = input.local_secondary_indexes.as_deref().unwrap_or_default();
    let vectors = input.vector_indexes.as_deref().unwrap_or_default();
    let used: Vec<&str> = input
        .key_schema
        .iter()
        .chain(lsis.iter().flat_map(|l| &l.key_schema))
        .chain(gsis.iter().flat_map(|g| &g.key_schema))
        .map(|k| k.attribute_name.as_str())
        .chain(
            vectors
                .iter()
                .flat_map(|v| v.search_schema.iter().flatten())
                .map(|e| e.attribute_name.as_str()),
        )
        .collect();
    let defined = input
        .attribute_definitions
        .iter()
        .map(|d| d.attribute_name.as_str());
    let used_set: std::collections::HashSet<&str> = used.iter().copied().collect();
    if defined.clone().all(|name| used_set.contains(name)) {
        return Ok(());
    }
    if gsis.is_empty() && lsis.is_empty() && vectors.is_empty() {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::AttrDefNotInKey,
            &[&input.table_name],
        )));
    }
    Err(DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: Some AttributeDefinitions are not used. \
         AttributeDefinitions: [{}], keys used: [{}]",
        hash_set_order(defined, presized_buckets(input.attribute_definitions.len())).join(", "),
        hash_set_order(used, 16).join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use crate::map_order::{hash_set_order, presized_buckets};

    /// Each row: the definitions in request order, the keys used in the order
    /// the rule adds them, and the two lists of the service's text.
    #[test]
    fn the_lists_follow_the_order_dynamodb_gives() {
        let rows: [(&[&str], &[&str], &str, &str); 12] = [
            (
                &["pk", "tenant", "unused"],
                &["pk", "tenant"],
                "tenant, unused, pk",
                "pk, tenant",
            ),
            (&["pk", "orphan"], &["pk"], "orphan, pk", "pk"),
            (&["orphan", "pk"], &["pk"], "orphan, pk", "pk"),
            (&["a", "pk", "b"], &["pk"], "a, b, pk", "pk"),
            (&["pk", "sk", "x"], &["pk", "sk"], "sk, x, pk", "sk, pk"),
            (
                &["pk", "g", "tenant", "tier", "zz"],
                &["pk", "g", "tenant", "tier"],
                "zz, pk, tier, tenant, g",
                "tier, g, pk, tenant",
            ),
            (
                &["zeta", "pk", "alpha", "mid"],
                &["pk"],
                "zeta, mid, pk, alpha",
                "pk",
            ),
            (&["pk", "g", "extra"], &["pk", "g"], "pk, g, extra", "g, pk"),
            (
                &["pk", "sk", "l", "extra"],
                &["pk", "sk", "pk", "l"],
                "sk, pk, l, extra",
                "sk, pk, l",
            ),
            (&["pk", "spare"], &["pk"], "pk, spare", "pk"),
            (
                &["pk", "sk", "x", "spare"],
                &["pk", "sk", "x"],
                "sk, x, pk, spare",
                "sk, x, pk",
            ),
            (&["pk", "g", "spare"], &["pk", "g"], "pk, g, spare", "g, pk"),
        ];
        for (defs, keys, want_defs, want_keys) in rows {
            let got_defs =
                hash_set_order(defs.iter().copied(), presized_buckets(defs.len())).join(", ");
            let got_keys = hash_set_order(keys.iter().copied(), 16).join(", ");
            assert_eq!(
                (got_defs.as_str(), got_keys.as_str()),
                (want_defs, want_keys),
                "{defs:?}"
            );
        }
    }

    /// A table with no index keeps the `KeySchema` count text.
    #[test]
    fn a_table_with_no_index_keeps_the_key_schema_count_text() {
        let input: crate::types::CreateTableInput = serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "extra", "AttributeType": "S"},
            ],
        }))
        .expect("the body reads");
        let err = super::validate_attribute_definitions_used(&input).expect_err("extra is unused");
        assert_eq!(
            err.to_string(),
            crate::error::error_message(crate::error::ErrorMessageKey::AttrDefNotInKey, &["t"])
        );
    }
}
