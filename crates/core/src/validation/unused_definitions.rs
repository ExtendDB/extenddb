// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `CreateTable` rule that a key uses every attribute definition.

use crate::error::{DynamoDbError, ErrorMessageKey, error_message};
use crate::types::CreateTableInput;

/// Refuse an attribute definition that no key uses. A key is a key of the
/// table or of a global or local secondary index, or a `SearchSchema`
/// element of a vector index, `HASH` or `INLINE_FILTER`. A table with no index
/// gets the `KeySchema` count text. A table with an index gets the service's
/// text, which lists the definitions and the keys used (measured in us-east-1
/// on 2026-12-17).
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
        .chain(gsis.iter().flat_map(|g| &g.key_schema))
        .chain(lsis.iter().flat_map(|l| &l.key_schema))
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
    if defined.clone().all(|name| used.contains(&name)) {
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
        java_hash_set_order(defined, input.attribute_definitions.len()).join(", "),
        java_hash_set_order(used, 16).join(", ")
    )))
}

/// `names` in the order a `java.util.HashSet<String>` made with
/// `initial_capacity` lists them after it adds them in turn. The service
/// lists the definitions of the text above as a set sized to their count, and
/// the keys used as a set of the default size, 16 (measured on 2026-12-17).
///
/// shortcut: Java also resizes, or makes a tree of, a bucket of 9 names, and
/// this order does not follow that. It needs 9 names that share the low bits
/// of their hash.
fn java_hash_set_order<'a>(
    names: impl IntoIterator<Item = &'a str>,
    initial_capacity: usize,
) -> Vec<&'a str> {
    let mut set: Vec<&str> = Vec::new();
    for name in names {
        if !set.contains(&name) {
            set.push(name);
        }
    }
    // The table has a power of two buckets, and doubles when the set holds
    // more than three quarters of that.
    let mut buckets = initial_capacity.max(1).next_power_of_two();
    while set.len() > buckets * 3 / 4 {
        buckets *= 2;
    }
    // `String.hashCode`, spread as `HashMap.hash` spreads it. The stable sort
    // keeps the order in which the names of one bucket were added.
    set.sort_by_key(|name| {
        let hash = name.encode_utf16().fold(0u32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(u32::from(unit))
        });
        (hash ^ (hash >> 16)) as usize & (buckets - 1)
    });
    set
}

#[cfg(test)]
mod tests {
    use super::java_hash_set_order;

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
            let got_defs = java_hash_set_order(defs.iter().copied(), defs.len()).join(", ");
            let got_keys = java_hash_set_order(keys.iter().copied(), 16).join(", ");
            assert_eq!(
                (got_defs.as_str(), got_keys.as_str()),
                (want_defs, want_keys),
                "{defs:?}"
            );
        }
    }
}
