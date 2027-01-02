// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The clause count of a key condition, and a clause on an attribute outside
//! a key schema of one HASH and at most one RANGE attribute.
//!
//! On such a schema the service refuses more clauses than key attributes with
//! a count message after the table and index lookup. It checks each clause
//! first: a reversed `BETWEEN` bound, or two clauses on one attribute, answers
//! its own message ahead of the count. It refuses a clause on a non-key
//! attribute with the missed-element message naming the RANGE attribute
//! (`tests/python/test_query_non_key_clause.py` lists the measured rows). A
//! storage backend that received such a condition would apply the clause to
//! the sort key column.

use std::collections::HashMap;

use super::no_hash_equality::attr_of;
use super::{KeyCondition, PathElement, parse_clauses};
use crate::error::{DynamoDbError, missed_range_element};
use crate::expression::tokenizer::Token;
use crate::types::{KeySchemaElement, KeyType, is_multipart_key_schema};

/// The number of AND-ed clauses in a key condition token stream, 0 when the
/// clauses do not parse. The engine reads it for a condition whose shape the
/// parser refused, which has three clauses or more.
#[must_use]
pub fn key_condition_clause_count(tokens: &[Token]) -> usize {
    parse_clauses(tokens, "", None).map_or(0, |clauses| clauses.len())
}

impl KeyCondition {
    /// The number of clauses the condition holds, `BETWEEN` counting once.
    /// Valid before `resolve_multipart` moves clauses between fields.
    #[must_use]
    pub fn clause_count(&self) -> usize {
        let sort_key = usize::from(self.sk_condition.is_some());
        if self.pk_path.is_empty() {
            // No equality clause: the second clause, if any, is kept as its
            // operands in `extra_sk_conditions` (see `without_equality`).
            return sort_key + usize::from(!self.extra_sk_conditions.is_empty());
        }
        1 + self.extra_pk_conditions.len() + self.extra_sk_conditions.len() + sort_key
    }

    /// Refuse a sort key clause that names an attribute other than the RANGE
    /// attribute of a one-HASH schema, with the missed-element message for
    /// the RANGE attribute. Call it after `resolve_key_schema` and after the
    /// clause count check, so the clause on a non-key attribute is the only
    /// way the RANGE attribute can lack a clause.
    ///
    /// # Errors
    ///
    /// Returns `ValidationException` for such a clause.
    pub fn refuse_non_key_clause(
        &self,
        key_schema: &[KeySchemaElement],
        names: &HashMap<String, String>,
    ) -> Result<(), DynamoDbError> {
        if is_multipart_key_schema(key_schema) {
            return Ok(());
        }
        let Some(sk) = &self.sk_condition else {
            return Ok(());
        };
        let range = key_schema.iter().find(|ks| ks.key_type == KeyType::Range);
        let names_range = |path: &[PathElement]| {
            range.is_some_and(|r| attr_of(path, names) == Some(r.attribute_name.as_str()))
        };
        if names_range(sk.path()) {
            return Ok(());
        }
        Err(DynamoDbError::ValidationException(missed_range_element(
            key_schema,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::expression::{parse_key_condition, tokenize};
    use crate::types::KeyType::{Hash, Range};

    fn schema(attrs: &[(&str, KeyType)]) -> Vec<KeySchemaElement> {
        attrs
            .iter()
            .map(|(name, key_type)| KeySchemaElement {
                attribute_name: (*name).to_owned(),
                key_type: *key_type,
            })
            .collect()
    }

    fn resolved(expr: &str, key_schema: &[KeySchemaElement]) -> KeyCondition {
        let mut kc = parse_key_condition(&tokenize(expr).unwrap()).unwrap();
        kc.resolve_key_schema(key_schema, &HashMap::new()).unwrap();
        kc
    }

    #[test]
    fn clauses_are_counted_in_every_shape() {
        for (expr, count) in [
            ("pk = :a", 1),
            ("pk = :a AND sk > :b", 2),
            ("pk = :a AND sk BETWEEN :b AND :c", 2),
            ("pk > :a", 1),
            ("pk > :a AND sk BETWEEN :b AND :c", 2),
            ("pk = :a AND sk = :b AND zz = :c", 3),
            ("pk = :a AND sk > :b AND yy = :c AND zz = :d", 4),
            // Measured 2027-01-02: the count of three conditions, in a group
            // and in a group inside a group.
            ("pk = :a AND (sk = :b AND zz = :c)", 3),
            ("pk = :a AND (sk = :b AND (zz = :c))", 3),
        ] {
            let kc = parse_key_condition(&tokenize(expr).unwrap()).unwrap();
            assert_eq!(kc.clause_count(), count, "{expr}");
        }
    }

    #[test]
    fn a_tokens_clause_count_is_zero_when_they_do_not_parse() {
        assert_eq!(
            key_condition_clause_count(&tokenize("pk = :a AND zz > :b AND y > :c").unwrap()),
            3
        );
        assert_eq!(
            key_condition_clause_count(&tokenize("pk = = :a").unwrap()),
            0
        );
    }

    #[test]
    fn a_sort_key_clause_off_the_range_attribute_names_the_range_attribute() {
        let table = schema(&[("pk", Hash), ("sk", Range)]);
        for expr in [
            "pk = :a AND zz = :b",
            "zz = :b AND pk = :a",
            "pk = :a AND zz > :b",
        ] {
            let err = resolved(expr, &table)
                .refuse_non_key_clause(&table, &HashMap::new())
                .unwrap_err();
            assert!(
                matches!(&err, DynamoDbError::ValidationException(m)
                    if m == "Query condition missed key schema element: sk"),
                "{expr}: {err:?}"
            );
        }
        for expr in [
            "pk = :a",
            "pk = :a AND sk = :b",
            "pk = :a AND sk BETWEEN :b AND :c",
        ] {
            resolved(expr, &table)
                .refuse_non_key_clause(&table, &HashMap::new())
                .unwrap_or_else(|e| panic!("{expr}: {e:?}"));
        }
    }
}
