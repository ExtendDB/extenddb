// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The list indexes Amazon DynamoDB refuses in the paths of each expression
//! (measured in us-east-1 on 2026-11-13, 2026-11-14, 2026-11-17 and
//! 2026-12-13).

use std::collections::HashMap;

use super::list_index_out_of_range;
use crate::error::DynamoDbError;
use crate::expression::key_condition::parse_key_condition;
use crate::expression::parser::{parse_condition, parse_condition_from};
use crate::expression::projection::{self, parse_projection, parse_projection_from};
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::{parse_update, parse_update_from};

/// A parser whose paths `parse_path` reads. A projection is also compiled
/// with no names, as its paths are resolved.
#[derive(Debug, Clone, Copy)]
enum Grammar {
    Projection,
    Update,
    Condition,
    KeyCondition,
}

use Grammar::{Condition, KeyCondition, Projection, Update};

/// The message `grammar` refuses `text` with, or `None` when it parses.
fn refusal(grammar: Grammar, text: &str) -> Option<String> {
    let tokens = tokenize(text).expect("tokens");
    let parsed = match grammar {
        Projection => parse_projection(&tokens).and_then(|paths| {
            let maps = ExpressionMaps::new(HashMap::new(), HashMap::new());
            let index = list_index_out_of_range(&tokens);
            projection::Projection::compile(&paths, index, &maps, true).map(drop)
        }),
        Update => parse_update(&tokens).map(drop),
        Condition => parse_condition(&tokens).map(drop),
        KeyCondition => parse_key_condition(&tokens).map(drop),
    };
    match parsed {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(message)) => Some(message),
        Err(other) => panic!("{text}: {other:?}"),
    }
}

/// An index up to 2147483647 parses. A larger one is refused with the index as
/// written, the first one of the expression: as the projection's paths are
/// resolved, and in the key condition parse. The semantic pass refuses it in
/// an update or condition expression (see `semantics/tests.rs`).
#[test]
fn an_index_above_2147483647_is_refused() {
    let rows = [
        (Projection, "l[2147483647]", None),
        (Projection, "l[2147483648]", Some("2147483648")),
        (Projection, "l[4294967296]", Some("4294967296")),
        (
            Projection,
            "l[99999999999999999999]",
            Some("99999999999999999999"),
        ),
        (
            Projection,
            "a[1], l[99999999999], m[99999999999999]",
            Some("99999999999"),
        ),
        (Projection, "l[0][99999999999]", Some("99999999999")),
        (
            KeyCondition,
            "pk = :p AND l[2147483648] = :v",
            Some("2147483648"),
        ),
    ];
    for (grammar, text, index) in rows {
        let kind = match grammar {
            Projection => "ProjectionExpression",
            _ => "expression",
        };
        let expected = index.map(|index| {
            format!(
                "Invalid {kind}: List index is not within the allowable range; index: [{index}]"
            )
        });
        assert_eq!(refusal(grammar, text), expected, "{grammar:?} {text}");
    }
}

/// The message `grammar` refuses `text` with when it reads the source, as the
/// engine reads it. A key condition is read with the condition grammar first.
fn sourced_refusal(grammar: Grammar, text: &str) -> Option<String> {
    let tokens = tokenize(text).expect("tokens");
    let parsed = match grammar {
        Projection => parse_projection_from(&tokens, text).map(drop),
        Update => parse_update_from(&tokens, text, 150).map(drop),
        Condition | KeyCondition => parse_condition_from(&tokens, text, 150).map(drop),
    };
    match parsed {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(message)) => Some(message),
        Err(other) => panic!("{text}: {other:?}"),
    }
}

/// An index of two or more digits that starts with `0` is a syntax error, ahead
/// of an index out of range anywhere in the expression. The tokenizer reads `0`
/// as a number of its own, and the window keeps the source's spaces (measured
/// 2026-12-24: `a[ 01 ] = :v` answers near "01 ]").
#[test]
fn an_index_with_a_leading_zero_is_a_syntax_error() {
    let rows = [
        (Projection, "l[01]", "1", "01]"),
        (Projection, "l[0000000001]", "0", "000"),
        (Projection, "l[00]", "0", "00]"),
        (Projection, "l[012]", "12", "012]"),
        (Projection, "l[01].x", "1", "01]"),
        (Projection, "l[02147483648]", "2147483648", "02147483648]"),
        (Projection, "l[99999999999], l[01]", "1", "01]"),
        (Projection, "l[01], l[99999999999]", "1", "01]"),
        (Update, "SET l[01] = :v", "1", "01]"),
        (Update, "SET x = l[00]", "0", "00]"),
        (Update, "REMOVE l[00]", "0", "00]"),
        (Update, "ADD l[01] :n", "1", "01]"),
        (Update, "DELETE l[01] :s", "1", "01]"),
        (
            Update,
            "SET l[99999999999999999999] = :v, m[01] = :v",
            "1",
            "01]",
        ),
        (Condition, "l[00] = :v", "0", "00]"),
        (Condition, "attribute_exists(l[01])", "1", "01]"),
        (KeyCondition, "pk = :p AND l[01] = :v", "1", "01]"),
        (Condition, "a[ 01 ] = :v", "1", "01 ]"),
    ];
    for (grammar, text, token, near) in rows {
        let kind = match grammar {
            Projection => "ProjectionExpression",
            Update => "UpdateExpression",
            Condition | KeyCondition => "ConditionExpression",
        };
        let expected =
            format!("Invalid {kind}: Syntax error; token: \"{token}\", near: \"{near}\"");
        assert_eq!(
            sourced_refusal(grammar, text),
            Some(expected),
            "{grammar:?} {text}"
        );
    }
}
