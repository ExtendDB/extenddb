// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! PartiQL grammar, AST and query planning.
//!
//! This module is compiled only with the `partiql` feature. It is a pure
//! front end: it turns a statement string into an [`ast::Statement`] and then
//! (in [`plan`]) into a plan expressed in terms of the operations the engine
//! already has. It introduces no storage concept and nothing else in `core`
//! depends on it, so the feature can be removed by deleting this directory.
//!
//! Every grammar rule and every error string is justified by behaviour measured
//! against the live service, cited where it is implemented.

pub mod ast;
mod from_path;
pub mod lexer;
pub mod number;
pub mod operand_types;
pub mod params;
pub mod parser;
pub mod plan;
pub mod values;

pub use ast::Statement;
pub use from_path::table_name_refusal;
pub use parser::{ParseError, parse, statement_length_refusal};

/// The prefix the service puts on a PartiQL parse failure. The full
/// `ValidationException` message is this prefix followed by a specific reason.
pub const PARSE_ERROR_PREFIX: &str = "Statement wasn't well formed, can't be processed: ";

/// Build the service's parse-error message from a reason.
#[must_use]
pub fn parse_error(reason: &str) -> String {
    format!("{PARSE_ERROR_PREFIX}{reason}")
}

/// A refusal of the expression checks as a statement words it. The
/// `attribute_type` refusal of a statement lists the valid types in another
/// order than a condition or filter expression (measured 2026-12-24 in
/// SELECT, UPDATE and DELETE, in each request kind; #1040). Only the trailing
/// list changes: the type name the caller sent is echoed as sent.
#[must_use]
pub fn statement_refusal(message: &str) -> String {
    match message.strip_suffix("valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}") {
        Some(head) => format!("{head}valid types: {{N,BS,L,B,NULL,M,S,SS,NS,BOOL}}"),
        None => message.to_owned(),
    }
}
