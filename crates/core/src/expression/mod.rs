// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Expression tokenizer, parser, and evaluator for Virtual `DynamoDB`.
//!
//! Supports `ConditionExpression`, `UpdateExpression`, and expression attribute
//! name/value resolution. This module is pure synchronous Rust — no async, no I/O.
//!
//! Architecture: `input string → tokenizer → tokens → parser → AST → evaluator → result`

mod ast;
mod deep_nest;
#[cfg(test)]
mod depth_tests;
mod evaluator;
mod key_condition;
mod key_condition_resolve;
mod key_paths;
mod kind;
mod operator_count;
mod parser;
mod parser_common;
mod path_length;
mod projection;
mod redundant_parens;
mod reserved_words;
mod resolver;
mod search_condition;
#[cfg(feature = "search-inequality-filters")]
pub mod search_filter;
pub mod search_params;
mod semantics;
mod syntax_error;
#[cfg(test)]
pub(crate) mod test_timeout;
mod tokenizer;
mod update_evaluator;
mod update_parser;
#[cfg(test)]
mod value_item_size_tests;

pub use ast::{ArithOp, CompareOp, Expr, PathElement, UpdateAction, removes_only};
pub use deep_nest::{condition_past_depth, update_past_depth};
pub(crate) use evaluator::between_bounds_fault;
pub use evaluator::{compare_orderable, evaluate_condition};
pub use key_condition::{
    KeyClauseOperand, KeyCondition, SortKeyCondition, has_duplicate_key_condition,
    key_condition_clause_count, key_condition_clause_operands, parse_key_condition,
    parse_key_condition_with_maps,
};
pub use key_paths::{
    CONDITION_KEY_REFUSAL, deep_path_roots, expression_paths, refuse_operand_path_into_index_key,
    refuse_read_path_into_key, refuse_statement_path_into_key, refuse_write_path_into_key,
    update_operand_paths, update_paths,
};
pub use kind::{
    ExpressionKind, check_expression_size, check_expression_size_with,
    check_expression_value_item_sizes, check_expression_values_size,
    check_resolved_expression_size,
};
pub use operator_count::{MAX_EXPRESSION_OPERATORS, validate_operator_count};
pub use parser::{
    ConditionFault, parse_condition, parse_condition_classified, parse_condition_from,
    parse_condition_right_nested, parse_condition_with_depth_limit,
};
#[cfg(feature = "partiql")]
pub(crate) use parser_common::list_index_range_refusal;
pub use parser_common::{check_redundant_parens, list_index_out_of_range};
pub use projection::{
    Projection, ResolvedElement, parse_projection, parse_projection_from, paths_meet_message,
    paths_meeting, render_path,
};
pub use reserved_words::validate_no_reserved_words;
pub(crate) use resolver::number_value;
pub use resolver::{
    ExpressionMaps, attribute_type_code, collect_value_placeholders, resolve_element_name,
    resolve_name_ref, resolve_path, validate_begins_with_operands, validate_expression_param_usage,
    validate_ordering_operand_types, validate_unused_attributes, validate_update_paths,
};
pub use search_condition::{
    MAX_INLINE_FILTER_CONDITIONS, MAX_PARTITION_KEY_CONDITIONS, MAX_SEARCH_CONDITIONS,
    SearchCondition, search_condition_name_refs, validate_conditions_against_search_schema,
    validate_search_condition_expression,
};
pub(crate) use semantics::check_call_operands;
pub use semantics::{validate_condition_semantics, validate_update_semantics};
pub use tokenizer::{Token, tokenize, tokenize_for, tokenize_with_limit};
pub use update_evaluator::apply_update_validated;
pub use update_parser::{
    ParsedUpdate, UpdateSection, parse_translated_update, parse_update, parse_update_from,
    parse_update_sections, parse_update_sections_reserved,
};

/// The refusal of a first operand that is repeated among the other operands
/// of an operator or function, naming the operator (or function) and the
/// printed first operand. The one text for the search filters, the condition
/// and filter expressions and the `PartiQL` parser.
pub(crate) fn distinct_first_operand_text(operator: &str, first_operand: &str) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this \
         operator or function; operator: {operator}, first operand: {first_operand}"
    )
}

/// The most operands an IN list may hold, in a `PartiQL` statement and in a
/// condition, filter or key condition expression. A longer list is refused,
/// naming its count (measured 2026-11-02 for `PartiQL`, 101 and 1000 members,
/// and 2026-12-15 for the expressions, 101 and 150 operands).
pub const MAX_IN_OPERANDS: usize = 100;

/// The refusal of an IN list with `members` members, more than
/// [`MAX_IN_OPERANDS`]. The one text for the expressions, the search filters
/// and the `PartiQL` parser.
#[must_use]
pub(crate) fn too_many_in_operands(members: usize) -> String {
    format!("The IN operator is provided with too many operands; number of operands: {members}")
}
