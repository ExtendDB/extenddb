// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `KeyConditionExpression` parser.
//!
//! Parses a `KeyConditionExpression` into a partition key equality condition
//! and an optional sort key condition. The grammar is a restricted subset of
//! `ConditionExpression`:
//!
//! - Partition key: `pk = :val` (equality only, required)
//! - Sort key (optional): `sk op :val`, `:val op sk`, `sk BETWEEN :lo AND :hi`,
//!   `begins_with(sk, :prefix)`
//! - Only AND is allowed to combine PK and SK conditions, inside parentheses
//!   or outside them
//! - No OR, NOT, nested conditions, or other functions

use super::ast::{CompareOp, Expr, PathElement};
use super::kind::ExpressionKind;
use super::parser_common;
use super::resolver::{ExpressionMaps, check_begins_with_operand};
use super::semantics::validate_condition_semantics;
use super::syntax_error::{is_operator_or_keyword, syntax_error};
use super::tokenizer::Token;
use crate::error::DynamoDbError;

mod clause_count;
mod no_hash_equality;

pub use clause_count::key_condition_clause_count;

/// Parsed key condition: partition key value expression(s) and optional sort key condition.
///
/// For standard (single-attribute) keys, `pk_path`/`pk_value` hold the single PK condition
/// and `extra_pk_conditions` is empty.
///
/// For multi-part keys, `pk_path`/`pk_value` hold the first PK condition and
/// `extra_pk_conditions` holds additional PK equality conditions.
#[derive(Debug, Clone)]
pub struct KeyCondition {
    /// First partition key attribute path (resolved name). Empty when the
    /// expression held one or two clauses and none is an equality; they are
    /// then `sk_condition` and `extra_sk_conditions`, and
    /// [`KeyCondition::refuse_without_hash_equality`] refuses them.
    pub pk_path: Vec<PathElement>,
    /// First partition key value expression (placeholder or literal).
    pub pk_value: Expr,
    /// Additional partition key equality conditions for multi-part keys.
    pub extra_pk_conditions: Vec<(Vec<PathElement>, Expr)>,
    /// Optional sort key condition (first RANGE key).
    pub sk_condition: Option<SortKeyCondition>,
    /// Additional RANGE key equality conditions for multi-RANGE key schemas.
    pub extra_sk_conditions: Vec<(Vec<PathElement>, Expr)>,
}

/// The service's message when a `KeyConditionExpression` carries more than one
/// condition on the same key attribute. Measured 2026-10-24 (us-east-1).
const ONE_CONDITION_PER_KEY_ERR: &str = "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one condition per key";

/// The service's message for a `#name` reference that
/// `ExpressionAttributeNames` does not define.
pub(super) fn undefined_name_err(reference: &str) -> DynamoDbError {
    validation_err(&format!(
        "Invalid KeyConditionExpression: An expression attribute name used in the document \
         path is not defined; attribute name: #{reference}"
    ))
}

/// Refuse the first `#name` or `:value` reference that `maps` does not define
/// and the first document path of more than 32 elements, in the order the
/// expression is written. One pass checks each path's names, then its
/// length, with the semantic walk's checks, and each `:value`.
///
/// Measured 2026-11-10 and 2026-11-11 (us-east-1): the service names the
/// first undefined reference in text order (`pk = :q AND #u = :c` with no
/// maps answers `:q`; `#u = :a AND #u = :b` answers `#u`), with or without a
/// second condition on one key attribute, and ahead of an unused name or
/// value. Measured 2026-11-12 (us-east-1): `pk = :nope AND <33 elements> =
/// :s` answers the undefined `:nope`. `<33 elements> = :s AND pk = :nope` and
/// `pk = :p AND <33 elements> = :nope` answer the length.
fn check_references(tokens: &[Token], maps: &ExpressionMaps) -> Result<(), DynamoDbError> {
    use super::semantics::{check_path_refs, check_value_defined};
    let kind = ExpressionKind::KeyCondition;
    let mut pos = 0;
    while pos < tokens.len() {
        match &tokens[pos] {
            Token::Placeholder(value) => {
                check_value_defined(value, maps, kind)?;
                pos += 1;
            }
            // A function name such as `begins_with` is not a path.
            Token::Ident(_) if tokens.get(pos + 1) == Some(&Token::LParen) => pos += 1,
            // `parse_clauses` refuses a list index out of range before this.
            Token::Ident(_) | Token::NameRef(_) => {
                let path = parser_common::parse_path(kind, tokens, "", &mut pos)?;
                check_path_refs(&path, None, maps, kind)?;
            }
            _ => pos += 1,
        }
    }
    Ok(())
}

/// Refuse a `begins_with` operand that is not a string or a binary value.
///
/// Measured 2026-11-11 (us-east-1): `pk = :a AND begins_with(sk, :n) AND
/// sk = :b` with `:n` a number answers this ahead of the one-condition-per-key
/// message. A call whose first operand is a `:value` or a `size` call of a
/// path or a `:value` gets the operand checks of a condition (measured
/// 2026-12-18: `begins_with(:n, sk)`, `begins_with(size(sk), :v)` and
/// `begins_with(size(:v), :w)` answer the operand type `N`).
fn check_begins_with_operands(
    clauses: &[Clause],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    for clause in clauses {
        match clause {
            Clause::Supported(RawClause::BeginsWith(_, operand)) => {
                check_begins_with_operand(operand, maps, "Invalid KeyConditionExpression: ")?;
            }
            Clause::ValueFirst(call) => {
                validate_condition_semantics(
                    call,
                    None,
                    maps,
                    ExpressionKind::KeyCondition,
                    false,
                    false,
                )?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// Refuse a key condition with more than one condition on one key attribute.
///
/// Two clauses name the same attribute when their paths resolve to the same
/// name through `names`, whether each is written as a plain name or as a
/// `#name` reference. DynamoDB allows one condition per key attribute, on the
/// partition key and on the sort key alike, whatever the operators are
/// (measured 2026-10-24, and 2026-11-11 for `<>` and `contains`).
///
/// A `begins_with` whose first operand is not a path is refused where it
/// stands in this walk: after a second condition written before it, and
/// ahead of one written after it (measured 2026-12-18).
fn reject_duplicate_key_attrs(
    clauses: &[Clause],
    names: &std::collections::HashMap<String, String>,
) -> Result<(), DynamoDbError> {
    let mut seen: Vec<&str> = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let Some(path) = raw_clause_path(clause) else {
            return Err(validation_err(VALUE_FIRST_BEGINS_WITH));
        };
        let Some(PathElement::Attribute(name)) = path.first() else {
            continue;
        };
        let attr = match name.strip_prefix('#') {
            Some(reference) => names.get(reference).map_or(name.as_str(), String::as_str),
            None => name.as_str(),
        };
        if seen.contains(&attr) {
            return Err(validation_err(ONE_CONDITION_PER_KEY_ERR));
        }
        seen.push(attr);
    }
    Ok(())
}

/// Sort key condition variants.
#[derive(Debug, Clone)]
pub enum SortKeyCondition {
    /// `sk op :val`
    Compare {
        path: Vec<PathElement>,
        op: CompareOp,
        value: Expr,
    },
    /// `sk BETWEEN :lo AND :hi`
    Between {
        path: Vec<PathElement>,
        low: Expr,
        high: Expr,
    },
    /// `begins_with(sk, :prefix)`
    BeginsWith {
        path: Vec<PathElement>,
        prefix: Expr,
    },
}

impl SortKeyCondition {
    /// The attribute path the condition applies to.
    #[must_use]
    pub fn path(&self) -> &[PathElement] {
        match self {
            Self::Compare { path, .. }
            | Self::Between { path, .. }
            | Self::BeginsWith { path, .. } => path,
        }
    }
}

/// Parse a `KeyConditionExpression` token stream.
///
/// Extracts the partition key equality and optional sort key condition.
/// Supports multi-part keys: up to 8 AND-ed clauses (4 HASH + 4 RANGE).
/// Rejects OR, NOT, and unsupported functions.
///
/// This does not refuse a second condition on one key attribute, which needs
/// the request's `ExpressionAttributeNames` and `ExpressionAttributeValues`.
/// The engine parses a request's key condition with
/// [`parse_key_condition_with_maps`]. Authorization refuses a second condition
/// on one key attribute first ([`has_duplicate_key_condition`]), and parses
/// with this when it finds the partition key value for `dynamodb:LeadingKeys`.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or unsupported constructs.
pub fn parse_key_condition(tokens: &[Token]) -> Result<KeyCondition, DynamoDbError> {
    parse_key_condition_from(tokens, "")
}

/// Parse a `KeyConditionExpression` whose tokens came from `source`, so a
/// syntax error can quote the source window around the offending token as
/// Amazon `DynamoDB` does (`pk = = :v` answers `Syntax error; token: "=",
/// near: "= = :v"`; `pk = :v AND` answers `token: "<EOF>", near: "AND"`,
/// measured 2026-10-25). An empty `source` joins the token texts instead.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or unsupported constructs.
pub fn parse_key_condition_from(
    tokens: &[Token],
    source: &str,
) -> Result<KeyCondition, DynamoDbError> {
    let clauses = parse_clauses(tokens, source, None)?;
    classify_clauses(refuse_unsupported_clauses(clauses)?)
}

/// Whether the key condition in `tokens` names one attribute twice, reading
/// `#name` references through `names`: whether the clause walk of
/// [`parse_key_condition_with_maps`] refuses a second condition on one key
/// attribute. `false` when the clauses do not parse, and when a `begins_with`
/// whose first operand is not a path is written before the second condition,
/// which the walk refuses first.
#[must_use]
pub fn has_duplicate_key_condition(
    tokens: &[Token],
    names: &std::collections::HashMap<String, String>,
) -> bool {
    parse_clauses(tokens, "", None).is_ok_and(|clauses| {
        matches!(
            reject_duplicate_key_attrs(&clauses, names),
            Err(DynamoDbError::ValidationException(msg)) if msg == ONE_CONDITION_PER_KEY_ERR
        )
    })
}

/// [`parse_key_condition_from`] with the request's `ExpressionAttributeNames`
/// and `ExpressionAttributeValues`.
///
/// After the syntax checks and the list index range, and before the parser
/// refuses a nested path, one pass in text order refuses the first undefined
/// `#name` or `:value` reference and the first document path of more than 32
/// elements (see [`check_references`]). Measured 2026-11-12 (us-east-1):
/// `#m.#k = :s AND #zz = :p` answers the undefined `#zz`, and `pk < :nope`
/// the undefined `:nope`. The parser refuses a nested path only in a clause
/// written before a `begins_with` whose first operand is not a path. Then,
/// before any clause is read as the partition or the sort key condition, this
/// refuses, in this order: a `begins_with` operand that is not a string or a
/// binary value (a `size` call as the first operand is a number), and then
/// the first of these in the order the clauses are written: a second
/// condition on one key attribute, written with plain names or through
/// `#name` references, and a `begins_with` whose first operand is not a path.
/// An operator a key condition does not support (`<>`, `contains`) is refused
/// after these. The engine reads a `Query` key condition through this.
///
/// # Errors
///
/// As [`parse_key_condition_from`], plus `ValidationException` for each of the
/// faults above. A fault in the key condition's shape, such as two
/// non-equality clauses beside an equality, is the `Err` inside `Ok`, for the
/// engine to answer after the table checks. A key condition with no equality
/// clause parses, and the engine refuses it once it knows the key schema.
pub fn parse_key_condition_with_maps(
    tokens: &[Token],
    source: &str,
    maps: &ExpressionMaps,
) -> Result<Result<KeyCondition, DynamoDbError>, DynamoDbError> {
    let clauses = parse_clauses(tokens, source, Some(maps))?;
    check_begins_with_operands(&clauses, maps)?;
    reject_duplicate_key_attrs(&clauses, &maps.names)?;
    Ok(classify_clauses(refuse_unsupported_clauses(clauses)?))
}

/// Read the clauses as a partition key condition and sort key conditions.
fn classify_clauses(mut clauses: Vec<RawClause>) -> Result<KeyCondition, DynamoDbError> {
    match clauses.len() {
        1 => classify_single(clauses.remove(0)),
        2 => classify_pair(clauses.remove(0), clauses.remove(0)),
        _ => classify_multi(clauses),
    }
}

/// Refuse the first clause whose operator a key condition does not support,
/// with its message, or return the clauses.
fn refuse_unsupported_clauses(clauses: Vec<Clause>) -> Result<Vec<RawClause>, DynamoDbError> {
    clauses
        .into_iter()
        .map(|clause| match clause {
            Clause::Supported(raw) => Ok(raw),
            Clause::Unsupported(_, refusal) => Err(refusal),
            Clause::ValueFirst(_) => Err(validation_err(VALUE_FIRST_BEGINS_WITH)),
        })
        .collect()
}

/// The attribute path and single value operand of each clause of a
/// `KeyConditionExpression`, and whether the clause compares by equality.
///
/// Authorization reads this to find the value a key condition names for the
/// partition key when the operator makes the shape one the engine rejects, and
/// to tell that case apart from an equality on the partition key whose value
/// it cannot read. A `BETWEEN` clause carries two operands and is left out,
/// since it names no single value for the attribute.
///
/// Like [`parse_key_condition`], this does not refuse a second condition on
/// one key attribute. Authorization refuses such a condition before it reads
/// this ([`has_duplicate_key_condition`]).
///
/// # Errors
///
/// Returns `ValidationException` for the same syntax errors and unsupported
/// constructs [`parse_key_condition`] rejects before it classifies clauses.
pub fn key_condition_clause_operands(
    tokens: &[Token],
) -> Result<Vec<KeyClauseOperand>, DynamoDbError> {
    let clauses = parse_clauses(tokens, "", None)?;
    Ok(refuse_unsupported_clauses(clauses)?
        .into_iter()
        .filter_map(|clause| match clause {
            RawClause::Eq(path, value) => Some(KeyClauseOperand {
                path,
                value,
                equality: true,
            }),
            RawClause::Compare(path, _, value) | RawClause::BeginsWith(path, value) => {
                Some(KeyClauseOperand {
                    path,
                    value,
                    equality: false,
                })
            }
            RawClause::Between(..) => None,
        })
        .collect())
}

/// One clause of a `KeyConditionExpression`, as [`key_condition_clause_operands`]
/// returns it.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyClauseOperand {
    /// The attribute side of the clause, as written.
    pub path: Vec<PathElement>,
    /// The single value operand.
    pub value: Expr,
    /// Whether the clause is `attribute = value`.
    pub equality: bool,
}

/// Parse a `KeyConditionExpression` token stream into its AND-ed clauses,
/// before any of them is read as the partition or the sort key condition.
/// A syntax error quotes `source`, the text the tokens came from; an empty
/// `source` joins the token texts instead. With `maps`, the references and
/// path lengths are checked once the clauses parse (see [`check_references`]).
fn parse_clauses(
    tokens: &[Token],
    source: &str,
    maps: Option<&ExpressionMaps>,
) -> Result<Vec<Clause>, DynamoDbError> {
    parser_common::check_redundant_parens(tokens)
        .map_err(|body| validation_err(&format!("Invalid KeyConditionExpression: {body}")))?;

    // Strip outer parentheses: "(pk = :pk AND sk > :sk)" → "pk = :pk AND sk > :sk"
    let all = tokens;
    let (tokens, offset) = if tokens.len() >= 2
        && tokens[0] == Token::LParen
        && tokens[tokens.len() - 1] == Token::RParen
        && outer_parens_match(tokens)
    {
        (&tokens[1..tokens.len() - 1], 1)
    } else {
        (tokens, 0)
    };
    // Syntax errors quote the window from the full token list, so a position
    // inside the stripped slice is shifted back by the stripped parenthesis.
    let src = Source {
        text: source,
        all,
        offset,
    };

    let mut pos = 0;
    let mut clauses = parse_key_clause(tokens, &src, &mut pos)?;

    while pos < tokens.len() {
        match tokens[pos] {
            Token::And => {}
            // Measured 2026-11-19: `pk = :p OR sk = :s` answers this text.
            Token::Or => return Err(invalid_operator()),
            _ => {
                return Err(validation_err(
                    "Invalid KeyConditionExpression: only AND is supported between key conditions",
                ));
            }
        }
        pos += 1;
        clauses.extend(parse_key_clause(tokens, &src, &mut pos)?);
    }

    if pos < tokens.len() {
        return Err(validation_err(
            "Invalid KeyConditionExpression: unexpected token after key conditions",
        ));
    }
    parser_common::check_list_indexes(tokens)?;

    if let Some(maps) = maps {
        check_references(tokens, maps)?;
    }

    // A key condition may only reference a top-level key attribute. Any document
    // path (`attr.sub` or `attr[i]`) on a key is rejected, matching Amazon
    // DynamoDB. Runs after the reserved-word check, the references and the
    // path lengths, and before key-schema checks.
    // A `begins_with` whose first operand is not a path is refused ahead of a
    // nested path written after it, so the loop stops at that clause.
    for path in clauses.iter().map_while(raw_clause_path) {
        reject_nested_key_path(path)?;
    }

    Ok(clauses)
}

/// The expression text and full token list a clause parser reports syntax
/// errors against; `offset` is the number of tokens stripped before the slice
/// being parsed.
struct Source<'a> {
    text: &'a str,
    all: &'a [Token],
    offset: usize,
}

impl Source<'_> {
    /// The service's syntax error for the token at `pos` of the parsed slice.
    fn syntax_error(&self, pos: usize) -> DynamoDbError {
        syntax_error(
            ExpressionKind::KeyCondition,
            self.text,
            self.all,
            pos + self.offset,
        )
    }
}

/// The attribute-side path of a raw clause, `None` for a `begins_with` call
/// whose first operand is not a path.
fn raw_clause_path(clause: &Clause) -> Option<&[PathElement]> {
    match clause {
        Clause::Supported(
            RawClause::Eq(path, _)
            | RawClause::Compare(path, _, _)
            | RawClause::Between(path, _, _)
            | RawClause::BeginsWith(path, _),
        )
        | Clause::Unsupported(path, _) => Some(path),
        Clause::ValueFirst(_) => None,
    }
}

/// Reject any key path that is not a single top-level attribute.
///
/// `parse_path` always emits an `Attribute` (or `#name`) as element 0, so a path
/// can never start with an `Index` or be empty: the length is the real
/// discriminator. The element check is defensive against future AST changes.
fn reject_nested_key_path(path: &[PathElement]) -> Result<(), DynamoDbError> {
    if path.len() == 1 && matches!(path.first(), Some(PathElement::Attribute(_))) {
        return Ok(());
    }
    Err(validation_err(
        "Invalid KeyConditionExpression: KeyConditionExpressions cannot have conditions on nested attributes",
    ))
}

/// A raw parsed clause before we know if it's PK or SK.
enum RawClause {
    Eq(Vec<PathElement>, Expr),
    Compare(Vec<PathElement>, CompareOp, Expr),
    Between(Vec<PathElement>, Expr, Expr),
    BeginsWith(Vec<PathElement>, Expr),
}

/// A parsed clause. A clause whose operator a key condition does not support
/// keeps its path and the error it is refused with until a second
/// condition on its attribute has been looked for, which the service reports
/// first. A `begins_with` call whose first operand is a `:value` or a `size`
/// call is kept whole for the operand type check, and is refused with
/// [`VALUE_FIRST_BEGINS_WITH`] where it stands among the clauses (see
/// [`reject_duplicate_key_attrs`]).
enum Clause {
    Supported(RawClause),
    Unsupported(Vec<PathElement>, DynamoDbError),
    ValueFirst(Expr),
}

/// The service's refusal of a `begins_with` whose first operand is a string
/// or a binary `:value`, after every undefined reference of the expression,
/// ahead of an unused value, and ahead of `<>` and `contains` wherever they
/// are written (measured 2026-12-18, us-east-1, on a table that does not
/// exist and on one that does).
const VALUE_FIRST_BEGINS_WITH: &str = "Invalid condition in KeyConditionExpression: \
                                       begins_with operator must have the key attribute \
                                       as its first operand";

enum KeyOperand {
    Path(Vec<PathElement>),
    Value(Expr),
}

impl KeyOperand {
    /// The operand as an operand of a call: a path, or the `:value` as it is.
    fn into_expr(self) -> Expr {
        match self {
            Self::Path(path) => Expr::Path(path),
            Self::Value(value) => value,
        }
    }
}

fn classify_single(clause: RawClause) -> Result<KeyCondition, DynamoDbError> {
    match clause {
        RawClause::Eq(path, value) => Ok(KeyCondition {
            pk_path: path,
            pk_value: value,
            extra_pk_conditions: Vec::new(),
            sk_condition: None,
            extra_sk_conditions: Vec::new(),
        }),
        // The wording of the refusal depends on the key schema, which is not
        // known here. See `KeyCondition::refuse_without_hash_equality`.
        other => Ok(KeyCondition::without_equality(raw_to_sk(other), None)),
    }
}

fn classify_pair(a: RawClause, b: RawClause) -> Result<KeyCondition, DynamoDbError> {
    // When both clauses are Eq, we assign the first as PK and second as SK.
    // The caller must call `resolve_pk_sk()` after parsing to correct the
    // assignment using the table's key schema (REQ-QUERY-002).
    // One is EQ (the PK) and the other is the SK condition
    match (a, b) {
        (RawClause::Eq(pk_path, pk_value), sk) | (sk, RawClause::Eq(pk_path, pk_value)) => {
            Ok(KeyCondition {
                pk_path,
                pk_value,
                extra_pk_conditions: Vec::new(),
                sk_condition: Some(raw_to_sk(sk)),
                extra_sk_conditions: Vec::new(),
            })
        }
        // Neither clause is an equality. As for a single clause, the key
        // schema decides the wording. See `KeyCondition::refuse_without_hash_equality`.
        (a, b) => Ok(KeyCondition::without_equality(
            raw_to_sk(a),
            Some(raw_to_sk(b)),
        )),
    }
}

/// Classify 3+ AND-ed clauses for multi-part key conditions.
///
/// All clauses must be equality conditions except at most one which may be
/// a range condition (the sort key condition). The caller must later call
/// `resolve_multipart()` to assign HASH vs RANGE based on the key schema.
fn classify_multi(clauses: Vec<RawClause>) -> Result<KeyCondition, DynamoDbError> {
    let mut eq_clauses: Vec<(Vec<PathElement>, Expr)> = Vec::new();
    let mut non_eq: Option<SortKeyCondition> = None;

    for clause in clauses {
        match clause {
            RawClause::Eq(path, value) => {
                eq_clauses.push((path, value));
            }
            other => {
                if non_eq.is_some() {
                    return Err(validation_err(
                        "Invalid KeyConditionExpression: at most one non-equality condition is allowed",
                    ));
                }
                non_eq = Some(raw_to_sk(other));
            }
        }
    }

    if eq_clauses.is_empty() {
        return Err(validation_err(
            "Invalid KeyConditionExpression: at least one equality condition on a partition key attribute is required",
        ));
    }

    let (pk_path, pk_value) = eq_clauses.remove(0);
    // Remaining Eq clauses go to extra_pk_conditions initially.
    // resolve_multipart() will reclassify them as PK or SK.
    let sk_condition = if let Some(sk) = non_eq {
        Some(sk)
    } else if let Some((path, value)) = eq_clauses.pop() {
        // Last Eq clause becomes the SK condition (may be reclassified later)
        Some(SortKeyCondition::Compare {
            path,
            op: CompareOp::Eq,
            value,
        })
    } else {
        None
    };

    Ok(KeyCondition {
        pk_path,
        pk_value,
        extra_pk_conditions: eq_clauses,
        sk_condition,
        extra_sk_conditions: Vec::new(),
    })
}

fn raw_to_sk(clause: RawClause) -> SortKeyCondition {
    match clause {
        RawClause::Eq(path, value) => SortKeyCondition::Compare {
            path,
            op: CompareOp::Eq,
            value,
        },
        RawClause::Compare(path, op, value) => SortKeyCondition::Compare { path, op, value },
        RawClause::Between(path, low, high) => SortKeyCondition::Between { path, low, high },
        RawClause::BeginsWith(path, prefix) => SortKeyCondition::BeginsWith { path, prefix },
    }
}

/// One clause, or a parenthesized group of clauses joined by `AND`, which can
/// hold groups of its own. The service reads the clauses of a group as it
/// reads clauses outside one (measured 2027-01-02: `pk = :p AND (sk = :s AND
/// sk = :t)` and `pk = :p AND (sk = :s AND (sk = :t))` answer the
/// one-condition-per-key message, and `pk = :p AND (sk = :s AND zz = :t)` the
/// count of three conditions on a key schema of two attributes).
fn parse_key_clause(
    tokens: &[Token],
    src: &Source<'_>,
    pos: &mut usize,
) -> Result<Vec<Clause>, DynamoDbError> {
    if *pos >= tokens.len() {
        if tokens.is_empty() {
            return Err(validation_err(
                "Invalid KeyConditionExpression: unexpected end of expression",
            ));
        }
        // Input ends where a clause is required (`pk = :v AND`).
        return Err(src.syntax_error(*pos));
    }

    let mut clauses = Vec::new();
    let mut depth = 0_usize;
    loop {
        while tokens.get(*pos) == Some(&Token::LParen) {
            *pos += 1;
            depth += 1;
        }
        clauses.push(parse_key_clause_inner(tokens, src, pos)?);
        while depth > 0 && tokens.get(*pos) == Some(&Token::RParen) {
            *pos += 1;
            depth -= 1;
        }
        if depth == 0 {
            return Ok(clauses);
        }
        if tokens.get(*pos) != Some(&Token::And) {
            return Err(validation_err(
                "Invalid KeyConditionExpression: expected ')'",
            ));
        }
        *pos += 1;
    }
}

fn parse_key_clause_inner(
    tokens: &[Token],
    src: &Source<'_>,
    pos: &mut usize,
) -> Result<Clause, DynamoDbError> {
    if *pos >= tokens.len() {
        return Err(src.syntax_error(*pos));
    }

    // begins_with(path, :val), or a `:value` or a `size` call first (see
    // `Clause::ValueFirst`). The name is matched as written. Any other
    // identifier followed by `(` is refused with the text the service gives
    // it, which depends on the name (see `key_condition_function_refusal`).
    // `contains(name, :val)`, with one top-level attribute and one value, is
    // refused once a second condition on that attribute has been looked for
    // (measured 2026-11-11 for that spelling).
    if let Token::Ident(name) = &tokens[*pos]
        && *pos + 1 < tokens.len()
        && tokens[*pos + 1] == Token::LParen
    {
        if name != "begins_with" {
            let refusal = validation_err(&format!(
                "Invalid KeyConditionExpression: {}",
                super::semantics::key_condition_function_refusal(name)
            ));
            if name == "contains"
                && let Some([attr, Token::Comma, Token::Placeholder(_), Token::RParen]) =
                    tokens.get(*pos + 2..*pos + 6)
                && let Some(path) = single_attribute_path(attr)
            {
                *pos += 6;
                return Ok(Clause::Unsupported(path, refusal));
            }
            return Err(refusal);
        }
        *pos += 1; // skip function name
        parser_common::expect_token(tokens, pos, &Token::LParen, "(", "KeyConditionExpression")?;
        if let Some(call) = parse_value_first_call(tokens, src, pos)? {
            return Ok(Clause::ValueFirst(call));
        }
        let path = parse_key_operand_path(tokens, src, pos)?;
        parser_common::expect_token(tokens, pos, &Token::Comma, ",", "KeyConditionExpression")?;
        let prefix = parse_key_value(tokens, src, pos)?;
        parser_common::expect_token(tokens, pos, &Token::RParen, ")", "KeyConditionExpression")?;
        return Ok(Clause::Supported(RawClause::BeginsWith(path, prefix)));
    }

    // path op :value | :value op path | path BETWEEN :lo AND :hi
    let left = parse_key_operand(tokens, src, pos)?;

    if *pos >= tokens.len() {
        return Err(validation_err(
            "Invalid KeyConditionExpression: expected operator after operand",
        ));
    }

    let path = match left {
        KeyOperand::Path(path) => path,
        KeyOperand::Value(value) => {
            let op = try_comparator(&tokens[*pos])
                .ok_or_else(|| validation_err(EXPECTED_COMPARISON_OPERATOR))?;
            *pos += 1;

            // `:value <> name` with one top-level attribute is refused once a
            // second condition on that attribute has been looked for. Any
            // other `<>` clause is refused here, as before.
            if op == CompareOp::Ne {
                return match parse_key_operand_path(tokens, src, pos) {
                    Ok(path) if path.len() == 1 => {
                        Ok(Clause::Unsupported(path, validation_err(NE_UNSUPPORTED)))
                    }
                    _ => Err(validation_err(NE_UNSUPPORTED)),
                };
            }
            let path = parse_key_operand_path(tokens, src, pos)?;
            // Key conditions are stored path-first, so reverse the operator when
            // the source expression puts the value placeholder on the left.
            let op = reverse_comparator(op);

            return if op == CompareOp::Eq {
                Ok(Clause::Supported(RawClause::Eq(path, value)))
            } else {
                Ok(Clause::Supported(RawClause::Compare(path, op, value)))
            };
        }
    };

    // BETWEEN
    if tokens[*pos] == Token::Between {
        *pos += 1;
        let low = parse_key_value(tokens, src, pos)?;
        parser_common::expect_token(tokens, pos, &Token::And, "AND", "KeyConditionExpression")?;
        let high = parse_key_value(tokens, src, pos)?;
        return Ok(Clause::Supported(RawClause::Between(path, low, high)));
    }

    // Comparison operator
    let op = try_comparator(&tokens[*pos])
        .ok_or_else(|| validation_err(EXPECTED_COMPARISON_OPERATOR))?;
    *pos += 1;

    // `name <> :value` with one top-level attribute is refused once a second
    // condition on that attribute has been looked for. Any other `<>` clause
    // is refused here, as before.
    if op == CompareOp::Ne {
        return match tokens.get(*pos) {
            Some(Token::Placeholder(_)) if path.len() == 1 => {
                *pos += 1;
                Ok(Clause::Unsupported(path, validation_err(NE_UNSUPPORTED)))
            }
            _ => Err(validation_err(NE_UNSUPPORTED)),
        };
    }

    let value = parse_key_value(tokens, src, pos)?;

    if op == CompareOp::Eq {
        Ok(Clause::Supported(RawClause::Eq(path, value)))
    } else {
        Ok(Clause::Supported(RawClause::Compare(path, op, value)))
    }
}

/// The operands after `begins_with(` when the first one is a `:value` or a
/// `size` call of a path, a `:value` or another `size` call, as the call, or
/// `None`, with `pos` unchanged, for any other first operand (measured
/// 2026-12-18: `begins_with(size(size(sk)), :k)` answers the operand type of
/// `size`). Of a run of `size` calls, at most the two innermost are built:
/// they get the answer of any count, the fault of the inner call or N for
/// the outer one. The parse is one pass over the tokens of the run, which
/// `max_expression_tokens` bounds, and the checks of the call recurse at
/// most three levels.
fn parse_value_first_call(
    tokens: &[Token],
    src: &Source<'_>,
    pos: &mut usize,
) -> Result<Option<Expr>, DynamoDbError> {
    let first = match &tokens[*pos..] {
        [Token::Placeholder(_), ..] => parse_key_value(tokens, src, pos)?,
        [Token::Ident(name), Token::LParen, ..] if name == "size" => {
            let mut calls = 0;
            while let [Token::Ident(name), Token::LParen, ..] = &tokens[*pos..]
                && name == "size"
            {
                *pos += 2;
                calls += 1;
            }
            let mut call = parse_key_operand(tokens, src, pos)?.into_expr();
            for level in 0..calls {
                parser_common::expect_token(
                    tokens,
                    pos,
                    &Token::RParen,
                    ")",
                    "KeyConditionExpression",
                )?;
                if level < 2 {
                    call = Expr::Function {
                        name: "size".to_owned(),
                        args: vec![call],
                    };
                }
            }
            call
        }
        _ => return Ok(None),
    };
    parser_common::expect_token(tokens, pos, &Token::Comma, ",", "KeyConditionExpression")?;
    let second = parse_key_operand(tokens, src, pos)?.into_expr();
    parser_common::expect_token(tokens, pos, &Token::RParen, ")", "KeyConditionExpression")?;
    Ok(Some(Expr::Function {
        name: "begins_with".to_owned(),
        args: vec![first, second],
    }))
}

/// The path of a `#name` or plain attribute token, or `None` for any other
/// token.
fn single_attribute_path(token: &Token) -> Option<Vec<PathElement>> {
    match token {
        Token::Ident(name) => Some(vec![PathElement::Attribute(name.clone())]),
        Token::NameRef(name) => Some(vec![PathElement::Attribute(format!("#{name}"))]),
        _ => None,
    }
}

/// A key condition allows `=`, `<`, `<=`, `>` and `>=`, and refuses `<>` with
/// this. A second condition on the same attribute is reported first
/// (measured 2026-11-11: `pk = :a AND pk <> :b` answers the
/// one-condition-per-key message).
const NE_UNSUPPORTED: &str =
    "Invalid KeyConditionExpression: Unsupported operator on KeyCondition: NE";

/// The refusal of a clause with no comparison operator.
const EXPECTED_COMPARISON_OPERATOR: &str =
    "Invalid KeyConditionExpression: expected comparison operator";

fn parse_key_operand(
    tokens: &[Token],
    src: &Source<'_>,
    pos: &mut usize,
) -> Result<KeyOperand, DynamoDbError> {
    if *pos >= tokens.len() {
        return Err(src.syntax_error(*pos));
    }

    match &tokens[*pos] {
        Token::Ident(_) | Token::NameRef(_) => {
            let path = parser_common::parse_path(ExpressionKind::KeyCondition, tokens, "", pos)?;
            Ok(KeyOperand::Path(path))
        }
        Token::Placeholder(_) => {
            let value = parse_key_value(tokens, src, pos)?;
            Ok(KeyOperand::Value(value))
        }
        // Measured 2026-11-19: `NOT pk = :p` and `pk = :p AND NOT sk = :s`
        // answer this text.
        Token::Not => Err(invalid_operator()),
        // An operator or keyword where an operand is required (`AND pk = :v`).
        token if is_operator_or_keyword(token) => Err(src.syntax_error(*pos)),
        _ => Err(validation_err(
            "Invalid KeyConditionExpression: expected attribute path or value placeholder",
        )),
    }
}

fn parse_key_operand_path(
    tokens: &[Token],
    src: &Source<'_>,
    pos: &mut usize,
) -> Result<Vec<PathElement>, DynamoDbError> {
    if *pos >= tokens.len() {
        return Err(src.syntax_error(*pos));
    }

    match &tokens[*pos] {
        Token::Ident(_) | Token::NameRef(_) => {
            parser_common::parse_path(ExpressionKind::KeyCondition, tokens, "", pos)
        }
        token if is_operator_or_keyword(token) => Err(src.syntax_error(*pos)),
        _ => Err(validation_err(
            "Invalid KeyConditionExpression: expected attribute path",
        )),
    }
}

fn parse_key_value(
    tokens: &[Token],
    src: &Source<'_>,
    pos: &mut usize,
) -> Result<Expr, DynamoDbError> {
    if *pos >= tokens.len() {
        // Input ends where a value is required (`pk =`).
        return Err(src.syntax_error(*pos));
    }
    match &tokens[*pos] {
        Token::Placeholder(name) => {
            let expr = Expr::Placeholder(name.clone());
            *pos += 1;
            Ok(expr)
        }
        // An operator or keyword where a value is required (`pk = = :v`,
        // measured 2026-10-25: token "=", near "= = :v").
        token if is_operator_or_keyword(token) => Err(src.syntax_error(*pos)),
        _ => Err(validation_err(
            "Invalid KeyConditionExpression: key condition values must be expression attribute value placeholders",
        )),
    }
}

fn reverse_comparator(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}

fn try_comparator(token: &Token) -> Option<CompareOp> {
    match token {
        Token::Eq => Some(CompareOp::Eq),
        Token::Ne => Some(CompareOp::Ne),
        Token::Lt => Some(CompareOp::Lt),
        Token::Le => Some(CompareOp::Le),
        Token::Gt => Some(CompareOp::Gt),
        Token::Ge => Some(CompareOp::Ge),
        _ => None,
    }
}

/// Check if the outermost parens in a token slice are a matching pair that
/// wraps the entire expression (not just a prefix).
fn outer_parens_match(tokens: &[Token]) -> bool {
    let mut depth = 0;
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 && i < tokens.len() - 1 {
                    return false;
                }
            }
            _ => {}
        }
    }
    depth == 0
}

fn validation_err(msg: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(msg.to_owned())
}

/// The refusal of an OR or a NOT in a key condition that the condition
/// grammar accepts.
fn invalid_operator() -> DynamoDbError {
    validation_err(
        "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression",
    )
}

#[cfg(test)]
#[path = "key_condition_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "key_condition_classify_tests.rs"]
mod classify_tests;

#[cfg(test)]
#[path = "key_condition_resolve_tests.rs"]
mod resolve_tests;
