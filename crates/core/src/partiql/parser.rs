// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! PartiQL parser: tokens -> [`ast::Statement`].
//!
//! Recursive descent. Error messages reproduce the service's
//! `ValidationException` strings verbatim, as measured; a parse failure
//! carries the full message the engine will surface.

use super::ast::{Operand, Statement};
use super::lexer::{Token, TokenKind, WordClass, lex, word_class};
use super::{PARSE_ERROR_PREFIX, parse_error};
use crate::types::AttributeValue;

mod condition;
mod forms;
mod limits;
mod literals;
mod operands;
mod predicates;
mod statements;
mod terms;
mod walk;

pub use limits::{
    MAX_OPERATORS, MAX_STATEMENT_LENGTH, statement_length_refusal, too_many_operators,
};
use limits::{Nest, Nesting};
use operands::Brackets;
use walk::Findings;

/// A parse failure. `message` is the full `ValidationException` string the
/// service returns, ready to hand to `DynamoDbError::ValidationException`.
#[derive(Debug, Clone, PartialEq)]
pub struct ParseError {
    pub message: String,
}

impl ParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
    fn well_formed(reason: &str) -> Self {
        Self {
            message: parse_error(reason),
        }
    }

    /// Whether this is a syntax failure (the "wasn't well formed" envelope)
    /// rather than a refusal of a statement that parsed.
    fn is_syntax(&self) -> bool {
        self.message.starts_with(PARSE_ERROR_PREFIX)
    }
}

type PResult<T> = Result<T, ParseError>;

/// The refusal of a table alias (measured 2026-11-02 on SELECT, UPDATE and
/// DELETE, with and without `AS`).
const ALIASING: &str = "Aliasing is not supported";

const MISSING_RHS: &str = "Missing right-hand side expression of infix operator";

/// The refusal of a bag member that is neither a number nor a string.
const BAG_MEMBER_TYPES: &str =
    "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags";

/// How the service names a literal value itself in a refusal of a part of it.
const LITERAL_ROOT: &str = "root";

/// The refusal of a statement with more `?` placeholders than the request
/// gives parameters.
pub const PARAMETER_COUNT_MISMATCH: &str =
    "Number of parameters in request and statement don't match.";

/// The refusal of a statement whose `IN` has no list after it, or an empty
/// one.
const IN_OPERANDS: &str = "IN operator must have a left hand argument of type Variable Reference \
     and right hand argument of type Seq with at least one member";

/// The refusal of an IS test whose left side is not a name, a literal or a
/// path.
const IS_LEFT_SIDE: &str =
    "The left hand side argument to IS must be a Variable Reference, Literal, or Path";

/// The refusal of a condition check outside an ExecuteTransaction: a bare
/// expression statement, and `EXISTS(SELECT ...)` in ExecuteStatement and
/// BatchExecuteStatement.
pub const EXISTS_OUTSIDE_TRANSACTION: &str =
    "EXISTS can only be used in ExecuteTransaction write requests.";

/// The refusal of an operand that is the whole WHERE condition (measured
/// 2026-11-02 with a name, a path, a number, a string, a list, `true` and a
/// parameter).
const NOT_A_CONDITION: &str = "WHERE clause must contain an expression that resolves to a boolean";

/// The refusal of an operand that is an argument of AND or OR (measured
/// 2026-11-02: `a AND pk = 'a'`).
const AND_OR_ARGUMENTS: &str = "The arguments to AND/OR must be Expressions";

/// The refusal of an operand that is the argument of a NOT (measured
/// 2026-11-05: `NOT a`, `NOT (a)` and `(NOT a)`).
const NOT_ARGUMENT: &str = "The argument to NOT must be a Type or Expression";

/// The name of the predicate that stands for an operand that is not a
/// condition. It never runs: the operand is refused (see
/// [`Parser::term_predicate`]). No call can have this name.
const BARE_OPERAND: &str = "<operand>";

/// The name of the predicate that stands for an operand that is all a group
/// holds, until the group is read as that operand (see `Parser::predicate`).
/// It never leaves the parser. No call can have this name.
const GROUPED_OPERAND: &str = "<grouped operand>";

/// The syntax error of a `size` call with no comparison after it, where the
/// service's answer is not measured.
const NO_COMPARISON: &str = "Expected a comparison operator";

/// Parse a single PartiQL statement.
///
/// # Errors
///
/// Returns a [`ParseError`] whose `message` is the service's
/// `ValidationException` text for the failure.
pub fn parse(input: &str) -> PResult<Statement> {
    limits::parse_on_a_fitting_stack(|inline| parse_attempt(input, None, false, inline))
}

/// [`parse`] for a request that gives `parameters` as the values of the
/// statement's `?` placeholders. A statement past the operator limit with more
/// placeholders than that is refused for the parameter count rather than the
/// operator count (measured 2026-11-02). It parses each member of an
/// `ExecuteTransaction` request, so a call in the WHERE condition with a fault
/// of its own is the statement's refusal (see `Parser::call_fault`).
///
/// # Errors
///
/// As [`parse`].
pub fn parse_for_request(input: &str, parameters: &[AttributeValue]) -> PResult<Statement> {
    limits::parse_on_a_fitting_stack(|inline| parse_attempt(input, Some(parameters), false, inline))
}

/// [`parse_for_request`] for an ExecuteStatement request and for each
/// statement of a BatchExecuteStatement request. Both refuse an
/// `EXISTS(SELECT ...)` statement with no syntax error ahead of its other
/// refusals, and both leave a call with a fault of its own to the checks of
/// the condition. [`walk`] gives the order and its measurements.
///
/// # Errors
///
/// As [`parse`].
pub fn parse_for_execute_statement(
    input: &str,
    parameters: &[AttributeValue],
) -> PResult<Statement> {
    limits::parse_on_a_fitting_stack(|inline| parse_attempt(input, Some(parameters), true, inline))
}

/// The number sets the statement `input` writes, in the order written, each
/// with its members' texts in the order written and whether the set is inside
/// the WHERE condition. A statement that does not parse has none.
pub(crate) fn written_number_sets(input: &str) -> Vec<(bool, Vec<String>)> {
    let sets = std::sync::Mutex::new(Vec::new());
    let _ = limits::parse_on_a_fitting_stack(|inline| {
        parse_attempt_into(input, None, false, inline, &sets)
    });
    sets.into_inner().unwrap_or_default()
}

/// [`parse`] with the full caps on the calling thread, for the tests that
/// measure the stack a deep statement needs.
#[cfg(test)]
pub(crate) fn parse_with_full_caps(input: &str) -> PResult<Statement> {
    parse_attempt(input, None, false, false).expect("only an inline parse runs out of budget")
}

/// One parse of `input`, for a request with `parameters` values when that is
/// known, refusing an EXISTS statement when `refuse_exists`. `inline` keeps
/// the parse within the depth budget of the caller's thread; `None` means it
/// ran out (see [`limits`]).
fn parse_attempt(
    input: &str,
    parameters: Option<&[AttributeValue]>,
    refuse_exists: bool,
    inline: bool,
) -> Option<PResult<Statement>> {
    parse_attempt_into(
        input,
        parameters,
        refuse_exists,
        inline,
        &Default::default(),
    )
}

/// [`parse_attempt`] that also leaves the number sets the statement wrote in
/// `sets` (see [`written_number_sets`]).
///
/// Outside a transaction a statement is first read as one that holds an
/// EXISTS in any position (see [`Parser::bare_term`]). That reading keeps the
/// EXISTS refusal, and an EXISTS or a group left unclosed at the end of the
/// statement (measured for an unclosed EXISTS; a group with no EXISTS of its
/// own after one, `E AND (1 = 1`, is not measured). Any other failure of it
/// stands for a construct this parser does not read inside the EXISTS, so the
/// statement is read again as it was read before this reading, and that
/// answer is given. It is not always the service's: for `E AND a IN (SELECT
/// ...) = 1` and `(<<1>> OR [E])` the service answers the EXISTS text
/// (measured 2026-12-24).
fn parse_attempt_into(
    input: &str,
    parameters: Option<&[AttributeValue]>,
    refuse_exists: bool,
    inline: bool,
    sets: &std::sync::Mutex<Vec<(bool, Vec<String>)>>,
) -> Option<PResult<Statement>> {
    let (result, kept) = parse_once(input, parameters, refuse_exists, inline, sets, true)?;
    if refuse_exists
        && !kept
        && result
            .as_ref()
            .is_err_and(|e| e.message != EXISTS_OUTSIDE_TRANSACTION)
    {
        return parse_once(input, parameters, refuse_exists, inline, sets, false)
            .map(|(result, _)| result);
    }
    Some(result)
}

/// One reading of the statement. `new_reading` is the reading of an EXISTS in
/// any position outside a transaction. The flag is true when the answer is
/// to be kept whatever it is, since the statement holds no EXISTS the reading
/// would change, or it ends in an unclosed one.
fn parse_once(
    input: &str,
    parameters: Option<&[AttributeValue]>,
    refuse_exists: bool,
    inline: bool,
    sets: &std::sync::Mutex<Vec<(bool, Vec<String>)>>,
    new_reading: bool,
) -> Option<(PResult<Statement>, bool)> {
    // A lexing failure carries nothing after the prefix (see the lexer).
    let Ok(tokens) = lex(input) else {
        return Some((Err(ParseError::well_formed("")), true));
    };
    let mut p = Parser {
        lists: predicates::lists(&tokens),
        signed_number_ends: operands::signed_number_ends(&tokens),
        tokens,
        pos: 0,
        next_param: 0,
        parameters: parameters.map(<[AttributeValue]>::len),
        parameter_values: parameters
            .map(<[AttributeValue]>::to_vec)
            .unwrap_or_default(),
        parameter_not_numbers: parameters
            .map(|values| {
                (0..values.len())
                    .map(|i| Operand::Parameter(i).not_a_number(values).is_some())
                    .collect()
            })
            .unwrap_or_default(),
        refuse_exists: false,
        outside_transaction: refuse_exists && new_reading,
        in_exists: false,
        exists_seen: false,
        exists_operand: false,
        unclosed: false,
        // `parse_for_request` alone parses for a request and lets EXISTS by.
        refuse_call_faults: parameters.is_some() && !refuse_exists,
        found: Findings::default(),
        select_list_call: None,
        table: None,
        in_where: false,
        in_values: false,
        after_where: false,
        after_not: false,
        bare_left: false,
        nesting: Nesting::new(inline),
        operators: 0,
        value_operators: 0,
        value_start: 0,
        open_operators: 0,
        operator_refusals: 0,
        brackets: Brackets::Refused,
        bracket_groups: None,
        number_sets: Vec::new(),
    };
    p.refuse_exists = refuse_exists && p.at_exists_statement();

    // A number literal that cannot be converted fails the whole statement
    // before parsing starts.
    if let Err(e) = super::number::check_number_tokens(&p.tokens) {
        return Some((Err(e), true));
    }

    let result = p.statement().and_then(|stmt| p.finish(stmt));
    if p.nesting.out_of_budget {
        return None;
    }
    *sets
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = std::mem::take(&mut p.number_sets);
    // The service reads the whole statement before it checks what the
    // statement names, so a syntax error anywhere wins over an alias, an
    // empty table name or a refused FROM path, and those win over the checks
    // made on a statement that parsed, the LIMIT clause check included
    // (measured 2026-11-02: `... t WHERE` is "Unexpected term",
    // `DELETE FROM "t" t WHERE pk = 'x'` is the alias refusal). See [`walk`]
    // for the order around the operator count.
    let result = p.resolve(result);
    // A statement with no EXISTS reads the same both ways: the second reading
    // would only cost time.
    let kept = p.unclosed || !(0..p.tokens.len()).any(|at| p.exists_at(at));
    Some((result, kept))
}

// Each flag records one independent fact about the request or the parse so far.
#[allow(clippy::struct_excessive_bools)]
struct Parser {
    tokens: Vec<Token>,
    /// For each token, whether it opens a group that holds a comma of its own
    /// (see [`predicates::lists`]).
    lists: Vec<bool>,
    /// For each token, where a signed number that starts there ends (see
    /// [`operands::signed_number_ends`]).
    signed_number_ends: Vec<Option<usize>>,
    pos: usize,
    next_param: usize,
    /// How many parameters the request gives, when the statement is parsed
    /// for a request.
    parameters: Option<usize>,
    /// The values of the parameters the request gives, by position.
    parameter_values: Vec<AttributeValue>,
    /// For each parameter the request gives, whether `+` and `-` refuse it
    /// for its type (see [`Operand::not_a_number`]).
    parameter_not_numbers: Vec<bool>,
    /// Whether the statement is an `EXISTS(SELECT ...)` that the request
    /// refuses (ExecuteStatement and BatchExecuteStatement).
    refuse_exists: bool,
    /// Whether the request is an ExecuteStatement or BatchExecuteStatement,
    /// where an EXISTS in any position is refused (see [`Parser::bare_term`]).
    outside_transaction: bool,
    /// Set while the query of an `EXISTS(SELECT ...)` is read.
    in_exists: bool,
    /// Set once a bare expression holds an EXISTS, so a group after it is read
    /// as part of that expression.
    exists_seen: bool,
    /// Set while the first operand of a bare term is read, which may be an
    /// EXISTS (see [`Parser::bare_term`]).
    exists_operand: bool,
    /// Set when an EXISTS or a group around one is left unclosed at the end
    /// of the statement.
    unclosed: bool,
    /// Whether a call with a fault of its own in the WHERE condition is the
    /// statement's refusal (see `Parser::call_fault`): for a member of an
    /// `ExecuteTransaction` request, which [`parse_for_request`] parses.
    refuse_call_faults: bool,
    /// The refusals found in a statement that is still being read (an alias,
    /// a refused `FROM` path). They are reported only once the statement
    /// parses; see [`walk`].
    found: Findings,
    /// The refusal of a call in the select list of a SELECT statement, once
    /// the select list has been read (see [`walk`]).
    select_list_call: Option<String>,
    /// The table the statement names, once it has been read.
    table: Option<String>,
    /// Set while a WHERE condition is parsed, where only the condition
    /// functions are recognized. A refusal that stops the parse there leaves
    /// it set.
    in_where: bool,
    /// Set while the SET and REMOVE clauses of an UPDATE or the value of an
    /// INSERT are parsed.
    in_values: bool,
    /// Set once the WHERE condition has been read.
    after_where: bool,
    /// Whether the predicate being read follows a NOT.
    after_not: bool,
    /// Set when an operand that is not a condition was read as the left
    /// argument of an AND or an OR, until that operator is read.
    bare_left: bool,
    /// How deep the parse has recursed (see [`limits`]).
    nesting: Nesting,
    /// The operators of the WHERE condition read so far.
    operators: usize,
    /// The operators of the SET values read so far (see
    /// [`Parser::count_value_operator`]).
    value_operators: usize,
    /// The operators of the SET values before the one being read (see
    /// [`Parser::note_arithmetic`]).
    value_start: usize,
    /// The calls whose arguments are being read, and the `+` and `-` whose
    /// right operand is being read (see [`Parser::defer_sign`] and
    /// [`Parser::note_arithmetic`]).
    open_operators: usize,
    /// The operators of the WHERE condition refused so far (see
    /// [`Parser::refuse_condition_operator`]).
    operator_refusals: usize,
    /// How what brackets in a path hold is answered where the path being
    /// read is (see [`Brackets`]).
    brackets: Brackets,
    /// While an expression in brackets is read, the parenthesized groups
    /// open when it started: with no more groups open, the brackets are
    /// what encloses the condition being read (see
    /// [`Parser::negated_predicate`]).
    bracket_groups: Option<usize>,
    /// The number sets read so far: whether each is in the WHERE condition and
    /// its members' texts in the order written.
    number_sets: Vec<(bool, Vec<String>)>,
}

impl Parser {
    fn peek(&self) -> &Token {
        &self.tokens[self.pos]
    }

    fn bump(&mut self) -> Token {
        let t = self.tokens[self.pos].clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        t
    }

    fn take_param_index(&mut self) -> usize {
        let i = self.next_param;
        self.next_param += 1;
        i
    }

    /// A case-insensitive keyword match on the current token, consuming it on hit.
    fn eat_keyword(&mut self, kw: &str) -> bool {
        if let TokenKind::Ident(s) = &self.peek().kind
            && s.eq_ignore_ascii_case(kw)
        {
            self.bump();
            return true;
        }
        false
    }

    fn is_keyword(&self, kw: &str) -> bool {
        matches!(&self.peek().kind, TokenKind::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn eat(&mut self, kind: &TokenKind) -> bool {
        if &self.peek().kind == kind {
            self.bump();
            true
        } else {
            false
        }
    }

    /// Span string `line:column:length` for the current token, for `... at <l:c:len>` messages.
    fn span(&self) -> String {
        let t = self.peek();
        format!("{}:{}:{}", t.line, t.column, t.length)
    }

    /// What may follow a complete statement: nothing, or a semicolon.
    fn finish(&mut self, stmt: Statement) -> PResult<Statement> {
        self.eat_final_semicolon();
        match &self.peek().kind {
            TokenKind::Eof => Ok(stmt),
            // A LIMIT after a SELECT (a request parameter rather than
            // grammar) is refused by name, in its place among the refusals of
            // a statement that parses (see [`walk`]). The position is the
            // token after it (measured 2026-11-02: `LIMIT 2` names the `2`,
            // length 1). With nothing after it, the LIMIT wants a term, and
            // after any other statement it is a token left over (measured
            // 2026-11-23: `SELECT ... LIMIT` is "Unexpected term", and
            // `UPDATE ... LIMIT 1`, `DELETE ... LIMIT 1`, `INSERT ... LIMIT 1`
            // and `EXISTS(...) LIMIT 1` are "Unexpected token after
            // expression").
            TokenKind::Ident(s)
                if s.eq_ignore_ascii_case("LIMIT") && matches!(stmt, Statement::Select(_)) =>
            {
                self.bump();
                if matches!(self.peek().kind, TokenKind::Eof) {
                    return Err(self.term_error());
                }
                let t = self.peek();
                let refusal = format!("Unsupported clause: LIMIT at {}:{}:1", t.line, t.column);
                self.refuse_clause(refusal);
                Ok(stmt)
            }
            _ => Err(self.trailing_error()),
        }
    }

    /// The error for a token left over after a complete statement or bare
    /// expression.
    fn trailing_error(&self) -> ParseError {
        match self.peek().kind {
            TokenKind::Semicolon => ParseError::well_formed(
                "Unexpected token after semicolon. (Only one query is allowed.)",
            ),
            _ => ParseError::well_formed("Unexpected token after expression"),
        }
    }

    /// The service's error for a token that cannot start a term, by what the
    /// token is (measured 2026-11-02): an operator is "Unexpected operator", a
    /// reserved keyword "Unexpected keyword", and anything else, the end of
    /// the statement included, "Unexpected term".
    fn term_error(&self) -> ParseError {
        let reason = match &self.peek().kind {
            TokenKind::Eq
            | TokenKind::Ne
            | TokenKind::Lt
            | TokenKind::Le
            | TokenKind::Gt
            | TokenKind::Ge
            | TokenKind::Plus
            | TokenKind::Minus => "Unexpected operator",
            TokenKind::Ident(word) => match word_class(word) {
                WordClass::Operator => "Unexpected operator",
                WordClass::Keyword => "Unexpected keyword",
                _ => "Unexpected term",
            },
            _ => "Unexpected term",
        };
        ParseError::well_formed(reason)
    }

    /// Whether the current token closes what encloses it or separates its
    /// members, so that no term starts there: a right bracket, parenthesis,
    /// brace or double angle bracket, or a comma.
    fn at_closing_token(&self) -> bool {
        matches!(
            self.peek().kind,
            TokenKind::RBracket
                | TokenKind::RParen
                | TokenKind::RBrace
                | TokenKind::RDoubleAngle
                | TokenKind::Comma
        )
    }

    /// The service refuses an infix operator with nothing after it before it
    /// reads a right side (measured 2026-11-02 on a condition ending in `AND`
    /// and in `OR`). Call with the operator consumed.
    fn require_rhs(&self) -> PResult<()> {
        if matches!(self.peek().kind, TokenKind::Eof) {
            return Err(ParseError::well_formed(MISSING_RHS));
        }
        Ok(())
    }

    /// Whether the current token is an unquoted word usable as a name.
    fn at_name(&self) -> bool {
        matches!(&self.peek().kind, TokenKind::Ident(s) if word_class(s) == WordClass::Name)
    }

    /// An optional alias after a table. The service reads an alias and then
    /// refuses it, so the refusal is deferred until the statement parses.
    fn optional_alias(&mut self) -> PResult<()> {
        if self.read_alias()? {
            self.defer(ALIASING);
        }
        Ok(())
    }

    /// Read an optional alias after a table or a projected path: `AS` and a
    /// name, or a bare name. Returns whether there was one. `AS` with no name
    /// after it is a syntax error (measured 2026-11-02 in a projection and in
    /// FROM).
    fn read_alias(&mut self) -> PResult<bool> {
        let is_name = |p: &Self| p.at_name() || matches!(p.peek().kind, TokenKind::QuotedIdent(_));
        if self.eat_keyword("AS") {
            if !is_name(self) {
                return Err(ParseError::well_formed("Expected identifier for AS-alias"));
            }
        } else if !is_name(self) {
            return Ok(false);
        }
        self.bump();
        Ok(true)
    }

    /// An optional alias after a path in the select list. It is refused after
    /// the table name rule (measured 2026-11-02: `SELECT a AS b FROM "tt"` is
    /// refused for the name of the table).
    fn projection_alias(&mut self) -> PResult<()> {
        if self.read_alias()? {
            self.defer_after_name_rule(ALIASING);
        }
        Ok(())
    }

    /// `AT @x` and `BY @x` are "Expected identifier for AT-alias" and "...
    /// BY-alias" (a SELECT, an UPDATE and a DELETE answer alike).
    /// The lexer reads `@x` as the name `x` with the span of both, so a name
    /// whose span is longer than its text had an `@` before it. Once `@` is a
    /// token of its own (#1386) `name_follows` refuses it and this finds
    /// nothing.
    fn refuse_at_sign_alias(&self) -> PResult<()> {
        let mut at = self.pos;
        for word in ["AT", "BY"] {
            let is_word = matches!(self.tokens.get(at).map(|t| &t.kind), Some(TokenKind::Ident(w)) if w.eq_ignore_ascii_case(word));
            if !is_word {
                continue;
            }
            let Some(name) = self.tokens.get(at + 1) else {
                break;
            };
            if matches!(&name.kind, TokenKind::Ident(w) if w.chars().count() != name.length) {
                return Err(ParseError::well_formed(&format!(
                    "Expected identifier for {word}-alias"
                )));
            }
            at += 2;
        }
        Ok(())
    }

    /// The aliases a FROM source may carry: `AS` or a bare name, then `AT`
    /// and `BY` names, each refused like the first (measured 2026-11-02 with
    /// `AT x` and `BY x` after the table). `AT` and `BY` need a name after
    /// them, a quoted one included; anything else, the end of the statement
    /// included, is a syntax error that names the keyword in upper case
    /// (measured 2026-11-23: `AT 1`, `at 1`, `AT @x` and `AT` at the end are
    /// "Expected identifier for AT-alias", `BY 1` and `BY` at the end "...
    /// BY-alias", and `AT "x"` is an alias).
    /// An alias on the table comes ahead of the table name rule (measured
    /// 2026-11-02 with and without `AS`).
    fn source_aliases(&mut self) -> PResult<()> {
        self.optional_alias()?;
        self.refuse_at_sign_alias()?;
        for word in ["AT", "BY"] {
            if self.is_keyword(word) {
                if !self.name_follows() {
                    return Err(ParseError::well_formed(&format!(
                        "Expected identifier for {word}-alias"
                    )));
                }
                self.bump();
                self.bump();
                self.defer(ALIASING);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
