// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Paths and operands: the signs and arithmetic of an operand and the term it starts with.

use super::condition::is_word;
use super::limits::Nest;
use super::{LITERAL_ROOT, PResult, ParseError, Parser, forms, terms};
use crate::expression::list_index_range_refusal;
use crate::partiql::ast::{ArithOp, Operand, Path, PathStep};
use crate::partiql::lexer::{Token, TokenKind, WordClass, is_function_keyword, word_class};
use crate::types::AttributeValue;

/// The path that stands for an EXISTS read as an operand.
const EXISTS_STAND_IN: &str = "EXISTS";

/// The syntax error of a SET or REMOVE target whose brackets hold a path or
/// a parameter (measured 2026-11-06).
const NOT_A_SIMPLE_PATH: &str = "Invalid path component for simple path";

/// How what brackets in a path hold is answered, by where the path is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Brackets {
    /// In a condition, a value, the select list and the arguments of a call:
    /// a content that is not a list index or a map member is refused once
    /// the statement parses, at its first token.
    Refused,
    /// In a SET or REMOVE target: as [`Brackets::Refused`], except that
    /// brackets that hold a path, a parameter or an expression are a syntax
    /// error (measured 2026-11-06: `SET m[k.j] = 1`, `m[k[0]]`, `m['k'.x]`,
    /// `m[?]`, `m[[1]]`, `m[{'a': 1}]`, `m[<<1>>]`, `m[*]`, `m[- k]`, `m[NOT
    /// a]`, `m[f(x)]`, `m[a = 1]` and `m[k + 1]`, and the same REMOVEs; see
    /// [`Parser::expression_in_a_target_here`]). The error comes once the
    /// brackets close, ahead of anything after them in the statement
    /// (measured 2026-11-06: with the SET value missing, with `=` missing,
    /// with a bracket left open in a later target and with a WHERE that
    /// ends in `=`), and ahead of a refusal found before the target (an
    /// alias on the table, a number in an earlier SET value).
    Target,
    /// In an ORDER BY term: nothing in brackets is refused, only read as an
    /// expression (see [`Parser::expression_in_brackets`]), and the engine
    /// refuses the path for its steps (measured 2026-11-06: `ORDER BY m[?]`,
    /// `m[1.5]`, `m['']`, `m[-1]`, `m[true]`, `m[MISSING]`, `m[(1)]`, `m[*]`,
    /// `m[f(x)]`, `m[k + 1]`, `m[[1]]`, `m[<<1>>]`, ``m[`1`]``, `m[{'a':
    /// 1}]`, `m[k.j]` and `m[k[0]]` get "Argument to ORDER BY must be of
    /// type VariableReference", and with no WHERE the refusal of that).
    OrderBy,
    /// Inside an inner bracket, that is a bracket of a path that is itself
    /// in brackets: the path in the outer brackets is refused first, so
    /// what an inner bracket holds is only read, as an expression (see
    /// [`Parser::expression_in_brackets`]).
    Inner,
}

/// For each token, the token after the signed number that starts there (the
/// number and the parentheses round it, see [`Parser::signed_number`]), or
/// `None` where no signed number starts. One pass from the end decides it
/// for every token, so a run of parentheses is not read again at each level.
pub(super) fn signed_number_ends(tokens: &[Token]) -> Vec<Option<usize>> {
    let mut ends = vec![None; tokens.len() + 1];
    for (i, token) in tokens.iter().enumerate().rev() {
        ends[i] = match token.kind {
            TokenKind::Number(_) => Some(i + 1),
            TokenKind::Plus | TokenKind::Minus => ends[i + 1],
            TokenKind::LParen => ends[i + 1]
                .filter(|&end| matches!(tokens.get(end).map(|t| &t.kind), Some(TokenKind::RParen)))
                .map(|end| end + 1),
            _ => None,
        };
    }
    ends
}

/// A number literal with the signs written before it folded in (see
/// [`Parser::signed_number`]).
pub(super) struct SignedNumber {
    /// The number's text, with a `-` when the signs negate it.
    pub text: String,
    /// The `line:column:length` span of the number itself.
    pub at: String,
    /// Whether the number is a zero written with a decimal point or an
    /// exponent and a minus sign is among the signs before it (see
    /// `number::is_zero_decimal`).
    pub negative_zero: bool,
}

impl Parser {
    // --- paths ---

    /// An empty quoted name in a path is refused once the statement parses
    /// (measured 2026-11-02 in a condition, as the path and as a step).
    fn refuse_empty_component(&mut self, name: &str) {
        if name.is_empty() {
            self.defer("Path component cannot be an empty string");
        }
    }

    pub(super) fn path(&mut self) -> PResult<Path> {
        let root = match &self.peek().kind {
            TokenKind::Ident(s)
                if matches!(word_class(s), WordClass::Name | WordClass::Literal) =>
            {
                let s = s.clone();
                self.bump();
                s
            }
            TokenKind::QuotedIdent(s) => {
                let s = s.clone();
                self.bump();
                self.refuse_empty_component(&s);
                s
            }
            _ => return Err(self.term_error()),
        };
        self.path_steps(Path {
            root,
            steps: Vec::new(),
        })
    }

    /// The steps after `path`: `.name` and what brackets hold (see
    /// [`Parser::bracket_step`]), as many as follow.
    pub(super) fn path_steps(&mut self, mut path: Path) -> PResult<Path> {
        loop {
            if self.eat(&TokenKind::Dot) {
                match &self.peek().kind {
                    TokenKind::QuotedIdent(s) => {
                        let s = s.clone();
                        self.bump();
                        self.refuse_empty_component(&s);
                        path.steps.push(PathStep::Attribute(s));
                    }
                    TokenKind::Ident(s) if word_class(s) == WordClass::Name => {
                        let s = s.clone();
                        self.bump();
                        path.steps.push(PathStep::Attribute(s));
                    }
                    TokenKind::Star => {
                        return Err(ParseError::new(format!(
                            "Unexpected path component at {}",
                            self.span()
                        )));
                    }
                    // A reserved word (measured 2026-11-02 with `inner`), or
                    // anything else that is not a name, after a dot.
                    _ => return Err(ParseError::well_formed("Invalid path dot component")),
                }
            } else if self.eat(&TokenKind::LBracket) {
                let (step, in_a_target) = self.bracket_step()?;
                // (measured 2026-11-05: `m['k'`, `m[k`, `m['k' 'j']` and `m[k
                // j]`; a bracket left open wins over a refusal of what it
                // holds, as `m[-1` and `m[k.j` show)
                if !self.eat(&TokenKind::RBracket) {
                    self.note_unread_operator();
                    return Err(ParseError::well_formed("Expected RIGHT_BRACKET"));
                }
                if !in_a_target && self.brackets == Brackets::Target {
                    return Err(ParseError::well_formed(NOT_A_SIMPLE_PATH));
                }
                path.steps.push(step);
            } else {
                break;
            }
        }
        Ok(path)
    }

    /// What a pair of brackets after a path holds, with the current token
    /// after the `[`, and whether a SET or REMOVE target may hold it (see
    /// [`Brackets::Target`]). A number is a list index. A string, a quoted
    /// name or a name is a map member, as after a dot (measured 2026-11-05:
    /// `m['k']`, `m["k"]` and `m[k]` read as `m.k` in a condition, a SET
    /// target, a REMOVE, a SET value and the select list, and `m['my key']`
    /// names a member a dot cannot). A path is refused at its first token,
    /// however deep its own brackets nest (see [`Parser::path_in_brackets`]).
    /// A reserved word there is a syntax error. Anything else parses and is
    /// refused once the statement parses, at its first token (measured
    /// 2026-11-05: `m[?]`, `m[1.5]`, `m[true]` and `m[-1.5]`, at the
    /// number); a minus before a whole number, or a whole number above
    /// 2147483647, is refused as an index out of range (measured 2026-11-17:
    /// `l[2147483648]` in a condition, a SET target and the select list, and
    /// `l[2147483647]` parses), and empty brackets are a syntax error
    /// (measured 2026-11-06: `m[]` in a condition, a SET target and ORDER
    /// BY). The step returned for a refused content stands for it and is
    /// never used. In an inner bracket and in an ORDER BY term the content is
    /// only read (see [`Brackets`]).
    fn bracket_step(&mut self) -> PResult<(PathStep, bool)> {
        let at = self.span();
        if self.path_starts_here() {
            self.bump();
            self.path_in_brackets(&at)?;
            return Ok((PathStep::Index(0), false));
        }
        match self.brackets {
            Brackets::Inner | Brackets::OrderBy => {
                self.inner_bracket()?;
                return Ok((PathStep::Index(0), true));
            }
            Brackets::Target if self.expression_in_a_target_here() => {
                self.inner_bracket()?;
                return Ok((PathStep::Index(0), false));
            }
            Brackets::Refused | Brackets::Target => {}
        }
        match self.peek().kind.clone() {
            TokenKind::Number(n) => {
                self.bump();
                match n.parse::<usize>() {
                    Ok(index) if i32::try_from(index).is_ok() => Ok((PathStep::Index(index), true)),
                    _ if n.bytes().all(|b| b.is_ascii_digit()) => {
                        // Named without its leading zeros (measured 2026-12-13: `l[02147483648]`).
                        let index = n.trim_start_matches('0');
                        self.defer_bracket(&format!("{} at {at}", list_index_range_refusal(index)));
                        Ok((PathStep::Index(0), true))
                    }
                    _ => Ok(self.refuse_bracket(&at)),
                }
            }
            TokenKind::String(name) | TokenKind::QuotedIdent(name) => {
                self.bump();
                if name.is_empty() {
                    self.defer_bracket("Path component cannot be an empty string");
                }
                Ok((PathStep::Attribute(name), true))
            }
            TokenKind::Ident(word) => match word_class(&word) {
                WordClass::Name => {
                    self.bump();
                    Ok((PathStep::Attribute(word), true))
                }
                WordClass::Literal => {
                    self.bump();
                    Ok(self.refuse_bracket(&at))
                }
                WordClass::Operator => Err(ParseError::well_formed("Unexpected operator")),
                WordClass::Keyword | WordClass::Special => {
                    Err(ParseError::well_formed("Unexpected term"))
                }
            },
            TokenKind::Minus if matches!(self.nth_kind(1), Some(TokenKind::Number(_))) => {
                self.bump();
                let at = self.span();
                let TokenKind::Number(n) = self.bump().kind else {
                    unreachable!("a number follows the minus");
                };
                if n.bytes().all(|b| b.is_ascii_digit()) {
                    self.defer_bracket(&format!(
                        "{} at {at}",
                        list_index_range_refusal(&format!("-{n}"))
                    ));
                    Ok((PathStep::Index(0), true))
                } else {
                    Ok(self.refuse_bracket(&at))
                }
            }
            TokenKind::Param => {
                self.bump();
                self.take_param_index();
                let (step, _) = self.refuse_bracket(&at);
                Ok((step, false))
            }
            TokenKind::RBracket => Err(ParseError::well_formed("Unexpected term")),
            _ => Err(ParseError::new(format!(
                "Unexpected path component at {at}"
            ))),
        }
    }

    /// Whether what the brackets of a SET or REMOVE target hold, from the
    /// current token, is an expression the target may not hold (see
    /// [`Brackets::Target`]): a list, a map, a bag, a wildcard, a sign or an
    /// operator word before a value, or a name, a string, a number, a
    /// literal word or a parameter with more of an expression after it
    /// (measured 2026-11-06: `m['k' + 1]` and `m[1 + 1]`).
    fn expression_in_a_target_here(&self) -> bool {
        let closes = matches!(self.nth_kind(1), Some(TokenKind::RBracket));
        match &self.peek().kind {
            TokenKind::LBracket | TokenKind::LBrace | TokenKind::LDoubleAngle | TokenKind::Star => {
                true
            }
            TokenKind::Minus => !matches!(self.nth_kind(1), Some(TokenKind::Number(_))),
            TokenKind::String(_)
            | TokenKind::QuotedIdent(_)
            | TokenKind::Number(_)
            | TokenKind::Param => !closes,
            TokenKind::Ident(word) => match word_class(word) {
                WordClass::Operator => true,
                WordClass::Name | WordClass::Literal => !closes,
                WordClass::Keyword | WordClass::Special => false,
            },
            _ => false,
        }
    }

    /// Refuse what brackets hold, at the span `at`, once the statement
    /// parses. The step returned stands for it and is never used.
    fn refuse_bracket(&mut self, at: &str) -> (PathStep, bool) {
        self.defer_bracket(&format!("Unexpected path component at {at}"));
        (PathStep::Index(0), true)
    }

    /// Keep the refusal of what brackets hold, except in an ORDER BY term
    /// (see [`Brackets::OrderBy`]).
    fn defer_bracket(&mut self, refusal: &str) {
        if self.brackets != Brackets::OrderBy {
            self.defer(refusal);
        }
    }

    /// Whether a path starts at the current token: a name, a string or a
    /// quoted name with a dot or a bracket after it.
    fn path_starts_here(&self) -> bool {
        let first = match &self.peek().kind {
            TokenKind::String(_) | TokenKind::QuotedIdent(_) => true,
            TokenKind::Ident(word) => word_class(word) == WordClass::Name,
            _ => false,
        };
        first && matches!(self.nth_kind(1), Some(TokenKind::Dot | TokenKind::LBracket))
    }

    /// A path in brackets, with its first component read, at the span
    /// `at`. The service refuses it at that component, whatever follows and
    /// however deep the brackets of the path nest (measured 2026-11-05 and
    /// 2026-11-06: `m[k.j]`, `m[k[0]]`, `m['k'.x]`, `m[k.*]`, `m[k['']]`,
    /// `m[k[-1]]`, `m[k[?]]`, `m[k[1 + 1]]`, `m[''[k]]` and `m[` followed by
    /// 1, 10, 1000 and 2700 levels of `k[` are refused at the first token in
    /// the outer brackets, in a condition, a SET value, the select list and
    /// the arguments of a call). So the refusal is kept first, and the rest
    /// of the path is read without being built (see
    /// [`Parser::rest_of_path_in_brackets`]).
    fn path_in_brackets(&mut self, at: &str) -> PResult<()> {
        self.refuse_bracket(at);
        self.rest_of_path_in_brackets()
    }

    /// The rest of a path in brackets after its first component: its steps,
    /// and those of the paths its own brackets hold, read in a loop rather
    /// than by recursion, so that how deep the brackets nest costs no stack.
    /// `paths` counts the brackets whose path is being read. What an inner
    /// bracket holds that is not a path, and what follows a path in an inner
    /// bracket, are read as an expression (see
    /// [`Parser::expression_in_brackets`]); so is what follows the path
    /// itself where brackets are only read (see [`Brackets`]).
    fn rest_of_path_in_brackets(&mut self) -> PResult<()> {
        let inner = self.brackets != Brackets::Refused;
        let mut paths = 0usize;
        loop {
            if self.eat(&TokenKind::Dot) {
                // (measured 2026-11-06: `m[k.*]` is refused at the `k`, and
                // `m[k.select]` is "Invalid path dot component")
                match &self.peek().kind {
                    TokenKind::QuotedIdent(_) | TokenKind::Star => {}
                    TokenKind::Ident(word) if word_class(word) == WordClass::Name => {}
                    _ => return Err(ParseError::well_formed("Invalid path dot component")),
                }
                self.bump();
            } else if self.eat(&TokenKind::LBracket) {
                if self.path_starts_here() {
                    self.bump();
                    paths += 1;
                    continue;
                }
                self.inner_bracket()?;
                if !self.eat(&TokenKind::RBracket) {
                    return Err(ParseError::well_formed("Expected RIGHT_BRACKET"));
                }
            } else if paths > 0 || inner {
                if !matches!(self.peek().kind, TokenKind::RBracket) {
                    self.expression_in_brackets(true)?;
                }
                if paths == 0 {
                    return Ok(());
                }
                if !self.eat(&TokenKind::RBracket) {
                    return Err(ParseError::well_formed("Expected RIGHT_BRACKET"));
                }
                paths -= 1;
            } else {
                return Ok(());
            }
        }
    }

    /// What an inner bracket holds that is not a path: a wildcard (measured
    /// 2026-11-06: `m[k[*]]` is refused at the `k`) or an expression.
    fn inner_bracket(&mut self) -> PResult<()> {
        if self.eat(&TokenKind::Star) {
            return Ok(());
        }
        self.expression_in_brackets(false)
    }

    /// What brackets hold, read as the service reads it, as an expression,
    /// which may be a condition, where nothing in it is refused: in an inner
    /// bracket, where the path around it is refused first, in an ORDER BY
    /// term and in a target that may not hold it (see [`Brackets`]).
    /// Measured 2026-11-06: in `m[k[...]]`, a call, a list, a bag, a map, a
    /// sign, `a = 1`, `a AND b`, `NOT a`, `a BETWEEN 1 AND 2`, `a IN [1]`, `a
    /// IS NULL`, `a LIKE 'x'`, `1 + 1`, `2 * 3`, `'a' || 'b'` and the same
    /// after a path with steps (`j.x = 1`, `j[0] + 1`, `j.x IS MISSING`) are
    /// refused at the `k`; `'a' 'b'`, `1 2`, `1, 2`, `j.x y` and `j.x (y)`
    /// are "Expected RIGHT_BRACKET"; `(`, `)`, `,`, `;`, CASE, FROM, `j.x =`
    /// and nothing are "Unexpected term". So only a syntax error in the
    /// expression is an answer: what the expression's walk finds is dropped,
    /// and the state the parse keeps for the statement is put back.
    /// `after_path` is set when the expression starts with a path that has
    /// been read (see [`Parser::condition_after_path`]). The expression
    /// nests as an operand does.
    fn expression_in_brackets(&mut self, after_path: bool) -> PResult<()> {
        let found = std::mem::take(&mut self.found);
        let in_where = std::mem::replace(&mut self.in_where, true);
        let brackets = std::mem::replace(&mut self.brackets, Brackets::Inner);
        let groups = self.bracket_groups.replace(self.nesting.groups());
        let (operators, refusals) = (self.operators, self.operator_refusals);
        let (after_not, bare_left) = (self.after_not, self.bare_left);
        let read = self.nested(Nest::Operand, |p| {
            if after_path {
                p.condition_after_path()
            } else {
                p.or_expr().map(drop)
            }
        });
        self.found = found;
        self.in_where = in_where;
        self.brackets = brackets;
        self.bracket_groups = groups;
        self.operators = operators;
        self.operator_refusals = refusals;
        self.after_not = after_not;
        self.bare_left = bare_left;
        read
    }

    // --- operands ---

    /// A condition takes no arithmetic: the service refuses any operator in
    /// it once the statement parses (measured 2026-11-02 with `+`, `-`, `%`,
    /// `/` and `||`, between numbers and on a path). The walk meets the
    /// operator before the operands the current part has read (see [`walk`]).
    pub(super) fn refuse_condition_operator(&mut self, op: &str) {
        if self.in_where {
            self.operator_refusals += 1;
            self.walk_operator(format!(
                "Unsupported operator in Condition Expression. Operator: {op}"
            ));
        }
    }

    /// An operand, one part of the walk of a condition (see [`walk`]).
    pub(super) fn operand(&mut self) -> PResult<Operand> {
        let before = self.walk_part();
        let operand = self.nested(Nest::Operand, Self::operand_unnested);
        self.end_walk_part(before);
        operand
    }

    fn operand_unnested(&mut self) -> PResult<Operand> {
        let left = self.operand_atom()?;
        self.operand_tail(left)
    }

    /// Note an operator that the parser does not read, after an operand or
    /// a literal in a SET value, where the parse stops: a `+` or `-` after
    /// one `+` or `-`; `*`, `/`, `%`, `||`, a comparison, AND, OR, IN,
    /// BETWEEN or LIKE after an operand, and NOT before IN, LIKE or
    /// BETWEEN; any of them after a member of a list, a map or a bag, a
    /// literal in parentheses or a path index. The service reads such an
    /// operator when an operand follows it, and a BETWEEN when an AND
    /// follows it before the SET and REMOVE clauses end. Otherwise it gives
    /// its own syntax error. Measured 2026-12-16 after a held SET call
    /// refusal with `y + 1 + 1`, `y * 2`, `y || 'a'`, the six comparisons,
    /// `y AND z`, `y IN [1]`, `y NOT IN [1]`, `y BETWEEN 1 AND 2`,
    /// `[y + 1]`, `{'k': y < 1}`, `<<1 + 1 + 1>>` and `y[0 + 1]`, and with
    /// `y *`, `y AND`, `y IN`, `y BETWEEN 1`, `[y +]` and `{'k': y <}`
    /// (#887, see [`Parser::note_unread_value`]).
    pub(super) fn note_unread_operator(&mut self) {
        let word = |i: usize, words: &[&str]| words.iter().any(|w| is_word(self.tokens.get(i), w));
        let at = self.pos
            + usize::from(
                word(self.pos, &["NOT"]) && word(self.pos + 1, &["IN", "LIKE", "BETWEEN"]),
            );
        let operator = matches!(
            self.tokens[at].kind,
            TokenKind::Plus
                | TokenKind::Minus
                | TokenKind::Star
                | TokenKind::Slash
                | TokenKind::Percent
                | TokenKind::Concat
                | TokenKind::Eq
                | TokenKind::Ne
                | TokenKind::Lt
                | TokenKind::Le
                | TokenKind::Gt
                | TokenKind::Ge
        ) || word(at, &["AND", "OR", "IN", "LIKE"])
            || word(at, &["BETWEEN"])
                && (at + 1..self.tokens.len())
                    .take_while(|&i| !self.clauses_end_at(i))
                    .any(|i| word(i, &["AND"]));
        let operand = !self.clauses_end_at(at + 1)
            && !matches!(
                self.tokens.get(at + 1).map(|t| &t.kind),
                Some(
                    TokenKind::RParen
                        | TokenKind::RBracket
                        | TokenKind::RBrace
                        | TokenKind::RDoubleAngle
                        | TokenKind::Comma
                )
            );
        if operator && operand {
            self.note_unread_value();
        }
    }

    /// Whether the SET and REMOVE clauses end at token `i`: at a clause
    /// keyword that can follow them, a semicolon or the end of the
    /// statement.
    fn clauses_end_at(&self, i: usize) -> bool {
        matches!(
            self.tokens.get(i).map(|t| &t.kind),
            None | Some(TokenKind::Eof | TokenKind::Semicolon)
        ) || ["WHERE", "SET", "REMOVE", "RETURNING"]
            .iter()
            .any(|w| is_word(self.tokens.get(i), w))
    }

    /// The arithmetic after `left`, the first term of an operand, if any.
    pub(super) fn operand_tail(&mut self, left: Operand) -> PResult<Operand> {
        if matches!(self.peek().kind, TokenKind::Plus | TokenKind::Minus) {
            let op = if matches!(self.peek().kind, TokenKind::Plus) {
                ArithOp::Add
            } else {
                ArithOp::Sub
            };
            self.refuse_condition_operator(if op == ArithOp::Add { "+" } else { "-" });
            self.count_value_operator();
            self.bump();
            self.require_rhs()?;
            self.open_operators += 1;
            let right = self.operand_atom();
            self.open_operators -= 1;
            let right = right?;
            self.note_arithmetic(&left, &right);
            self.note_unread_operator();
            return Ok(Operand::Arith(Box::new(left), op, Box::new(right)));
        }
        // `*`, `/`, `%` and `||` in a condition read like `+` and `-`.
        // Elsewhere they are not measured: `/`, `%` and `||` keep the answer
        // they had when they did not lex, and `*` is left for the caller. In
        // a SET value the parse stops at each of them, and at the other
        // operators that [`Parser::note_unread_operator`] names.
        self.note_unread_operator();
        let op = match self.peek().kind {
            TokenKind::Star if self.in_where => "*",
            TokenKind::Slash => "/",
            TokenKind::Percent => "%",
            TokenKind::Concat => "||",
            _ => return Ok(left),
        };
        if !self.in_where {
            return Err(ParseError::well_formed(""));
        }
        self.refuse_condition_operator(op);
        self.bump();
        self.require_rhs()?;
        self.operand_atom()?;
        Ok(left)
    }

    /// A number literal with any number of leading signs (`-7.3`, `+5`,
    /// `- .5`, `- -7`), and in any number of parentheses with signs before
    /// and inside them (measured 2026-11-05: `-(5)` and `- (5)` are -5,
    /// `-(-(5))` is 5, `(-0)` is 0): the service folds the signs into the
    /// number. Returns `None`, consuming nothing, when no number follows the
    /// signs and parentheses or the parentheses do not close right after it.
    /// The run is read in a loop, so its length costs no stack, and where it
    /// ends is decided once for the statement (see [`signed_number_ends`]).
    pub(super) fn signed_number(&mut self) -> Option<SignedNumber> {
        let end = self.signed_number_ends[self.pos]?;
        let mut negative = false;
        let mut minus = false;
        while !matches!(self.peek().kind, TokenKind::Number(_)) {
            if matches!(self.peek().kind, TokenKind::Minus) {
                negative = !negative;
                minus = true;
            }
            self.bump();
        }
        let at = self.span();
        let TokenKind::Number(n) = self.bump().kind else {
            unreachable!("the loop stops on a number");
        };
        self.pos = end;
        let negative_zero = minus && crate::partiql::number::is_zero_decimal(&n);
        let text = if negative {
            match n.strip_prefix('-') {
                Some(positive) => positive.to_owned(),
                None => format!("-{n}"),
            }
        } else {
            n
        };
        Some(SignedNumber {
            text,
            at,
            negative_zero,
        })
    }

    fn operand_atom(&mut self) -> PResult<Operand> {
        if let Some(number) = self.signed_number() {
            self.note_number(&number, LITERAL_ROOT);
            return self
                .literal_steps(Operand::Literal(AttributeValue::N(number.text)), &number.at);
        }
        // A sign before anything but a number is an operator with one
        // operand, refused once the statement parses (measured 2026-11-02:
        // `-n` in a condition names the operator, as a SET value it counts
        // the operands, and 4000 `+` before a name get the answer one does).
        // In a run of signs the one next to the operand is named.
        let mut sign = None;
        while let TokenKind::Plus | TokenKind::Minus = self.peek().kind {
            sign = Some(if matches!(self.peek().kind, TokenKind::Plus) {
                "+"
            } else {
                "-"
            });
            self.bump();
        }
        let at = self.span();
        let Some(op) = sign else {
            return self.unsigned_atom(&at);
        };
        // The sign is an operator of its own in the walk, met before its
        // operand.
        let before = self.walk_part();
        let inner = self.unsigned_atom(&at);
        if inner.is_ok() {
            if self.in_where {
                self.refuse_condition_operator(op);
            } else {
                self.defer_sign(&format!(
                    "Incorrect number of operands for operator or function; operator or function: {op}, number of operands: 1"
                ));
            }
        }
        self.end_walk_part(before);
        inner
    }

    /// An operand in parentheses, with the current token on the `(`. The
    /// parentheses only group what they hold (measured 2026-11-05: `pk =
    /// ('a')`, `pk = (?)`, `SET x = (a + 1)`, `SET x = (a) + 1` and
    /// `begins_with((sk), 'b')` run as written without them), a path in them
    /// takes the steps after them (measured 2026-11-05: `(m).k = 1` and
    /// `(m)['k'] = 1` read `m.k`), and a literal followed by steps is
    /// refused at the literal. A comma of their own makes a list (measured
    /// 2026-11-05: `SET x = ('a', 'b')` stores a list). The parentheses nest
    /// as a group and not as an operand: the service reads 1001 levels of
    /// them round a name, a string and a SET value (measured 2026-11-24).
    fn operand_in_parentheses(&mut self) -> PResult<Operand> {
        if self.list_in_parentheses_ahead() {
            let list = self.list_in_parentheses(LITERAL_ROOT)?;
            return Ok(Operand::Literal(AttributeValue::L(list)));
        }
        let open = self.pos;
        self.bump();
        let inner = self.nested(Nest::Group, |p| {
            // One part of the walk of a condition, as an operand is (see
            // [`Parser::operand`]).
            let before = p.walk_part();
            let inner = p.operand_unnested();
            p.end_walk_part(before);
            inner
        })?;
        // (measured 2026-11-05: `a = (1` and `pk = ('a'`)
        if !self.eat(&TokenKind::RParen) {
            return Err(ParseError::well_formed("Expected RIGHT_PAREN"));
        }
        self.steps_after_group(inner, open)
    }

    /// The `line:column:length` span of the first token inside the group
    /// that opens at token `open`, past any `(` of groups inside it.
    pub(super) fn inner_span(&self, open: usize) -> String {
        self.tokens[open..]
            .iter()
            .find(|t| t.kind != TokenKind::LParen)
            .map(|t| format!("{}:{}:{}", t.line, t.column, t.length))
            .unwrap_or_default()
    }

    /// The operand a group that opens at token `open` holds, with the path
    /// steps written after the group: a path takes them (measured
    /// 2026-11-05: `(m).k` and `(m)['k']` read `m.k`), and a literal is
    /// refused for them at its first token (measured 2026-11-05: `('x').y`
    /// names the `'x'`).
    pub(super) fn steps_after_group(&mut self, operand: Operand, open: usize) -> PResult<Operand> {
        match operand {
            Operand::Path(path) => Ok(Operand::Path(self.path_steps(path)?)),
            literal @ Operand::Literal(_) if matches!(self.peek().kind, TokenKind::Dot) => {
                let at = self.inner_span(open);
                self.literal_steps(literal, &at)
            }
            other => Ok(other),
        }
    }

    /// An operand that does not start with a sign, at the span `at`.
    fn unsigned_atom(&mut self, at: &str) -> PResult<Operand> {
        // Outside a transaction an EXISTS is read where the service reads one:
        // as the first operand of a bare term (see `bare_term`) and inside
        // another EXISTS.
        let first = std::mem::take(&mut self.exists_operand);
        if self.outside_transaction && (first || self.in_exists) && self.at_exists_statement() {
            return self.exists_operand_read(first);
        }
        match self.peek().kind.clone() {
            TokenKind::LParen => self.operand_in_parentheses(),
            // A backtick literal parses and is refused at its position, by
            // its Ion type (measured 2026-11-02 with an integer).
            TokenKind::Ion(text) => {
                self.bump();
                self.defer(&format!(
                    "Ion Literals are not supported: {} under key root at {at}",
                    terms::ion_type_name(&text)
                ));
                Ok(Operand::Literal(AttributeValue::Null))
            }
            TokenKind::Param => {
                self.bump();
                let index = self.take_param_index();
                self.walk_parameter(index);
                Ok(Operand::Parameter(index))
            }
            TokenKind::String(s) => {
                self.bump();
                self.literal_steps(Operand::Literal(AttributeValue::S(s)), at)
            }
            TokenKind::LBrace => Ok(Operand::Literal(AttributeValue::M(
                self.map_literal(LITERAL_ROOT)?,
            ))),
            TokenKind::LBracket => Ok(Operand::Literal(AttributeValue::L(
                self.list_literal(LITERAL_ROOT)?,
            ))),
            TokenKind::LDoubleAngle => Ok(Operand::Literal(self.bag_literal(LITERAL_ROOT)?)),
            TokenKind::Ident(name) => {
                let lname = name.to_ascii_lowercase();
                let literal = match lname.as_str() {
                    "true" => Some(AttributeValue::Bool(true)),
                    "false" => Some(AttributeValue::Bool(false)),
                    "null" => Some(AttributeValue::Null),
                    _ => None,
                };
                if let Some(value) = literal {
                    self.bump();
                    return self.literal_steps(Operand::Literal(value), at);
                }
                // (measured 2026-11-02: as a comparison operand and as the
                // argument of attribute_exists, ahead of the table lookup).
                // The rest is read as a name, so a syntax error after it wins.
                if lname == "missing" && self.in_where {
                    self.defer("MISSING must be compared using IS operator");
                    return Ok(Operand::Path(self.path()?));
                }
                // function call vs path
                let call = matches!(
                    self.tokens.get(self.pos + 1).map(|t| &t.kind),
                    Some(TokenKind::LParen)
                );
                let class = word_class(&name);
                let callable = class == WordClass::Name
                    || (class == WordClass::Keyword && is_function_keyword(&name));
                if call && callable {
                    self.count_operator();
                    let at = self.span();
                    let refusal = if self.in_where {
                        forms::where_function_refusal(&lname, &at)
                    } else {
                        None
                    };
                    if lname == "count" && matches!(self.nth_kind(2), Some(TokenKind::Star)) {
                        self.note_unread_value();
                    }
                    self.bump();
                    // In a condition an argument may hold a LIKE (see
                    // [`Parser::argument_with_like`]).
                    let argument: fn(&mut Self) -> PResult<Operand> = if self.in_where {
                        Self::argument_with_like
                    } else {
                        Self::operand
                    };
                    self.open_operators += 1;
                    let args = self.arguments(argument);
                    self.open_operators -= 1;
                    let args = args?;
                    // The walk meets a call's arguments before its name
                    // (measured 2026-11-02: `foo(1e126)` is refused for the
                    // number, `foo(1 + 1)` for the `+`).
                    if let Some(refusal) = refusal {
                        self.defer(&refusal);
                    }
                    Ok(Operand::Function(lname, args))
                } else if matches!(class, WordClass::Name | WordClass::Literal) {
                    // `missing` outside a condition is read as a name.
                    Ok(Operand::Path(self.path()?))
                } else {
                    self.reserved_word_term()
                }
            }
            TokenKind::QuotedIdent(_) => Ok(Operand::Path(self.path()?)),
            _ => Err(self.term_error()),
        }
    }

    /// A nested `EXISTS(SELECT ...)` as an operand: read in full, so a syntax
    /// error in it comes first, and then stood for by a path of its own, which
    /// takes the steps and the operators a path takes (measured 2026-12-24:
    /// `E[a]`, `E.a[0]`, `E['a']`, `E IS MISSING` answer the EXISTS text).
    fn exists_operand_read(&mut self, bare: bool) -> PResult<Operand> {
        if bare {
            self.bare_exists()?;
        } else {
            self.exists_statement()?;
        }
        let stand_in = Path {
            root: EXISTS_STAND_IN.to_owned(),
            steps: Vec::new(),
        };
        Ok(Operand::Path(self.path_steps(stand_in)?))
    }

    /// Path steps after a literal: the statement parses, and the path is
    /// refused at the literal (measured 2026-11-02: `pk = 1.2.e3` is
    /// "Unexpected path component at" the `1.2`, and `1.2.` and `1.2..3` are
    /// "Invalid path dot component").
    fn literal_steps(&mut self, literal: Operand, at: &str) -> PResult<Operand> {
        if !matches!(self.peek().kind, TokenKind::Dot) {
            return Ok(literal);
        }
        while self.eat(&TokenKind::Dot) {
            match &self.peek().kind {
                TokenKind::QuotedIdent(_) => {}
                TokenKind::Ident(s) if word_class(s) == WordClass::Name => {}
                _ => return Err(ParseError::well_formed("Invalid path dot component")),
            }
            self.bump();
        }
        self.defer(&format!("Unexpected path component at {at}"));
        Ok(literal)
    }
}
