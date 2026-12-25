// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The predicates that follow an operand in a condition: `IN`, `BETWEEN`,
//! `LIKE` and their `NOT` forms, and `IS`; and what may follow a predicate.

use super::limits::TOO_DEEP;
use super::{IN_OPERANDS, IS_LEFT_SIDE, LITERAL_ROOT, Nest, PResult, ParseError, Parser, forms};
use crate::partiql::ast::{CompareOp, Operand, Path, PathStep, TypeName, WhereExpr};
use crate::partiql::lexer::{Token, TokenKind, WordClass, is_function_keyword, word_class};
use crate::partiql::operand_types::{ordering_fault, statement_call_fault};
use crate::types::AttributeValue;

/// For each token, whether it opens a bracket, a brace, a parenthesis or a
/// bag that holds a comma of its own, outside any of them inside it. One pass
/// over the statement decides it for every group, so the parse of nested
/// groups stays linear in their depth.
pub(super) fn lists(tokens: &[Token]) -> Vec<bool> {
    let mut lists = vec![false; tokens.len()];
    let mut open = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        match token.kind {
            TokenKind::LParen
            | TokenKind::LBracket
            | TokenKind::LBrace
            | TokenKind::LDoubleAngle => open.push(i),
            TokenKind::RParen
            | TokenKind::RBracket
            | TokenKind::RBrace
            | TokenKind::RDoubleAngle => {
                open.pop();
            }
            TokenKind::Comma => {
                if let Some(&at) = open.last() {
                    lists[at] = true;
                }
            }
            _ => {}
        }
    }
    lists
}

impl Parser {
    /// `<operand> NOT IN ...` and `NOT BETWEEN ...`, with the current token on
    /// the NOT: the predicate after the NOT, negated. The NOT counts as an
    /// operator of its own (measured 2026-11-02: `a NOT IN [1]` and `a NOT
    /// BETWEEN 1 AND 2` count two operators and run wherever a condition
    /// does). `NOT LIKE` gets the answers LIKE gets (measured 2026-11-02).
    ///
    /// Before anything else a NOT ends the expression at the operand, and
    /// what encloses it reports the NOT (measured 2026-11-02: `a NOT = 1`,
    /// `a NOT IS MISSING` and `a NOT NOT IN [1]` are a token left over after
    /// the statement, `(a NOT = 1)` a group without its right parenthesis;
    /// measured 2026-11-06: in brackets, `m[k[a NOT = 1]]`, `m[k[j.x NOT]]`,
    /// `m[k[a NOT IS NULL]]`, `SET m[a NOT = 1]` and `ORDER BY m[a NOT = 1]`
    /// are a bracket without its right bracket, also inside a group,
    /// `(m[k[a NOT = 1]] = 1)`, and `m[k[(a NOT = 1)]]` is a group without
    /// its right parenthesis).
    pub(super) fn negated_predicate(&mut self, left: Operand) -> PResult<WhereExpr> {
        let word = match self.tokens.get(self.pos + 1).map(|t| &t.kind) {
            Some(TokenKind::Ident(word)) => word.to_ascii_uppercase(),
            _ => String::new(),
        };
        if !matches!(word.as_str(), "IN" | "BETWEEN" | "LIKE") {
            let reason = if self.bracket_groups == Some(self.nesting.groups()) {
                "Expected RIGHT_BRACKET"
            } else if self.nesting.in_group() {
                "Expected RIGHT_PAREN"
            } else {
                "Unexpected token after expression"
            };
            return Err(ParseError::well_formed(reason));
        }
        self.bump();
        self.count_operator();
        self.bump();
        let predicate = match word.as_str() {
            "IN" => self.in_list(left)?,
            "BETWEEN" => self.between(left)?,
            _ => self.like(left)?,
        };
        self.refuse_repeated_first_operand(&predicate);
        self.after_predicate(WhereExpr::Not(Box::new(predicate)))
    }

    /// Keep the refusal of a comparison, `IN`, `BETWEEN` (with or without
    /// `NOT`) or `contains`, `begins_with` and `attribute_type` whose first
    /// operand is a path that is repeated among the other operands. Measured
    /// on DynamoDB 2026-12-01 for `=`, `IN` and `BETWEEN` on a name (`a =
    /// @a`, `@pk = @pk`, `a IN <<a>>`, `pk IN [@pk]`, `a IN (@a, 2)`, `a
    /// BETWEEN @a AND 2`; `@` reads as the name) and 2026-12-07 for `<>`,
    /// `<`, `>=`, `NOT IN`, `NOT BETWEEN` and the nested paths `a.b` and
    /// `a[0]`, in every statement kind, and 2026-12-08 for every operator
    /// name below and for the three functions. The text is the one the
    /// service gives for search filters, without a prefix. The path is
    /// printed as `[a]`, `[a, b]` or `[a, [0]]`. The operator is named `<>`
    /// for `<>` and `!=`, `<=`, `>`, `IN` for `NOT IN`, `BETWEEN` for `NOT
    /// BETWEEN`, and the function's own name.
    ///
    /// The first fault in the statement is the one reported: a refusal of an
    /// ordering operand (see [`ordering_fault`]) in this predicate or an
    /// earlier one replaces the repeat, and a repeat written first replaces
    /// the operand refusals after it (measured 2026-12-08).
    ///
    /// The three functions taken as an operand of a comparison, `BETWEEN` or
    /// `IN` get the refusal too, ahead of the predicate that takes them
    /// (measured 2026-12-13: `b = contains(a, a)`, `b IN [b, contains(a,
    /// a)]` and `c < contains(a, a)` name `contains`). A call with a fault
    /// of its own (see [`Parser::call_fault`]), taken as an operand or a
    /// `begins_with` or `attribute_type` predicate, is refused for that
    /// fault, and like an ordering operand it replaces a repeat written
    /// after it (measured 2026-12-13: `begins_with(c, 1) AND d = d` and `c =
    /// begins_with(yy, 1) AND b = begins_with(zz, zz)` name `begins_with`
    /// and N; measured 2026-12-14: `begins_with(c, ?)` with an N or a BOOL
    /// parameter, `b = attribute_exists(a, b)`, `b = attribute_exists(1)`,
    /// `b = begins_with(a)`, `b = attribute_type(a, 1)`, `b = size(a, b)`,
    /// `attribute_type(a, 1)`, `attribute_type(a, 'X')` and `attribute_type(a,
    /// ?)` with an N or a BOOL parameter before `b = contains(a, a)`, and
    /// `attribute_type(a, 1) AND d = d`, name their own fault). So does a
    /// call taken as an operand that `statement_call_fault` refuses for an
    /// operand type, ahead of a repeat later in the same predicate (measured
    /// 2026-12-19: `c IN [begins_with(1, c), contains(a, a)]` names
    /// `begins_with` and N).
    pub(super) fn refuse_repeated_first_operand(&mut self, expr: &WhereExpr) {
        if !self.in_where
            || self.found.distinct_operand.is_some()
            || self.found.ordering_fault_first
        {
            return;
        }
        let operands: Vec<&Operand> = match expr {
            WhereExpr::Compare(left, _, right) => vec![left, right],
            WhereExpr::Between(value, low, high) => vec![value, low, high],
            WhereExpr::In(value, items) => std::iter::once(value).chain(items).collect(),
            _ => Vec::new(),
        };
        for operand in operands {
            let Operand::Function(name, args) = operand else {
                continue;
            };
            let args: Vec<&Operand> = args.iter().collect();
            if self.call_fault(name, &args) {
                self.found.ordering_fault_first = true;
                return;
            }
            if matches!(name.as_str(), "begins_with" | "contains" | "attribute_type")
                && let [first, other] = args.as_slice()
            {
                self.keep_repeat(name, first, other == first);
                if self.found.distinct_operand.is_some() {
                    return;
                }
            }
            if statement_call_fault(name, &args, &self.parameter_values, true).is_some() {
                self.found.ordering_fault_first = true;
                return;
            }
        }
        if matches!(expr, WhereExpr::BeginsWith(first, prefix)
                if self.call_fault("begins_with", &[first, prefix]))
            || matches!(expr, WhereExpr::AttributeType(first, other)
                if self.call_fault("attribute_type", &[first, other]))
            || ordering_fault(expr, &self.parameter_values)
        {
            self.found.ordering_fault_first = true;
            return;
        }
        let (operator, first, repeated): (&str, &Operand, bool) = match expr {
            WhereExpr::Compare(first, op, other) => {
                let symbol = match op {
                    CompareOp::Eq => "=",
                    CompareOp::Ne => "<>",
                    CompareOp::Lt => "<",
                    CompareOp::Le => "<=",
                    CompareOp::Gt => ">",
                    CompareOp::Ge => ">=",
                };
                (symbol, first, other == first)
            }
            WhereExpr::In(first, items) => ("IN", first, items.iter().any(|o| o == first)),
            WhereExpr::Between(first, low, high) => (
                "BETWEEN",
                first,
                [low, high].into_iter().any(|o| o == first),
            ),
            WhereExpr::BeginsWith(first, other) => ("begins_with", first, other == first),
            WhereExpr::Contains(first, other) => ("contains", first, other == first),
            WhereExpr::AttributeType(first, other) => ("attribute_type", first, other == first),
            _ => return,
        };
        self.keep_repeat(operator, first, repeated);
    }

    /// Whether a call to a condition function has a fault that the checks of
    /// the condition it is translated into refuse (see
    /// `check_call_operands`): an operand count the function does not take,
    /// an operand of `attribute_exists` or `attribute_not_exists` that is not
    /// a document path, a second operand of `begins_with` or
    /// `attribute_type`, a literal or a parameter, that the function refuses,
    /// or an operand of `size` of type N, BOOL or NULL, a literal, a
    /// parameter or another `size` call, which is checked first (measured
    /// 2026-12-18: `size(1) = 1 AND d = d` and `size(?) = 1 AND d = d` with
    /// a BOOL parameter name `size`). The operand types of `begins_with` and
    /// `attribute_type` are left to the statement checks, which
    /// [`ordering_fault`] asks for, and so is the operand type of a `size`
    /// call written after one of them that those checks refuse, in the same
    /// predicate too (measured 2026-12-18: `begins_with(1, c) AND size(1) =
    /// 1` and `c IN [begins_with(1, c), size(1)]` name `begins_with` in an
    /// `ExecuteTransaction` member).
    ///
    /// In a member of an `ExecuteTransaction` request the fault is the
    /// statement's refusal, without the prefix that names an expression, and
    /// the transaction names the member's position for it (measured
    /// 2026-12-14: an UPDATE member with `b = attribute_exists(1)` alone,
    /// with `b = contains(a, a)` after the call, or followed by a member with
    /// `b = contains(a, a)`, and one with `begins_with(c, 1)` followed by
    /// that member, are each refused for the call in
    /// `TransactStatements[0]`). In `ExecuteStatement` and
    /// `BatchExecuteStatement` the statement checks refuse an operand type or
    /// a type name before the table lookup (see `operand_types`), and the
    /// checks of the condition refuse an operand count or a document path
    /// after it.
    fn call_fault(&mut self, name: &str, args: &[&Operand]) -> bool {
        if !forms::CONDITION_FUNCTIONS.contains(&name) {
            return false;
        }
        if name == "size"
            && let [Operand::Function(inner, inner_args)] = args
            && inner == "size"
            && self.call_fault(inner, &inner_args.iter().collect::<Vec<_>>())
        {
            return true;
        }
        let params = &self.parameter_values;
        let Some(message) = statement_call_fault(name, args, params, name == "size") else {
            self.found.call_type_deferred |=
                statement_call_fault(name, args, params, true).is_some();
            return false;
        };
        // A `size` call of one operand has no fault here but its type.
        if name == "size" && args.len() == 1 {
            if self.found.call_type_deferred {
                return true;
            }
            self.note_size_operand_type(&message);
        }
        if self.refuse_call_faults {
            self.found.call_fault = Some(message);
        }
        true
    }

    /// Keep the refusal of `operator` when its first operand is a repeated
    /// name: a literal or a call is not compared.
    fn keep_repeat(&mut self, operator: &str, first: &Operand, repeated: bool) {
        if let Operand::Path(path) = first
            && repeated
        {
            self.found.distinct_operand = Some(crate::expression::distinct_first_operand_text(
                operator,
                &printed_path(path),
            ));
        }
    }

    /// The rest of `<operand> BETWEEN <low> AND <high>` after BETWEEN
    /// (measured 2026-11-02: nothing after BETWEEN, after its low bound and
    /// after its AND each have their own message, with and without NOT).
    pub(super) fn between(&mut self, value: Operand) -> PResult<WhereExpr> {
        self.count_operator();
        self.require_rhs()?;
        let low = self.operand()?;
        if !self.eat_keyword("AND") {
            return Err(ParseError::well_formed("Expected AND keyword"));
        }
        if matches!(self.peek().kind, TokenKind::Eof) {
            return Err(ParseError::well_formed("Expected expression after AND"));
        }
        let high = self.operand()?;
        Ok(WhereExpr::Between(value, low, high))
    }

    /// The rest of `<operand> LIKE <pattern> [ESCAPE <escape>]` after LIKE.
    /// The statement parses, and LIKE is refused as an operator a condition
    /// does not take (see [`Parser::like_pattern`]). The comparison returned
    /// stands for it and never runs.
    pub(super) fn like(&mut self, value: Operand) -> PResult<WhereExpr> {
        let pattern = self.like_pattern()?;
        Ok(WhereExpr::Compare(value, CompareOp::Eq, pattern))
    }

    /// The pattern of a LIKE and its ESCAPE, after LIKE. LIKE is refused as
    /// an operator a condition does not take, with or without NOT and with or
    /// without ESCAPE (measured 2026-11-02: `a LIKE 'x'`, `a NOT LIKE 'x'`
    /// and `a LIKE 'x' ESCAPE 'y'` name the operator `like`). Nothing after
    /// LIKE is refused like any infix operator, and nothing after ESCAPE has
    /// a message of its own (measured 2026-11-02).
    fn like_pattern(&mut self) -> PResult<Operand> {
        self.count_operator();
        self.require_rhs()?;
        self.refuse_condition_operator("like");
        let pattern = self.operand()?;
        if self.eat_keyword("ESCAPE") {
            if matches!(self.peek().kind, TokenKind::Eof) {
                return Err(ParseError::well_formed("Expected expression after ESCAPE"));
            }
            self.operand()?;
        }
        Ok(pattern)
    }

    /// An argument of a call read as an operand of a condition: an operand,
    /// or an operand and a LIKE, which is refused there like anywhere in the
    /// condition (measured 2026-11-02: `foo(a LIKE 'x')` names the operator
    /// `like`). The argument is one part of the walk, so the LIKE comes
    /// after what the arguments before it met. The operand stands for the
    /// LIKE and never runs. NOT LIKE there, and LIKE in the arguments of a
    /// condition function that starts a predicate, are not measured, and keep
    /// the syntax error of a call left open.
    pub(super) fn argument_with_like(&mut self) -> PResult<Operand> {
        let before = self.walk_part();
        let argument = self.operand().and_then(|argument| {
            if self.eat_keyword("LIKE") {
                self.like_pattern()?;
            }
            Ok(argument)
        });
        self.end_walk_part(before);
        argument
    }

    /// The rest of `<operand> IS [NOT] <type>` after IS, with `left_span`
    /// the position of the operand. The left side must be a name, a literal
    /// or a path (measured 2026-11-02 with a parameter), and a type with no
    /// filter is refused at the left side's position (measured 2026-11-02:
    /// `a IS INT4` names the `a`). The walk meets the IS before its left
    /// side (measured 2026-11-02: `? IS NULL` with no parameter is refused
    /// for its left side), and the refusal of `INT4` after the left side
    /// (measured 2026-11-02: `1e126 IS INT4` is refused for the number). The
    /// other types with no filter are not measured against their left side,
    /// and keep the place of an operator, before it.
    pub(super) fn is_test(&mut self, left: Operand, left_span: &str) -> PResult<WhereExpr> {
        self.count_operator();
        let negated = self.eat_keyword("NOT");
        if negated {
            self.count_operator();
        }
        let ty = self.type_name()?;
        if matches!(
            left,
            Operand::Parameter(_) | Operand::Function(..) | Operand::Arith(..)
        ) {
            self.walk_operator(IS_LEFT_SIDE.to_owned());
            // It stands for the test and never runs.
            return Ok(WhereExpr::Function("is".to_owned(), vec![left]));
        }
        if ty == TypeName::Missing {
            return match left {
                Operand::Path(path) => Ok(WhereExpr::IsMissing(path, !negated)),
                // (measured 2026-11-02: `1 IS MISSING` and `'x' IS NOT
                // MISSING`). Other literals are not measured.
                Operand::Literal(AttributeValue::N(_) | AttributeValue::S(_)) => {
                    Err(ParseError::new(
                        "Operator or function requires a document path; operator or function: \
                         attribute_not_exists",
                    ))
                }
                _ => Err(ParseError::new("IS MISSING requires an attribute path")),
            };
        }
        if ty != TypeName::Null && ty.attribute_type().is_none() {
            let refusal = format!("{} at {left_span}", ty.unsupported_filter_message());
            if ty == TypeName::Integer4 {
                self.walk_after_operands(&refusal);
            } else {
                self.walk_operator(refusal);
            }
        }
        Ok(WhereExpr::IsType(left, ty, negated))
    }

    /// The rest of `<operand> IN <list>` after IN: the members in brackets,
    /// in parentheses or in a bag (measured 2026-11-02: `a IN [1, 2]`, `a IN
    /// (1, 2)` and `a IN <<1, 5>>` run, with and without NOT). A bag there is
    /// not checked as a set literal (measured 2026-11-02: `a IN <<1, 1>>` and
    /// `a IN <<'x', 1>>` run). A token that closes what encloses the IN is
    /// "Unexpected term" (measured 2026-11-06: `a IN ]`, `a IN }`, `a IN >>`,
    /// `(a IN )` and `a IN , b = 1`, in a condition and in brackets).
    /// Anything else after IN, an empty list and an empty bag are refused
    /// naming the operands IN takes (measured 2026-11-02 with `IN 1`, `IN []`
    /// and `IN <<>>`); in parentheses a member must follow (measured
    /// 2026-11-02: `IN ()` and `IN (1,)` are "Unexpected term").
    pub(super) fn in_list(&mut self, value: Operand) -> PResult<WhereExpr> {
        self.count_operator();
        self.require_rhs()?;
        let items = match self.peek().kind {
            TokenKind::LBracket => {
                self.bump();
                let items = self.in_members(&TokenKind::RBracket)?;
                if !self.eat(&TokenKind::RBracket) {
                    return Err(ParseError::new("Expected ] to close IN list"));
                }
                items
            }
            TokenKind::LParen => {
                // A query in the parentheses is read for syntax faults and
                // otherwise refused for its operands (measured 2026-11-16: `a
                // IN (SELECT a FROM "t")`). The brackets form keeps the
                // SELECT refusal.
                if matches!(self.nth_kind(1),
                    Some(TokenKind::Ident(s)) if s.eq_ignore_ascii_case("SELECT"))
                {
                    self.in_query()?;
                    self.refuse_after_query()?;
                    return Ok(WhereExpr::In(value, Vec::new()));
                }
                self.bump();
                let mut items = vec![self.in_member()?];
                while self.eat(&TokenKind::Comma) {
                    items.push(self.in_member()?);
                }
                if !self.eat(&TokenKind::RParen) {
                    return Err(ParseError::well_formed("Expected RIGHT_PAREN"));
                }
                items
            }
            TokenKind::LDoubleAngle => self.nested(Nest::Literal, Self::in_bag)?,
            _ if self.at_closing_token() => return Err(self.term_error()),
            _ => return Err(ParseError::new(IN_OPERANDS)),
        };
        if items.is_empty() {
            return Err(ParseError::new(IN_OPERANDS));
        }
        self.count_in_operands(items.len());
        Ok(WhereExpr::In(value, items))
    }

    /// A query in parentheses after IN, with the current token on its `(`. A
    /// syntax fault in the query is the answer; a query never closed is
    /// `Expected RIGHT_PAREN`. Anything else (a clause the query does not
    /// read such as LIMIT, a refusal of what parsed) is skipped to the closing
    /// parenthesis and refused with the operands IN takes, ahead of the
    /// refusals the rest of the statement finds, and the parse reads on so
    /// that a syntax fault after the query still wins.
    fn in_query(&mut self) -> PResult<()> {
        let start = self.pos;
        let close = self.query_close(start);
        self.bump();
        self.bump();
        // The query's own table, refusals and clause flags are not the
        // statement's.
        let found = std::mem::take(&mut self.found);
        let saved = (
            self.table.clone(),
            self.in_where,
            self.after_where,
            self.operators,
            self.operator_refusals,
        );
        let read = self.nested(Nest::Group, |p| p.select(false));
        self.found = found;
        (
            self.table,
            self.in_where,
            self.after_where,
            self.operators,
            self.operator_refusals,
        ) = saved;
        if let Err(e) = read
            && e.is_syntax()
            && (e.message == TOO_DEEP || self.stopped_at_a_fault(close))
        {
            return Err(e);
        }
        self.pos = start;
        if self.skip_parenthesized() {
            self.defer(IN_OPERANDS);
            Ok(())
        } else {
            Err(ParseError::well_formed("Expected RIGHT_PAREN"))
        }
    }

    /// After the query's `)`: a comparison, BETWEEN, LIKE or IN is the IN
    /// text at once, ahead of the syntax fault the token would be after a
    /// predicate (measured 2026-12-15: `pk IN (SELECT pk FROM "t") = 1`, `<
    /// 1`, `BETWEEN 1 AND 2`, `LIKE 'a'`, `IN (1)` and the same in an UPDATE
    /// WHERE). The operand after a comparison is read, so `= = 1` is
    /// "Unexpected operator" as on the service. Anything else is left to
    /// the rest of the statement.
    /// shortcut: only the operand after a comparison is read, not what follows
    /// it, which the service may report first; unmeasured.
    fn refuse_after_query(&mut self) -> PResult<()> {
        let comparison = matches!(
            self.peek().kind,
            TokenKind::Eq
                | TokenKind::Ne
                | TokenKind::Lt
                | TokenKind::Le
                | TokenKind::Gt
                | TokenKind::Ge
        );
        if comparison {
            self.bump();
            self.operand()?;
        } else if !["BETWEEN", "LIKE", "IN"].iter().any(|k| self.is_keyword(k)) {
            return Ok(());
        }
        Err(ParseError::new(IN_OPERANDS))
    }

    /// The index of the parenthesis closing the one at token `start`, or
    /// none when it is never closed.
    fn query_close(&self, start: usize) -> Option<usize> {
        let mut depth = 0usize;
        for (i, t) in self.tokens.iter().enumerate().skip(start) {
            match t.kind {
                TokenKind::LParen => depth += 1,
                TokenKind::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// Whether the read of a query after IN, which closes at token `close`,
    /// failed where the service also reports a fault: at or before the
    /// closing parenthesis, or anywhere when the query is never closed.
    /// shortcut: the query is read as a statement's is, so what it reads less
    /// than the service does (a `?`, a sign or a group in the select list) is
    /// not reported as a fault, and the caller answers it as it does a query
    /// it skips. Upgrade when the select list reads any expression.
    fn stopped_at_a_fault(&self, close: Option<usize>) -> bool {
        close.is_none_or(|c| self.pos <= c)
            && !matches!(
                self.peek().kind,
                TokenKind::Param | TokenKind::Minus | TokenKind::LParen
            )
    }

    /// The members of an IN list up to the token that closes it, which is
    /// left unread.
    fn in_members(&mut self, close: &TokenKind) -> PResult<Vec<Operand>> {
        let mut items = Vec::new();
        if &self.peek().kind != close {
            loop {
                items.push(self.operand()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        Ok(items)
    }

    /// One member of an IN list in parentheses. A member in parentheses of
    /// its own is a list when a comma separates what they hold, and what they
    /// hold otherwise (measured 2026-11-02: in `a IN ((1, 2))` the member is
    /// the list `[1, 2]`, and in `a IN ((5))` the number 5).
    fn in_member(&mut self) -> PResult<Operand> {
        if !matches!(self.peek().kind, TokenKind::LParen) {
            return self.operand();
        }
        if self.list_in_parentheses_ahead() {
            let list = self.list_in_parentheses(LITERAL_ROOT)?;
            return Ok(Operand::Literal(AttributeValue::L(list)));
        }
        self.bump();
        let member = self.nested(Nest::Group, Self::in_member)?;
        if !self.eat(&TokenKind::RParen) {
            return Err(ParseError::well_formed("Expected RIGHT_PAREN"));
        }
        Ok(member)
    }

    /// Whether the parentheses opening at the current token hold a comma of
    /// their own, outside any bracket, brace or parenthesis inside them.
    pub(super) fn list_in_parentheses_ahead(&self) -> bool {
        self.lists[self.pos]
    }

    /// A list literal written in parentheses, at `path` inside the value
    /// being read: its elements are read as those of a list in brackets.
    pub(super) fn list_in_parentheses(&mut self, path: &str) -> PResult<Vec<AttributeValue>> {
        self.nested(Nest::Literal, |p| {
            p.nesting.containers += 1;
            let list = p.elements_in_parentheses(path);
            p.nesting.containers -= 1;
            list
        })
    }

    fn elements_in_parentheses(&mut self, path: &str) -> PResult<Vec<AttributeValue>> {
        self.bump();
        let mut items = Vec::new();
        loop {
            let element = format!("{path}[{}]", items.len());
            if self.term_in_parentheses(&element)? {
                // It stands for the term and is never used.
                items.push(AttributeValue::Null);
            } else {
                items.push(self.literal_value(&element)?);
            }
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        if !self.eat(&TokenKind::RParen) {
            return Err(ParseError::well_formed("Expected RIGHT_PAREN"));
        }
        Ok(items)
    }

    /// A quoted name, a path or a call as an element of a list in
    /// parentheses, at `path` inside the list: it parses and is refused at
    /// its position, named by what it is (measured 2026-11-02: in `a IN
    /// (("pk", 1))`, `a IN ((m.b, 1))` and `a IN ((foo(b), 1))` the first
    /// member is refused as an Id, a Path and a Call under root[0], at the
    /// first token). Returns false, having read nothing, for any other
    /// element; a name alone is refused by [`Parser::literal_value`]. In a
    /// list in brackets these are not measured.
    fn term_in_parentheses(&mut self, path: &str) -> PResult<bool> {
        let next = self.tokens.get(self.pos + 1).map(|t| &t.kind);
        let name = match &self.peek().kind {
            TokenKind::Ident(w) => word_class(w) == WordClass::Name,
            TokenKind::QuotedIdent(_) => true,
            _ => false,
        };
        let callable = matches!(
            &self.peek().kind,
            TokenKind::Ident(w) if word_class(w) == WordClass::Name || is_function_keyword(w)
        );
        let kind = match next {
            Some(TokenKind::Dot | TokenKind::LBracket) if name => "Path",
            Some(TokenKind::LParen) if callable => "Call",
            Some(TokenKind::LParen) => return Ok(false),
            _ if matches!(self.peek().kind, TokenKind::QuotedIdent(_)) => "Id",
            _ => return Ok(false),
        };
        self.defer(&format!(
            "Unsupported data type: {kind} under key {path} at {}",
            self.span()
        ));
        match kind {
            "Path" => {
                self.path()?;
            }
            "Call" => {
                // What the arguments meet comes after the refusal.
                self.bump();
                let before = self.walk_part();
                let args = self.call_args();
                self.end_walk_part(before);
                args?;
            }
            _ => {
                self.bump();
            }
        }
        Ok(true)
    }

    /// The members of a bag after IN, with the current token on its `<<`:
    /// the operands of the IN in the order they are written, each a value, a
    /// parameter or a name (measured 2026-11-02: `a IN <<?>>` and `a IN
    /// <<pk>>` run). A member is named as the value itself in a refusal
    /// (measured 2026-11-02: `a IN <<1e126>>` is refused under root).
    fn in_bag(&mut self) -> PResult<Vec<Operand>> {
        self.bump();
        let mut members = Vec::new();
        if !matches!(self.peek().kind, TokenKind::RDoubleAngle) {
            loop {
                members.push(if matches!(self.peek().kind, TokenKind::Param) {
                    self.bump();
                    let index = self.take_param_index();
                    self.walk_parameter(index);
                    Operand::Parameter(index)
                } else if let TokenKind::Ident(w) = &self.peek().kind
                    && self.at_name_in_literal(w)
                {
                    Operand::Path(self.path()?)
                } else {
                    Operand::Literal(self.literal_value(LITERAL_ROOT)?)
                });
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        if !self.eat(&TokenKind::RDoubleAngle) {
            return Err(ParseError::well_formed(
                "Expected RIGHT_DOUBLE_ANGLE_BRACKET",
            ));
        }
        Ok(members)
    }

    /// What may follow a predicate: a comparison with a boolean (measured
    /// 2026-11-02: `a NOT IN [1] = true`, `(a = 1) = false` and `pk = 'a' =
    /// true` run and match what the predicate does or does not), or an IS
    /// test (see [`Parser::trailing_is`]).
    pub(super) fn after_predicate(&mut self, predicate: WhereExpr) -> PResult<WhereExpr> {
        if self.trailing_is()? {
            return Ok(predicate);
        }
        Ok(self.compared_with_boolean(predicate))
    }

    /// An IS test after a predicate, which parses and is refused for its
    /// left side (measured 2026-11-02 after IN, NOT IN, BETWEEN, `=` and an
    /// IS test). The walk meets the IS before the predicate. Returns whether
    /// there was one.
    pub(super) fn trailing_is(&mut self) -> PResult<bool> {
        if !self.eat_keyword("IS") {
            return Ok(false);
        }
        self.count_operator();
        if self.eat_keyword("NOT") {
            self.count_operator();
        }
        self.type_name()?;
        self.walk_operator(IS_LEFT_SIDE.to_owned());
        Ok(true)
    }
}

#[cfg(test)]
mod tests;

/// A path as the service prints it in the refusal of a repeated first
/// operand: `[a]`, `[a, b]`, `[a, [0]]`.
fn printed_path(path: &Path) -> String {
    let mut parts = vec![path.root.clone()];
    for step in &path.steps {
        parts.push(match step {
            PathStep::Attribute(name) => name.clone(),
            PathStep::Index(i) => format!("[{i}]"),
        });
    }
    format!("[{}]", parts.join(", "))
}
