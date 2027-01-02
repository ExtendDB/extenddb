// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusals of a statement that parses, and the order they are reported
//! in.
//!
//! The parser reads on after it finds a refusal, so that a syntax error
//! anywhere in the statement still wins, and reports the refusal once the
//! statement has been read. The service's order is (measured 2026-11-02):
//!
//! 1. a syntax error anywhere in the statement;
//! 2. in ExecuteStatement and BatchExecuteStatement, an `EXISTS(SELECT ...)`
//!    statement, ahead of every refusal below and of the checks made once
//!    the statement parses (measured 2026-11-13 and 2026-11-14). The parse
//!    reads on past the refusal of an `attribute_exists` operand that is not
//!    a path in such a statement, since a syntax error after it comes first
//!    (measured 2026-11-18). Another refusal the parse stops at, such as
//!    `a IN 1`, still comes first here, where the service answers the
//!    EXISTS text or a later syntax error (measured 2026-11-18, #1111);
//! 3. a refusal of the statement's target, found before the WHERE condition
//!    (an alias on the table, a FROM path);
//! 4. for a request, a table name outside the name rule;
//! 5. an alias in the select list, and an UPDATE whose target is an index;
//! 6. a LIMIT clause;
//! 7. the first problem the walk of the WHERE condition meets (below);
//! 8. the IN list limit and the operator count of the condition, whichever
//!    the condition meets first, the operator count after the operand type
//!    refusal of a `size` call met before it;
//! 9. the refusals in an UPDATE's SET and REMOVE clauses and in an INSERT's
//!    value, wherever they are written, then those after the condition. A
//!    `set_add` or `set_delete` whose first argument is not its target is
//!    reported by the engine instead, after a repeated first operand and
//!    the engine's checks of the condition, and ahead of its checks of the
//!    SET values. A later `set_add` or `set_delete` is not checked, and a
//!    refusal that stops the parse after the call, outside the condition,
//!    comes after it (measured 2026-12-16: a syntax error, `a IN 1`, a
//!    number refused in the condition, `a = a`, `x > true`, `<<1, 1>>` and
//!    refused BETWEEN bounds in the condition come first, and in a
//!    transaction member an `attribute_exists(1)`; a negative zero and
//!    `1e126` in a later SET value, the argument count, an empty bag or a
//!    second argument that is not a set in a later call, and `<<1, 1>>`,
//!    `<<1, 'a'>>`, `{1: 2}` and `a.*` as a later SET value, after it). The
//!    parser stops with a syntax error that the service does not raise at
//!    `count(*)`, `y + 1 + 1`, `y * 2`, `y < 1`, `y AND z`, `y IN [1]`,
//!    `y NOT IN [1]`, `NOT y`, a whole CASE, `y[0 + 1]`, `[y + 1]`,
//!    `[a.b]`, `[NOT y]`, `[size(z)]` and `{'k': y + 1}` as a later SET
//!    value (#887). The service reads them, and the call comes ahead of
//!    that syntax error there too. It gives its own syntax error for
//!    `CASE y`, `PIVOT y`, `(1 1)` and `[1 1]`, and for `y *`, `y IN` and
//!    `y BETWEEN 1` before WHERE (measured 2026-12-16; see
//!    [`Parser::note_unread_value`]). The condition after a SET value that
//!    stops the parse is not read, so its faults are not reported there,
//!    where the service reports them first (measured 2026-12-16 with `a =
//!    a` and with BETWEEN bounds out of order);
//! 10. the operator count of the SET values, which the parser leaves to the
//!     engine: it comes after a repeated first operand and after the
//!     engine's checks of a statement that parses, then a `?` with no
//!     parameter, and ahead of the table lookup. It is not reported when
//!     arithmetic on a literal, or on a `?` bound to a value, that is not a
//!     number is read before it and no more than 300 groups and calls are
//!     open round it (see [`Parser::note_arithmetic`]).
//!
//! Measured: an alias on the table before a FROM path refusal and before the
//! name rule, and an empty FROM path component and a path of three
//! components before the name rule; EXISTS before the name rule and `+`,
//! and before an alias on the table and a FROM path refusal (2026-11-13 and
//! 2026-11-14); a syntax error after an alias or after an `attribute_exists`
//! operand that is not a path before EXISTS (2026-11-18); the name rule
//! before an alias in the select list, an UPDATE of an index, a LIMIT
//! clause, `+`, a number that breaks an item number rule with 301
//! operators, 301 operators and an IN list of 101 members; LIMIT before a
//! number, a missing parameter, `+`, 301 operators and an IN list of 101
//! members in the condition; the walk before the IN limit and the count;
//! the count before a SET value, a SET parameter, a unary plus, an IS test
//! and a parameter inside a list in a SET clause, in both UPDATE forms; the
//! walk of the condition before a SET clause written before it; with 301
//! SET operators, a number that breaks an item number rule or is a negative
//! zero, a call an update cannot make or an unknown function, a literal
//! nested too deep, a `?` with no parameter, a bag of two types, an empty
//! bag, a set with a member twice, an empty path component and a repeated
//! first operand before the count, wherever they are written, and a sign
//! before the count only when its operand ends before the 301st operator,
//! not counting a `+` or `-` whose right operand holds the sign (2026-11-28,
//! 2026-11-29, 2026-12-12, 2026-12-13 and 2026-12-14); with 301 SET
//! operators, an ordering comparison of a boolean and an empty bag in the
//! condition and two SET paths that overlap before the count, and
//! arithmetic on a string, a boolean, a null, a list, a map or a bag, as a
//! literal or as the value of a `?` (a binary and a binary set too), before
//! the count only when it holds no more than the 301st operator (2026-12-13,
//! on a table that exists and on one that does not). Not measured: an
//! INSERT's value against the name rule, and a DELETE of an index against
//! the name rule (it keeps its place in 3).
//!
//! In the SET clause, a sign before a value that is not a number comes after
//! the number literals of the clause that break an item number rule, in
//! either order (measured 2026-11-02 with a unary plus), and after a
//! negative zero decimal (measured 2026-11-05). Those numbers are otherwise
//! left to the checks made once the statement parses; a negative zero
//! decimal in the SET, REMOVE and VALUE parts is reported here, in its
//! place among them (see [`Parser::note_number`]).
//!
//! The walk goes over the condition as a tree, while the parser reads it in
//! the order it is written. The walk meets an operator before its operands
//! (`b = 1e126 + 1` is refused for the `+`, `? IS NULL` with no parameter
//! for the left side of the IS), the operands in the order they are written,
//! and the arguments of a call before its name (`foo(1e126)` is refused for
//! the number, `foo([?])` for the parameter). It meets the refusals found
//! while the condition is read (an operator a condition does not take, an
//! unknown function, MISSING as a value, a literal nested too deep, a
//! parameter inside a literal), a number literal that breaks an item number
//! rule or is a negative zero decimal, also inside a list or map literal,
//! and, for a request, a `?` with no parameter left in it. The order is the same within the operator limit and
//! past it. Some checks are met after the operands they apply to (measured
//! 2026-11-02): the refusal of `IS INT4` after its left side (`1e126 IS INT4`
//! is refused for the number), an operand that is not a condition, as an
//! argument of AND or OR, after both arguments, and an operand that is the
//! whole condition after the rest of the walk.
//!
//! A SELECT whose select list holds a call (`COUNT(*)`) is refused for the
//! call ahead of every number literal and operand type in its condition
//! (measured 2026-11-02), and the engine reports the call once it has
//! resolved the target. So the parser leaves the condition of such a SELECT
//! to the engine. The call comes ahead of an IN with no list after it too
//! (measured 2026-11-02 with `a IN 1`), which stops the parse: the parser
//! reports the call itself then. That a refusal found while reading the
//! condition, the IN limit and the operator count come after the call is
//! not measured.
//!
//! A refusal the parse stops at comes after those found before it that come
//! ahead of its part of the statement in this order.

use super::limits::{MAX_IN_OPERANDS, MAX_OPERATORS, too_many_in_operands, too_many_operators};
use super::operands::SignedNumber;
use super::{
    EXISTS_OUTSIDE_TRANSACTION, IN_OPERANDS, PARAMETER_COUNT_MISMATCH, PResult, ParseError, Parser,
    Statement,
};
use crate::partiql::ast::{ArithOp, Operand};
use crate::partiql::from_path;
use crate::partiql::values::{EMPTY_BAG, SetTokens, set_value_refusal};

/// The refusals found while a statement is read, by the part of the
/// statement they were found in.
#[derive(Debug, Default)]
pub(super) struct Findings {
    /// The first refusal found before the WHERE condition, outside the SET,
    /// REMOVE and VALUE parts, that comes ahead of the table name rule.
    before_where: Option<String>,
    /// The first refusal found before the WHERE condition that comes after
    /// the table name rule: an alias in the select list, an UPDATE of an
    /// index.
    after_name_rule: Option<String>,
    /// The refusal of the LIMIT clause a statement ends with.
    clause: Option<String>,
    /// The first problem the walk of the WHERE condition has met in the part
    /// of the condition being read (see [`Parser::walk_part`]).
    walk: Option<String>,
    /// The refusal of the first IN list with too many members, when the
    /// condition meets it before its 301st operator.
    in_operands: Option<String>,
    /// The operand type refusal of the first `size` call that
    /// `Parser::call_fault` refuses, when the condition meets it before its
    /// 301st operator. It comes ahead of the operator count (measured
    /// 2026-12-18: `size(1) = 1` then 151 terms joined by OR names `size`).
    /// Within the count, the checks of the condition report it.
    size_operand_type: Option<String>,
    /// The first refusal in an UPDATE's SET and REMOVE clauses or an INSERT's
    /// value.
    values: Option<String>,
    /// The first empty bag or call of a SET value, or the first empty bag of
    /// an INSERT value, that the parser met in the written values ahead of
    /// every number rule and of every refusal but a sign. It comes ahead of
    /// the other refusals found in those values, hard or deferred, that the
    /// parser meets after it (see [`Parser::note_first_value`]).
    value_first: Option<String>,
    /// Whether the condition has read a number set with a member twice in
    /// value, which the service refuses ahead of an empty bag written after
    /// it.
    set_repeated_in_where: bool,
    /// The refusal of the first such number set in the condition. The
    /// engine reports it after the parse, ahead of the refusals of the SET
    /// values (measured 2026-12-29: `SET x = -0.0 WHERE ... v = <<1, 1.0>>`
    /// gets the set), so the parser reports it when it would report one of
    /// those.
    where_repeated_set: Option<String>,
    /// Whether [`Findings::values`] is the refusal of a sign before a SET
    /// value.
    values_is_sign: bool,
    /// Whether [`Findings::values`] is the refusal of a SET call's first
    /// argument (see [`Parser::defer_set_call`]).
    pub(super) values_is_set_call: bool,
    /// Whether the parse stopped at a SET value that the service reads (see
    /// [`Parser::note_unread_value`]).
    unread_value: bool,
    /// The first number literal in a SET value that breaks an item number
    /// rule, or the first negative zero decimal in the clause when it comes
    /// ahead of those numbers (see [`Parser::note_number`]).
    set_number: Option<String>,
    /// Whether a number literal read in the SET, REMOVE and VALUE parts
    /// breaks an item number rule. The engine reports that number once the
    /// statement parses.
    value_rule_number: bool,
    /// The refusal of the first arithmetic on a literal that is not a number
    /// (see [`Parser::note_arithmetic`]). It comes after the other refusals
    /// of the values.
    arithmetic_type_refusal: Option<String>,
    /// The same text, kept when the arithmetic is read; it becomes the
    /// refusal only when a sign is read after it.
    arithmetic_type_candidate: Option<String>,
    /// Whether arithmetic on a literal, or on a `?` bound to a value, that is
    /// not a number was read before the operator count of the SET values (see
    /// [`Parser::note_arithmetic`]).
    arithmetic_type_first: bool,
    /// The first refusal of a repeated first operand in the WHERE condition.
    /// It is reported once every other check made while the statement is
    /// parsed has passed, ahead of the operator count of the SET values
    /// (measured 2026-12-12), the table lookup and the engine's checks (a
    /// DELETE keyed `pk = pk`, a missing index and a batch SELECT
    /// give this refusal; a number overflow, a missing parameter and a
    /// projection refusal keep their own; measured 2026-12-07).
    pub(super) distinct_operand: Option<String>,
    /// Set once a predicate holds an operand an ordering operator refuses,
    /// or a call with a fault of its own, before any repeat is found: the
    /// service reports that refusal, so no repeat is kept after it (see
    /// `Parser::refuse_repeated_first_operand`).
    pub(super) ordering_fault_first: bool,
    /// Set once a call has an operand type that the checks of the condition
    /// refuse and the parse leaves to them (see `Parser::call_fault`). A
    /// `size` call refused after it is left to them too.
    pub(super) call_type_deferred: bool,
    /// In a member of an `ExecuteTransaction` request, the refusal of the
    /// first call with a fault of its own found where a repeat could be (see
    /// `Parser::call_fault`). It is reported where a repeat is.
    pub(super) call_fault: Option<String>,
    /// The first refusal found after the WHERE condition.
    after_where: Option<String>,
}

/// The parts of a statement, in the order their refusals are reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    BeforeWhere,
    Where,
    Values,
    AfterWhere,
}

/// What [`Parser::first_value_state`] saves: the first value, whether a
/// number broke an item number rule, and the first refusal of the values.
pub(super) type FirstValueState = (Option<String>, bool, Option<String>);

/// Whether `refusal`, the refusal of the number literal `text`, is one the
/// service does not give: it rounds a number of more than 38 digits written
/// with a point or an exponent and stores it, and refuses an integer of more
/// than 38 digits (measured 2026-12-29: before `<<'a','a'>>`,
/// `1.2345678901234567890123456789012345678901` and
/// `123456789012345678901234567890123456789e0` are the bag,
/// `123456789012345678901234567890123456789` the digits). So it does not
/// come ahead of a refusal written after it.
///
/// shortcut: the parse still refuses the rounded decimal when nothing else
/// is refused; drop this once literals round (#1931).
fn rounded_by_service(text: &str, refusal: &str) -> bool {
    refusal.starts_with(crate::partiql::number::TOO_MANY_DIGITS_MESSAGE)
        && text.contains(['.', 'e', 'E'])
}

fn keep_first(slot: &mut Option<String>, message: &str) {
    if slot.is_none() {
        *slot = Some(message.to_owned());
    }
}

impl Parser {
    /// The part of the statement being read.
    fn part(&self) -> Part {
        if self.in_where {
            Part::Where
        } else if self.in_values {
            Part::Values
        } else if self.after_where {
            Part::AfterWhere
        } else {
            Part::BeforeWhere
        }
    }

    /// Keep a refusal found while the statement is still being read.
    pub(super) fn defer(&mut self, message: &str) {
        let slot = match self.part() {
            Part::BeforeWhere => &mut self.found.before_where,
            Part::Where => &mut self.found.walk,
            Part::Values => &mut self.found.values,
            Part::AfterWhere => &mut self.found.after_where,
        };
        keep_first(slot, message);
    }

    /// Keep a refusal found before the WHERE condition that comes after the
    /// table name rule.
    pub(super) fn defer_after_name_rule(&mut self, message: &str) {
        keep_first(&mut self.found.after_name_rule, message);
    }

    /// Keep the refusal of a sign before a value that is not a number. In a
    /// SET clause it comes after the clause's number literals that break an
    /// item number rule (see [`Parser::note_set_number`]), and after the
    /// operator count of the SET values when the sign's operand takes them
    /// past it (measured 2026-11-29 and 2026-12-13, see [`Parser::resolve`]).
    /// A call whose arguments hold the sign, and a `+` or `-` whose right
    /// operand holds it, are counted before the sign is read. The service
    /// reports the sign ahead of them (measured 2026-12-14: `'x' + -b` as the
    /// 301st operator gets the sign's text), and its walk meets the arguments
    /// of a call before the call (measured 2026-11-02, see the module
    /// comment), so this check does not count them.
    ///
    /// Arithmetic on a value that is not a number, read before the sign with
    /// no other refusal of the values ahead of it, is reported first: the
    /// translation reports it then (measured 2026-12-29: `SET a = 'x' + 1, w
    /// = -b` and `SET w = -('x' + 1)` get the operand type, `SET w = -b, a =
    /// 'x' + 1` and `SET w = 'x' + -b` the sign).
    pub(super) fn defer_sign(&mut self, message: &str) {
        if self.part() == Part::Values && self.value_operators - self.open_operators > MAX_OPERATORS
        {
            return;
        }
        if self.part() == Part::Values
            && self.found.values.is_none()
            && self.found.arithmetic_type_first
        {
            self.found.arithmetic_type_refusal = self.found.arithmetic_type_candidate.clone();
            return;
        }
        if self.part() == Part::Values && self.found.values.is_none() {
            self.found.values = Some(message.to_owned());
            self.found.values_is_sign = true;
        } else {
            self.defer(message);
        }
    }

    /// Keep a refusal of a literal that the parse reads past. In the SET and
    /// VALUE parts a number that breaks an item number rule written before
    /// it comes first, and is left to the engine (measured 2026-12-29:
    /// `{'v': 1e126, 'w': -b}` and `SET x = 1e126, w = <<'a','a'>>` get the
    /// overflow).
    pub(super) fn defer_value_refusal(&mut self, message: &str) {
        if self.part() != Part::Values || !self.found.value_rule_number {
            self.defer(message);
        }
    }

    /// Forget the refusals of the values kept since `state`: a call that the
    /// statement refuses as a whole comes ahead of its arguments' own.
    pub(super) fn forget_values_since(&mut self, state: &FirstValueState) {
        self.found.values.clone_from(&state.2);
    }

    /// Put `new` in place of the refusal `old` of the part being read, when
    /// `old` is the one kept.
    pub(super) fn replace_deferred(&mut self, old: &str, new: String) {
        let slot = match self.part() {
            Part::BeforeWhere => &mut self.found.before_where,
            Part::Where => &mut self.found.walk,
            Part::Values => &mut self.found.values,
            Part::AfterWhere => &mut self.found.after_where,
        };
        if slot.as_deref() == Some(old) {
            *slot = Some(new);
        }
    }

    /// Keep the refusal of a `set_add` or `set_delete` whose first argument
    /// is not the assignment target, and read on: the engine reports it
    /// after the checks of the condition (see the module comment), unless a
    /// refusal of the SET and REMOVE clauses written before it comes first.
    pub(super) fn defer_set_call(&mut self, message: String) {
        if self.found.values.is_none() {
            self.found.values = Some(message);
            self.found.values_is_set_call = true;
        }
    }

    /// Note a form of a SET value that the service reads and the parser
    /// refuses with a syntax error, where the parse stops: `count(*)`, a call,
    /// a path or `NOT` in a list, a map or a bag, a run of NOTs before an
    /// operand, a CASE before WHEN, or an operator after an operand or a
    /// literal (see [`Parser::note_unread_operator`]) (#887). A held SET call
    /// refusal comes ahead of that syntax error (see [`Parser::resolve`]).
    pub(super) fn note_unread_value(&mut self) {
        if self.part() == Part::Values {
            self.found.unread_value = true;
        }
    }

    /// Note the operands of a `+` or a `-` in a SET value, once both are
    /// read. The translation refuses an operand that is a literal, or a `?`
    /// bound to a value, that is not a number for its type, after the table
    /// lookup. The service reports that refusal before the table lookup and
    /// ahead of the operator count of the SET values when the operator and
    /// its operands hold no more than the 301st operator, and the count
    /// otherwise (measured 2026-12-13 with each literal type and each
    /// parameter type on either side). The count is then not reported, and
    /// the statement reaches the translation (see [`Parser::resolve`]). The
    /// calls and the `+` and `-` open round the operator were counted before
    /// it, and this check does not count them: the service counts an
    /// operator after what it holds, as for a sign (see
    /// [`Parser::defer_sign`]).
    ///
    /// This applies only when no more than 300 groups and calls are open
    /// round the operator, and when the SET value holds no more than 301
    /// operators so far. Before it reaches the refused operand, the
    /// translation goes through each `+` and `-` whose left operand is one
    /// of those groups and calls, through the operators round the operand,
    /// and through the operators written before it in the SET value. The
    /// two bounds keep that walk within a 2 MiB stack (see the engine's
    /// write tests). Inside more groups and calls the count is reported,
    /// where the service gives the operand type (measured 2026-12-13 at 301,
    /// 400 and 1000 groups, and at 151 and 300 calls round as many groups).
    /// Past 301 operators of the SET value the count is reported too; the
    /// service's answer there is not measured.
    pub(super) fn note_arithmetic(&mut self, left: &Operand, op: ArithOp, right: &Operand) {
        let not_a_number = |operand: &Operand| match operand {
            Operand::Parameter(index) => self.parameter_not_numbers.get(*index) == Some(&true),
            operand => operand.not_a_number(&[]).is_some(),
        };
        // The SET value is itself an open operand, so 300 groups and calls
        // round the operator make 301.
        if self.part() == Part::Values
            && self.value_operators - self.open_operators <= MAX_OPERATORS + 1
            && self.value_operators - self.value_start <= MAX_OPERATORS + 1
            && self.nesting.groups() + self.nesting.operands() <= MAX_OPERATORS + 1
            && (not_a_number(left) || not_a_number(right))
        {
            self.found.arithmetic_type_first = true;
            // A literal is named here, so that the statement is refused
            // before the caller's permissions are checked, as the service
            // does; a `?` is left to the translation.
            if self.found.arithmetic_type_candidate.is_none()
                && let Some(value) = left.not_a_number(&[]).or_else(|| {
                    (!matches!(left, Operand::Parameter(_)))
                        .then(|| right.not_a_number(&[]))
                        .flatten()
                })
            {
                let symbol = if op == ArithOp::Add { "+" } else { "-" };
                self.found.arithmetic_type_candidate = Some(format!(
                    "Incorrect operand type for operator or function; operator or function: {symbol}, operand type: {}",
                    crate::expression::attribute_type_code(value)
                ));
            }
        }
    }

    /// Note the value of a SET assignment: the first of its number literals
    /// that breaks an item number rule, if any.
    pub(super) fn note_set_number(&mut self, value: &Operand) {
        if self.found.set_number.is_none() {
            self.found.set_number = crate::partiql::number::operand_number_refusal(value);
        }
    }

    /// Note the refusal of an empty bag or of a call in a SET value, met in
    /// the written values. The service reports it ahead of a sign in any
    /// order (measured 2026-11-06), and ahead of the refusals the parser
    /// keeps until the statement ends that are written after it. A number
    /// rule or another such refusal written before it keeps its place.
    pub(super) fn note_first_value(&mut self, refusal: String) {
        let found = &mut self.found;
        if found.value_first.is_none()
            && !found.value_rule_number
            && found.set_number.is_none()
            && (found.values.is_none() || found.values_is_sign)
        {
            found.value_first = Some(refusal);
        }
    }

    /// What [`Parser::note_first_value`] has kept, to hand back to
    /// [`Parser::restore_first_value`].
    pub(super) fn first_value_state(&self) -> FirstValueState {
        (
            self.found.value_first.clone(),
            self.found.value_rule_number,
            self.found.values.clone(),
        )
    }

    /// Forget what [`Parser::note_first_value`] kept since `state`: the
    /// arguments of a call the statement refuses as a whole do not count.
    pub(super) fn restore_first_value(&mut self, state: FirstValueState) {
        if self.found.value_first != state.0 {
            (
                self.found.value_first,
                self.found.value_rule_number,
                self.found.values,
            ) = state;
        }
    }

    /// The first call or empty bag in the SET value just read, for
    /// [`Parser::note_first_value`].
    pub(super) fn note_set_value_call(&mut self, value: &Operand) {
        let tokens = self
            .set_tokens
            .get_or_insert_with(|| SetTokens::from_tokens(&self.tokens));
        if let Some(refusal) = set_value_refusal(tokens, &mut self.set_calls_seen, value) {
            self.note_first_value(refusal);
        }
    }

    /// Keep the refusal of a clause the statement ends with.
    pub(super) fn refuse_clause(&mut self, message: String) {
        if self.found.clause.is_none() {
            self.found.clause = Some(message);
        }
    }

    /// Start a part of the condition, an operand or a predicate: what the
    /// walk met before it is set aside, and handed back to
    /// [`Parser::end_walk_part`], which puts it ahead of what the part meets.
    /// Within the part, an operator read after its first operand can then
    /// be put ahead of what that operand met (see [`Parser::walk_operator`]).
    pub(super) fn walk_part(&mut self) -> Option<String> {
        self.found.walk.take()
    }

    /// End a part of the condition started with [`Parser::walk_part`].
    pub(super) fn end_walk_part(&mut self, before: Option<String>) {
        if before.is_some() {
            self.found.walk = before;
        }
    }

    /// The refusal of an operator of the condition, read after the operands
    /// the current part has read so far: the walk meets an operator before
    /// its operands.
    pub(super) fn walk_operator(&mut self, refusal: String) {
        if self.in_where {
            self.found.walk = Some(refusal);
        }
    }

    /// The refusal of a check of the condition that the walk meets after the
    /// operands it applies to.
    pub(super) fn walk_after_operands(&mut self, refusal: &str) {
        if self.in_where {
            keep_first(&mut self.found.walk, refusal);
        }
    }

    /// Note a number literal read with its signs at `path` inside its value
    /// (`root`, `root[0]`, `root.k`). A negative zero decimal is refused at
    /// the number (see `number::is_zero_decimal`), before the statement's
    /// target is resolved (measured 2026-11-05: on a table that does not
    /// exist, and ahead of the key type check of an INSERT). In the
    /// condition the walk meets it as it meets a number that breaks an item
    /// number rule (see [`Parser::walk_number`]). In the SET, REMOVE and
    /// VALUE parts the two come in the order they are written (measured
    /// 2026-11-05: `{'x':1e126,'y':-0.0}` is refused for the overflow,
    /// `{'x':-0.0,'y':1e126}` and `{'x':{'b':-0.0,'a':1e126}}` for the
    /// zero), so a number that breaks a rule first leaves the clause to the
    /// engine. A sign before a value that is not a number comes after a
    /// negative zero, as after those numbers (measured 2026-11-05 with
    /// `SET x = +b, y = -0.0`).
    pub(super) fn note_number(&mut self, number: &SignedNumber, path: &str) {
        let zero = number
            .negative_zero
            .then(|| crate::partiql::number::negative_zero_refusal(path, &number.at));
        match self.part() {
            Part::Where => match zero {
                Some(refusal) => keep_first(&mut self.found.walk, &refusal),
                None => self.walk_number(&number.text, path),
            },
            Part::Values if !self.found.value_rule_number => match zero {
                Some(refusal) if self.found.values_is_sign => {
                    self.found.set_number.get_or_insert(refusal);
                }
                Some(refusal) => keep_first(&mut self.found.values, &refusal),
                None => {
                    self.found.value_rule_number =
                        crate::partiql::number::literal_number_refusal(&number.text, path)
                            .is_some_and(|refusal| !rounded_by_service(&number.text, &refusal));
                }
            },
            _ => {}
        }
    }

    /// Note a number set with a member twice in value, read at the place the
    /// service refuses it. In the values it is the first of the bag refusals
    /// in written order. In the WHERE condition the check of the literals
    /// runs after the parse, so the set only keeps an empty bag written
    /// after it from being reported ahead of it (see
    /// [`Parser::walk_empty_bag`]).
    pub(super) fn note_repeated_number_set(&mut self, refusal: String) {
        if self.in_where {
            self.found.set_repeated_in_where = true;
            keep_first(&mut self.found.where_repeated_set, &refusal);
        } else if self.in_values {
            self.note_first_value(refusal);
        }
    }

    /// Note an empty bag read in the WHERE condition, for the walk.
    pub(super) fn walk_empty_bag(&mut self) {
        if !self.found.set_repeated_in_where {
            keep_first(&mut self.found.walk, EMPTY_BAG);
        }
    }

    /// Note a number literal read in the WHERE condition at `path` inside its
    /// value (`root`, `root[0]`, `root.k`), for the walk.
    pub(super) fn walk_number(&mut self, text: &str, path: &str) {
        if self.in_where
            && self.found.walk.is_none()
            && let Some(refusal) = crate::partiql::number::literal_number_refusal(text, path)
            && !rounded_by_service(text, &refusal)
        {
            self.found.walk = Some(refusal);
        }
    }

    /// Note the `?` with index `index` read in the WHERE condition, for the
    /// walk: the request may give no parameter for it.
    pub(super) fn walk_parameter(&mut self, index: usize) {
        if self.in_where && self.parameters.is_some_and(|given| index >= given) {
            keep_first(&mut self.found.walk, PARAMETER_COUNT_MISMATCH);
        }
    }

    /// Note an IN list of `members` members, read with the operators counted
    /// so far.
    pub(super) fn count_in_operands(&mut self, members: usize) {
        if members > MAX_IN_OPERANDS && self.within_operator_limit() {
            let refusal = too_many_in_operands(members);
            keep_first(&mut self.found.in_operands, &refusal);
        }
    }

    /// Note the operand type refusal of a `size` call (see
    /// [`Findings::size_operand_type`]).
    pub(super) fn note_size_operand_type(&mut self, refusal: &str) {
        if self.within_operator_limit() {
            keep_first(&mut self.found.size_operand_type, refusal);
        }
    }

    /// Forget the refusals found so far, for a statement refused by its form.
    pub(super) fn forget_findings(&mut self) {
        self.found = Findings::default();
    }

    /// For a request, the refusal of a table name outside the name rule.
    fn table_name_refusal(&self) -> Option<String> {
        let table = self
            .table
            .as_deref()
            .filter(|_| self.parameters.is_some())?;
        from_path::breaks_name_rule(table).then(|| from_path::NAME_RULE.to_owned())
    }

    /// The answer for a statement once it has been read, in the order the
    /// module documents. `result` is what the parse returned.
    pub(super) fn resolve(&mut self, mut result: PResult<Statement>) -> PResult<Statement> {
        let found = std::mem::take(&mut self.found);
        let call = self.select_list_call.take();
        // The parts read in full: all of them, or those before the part a
        // refusal stopped the parse in.
        let reached = match &result {
            // A syntax error comes first, apart from one at a SET value that
            // the service reads, after a held SET call refusal (see the
            // module comment).
            //
            // shortcut: the parse stops at that SET value, so a syntax error
            // written after it, or a fault of the condition that the service
            // reports first, is not seen: `y * 2 3` gets the held refusal. A
            // form that no mark names, such as a CASE in a list, keeps its
            // syntax error. Neither is measured. Upgrade when the parser
            // reads every SET value the service reads (#887).
            // A RETURNING clause that goes on past what the parser reads
            // comes after the refusals of the values (measured 2026-12-29:
            // `SET a = <<1,1>> WHERE ... RETURNING ALL OLD a` is the bag).
            Err(e)
                if e.is_syntax()
                    && !(self.returning_open
                        && e.message.ends_with("Unexpected token after expression")
                        && (found.values.is_some() || found.value_first.is_some())) =>
            {
                return match found.values {
                    Some(call) if found.values_is_set_call && found.unread_value => {
                        Err(ParseError::new(call))
                    }
                    _ => result,
                };
            }
            Ok(Statement::Exists(_)) if self.refuse_exists => {
                return Err(ParseError::new(EXISTS_OUTSIDE_TRANSACTION));
            }
            Err(_) if self.returning_open => Part::AfterWhere,
            Err(_) => self.part(),
            Ok(_) => Part::AfterWhere,
        };
        let stopped_at_in = matches!(&result, Err(e) if e.message == IN_OPERANDS);
        let condition = match &result {
            Ok(Statement::Select(s)) => s.projection_error.is_none(),
            Err(_) if stopped_at_in => call.is_none(),
            _ => true,
        };
        let mut refusal = found
            .before_where
            .or_else(|| self.table_name_refusal())
            .or(found.after_name_rule)
            .or(found.clause);
        if reached >= Part::Where && condition {
            refusal = refusal.or(found.walk);
        }
        if reached > Part::Where && condition {
            refusal = refusal.or(found.in_operands).or_else(|| {
                (!self.within_operator_limit())
                    .then(|| found.size_operand_type.unwrap_or_else(too_many_operators))
            });
        }
        let mut set_call = None;
        if reached >= Part::Values {
            // A refusal the parse stops at, or one the parser keeps, is
            // reported after the first empty bag or call written ahead of it.
            let values = match (
                found.value_first,
                found.values.or_else(|| {
                    (!found.value_rule_number && found.set_number.is_none())
                        .then(|| found.arithmetic_type_refusal.clone())
                        .flatten()
                }),
            ) {
                (Some(first), values) if values.is_some() || result.is_err() => Some(first),
                (_, Some(sign)) if found.values_is_sign => Some(found.set_number.unwrap_or(sign)),
                // A refusal that stopped the parse after the call comes after
                // it; a syntax error was answered above.
                (_, Some(call)) if found.values_is_set_call && result.is_ok() => {
                    set_call = Some(call);
                    None
                }
                (_, values) => values,
            };
            // The checks of the condition made once the statement parses
            // come ahead of those refusals (measured 2026-12-29: `SET x =
            // -0.0 WHERE ... v = v` and `SET x = <<'a','a'>> WHERE ... v =
            // <<1, 1.0>>` get the condition's refusal).
            let values = match values {
                Some(values) if result.is_ok() && condition => found
                    .where_repeated_set
                    .or_else(|| found.distinct_operand.clone())
                    .or(Some(values)),
                values => values,
            };
            refusal = refusal.or(values);
        }
        if reached >= Part::AfterWhere {
            refusal = refusal.or(found.after_where);
        }
        // A repeated first operand comes after the other checks made at parse
        // time, in every statement that parses and has a WHERE condition. A
        // refusal that stops the parse (a call with a wrong argument, as in
        // `a = @a AND attribute_exists(1)`) comes first here; the service
        // reports the repeat for those (measured 2026-12-08), which is not
        // changed. A call with a fault of its own, kept for a transaction
        // member in place of a repeat, comes at the same place.
        if result.is_ok() && condition {
            refusal = refusal.or(found.distinct_operand).or(found.call_fault);
        }
        // The engine reports the operator count of the SET values after the
        // refusals above and after its own checks of the statement.
        if let Ok(Statement::Update(update)) = &mut result {
            update.operator_count_refused =
                self.value_operators > MAX_OPERATORS && !found.arithmetic_type_first;
            update.set_call_refusal = set_call;
            update.sets_within_operator_limit = self.sets_within_operator_limit;
        }
        // A statement that parses leaves its call to the engine.
        if stopped_at_in {
            refusal = refusal.or(call);
        }
        match (result, refusal) {
            (_, Some(refusal)) => Err(ParseError::new(refusal)),
            (result, None) => result,
        }
    }
}

#[cfg(test)]
mod tests;
