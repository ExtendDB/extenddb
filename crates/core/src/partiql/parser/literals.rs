// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Literal values: maps, lists and bags, and the item map of an INSERT.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::limits::{MAX_LITERAL_NESTING, Nest, literal_nesting_refusal};
use super::{BAG_MEMBER_TYPES, LITERAL_ROOT, PResult, ParseError, Parser};
use crate::partiql::ast::Operand;
use crate::partiql::lexer::{Token, TokenKind, WordClass, word_class};
use crate::partiql::values::{EMPTY_BAG, decimal_text};
use crate::types::AttributeValue;
use crate::validation::number::validate_and_normalize_number;

impl Parser {
    /// A map literal at `path` inside the value being read (`root`, `root.a`,
    /// `root[0]`, ...).
    pub(super) fn map_literal(&mut self, path: &str) -> PResult<BTreeMap<String, AttributeValue>> {
        self.nested(Nest::Literal, |p| {
            p.nesting.containers += 1;
            let map = p.map_members(path);
            p.nesting.containers -= 1;
            map
        })
    }

    fn map_members(&mut self, path: &str) -> PResult<BTreeMap<String, AttributeValue>> {
        // A name given twice is refused at the map's opening brace.
        let open = self.span();
        self.eat(&TokenKind::LBrace);
        let mut map = BTreeMap::new();
        if !matches!(self.peek().kind, TokenKind::RBrace) {
            loop {
                let key = match &self.peek().kind {
                    TokenKind::String(s) => s.clone(),
                    // (measured 2026-11-06: `{]`, `{)`, `{,}`, `{>>` and
                    // `{'a': 1,}` are "Unexpected term", in a condition, a
                    // SET value and brackets)
                    _ if self.at_closing_token() => return Err(self.term_error()),
                    _ if self.at_reserved_word_in_literal() => {
                        return Err(self.reserved_word_error());
                    }
                    _ => {
                        return Err(ParseError::new(format!(
                            "Tuple keys must be of type String. Actual type: Id under root at {}",
                            self.span()
                        )));
                    }
                };
                let duplicate = map.contains_key(&key);
                self.bump();
                if !self.eat(&TokenKind::Colon) {
                    return Err(ParseError::well_formed("Expected : in map literal"));
                }
                let val = self.literal_value(&format!("{path}.{key}"))?;
                // The refusal of the value is read first (measured
                // 2026-12-29: `{'w': 1, 'w': -b}` is the sign).
                if duplicate {
                    self.refuse_duplicate_key(&key, path, &open);
                }
                map.insert(key, val);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        if !self.eat(&TokenKind::RBrace) {
            self.note_unread_operator();
            return Err(ParseError::well_formed("Expected } to close map literal"));
        }
        Ok(map)
    }

    /// The top-level `VALUE { ... }` item map, returned as ordered pairs. A
    /// name given twice is refused at its second occurrence (see
    /// [`Parser::refuse_duplicate_key`]), so the pairs name each attribute
    /// once.
    pub(super) fn item_map(&mut self) -> PResult<Vec<(String, Operand)>> {
        self.eat(&TokenKind::LBrace);
        let mut pairs: Vec<(String, Operand)> = Vec::new();
        if !matches!(self.peek().kind, TokenKind::RBrace) {
            loop {
                let key = match &self.peek().kind {
                    TokenKind::String(s) => s.clone(),
                    // (measured 2026-11-06: `VALUE {]`, `{)`, `{>>`, `{,}`,
                    // `{'pk': 'a', ]` and `{'pk': 'a', 'sk': 's',}` are
                    // "Unexpected term" in ExecuteStatement, a batch and a
                    // transaction)
                    _ if self.at_closing_token() => return Err(self.term_error()),
                    _ if self.at_reserved_word_in_literal() => {
                        return Err(self.reserved_word_error());
                    }
                    _ => {
                        return Err(ParseError::new(format!(
                            "Tuple keys must be of type String. Actual type: Id under root at {}",
                            self.span()
                        )));
                    }
                };
                let second = self.span();
                let duplicate = pairs.iter().any(|(name, _)| *name == key);
                self.bump();
                if !self.eat(&TokenKind::Colon) {
                    return Err(ParseError::well_formed("Expected : in item value"));
                }
                // A VALUE field may be a literal or a ? parameter.
                let val = if matches!(self.peek().kind, TokenKind::Param) {
                    self.bump();
                    Operand::Parameter(self.take_param_index())
                } else if let Some(refusal) = self.function_as_item_value() {
                    if duplicate {
                        self.refuse_duplicate_key(&key, LITERAL_ROOT, &second);
                    }
                    return Err(refusal);
                } else if let TokenKind::Ident(name) = &self.peek().kind
                    && self.at_name_in_literal(name)
                {
                    // A name as the whole value is refused naming itself
                    // (measured 2026-11-02: `{'pk': pk}` is "Unsupported
                    // data type: pk under key root").
                    let refusal = format!(
                        "Unsupported data type: {name} under key {LITERAL_ROOT} at {}",
                        self.span()
                    );
                    self.bump();
                    self.defer(&refusal);
                    Operand::Literal(AttributeValue::Null)
                } else {
                    Operand::Literal(self.literal_value(LITERAL_ROOT)?)
                };
                if duplicate {
                    self.refuse_duplicate_key(&key, LITERAL_ROOT, &second);
                }
                pairs.push((key, val));
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        if !self.eat(&TokenKind::RBrace) {
            return Err(ParseError::well_formed("Expected } to close item value"));
        }
        Ok(pairs)
    }

    /// A list literal at `path` inside the value being read.
    pub(super) fn list_literal(&mut self, path: &str) -> PResult<Vec<AttributeValue>> {
        self.nested(Nest::Literal, |p| {
            p.nesting.containers += 1;
            let list = p.list_elements(path);
            p.nesting.containers -= 1;
            list
        })
    }

    fn list_elements(&mut self, path: &str) -> PResult<Vec<AttributeValue>> {
        self.eat(&TokenKind::LBracket);
        let mut items = Vec::new();
        if !matches!(self.peek().kind, TokenKind::RBracket) {
            loop {
                let element = format!("{path}[{}]", items.len());
                items.push(self.literal_value(&element)?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        if !self.eat(&TokenKind::RBracket) {
            self.note_unread_operator();
            return Err(ParseError::well_formed("Expected ] to close list literal"));
        }
        Ok(items)
    }

    /// A bag (set) literal at `path` inside the value being read. A bag is
    /// not a container for the literal nesting rule: its members are numbers
    /// or strings.
    pub(super) fn bag_literal(&mut self, path: &str) -> PResult<AttributeValue> {
        self.nested(Nest::Literal, |p| p.bag_members(path))
    }

    fn bag_members(&mut self, path: &str) -> PResult<AttributeValue> {
        self.eat(&TokenKind::LDoubleAngle);
        let mut strings: BTreeSet<String> = BTreeSet::new();
        let mut numbers: BTreeSet<String> = BTreeSet::new();
        let mut saw_string = false;
        let mut saw_number = false;
        // Members in source order, for the service's duplicate message which
        // echoes the whole collection ("Input collection [a, a] ...").
        let mut members: Vec<String> = Vec::new();
        let empty = matches!(self.peek().kind, TokenKind::RDoubleAngle);
        // A number that breaks an item number rule written before the bag
        // comes ahead of its refusal; one of its own members does not.
        let rule_before = self.first_value_state().1;
        let mut signed = false;
        if !matches!(self.peek().kind, TokenKind::RDoubleAngle) {
            loop {
                // A parameter as a member parses and is refused at its
                // position (measured 2026-11-02 with `<<?>>`).
                if matches!(self.peek().kind, TokenKind::Param) {
                    let at = self.span();
                    self.bump();
                    self.take_param_index();
                    self.defer(&format!("{BAG_MEMBER_TYPES} at {at}"));
                } else if matches!(self.peek().kind, TokenKind::Plus | TokenKind::Minus)
                    && self.signed_number_ends[self.pos].is_none()
                {
                    // A sign before a member that is not a number is refused
                    // at the sign, and the operand is read (measured
                    // 2026-12-29: `<<-b>>` is the bag text at the sign,
                    // `<<1, -b>>` is `Neg` at the sign, `<<-)>>` a syntax
                    // error). A bag of two types read before the sign is
                    // refused first (measured 2026-12-29: `<<'a', 1, -b>>`).
                    let at = self.span();
                    let refusal = if members.is_empty() {
                        format!("{BAG_MEMBER_TYPES} at {at}")
                    } else if saw_string && saw_number {
                        BAG_MEMBER_TYPES.to_owned()
                    } else {
                        let name = if matches!(self.peek().kind, TokenKind::Plus) {
                            "Pos"
                        } else {
                            "Neg"
                        };
                        format!("Unsupported data type: {name} under key {path} at {at}")
                    };
                    self.refuse_sign_operand(&refusal, path, false)?;
                    signed = true;
                } else {
                    match self.literal_value(path)? {
                        AttributeValue::S(s) => {
                            saw_string = true;
                            strings.insert(s.clone());
                            members.push(s);
                        }
                        AttributeValue::N(n) => {
                            saw_number = true;
                            numbers.insert(n.clone());
                            members.push(n);
                        }
                        _ => return Err(ParseError::new(BAG_MEMBER_TYPES)),
                    }
                }
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        // (measured 2026-11-02: `<<1.2.3>>`, a member followed by a second
        // number, in set_add and set_delete)
        if !self.eat(&TokenKind::RDoubleAngle) {
            self.note_unread_operator();
            return Err(ParseError::well_formed(
                "Expected RIGHT_DOUBLE_ANGLE_BRACKET",
            ));
        }
        if empty {
            // (measured 2026-11-06: reported ahead of the refusals of two
            // faults in one statement, see `values`)
            if self.in_where {
                self.walk_empty_bag();
            } else if self.in_values {
                self.note_first_value(EMPTY_BAG.to_owned());
            }
        }
        let distinct = if saw_number {
            numbers.len()
        } else {
            strings.len()
        };
        let refusal = if saw_string && saw_number {
            Some(BAG_MEMBER_TYPES.to_owned())
        } else if distinct != members.len() {
            Some(if saw_number {
                number_set_duplicates(&members, path)
            } else {
                duplicate_bag_message(&members)
            })
        } else {
            None
        };
        if let Some(refusal) = refusal {
            // In the SET and VALUE parts the parse reads on: the service
            // reports the faults of the WHERE condition first, and the
            // refusals of the values in written order (measured 2026-12-29:
            // `SET w = <<'a','a'>> WHERE ... v = <<>>` is the empty bag).
            if !self.in_values || self.in_where {
                return Err(ParseError::new(refusal));
            }
            self.note_first_value(refusal.clone());
            // A number that breaks a rule in the bag itself comes ahead of a
            // repeated member, not ahead of a bag of two types (measured
            // 2026-12-29: `<<1, 1, 1e126>>` is the overflow, `<<'a', 1e126>>`
            // the bag type).
            let rule_wins = rule_before || (!saw_string && self.first_value_state().1);
            if !rule_wins {
                self.defer(&refusal);
            }
            // A stand-in the engine accepts as a set, in case a number
            // written before the bag is the refusal that is reported.
            return Ok(bag_stand_in(saw_number && !saw_string, numbers, strings));
        }
        if signed {
            return Ok(bag_stand_in(saw_number && !saw_string, numbers, strings));
        }
        if saw_number {
            // A set with a member twice in value (`<<1.50, 1.5>>`) is refused
            // after the parse; the service reports it where it is written,
            // against an empty bag and the other refusals met in order.
            let mut values = HashSet::with_capacity(members.len());
            if members.iter().any(|text| {
                !values.insert(validate_and_normalize_number(text).unwrap_or_else(|_| text.clone()))
            }) {
                self.note_repeated_number_set(number_set_duplicates(&members, path));
            }
            self.number_sets.push((self.in_where, members));
            Ok(AttributeValue::NS(numbers))
        } else {
            Ok(AttributeValue::SS(strings))
        }
    }

    /// A literal value in a map/list/bag position (no paths), at `path` inside
    /// the value being read. A value inside [`MAX_LITERAL_NESTING`] maps and
    /// lists is refused once the statement parses, naming its path; the
    /// first such value in the statement is named.
    pub(super) fn literal_value(&mut self, path: &str) -> PResult<AttributeValue> {
        if self.nesting.containers >= MAX_LITERAL_NESTING {
            self.defer(&literal_nesting_refusal(path));
        }
        if let Some(number) = self.signed_number() {
            self.note_number(&number, path);
            return Ok(AttributeValue::N(number.text));
        }
        match self.peek().kind.clone() {
            TokenKind::LParen => self.literal_in_parentheses(path),
            // A parameter inside a literal parses and is refused at its
            // position, naming where it sits in the value (measured
            // 2026-11-02 in INSERT values, SET values and WHERE literals:
            // `{'k':?}` is root.k, `[1,?]` is root[1]). The value stands in
            // for it and is never used.
            TokenKind::Param => {
                let at = self.span();
                self.bump();
                self.take_param_index();
                self.defer(&format!(
                    "Unsupported data type: Parameter under key {path} at {at}"
                ));
                Ok(AttributeValue::Null)
            }
            TokenKind::String(s) => {
                self.bump();
                Ok(AttributeValue::S(s))
            }
            TokenKind::Plus | TokenKind::Minus => self.signed_literal(path),
            TokenKind::LBrace => Ok(AttributeValue::M(self.map_literal(path)?)),
            TokenKind::LBracket => Ok(AttributeValue::L(self.list_literal(path)?)),
            TokenKind::LDoubleAngle => self.bag_literal(path),
            TokenKind::Ident(name) if self.at_name_in_literal(&name) => {
                self.refuse_name_in_literal(path);
                Ok(AttributeValue::Null)
            }
            TokenKind::Ident(_) if self.at_reserved_word_in_literal() => {
                Err(self.reserved_word_error())
            }
            TokenKind::Ident(name) => {
                let l = name.to_ascii_lowercase();
                self.bump();
                match l.as_str() {
                    "true" => Ok(AttributeValue::Bool(true)),
                    "false" => Ok(AttributeValue::Bool(false)),
                    "null" => Ok(AttributeValue::Null),
                    _ => {
                        // A call, a path or NOT, as in `[size(z)]`, `[a.b]`
                        // and `[NOT y]`, which the service reads (#887).
                        if l == "not"
                            || matches!(
                                self.peek().kind,
                                TokenKind::LParen | TokenKind::Dot | TokenKind::LBracket
                            )
                        {
                            self.note_unread_value();
                        }
                        Err(ParseError::well_formed("Expected a literal value"))
                    }
                }
            }
            _ => Err(ParseError::well_formed("Expected a literal value")),
        }
    }

    /// A sign before a value that is not a number, at `path`: the operand is
    /// read and the sign is refused at its position, naming it in lower case
    /// at the root of the value and capitalized inside it (measured
    /// 2026-12-29: `{'w': -b}` is `neg under key root`, `{'m': {'k': +b}}`
    /// is `Pos under key root.k`, `[-b]` is `Neg under key root[0]`, also as
    /// a SET value and in a WHERE literal). A second sign is read as part of
    /// the operand (`- -b` names the first), `--b` is a comment.
    fn signed_literal(&mut self, path: &str) -> PResult<AttributeValue> {
        let at = self.span();
        let name = match (self.peek().kind.clone(), path == LITERAL_ROOT) {
            (TokenKind::Plus, true) => "pos",
            (TokenKind::Plus, false) => "Pos",
            (_, true) => "neg",
            (_, false) => "Neg",
        };
        let refusal = format!("Unsupported data type: {name} under key {path} at {at}");
        self.refuse_sign_operand(&refusal, path, true)?;
        Ok(AttributeValue::Null)
    }

    /// Read the sign at the current token, and the operand after it, and keep
    /// `refusal` for the sign. An Ion literal operand is refused instead, at
    /// its position (measured 2026-12-29: ``-`1` `` is the Ion text). In the
    /// SET and VALUE parts, an arithmetic operator written after the operand
    /// is refused instead, named at the operator (measured 2026-12-29:
    /// `{'w': -b + 1}` is `plus under key root at 1:80:1`, nested `Times`).
    fn refuse_sign_operand(&mut self, refusal: &str, path: &str, arithmetic: bool) -> PResult<()> {
        self.bump();
        while matches!(self.peek().kind, TokenKind::Plus | TokenKind::Minus) {
            self.bump();
        }
        let operand_at = self.span();
        // Only an Ion number is refused as the Ion literal; any other Ion
        // literal keeps the sign's refusal (measured 2026-12-29: ``-`1` `` and
        // ``-`nan` `` are the Ion text, ``-`'x'` `` and ``-`2020T` `` are `neg`).
        let ion_number = |t: &Token| matches!(&t.kind, TokenKind::Ion(text) if ion_is_number(text));
        if self.tokens.get(self.pos).is_some_and(ion_number) {
            let TokenKind::Ion(text) = self.bump().kind else {
                unreachable!("checked above")
            };
            self.defer_value_refusal(&format!(
                "Ion Literals are not supported: {} under key {path} at {operand_at}",
                super::terms::ion_type_name(&text)
            ));
        } else {
            // An Ion literal in parentheses is refused as the Ion literal.
            let mut ahead = self.pos;
            while self
                .tokens
                .get(ahead)
                .is_some_and(|t| t.kind == TokenKind::LParen)
            {
                ahead += 1;
            }
            if !self.tokens.get(ahead).is_some_and(ion_number) {
                self.defer_value_refusal(refusal);
            }
            self.sign_operand()?;
        }
        while arithmetic && self.in_values && !self.in_where {
            let name = match self.peek().kind {
                TokenKind::Plus => "plus",
                TokenKind::Minus => "minus",
                TokenKind::Star => "times",
                TokenKind::Slash => "divide",
                TokenKind::Percent => "modulo",
                TokenKind::Concat => "concat",
                _ => break,
            };
            let name = if path == LITERAL_ROOT {
                name.to_owned()
            } else {
                let mut chars = name.chars();
                chars.next().map_or_else(String::new, |c| {
                    c.to_ascii_uppercase().to_string() + chars.as_str()
                })
            };
            let at = self.span();
            self.replace_deferred(
                refusal,
                format!("Unsupported data type: {name} under key {path} at {at}"),
            );
            self.bump();
            while matches!(self.peek().kind, TokenKind::Plus | TokenKind::Minus) {
                self.bump();
            }
            self.sign_operand()?;
        }
        Ok(())
    }

    /// The operand after a sign: a number or an atom without a sign.
    fn sign_operand(&mut self) -> PResult<()> {
        if self.signed_number().is_none() {
            let at = self.span();
            self.unsigned_atom(&at)?;
        }
        Ok(())
    }

    /// A literal value in parentheses at `path`, with the current token on
    /// the `(`. The parentheses only group it, and a comma of their own
    /// makes a list (measured 2026-11-05: the INSERT value `{'pk': ('k'), 'x':
    /// (5), 'l': [(5)], 'p': (1, 2)}` stores k, 5, [5] and [1, 2]).
    fn literal_in_parentheses(&mut self, path: &str) -> PResult<AttributeValue> {
        if self.list_in_parentheses_ahead() {
            return Ok(AttributeValue::L(self.list_in_parentheses(path)?));
        }
        self.bump();
        let value = self.nested(Nest::Group, |p| p.literal_value(path))?;
        if !self.eat(&TokenKind::RParen) {
            self.note_unread_operator();
            return Err(ParseError::well_formed("Expected RIGHT_PAREN"));
        }
        Ok(value)
    }

    /// Whether the current token is a reserved word where a literal's key or
    /// value starts, not `true`, `false`, `null` or `missing` and not a call.
    /// The service reads the word as a term and answers as it does where a
    /// term starts (measured 2026-12-29 for 246 words as an INSERT key and
    /// value, and for 23 of them as a nested map key and value, a list and bag
    /// member, a SET value and a WHERE literal: `{and: 1}` is "Unexpected
    /// operator", `{'v': create}` "Unexpected token following CREATE" and
    /// `[index]` "Unexpected keyword"). EXEC, which reads the next token as a
    /// name, and NOT before an operand start longer forms and are left out.
    fn at_reserved_word_in_literal(&self) -> bool {
        let TokenKind::Ident(word) = &self.peek().kind else {
            return false;
        };
        !matches!(word_class(word), WordClass::Name | WordClass::Literal)
            && !word.eq_ignore_ascii_case("exec")
            && !(word.eq_ignore_ascii_case("not") && self.not_has_operand())
            && self.nth_kind(1) != Some(&TokenKind::LParen)
    }

    /// Whether the `not` at the cursor is followed by an operand start, which
    /// includes `true`, `false`, `null`, `missing` and `exec`. A following
    /// `not` counts only when an operand follows it: `not not }` has none.
    fn not_has_operand(&self) -> bool {
        self.not_has_operand_at(1)
    }

    fn not_has_operand_at(&self, n: usize) -> bool {
        self.term_starts_at(n)
            || matches!(self.nth_kind(n), Some(TokenKind::Ident(w))
                if word_class(w) == WordClass::Literal
                    || w.eq_ignore_ascii_case("exec")
                    || (w.eq_ignore_ascii_case("not") && self.not_has_operand_at(n + 1)))
    }

    /// The answer for the reserved word [`Parser::at_reserved_word_in_literal`]
    /// found. Only EXEC reads on without an error, and it is left out there.
    fn reserved_word_error(&mut self) -> ParseError {
        self.reserved_word_term()
            .err()
            .unwrap_or_else(|| self.term_error())
    }

    /// Whether the current token, the word `word`, is a name standing alone
    /// inside a literal. A name that starts a path or a call keeps the
    /// syntax error (see [`Parser::literal_value`]).
    pub(super) fn at_name_in_literal(&self, word: &str) -> bool {
        word_class(word) == WordClass::Name
            && !matches!(
                self.tokens.get(self.pos + 1).map(|t| &t.kind),
                Some(TokenKind::Dot | TokenKind::LBracket | TokenKind::LParen)
            )
    }

    /// Refuse `key`, a key of the map at `path` that a member before it
    /// already names, at the position `at` (measured 2026-11-03, before the
    /// statement is authorized and with nothing written):
    ///
    /// * at the top level of an INSERT VALUE, the position of the second
    ///   occurrence, its length the quoted key's: `{'pk': 'd1', 'pk': 'd2',
    ///   'sk': 's'}` is "Duplicate keys in tuple. Key: pk under root at
    ///   1:47:4", for the partition key, the sort key and another attribute;
    /// * in any other map (one nested in a value, a map in a list, a SET
    ///   value, a WHERE literal), the position of that map's opening `{`,
    ///   length 1: in `'m': {'y': {'x': 1, 'x': 2}}` the inner `{` with
    ///   "Key: x under root.y".
    ///
    /// Names differing in case are different names. Like the other refusals
    /// of a literal, it is reported once the statement parses, in its place
    /// among them; of two maps that each repeat a name, the one whose second
    /// name comes first is reported (not measured).
    fn refuse_duplicate_key(&mut self, key: &str, path: &str, at: &str) {
        self.defer(&format!(
            "Duplicate keys in tuple. Key: {key} under {path} at {at}"
        ));
    }

    /// Read a name inside a literal, at `path` inside the value: it parses
    /// and is refused at its position (measured 2026-11-02: in `a IN ((pk,
    /// 1))` the `pk` is root[0]). The value read stands in for it and is
    /// never used. Kept out of [`Parser::literal_value`], which nests.
    fn refuse_name_in_literal(&mut self, path: &str) {
        let at = self.span();
        self.bump();
        self.defer(&format!(
            "Unsupported data type: Id under key {path} at {at}"
        ));
    }
}

/// Whether the text of an Ion literal is a number: an integer, a decimal or
/// a float (`nan` and `inf` too), not a timestamp such as `2020T` or
/// `2020-01-01`.
fn ion_is_number(text: &str) -> bool {
    let t = text.trim();
    if matches!(t, "nan" | "+inf" | "-inf") {
        return true;
    }
    let t = t.strip_prefix('-').unwrap_or(t);
    let date = t.len() > 4 && t.as_bytes()[4] == b'-' && t[..4].bytes().all(|c| c.is_ascii_digit());
    t.starts_with(|c: char| c.is_ascii_digit()) && !t.contains('T') && !date
}

/// The value of a bag the parser refused and read past: a set the engine
/// accepts, never stored since the statement is refused.
fn bag_stand_in(
    numbers_only: bool,
    numbers: BTreeSet<String>,
    strings: BTreeSet<String>,
) -> AttributeValue {
    if numbers_only {
        AttributeValue::NS(numbers)
    } else if strings.is_empty() {
        AttributeValue::SS(BTreeSet::from(["a".to_owned()]))
    } else {
        AttributeValue::SS(strings)
    }
}

fn duplicate_bag_message(members: &[String]) -> String {
    // The service echoes the whole collection in source order, e.g.
    // `Input collection [a, a] contains duplicates.`
    format!(
        "One or more parameter values were invalid: Input collection [{}] contains duplicates.",
        members.join(", ")
    )
}

/// The refusal of a number set with a member written twice, which lists the
/// members as decimals in the order written and names the set's path
/// (measured 2026-12-07: `<<1, 1>>` and `<<+1, 1>>` in a SET value and in an
/// INSERT value are "... Input collection [1, 1] contains duplicates! under
/// root").
fn number_set_duplicates(members: &[String], path: &str) -> String {
    let listed: Vec<String> = members.iter().map(|text| decimal_text(text)).collect();
    format!(
        "One or more parameter values were invalid: Input collection [{}] contains duplicates! \
         under {path}",
        listed.join(", ")
    )
}
