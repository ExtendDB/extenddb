// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The Ion text inside a backtick literal.
//!
//! The service reads the text between the backticks as Ion and refuses the
//! literal by the type of its one value (`INT`, `FLOAT`, `DECIMAL`,
//! `TIMESTAMP`, `SYMBOL`, `STRING`, `CLOB`, `BLOB`, `LIST`, `SEXP`,
//! `STRUCT`, `BOOL`, `NULL`). Text that does not read as exactly one value
//! fails to lex, so the statement gets the "wasn't well formed" prefix with
//! nothing after it, in every clause (measured 2026-12-29 and 2026-12-30 on
//! about 1,500 literals: `a-b`, `1 2`, `[1`, `+1`, `01`, `1e`, `.5`,
//! `2020-13-01T`, `{{ab}}`, `{a}`, `(1, 2)`, `"s"::1`, `"\q"`, `$10` and an
//! empty literal do not read). An annotation (`ann::5`) does not change the
//! type, and `null.<type>` is that type (`null.int` is `INT`).
//!
//! Space is a blank, a tab, a line feed or a carriage return; a form feed and
//! a vertical tab are not. A block comment, and a line comment that a line
//! feed or a carriage return ends, are space anywhere space may be, and may
//! follow a value with none before it (`1/*c*/` and `[1, // c` then a line
//! break then `2]` read; `1 // c` with no line break after it does not). A
//! version marker `$ion_1_0` and a struct annotated `$ion_symbol_table` at
//! the top are system values and are not the literal's value (`$ion_1_0 1` is
//! `INT`, `$ion_1_0` alone does not read). `$1` to `$9` are symbols; a
//! larger symbol id reads only when a symbol table defines it.

mod number;
mod text;

pub(super) use text::closing_backtick;

/// The type the service names for the Ion text `text`, or `None` when the
/// text is not exactly one Ion value.
#[must_use]
pub fn ion_type(text: &str) -> Option<&'static str> {
    let mut r = Reader {
        s: text.chars().collect(),
        i: 0,
        max_symbol: SYSTEM_SYMBOLS,
        table: None,
    };
    let mut found = None;
    loop {
        r.skip_space()?;
        if r.peek().is_none() {
            return found;
        }
        if r.system_value()? {
            continue;
        }
        if found.is_some() {
            return None;
        }
        found = Some(r.value()?);
    }
}

/// The symbol ids every Ion 1.0 reader knows (`$1` to `$9`).
const SYSTEM_SYMBOLS: u64 = 9;

#[derive(Clone, Copy, PartialEq)]
enum Context {
    Top,
    List,
    Sexp,
    Struct,
}

impl Context {
    fn close(self) -> char {
        match self {
            Context::List => ']',
            Context::Sexp => ')',
            _ => '}',
        }
    }
}

/// An open container, while its members are read.
struct Frame {
    context: Context,
    /// The text of the field name the container is the value of.
    field: String,
    members: u64,
}

/// What a local symbol table being read defines.
#[derive(Default)]
struct Table {
    /// `imports: $ion_symbol_table` keeps the symbols defined so far.
    append: bool,
    symbols: u64,
}

/// What one value position holds.
enum Item {
    Scalar(&'static str),
    Open(Context),
}

struct Reader {
    s: Vec<char>,
    i: usize,
    /// The largest symbol id defined.
    max_symbol: u64,
    /// Set while a local symbol table is read.
    table: Option<Table>,
}

const NULL_TYPES: &[(&str, &str)] = &[
    ("null", "NULL"),
    ("bool", "BOOL"),
    ("int", "INT"),
    ("float", "FLOAT"),
    ("decimal", "DECIMAL"),
    ("timestamp", "TIMESTAMP"),
    ("symbol", "SYMBOL"),
    ("string", "STRING"),
    ("clob", "CLOB"),
    ("blob", "BLOB"),
    ("list", "LIST"),
    ("sexp", "SEXP"),
    ("struct", "STRUCT"),
];

fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

fn is_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || c == '$'
}

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$'
}

fn is_operator_char(c: char) -> bool {
    "!#%&*+-./;<=>?@^`|~".contains(c)
}

/// Words that are values, so not a symbol: not an annotation and not a field
/// name (measured 2026-12-30: `{null:1}`, `{nan:1}` and `true::1` do not
/// read, `{Null:1}` and `{inf:1}` do).
fn is_keyword(word: &str) -> bool {
    matches!(word, "null" | "true" | "false" | "nan")
}

impl Reader {
    fn peek(&self) -> Option<char> {
        self.s.get(self.i).copied()
    }

    fn at(&self, n: usize) -> Option<char> {
        self.s.get(self.i + n).copied()
    }

    fn starts(&self, text: &str) -> bool {
        text.chars().enumerate().all(|(n, c)| self.at(n) == Some(c))
    }

    fn eat(&mut self, c: char) -> bool {
        let found = self.peek() == Some(c);
        if found {
            self.i += 1;
        }
        found
    }

    fn expect(&mut self, c: char) -> Option<()> {
        self.eat(c).then_some(())
    }

    /// Whether the character `n` ahead may follow a number, a timestamp or
    /// `+inf`: the end, space, a comment, a quote or a bracket (measured
    /// 2026-12-30: `1/*c*/` reads, `(1/2)`, `(1+2)` and `(1a)` do not).
    fn stop_at(&self, n: usize) -> bool {
        match self.at(n) {
            None => true,
            Some('/') => matches!(self.at(n + 1), Some('*' | '/')),
            Some(c) => {
                is_space(c) || matches!(c, ',' | ']' | '}' | ')' | '[' | '{' | '(' | '"' | '\'')
            }
        }
    }

    /// Space and comments. `None` on an unclosed block comment or a line
    /// comment that no line break ends.
    fn skip_space(&mut self) -> Option<()> {
        loop {
            match self.peek() {
                Some(c) if is_space(c) => self.i += 1,
                Some('/') if self.at(1) == Some('*') => {
                    self.i += 2;
                    while !self.starts("*/") {
                        self.peek()?;
                        self.i += 1;
                    }
                    self.i += 2;
                }
                Some('/') if self.at(1) == Some('/') => {
                    self.i += 2;
                    while !matches!(self.peek()?, '\n' | '\r') {
                        self.i += 1;
                    }
                }
                _ => return Some(()),
            }
        }
    }

    fn word(&mut self) -> String {
        let start = self.i;
        while self.peek().is_some_and(is_ident_char) {
            self.i += 1;
        }
        self.s[start..self.i].iter().collect()
    }

    /// A symbol word, refused when it is a symbol id (`$10`) that no symbol
    /// table defines (measured 2026-12-30: `$9` and `$09` read, `$10`,
    /// `$010`, `[$10]`, `{$10:1}` and `$10::1` do not).
    fn symbol_word(&self, word: &str) -> Option<()> {
        match word.strip_prefix('$') {
            Some(id) if !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) => {
                let id = id.bytes().fold(0u64, |v, b| {
                    v.saturating_mul(10).saturating_add(u64::from(b - b'0'))
                });
                (id <= self.max_symbol).then_some(())
            }
            _ => Some(()),
        }
    }

    /// A system value at the top: a version marker or a local symbol table.
    /// `Some(false)` when the text here is a user value.
    fn system_value(&mut self) -> Option<bool> {
        let start = self.i;
        if self.peek() != Some('$') {
            return Some(false);
        }
        let word = self.word();
        self.skip_space()?;
        if !self.starts("::") {
            // Only Ion 1.0 is read (measured 2026-12-30: `$ion_1_1 1` and
            // `$ion_2_0 1` do not read). A marker forgets the local symbols.
            if let Some(version) = word.strip_prefix("$ion_")
                && version.split('_').count() == 2
                && version
                    .split('_')
                    .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            {
                if version != "1_0" {
                    return None;
                }
                self.max_symbol = SYSTEM_SYMBOLS;
                return Some(true);
            }
            self.i = start;
            return Some(false);
        }
        if word != "$ion_symbol_table" {
            self.i = start;
            return Some(false);
        }
        self.i += 2;
        self.skip_space()?;
        if self.peek() != Some('{') || self.at(1) == Some('{') {
            self.i = start;
            return Some(false);
        }
        // shortcut: a table's imports of shared tables are not read; only
        // `imports: $ion_symbol_table` and `symbols` are. Upgrade when a
        // shared table import is measured.
        self.table = Some(Table::default());
        self.value()?;
        let table = self.table.take()?;
        let base = if table.append {
            self.max_symbol
        } else {
            SYSTEM_SYMBOLS
        };
        self.max_symbol = base.saturating_add(table.symbols);
        Some(true)
    }

    /// One value with its annotations, read with a stack of open containers
    /// so that nesting uses no call depth.
    fn value(&mut self) -> Option<&'static str> {
        let mut stack: Vec<Frame> = Vec::new();
        let mut first = None;
        loop {
            let context = stack.last().map_or(Context::Top, |f| f.context);
            let mut field = String::new();
            if context == Context::Struct {
                field = self.field_name()?;
                self.skip_space()?;
                self.expect(':')?;
                self.skip_space()?;
            }
            let start = self.i;
            let mut need_separator = true;
            match self.item(context)? {
                Item::Scalar(kind) => {
                    first.get_or_insert(kind);
                    self.member_read(&mut stack, &field, start);
                }
                Item::Open(context) => {
                    first.get_or_insert(match context {
                        Context::List => "LIST",
                        Context::Sexp => "SEXP",
                        _ => "STRUCT",
                    });
                    stack.push(Frame {
                        context,
                        field,
                        members: 0,
                    });
                    need_separator = false;
                }
            }
            // Close the containers that end here, then find the next value.
            loop {
                let Some(frame) = stack.last() else {
                    return first;
                };
                let context = frame.context;
                self.skip_space()?;
                if self.eat(context.close()) {
                    let closed = stack.pop()?;
                    self.container_closed(&stack, &closed);
                    self.member_read(&mut stack, "", usize::MAX);
                    need_separator = true;
                    continue;
                }
                if need_separator && context != Context::Sexp {
                    self.expect(',')?;
                    need_separator = false;
                    continue;
                }
                break;
            }
        }
    }

    /// Count a member read in the innermost container, and note a local
    /// symbol table's `imports: $ion_symbol_table`. `field` is the member's
    /// field name and `start` where a scalar member's text began.
    fn member_read(&mut self, stack: &mut [Frame], field: &str, start: usize) {
        let Some(frame) = stack.last_mut() else {
            return;
        };
        frame.members += 1;
        if stack.len() == 1
            && field == "imports"
            && let Some(table) = &mut self.table
            && self
                .s
                .get(start..self.i)
                .is_some_and(|text| text.iter().copied().eq("$ion_symbol_table".chars()))
        {
            table.append = true;
        }
    }

    /// Note the `symbols` list of a local symbol table being read.
    fn container_closed(&mut self, stack: &[Frame], closed: &Frame) {
        if stack.len() == 1
            && closed.context == Context::List
            && closed.field == "symbols"
            && let Some(table) = &mut self.table
        {
            table.symbols = closed.members;
        }
    }

    /// A field name: a string, a quoted symbol or a symbol word that is not a
    /// keyword. Returns its text as written, quotes dropped.
    fn field_name(&mut self) -> Option<String> {
        let start = self.i;
        match self.peek()? {
            '"' => self.short_string()?,
            '\'' if self.starts("'''") => self.long_strings()?,
            '\'' => self.quoted_symbol()?,
            c if is_ident_start(c) => {
                let word = self.word();
                if is_keyword(&word) {
                    return None;
                }
                self.symbol_word(&word)?;
            }
            _ => return None,
        }
        let text: String = self.s[start..self.i].iter().collect();
        Some(text.trim_matches(|c| c == '"' || c == '\'').to_owned())
    }

    /// The annotations and the value at one position: a scalar read whole, or
    /// the open bracket of a container.
    fn item(&mut self, context: Context) -> Option<Item> {
        loop {
            let start = self.i;
            let annotation = match self.peek()? {
                '\'' if !self.starts("'''") => self.quoted_symbol(),
                c if is_ident_start(c) => {
                    let word = self.word();
                    if is_keyword(&word) {
                        None
                    } else {
                        self.symbol_word(&word)
                    }
                }
                _ => None,
            };
            if annotation.is_some() {
                self.skip_space()?;
                if self.starts("::") {
                    self.i += 2;
                    self.skip_space()?;
                    continue;
                }
            }
            self.i = start;
            return self.bare(context);
        }
    }

    fn bare(&mut self, context: Context) -> Option<Item> {
        let c = self.peek()?;
        let open = match c {
            '[' => Some(Context::List),
            '(' => Some(Context::Sexp),
            '{' if self.at(1) != Some('{') => Some(Context::Struct),
            _ => None,
        };
        if let Some(open) = open {
            self.i += 1;
            return Some(Item::Open(open));
        }
        let kind = match c {
            '{' => self.lob()?,
            '"' => self.short_string().map(|()| "STRING")?,
            '\'' if self.starts("'''") => self.long_strings().map(|()| "STRING")?,
            '\'' => self.quoted_symbol().map(|()| "SYMBOL")?,
            c if is_ident_start(c) => {
                let word = self.word();
                match word.as_str() {
                    "true" | "false" => "BOOL",
                    "nan" => "FLOAT",
                    "null" if self.peek() == Some('.') => {
                        self.i += 1;
                        let ty = self.word();
                        NULL_TYPES.iter().find(|(n, _)| *n == ty).map(|(_, t)| *t)?
                    }
                    "null" => "NULL",
                    _ => {
                        self.symbol_word(&word)?;
                        "SYMBOL"
                    }
                }
            }
            '+' | '-' if self.starts(if c == '+' { "+inf" } else { "-inf" }) && self.stop_at(4) => {
                self.i += 4;
                "FLOAT"
            }
            c if c.is_ascii_digit()
                || (c == '-' && self.at(1).is_some_and(|d| d.is_ascii_digit())) =>
            {
                self.number_or_timestamp()?
            }
            c if context == Context::Sexp && is_operator_char(c) => {
                while self.peek().is_some_and(is_operator_char) {
                    self.i += 1;
                }
                "SYMBOL"
            }
            _ => return None,
        };
        Some(Item::Scalar(kind))
    }
}

#[cfg(test)]
mod tests;
