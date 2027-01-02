// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Quoted Ion text (strings, quoted symbols, lobs) and the scan for the
//! backtick that closes a literal.
//!
//! Measured 2026-12-30, each literal sent twice in an INSERT value. Escapes
//! are `\0 \a \b \t \n \f \r \v \? \/ \' \" \\`, `\x` with two hex digits,
//! `\u` with four and `\U` with eight, as a code point outside the
//! surrogates (a high `\u` surrogate followed by a low one reads), and a
//! backslash before a line break, which continues the text. A clob takes no
//! `\u` or `\U`, and a `"..."` clob no line continuation. A raw control
//! character other than a tab, a vertical tab or a form feed does not read in
//! a string, a long string or a long clob; a quoted symbol and a `"..."`
//! clob take it.

use super::{Reader, is_space};

/// The escapes a text takes.
#[derive(Clone, Copy)]
struct Escapes {
    unicode: bool,
    line_continuation: bool,
}

const STRING: Escapes = Escapes {
    unicode: true,
    line_continuation: true,
};
const SHORT_CLOB: Escapes = Escapes {
    unicode: false,
    line_continuation: false,
};
const LONG_CLOB: Escapes = Escapes {
    unicode: false,
    line_continuation: true,
};

/// A raw character a string, a long string or a long clob refuses.
fn is_refused_control(c: char) -> bool {
    matches!(c, '\0'..='\x08' | '\x0e'..='\x1f')
}

/// The offset of the backtick that closes a literal in `chars`, the text
/// after the opening one. The service skips quoted text, comments and lobs
/// (measured 2026-12-29 and 2026-12-30: `` `"a`b"` `` is a STRING of width
/// 7, and a backtick in `/* ` */ 1`, in `1 // a`b` before a line feed and in
/// `{{"a`b"}}` does not close). In quoted text only a backslash before the
/// quote is skipped, so `"a\`b"` closes at the backtick and `"\\"` does not
/// end at its last quote. A lob ends at the first `}}`.
pub(in crate::partiql::lexer) fn closing_backtick(chars: &[char]) -> Option<usize> {
    let at = |n: usize| chars.get(n).copied();
    let find = |from: usize, end: &str| {
        let end: Vec<char> = end.chars().collect();
        (from..chars.len()).find(|&n| chars[n..].starts_with(&end))
    };
    let mut i = 0;
    loop {
        match at(i)? {
            '`' => return Some(i),
            '{' if at(i + 1) == Some('{') => i = find(i + 2, "}}")? + 2,
            '/' if at(i + 1) == Some('*') => i = find(i + 2, "*/")? + 2,
            '/' if at(i + 1) == Some('/') => {
                i += 2;
                while !matches!(at(i)?, '\n' | '\r') {
                    i += 1;
                }
            }
            q @ ('"' | '\'') => {
                let long = q == '\'' && at(i + 1) == Some('\'') && at(i + 2) == Some('\'');
                let quote: &[char] = if long {
                    &['\'', '\'', '\'']
                } else {
                    std::slice::from_ref(&chars[i])
                };
                i += quote.len();
                while !chars[i.min(chars.len())..].starts_with(quote) {
                    i += if at(i)? == '\\' && at(i + 1) == Some(q) {
                        2
                    } else {
                        1
                    };
                }
                i += quote.len();
            }
            _ => i += 1,
        }
    }
}

impl Reader {
    fn hex(&mut self, n: usize) -> Option<u32> {
        let mut v = 0;
        for _ in 0..n {
            v = v * 16 + self.peek()?.to_digit(16)?;
            self.i += 1;
        }
        Some(v)
    }

    /// One escape, from its backslash.
    fn escape(&mut self, escapes: Escapes) -> Option<()> {
        self.i += 1;
        let c = self.peek()?;
        self.i += 1;
        match c {
            '0' | 'a' | 'b' | 't' | 'n' | 'f' | 'r' | 'v' | '?' | '/' | '\'' | '"' | '\\' => {
                Some(())
            }
            'x' => self.hex(2).map(drop),
            'u' if escapes.unicode => match self.hex(4)? {
                0xD800..=0xDBFF => (self.starts("\\u") && {
                    self.i += 2;
                    (0xDC00..=0xDFFF).contains(&self.hex(4)?)
                })
                .then_some(()),
                0xDC00..=0xDFFF => None,
                _ => Some(()),
            },
            'U' if escapes.unicode => {
                let v = self.hex(8)?;
                (v <= 0x10_FFFF && !(0xD800..=0xDFFF).contains(&v)).then_some(())
            }
            '\n' if escapes.line_continuation => Some(()),
            '\r' if escapes.line_continuation => {
                self.eat('\n');
                Some(())
            }
            _ => None,
        }
    }

    /// The body of a quoted text up to the unescaped `quote`, on one line.
    fn quoted_body(&mut self, quote: char, escapes: Escapes, controls: bool) -> Option<()> {
        loop {
            match self.peek()? {
                '\\' => self.escape(escapes)?,
                '\n' | '\r' => return None,
                c if c == quote => {
                    self.i += 1;
                    return Some(());
                }
                c if !controls && is_refused_control(c) => return None,
                _ => self.i += 1,
            }
        }
    }

    pub(super) fn short_string(&mut self) -> Option<()> {
        self.i += 1;
        self.quoted_body('"', STRING, false)
    }

    /// A `'quoted symbol'`.
    pub(super) fn quoted_symbol(&mut self) -> Option<()> {
        self.i += 1;
        self.quoted_body('\'', STRING, true)
    }

    /// One `'''...'''` part.
    fn long_string(&mut self, escapes: Escapes) -> Option<()> {
        self.i += 3;
        while !self.starts("'''") {
            match self.peek()? {
                '\\' => self.escape(escapes)?,
                c if is_refused_control(c) => return None,
                _ => self.i += 1,
            }
        }
        self.i += 3;
        Some(())
    }

    /// `'''...'''` parts with only space between them read as one string.
    pub(super) fn long_strings(&mut self) -> Option<()> {
        self.long_string(STRING)?;
        loop {
            let before = self.i;
            self.skip_space()?;
            if self.starts("'''") {
                self.long_string(STRING)?;
            } else {
                self.i = before;
                return Some(());
            }
        }
    }

    /// `{{ base64 }}` (BLOB) or `{{ "ascii" }}` (CLOB). Base64 text is a
    /// multiple of 4 characters that does not start with `=` (measured
    /// 2026-12-30: `{{a=b=}}` and `{{a===}}` read, `{{====}}` and
    /// `{{=abc}}` do not).
    pub(super) fn lob(&mut self) -> Option<&'static str> {
        self.i += 2;
        self.skip_lob_space();
        let start = self.i;
        let kind = match self.peek()? {
            '"' => {
                self.i += 1;
                self.quoted_body('"', SHORT_CLOB, true)?;
                "CLOB"
            }
            '\'' if self.starts("'''") => {
                self.long_string(LONG_CLOB)?;
                loop {
                    self.skip_lob_space();
                    if !self.starts("'''") {
                        break;
                    }
                    self.long_string(LONG_CLOB)?;
                }
                "CLOB"
            }
            _ => {
                if self.peek() == Some('=') {
                    return None;
                }
                let mut n = 0;
                while self
                    .peek()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '='))
                {
                    n += 1;
                    self.i += 1;
                    self.skip_lob_space();
                }
                if n % 4 != 0 {
                    return None;
                }
                "BLOB"
            }
        };
        if kind == "CLOB" && !self.s[start..self.i].iter().all(char::is_ascii) {
            return None;
        }
        self.skip_lob_space();
        self.starts("}}").then(|| {
            self.i += 2;
            kind
        })
    }

    fn skip_lob_space(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.i += 1;
        }
    }
}
