// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Ion numbers and timestamps.

use super::Reader;

impl Reader {
    /// A run of digits with single `_` between digits, per `digit`. Returns
    /// how many digits it held.
    fn digits(&mut self, digit: impl Fn(char) -> bool) -> Option<usize> {
        if !self.peek().is_some_and(&digit) {
            return None;
        }
        let mut n = 0;
        while self.peek().is_some_and(&digit) {
            self.i += 1;
            n += 1;
            if self.peek() == Some('_') {
                self.i += 1;
                if !self.peek().is_some_and(&digit) {
                    return None;
                }
            }
        }
        Some(n)
    }

    fn fixed_digits(&mut self, n: usize) -> Option<u32> {
        let mut v = 0;
        for _ in 0..n {
            v = v * 10 + self.peek()?.to_digit(10)?;
            self.i += 1;
        }
        Some(v)
    }

    pub(super) fn number_or_timestamp(&mut self) -> Option<&'static str> {
        if (0..4).all(|n| self.at(n).is_some_and(|c| c.is_ascii_digit()))
            && matches!(self.at(4), Some('-' | 'T'))
        {
            return self.timestamp().map(|()| "TIMESTAMP");
        }
        self.eat('-');
        let radix = match (self.peek(), self.at(1)) {
            (Some('0'), Some('x' | 'X')) => Some(16),
            (Some('0'), Some('b' | 'B')) => Some(2),
            _ => None,
        };
        if let Some(radix) = radix {
            self.i += 2;
            self.digits(|c| c.is_digit(radix))?;
            return self.stop_at(0).then_some("INT");
        }
        // No leading zero before more digits (`01` and `-01` do not read).
        if self.peek() == Some('0') && self.at(1).is_some_and(|c| c.is_ascii_digit() || c == '_') {
            return None;
        }
        self.digits(|c| c.is_ascii_digit())?;
        let mut kind = "INT";
        let mut fraction = 0;
        if self.eat('.') {
            kind = "DECIMAL";
            if self.peek().is_some_and(|c| c.is_ascii_digit()) {
                fraction = self.digits(|c| c.is_ascii_digit())?;
            }
        }
        if let Some(e) = self.peek().filter(|c| matches!(c, 'e' | 'E' | 'd' | 'D')) {
            self.i += 1;
            let negative = self.peek() == Some('-');
            if matches!(self.peek(), Some('+' | '-')) {
                self.i += 1;
            }
            let start = self.i;
            self.digits(|c| c.is_ascii_digit())?;
            if matches!(e, 'e' | 'E') {
                kind = "FLOAT";
            } else {
                kind = "DECIMAL";
                self.decimal_scale(start, negative, fraction)?;
            }
        }
        self.stop_at(0).then_some(kind)
    }

    /// A decimal's exponent, written from `start`, and its scale (the
    /// fraction digits less the exponent) are 32-bit signed integers
    /// (measured 2026-12-30: `1d2147483647`, `1d-2147483647` and
    /// `1.5d-2147483646` read, `1d2147483648`, `1d-2147483648` and
    /// `1.5d-2147483647` do not).
    fn decimal_scale(&self, start: usize, negative: bool, fraction: usize) -> Option<()> {
        let magnitude = self.s[start..self.i]
            .iter()
            .filter_map(|c| c.to_digit(10))
            .fold(0i64, |v, d| {
                v.saturating_mul(10).saturating_add(i64::from(d))
            });
        let exponent = if negative { -magnitude } else { magnitude };
        let scale = i64::try_from(fraction).ok()? - exponent;
        (i32::try_from(exponent).is_ok() && i32::try_from(scale).is_ok()).then_some(())
    }

    /// `YYYY T`, `YYYY-MM T`, `YYYY-MM-DD[T]` or a date and a time with an
    /// offset (`2020-01-02T03:04Z`, `...T03:04:05.6+01:00`). Year 0000 does
    /// not read.
    fn timestamp(&mut self) -> Option<()> {
        let year = self.fixed_digits(4)?;
        if year == 0 {
            return None;
        }
        if self.eat('T') {
            return self.stop_at(0).then_some(());
        }
        self.expect('-')?;
        let month = self.fixed_digits(2)?;
        if !(1..=12).contains(&month) {
            return None;
        }
        if self.eat('T') {
            return self.stop_at(0).then_some(());
        }
        self.expect('-')?;
        let day = self.fixed_digits(2)?;
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let days = match month {
            2 if leap => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        if !(1..=days).contains(&day) {
            return None;
        }
        if !self.eat('T') || self.stop_at(0) {
            return self.stop_at(0).then_some(());
        }
        self.clock(23)?;
        if self.eat(':') {
            if self.fixed_digits(2)? > 59 {
                return None;
            }
            if self.eat('.') {
                self.digits(|c| c.is_ascii_digit())?;
            }
        }
        if !self.eat('Z') {
            if !matches!(self.peek(), Some('+' | '-')) {
                return None;
            }
            self.i += 1;
            self.clock(23)?;
        }
        self.stop_at(0).then_some(())
    }

    /// `hh:mm` with `hh` at most `max_hour`.
    fn clock(&mut self, max_hour: u32) -> Option<()> {
        let hour = self.fixed_digits(2)?;
        self.expect(':')?;
        let minute = self.fixed_digits(2)?;
        (hour <= max_hour && minute <= 59).then_some(())
    }
}
