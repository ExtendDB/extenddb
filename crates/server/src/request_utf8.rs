// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The answers to a request body whose strings hold an invalid UTF-8 byte or
//! a lone surrogate escape: which such bodies pass the check before
//! authentication ([`string_content_fault`]), and the text the service sends
//! for one after authentication ([`invalid_utf8_refusal`]).

use extenddb_core::error::DynamoDbError;

/// Whether the parser error `fault` is for the content of a string only: an
/// invalid UTF-8 byte or a lone surrogate escape. The service passes both
/// before authentication (measured 2026-12-24, us-east-1: unsigned, each is a
/// `MissingAuthenticationTokenException` at 0, 10, 60 and 200 wrappers).
pub(crate) fn string_content_fault(fault: &serde_json::Error) -> bool {
    let text = fault.to_string();
    [
        "invalid unicode code point",
        "lone leading surrogate in hex escape",
        "unexpected end of hex escape",
    ]
    .iter()
    .any(|prefix| text.starts_with(prefix))
}

/// The refusal the service sends, after authentication, for a body that
/// passes the syntax check and holds an invalid UTF-8 byte: `malformed input
/// around byte N` (measured 2026-12-24 and 2026-12-25, us-east-1, 32 byte
/// sequences and 109 strings with escapes, 2 sends each). The service reads
/// only the first value of the body. N is the offset of the text of the string
/// that holds the bad byte, plus the length in UTF-8 of that text before the
/// bad byte with its escapes decoded (a lone surrogate escape counts 3), plus
/// 0 for a continuation byte or one of F8 to FF, 2 for a lead byte C0 to EF
/// and 3 for F0 to F7. Escapes in an earlier string count as written.
/// `None` when the first value is not an object, holds no such byte, or the
/// string holds an escape that is not valid. The service answers a first
/// value that is not an object as it does without the bad byte (measured
/// 2026-12-31, us-east-1, 2 sends per row: `["a\xff"]` and `[1,"a\xff"]` get
/// the message-less refusal, `"a\xff"` the text for any string, #2078).
/// Whitespace before the object counts in N.
// shortcut: the service decodes only the members it reads and accepts the
// bytes ED A0 to ED BF in a string; this refuses a bad byte in any member and
// those bytes, until #2868 lands.
pub(crate) fn invalid_utf8_refusal(body: &[u8]) -> Option<DynamoDbError> {
    if crate::request_syntax::first_token(body) != Some(b'{') {
        return None;
    }
    let end = crate::request_syntax::skip_value(body).ok()?;
    let at = std::str::from_utf8(&body[..end]).err()?.valid_up_to();
    let mut start = 0;
    let (mut in_string, mut i) = (false, 0);
    while i < at {
        match body[i] {
            b'"' => {
                in_string = !in_string;
                if in_string {
                    start = i + 1;
                }
            }
            b'\\' if in_string => i += 1,
            _ => {}
        }
        i += 1;
    }
    let around = start
        + decoded_len(&body[start..at])?
        + match body[at] {
            0xC0..=0xEF => 2,
            0xF0..=0xF7 => 3,
            _ => 0,
        };
    Some(DynamoDbError::SerializationException(format!(
        "malformed input around byte {around}"
    )))
}

/// The length in UTF-8 of the text of a JSON string, escapes decoded. A pair
/// of surrogate escapes is one character of 4 bytes, a lone one counts 3.
/// `None` for a `\u` that is not followed by four hex digits.
fn decoded_len(text: &[u8]) -> Option<usize> {
    let hex = |digits: Option<&[u8]>| -> Option<u32> {
        let digits = std::str::from_utf8(digits?).ok()?;
        digits
            .bytes()
            .all(|b| b.is_ascii_hexdigit())
            .then(|| u32::from_str_radix(digits, 16).ok())?
    };
    let (mut i, mut len) = (0, 0);
    while i < text.len() {
        if text[i] != b'\\' {
            i += 1;
            len += 1;
        } else if text.get(i + 1) == Some(&b'u') {
            let unit = hex(text.get(i + 2..i + 6))?;
            i += 6;
            if (0xD800..0xDC00).contains(&unit)
                && text.get(i..i + 2) == Some(b"\\u")
                && hex(text.get(i + 2..i + 6)).is_some_and(|low| (0xDC00..0xE000).contains(&low))
            {
                i += 6;
                len += 4;
                continue;
            }
            len += match unit {
                ..=0x7F => 1,
                0x80..=0x7FF => 2,
                _ => 3,
            };
        } else {
            i += 2;
            len += 1;
        }
    }
    Some(len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request_parse::{nesting_depth, parse_request_value};

    /// Measured 2026-12-24 and 2026-12-25, us-east-1, 2 sends per row, signed:
    /// the text of the refusal of an invalid UTF-8 byte in the key attribute
    /// `pk` of a GetItem. Each row is the text before the bad sequence, the
    /// sequence, and the offset from the start of the string's text.
    #[test]
    fn an_invalid_utf8_byte_names_the_offset_the_service_names() {
        let rows: [(&[u8], &[u8], usize); 30] = [
            (b"", b"\x80", 0),
            (b"", b"\xbf", 0),
            (b"", b"\xc0", 2),
            (b"", b"\xc2\x41", 2),
            (b"", b"\xe0\x80\x80", 2),
            (b"", b"\xe2\x82", 2),
            (b"", b"\xed\xa0", 2),
            (b"", b"\xf0", 3),
            (b"", b"\xf0\x90\x80", 3),
            (b"", b"\xf4\x90\x80\x80", 3),
            (b"", b"\xf5", 3),
            (b"", b"\xf8", 0),
            (b"", b"\xff", 0),
            (b"", b"\xff\xff", 0),
            (br"\u0041\u0041", b"\xff", 2),
            (br"\n\n", b"\xff", 2),
            (br"\\", b"\xff", 1),
            (br"\u00e9", b"\xff", 2),
            (br"\u20ac", b"\xff", 3),
            (br"\u0000", b"\xff", 1),
            (br"\u0800", b"\xff", 3),
            (br"\ud83d\ude00", b"\xff", 4),
            (br"\ud800", b"\xff", 3),
            (br"\udc00", b"\xff", 3),
            (br"\ud800\u0041", b"\xff", 4),
            (br"\ud83d\ud83d\ude00", b"\xff", 7),
            (br"\ud800\ud800", b"\xff", 6),
            (br"\u0041", b"\xc2\x41", 3),
            (br"\u0041", b"\xf0", 4),
            (b"\xc3\xa9\\u0041b", b"\xff", 4),
        ];
        for (before, sequence, offset) in rows {
            let body = [
                br#"{"TableName":"t","Key":{"pk":{"S":""#.as_slice(),
                before,
                sequence,
                b"abc\"}}}",
            ]
            .concat();
            let start = br#"{"TableName":"t","Key":{"pk":{"S":""#.len();
            match parse_request_value(&body, nesting_depth(&body)) {
                Err(DynamoDbError::SerializationException(m)) => {
                    assert_eq!(
                        m,
                        format!("malformed input around byte {}", start + offset),
                        "{before:?} {sequence:?}"
                    );
                }
                answer => panic!("{before:?} {sequence:?}: {answer:?}"),
            }
        }
    }

    /// The bad byte can sit in a key name or after strings with escapes, which
    /// count as written (measured 2026-12-25, us-east-1, 2 sends per row), and
    /// the first bad byte in body order is named. A bad byte after the first
    /// value is not read, and a syntax fault keeps the empty text.
    #[test]
    fn the_offset_follows_the_string_that_holds_the_bad_byte() {
        let refused = |body: &[u8]| match parse_request_value(body, nesting_depth(body)) {
            Err(DynamoDbError::SerializationException(m)) => m,
            answer => panic!("{body:?}: {answer:?}"),
        };
        let key = br#"{"TableName":"oracle-1196-x","Key":{"p\u0041\u0041"#;
        let body = [key.as_slice(), b"\xffk\":{\"S\":\"a\"}}}"].concat();
        assert_eq!(refused(&body), "malformed input around byte 40");
        let body = br#"{"TableName":"or\u0041\ncle","Key":{"pk":{"S":"\u0041\u0041"},"q":{"S":""#;
        let body = [body.as_slice(), b"\xff\"}}}"].concat();
        assert_eq!(
            refused(&body),
            format!("malformed input around byte {}", body.len() - 5)
        );
        let body = b"{\"a\":\"\xc3\xa9\xe2\x82\xac\xff\",\"b\":\"\xc0\"}";
        assert_eq!(refused(body), "malformed input around byte 11");
        let after = [br#"{"a":"b"}"#.as_slice(), b"\xff"].concat();
        assert!(invalid_utf8_refusal(&after).is_none());
        let both = b"{\"a\":\"\xff\",}".to_vec();
        assert!(refused(&both).is_empty());
    }

    /// Measured 2026-12-31, us-east-1, 2 sends per row, signed. An escaped
    /// quote counts as written, in the bad byte's own string, in a key name
    /// and in an earlier string. White space before the object counts.
    #[test]
    fn an_escaped_quote_counts_as_written() {
        let rows: [(&[u8], usize); 5] = [
            (b"{\"TableName\":\"oracle-2884-a\",\"Key\":{\"pk\":{\"S\":\"a\\\"b\\\"c\xffabc\"}}}", 52),
            (b"{\"TableName\":\"oracle-2884-a\",\"Key\":{\"q\\\"x\":{\"S\":\"ab\xffabc\"}}}", 51),
            (b"{\"TableName\":\"oracle-2884-a\\\"\",\"Key\":{\"pk\":{\"S\":\"ab\xffabc\"}}}", 51),
            (b"{\"TableName\":\"noarev-2884-a\\\"b\",\"Key\":{\"pk\":{\"S\":\"xy\\\"z\xff\"}}}", 54),
            (b"  {\"TableName\":\"t\xff\"}", 17),
        ];
        for (body, offset) in rows {
            match parse_request_value(body, nesting_depth(body)) {
                Err(DynamoDbError::SerializationException(m)) => {
                    assert_eq!(
                        m,
                        format!("malformed input around byte {offset}"),
                        "{body:?}"
                    );
                }
                answer => panic!("{body:?}: {answer:?}"),
            }
        }
    }

    /// Measured 2026-12-31, us-east-1, 2 sends per row, signed: a first value
    /// that is not an object gets the refusal with no message on GetItem,
    /// DescribeTable and ListStreams, as it does without the bad byte.
    #[test]
    fn a_first_value_that_is_not_an_object_names_no_byte() {
        let bodies: [&[u8]; 5] = [
            b"[\"a\xff\"]",
            b"[{\"S\":\"a\xff\"}]",
            b"[[[\"a\xff\"]]]",
            b"[1,\"a\xff\"]",
            b"\"a\xff\"",
        ];
        for body in bodies {
            assert!(invalid_utf8_refusal(body).is_none(), "{body:?}");
        }
        // The service answers a top-level string with a text of its own (#2078).
        for body in &bodies[..4] {
            match parse_request_value(body, nesting_depth(body)) {
                Err(DynamoDbError::SerializationException(m)) => assert!(m.is_empty(), "{body:?}"),
                answer => panic!("{body:?}: {answer:?}"),
            }
        }
    }

    /// Measured 2026-12-31, us-east-1, 2 sends per row, signed: a bad byte
    /// before a member 5199, 5300 or 20000 levels deep is named, at byte 26 in
    /// the table name of a DescribeTable and at byte 48 in a GetItem key.
    #[test]
    fn a_bad_byte_is_named_past_the_depth_ceiling() {
        let deep = |levels: usize| ["[".repeat(levels), "]".repeat(levels)].concat();
        for levels in [5199, 5300, 20000] {
            let rows = [
                (
                    format!(
                        "{{\"TableName\":\"edbv-2884-a-\u{1}t\",\"X\":{}}}",
                        deep(levels)
                    ),
                    26,
                ),
                (
                    format!(
                        "{{\"TableName\":\"oracle-2884-a\",\"Key\":{{\"pk\":{{\"S\":\"a\u{1}b\"}}}},\"X\":{}}}",
                        deep(levels)
                    ),
                    48,
                ),
            ];
            for (text, offset) in rows {
                let body: Vec<u8> = text
                    .bytes()
                    .map(|b| if b == 1 { 0xff } else { b })
                    .collect();
                match parse_request_value(&body, nesting_depth(&body)) {
                    Err(DynamoDbError::SerializationException(m)) => {
                        assert_eq!(
                            m,
                            format!("malformed input around byte {offset}"),
                            "{levels}"
                        );
                    }
                    answer => panic!("{levels}: {answer:?}"),
                }
            }
        }
    }
}
