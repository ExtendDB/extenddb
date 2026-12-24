// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn tokenize_simple_comparison() {
    let tokens = tokenize("price > :min").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Ident("price".into()),
            Token::Gt,
            Token::Placeholder("min".into()),
        ]
    );
}

#[test]
fn tokenize_name_ref_and_placeholder() {
    let tokens = tokenize("#n = :v").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::NameRef("n".into()),
            Token::Eq,
            Token::Placeholder("v".into())
        ]
    );
}

#[test]
fn tokenize_all_operators() {
    let tokens = tokenize("= <> < <= > >=").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Eq,
            Token::Ne,
            Token::Lt,
            Token::Le,
            Token::Gt,
            Token::Ge
        ]
    );
}

#[test]
fn tokenize_keywords_case_insensitive() {
    let tokens = tokenize("SET REMOVE add DELETE And Or Not Between In").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Set,
            Token::Remove,
            Token::Add,
            Token::Delete,
            Token::And,
            Token::Or,
            Token::Not,
            Token::Between,
            Token::In,
        ]
    );
}

#[test]
fn tokenize_path_with_index() {
    let tokens = tokenize("items[0].name").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Ident("items".into()),
            Token::LBracket,
            Token::Ident("0".into()),
            Token::RBracket,
            Token::Dot,
            Token::Ident("name".into()),
        ]
    );
}

#[test]
fn tokenize_arithmetic() {
    let tokens = tokenize("price + :tax - :discount").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Ident("price".into()),
            Token::Plus,
            Token::Placeholder("tax".into()),
            Token::Minus,
            Token::Placeholder("discount".into()),
        ]
    );
}

#[test]
fn tokenize_empty_name_ref_rejected() {
    let err = tokenize("# = :v").unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("empty name reference"))
    );
}

#[test]
fn tokenize_empty_placeholder_rejected() {
    let err = tokenize("a = :").unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("empty value placeholder"))
    );
}

#[test]
fn tokenize_invalid_character_rejected() {
    let err = tokenize("a @ b").unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("Syntax error; token:"))
    );
}

#[test]
fn tokenize_exceeds_token_limit() {
    let err = tokenize_with_limit("a = b AND c = d", 3).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("maximum token count"))
    );
}

#[test]
fn tokenize_whitespace_variants() {
    let tokens = tokenize("a\t=\n:v\r").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Ident("a".into()),
            Token::Eq,
            Token::Placeholder("v".into())
        ]
    );
}

#[test]
fn tokenize_empty_input() {
    let tokens = tokenize("").unwrap();
    assert!(tokens.is_empty());
}

#[test]
fn tokenize_function_call() {
    let tokens = tokenize("attribute_exists(#pk)").unwrap();
    assert_eq!(
        tokens,
        vec![
            Token::Ident("attribute_exists".into()),
            Token::LParen,
            Token::NameRef("pk".into()),
            Token::RParen,
        ]
    );
}

#[test]
fn a_name_that_starts_with_an_underscore_is_refused_at_the_underscore() {
    // Amazon DynamoDB's answers, measured 2026-11-14 and 2026-11-18. The
    // condition tokenizer (`None`) leaves the `Invalid <member>:` label
    // to its caller, and `tokenize_for` writes it.
    use super::super::ExpressionKind::{KeyCondition, Projection, Update};
    for (input, kind, near) in [
        ("attribute_exists(_x)", None, "(_x"),
        ("attribute_not_exists(_x)", None, "(_x"),
        ("_x = :v", None, "_x"),
        ("a._b = :v", None, "._b"),
        ("a[0]._b = :v", None, "._b"),
        ("attribute_not_exists(_)", None, "(_)"),
        ("attribute_not_exists(__x)", None, "(__"),
        ("attribute_not_exists(_1)", None, "(_1"),
        ("pk, _x", Some(Projection), ", _x"),
        ("_x", Some(Projection), "_x"),
        ("a._b", Some(Projection), "._b"),
        ("_pk = :v", Some(KeyCondition), "_pk"),
        (
            "pk = :v AND begins_with(_sk, :p)",
            Some(KeyCondition),
            "(_sk",
        ),
        ("SET _x = :v", Some(Update), "SET _x"),
        ("SET a._b = :v", Some(Update), "._b"),
        ("REMOVE _x", Some(Update), "REMOVE _x"),
    ] {
        let (err, label) = match kind {
            None => (tokenize(input).unwrap_err(), String::new()),
            Some(kind) => (
                tokenize_for(input, 4096, kind).unwrap_err(),
                format!("Invalid {kind}: "),
            ),
        };
        let expected = format!("{label}Syntax error; token: \"_\", near: \"{near}\"");
        assert!(
            matches!(&err, DynamoDbError::ValidationException(m) if *m == expected),
            "{input}: {err:?}"
        );
    }
    // An underscore after the first character, and in a placeholder or a
    // value reference, is part of the name (served, same dates).
    let tokens = tokenize("attribute_not_exists(a_b) AND #_x = :_v").unwrap();
    assert_eq!(tokens[2], Token::Ident("a_b".into()));
    assert_eq!(tokens[5], Token::NameRef("_x".into()));
    assert_eq!(tokens[7], Token::Placeholder("_v".into()));
}

#[test]
fn an_expression_of_whitespace_only_is_a_syntax_error_at_its_end() {
    // Amazon DynamoDB answers the end of the expression and puts the whole
    // input in `near` (#1817 for one space; the comment of 2026-12-10 on #839
    // and a comparison with us-east-1 on 2026-12-12 for the other inputs).
    // `tokenize_for` writes the `Invalid <member>:` label, the condition
    // tokenizers leave it to their caller.
    use super::super::ExpressionKind::{Filter, Projection};
    let long = " ".repeat(4096);
    for input in [" ", "  ", "\t", "\n", "\r", " \t\n\r ", long.as_str()] {
        let bare = format!("Syntax error; token: \"<EOF>\", near: \"{input}\"");
        for err in [tokenize(input), tokenize_with_limit(input, 4096)] {
            assert!(
                matches!(&err, Err(DynamoDbError::ValidationException(m)) if *m == bare),
                "{input:?}: {err:?}"
            );
        }
        for kind in [Projection, Filter] {
            let err = tokenize_for(input, 4096, kind);
            let expected = format!("Invalid {kind}: {bare}");
            assert!(
                matches!(&err, Err(DynamoDbError::ValidationException(m)) if *m == expected),
                "{input:?}: {err:?}"
            );
        }
    }
}

#[test]
fn the_empty_string_is_not_a_whitespace_only_expression() {
    // Callers give `""` its own message first, or pass an absent expression
    // as `""`, so the condition tokenizers return an empty list for it.
    assert!(tokenize("").unwrap().is_empty());
    assert!(tokenize_with_limit("", 1).unwrap().is_empty());
    let err = tokenize_for("", 4096, super::super::ExpressionKind::Filter);
    assert!(matches!(
        &err,
        Err(DynamoDbError::ValidationException(m))
            if m == "Invalid FilterExpression: The expression can not be empty;"
    ));
}

#[test]
fn tokenize_multibyte_utf8_near_an_invalid_byte_does_not_panic() {
    // Each input has a character outside the grammar near a two-, three- or
    // four-byte character. The window runs from the start of the previous
    // token to the end of the next one, so both ends fall on a character
    // boundary. In the second and fourth inputs the character outside the
    // grammar is multi-byte itself.
    for input in [
        "\0\0\u{7}#\u{41f}",
        "\u{41f}\u{41f}\u{41f}",
        "a ; \u{1f600}",
        "\u{65e5}\u{65e5}",
        "$  \u{65e5}",
    ] {
        let err = tokenize_with_limit(input, 4096).unwrap_err();
        assert!(
            matches!(err, DynamoDbError::ValidationException(ref msg) if msg.contains("Syntax error")),
            "{input:?}: {err:?}"
        );
    }

    // No token comes before `$`, so the window starts at the start of the
    // expression. It ends after the next token, the three-byte U+65E5.
    let err = tokenize_with_limit("$  \u{65e5}", 4096).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(ref msg)
            if msg.contains("token: \"$\", near: \"$  \u{65e5}\"")),
        "{err:?}"
    );
}

#[test]
fn tokenize_reports_the_whole_invalid_character() {
    // The window starts at the previous token, `=`, as the service answers
    // for `#v = é` in `UNKNOWN_CHARACTER_ROWS`.
    let Err(DynamoDbError::ValidationException(msg)) = tokenize("a = \u{e9}") else {
        panic!("expected a syntax error");
    };
    assert_eq!(msg, "Syntax error; token: \"\u{e9}\", near: \"= \u{e9}\"");
}

#[test]
fn tokenize_for_multibyte_utf8_does_not_panic() {
    // Emoji (4-byte UTF-8) should produce a validation error, not a panic.
    let err = tokenize_for("a = 😀", 4096, super::super::ExpressionKind::KeyCondition).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(ref msg) if msg.contains("Syntax error"))
    );

    // Accented character (2-byte UTF-8)
    let err = tokenize_for("café", 4096, super::super::ExpressionKind::Projection).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(ref msg) if msg.contains("Syntax error"))
    );

    // Multi-byte at the very end
    let err = tokenize_for("x + ñ", 4096, super::super::ExpressionKind::Update).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(ref msg) if msg.contains("Syntax error"))
    );
}

/// The token and window the service reports for a character outside the
/// grammar (measured 2026-10-25), as `(expression, token, near)`.
const UNKNOWN_CHARACTER_ROWS: &[(&str, &str, &str)] = &[
    ("#v = ééé", "é", "= éé"),
    ("#v = é", "é", "= é"),
    ("é = :v", "é", "é ="),
    ("#v = :v AND é", "é", "AND é"),
    ("#v = é #v", "é", "= é #v"),
    ("#v = 日本語", "日", "= 日本"),
    ("#v = 😀x", "😀", "= 😀x"),
    ("#v = $x", "$", "= $x"),
    ("#v = @", "@", "= @"),
    ("#v = aé", "é", "aé"),
    ("abéc = :v", "é", "abéc"),
    ("#longname = é", "é", "= é"),
    ("#v = é é", "é", "= é é"),
    ("(#v = é)", "é", "= é)"),
    ("contains(#v, é)", "é", ", é)"),
    ("#v = :v !", "!", ":v !"),
    ("#v =\té", "é", "=\té"),
    ("#v =é", "é", "=é"),
    ("pk = :v AND é", "é", "AND é"),
    ("SET #v = éé", "é", "= éé"),
    ("#v, $x", "$", ", $x"),
    // No token before the character: the window starts at the start.
    ("  é = :v", "é", "  é ="),
    ("\té = :v", "é", "\té ="),
    ("\n\né = :v", "é", "\n\né ="),
    (" é", "é", " é"),
    ("  $ = :v", "$", "  $ ="),
    ("   éé = :v", "é", "   éé"),
    ("  é SET #v = :v", "é", "  é SET"),
    (" #v = :v AND é", "é", "AND é"),
    (" (é)", "é", "(é)"),
    // U+0000 is removed from the token and the window.
    ("#v = :v AND \0", "", "AND "),
    ("#v = \0x", "", "= x"),
    ("\0#v = :v", "", "#v"),
    ("#v = é\0", "é", "= é"),
    ("#v\0 = :v", "", "#v ="),
    ("#v = :v AND \0\0", "", "AND "),
    ("a\0b = :v", "", "ab"),
    // The next token: two-character operators, a name run, a digit run.
    ("#v é<> :v", "é", "#v é<>"),
    ("#v é<= :v", "é", "#v é<="),
    ("#v é>= :v", "é", "#v é>="),
    ("#v <>é", "é", "<>é"),
    ("#v = é abc", "é", "= é abc"),
    ("#v[é12] = :v", "é", "[é12"),
    ("#v BETWEEN é AND :v", "é", "BETWEEN é AND"),
    // A tab, a line feed or a carriage return before the next token
    // (measured 2026-11-18).
    ("#v = é\tabc", "é", "= é\tabc"),
    ("#v = é\n:v", "é", "= é\n:v"),
    ("#v = é\r:v", "é", "= é\r:v"),
    // A `_` cannot start a name, so the next token is the `_` alone
    // (measured 2026-11-18).
    ("#v = é _abc", "é", "= é _"),
    ("#v = é __x", "é", "= é _"),
    // No token after the character: the window runs to the end of the
    // expression, trailing whitespace kept (measured 2026-11-24).
    ("#v = é   ", "é", "= é   "),
    ("  é  ", "é", "  é  "),
    // A leading byte-order mark is a character outside the grammar too
    // (measured 2026-11-24).
    ("\u{feff}#v = :v", "\u{feff}", "\u{feff}#v"),
];

#[test]
fn unknown_character_reports_the_character_and_the_service_window() {
    for (expr, token, near) in UNKNOWN_CHARACTER_ROWS {
        let expected = format!("Syntax error; token: \"{token}\", near: \"{near}\"");
        let Err(DynamoDbError::ValidationException(msg)) = tokenize(expr) else {
            panic!("{expr}: expected a syntax error");
        };
        assert_eq!(msg, expected, "{expr}");
        let Err(DynamoDbError::ValidationException(msg)) =
            tokenize_for(expr, 4096, super::super::ExpressionKind::Update)
        else {
            panic!("{expr}: expected a syntax error");
        };
        assert_eq!(
            msg,
            format!("Invalid UpdateExpression: {expected}"),
            "{expr}"
        );
    }
}

#[test]
fn redundant_parentheses_before_a_refused_character_are_reported_first() {
    // Measured 2026-12-24 in us-east-1, each request twice. `None` is the
    // syntax error at the `$` with the `near` text shown; every other row
    // answers the parentheses. All rows are checked before the assert, so one
    // run shows every row that differs.
    use super::super::ExpressionKind::{Filter, KeyCondition, Update};
    const PARENS: &str = "The expression has redundant parentheses;";
    let update: &[(&str, Option<&str>)] = &[
        ("SET a = ((:v)) $", None),
        ("SET a = ((:v))$", None),
        ("SET a = ((:v)) é", None),
        ("SET a = ((:v)) #", None),
        ("SET a = ((:v)) :", None),
        ("SET a = ((:v)) _x", None),
        ("SET a = ( (:v) ) $", None),
        ("SET a = (((:v))) $", None),
        ("SET a = ((:v)) :v $", None),
        ("SET a = ((:v)) SET b = :v $", None),
        ("SET a = ((:v)) , $", None),
        ("SET a = :w + (((:v)) $", None),
        ("SET a = ((:v)) + (:v $", None),
        ("SET a = (:v + ((:v)) $", None),
        ("SET a = ((((:v))) + :v $", None),
        ("SET a = ((:v)))) $", None),
        ("SET a = list_append(((b)), :v) $", None),
        ("SET a = if_not_exists(((a))) $", None),
        ("SET a = $ ((:v))", Some("= $ (")),
        ("SET a = ((:v) $)", Some(") $)")),
        ("SET a = (:v) $", Some(") $")),
        ("SET a = (((:v)) $", Some(") $")),
        ("SET a = ((((:v))) $", Some(") $")),
        ("SET a = :w, b = (((:v)) $", Some(") $")),
        ("SET a = if_not_exists((a), :v) $", Some(") $")),
        ("SET a = if_not_exists(((a)) $", Some(") $")),
        ("SET a = list_append(((b)), :v $", Some(":v $")),
    ];
    let condition: &[(&str, Option<&str>)] = &[
        ("((a = :v)) $", None),
        ("((a = :v)) AND $", None),
        ("((a = :v)) #", None),
        ("((a = :v)) :", None),
        ("a = (((:v)) #", None),
        ("(((a = :v)) $", None),
        ("NOT (((a = :v)) $", None),
        ("a = (((:v)) $", None),
        ("a < (((:v)) $", None),
        ("(a = ((:v)) $", None),
        ("((a)) = :v $", None),
        ("a IN (((:v)) $", None),
        ("a IN (:w, ((:v)) $", None),
        ("a BETWEEN ((:v)) AND :w $", None),
        ("attribute_exists(((a))) $", None),
        ("((size(a))) $", None),
        ("((attribute_exists(a))) $", None),
        ("$ ((a = :v))", Some("$ (")),
        ("((a = :v) $", Some(") $")),
        ("attribute_exists((a)) $", Some(") $")),
        ("(attribute_exists((a))) $", Some(") $")),
        ("size((a)) = :v $", Some(":v $")),
        ("a IN ((:v)) $", Some(") $")),
        ("((a)) $", Some(") $")),
        ("((:v)) $", Some(") $")),
        ("( (a) ) $", Some(") $")),
        ("(((a)) $", Some(") $")),
        ("NOT ((a)) $", Some(") $")),
        ("a = :v AND ((b)) $", Some(") $")),
        ("(((size(a))) $", Some(") $")),
        ("attribute_exists(((a)) $", Some(") $")),
    ];
    let key: &[(&str, Option<&str>)] = &[
        ("((pk = :v)) $", None),
        ("(((pk = :v)) $", None),
        ("((pk = :v)) #", None),
        ("((pk = :v)) :", None),
        ("(pk = ((:v)) $", None),
        ("((pk)) $", Some(") $")),
        ("pk = :v AND begins_with((sk), :v) $", Some(") $")),
        ("pk = :v AND begins_with(((sk)), :v $", Some(":v $")),
    ];
    let body = |near: Option<&str>| match near {
        None => PARENS.to_owned(),
        Some(near) => format!("Syntax error; token: \"$\", near: \"{near}\""),
    };
    let mut wrong = Vec::new();
    let mut check = |got: String, want: String| {
        if got != want {
            wrong.push(format!("got {got:?}, want {want:?}"));
        }
    };
    for &(expr, near) in update {
        let got = message(tokenize_for(expr, 4096, Update));
        check(got, format!("Invalid UpdateExpression: {}", body(near)));
    }
    for &(expr, near) in condition {
        // The ConditionExpression tokenizer has no label; its caller adds it.
        check(message(tokenize(expr)), body(near));
        let got = message(tokenize_for(expr, 4096, Filter));
        check(got, format!("Invalid FilterExpression: {}", body(near)));
    }
    for &(expr, near) in key {
        let got = message(tokenize_for(expr, 4096, KeyCondition));
        check(
            got,
            format!("Invalid KeyConditionExpression: {}", body(near)),
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_projection_refusal_is_not_redundant_parentheses() {
    // The service answers both with a syntax error at the first `(`
    // (measured 2026-12-24, #2701). ExtendDB answers the `$`, as main does.
    // Only the parentheses answer is ruled out here.
    for expr in ["((a)) $", "a, ((b)) $"] {
        let err = message(tokenize_for(
            expr,
            4096,
            super::super::ExpressionKind::Projection,
        ));
        assert!(!err.contains("redundant parentheses"), "{expr}: {err}");
    }
}

fn message(result: Result<Vec<Token>, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}
