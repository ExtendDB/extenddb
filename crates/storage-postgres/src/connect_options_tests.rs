// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! [`parse`] against the errors sqlx gives for the same strings.

use super::{Refused, parse};
use sqlx::postgres::PgConnectOptions;

/// Text that stands for a secret: every string below puts it where sqlx
/// reads a value it refuses, or next to that value.
const SECRET: &str = "RETPW";

const BASE: &str = "postgresql://extenddb@127.0.0.1:5432/extenddb_catalog";

/// sqlx's own error text for `s`, which must be a refusal.
fn sqlx_text(s: &str) -> String {
    match s.parse::<PgConnectOptions>() {
        Ok(_) => panic!("sqlx accepts {s}"),
        Err(e) => e.to_string(),
    }
}

/// The refusal [`parse`] gives for `s`, checked to quote no [`SECRET`].
fn refusal(s: &str) -> Refused {
    let refused = parse(s).expect_err("parse refuses what sqlx refuses");
    let text = refused.to_string();
    assert!(!text.contains(SECRET), "{text:?} quotes the secret");
    refused
}

#[test]
fn the_issue_string_names_sslmode_and_not_its_value() {
    let s = format!("{BASE}?password=SEC&sslmode={SECRET}");
    assert!(sqlx_text(&s).contains(SECRET), "sqlx quotes the value");
    let refused = refusal(&s);
    assert_eq!(refused, Refused::Parameter("sslmode"));
    let text = refused.to_string();
    assert!(text.contains("sslmode"), "{text}");
    assert!(!text.contains("SEC"), "{text}");
    assert!(!text.contains("password="), "{text}");
}

#[test]
fn each_key_sqlx_refuses_is_named_without_its_value() {
    let cases = [
        ("sslmode", "sslmode", "ssl_mode"),
        ("ssl-mode", "ssl-mode", "ssl_mode"),
        ("port", "port", "invalid digit"),
        ("hostaddr", "hostaddr", "invalid IP address"),
        (
            "statement-cache-capacity",
            "statement-cache-capacity",
            "invalid digit",
        ),
    ];
    for (key, named, sqlx_says) in cases {
        let s = format!("{BASE}?password=SEC&{key}={SECRET}");
        assert!(
            sqlx_text(&s).contains(sqlx_says),
            "{key}: {}",
            sqlx_text(&s)
        );
        let refused = refusal(&s);
        assert_eq!(refused, Refused::Parameter(named), "{key}");
        assert!(refused.to_string().contains(named), "{key}: {refused}");
    }
}

#[test]
fn a_part_that_is_not_utf8_is_named() {
    let cases = [
        (format!("postgresql://u:p@%2F{SECRET}%FF:5432/db"), "host"),
        (format!("postgresql://u:p@%2f{SECRET}%FF:5432/db"), "host"),
        // sqlx decodes the host only when it names a socket directory, so
        // it reads this one as written and refuses the user name.
        (
            format!("postgresql://{SECRET}%FF:p@%FF:5432/db"),
            "user name",
        ),
        (format!("postgresql://{SECRET}%FF:p@h:5432/db"), "user name"),
        (format!("postgresql://u:{SECRET}%FF@h:5432/db"), "password"),
        (
            format!("postgresql://u:p@h:5432/{SECRET}%FF"),
            "database name",
        ),
    ];
    for (s, part) in cases {
        assert!(sqlx_text(&s).contains("utf-8"), "{s}: {}", sqlx_text(&s));
        assert_eq!(refusal(&s), Refused::NotUtf8(part), "{s}");
    }
}

#[test]
fn a_number_out_of_range_is_named_with_the_range() {
    let cases = [
        ("port=70000", "port", "0 to 65535"),
        (
            "statement-cache-capacity=-1",
            "statement-cache-capacity",
            "from 0 to",
        ),
        (
            "statement-cache-capacity=99999999999999999999999",
            "statement-cache-capacity",
            "from 0 to",
        ),
    ];
    for (query, key, range) in cases {
        let s = format!("{BASE}?password={SECRET}&{query}");
        sqlx_text(&s);
        let refused = refusal(&s);
        assert_eq!(refused, Refused::Parameter(key), "{query}");
        assert!(refused.to_string().contains(range), "{query}: {refused}");
    }
}

#[test]
fn a_string_that_is_no_url_is_refused_without_its_text() {
    for s in [
        format!("host=h user=u password={SECRET}"),
        format!("postgresql://u:{SECRET}@h:99999/db"),
        format!("postgresql://u:{SECRET}@[::1/db"),
    ] {
        let refused = refusal(&s);
        assert!(matches!(refused, Refused::NotAUrl(_)), "{s}: {refused:?}");
    }
}

#[test]
fn the_first_refused_parameter_is_named_as_sqlx_reads_them_in_order() {
    let s = format!("{BASE}?port=x&sslmode={SECRET}");
    assert!(sqlx_text(&s).contains("invalid digit"), "{}", sqlx_text(&s));
    assert_eq!(refusal(&s), Refused::Parameter("port"));
    let s = format!("{BASE}?sslmode={SECRET}&port=x");
    assert!(sqlx_text(&s).contains("ssl_mode"), "{}", sqlx_text(&s));
    assert_eq!(refusal(&s), Refused::Parameter("sslmode"));
}

#[test]
fn a_string_sqlx_accepts_is_read_as_sqlx_reads_it() {
    for s in [
        format!("{BASE}?sslmode=VERIFY-FULL&port=6000"),
        format!("{BASE}?password=SEC&{SECRET}=x"),
        "postgresql://u:p@%2Frun%2Fpostgresql:5432/db".to_owned(),
    ] {
        let ours = parse(&s).expect("sqlx accepts it");
        let theirs: PgConnectOptions = s.parse().expect("sqlx accepts it");
        assert_eq!(format!("{ours:?}"), format!("{theirs:?}"), "{s}");
    }
}

#[test]
fn a_key_the_server_quotes_after_a_password_is_refused_by_its_name() {
    let cases = [
        ("password=SEC&user=RETPW", "user"),
        ("password=SEC&dbname=RETPW", "dbname"),
        ("password=SEC&options=RETPW", "options"),
        ("password=SEC&options[RETPW]=on", "options[...]"),
        ("password=SEC&options[work_mem]=RETPW", "options[...]"),
        ("password=SEC&sslmode=disable&dbname=RETPW", "dbname"),
        ("sslpassword=SEC&user=RETPW", "user"),
        // sqlx decodes the keys before it compares them.
        ("pass%77ord=SEC&us%65r=RETPW", "user"),
        // A password key sqlx does not read is a secret all the same.
        ("Password=SEC&user=RETPW", "user"),
        ("PASSWORD=SEC&dbname=RETPW", "dbname"),
        ("ssl_password=SEC&options=RETPW", "options"),
        ("SSL-Password=SEC&options[work_mem]=RETPW", "options[...]"),
        // A key before the password does not end the search.
        ("user=app&password=SEC&dbname=RETPW", "dbname"),
        ("options=-c%20geqo%3Doff&password=SEC&user=RETPW", "user"),
    ];
    for (query, named) in cases {
        let s = format!("{BASE}?{query}");
        s.parse::<PgConnectOptions>().expect("sqlx accepts it");
        let refused = refusal(&s);
        assert_eq!(refused, Refused::AfterPassword(named), "{query}");
        let text = refused.to_string();
        assert!(text.contains(&format!("the {named} parameter")), "{text}");
        assert!(!text.contains("SEC"), "{text}");
    }
}

#[test]
fn those_keys_before_the_password_and_other_keys_after_it_are_read() {
    for query in [
        "user=u&dbname=d&options=-c%20work_mem%3D4MB&options[geqo]=off&password=SEC",
        "password=SEC&sslmode=disable&application_name=a&host=h&port=6000",
        "password=SEC&hostaddr=127.0.0.1&sslrootcert=ca.pem&statement-cache-capacity=7",
        // sqlx compares keys case-sensitively, so it reads neither of these.
        "password=SEC&User=u&DBNAME=d",
        // sqlx reads `options[...]` only with its closing `]`.
        "password=SEC&options[geqo=off",
    ] {
        let s = format!("{BASE}?{query}");
        let ours = parse(&s).expect("sqlx accepts it");
        let theirs: PgConnectOptions = s.parse().expect("sqlx accepts it");
        assert_eq!(format!("{ours:?}"), format!("{theirs:?}"), "{query}");
    }
}

#[test]
fn the_remedy_names_the_place_of_each_key() {
    let cases = [
        (
            "user",
            "before the password parameter or as the user name of the URL, and",
        ),
        (
            "dbname",
            "before the password parameter or as the path of the URL, and",
        ),
        ("options", "before the password parameter, and"),
    ];
    for (key, place) in cases {
        let text = Refused::AfterPassword(key).to_string();
        assert!(text.contains(place), "{text}");
        assert!(
            text.ends_with("write each & in a password as %26"),
            "{text}"
        );
    }
}

#[test]
fn a_host_or_port_after_a_password_key_is_found() {
    use super::{AfterPassword, endpoint_after_password};
    let cases = [
        ("password=SEC&host=RETPW", true, false),
        ("Password=SEC&port=7777", false, true),
        ("user=u&password=SEC&host=%2Frun%2Fpostgresql", true, false),
        ("host=h&password=SEC&port=1", false, true),
        ("password=SEC&port=1&host=h", true, true),
        ("host=h&port=6000&password=SEC", false, false),
        ("host=h", false, false),
        ("password=SEC&hostaddr=::1", false, false),
    ];
    for (query, host, port) in cases {
        let found = endpoint_after_password(&format!("{BASE}?{query}"));
        assert_eq!(found, AfterPassword { host, port }, "{query}");
    }
}
