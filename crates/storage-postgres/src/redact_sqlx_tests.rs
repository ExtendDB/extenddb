// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! [`redact`] against the password sqlx reads from the same string.

use super::redact;
use sqlx::postgres::PgConnectOptions;

/// The password sqlx reads from `s`, or `None` when sqlx refuses `s` or
/// reads no password. `PgConnectOptions` has no getter for it; its `Debug`
/// output holds it as `password: Some("...")`.
fn sqlx_password(s: &str) -> Option<String> {
    let options = s.parse::<PgConnectOptions>().ok()?;
    let debug = format!("{options:?}");
    let start = debug.find("password: Some(\"")? + "password: Some(\"".len();
    let mut value = String::new();
    let mut chars = debug[start..].chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => value.extend(chars.next()),
            '"' => return Some(value),
            c => value.push(c),
        }
    }
    None
}

/// The markers `Z<digits>Q` in `text`.
fn markers(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut found = Vec::new();
    for (i, _) in text.match_indices('Z') {
        let digits = bytes[i + 1..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if digits > 0 && bytes.get(i + 1 + digits) == Some(&b'Q') {
            found.push(text[i..i + digits + 2].to_owned());
        }
    }
    found
}

/// The markers of the password sqlx reads from `s` that `redact(s)` shows.
fn shown_markers(s: &str) -> Option<Vec<String>> {
    let password = sqlx_password(s)?;
    let shown: String = redact(s)
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    Some(
        markers(&password)
            .into_iter()
            .filter(|m| shown.contains(m.as_str()))
            .collect(),
    )
}

#[test]
fn sqlx_reads_a_key_split_by_a_tab_or_line_break_and_redact_hides_it() {
    let forms = [
        "postgresql://u@h/d?{KEY}=Z1Q",
        "postgresql://h/d?sslmode=require&{KEY}=Z1Q",
        "postgres:///d?host=/tmp&{KEY}=Z1Q",
        "postgresql://u:PW@h/d?sslmode=require&{KEY}=Z1Q",
    ];
    let mut cases = 0;
    for key in ["password", "sslpassword"] {
        for c in ['\t', '\n', '\r'] {
            for at in 0..=key.len() {
                let split = format!("{}{c}{}", &key[..at], &key[at..]);
                for form in forms {
                    let s = form.replace("{KEY}", &split);
                    let shown = redact(&s);
                    assert!(!shown.contains("Z1Q"), "{s:?} -> {shown:?}");
                    if key == "password" {
                        // sqlx reads the split key as `password`.
                        assert_eq!(sqlx_password(&s).as_deref(), Some("Z1Q"), "{s:?}");
                    }
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 3 * (9 + 12) * forms.len());
}

#[test]
fn sqlx_reads_a_scheme_split_by_a_tab_or_line_break_and_redact_hides_it() {
    let scheme = "postgresql://";
    for c in ['\t', '\n', '\r'] {
        for at in 0..=scheme.len() {
            let s = format!("{}{c}{}u:Z1Q@h/d", &scheme[..at], &scheme[at..]);
            assert_eq!(sqlx_password(&s).as_deref(), Some("Z1Q"), "{s:?}");
            let shown = redact(&s);
            assert_eq!(shown, "postgresql://u:***@h/d", "{s:?}");
        }
    }
}

#[test]
fn what_redact_hides_whole_sqlx_refuses() {
    for s in [
        "SENTINEL7771441",
        "",
        "SECRET=",
        "host=127.0.0.1 user=edb password=SENTINELPW",
        "host=h password=SEC\\ host=x",
        "\u{a0}postgresql://u:SECRET@h/d",
    ] {
        assert!(s.parse::<PgConnectOptions>().is_err(), "{s:?}");
        assert_eq!(redact(s), "***", "{s:?}");
    }
}

/// A xorshift generator with a fixed seed, so a failure reproduces.
fn generator() -> impl FnMut(usize) -> usize {
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    move |n| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % n as u64).unwrap()
    }
}

/// `pieces` joined, each `M` replaced by a unique marker `Z<n>Q`.
fn join_marked(pieces: &[&str]) -> String {
    let mut s = String::new();
    let mut marker = 0;
    for &piece in pieces {
        if piece == "M" {
            marker += 1;
            s.push_str(&format!("Z{marker}Q"));
        } else {
            s.push_str(piece);
        }
    }
    s
}

const SCHEMES: [&str; 8] = [
    "postgresql://",
    "postgres://",
    "POSTGRES://",
    " postgresql://",
    "post\tgres://",
    "pg://",
    "x+y.z://",
    "http://",
];

/// Random strings: half free sequences of URL pieces, half URLs with a user
/// information password and query pairs whose keys may hold a tab, LF or
/// CR, both with noise pieces inserted. Each value piece is a unique marker.
/// No marker of the password sqlx reads appears in what [`redact`] shows.
#[test]
fn no_random_string_shows_a_password_sqlx_reads() {
    #[rustfmt::skip]
    const PIECES: [&str; 32] = [
        "u", ":", "@", "/", "?", "&", "=", "#", "%", "%40", "%26", "%3A", "+",
        "password", "sslpassword", "Password", "pass", "word", "pass%77ord",
        "\t", "\n", "\r", " ", "\\", "\u{1}", "h", "h:5432", "d", "host=",
        "sslmode=require", "user=", "//",
    ];
    const VALUE: [&str; 11] = ["M", "M", "M", "@", ":", "&", "/", "?", "#", "%40", "\\"];
    #[rustfmt::skip]
    const KEYS: [&str; 7] = [
        "password", "password", "sslpassword", "Password", "pass%77ord", "sslmode", "user",
    ];
    let mut next = generator();
    let (mut read, mut leaks) = (0, Vec::new());
    for _ in 0..200_000 {
        let mut pieces: Vec<&str> = Vec::new();
        if next(20) > 0 {
            pieces.push(SCHEMES[next(SCHEMES.len())]);
        }
        if next(2) == 0 {
            for _ in 0..2 + next(14) {
                pieces.push(if next(5) == 0 {
                    "M"
                } else {
                    PIECES[next(PIECES.len())]
                });
            }
        } else {
            if next(2) == 0 {
                pieces.extend(["u", ":"]);
                pieces.extend((0..1 + next(3)).map(|_| VALUE[next(VALUE.len())]));
                pieces.push("@");
            }
            pieces.extend(["h", "/d"]);
            for pair in 0..next(4) {
                pieces.push(if pair == 0 { "?" } else { "&" });
                let key = KEYS[next(KEYS.len())];
                let at = next(key.len() + 1);
                pieces.push(&key[..at]);
                if next(2) == 0 {
                    pieces.push(["\t", "\n", "\r"][next(3)]);
                }
                pieces.extend([&key[at..], "="]);
                pieces.extend((0..1 + next(3)).map(|_| VALUE[next(VALUE.len())]));
            }
            for _ in 0..next(3) {
                let at = next(pieces.len() + 1);
                pieces.insert(at, PIECES[next(PIECES.len())]);
            }
        }
        let s = join_marked(&pieces);
        let Some(shown) = shown_markers(&s) else {
            continue;
        };
        if !markers(&sqlx_password(&s).unwrap_or_default()).is_empty() {
            read += 1;
        }
        if !shown.is_empty() {
            leaks.push(format!("{s:?} -> {:?}", redact(&s)));
        }
    }
    println!("{read} of 200000 strings gave sqlx a password that holds a marker");
    assert!(
        read > 15_000,
        "only {read} strings gave sqlx a marked password"
    );
    assert!(
        leaks.is_empty(),
        "{} leaks:\n{}",
        leaks.len(),
        leaks.join("\n")
    );
}

/// What sqlx connects to: host, port, database and user name.
fn server(options: &PgConnectOptions) -> (String, u16, Option<String>, String) {
    (
        options.get_host().to_owned(),
        options.get_port(),
        options.get_database().map(str::to_owned),
        options.get_username().to_owned(),
    )
}

/// Random URLs whose only secret is a user information password without raw
/// `@`, `/`, `?` or `#`, with query values that hold them. sqlx reads the
/// shown string as the same host, port, database and user name as the
/// original, and no marker of the password is shown. The one exception is a
/// URL with no user information and a `:` (a port, an IPv6 literal or a query
/// value) before an `@` in its query: the `:` may start a password with a raw
/// `/`, so everything from it to the last `@` is hidden. Those are counted
/// apart.
#[test]
fn the_shown_url_names_the_server_sqlx_reads() {
    const USERS: [&str; 3] = ["u", "edb", "my%40user"];
    const PASSWORD: [&str; 5] = ["M", "M", "%40", "%3A", "x"];
    const HOSTS: [&str; 4] = ["h", "127.0.0.1", "[::1]", "db.invalid"];
    const DATABASES: [&str; 4] = ["", "/d", "/my%40db", "/d.b"];
    const KEYS: [&str; 4] = ["application_name", "options", "host_label", "sslmode"];
    const VALUE: [&str; 9] = ["M", "a", "@", ":", "/", "?", "%40", "node1", "+"];
    let mut next = generator();
    let (mut compared, mut colon_and_at, mut leaks, mut wrong) = (0, 0, Vec::new(), Vec::new());
    for _ in 0..100_000 {
        let mut pieces: Vec<&str> = vec![SCHEMES[next(SCHEMES.len())]];
        let userinfo = next(3) > 0;
        if userinfo {
            pieces.push(USERS[next(USERS.len())]);
            if next(3) > 0 {
                pieces.push(":");
                pieces.extend((0..1 + next(3)).map(|_| PASSWORD[next(PASSWORD.len())]));
            }
            pieces.push("@");
        }
        pieces.push(HOSTS[next(HOSTS.len())]);
        let port = next(2) == 0;
        if port {
            pieces.push(":5432");
        }
        pieces.push(DATABASES[next(DATABASES.len())]);
        for pair in 0..next(4) {
            pieces.push(if pair == 0 { "?" } else { "&" });
            let key = KEYS[next(KEYS.len())];
            pieces.extend([key, "="]);
            if key == "sslmode" {
                pieces.push("prefer");
            } else {
                pieces.extend((0..1 + next(3)).map(|_| VALUE[next(VALUE.len())]));
            }
        }
        let s = join_marked(&pieces);
        let Ok(original) = s.parse::<PgConnectOptions>() else {
            continue;
        };
        let shown = redact(&s);
        if let Some(shown_markers) = shown_markers(&s)
            && !shown_markers.is_empty()
        {
            leaks.push(format!("{s:?} -> {shown:?}"));
        }
        let after_scheme = s.find("://").map_or(0, |i| i + 3);
        let colon_before_at = s[after_scheme..]
            .find('@')
            .is_some_and(|at| s[after_scheme..after_scheme + at].contains(':'));
        if !userinfo && colon_before_at {
            colon_and_at += 1;
            continue;
        }
        compared += 1;
        let read = shown.parse::<PgConnectOptions>().map(|o| server(&o));
        if read.as_ref().ok() != Some(&server(&original)) {
            wrong.push(format!("{s:?} -> {shown:?}: {read:?}"));
        }
    }
    println!(
        "{compared} URLs compared, {colon_and_at} with no user information and a `:` before an `@`"
    );
    assert!(compared > 50_000, "only {compared} URLs compared");
    assert!(
        leaks.is_empty(),
        "{} leaks:\n{}",
        leaks.len(),
        leaks.join("\n")
    );
    assert!(
        wrong.is_empty(),
        "{} wrong servers:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(20)].join("\n")
    );
}
