// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::{MESSAGE_NOT_SHOWN, embedded_option, hide_secrets_in, hide_secrets_in_error, redact};

const TOKEN: &str = "TokZq7Wx9Vb";

#[test]
fn each_secret_option_value_is_hidden() {
    let keys = [
        "authMechanismProperties",
        "tlsCertificateKeyFilePassword",
        "proxyUsername",
        "proxyPassword",
    ];
    let rows = keys
        .into_iter()
        .flat_map(|key| [key.to_owned(), key.to_uppercase()]);
    for (row, key) in rows.enumerate() {
        let value = if key.eq_ignore_ascii_case("authMechanismProperties") {
            format!("AWS_SESSION_TOKEN:{TOKEN}")
        } else {
            TOKEN.to_owned()
        };
        let uri = format!("mongodb://127.0.0.1:27017/?replicaSet=rs0&{key}={value}");
        let shown = redact(&uri);
        assert_eq!(
            shown,
            format!("mongodb://127.0.0.1:27017/?replicaSet=rs0&{key}=***"),
            "row {row}"
        );
        assert!(!shown.contains(TOKEN), "row {row}");
    }
}

#[test]
fn an_entry_in_the_wrong_form_is_hidden() {
    let shown = redact(&format!(
        "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN={TOKEN}&tls=true"
    ));
    assert_eq!(shown, "mongodb://h/?authMechanismProperties=***");
}

/// An unencoded `&` in a hidden value would start a pair of its own, so
/// everything after the first hidden value is hidden, shown options too.
#[test]
fn a_hidden_value_hides_the_rest_of_the_string() {
    for (row, rest) in [
        format!("AWS_SESSION_TOKEN:Tok&{TOKEN}"),
        format!("AWS_SESSION_TOKEN:Tok&{TOKEN}=x"),
        format!("AWS_SESSION_TOKEN:Tok&replicaSet={TOKEN}"),
    ]
    .into_iter()
    .enumerate()
    {
        let shown = redact(&format!(
            "mongodb://h/?directConnection=true&authMechanismProperties={rest}"
        ));
        assert_eq!(
            shown, "mongodb://h/?directConnection=true&authMechanismProperties=***",
            "row {row}"
        );
    }
}

/// An unknown key may be a secret itself: a base64 token pasted without
/// its key reads as a key when its padding holds `=`.
#[test]
fn an_unknown_option_or_a_pair_with_no_equals_sign_is_hidden_whole() {
    assert_eq!(
        redact(&format!(
            "mongodb://h/?tls=true&authMechanismProperty={TOKEN}&w=majority"
        )),
        "mongodb://h/?tls=true&***"
    );
    assert_eq!(
        redact(&format!("mongodb://h/?directConnection=true&{TOKEN}pad==")),
        "mongodb://h/?directConnection=true&***"
    );
    assert_eq!(
        redact(&format!("mongodb://h/?{TOKEN}=1")),
        "mongodb://h/?***"
    );
    assert_eq!(
        redact(&format!("mongodb://h/?tls=true&{TOKEN}&w=majority")),
        "mongodb://h/?tls=true&***"
    );
    assert_eq!(redact(&format!("mongodb://h/?{TOKEN}")), "mongodb://h/?***");
}

#[test]
fn shown_options_are_kept_as_written() {
    for uri in [
        "mongodb://127.0.0.1:27017/?replicaSet=rs0&directConnection=true",
        "mongodb://h/db?ReadPreference=primary&W=majority&wtimeoutMS=2500&appName=x",
        "mongodb://h/?tls=true&tlsCAFile=/etc/ca.pem&authSource=admin&authMechanism=SCRAM-SHA-256",
        "mongodb://h/?replicaSet=rs0&readPreference=secondary&readPreferenceTags=dc:ny,rack:1",
        "mongodb://h/?",
        "mongodb://h",
    ] {
        assert_eq!(redact(uri), uri);
    }
}

#[test]
fn several_hosts_keep_every_host() {
    assert_eq!(
        redact(&format!(
            "mongodb://alice:{TOKEN}@h1:27017,h2:27018,h3/db?replicaSet=rs0&\
             authMechanismProperties=AWS_SESSION_TOKEN:{TOKEN}"
        )),
        "mongodb://alice:***@h1:27017,h2:27018,h3/db?replicaSet=rs0&authMechanismProperties=***"
    );
    assert_eq!(
        redact(&format!(
            "mongodb+srv://cluster.example.com/?authMechanismProperties=AWS_SESSION_TOKEN:{TOKEN}"
        )),
        "mongodb+srv://cluster.example.com/?authMechanismProperties=***"
    );
}

/// The user information is read as before: the password is hidden whole,
/// a user with no password and an `@` or `:` in the options are kept.
#[test]
fn the_user_information_is_read_as_before() {
    for (uri, shown) in [
        (
            "mongodb://alice:p@ss:w/rd@host:27017/db?replicaSet=rs0",
            "mongodb://alice:***@host:27017/db?replicaSet=rs0",
        ),
        (
            "mongodb://alice:secret@host/?appName=x:y@z",
            "mongodb://alice:***@host/?appName=x:y@z",
        ),
        ("mongodb://alice@host:27017/", "mongodb://alice@host:27017/"),
        ("mongodb://:secret@host/", "mongodb://:***@host/"),
        // Nothing tells which part of a string with no scheme is secret.
        ("not a uri", "***"),
        ("u:Zq7Wx9VbKp3@127.0.0.1:27099/", "***"),
        // A `://` later in the string is not a scheme.
        ("u:Zq7Wx9VbKp3@127.0.0.1:27099/?x=mongodb://", "***"),
    ] {
        assert_eq!(redact(uri), shown, "{uri}");
    }
}

/// A password with an unencoded `?`: the driver ends the hosts there and
/// reads the text before it as hosts and the text after it as options.
/// With an `@` after the first `?` and none before it, the user information
/// is read to the last `@`.
#[test]
fn a_password_with_an_unencoded_question_mark_is_hidden() {
    for (uri, shown) in [
        (
            "mongodb://u:Zq7?Wx9VbKp3@127.0.0.1:27099/",
            "mongodb://u:***@127.0.0.1:27099/",
        ),
        (
            "mongodb://u:Zq7?Wx9V=Kp3@127.0.0.1:27099/?replicaSet=rs0",
            "mongodb://u:***@127.0.0.1:27099/?replicaSet=rs0",
        ),
        // The text after the `?` reads as a shown option.
        (
            "mongodb://u:Zq7?appName=Wx9VbKp3@127.0.0.1:27099/",
            "mongodb://u:***@127.0.0.1:27099/",
        ),
        ("mongodb://u:Zq7?w=Wx9VbKp3@host/", "mongodb://u:***@host/"),
        (
            "mongodb://u:Zq7?tls=Wx9VbKp3@host/",
            "mongodb://u:***@host/",
        ),
        (
            "mongodb://u:Zq7/x?ssl=Wx9VbKp3@host/",
            "mongodb://u:***@host/",
        ),
        // A password of digits: the text before the `?` reads as a host
        // with a decimal port, with or without a `/` and a database.
        (
            "mongodb://u:27017?appName=Wx9VbKp3@127.0.0.1:27099/",
            "mongodb://u:***@127.0.0.1:27099/",
        ),
        (
            "mongodb://u:27017/db?appName=Wx9VbKp3@host/",
            "mongodb://u:***@host/",
        ),
        (
            "mongodb://u:2024/x?w=Wx9VbKp3@127.0.0.1:27099/",
            "mongodb://u:***@127.0.0.1:27099/",
        ),
        ("mongodb://u:1/?tls=Wx9VbKp3@host/", "mongodb://u:***@host/"),
        (
            "mongodb://u:443/a?replicaSet=Wx9VbKp3@h1,h2/?replicaSet=rs0",
            "mongodb://u:***@h1,h2/?replicaSet=rs0",
        ),
        (
            "mongodb://u:27017,v:27018/db?ssl=Wx9VbKp3@host/",
            "mongodb://u:***@host/",
        ),
        // A user name that starts with `[`, which no IPv6 literal follows.
        (
            "mongodb://[u:Zq7Wx9]/?appName=Wx9VbKp3@host/",
            "mongodb://[u:***@host/",
        ),
        // A user name with a `/` or `?` before the `:` is hidden too.
        ("mongodb://h/db?w=majority&appName=x:y@z", "mongodb://***@z"),
        ("mongodb://h/?appName=Wx9VbKp3@host/", "mongodb://***@host/"),
    ] {
        assert_eq!(redact(uri), shown, "{uri}");
    }
}

/// A shown option value with an `@` and no `@` before the first `?` is read
/// the same way, so it is hidden with the hosts before it.
#[test]
fn a_shown_value_with_an_at_sign_hides_the_hosts_before_it() {
    for (uri, shown) in [
        (
            "mongodb://127.0.0.1:27017/?appName=x:y@z",
            "mongodb://127.0.0.1:***@z",
        ),
        (
            "mongodb://h1:27017,h2:27018/db?appName=x:y@z",
            "mongodb://h1:***@z",
        ),
        ("mongodb://127.0.0.1/?appName=x:y@z", "mongodb://***@z"),
        // An `@` before the `?` ends the user information as before.
        (
            "mongodb://alice:secret@host/?appName=x:y@z",
            "mongodb://alice:***@host/?appName=x:y@z",
        ),
    ] {
        assert_eq!(redact(uri), shown, "{uri}");
    }
}

/// A shown option whose value holds `;`, `=` or `&`, raw or encoded, may
/// hold another option, so it is hidden whole with the rest.
#[test]
fn a_shown_value_that_holds_another_option_is_hidden() {
    for (uri, shown) in [
        (
            format!("mongodb://h/?directConnection=true;authMechanismProperties=KEY:{TOKEN}"),
            "mongodb://h/?***",
        ),
        (
            format!("mongodb://h/?replicaSet=rs0&appName=x%26authMechanismProperties=KEY:{TOKEN}"),
            "mongodb://h/?replicaSet=rs0&***",
        ),
        (
            format!(
                "mongodb://h/?replicaSet=rs0&appName=x%3BauthMechanismProperties%3DKEY:{TOKEN}"
            ),
            "mongodb://h/?replicaSet=rs0&***",
        ),
        (
            format!("mongodb://h/?tls=true&appName=a=b:{TOKEN}"),
            "mongodb://h/?tls=true&***",
        ),
    ] {
        assert_eq!(redact(&uri), shown, "{uri}");
    }
}

/// A shown option whose decoded value holds a `;` or `&` with an `=` after
/// it holds another option, and the string is refused before the driver
/// reads it. Values the driver and the server accept are not refused.
#[test]
fn a_shown_value_that_holds_another_option_is_refused() {
    for (uri, key) in [
        (
            format!("mongodb://h/?replicaSet=rs0;authMechanismProperties=KEY:{TOKEN}"),
            Some("replicaSet"),
        ),
        (
            format!("mongodb://h/?replicaSet=rs0%26authMechanismProperties=KEY:{TOKEN}"),
            Some("replicaSet"),
        ),
        (
            format!("mongodb://h/?tls=true&tlsCAFile=/a;authMechanismProperties=KEY:{TOKEN}"),
            Some("tlsCAFile"),
        ),
        (
            format!("mongodb://h/?tls=true&appName=x%3BauthMechanismProperties%3DKEY:{TOKEN}"),
            Some("appName"),
        ),
        (
            "mongodb://h/?replicaSet=rs0&readPreference=secondary&readPreferenceTags=dc:ny,rack:1"
                .to_owned(),
            None,
        ),
        (
            "mongodb://h/?tls=true&tlsCAFile=/etc/ssl/ca%20bundle.pem".to_owned(),
            None,
        ),
        // A `;`, `&` or `=` anywhere, or one still encoded after one decoding.
        (format!("mongodb://h/?replicaSet=rs0;{TOKEN}"), Some("replicaSet")),
        (format!("mongodb://h/?replicaSet=rs0%3B{TOKEN}"), Some("replicaSet")),
        (format!("mongodb://h/?replicaSet=rs0={TOKEN}"), Some("replicaSet")),
        (format!("mongodb://h/?tls=true&tlsCAFile=/a;{TOKEN}"), Some("tlsCAFile")),
        (
            format!("mongodb://h/?replicaSet=rs0%253BauthMechanismProperties=KEY:{TOKEN}"),
            Some("replicaSet"),
        ),
        (format!("mongodb://h/?replicaSet=rs0%2526{TOKEN}"), Some("replicaSet")),
        (format!("mongodb://h/?replicaSet=rs0%253B{TOKEN}"), Some("replicaSet")),
        (format!("mongodb://h/?appName=x%253d{TOKEN}"), Some("appName")),
        ("mongodb://h/?replicaSet=rs;0".to_owned(), Some("replicaSet")),
        ("mongodb://h/?appName=a=b".to_owned(), Some("appName")),
        // Ordinary values: replica set names, file paths, tags, a `%` that
        // encodes another character.
        ("mongodb://h/?replicaSet=rs0".to_owned(), None),
        ("mongodb://h/?replicaSet=my-set_2.prod".to_owned(), None),
        (
            "mongodb://h/?tls=true&tlsCAFile=/etc/ssl/certs/ca-bundle.crt&tlsCertificateKeyFile=C:%5Ccerts%5Cclient.pem"
                .to_owned(),
            None,
        ),
        ("mongodb://h/?appName=svc%3Aorders%2Fv1".to_owned(), None),
        (
            "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:ab%26cd==".to_owned(),
            None,
        ),
    ] {
        assert_eq!(embedded_option(&uri), key, "{uri}");
    }
}

#[tokio::test]
async fn the_refusal_names_the_option_and_no_value() {
    for (uri, key) in [
        (
            format!(
                "mongodb://127.0.0.1:27099/?replicaSet=rs0;authMechanismProperties=KEY:{TOKEN}"
            ),
            "replicaSet",
        ),
        (
            format!("mongodb://h/?replicaSet=rs0%26authMechanismProperties=KEY:{TOKEN}"),
            "replicaSet",
        ),
        (
            format!("mongodb://h/?tlsCAFile=/a;authMechanismProperties=KEY:{TOKEN}"),
            "tlsCAFile",
        ),
    ] {
        let message = refusal(&uri).await;
        assert!(!message.contains(TOKEN), "{message}");
        assert!(
            message.contains(&format!(
                "the MongoDB connection string option `{key}` holds a `;`, `&` or `=`"
            )),
            "{message}"
        );
    }
}

/// The guarded client's refusal of a weak write concern quotes the `w` tag
/// the driver read from the rest of a password with an unencoded `?`.
#[tokio::test]
async fn the_write_concern_refusal_quotes_no_hidden_value() {
    let uri = "mongodb://u:2024/x?w=Wx9VbKp3@127.0.0.1:27099/";
    let options = mongodb::options::ClientOptions::parse(uri)
        .await
        .expect("the driver reads it");
    let message = match crate::check_write_concern(options.write_concern.as_ref()) {
        Ok(()) => panic!("the guard accepted {uri}"),
        Err(e) => hide_secrets_in_error(e, uri).to_string(),
    };
    assert!(
        !message.contains("Wx9VbKp3"),
        "the refusal quoted the hidden value"
    );
    assert!(
        message.contains("(found w=***@127.0.0.1:27099/)"),
        "the refusal does not show the hidden w tag"
    );
}

/// The driver's own messages for the strings above, as `verify` and the
/// other commands print them.
async fn driver_message(uri: &str) -> String {
    match mongodb::options::ClientOptions::parse(uri).await {
        Ok(_) => panic!("the driver read {uri}"),
        Err(e) => hide_secrets_in(&e.to_string(), uri),
    }
}

/// What the client options of the store answer for `uri`: a refusal, or the
/// driver's error with the hidden values removed.
async fn refusal(uri: &str) -> String {
    match crate::client_options_with_pool_size(uri, None).await {
        Ok(_) => panic!("the store read {uri}"),
        Err(e) => e.to_string(),
    }
}

/// Every client the store builds goes through the refusal and the scrub.
#[tokio::test]
async fn the_client_options_refuse_or_scrub() {
    for (uri, names) in [
        (
            format!("mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN={TOKEN}"),
            "Connection error: Kind: An invalid argument was provided: each entry in \
             authMechanismProperties must be a colon-separated key-value pair, got ***,",
        ),
        (
            "mongodb://h1:27017,u:Zq7/x?w=Wx9VbKp3@127.0.0.1:27099/".to_owned(),
            "holds an `@` only after its first `?`",
        ),
        (
            "mongodb://u:48213?w=Wx9VbKp3@127.0.0.1:27099/".to_owned(),
            "holds an `@` only after its first `?`",
        ),
        (
            "mongodb://[::1]?w=Wx9VbKp3@127.0.0.1:27099/".to_owned(),
            "holds an `@` only after its first `?`",
        ),
        (
            "mongodb://127.0.0.1:27017/?appName=x:y@z".to_owned(),
            "holds an `@` only after its first `?`",
        ),
    ] {
        let message = refusal(&uri).await;
        assert!(
            !message.contains(TOKEN) && !message.contains("Wx9VbKp3"),
            "{message}"
        );
        assert!(message.contains(names), "{uri}: {message}");
    }
    // An `@` encoded as `%40` in an option value is read as before.
    assert!(
        crate::client_options_with_pool_size("mongodb://127.0.0.1:27017/?appName=x:y%40z", None)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn the_driver_message_quotes_no_hidden_value() {
    for (row, (uri, names)) in [
        (
            format!("mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN={TOKEN}"),
            "authMechanismProperties must be a colon-separated key-value pair, got ***",
        ),
        (
            format!(
                "mongodb://h/?authMechanismProperties=SERVICE_NAME:svc1,AWS_SESSION_TOKEN%3D{TOKEN}&tls=true"
            ),
            "got ***",
        ),
        (
            format!("mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&{TOKEN}"),
            "not a 'key=value' pair: ***",
        ),
        (
            format!("mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&{TOKEN}=x"),
            "*** is an invalid option",
        ),
        (
            format!("mongodb://h/?tls=true&{TOKEN}"),
            "not a 'key=value' pair: ***",
        ),
        (
            format!("mongodb://h/?directConnection=true&{TOKEN}pad=="),
            "*** is an invalid option",
        ),
        (
            format!(
                "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&readPreference={TOKEN}"
            ),
            "'***' is not a valid read preference",
        ),
        (
            format!(
                "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&\
                 serverMonitoringMode={TOKEN}%22{TOKEN}"
            ),
            "\"***\" is not a valid server monitoring mode",
        ),
        // The password a prefix of a longer hidden value: the longer one is
        // replaced first, so no part of it is left.
        (
            format!("mongodb://u:TokZ@h/?authMechanismProperties=AWS_SESSION_TOKEN={TOKEN}"),
            "key-value pair, got ***,",
        ),
        (
            format!(
                "mongodb://h/?authMechanism=SCRAM-SHA-256&\
                 authMechanismProperties=CANONICALIZE_HOST_NAME:{TOKEN}"
            ),
            "Invalid CANONICALIZE_HOST_NAME value: ***.",
        ),
        (
            format!(
                "mongodb://h/?authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:{TOKEN}"
            ),
            "unsupported environment for MONGODB-OIDC authentication: ***",
        ),
        (
            format!("mongodb://h/?authMechanism=MONGODB-OIDC&authMechanismProperties={TOKEN}:x"),
            "'***' is not a valid property for MONGODB-OIDC authentication",
        ),
        // The whole value is replaced before its entries.
        (
            format!(
                "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&\
                 readPreferenceTags=dc:ny,{TOKEN}"
            ),
            "'***' is not a valid read preference tag",
        ),
        (
            format!("mongodb://u:{TOKEN}?rest@127.0.0.1:27099/"),
            "invalid server address u:***: the port must be an integer between 1 and 65535, got ***",
        ),
        (
            format!("mongodb://h/?readPreference=primary;authMechanismProperties=KEY:{TOKEN}"),
            "'***' is not a valid read preference",
        ),
        (
            format!("mongodb://h/?directConnection=true;authMechanismProperties=KEY:{TOKEN}"),
            "connection string `directconnection` option must be a boolean",
        ),
        (
            format!("u:{TOKEN}@127.0.0.1:27099/?x=mongodb://"),
            "unsupported connection string scheme: ***,",
        ),
        (
            "mongodb://[u:Zq7Wx9]/?appName=Wx9VbKp3@host/".to_owned(),
            "invalid server address [u:***]",
        ),
        // The driver prints the number it parsed, without leading zeros.
        (
            "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&\
             readPreference=secondary&maxStalenessSeconds=-000987654321" // account-ids: not an account ID
                .to_owned(),
            "-1 or positive, instead got ***,",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let message = driver_message(&uri).await;
        assert!(
            !message.contains(TOKEN) && !message.contains(&TOKEN.to_lowercase()),
            "row {row}: the driver message holds the token"
        );
        assert!(message.contains(names), "row {row}: the driver message does not name the options");
    }
}

/// A short hidden value the driver quotes, in any case, removes the
/// message, which is then shown in no part.
#[tokio::test]
async fn a_message_that_quotes_a_short_hidden_value_is_not_shown() {
    for uri in [
        "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:Tok&ab",
        "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:xy&readPreference=AB",
        "mongodb://h/?authMechanism=SCRAM-SHA-256&authMechanismProperties=CANONICALIZE_HOST_NAME:ab",
        "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:xy&readPreference=Q7w",
        "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:xy&readPreference=secondary&\
         maxStalenessSeconds=-0042",
        "mongodb://u:Zq7?Wx9VbKp3@127.0.0.1:27099/",
        "mongodb://u:Zq7?appName=Wx9VbKp3@127.0.0.1:27099/",
        "mongodb://u:Zq7?w=Wx9VbKp3@127.0.0.1:27099/",
        "mongodb://u:Zq7?tls=Wx9VbKp3@127.0.0.1:27099/",
    ] {
        assert_eq!(driver_message(uri).await, MESSAGE_NOT_SHOWN, "{uri}");
    }
}

/// A hidden value of 4 characters is replaced in place.
#[tokio::test]
async fn a_hidden_value_of_four_characters_is_replaced_in_place() {
    let message = driver_message(
        "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:xy&readPreference=Q7wx",
    )
    .await;
    assert!(
        message.contains("'***' is not a valid read preference"),
        "the value is not replaced in place"
    );
}

/// A key the driver lowercases to a secret key with Unicode case folding
/// (a Kelvin sign for `K`) is read as that key.
#[test]
fn a_key_is_lowercased_as_the_driver_lowercases_it() {
    assert_eq!(
        redact(&format!(
            "mongodb://h/?tls=true&tlsCertificate\u{212A}eyFilePassword={TOKEN}"
        )),
        "mongodb://h/?tls=true&tlsCertificate\u{212A}eyFilePassword=***"
    );
}

/// A hidden value of 4 or more characters is replaced in any ASCII case, so
/// a password that matches a word of the driver's in another case does not
/// remove the message.
#[tokio::test]
async fn a_hidden_value_is_replaced_in_any_ascii_case() {
    let message = driver_message("mongodb://u:KIND@h/?retryWrites=yes").await;
    assert!(
        message.contains("***: An invalid argument was provided: connection string `retrywrites` option must be a boolean"),
        "the value is not replaced in an upper-case option name"
    );
}

/// A short password inside the driver's own words keeps the message.
#[tokio::test]
async fn a_short_password_inside_the_driver_words_keeps_the_message() {
    let message = driver_message("mongodb://u:on@h/?retryWrites=yes").await;
    assert!(
        message.contains("connection string `retrywrites` option must be a boolean"),
        "the driver words were not kept"
    );
}

/// A message about a string with nothing hidden is shown as the driver
/// wrote it.
#[tokio::test]
async fn a_message_with_no_hidden_value_is_unchanged() {
    let message = driver_message("mongodb://h:notaport/?replicaSet=rs0").await;
    assert!(
        message.contains("notaport"),
        "the driver message lost the port text"
    );
    assert_eq!(
        hide_secrets_in(
            "connect to MongoDB: server selection timeout",
            "mongodb://alice@h/?replicaSet=rs0"
        ),
        "connect to MongoDB: server selection timeout"
    );
}

/// The password is hidden in a message as in the shown string.
#[test]
fn the_password_is_hidden_in_a_message() {
    let uri = format!("mongodb://alice:{TOKEN}%21@h/?replicaSet=rs0");
    assert_eq!(
        hide_secrets_in(&format!("failed for {TOKEN}! and {TOKEN}%21"), &uri),
        "failed for *** and ***"
    );
}
