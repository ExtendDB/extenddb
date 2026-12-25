// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The query of a shown connection string: an `@` in it, the write concern
//! refusal, and a value encoded more than once.

use super::{embedded_option, redact};

/// A secret option value with an unencoded `@` shows no part of it, with or
/// without user information before the hosts.
#[test]
fn a_secret_value_with_an_at_sign_shows_no_part_of_it() {
    let base = "mongodb://127.0.0.1:27096/?directConnection=true";
    for (row, (uri, shown)) in [
        (
            format!("{base}&tlsCertificateKeyFilePassword=Zq7@Wx9VbKp3"),
            "mongodb://127.0.0.1:***@***",
        ),
        (
            format!("{base}&proxyPassword=Zq7@Wx9VbKp3"),
            "mongodb://127.0.0.1:***@***",
        ),
        (
            format!("{base}&authMechanismProperties=KEY:Zq7@Wx9VbKp3"),
            "mongodb://127.0.0.1:***@***",
        ),
        (
            format!("{base}&appName=x&tlsCertificateKeyFilePassword=Zq7@Wx9VbKp3"),
            "mongodb://127.0.0.1:***@***",
        ),
        (
            "mongodb://h/?proxyUsername=Zq7@Wx9VbKp3".to_owned(),
            "mongodb://***@***",
        ),
        (
            "mongodb://u:Mn4Rt8@127.0.0.1:27096/?proxyPassword=Zq7@Wx9VbKp3".to_owned(),
            "mongodb://u:***@***",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let output = redact(&uri);
        assert!(
            !output.contains("Zq7") && !output.contains("Wx9") && !output.contains("Mn4"),
            "row {row}: a hidden value is shown"
        );
        assert_eq!(output, shown, "row {row}");
    }
}

/// A password with an unencoded `@` and `?`: the driver ends the user
/// information at the last `@` before the `?` and reads the text between
/// them as hosts. The shown string hides it.
#[test]
fn a_password_with_an_unencoded_at_sign_and_question_mark_is_hidden() {
    for uri in [
        "mongodb://u:Zq7@Wx9?VbKp3@host/",
        "mongodb://u:Zq7@Wx9?appName=VbKp3@127.0.0.1:27096/",
        "mongodb://u:Zq7@Wx9/?w=VbKp3@host/",
    ] {
        let output = redact(uri);
        assert!(
            !output.contains("Wx9") && !output.contains("VbKp3"),
            "{uri}: a part of the password is shown"
        );
        assert_eq!(output, "mongodb://u:***@***", "{uri}");
    }
}

/// The guarded client refuses a weak write concern, and its message quotes
/// no `w` tag that the shown string hides.
#[tokio::test]
async fn the_guarded_client_refuses_a_hidden_write_concern_without_its_value() {
    let uri = "mongodb://127.0.0.1:27096/?directConnection=true\
               &authMechanismProperties=KEY:Zq7Wx9VbKp3&w=Mn4Rt8YcLd6";
    let Err(error) = crate::guarded_client_options(uri, None, false).await else {
        panic!("the guarded client accepted w=<tag>");
    };
    let message = error.to_string();
    assert!(
        !message.contains("Mn4Rt8YcLd6") && !message.contains("Zq7Wx9VbKp3"),
        "the refusal quoted a hidden value"
    );
    assert!(
        message.contains("set w=majority (found w=***)"),
        "the refusal is not the write concern refusal"
    );
}

/// A password that holds a raw `@` and a raw `?` reads to the driver as
/// hosts and options that hold the rest of the password, which its option
/// messages, the TLS file error, the server selection error and the write
/// concern refusal quote. The guarded client refuses the string before the
/// driver reads it, and the refusal quotes no part of it.
///
/// Without the refusal, rows 0 to 4, 6, 9, 11 and 12 answer an error that
/// quotes a part of the password (12 from the DNS lookup of the SRV record),
/// and rows 5 and 10 build a client whose first command answers a server
/// selection error that names the replica set (row 5 also the host). Rows 7
/// and 8 are answered by the write concern refusal, which prints `w=***`:
/// they pin only that the new refusal answers first.
#[tokio::test]
async fn a_password_with_a_raw_at_sign_and_question_mark_is_refused_without_its_text() {
    let h = "127.0.0.1:27096";
    let fast = "serverSelectionTimeoutMS=300";
    for (row, uri) in [
        format!("mongodb://u:Zq7@Wx9/?uuidRepresentation=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?readPreference=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?serverMonitoringMode=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?authMechanism=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?tls=true&tlsCAFile=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?{fast}&replicaSet=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?w=48213&appName=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@Wx9/?w=VbKp3@{h}/"),
        format!("mongodb://u:48213@Wx9?w=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@{h}/?directConnection=true&tls=true&tlsCAFile=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@{h}/?directConnection=true&{fast}&replicaSet=VbKp3@{h}/"),
        format!("mongodb://u:Zq7@{h}/?directConnection=true&w=48213&appName=VbKp3@{h}/"),
        format!("mongodb+srv://u:Zq7@Wx9.example.com/?appName=VbKp3@{h}/"),
    ]
    .into_iter()
    .enumerate()
    {
        let message = match crate::connect_guarded(&uri, None, false).await {
            Err(error) => error.to_string(),
            // The replica set name is quoted only once a command selects a
            // server.
            Ok(client) => match client
                .database("admin")
                .run_command(mongodb::bson::doc! { "ping": 1 })
                .await
            {
                Err(error) => error.to_string(),
                Ok(_) => panic!("row {row}: a command ran on {uri}"),
            },
        };
        assert!(
            !["Zq7", "Wx9", "VbKp3", "48213"]
                .iter()
                .any(|part| message.to_lowercase().contains(&part.to_lowercase())),
            "row {row}: the answer quoted a part of the password: {message}"
        );
        assert!(
            message.contains("holds an `@` both before and after its first `?`"),
            "row {row}: the string is not refused before the driver reads it: {message}"
        );
        assert!(redact(&uri).ends_with("://u:***@***"), "row {row}");
    }
}

/// An option value that holds a raw `@` after user information reads the
/// same as a password that holds a raw `@` and `?` (`alice:Pw4x@h/?...` with
/// the password `Pw4x@h/?...&appName=x:y` and the host `z`), so it is refused
/// too, and the same value written with `%40` is read as before.
#[tokio::test]
async fn an_option_value_with_a_raw_at_sign_after_user_information_is_refused() {
    let base = "mongodb://alice:Pw4x@127.0.0.1:27096/?directConnection=true";
    for value in [
        "appName=x:y@z",
        "tlsCAFile=/etc/ca@prod.pem",
        "authSource=adm@in",
    ] {
        let Err(error) =
            crate::client_options_with_pool_size(&format!("{base}&{value}"), None).await
        else {
            panic!("{value}: the raw `@` was read");
        };
        let message = error.to_string();
        assert!(
            message.contains("holds an `@` both before and after its first `?`")
                && !message.contains("Pw4x"),
            "{value}: {message}"
        );
        let encoded = format!("{base}&{}", value.replace('@', "%40"));
        assert!(
            crate::client_options_with_pool_size(&encoded, None)
                .await
                .is_ok(),
            "{encoded}"
        );
    }
}

/// An `@` written as `%40` in the password or in an option value is read as
/// before.
#[tokio::test]
async fn an_encoded_at_sign_after_the_question_mark_is_read_as_before() {
    for uri in [
        "mongodb://u:Zq7%40Wx9%3FVbKp3@127.0.0.1:27096/?directConnection=true",
        "mongodb://u:Zq7@127.0.0.1:27096/?directConnection=true&appName=x:y%40z",
    ] {
        assert!(
            crate::client_options_with_pool_size(uri, None)
                .await
                .is_ok(),
            "{uri}"
        );
    }
}

/// The driver decodes an option value once. A value encoded three times
/// still holds `%25` after that decoding, so no `;` reaches the driver, and
/// the shown string prints it as written, as the driver prints it.
#[tokio::test]
async fn a_value_encoded_three_times_is_read_as_the_driver_reads_it() {
    let uri = "mongodb://127.0.0.1:27096/?replicaSet=rs0%25253BZq7Wx9VbKp3";
    assert_eq!(embedded_option(uri), None);
    assert_eq!(redact(uri), uri);
    let options = mongodb::options::ClientOptions::parse(uri)
        .await
        .expect("the driver reads it");
    assert_eq!(
        options.repl_set_name.as_deref(),
        Some("rs0%253BZq7Wx9VbKp3")
    );
}
