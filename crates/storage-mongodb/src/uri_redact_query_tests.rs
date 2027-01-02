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

/// A password that holds a raw `@` and a raw `?` before a `w=` reads to the
/// driver as hosts and a `w` tag that holds the rest of the password. The
/// shown string hides it, and the write concern refusal quotes no part of it.
#[tokio::test]
async fn the_write_concern_refusal_quotes_no_part_of_a_password_with_a_raw_at_and_question_mark() {
    for uri in [
        "mongodb://u:Zq7@Wx9/?w=VbKp3@127.0.0.1:27096/",
        "mongodb://u:48213@Wx9?w=VbKp3@127.0.0.1:27096/",
    ] {
        let Err(error) = crate::guarded_client_options(uri, None, false).await else {
            panic!("the guarded client accepted {uri}");
        };
        let message = error.to_string();
        assert!(
            !message.contains("VbKp3")
                && !message.contains("Wx9")
                && !message.contains("127.0.0.1"),
            "{uri}: the refusal quoted a part of the password"
        );
        assert!(
            message.contains("set w=majority (found w=***)"),
            "{uri}: the refusal is not the write concern refusal"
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
