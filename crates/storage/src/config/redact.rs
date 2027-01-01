// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Config errors that leave out the config text.
//!
//! A TOML syntax error prints the line it found the error on, and a serde type
//! error prints the value it found. When that line or value is a password or a
//! connection string, the message puts the secret on stderr, which in a
//! container is the log stream. The helpers here keep the line and column, the
//! key name and the kind of error, and leave out the text.

/// Describe a TOML syntax error by kind and position, without the source line.
///
/// `content` is the text that was parsed; it is used only to turn the error's
/// byte offset into a line and column.
#[must_use]
pub fn toml_error_text(content: &str, error: &toml::de::Error) -> String {
    let kind = error.message().replace('\n', "; ");
    match error.span() {
        Some(span) => {
            let before = &content.as_bytes()[..span.start.min(content.len())];
            let line = before.iter().filter(|b| **b == b'\n').count() + 1;
            let column = match before.iter().rposition(|b| *b == b'\n') {
                Some(newline) => before.len() - newline,
                None => before.len() + 1,
            };
            format!(
                "TOML syntax error at line {line}, column {column}: {kind} \
                 (the line is not shown)"
            )
        }
        None => format!("TOML syntax error: {kind} (the line is not shown)"),
    }
}

/// Parse TOML text into a value. The error names the kind of syntax error and
/// its line and column, never the text of the line.
///
/// # Errors
///
/// Returns the redacted description of the syntax error.
pub fn parse_toml(content: &str) -> Result<toml::Value, String> {
    toml::from_str::<toml::Value>(content).map_err(|e| toml_error_text(content, &e))
}

/// `deserialize_with` helpers for config fields that hold a secret (a password
/// or a connection string). A value of the wrong type is refused without
/// quoting it: the stock serde message for `password = 12345` repeats `12345`.
pub mod secret_string {
    use serde::Deserializer;
    use serde::de::{Error, Visitor};

    const WRONG_TYPE: &str = "invalid type, expected a string (the value is not shown)";

    struct SecretVisitor;

    impl Visitor<'_> for SecretVisitor {
        type Value = String;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a string")
        }

        fn visit_str<E: Error>(self, v: &str) -> Result<String, E> {
            Ok(v.to_owned())
        }

        fn visit_string<E: Error>(self, v: String) -> Result<String, E> {
            Ok(v)
        }

        fn visit_bool<E: Error>(self, _: bool) -> Result<String, E> {
            Err(E::custom(WRONG_TYPE))
        }

        fn visit_i64<E: Error>(self, _: i64) -> Result<String, E> {
            Err(E::custom(WRONG_TYPE))
        }

        fn visit_u64<E: Error>(self, _: u64) -> Result<String, E> {
            Err(E::custom(WRONG_TYPE))
        }

        fn visit_f64<E: Error>(self, _: f64) -> Result<String, E> {
            Err(E::custom(WRONG_TYPE))
        }
    }

    struct OptVisitor;

    impl<'de> Visitor<'de> for OptVisitor {
        type Value = Option<String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a string")
        }

        fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            string(deserializer).map(Some)
        }
    }

    /// Deserialize a secret `String`.
    ///
    /// # Errors
    ///
    /// Returns an error that does not repeat the value when it is not a string.
    pub fn string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
        deserializer.deserialize_str(SecretVisitor)
    }

    /// Deserialize an optional secret `String`.
    ///
    /// # Errors
    ///
    /// Returns an error that does not repeat the value when it is not a string.
    pub fn opt_string<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<String>, D::Error> {
        deserializer.deserialize_option(OptVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_toml, secret_string};
    use serde::Deserialize;

    const SECRET: &str = "sentinel-secret-1441";
    const NUMBER: &str = "7771441";

    #[derive(Debug, Deserialize)]
    struct Sample {
        #[serde(default, deserialize_with = "secret_string::opt_string")]
        password: Option<String>,
        #[serde(deserialize_with = "secret_string::string")]
        connection: String,
    }

    /// The error of reading the text as the backends do: parse to a value
    /// first, then convert the value to the struct. Parsing the text straight
    /// into the struct adds the stock source-line snippet, which is the
    /// syntax-error path covered above.
    fn text(content: &str) -> String {
        let value: toml::Value = toml::from_str(content).expect("valid TOML");
        match value.try_into::<Sample>() {
            Ok(s) => panic!("expected an error, got {s:?}"),
            Err(e) => e.to_string(),
        }
    }

    /// A syntax error on the line that holds the secret names the kind and the
    /// position, and not the line.
    #[test]
    fn syntax_error_text_has_position_and_no_line() {
        for content in [
            format!("a = 1\npassword = \"{SECRET}\n"),
            format!("a = 1\npassword = {SECRET}\n"),
            format!("a = 1\npassword = \"{SECRET}\" junk\n"),
            format!("a = [1\npassword = \"{SECRET}\"\n"),
        ] {
            let message = parse_toml(&content).expect_err("a syntax error");
            assert!(!message.contains(SECRET), "{message}");
            assert!(message.contains("line 2,"), "{message}");
        }
    }

    /// The position matches the stock error: line 2, column 12 for a bare value.
    #[test]
    fn syntax_error_position_matches_the_parser() {
        let content = format!("a = 1\npassword = {SECRET}\n");
        let stock = toml::from_str::<toml::Value>(&content)
            .expect_err("error")
            .to_string();
        assert!(stock.contains("line 2, column 12"), "{stock}");
        let message = parse_toml(&content).expect_err("error");
        assert!(message.contains("line 2, column 12"), "{message}");
    }

    #[test]
    fn valid_toml_parses() {
        assert!(parse_toml("a = 1\n").is_ok());
    }

    /// A secret of the wrong type is refused without its value, and the key
    /// name stays.
    #[test]
    fn wrong_type_is_refused_without_the_value() {
        for (content, key) in [
            (
                format!("connection = \"c\"\npassword = {NUMBER}\n"),
                "password",
            ),
            (
                "connection = \"c\"\npassword = true\n".to_owned(),
                "password",
            ),
            (
                "connection = \"c\"\npassword = 1.5\n".to_owned(),
                "password",
            ),
            (format!("connection = {NUMBER}\n"), "connection"),
        ] {
            let message = text(&content);
            assert!(
                !message.contains(NUMBER) && !message.contains("1.5"),
                "{message}"
            );
            assert!(message.contains("expected a string"), "{message}");
            assert!(message.contains(key), "{message}");
        }
    }

    #[test]
    fn strings_and_absent_values_pass() {
        let s: Sample = toml::from_str("connection = \"c\"\npassword = \"p\"\n").expect("parse");
        assert_eq!(s.password.as_deref(), Some("p"));
        assert_eq!(s.connection, "c");
        let s: Sample = toml::from_str("connection = \"c\"\n").expect("parse");
        assert!(s.password.is_none());
    }
}
