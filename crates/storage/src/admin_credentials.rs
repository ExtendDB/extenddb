// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks on an admin user's name and password.
//!
//! The management API applies them when it creates an admin or changes an
//! admin's password. `extenddb init` and the SQLite server's development
//! bootstrap apply the same checks to `EXTENDDB_ADMIN_USER` and
//! `EXTENDDB_ADMIN_PASSWORD`, through [`from_env`].

use std::ffi::OsString;

/// Check an admin name: 1 to 64 letters, digits, hyphens or underscores. The
/// error is the message the management API returns.
///
/// # Errors
///
/// The name is empty or has a character outside that set.
pub fn validate_admin_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("admin_name must not be empty");
    }
    if name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err("admin_name must be 1-64 characters, alphanumeric, hyphens, or underscores");
    }
    Ok(())
}

/// Check an admin password: not empty and at most 72 bytes, the bcrypt limit
/// (bcrypt uses only the first 72 bytes of a longer password). The error is
/// the message the management API returns.
///
/// # Errors
///
/// The password is empty or longer than 72 bytes.
pub fn validate_admin_password(password: &str) -> Result<(), &'static str> {
    if password.is_empty() {
        return Err("password must not be empty");
    }
    if password.len() > 72 {
        return Err("password must not exceed 72 bytes (bcrypt limit)");
    }
    Ok(())
}

/// The first admin's name and password from `EXTENDDB_ADMIN_USER` and
/// `EXTENDDB_ADMIN_PASSWORD`, as read with `std::env::var_os`. An unset or
/// empty variable is no value. A value that is set must be valid UTF-8 and
/// must pass [`validate_admin_name`] or [`validate_admin_password`]. The
/// error names the variable and the rule, never the value.
///
/// # Errors
///
/// A value is not valid UTF-8 or fails its check.
pub fn from_env(
    user: Option<OsString>,
    password: Option<OsString>,
) -> Result<(Option<String>, Option<String>), String> {
    fn utf8(value: Option<OsString>, name: &str) -> Result<Option<String>, String> {
        value
            .filter(|v| !v.is_empty())
            .map(|v| {
                v.into_string()
                    .map_err(|_| format!("{name} must contain valid UTF-8"))
            })
            .transpose()
    }
    let user = utf8(user, "EXTENDDB_ADMIN_USER")?;
    let password = utf8(password, "EXTENDDB_ADMIN_PASSWORD")?;
    if let Some(name) = &user {
        validate_admin_name(name)
            .map_err(|rule| format!("EXTENDDB_ADMIN_USER is not valid: {rule}"))?;
    }
    if let Some(password) = &password {
        validate_admin_password(password)
            .map_err(|rule| format!("EXTENDDB_ADMIN_PASSWORD is not valid: {rule}"))?;
    }
    Ok((user, password))
}

#[cfg(test)]
mod tests {
    use super::{from_env, validate_admin_name, validate_admin_password};
    use std::ffi::OsString;

    /// A value of `n` copies of `unit`, built at run time.
    fn repeated(unit: &str, n: usize) -> String {
        unit.repeat(n)
    }

    fn os(value: &str) -> Option<OsString> {
        Some(OsString::from(value))
    }

    #[test]
    fn the_name_check_keeps_the_messages_of_the_api() {
        assert_eq!(validate_admin_name(""), Err("admin_name must not be empty"));
        assert_eq!(
            validate_admin_name("a b"),
            Err("admin_name must be 1-64 characters, alphanumeric, hyphens, or underscores")
        );
        assert_eq!(validate_admin_name(&repeated("a", 64)), Ok(()));
        assert!(validate_admin_name(&repeated("a", 65)).is_err());
        assert_eq!(validate_admin_name("a-b_9"), Ok(()));
    }

    #[test]
    fn the_password_check_keeps_the_messages_of_the_api() {
        assert_eq!(
            validate_admin_password(&repeated("p", 0)),
            Err("password must not be empty")
        );
        assert_eq!(
            validate_admin_password(&repeated("p", 73)),
            Err("password must not exceed 72 bytes (bcrypt limit)")
        );
        assert_eq!(validate_admin_password(&repeated("p", 72)), Ok(()));
    }

    /// The limit is 72 bytes. 36 two-byte characters are 72 bytes and pass;
    /// 37 are 74 bytes and fail, though 37 is far below 72 characters.
    #[test]
    fn the_password_limit_counts_bytes_not_characters() {
        assert_eq!(validate_admin_password(&repeated("\u{e9}", 36)), Ok(()));
        assert!(validate_admin_password(&repeated("\u{e9}", 37)).is_err());
        // Four-byte characters: 18 are 72 bytes, 19 are 76 bytes.
        assert_eq!(validate_admin_password(&repeated("\u{1f600}", 18)), Ok(()));
        assert!(validate_admin_password(&repeated("\u{1f600}", 19)).is_err());
    }

    #[test]
    fn from_env_reads_unset_and_empty_as_no_value_and_checks_the_rest() {
        assert_eq!(from_env(None, None), Ok((None, None)));
        assert_eq!(from_env(os(""), os("")), Ok((None, None)));
        let password = ["Made", "up", "pw", "1"].join("-");
        assert_eq!(
            from_env(os("ops_1"), os(&password)),
            Ok((Some("ops_1".to_owned()), Some(password)))
        );
        assert!(from_env(os("ops admin"), None).is_err());
        assert!(from_env(None, os(&repeated("p", 73))).is_err());
    }

    /// A value that is not valid UTF-8 is refused for either variable. It is
    /// not read as empty, so it does not become no value.
    #[cfg(unix)]
    #[test]
    fn from_env_refuses_a_value_that_is_not_utf8() {
        use std::os::unix::ffi::OsStringExt;
        let bad = || Some(OsString::from_vec(vec![b'a', 0xff, b'b']));
        assert_eq!(
            from_env(bad(), None),
            Err("EXTENDDB_ADMIN_USER must contain valid UTF-8".to_owned())
        );
        assert_eq!(
            from_env(None, bad()),
            Err("EXTENDDB_ADMIN_PASSWORD must contain valid UTF-8".to_owned())
        );
    }

    /// The message names the variable and the rule and never the value.
    #[test]
    fn from_env_does_not_show_the_value() {
        let long = repeated("q", 80);
        let message = from_env(os("bad name"), os(&long)).unwrap_err();
        assert!(!message.contains("bad name") && !message.contains(&long));
        let message = from_env(None, os(&long)).unwrap_err();
        assert!(!message.contains(&long));
    }
}
