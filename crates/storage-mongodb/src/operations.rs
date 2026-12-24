// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `MongoDB` implementation of `OperationsEngine`.

use extenddb_storage::error::StorageError;
use extenddb_storage::operations::{ConnectionParts, OperationsEngine};

#[path = "uri_redact.rs"]
pub(crate) mod uri_redact;

/// `MongoDB` operations engine for extenddb CLI commands.
pub struct MongoOperationsEngine;

impl OperationsEngine for MongoOperationsEngine {
    fn parse_connection_string(&self, s: &str) -> Result<ConnectionParts, StorageError> {
        // Best-effort parse of `mongodb[+srv]://[user[:pass]@]host[:port][/db][?...]`.
        // The mongo driver owns full URI validation at connect time; this is only
        // for display and CLI-side identifier extraction. `verify` prints the
        // database before anything connects, and in a string the guarded client
        // refuses that text may be part of the password, so the same refusal
        // runs first.
        uri_redact::refuse_embedded_option(s)?;
        let scheme_end = s
            .find("://")
            .ok_or_else(|| StorageError::Internal("connection string has no scheme".to_owned()))?
            + 3;
        let rest = &s[scheme_end..];

        // Split at first `?` to drop query string.
        let (authority_path, _) = rest.split_once('?').unwrap_or((rest, ""));

        // The user information ends at the last `@` before the query, as the
        // driver reads it, so a `/` in the password does not start the path.
        let (userinfo, host_path) = match authority_path.rfind('@') {
            Some(at) => (Some(&authority_path[..at]), &authority_path[at + 1..]),
            None => (None, authority_path),
        };
        let (hostport, path) = host_path.split_once('/').unwrap_or((host_path, ""));
        let path = path.trim_start_matches('/');
        let (user, password) = userinfo.map_or((String::new(), String::new()), |userinfo| {
            let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
            (u.to_owned(), p.to_owned())
        });

        // hostport may be a comma-separated list for replica sets — take the first
        // seed. Port defaults to 27017 (matches mongo driver default).
        let first_host = hostport.split(',').next().unwrap_or(hostport);
        let (host, port) = if let Some((h, p)) = first_host.rsplit_once(':') {
            (h.to_owned(), p.parse::<u16>().unwrap_or(27017))
        } else {
            (first_host.to_owned(), 27017)
        };

        Ok(ConnectionParts {
            host,
            port,
            user,
            password,
            database: path.to_owned(),
        })
    }

    fn redact_connection_string(&self, s: &str) -> String {
        uri_redact::redact(s)
    }

    fn validate_identifier(&self, name: &str, label: &str) -> Result<(), StorageError> {
        // MongoDB collection/database identifier constraints:
        //   - no `$` prefix reserved for operators
        //   - no `.` (used as path separator inside documents)
        //   - no `\0` (null byte)
        //   - no non-ASCII
        if name.contains('$') {
            return Err(StorageError::Internal(format!(
                "{label} must not contain '$'"
            )));
        }
        if name.contains('.') {
            return Err(StorageError::Internal(format!(
                "{label} must not contain '.'"
            )));
        }
        if name.contains('\0') {
            return Err(StorageError::Internal(format!(
                "{label} must not contain null bytes"
            )));
        }
        if !name.is_ascii() {
            return Err(StorageError::Internal(format!(
                "{label} must contain only ASCII characters"
            )));
        }
        Ok(())
    }

    fn setting_default(&self, key: &str) -> Option<String> {
        // The engine reads no index propagation delay.
        match key {
            "control_plane_delay_seconds" => {
                Some(crate::worker_store::DEFAULT_CONTROL_PLANE_DELAY_SECONDS.to_string())
            }
            _ => None,
        }
    }

    fn is_sensitive_key(&self, key: &str) -> bool {
        let lower = key.to_lowercase();
        [
            "connection_string",
            "password",
            "secret",
            "token",
            "encryption_key",
        ]
        .iter()
        .any(|pattern| lower.contains(pattern))
    }
}

#[cfg(test)]
mod tests {
    use super::MongoOperationsEngine;
    use extenddb_storage::operations::OperationsEngine;

    /// A string the guarded client refuses is refused by the parse too, with
    /// no part of it in the message, so `verify` prints no database read from
    /// a password that holds a `/`, an `@` and a `?`.
    #[test]
    fn a_refused_string_is_refused_before_its_parts_are_read() {
        for (uri, refusal) in [
            (
                "mongodb://u:Zq7@Wx9/VbKp3?Ab8@127.0.0.1:27096/",
                "holds an `@` both before and after its first `?`",
            ),
            (
                "mongodb://u:Zq7/VbKp3?Ab8@127.0.0.1:27096/",
                "holds an `@` only after its first `?`",
            ),
        ] {
            let Err(error) = MongoOperationsEngine.parse_connection_string(uri) else {
                panic!("{uri}: the parse read the string");
            };
            let message = error.to_string();
            assert!(
                !["Zq7", "Wx9", "VbKp3", "Ab8"]
                    .iter()
                    .any(|part| message.contains(part)),
                "{uri}: {message}"
            );
            assert!(message.contains(refusal), "{uri}: {message}");
        }
    }

    /// A `/` in the password is not read as the start of the database.
    #[test]
    fn a_slash_in_the_password_is_not_the_database() {
        for (uri, database) in [
            ("mongodb://u:Zq7/Wx9VbKp3@host/", ""),
            (
                "mongodb://u:Zq7/Wx9VbKp3@host:27017/app?replicaSet=rs0",
                "app",
            ),
            ("mongodb://host/app", "app"),
        ] {
            let parts = MongoOperationsEngine
                .parse_connection_string(uri)
                .expect("parse");
            assert_eq!(parts.database, database, "{uri}");
            assert!(!parts.host.contains("Wx9VbKp3"), "{uri}: {}", parts.host);
        }
        let parts = MongoOperationsEngine
            .parse_connection_string("mongodb://u:Zq7/Wx9VbKp3@host:27018/")
            .expect("parse");
        assert_eq!(
            (
                parts.user.as_str(),
                parts.password.as_str(),
                parts.host.as_str(),
                parts.port
            ),
            ("u", "Zq7/Wx9VbKp3", "host", 27018)
        );
    }
}
