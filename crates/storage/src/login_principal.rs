// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The form in which a login attempt record holds its principal.
//!
//! A failed login is recorded under the name the caller sent, and a caller
//! can type a password into the name field. The stores therefore never write
//! that text: they write [`stored_principal`], an HMAC-SHA-256 of it, cut to
//! 16 bytes and written in hex. The rate limiter only compares principals for
//! equality, so its counts do not change.
//!
//! The HMAC key is derived from the key the server already holds for its
//! stored secrets (the catalog key, or the DEK of the key ring), so every
//! server that serves one catalog writes the same form. A store built with no
//! key holder uses a random key of its process instead. If the process
//! cannot read its random source, every principal gets one fixed form: no
//! text is stored, and the limiter counts all names from a source as one
//! principal, so it refuses sooner, never later.
//!
//! A sign-in name of an IAM user is `account_id/user_name`, and an account id
//! is 12 decimal digits. For such a name the `account_id/` part is kept in
//! clear in front of the hash, so the delete of an account can still find
//! its users' records by that prefix.

use std::fmt::Write as _;
use std::sync::LazyLock;

use zeroize::Zeroizing;

use crate::secret_keys::SecretKeys;

/// The label the HMAC key is derived under.
const LABEL: &[u8] = b"extenddb-login-attempt-v1";

/// The bytes of the HMAC kept in the stored form.
const TAG_BYTES: usize = 16;

/// The key of a process whose store has no key holder, or `None` when the
/// process could not read its random source.
static PROCESS_KEY: LazyLock<Option<Zeroizing<[u8; 32]>>> = LazyLock::new(|| {
    let mut key = Zeroizing::new([0u8; 32]);
    match extenddb_core::crypto::fill_random(&mut key[..]) {
        Ok(()) => Some(key),
        Err(e) => {
            tracing::error!("login attempt key: {e}; every principal is recorded under one form");
            None
        }
    }
});

/// The form of every principal when there is no key: a store holds no text,
/// and the limiter counts every name from a source as one.
const NO_KEY_TAG: &str = "00000000000000000000000000000000";

/// The form of `principal` that a login attempt record holds: the HMAC of
/// the whole principal in hex, after `account_id/` when the principal starts
/// with a 12-digit account id and a `/`.
///
/// Every store calls it with its own key holder wherever it writes, counts
/// or deletes the records of a principal.
#[must_use]
pub fn stored_principal(keys: Option<&SecretKeys>, principal: &str) -> String {
    let derived;
    let key: Option<&[u8]> = match keys {
        Some(keys) => {
            derived = Zeroizing::new(extenddb_core::crypto::hmac_sha256(
                keys.key_bytes().expose(),
                LABEL,
            ));
            Some(&derived[..])
        }
        None => PROCESS_KEY.as_ref().map(|key| &key[..]),
    };
    form(key, principal)
}

/// The stored form of `principal` under `key`, or the fixed form without one.
fn form(key: Option<&[u8]>, principal: &str) -> String {
    let mut stored = String::with_capacity(13 + 2 * TAG_BYTES);
    if let Some(prefix) = account_prefix(principal) {
        stored.push_str(prefix);
    }
    let Some(key) = key else {
        stored.push_str(NO_KEY_TAG);
        return stored;
    };
    let mac = extenddb_core::crypto::hmac_sha256(key, principal.as_bytes());
    for byte in &mac[..TAG_BYTES] {
        // Writing to a String cannot fail.
        let _ = write!(stored, "{byte:02x}");
    }
    stored
}

/// `account_id/` when `principal` starts with 12 ASCII digits and a `/`.
fn account_prefix(principal: &str) -> Option<&str> {
    let prefix = principal.get(..13)?;
    let (digits, slash) = prefix.split_at(12);
    (slash == "/" && digits.bytes().all(|b| b.is_ascii_digit())).then_some(prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(byte: u8) -> SecretKeys {
        SecretKeys::dek_for_tests([byte; 32], 1, "catalog")
    }

    #[test]
    fn the_stored_form_holds_no_text_of_the_name_and_keeps_the_account_prefix() {
        let k = keys(7);
        let admin = stored_principal(Some(&k), "hunter2-typed-as-a-name");
        assert_eq!(admin.len(), 32);
        assert!(admin.bytes().all(|b| b.is_ascii_hexdigit()), "{admin}");
        assert!(!admin.contains("hunter2"));

        let user = stored_principal(Some(&k), "123456789012/alice");
        assert!(user.starts_with("123456789012/"), "{user}");
        assert_eq!(user.len(), 13 + 32);
        assert!(!user.contains("alice"));

        // Not an account id: nothing is kept in clear.
        for name in ["12345678901/alice", "12345678901a/alice", "secret/part"] {
            let stored = stored_principal(Some(&k), name);
            assert_eq!(stored.len(), 32, "{name}: {stored}");
        }
    }

    /// Without a key every principal has one form, which holds no text.
    #[test]
    fn without_a_key_every_principal_has_one_form() {
        assert_eq!(form(None, "hunter2"), NO_KEY_TAG);
        assert_eq!(form(None, "admin"), NO_KEY_TAG);
        assert_eq!(
            form(None, "123456789012/alice"),
            format!("123456789012/{NO_KEY_TAG}")
        );
    }

    #[test]
    fn one_key_gives_one_form_and_another_key_another() {
        let (a, b) = (keys(1), keys(2));
        assert_eq!(
            stored_principal(Some(&a), "admin"),
            stored_principal(Some(&keys(1)), "admin")
        );
        assert_ne!(
            stored_principal(Some(&a), "admin"),
            stored_principal(Some(&b), "admin")
        );
        assert_ne!(
            stored_principal(Some(&a), "admin"),
            stored_principal(Some(&a), "admin2")
        );
        assert_eq!(
            stored_principal(None, "admin"),
            stored_principal(None, "admin")
        );
        assert_ne!(
            stored_principal(None, "admin"),
            stored_principal(Some(&a), "admin")
        );
    }

    /// The form is the HMAC under a key derived from the key holder's bytes,
    /// not a bare hash of the name that a dictionary could reverse.
    #[test]
    fn the_form_is_keyed() {
        let bare = extenddb_core::crypto::sha256(b"admin");
        let mut bare_hex = String::new();
        for byte in &bare[..TAG_BYTES] {
            let _ = write!(bare_hex, "{byte:02x}");
        }
        assert_ne!(stored_principal(Some(&keys(3)), "admin"), bare_hex);
        let derived = extenddb_core::crypto::hmac_sha256(&[3u8; 32], LABEL);
        let mac = extenddb_core::crypto::hmac_sha256(&derived, b"admin");
        let mut expected = String::new();
        for byte in &mac[..TAG_BYTES] {
            let _ = write!(expected, "{byte:02x}");
        }
        assert_eq!(stored_principal(Some(&keys(3)), "admin"), expected);
    }
}
