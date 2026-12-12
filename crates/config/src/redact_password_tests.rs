// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

/// With no backend installed nothing tells which part of a connection
/// string is secret, so none of it is shown.
#[test]
fn with_no_backend_nothing_is_shown() {
    assert!(extenddb_storage::backend::try_backend().is_none());
    assert_eq!(crate::redact_password("postgresql://u:SECRET@h/d"), "***");
}
