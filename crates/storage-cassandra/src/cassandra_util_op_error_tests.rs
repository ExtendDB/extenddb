// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `OpError` of a failed statement (#2335). The console shows the text
//! of an `OpError::Internal` and answers "Database error" for an
//! `OpError::Database`, so the driver's text goes into `Database`.

use super::{FromDbError, Stmt, body_of};
use cdrs_tokio::frame::message_error::{ErrorBody, ErrorType};
use extenddb_storage::management_store::OpError;

const DRIVER_TEXT: &str = "list_users: Server 127.0.0.1:9042 error: ErrorBody { message: \
     \"table ks_catalog.iam_users does not exist\", ty: Invalid }";

fn invalid() -> cdrs_tokio::error::Error {
    cdrs_tokio::error::Error::Server {
        body: ErrorBody {
            message: "table ks_catalog.iam_users does not exist".to_owned(),
            ty: ErrorType::Invalid,
        },
        addr: ([127, 0, 0, 1], 9042).into(),
    }
}

/// The driver's text stays in the error for the operator's commands, and
/// the error carries no code.
#[test]
fn a_failed_statement_is_a_database_error_with_the_driver_text() {
    let error = OpError::db_error(DRIVER_TEXT.to_owned());
    assert!(
        matches!(&error, OpError::Database { message, .. } if message == DRIVER_TEXT),
        "{error:?}"
    );
    assert_eq!(error.message(), DRIVER_TEXT);
    assert_eq!(error.sqlstate(), None);
}

/// A read that failed, transient or not, and a write that failed are all
/// `OpError::Database`.
#[test]
fn every_driver_error_of_a_statement_is_a_database_error() {
    use crate::test_hooks::read_error;

    for (kind, error) in [
        (Stmt::Read, invalid()),
        (Stmt::Write, invalid()),
        (Stmt::Read, read_error(0x1200)),
        (Stmt::Lwt, read_error(0x1200)),
        (
            Stmt::Read,
            cdrs_tokio::error::Error::General(super::NO_NODES.to_owned()),
        ),
    ] {
        let mapped = OpError::from_driver(format!("list_users: {error}"), kind, &error);
        let OpError::Database { message, .. } = &mapped else {
            panic!("{kind:?}: {mapped:?}");
        };
        assert_eq!(message, &format!("list_users: {error}"), "{kind:?}");
        assert_eq!(mapped.sqlstate(), None, "{kind:?}");
    }
}

/// A response whose body does not decode is `OpError::Database` with the
/// driver's text after the caller's context.
#[test]
fn an_undecodable_response_is_a_database_error_with_the_driver_text() {
    use cdrs_tokio::frame::{Direction, Envelope, Flags, Opcode, Version};

    let result = Envelope {
        version: Version::V4,
        direction: Direction::Response,
        flags: Flags::empty(),
        opcode: Opcode::Result,
        stream_id: 0,
        body: vec![0xff],
        tracing_id: None,
        warnings: Vec::new(),
    };
    let error = body_of::<OpError>(&result, "count_ip_failures").expect_err("no body");
    let OpError::Database { message, .. } = &error else {
        panic!("{error:?}");
    };
    assert!(
        message.starts_with("count_ip_failures response_body: "),
        "{message}"
    );
    assert_eq!(error.sqlstate(), None);
}
