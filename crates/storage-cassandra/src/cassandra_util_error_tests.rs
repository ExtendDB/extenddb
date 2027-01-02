// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the error that a failed driver statement becomes: its class
//! ([`super::FromDbError::from_driver`]) and its text
//! ([`super::FromDbError::statement_failed`]).

use super::Stmt;

/// A read whose connection ended before the response arrived is
/// `Transient`: the read wrote nothing, and the engine answers 503. A
/// write keeps `Internal`, because it can have run. Each row is an error
/// that cdrs-tokio 9.1.0 returns when the connection ends.
#[test]
fn a_read_whose_connection_ended_is_transient() {
    use super::FromDbError as _;
    use cdrs_tokio::error::Error;
    use extenddb_core::error::DynamoDbError;
    use extenddb_storage::error::StorageError;
    use std::io::{Error as IoError, ErrorKind};

    let io = |kind| Error::Io(IoError::new(kind, "EOF"));
    let general = |text: &str| Error::General(text.to_owned());
    let ended = [
        io(ErrorKind::UnexpectedEof),
        io(ErrorKind::BrokenPipe),
        io(ErrorKind::ConnectionReset),
        io(ErrorKind::ConnectionAborted),
        general("Connection closed when writing data!"),
        general("Write channel failure!"),
        general("Connection closed while waiting for response!"),
    ];
    for error in &ended {
        for kind in [
            Stmt::Read,
            Stmt::SerialRead,
            Stmt::ReadAll,
            Stmt::SystemRead,
        ] {
            let mapped = StorageError::from_driver(String::new(), kind, error);
            assert!(
                matches!(mapped, StorageError::Transient(_)),
                "{kind:?}: {error}: {mapped:?}"
            );
        }
        for kind in [
            Stmt::Write,
            Stmt::Lwt,
            Stmt::WriteAll,
            Stmt::LwtAll,
            Stmt::Ddl,
        ] {
            let mapped = StorageError::from_driver(String::new(), kind, error);
            assert!(
                matches!(mapped, StorageError::Internal(_)),
                "{kind:?}: {error}: {mapped:?}"
            );
        }
        assert!(
            matches!(
                DynamoDbError::from_driver(String::new(), Stmt::Read, error),
                DynamoDbError::ServiceUnavailable(_)
            ),
            "{error}"
        );
    }
    for error in [
        io(ErrorKind::InvalidData),
        io(ErrorKind::TimedOut),
        general("Connection closed"),
        Error::Timeout("read".to_owned()),
    ] {
        let mapped = StorageError::from_driver(String::new(), Stmt::Read, &error);
        assert!(
            matches!(mapped, StorageError::Internal(_)),
            "{error}: {mapped:?}"
        );
    }
}

/// An LWT response whose body does not decode names the statement and
/// the driver's error in a `StorageError`, and keeps "Database error"
/// in the other error types.
#[test]
fn an_unreadable_lwt_response_names_the_driver_error() {
    use cdrs_tokio::frame::{Direction, Envelope, Flags, Opcode, Version};
    use extenddb_core::error::DynamoDbError;
    use extenddb_storage::error::StorageError;
    use extenddb_storage::management_store::OpError;

    // consistency-policy-ok: a response envelope built as test input; no statement runs.
    let envelope = Envelope::new(
        Version::V4,
        Direction::Response,
        Flags::empty(),
        Opcode::Result,
        0,
        vec![0xff, 0xff],
        None,
        vec![],
    );
    let error = super::lwt_applied_flag::<StorageError>(&envelope, "claim the row")
        .expect_err("a body that does not decode");
    let StorageError::Internal(text) = error else {
        panic!("{error:?}");
    };
    assert!(text.starts_with("claim the row: "), "{text}");
    assert_ne!(text, "claim the row: ", "{text}");
    assert!(matches!(
        super::lwt_applied_flag::<OpError>(&envelope, "claim the row"),
        Err(OpError::Internal(text)) if text == "Database error"
    ));
    assert!(matches!(
        super::lwt_applied_flag::<DynamoDbError>(&envelope, "claim the row"),
        Err(DynamoDbError::InternalServerError(text)) if text == "Database error"
    ));
}

/// A `StorageError` names the statement and the driver's error, so the
/// engine's log line names the failure. The other error types reach a
/// client with their text and keep "Database error".
#[test]
fn a_failed_statement_names_the_driver_error_only_in_a_storage_error() {
    use super::FromDbError as _;
    use cdrs_tokio::consistency::Consistency;
    use cdrs_tokio::error::Error;
    use cdrs_tokio::frame::message_error::{ErrorBody, ErrorType, WriteTimeoutError, WriteType};
    use extenddb_core::error::DynamoDbError;
    use extenddb_storage::error::StorageError;
    use extenddb_storage::management_store::OpError;

    let error = Error::Server {
        body: ErrorBody {
            message: "Operation timed out - received only 0 responses.".to_owned(),
            ty: ErrorType::WriteTimeout(WriteTimeoutError {
                // consistency-policy-ok: the level a test error reports; no statement runs.
                cl: Consistency::LocalSerial,
                received: 0,
                block_for: 1,
                write_type: WriteType::Cas,
                contentions: None,
            }),
        },
        addr: std::net::SocketAddr::from(([127, 0, 0, 1], 9042)),
    };
    let StorageError::Internal(text) = StorageError::statement_failed("prepare row", &error) else {
        panic!("not Internal");
    };
    assert_eq!(text, format!("prepare row: {error}"));
    assert!(text.contains("WriteTimeout"), "{text}");
    assert!(matches!(
        OpError::statement_failed("prepare row", &error),
        OpError::Internal(text) if text == "Database error"
    ));
    assert!(matches!(
        DynamoDbError::statement_failed("prepare row", &error),
        DynamoDbError::InternalServerError(text) if text == "Database error"
    ));
}
