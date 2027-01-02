// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use extenddb_core::types::{CancellationReason, Item};

#[derive(Debug, Clone, thiserror::Error)]
pub enum StorageError {
    #[error("Table not found: {0}")]
    TableNotFound(String),
    #[error("Table already exists: {0}")]
    TableAlreadyExists(String),
    #[error("Table is not in ACTIVE state: {0}")]
    TableNotActive(String),
    /// A control-plane change (a second `DeleteTable`, an `UpdateTable`)
    /// refused because the table is `DELETING`. Distinct from
    /// [`Self::TableNotActive`] because the service words this status
    /// differently from the others; the engine owns the sentence.
    #[error("Table is being deleted: {0}")]
    TableBeingDeleted(String),
    /// An `UpdateTable` refused because `CreateTable` is still creating the
    /// table: it is `CREATING` and is not a restore target. Distinct from
    /// [`Self::TableNotActive`] for the same reason as
    /// [`Self::TableBeingDeleted`].
    #[error("Table is being created: {0}")]
    TableBeingCreated(String),
    /// A table name taken by a `CREATING` restore target. Raised by
    /// `RestoreTableFromBackup` into that name (the engine answers
    /// `TableInUseException`), distinct from [`Self::TableAlreadyExists`].
    #[error("Table: {table_name} is already being restored from backup: {backup_arn}")]
    TableBeingRestored {
        table_name: String,
        backup_arn: String,
    },
    #[error("Index not found: {0}")]
    IndexNotFound(String),
    /// A read of a GSI that is `CREATING` and backfilling. Query and Scan
    /// answer `ValidationException` "Cannot read from backfilling global
    /// secondary index: <name>"; a PartiQL statement reads it as a missing
    /// index.
    #[error("Index is backfilling: {0}")]
    IndexBackfilling(String),
    #[error("Index already exists: {0}")]
    IndexAlreadyExists(String),
    /// A change refused because an index on the resource is mid-transition.
    /// Carries the whole client-facing message, because the state, and
    /// therefore the wording, is known only to the backend that holds it: a
    /// DeleteTable refused while indexes build carries the sentence AWS
    /// documents for that case, and a vector index deleted while its creation
    /// is still allocating resources carries the measured phase-dependent
    /// refusal (2026-08-19). An UpdateTable capacity change inside an
    /// UPDATING window carries the IOPS sentence
    /// ([`crate::util::capacity_change_in_window`]). Maps to
    /// `ResourceInUseException` verbatim.
    #[error("{0}")]
    IndexesInUse(String),
    #[error("Deletion protection enabled: {0}")]
    DeletionProtected(String),
    #[error("Condition check failed")]
    ConditionFailed(Option<Item>),
    #[error("Transaction canceled")]
    TransactionCanceled(Vec<CancellationReason>),
    /// A committed token with the same fingerprint. `created_at` is when the
    /// backend stored the token, as seconds since the Unix epoch in the same
    /// form as `TableKeyInfo::creation_date_time`, or `None` when the stored
    /// row carries no time the backend can read.
    #[error("Idempotent replay")]
    IdempotentReplay { created_at: Option<f64> },
    #[error("Idempotent parameter mismatch")]
    IdempotentMismatch,
    /// A single-item write met a concurrent writer that the backend could not
    /// serialize it with. Maps to `DynamoDbError::TransactionConflictException`
    /// at the engine boundary. The service answers that error to a single-item
    /// write only while a `TransactWriteItems` holds the item. The Cassandra
    /// backend also returns it when its retries after a lost
    /// optimistic-concurrency race are spent; the MongoDB backend reports that
    /// case as `Transient` instead.
    #[error("Transaction conflict: {0}")]
    TransactionConflict(String),
    #[error("No-op update: {0}")]
    NoOpUpdate(String),
    #[error("Validation error: {0}")]
    Validation(String),
    /// A per-table or per-account limit was exceeded. Maps to
    /// `LimitExceededException`, which the service uses for the vector-index
    /// count limit on `UpdateTable` (a DIFFERENT class from the
    /// `ValidationException` `CreateTable` reports for the same limit;
    /// measured 2026-08-13).
    #[error("{0}")]
    LimitExceeded(String),
    /// A backup an in-progress restore is still reading. Maps to
    /// `BackupInUseException`.
    #[error("{0}")]
    BackupInUse(String),
    /// A catalog row that already exists, or whose claim a live owner holds
    /// (`BackupCatalog::claim_backup`).
    #[error("Already exists: {0}")]
    AlreadyExists(String),
    /// A failure that is expected to succeed on retry: I/O errors, pool
    /// timeouts, SQLITE_BUSY / SQLITE_LOCKED. Exists so queue workers can tell
    /// "this row can never be applied" (drop it, or the whole queue stalls)
    /// from "the database hiccuped" (retry it, or the row's index write is
    /// silently lost). Before this distinction both collapsed to `Internal`
    /// and the worker dropped claimed rows on transient errors.
    ///
    /// The MongoDB backend also returns it for a single-item write that could
    /// not commit in 1,000 attempts or within its 10 s contention deadline. The
    /// message names the operation, the bound that ended the retries (the
    /// attempts or the seconds) and the last error that ended an attempt. The
    /// engine logs the message and answers HTTP 503 `ServiceUnavailable`, which
    /// the SDKs retry.
    #[error("{0}")]
    Transient(String),
    /// The backend discarded a consistent snapshot before the reader drained
    /// it (`MongoDB` `SnapshotTooOld`, a `PostgreSQL` snapshot conflict on a hot
    /// standby). The operation that held it must restart from the beginning;
    /// nothing read so far may be combined with a fresh snapshot.
    #[error("snapshot expired: {0}")]
    SnapshotExpired(String),
    #[error("Connection error: {0}")]
    Connection(String),
    /// The backend does not implement the requested feature. Distinct from
    /// `Internal`, which reports a fault: this reports a capability the backend
    /// never claimed, so it is not a bug and must not be logged as one.
    #[error("Not supported by this storage backend: {0}")]
    Unsupported(String),
    #[error("Internal error: {0}")]
    Internal(String),
    /// A client error the backend has already classified. The engine passes it
    /// to the client with its variant and message unchanged and does not log it
    /// as a storage fault. One exception: a `ConditionalCheckFailedException`
    /// carries its item to the client only when the request set
    /// `ReturnValuesOnConditionCheckFailure` to `ALL_OLD`, the rule the engine
    /// applies to its own `ConditionFailed`. Use this
    /// when the backend can map its own failure onto a specific service error
    /// with its own message, for example a hosted database reporting a
    /// documented unavailability or capacity condition.
    ///
    /// The message inside crosses the wire verbatim; the engine does not
    /// inspect or redact it. It must be the text the service documents for that
    /// error class, or text of the same shape, and must not contain driver
    /// output, host names, connection strings or credentials. A failure the
    /// backend cannot classify stays [`Self::Internal`], which the engine
    /// redacts behind a fixed string. Distinct from [`Self::Transient`], which
    /// the engine also redacts and which the queue workers read as the retry
    /// signal; `Service` is for request paths only.
    #[error(transparent)]
    Service(extenddb_core::error::DynamoDbError),
}

impl StorageError {
    /// The refusal of an `UpdateTable` whose provisioned units equal the
    /// table's. Each side is (read units, write units). Measured on Amazon
    /// DynamoDB 2026-12-24, with and without `BillingMode`.
    #[must_use]
    pub fn throughput_unchanged(current: (i64, i64), requested: (i64, i64)) -> Self {
        Self::NoOpUpdate(format!(
            "The provisioned throughput for the table will not change. \
             The requested value equals the current value. \
             Current ReadCapacityUnits provisioned for the table: {}. \
             Requested ReadCapacityUnits: {}. \
             Current WriteCapacityUnits provisioned for the table: {}. \
             Requested WriteCapacityUnits: {}. \
             Refer to the Amazon DynamoDB Developer Guide for current limits \
             and how to request higher limits.",
            current.0, requested.0, current.1, requested.1
        ))
    }
}

/// The error of a request that has already written: `Transient` becomes
/// `Internal`, because the request can have applied. BatchWriteItem reports a
/// `Transient` request in UnprocessedItems (`is_deferrable`) as not applied,
/// and the engine answers 503.
#[must_use]
pub fn written(error: StorageError) -> StorageError {
    match error {
        StorageError::Transient(text) => StorageError::Internal(text),
        other => other,
    }
}
