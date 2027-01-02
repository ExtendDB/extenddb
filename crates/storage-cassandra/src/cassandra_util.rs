// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Cassandra-specific utility functions.

use cdrs_tokio::cluster::session::Session;
use cdrs_tokio::cluster::{RustlsConnectionManager, TcpConnectionManager};
use cdrs_tokio::load_balancing::RoundRobinLoadBalancingStrategy;
use cdrs_tokio::query::QueryValues;
use cdrs_tokio::transport::{TransportRustls, TransportTcp};
use cdrs_tokio::types::rows::Row;
use std::sync::Arc;

/// A driver session over plain TCP.
pub type TcpSession = Session<
    TransportTcp,
    TcpConnectionManager,
    RoundRobinLoadBalancingStrategy<TransportTcp, TcpConnectionManager>,
>;

/// A driver session over TLS (`[storage.cassandra.tls]`).
pub type TlsSession = Session<
    TransportRustls,
    RustlsConnectionManager,
    RoundRobinLoadBalancingStrategy<TransportRustls, RustlsConnectionManager>,
>;

/// The session to the cluster. The driver's TCP and TLS sessions are two
/// types; this is the one the rest of the crate holds, and [`on_session`]
/// dispatches to the one inside.
pub enum CassandraSession {
    Tcp(TcpSession),
    Tls(TlsSession),
}

/// `$body` with `$name` bound to the driver session inside a
/// [`CassandraSession`], whichever transport it is on.
macro_rules! on_session {
    ($session:expr, $name:ident => $body:expr) => {
        match $session {
            $crate::cassandra_util::CassandraSession::Tcp($name) => $body,
            $crate::cassandra_util::CassandraSession::Tls($name) => $body,
        }
    };
}
pub(crate) use on_session;

impl CassandraSession {
    /// The driver's `query`: `query` with its default parameters.
    ///
    /// # Errors
    /// Returns the driver's error if the statement fails.
    pub async fn query<Q: ToString>(
        &self,
        query: Q,
    ) -> Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error> {
        on_session!(self, session => session.query(query).await)
    }

    /// The driver's `query_with_values`: `query` with `values` and the
    /// default parameters.
    ///
    /// # Errors
    /// Returns the driver's error if the statement fails.
    pub async fn query_with_values<Q: ToString, V: Into<QueryValues>>(
        &self,
        query: Q,
        values: V,
    ) -> Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error> {
        on_session!(self, session => session.query_with_values(query, values).await)
    }

    /// The driver's `query_with_params`.
    ///
    /// # Errors
    /// Returns the driver's error if the statement fails.
    pub async fn query_with_params<Q: ToString>(
        &self,
        query: Q,
        parameters: cdrs_tokio::statement::StatementParams,
    ) -> Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error> {
        on_session!(self, session => session.query_with_params(query, parameters).await)
    }

    /// The driver's `current_keyspace`: the keyspace the session has `USE`d.
    #[must_use]
    pub fn current_keyspace(&self) -> Option<Arc<String>> {
        on_session!(self, session => session.current_keyspace())
    }

    /// The driver's `batch`.
    ///
    /// # Errors
    /// Returns the driver's error if the batch fails.
    pub async fn batch(
        &self,
        batch: cdrs_tokio::query::QueryBatch,
    ) -> Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error> {
        on_session!(self, session => session.batch(batch).await)
    }
}

// ══════════════════════════════════════════════════════════════════════════════
// Consistency policy (#770)
// ══════════════════════════════════════════════════════════════════════════════

/// The kind of a statement. [`params`] gives each kind its consistency level,
/// so this enum and [`params`] are the only place that sets the level of a
/// statement. [`batch`] does the same for batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stmt {
    /// A read: `LOCAL_QUORUM`.
    Read,
    /// A write without a condition: `LOCAL_QUORUM`.
    Write,
    /// A conditional write (LWT): Paxos at `LOCAL_SERIAL`, commit at
    /// `LOCAL_QUORUM`.
    Lwt,
    /// A read at `LOCAL_SERIAL`, which sees every committed Paxos round.
    SerialRead,
    /// A read at `ALL`, for two kinds of read. The first reads rows that an
    /// earlier version of ExtendDB wrote at `ONE`: the in-catalog backup
    /// payload that `backup migrate-legacy` reads. A quorum read can miss a
    /// row that only one replica holds. At `ALL`, every replica answers, so a
    /// replica that is down fails the read instead of shortening it. The
    /// restore of an in-catalog backup reads the same rows as [`Stmt::Read`]:
    /// a row that read misses fails the restore with an item count mismatch.
    /// The second is the encryption-key commands' reads of the key rows and
    /// of the stored secrets ([`Stmt::WriteAll`]).
    ReadAll,
    /// A write without a condition at `ALL`. The encryption-key commands
    /// (RFC-0000 section 8.4) write the key ring row, and rewrite and delete
    /// the stored secrets, at `ALL`, so every replica holds the new
    /// ciphertexts and the new ring before the old key goes. A replica that
    /// is down fails the write.
    WriteAll,
    /// A conditional write (LWT) of the encryption-key commands: Paxos at
    /// `LOCAL_SERIAL`, commit at `ALL` ([`Stmt::WriteAll`]).
    LwtAll,
    /// `CREATE`, `ALTER`, `DROP`, `GRANT` or `REVOKE`: `ONE`. Cassandra does
    /// not use the client's consistency level for these statements.
    Ddl,
    /// A read of a node-local system table (`system.local`, `system.peers`,
    /// `system_schema`): `ONE`.
    SystemRead,
}

impl Stmt {
    /// Whether the kind is a `SELECT`: only these kinds may be paged.
    #[must_use]
    pub fn is_read(self) -> bool {
        matches!(
            self,
            Stmt::Read | Stmt::SerialRead | Stmt::ReadAll | Stmt::SystemRead
        )
    }
}

/// The consistency level of a statement of `kind`, and its serial level
/// when it has one. [`params`] and [`params_paged`] both read it, so it is
/// the one place that maps a kind to its levels.
fn levels(
    kind: Stmt,
) -> (
    cdrs_tokio::consistency::Consistency,
    Option<cdrs_tokio::consistency::Consistency>,
) {
    use cdrs_tokio::consistency::Consistency;

    match kind {
        Stmt::Read | Stmt::Write => (Consistency::LocalQuorum, None),
        Stmt::Lwt => (Consistency::LocalQuorum, Some(Consistency::LocalSerial)),
        Stmt::LwtAll => (Consistency::All, Some(Consistency::LocalSerial)),
        Stmt::SerialRead => (Consistency::LocalSerial, None),
        Stmt::ReadAll | Stmt::WriteAll => (Consistency::All, None),
        Stmt::Ddl | Stmt::SystemRead => (Consistency::One, None),
    }
}

/// The statement parameters for a statement of `kind` with `values`.
#[must_use]
pub fn params(kind: Stmt, values: QueryValues) -> cdrs_tokio::statement::StatementParams {
    use cdrs_tokio::statement::StatementParamsBuilder;

    let (level, serial) = levels(kind);
    let builder = StatementParamsBuilder::new()
        .with_values(values)
        .with_consistency(level);
    match serial {
        Some(serial) => builder.with_serial_consistency(serial),
        None => builder,
    }
    .build()
}

/// The statement parameters for one page of a read of `kind`. `page_size`
/// is the number of rows in a page. `paging_state` is `None` for the first
/// page, and for each next page it is the paging state that the page before
/// returned. The level is the one [`params`] gives `kind`.
#[must_use]
pub fn params_paged(
    kind: Stmt,
    values: QueryValues,
    page_size: i32,
    paging_state: Option<cdrs_tokio::types::CBytes>,
) -> cdrs_tokio::statement::StatementParams {
    use cdrs_tokio::statement::StatementParamsBuilder;

    let (level, _) = levels(kind);
    let mut builder = StatementParamsBuilder::new()
        .with_values(values)
        .with_consistency(level)
        .with_page_size(page_size);
    if let Some(state) = paging_state {
        builder = builder.with_paging_state(state);
    }
    builder.build()
}

/// Run one statement at the consistency level of its kind. Every statement
/// outside this module and `migrations/` goes through [`PolicySession::run`]
/// or a helper that calls it.
pub trait PolicySession {
    /// Run `query` with `values` as a statement of `kind`, with the
    /// parameters [`params`] gives that kind. In a debug build, a statement
    /// whose CQL does not match `kind` ([`shape_error`]) panics.
    ///
    /// # Errors
    /// Returns the driver's error if the statement fails.
    fn run<Q: AsRef<str>>(
        &self,
        kind: Stmt,
        query: Q,
        values: QueryValues,
    ) -> impl std::future::Future<
        Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
    > + Send;

    /// Run one page of a read: like [`PolicySession::run`], with `page_size`
    /// rows in the page, starting at `paging_state` (`None` for the first
    /// page). In a debug build, a `kind` that is not a read panics. The
    /// next page starts at the paging state in the rows metadata of the
    /// response.
    ///
    /// # Errors
    /// Returns the driver's error if the statement fails.
    fn run_paged<Q: AsRef<str>>(
        &self,
        kind: Stmt,
        query: Q,
        values: QueryValues,
        page_size: i32,
        paging_state: Option<cdrs_tokio::types::CBytes>,
    ) -> impl std::future::Future<
        Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
    > + Send;

    /// Send `batch`. In a debug build, a batch whose levels are not the ones
    /// [`batch`] sets ([`batch_level_error`]) panics.
    ///
    /// # Errors
    /// Returns the driver's error if the batch fails.
    fn run_batch(
        &self,
        batch: cdrs_tokio::query::QueryBatch,
    ) -> impl std::future::Future<
        Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
    > + Send;
}

impl PolicySession for CassandraSession {
    fn run_batch(
        &self,
        batch: cdrs_tokio::query::QueryBatch,
    ) -> impl std::future::Future<
        Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
    > + Send {
        debug_assert!(
            batch_level_error(&batch).is_none(),
            "batch: {}",
            batch_level_error(&batch).unwrap_or_default()
        );
        self.batch(batch)
    }

    fn run<Q: AsRef<str>>(
        &self,
        kind: Stmt,
        query: Q,
        values: QueryValues,
    ) -> impl std::future::Future<
        Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
    > + Send {
        let query = query.as_ref().to_owned();
        debug_assert!(
            shape_error(kind, &query).is_none(),
            // The CQL text is not in the message: it can hold a password
            // (CREATE ROLE) or account names.
            "{kind:?} statement: {}",
            shape_error(kind, &query).unwrap_or_default()
        );
        async move {
            if kind.is_read()
                && let Some(error) = crate::test_hooks::read_timeout(&query)
            {
                return Err(error);
            }
            self.query_with_params(query, params(kind, values)).await
        }
    }

    fn run_paged<Q: AsRef<str>>(
        &self,
        kind: Stmt,
        query: Q,
        values: QueryValues,
        page_size: i32,
        paging_state: Option<cdrs_tokio::types::CBytes>,
    ) -> impl std::future::Future<
        Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
    > + Send {
        let query = query.as_ref().to_owned();
        debug_assert!(
            kind.is_read() && shape_error(kind, &query).is_none(),
            "{kind:?} paged statement: {}",
            if kind.is_read() {
                shape_error(kind, &query).unwrap_or_default()
            } else {
                "a paged statement must be a read"
            }
        );
        async move {
            self.query_with_params(query, params_paged(kind, values, page_size, paging_state))
                .await
        }
    }
}

/// What is wrong with `query` as a statement of `kind`, or `None` when its
/// CQL matches `kind`:
///
/// - [`Stmt::Read`], [`Stmt::SerialRead`] and [`Stmt::ReadAll`]: a `SELECT` that does not read
///   `system.*` or `system_schema.*`.
/// - [`Stmt::SystemRead`]: a `SELECT` from `system.*` or `system_schema.*`.
/// - [`Stmt::Write`] and [`Stmt::WriteAll`]: an `INSERT`, `UPDATE`, `DELETE`
///   or `BEGIN BATCH` with no `IF` condition.
/// - [`Stmt::Lwt`] and [`Stmt::LwtAll`]: an `INSERT`, `UPDATE` or `DELETE`
///   with an `IF` condition.
/// - [`Stmt::Ddl`]: a `CREATE`, `ALTER`, `DROP`, `GRANT` or `REVOKE`.
///
/// Quoted literals and identifiers are removed before the check, so an `IF`
/// inside a string does not count.
#[must_use]
pub fn shape_error(kind: Stmt, query: &str) -> Option<&'static str> {
    let words = cql_words(query);
    let first = words.first().map_or("", String::as_str);
    let conditional = words.iter().any(|word| word == "IF");
    // Each node keeps its own copy of these keyspaces (LocalStrategy).
    let system = words
        .iter()
        .skip_while(|word| *word != "FROM")
        .nth(1)
        .is_some_and(|table| table.starts_with("SYSTEM.") || table.starts_with("SYSTEM_SCHEMA."));
    match kind {
        Stmt::Read | Stmt::SerialRead | Stmt::ReadAll => {
            if first != "SELECT" {
                Some("a read must be a SELECT")
            } else if system {
                Some("a read of system.* or system_schema.* must use Stmt::SystemRead")
            } else {
                None
            }
        }
        Stmt::SystemRead => {
            if first != "SELECT" {
                Some("a system read must be a SELECT")
            } else if system {
                None
            } else {
                Some("a system read must read system.* or system_schema.*")
            }
        }
        Stmt::Write | Stmt::WriteAll => {
            if !matches!(first, "INSERT" | "UPDATE" | "DELETE" | "BEGIN") {
                Some("a write must be an INSERT, UPDATE, DELETE or BEGIN BATCH")
            } else if conditional {
                Some("a write with an IF condition must use Stmt::Lwt or Stmt::LwtAll")
            } else {
                None
            }
        }
        Stmt::Lwt | Stmt::LwtAll => {
            if !matches!(first, "INSERT" | "UPDATE" | "DELETE") {
                Some("an LWT must be an INSERT, UPDATE or DELETE")
            } else if conditional {
                None
            } else {
                Some("an LWT must have an IF condition")
            }
        }
        Stmt::Ddl => (!matches!(first, "CREATE" | "ALTER" | "DROP" | "GRANT" | "REVOKE"))
            .then_some("DDL must be a CREATE, ALTER, DROP, GRANT or REVOKE"),
    }
}

/// What is wrong with the levels of `batch`, or `None` when they are the
/// ones [`batch`] sets: `LOCAL_QUORUM`, with `LOCAL_SERIAL` for a
/// conditional batch.
#[must_use]
pub fn batch_level_error(batch: &cdrs_tokio::query::QueryBatch) -> Option<&'static str> {
    use cdrs_tokio::consistency::Consistency;

    if batch.request.consistency != Consistency::LocalQuorum {
        Some("a batch must run at LOCAL_QUORUM; build it with cassandra_util::batch()")
    } else if batch.request.serial_consistency != Some(Consistency::LocalSerial) {
        Some("a batch must have LOCAL_SERIAL; build it with cassandra_util::batch()")
    } else {
        None
    }
}

/// The words of `query` in upper case, with quoted literals and quoted
/// identifiers removed. A word holds letters, digits, `_` and `.`.
fn cql_words(query: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quote: Option<char> = None;
    for c in query.chars() {
        if let Some(open) = quote {
            if c == open {
                quote = None;
            }
            continue;
        }
        if c == '\'' || c == '"' {
            quote = Some(c);
        } else if c.is_ascii_alphanumeric() || c == '_' || c == '.' {
            word.push(c.to_ascii_uppercase());
            continue;
        }
        if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

/// A batch builder at `LOCAL_QUORUM`, with `LOCAL_SERIAL` for a conditional
/// batch. Use it in place of `BatchQueryBuilder::new()`.
#[must_use]
pub fn batch() -> cdrs_tokio::query::BatchQueryBuilder {
    use cdrs_tokio::consistency::Consistency;

    cdrs_tokio::query::BatchQueryBuilder::new()
        .with_consistency(Consistency::LocalQuorum)
        .with_serial_consistency(Consistency::LocalSerial)
}

/// Run a `CREATE`, `ALTER` or `DROP` statement.
///
/// # Errors
/// Returns an error if the Cassandra statement fails.
pub async fn ddl<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    context: &str,
) -> Result<(), E> {
    session
        .run(Stmt::Ddl, query, QueryValues::SimpleValues(vec![]))
        .await
        .map_err(|e| {
            tracing::error!("{context} DDL failed: {e}");
            E::db_error(format!("{context}: {e}"))
        })?;
    Ok(())
}

/// Read rows from a node-local system table (`system.local`,
/// `system.peers`, `system_schema`).
///
/// # Errors
/// Returns an error if the Cassandra query fails or the response cannot be parsed.
pub async fn system_read<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    context: &str,
) -> Result<Vec<Row>, E> {
    rows_at(session, query, Stmt::SystemRead, values, context).await
}

/// Run `query` with `values` as a statement of `kind` and return its rows.
/// The error keeps the driver's message.
///
/// # Errors
/// Returns an error if the Cassandra query fails or the response cannot be parsed.
pub(crate) async fn rows_at<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    kind: Stmt,
    values: QueryValues,
    context: &str,
) -> Result<Vec<Row>, E> {
    let result = session.run(kind, query, values).await.map_err(|e| {
        tracing::error!("{context} query failed: {e}");
        E::from_driver(format!("{context}: {e}"), kind, &e)
    })?;

    let body = result.response_body().map_err(|e| {
        tracing::error!("{context} response_body failed: {e}");
        E::db_error(format!("{context} response_body: {e}"))
    })?;

    Ok(body.into_rows().unwrap_or_default())
}

/// Execute a lightweight transaction: Paxos at `LOCAL_SERIAL`, commit at
/// `LOCAL_QUORUM`. Returns the response, for callers that read more than
/// the `[applied]` flag.
pub async fn query_lwt(
    session: &CassandraSession,
    query: &str,
    values: QueryValues,
) -> Result<cdrs_tokio::frame::Envelope, extenddb_storage::error::StorageError> {
    session
        .run(Stmt::Lwt, query, values)
        .await
        .map_err(|error| {
            extenddb_storage::error::StorageError::Internal(format!("LWT query failed: {error}"))
        })
}

/// The driver's error text for a query plan that runs out with no error
/// from a node, as an empty plan does. After an Unavailable error from the
/// last node of a plan, cdrs-tokio 9.1.0 returns that error instead.
const NO_NODES: &str = "No nodes available in query plan!";

/// The driver's error texts for a request whose connection ended before
/// the response arrived (cdrs-tokio 9.1.0 `transport.rs`). "Connection
/// closed when writing data!" is the error of a request that the
/// connection never took. "Write channel failure!" is the error of the
/// requests still waiting when a write to the connection failed.
/// "Connection closed while waiting for response!" is the error of a
/// request whose connection stopped before it answered. The driver has no
/// variant for these: each is an [`cdrs_tokio::error::Error::General`].
const CONNECTION_ENDED: [&str; 3] = [
    "Connection closed when writing data!",
    "Write channel failure!",
    "Connection closed while waiting for response!",
];

/// Whether `error` is the driver's error for a request whose connection
/// ended before the response arrived: [`CONNECTION_ENDED`], or an I/O
/// error of a kind that a closed or reset connection gives. When the node
/// closes the connection, cdrs-tokio 9.1.0 answers every request still
/// waiting on it with `Io(UnexpectedEof, "EOF")`. A failed write answers
/// the request it was writing with the socket's error (`BrokenPipe`,
/// `ConnectionReset`, `ConnectionAborted`). The driver also returns
/// `UnexpectedEof` for an error body that it cannot decode; the read that
/// gets it has written nothing either.
fn connection_ended(error: &cdrs_tokio::error::Error) -> bool {
    use cdrs_tokio::error::Error;
    use std::io::ErrorKind;

    match error {
        Error::Io(io) => matches!(
            io.kind(),
            ErrorKind::UnexpectedEof
                | ErrorKind::BrokenPipe
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
        ),
        Error::General(text) => CONNECTION_ENDED.contains(&text.as_str()),
        _ => false,
    }
}

/// Trait for errors that can be constructed from database operation failures.
/// Implemented by [`extenddb_storage::management_store::OpError`],
/// [`extenddb_storage::error::StorageError`], and
/// [`extenddb_core::error::DynamoDbError`].
pub trait FromDbError: Sized {
    fn db_error(msg: String) -> Self;

    /// The error for a failure that a retry is expected to clear.
    fn unavailable(msg: String) -> Self {
        Self::db_error(msg)
    }

    /// The error of a statement in `context` that failed with `error`:
    /// [`FromDbError::db_error`] with the text "Database error". A
    /// `StorageError` carries `context` and the driver's error instead. The
    /// engine logs that text and answers the client with its own.
    fn statement_failed(context: &str, error: &dyn std::fmt::Display) -> Self {
        let _ = (context, error);
        Self::db_error("Database error".to_owned())
    }

    /// The error, with the text `msg`, of a statement of `kind` that failed
    /// with `error`: [`FromDbError::unavailable`] for a read that the
    /// coordinator refused (Unavailable, or IsBootstrapping), that no node
    /// took ([`NO_NODES`]), that timed out (ReadTimeout, #1624) or whose
    /// connection ended before the response arrived ([`connection_ended`]),
    /// and [`FromDbError::db_error`] otherwise. ExtendDB marks no statement
    /// idempotent, so the driver's default retry policy sends a statement to
    /// the next node only after the two refusals, and does not send again a
    /// statement whose connection ended. It resends a read that timed out to
    /// the same node once, when enough replicas answered. A replica can have
    /// run a read that timed out or whose connection ended, but the read
    /// wrote nothing, so the request can be sent again. A read that a replica
    /// failed (ReadFailure, such as a read past too many deleted rows) fails
    /// again when it is sent again, and keeps [`FromDbError::db_error`].
    ///
    /// Writes keep [`FromDbError::db_error`]. A write whose connection ended
    /// can have reached the node and run. Cassandra 4.1 checks the live
    /// replicas again for the commit of a lightweight transaction, after a
    /// quorum accepted the proposal, and the next Paxos round on the
    /// partition then commits that proposal. A read at `LOCAL_SERIAL` can
    /// commit another client's proposal that way and then fail with
    /// Unavailable or time out, but the request that sent the read has
    /// written nothing. A caller that has already written in the same
    /// request maps the error with `written`.
    fn from_driver(msg: String, kind: Stmt, error: &cdrs_tokio::error::Error) -> Self {
        use cdrs_tokio::error::Error;
        use cdrs_tokio::frame::message_error::ErrorType;

        let retryable = match error {
            Error::Server { body, .. } => {
                matches!(
                    body.ty,
                    ErrorType::Unavailable(_)
                        | ErrorType::IsBootstrapping
                        | ErrorType::ReadTimeout(_)
                )
            }
            Error::General(text) if text == NO_NODES => true,
            _ => connection_ended(error),
        };
        if kind.is_read() && retryable {
            Self::unavailable(msg)
        } else {
            Self::db_error(msg)
        }
    }
}

impl FromDbError for extenddb_storage::management_store::OpError {
    fn db_error(msg: String) -> Self {
        extenddb_storage::management_store::OpError::Internal(msg)
    }
}

impl FromDbError for extenddb_storage::error::StorageError {
    fn db_error(msg: String) -> Self {
        extenddb_storage::error::StorageError::Internal(msg)
    }

    fn unavailable(msg: String) -> Self {
        extenddb_storage::error::StorageError::Transient(msg)
    }

    fn statement_failed(context: &str, error: &dyn std::fmt::Display) -> Self {
        extenddb_storage::error::StorageError::Internal(format!("{context}: {error}"))
    }
}

pub(crate) use extenddb_storage::error::written;

impl FromDbError for extenddb_core::error::DynamoDbError {
    fn db_error(msg: String) -> Self {
        extenddb_core::error::DynamoDbError::InternalServerError(msg)
    }

    /// The answer the engine gives a `StorageError::Transient`. The text the
    /// client receives does not carry `msg`: callers log the driver's error.
    fn unavailable(_msg: String) -> Self {
        extenddb_core::error::DynamoDbError::ServiceUnavailable(
            "Service is temporarily unavailable".to_owned(),
        )
    }
}

/// Check if an error is a unique constraint violation.
/// For Cassandra, this is always false in stub implementations.
#[must_use]
pub fn is_unique_violation(_err: &cdrs_tokio::error::Error) -> bool {
    false
}

/// Check if an error is a foreign key constraint violation.
/// For Cassandra, this is always false in stub implementations.
#[must_use]
pub fn is_fk_violation(_err: &cdrs_tokio::error::Error) -> bool {
    false
}

// ══════════════════════════════════════════════════════════════════════════════
// Phase 1: Core Query Helpers
// ══════════════════════════════════════════════════════════════════════════════

/// Execute a query at `LOCAL_QUORUM` and return all rows.
///
/// # Errors
/// Returns an error if the Cassandra query fails or the response cannot be parsed.
pub async fn query_rows<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    context: &str,
) -> Result<Vec<Row>, E> {
    rows_at(session, query, Stmt::Read, values, context).await
}

/// Execute a query at `LOCAL_SERIAL` and return all rows: the read sees
/// every Paxos round that committed, so a row an LWT wrote (a claim taken,
/// a heartbeat refreshed) is read as written. For the reads whose answer
/// decides whether another process's claim is live.
pub async fn query_rows_serial<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    context: &str,
) -> Result<Vec<Row>, E> {
    rows_at(session, query, Stmt::SerialRead, values, context).await
}

/// Execute a query and return the first row, if any.
///
/// Similar to `sqlx::query().fetch_optional()`.
///
/// # Errors
/// Returns an error if the Cassandra query fails or the response cannot be parsed.
pub async fn query_optional<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    context: &str,
) -> Result<Option<Row>, E> {
    let mut rows = query_rows(session, query, values, context).await?;
    Ok(rows.drain(..).next())
}

/// Execute a non-query statement (INSERT/UPDATE/DELETE) at `LOCAL_QUORUM`.
///
/// # Errors
/// Returns an error if the Cassandra statement fails.
pub async fn execute<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    context: &str,
) -> Result<(), E> {
    session.run(Stmt::Write, query, values).await.map_err(|e| {
        tracing::error!("{context} execute failed: {e}");
        E::statement_failed(context, &e)
    })?;

    Ok(())
}

/// Execute a non-query statement of `kind`, at the level [`params`] gives
/// that kind. The error keeps the driver's message for every error type.
/// [`execute`] keeps it only in a `StorageError`
/// ([`FromDbError::statement_failed`]).
///
/// Name the kind for writes that are prerequisites for a later read at that
/// level, or whose loss would make an absence decision unsafe.
///
/// # Errors
/// Returns an error if Cassandra does not acknowledge the statement at the
/// level of `kind`.
pub(crate) async fn execute_at<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    kind: Stmt,
    context: &str,
) -> Result<(), E> {
    session.run(kind, query, values).await.map_err(|error| {
        tracing::error!("{context} {kind:?} execute failed: {error}");
        E::db_error(format!("{context}: {error}"))
    })?;
    Ok(())
}

// ══════════════════════════════════════════════════════════════════════════════
// Type Conversion Helpers
// ══════════════════════════════════════════════════════════════════════════════

/// Extract a typed column value from a `Row` with standardized error handling.
///
/// # Errors
/// Returns an error if the column cannot be extracted or parsed as type `T`.
///
/// # Example
/// ```ignore
/// let name: String = get_column(&row, "user_name", "create_user")?;
/// let count: i64 = get_column(&row, "count", "list_items")?;
/// ```
pub fn get_column<T, E: FromDbError>(row: &Row, column: &str, context: &str) -> Result<T, E>
where
    cdrs_tokio::types::rows::Row: cdrs_tokio::types::IntoRustByName<T>,
{
    use cdrs_tokio::types::IntoRustByName;
    row.get_r_by_name(column).map_err(|e| {
        tracing::error!("{context} parse column '{column}': {e}");
        E::db_error("Database error".to_owned())
    })
}

/// Convert a Cassandra timestamp (milliseconds since Unix epoch) to [`time::OffsetDateTime`].
///
/// It keeps the milliseconds. A user's or role's creation time is an input to
/// its `aws:userid`, and in whole seconds a principal deleted and created again
/// in the same second kept its id (#1831). Earlier releases read whole
/// seconds; migration 14 sets the creation times of the users and roles they
/// stored to whole seconds, so that those principals keep their ids.
///
/// # Errors
/// Returns an error if the timestamp value is out of range.
pub fn timestamp_to_datetime<E: FromDbError>(
    millis: i64,
    context: &str,
) -> Result<time::OffsetDateTime, E> {
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(millis) * 1_000_000).map_err(|e| {
        tracing::error!("{context} convert timestamp {millis}: {e}");
        E::db_error("Database error".to_owned())
    })
}

/// Extract a timestamp column and convert to [`time::OffsetDateTime`].
///
/// Convenience helper combining `get_column` + `timestamp_to_datetime`.
///
/// # Errors
/// Returns an error if the column cannot be extracted or the timestamp is out of range.
///
/// # Example
/// ```ignore
/// let created_at = get_timestamp(&row, "created_at", "list_users")?;
/// ```
pub fn get_timestamp<E: FromDbError>(
    row: &Row,
    column: &str,
    context: &str,
) -> Result<time::OffsetDateTime, E> {
    let millis: i64 = get_column(row, column, context)?;
    timestamp_to_datetime(millis, context)
}

/// Map rows to `Vec<T>` with a mapper function, collecting errors.
///
/// # Errors
/// Returns an error if any row fails to map.
///
/// # Example
/// ```ignore
/// let users = map_rows(rows, |row| {
///     Ok(get_column(&row, "user_name", "list_users")?)
/// }, "list_users")?;
/// ```
#[allow(clippy::needless_pass_by_value)] // Vec<Row> matches query_rows return type; &[Row] would require .as_slice() at 28 call sites
pub fn map_rows<T, F, E: FromDbError>(
    rows: Vec<Row>,
    mapper: F,
    _context: &str,
) -> Result<Vec<T>, E>
where
    F: Fn(&Row) -> Result<T, E>,
{
    rows.iter().map(mapper).collect()
}

/// Convert millisecond timestamp to seconds as `f64` (for `creation_date_time` fields).
#[allow(clippy::cast_precision_loss)]
#[must_use]
pub fn millis_to_seconds_f64(timestamp_millis: i64) -> f64 {
    timestamp_millis as f64 / 1_000.0
}

/// Return the current time as milliseconds since Unix epoch as `i64`.
///
/// `SystemTime::as_millis()` returns `u128`; this cast is safe for all
/// timestamps within the range of `i64` (until year 292,277,026).
#[allow(clippy::cast_possible_truncation)]
#[must_use]
pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
/// Parse the `[applied]` boolean from an already-executed LWT response envelope.
///
/// Returns `Ok(true)` if the condition was met and the write applied,
/// `Ok(false)` if not applied (lost race). A missing result row is treated as
/// applied (defensive: Cassandra always returns a row for LWT statements).
///
/// # Errors
/// Returns an error only if the response body cannot be parsed.
pub fn lwt_applied(
    result: &cdrs_tokio::frame::Envelope,
) -> Result<bool, extenddb_storage::error::StorageError> {
    use cdrs_tokio::types::IntoRustByName as _;
    let body = result.response_body().map_err(|e| {
        extenddb_storage::error::StorageError::Internal(format!("lwt_applied response_body: {e}"))
    })?;
    let Some(rows) = body.into_rows() else {
        return Ok(true);
    };
    let Some(row) = rows.into_iter().next() else {
        return Ok(true);
    };
    row.get_r_by_name("[applied]").map_err(|e| {
        extenddb_storage::error::StorageError::Internal(format!("lwt_applied parse [applied]: {e}"))
    })
}

/// The `prepared_txn_id` of the row an LWT that did not apply found, which
/// Cassandra returns beside `[applied]` when the condition names it.
///
/// # Errors
/// Returns an error only if the response body cannot be parsed.
pub fn lwt_found_owner(
    result: &cdrs_tokio::frame::Envelope,
) -> Result<Option<uuid::Uuid>, extenddb_storage::error::StorageError> {
    use cdrs_tokio::types::IntoRustByName as _;
    let body = result.response_body().map_err(|e| {
        extenddb_storage::error::StorageError::Internal(format!(
            "lwt_found_owner response_body: {e}"
        ))
    })?;
    Ok(body
        .into_rows()
        .and_then(|rows| rows.into_iter().next())
        .and_then(|row| row.get_by_name("prepared_txn_id").ok().flatten()))
}

/// Execute a lightweight transaction (Paxos at `LOCAL_SERIAL`, commit at
/// `LOCAL_QUORUM`) and return whether it applied.
///
/// Parses the `[applied]` column from the Cassandra LWT response.
/// Use for `INSERT ... IF NOT EXISTS` and `UPDATE ... IF ...` statements.
///
/// # Errors
/// Returns an error if the Cassandra statement fails or the response cannot be parsed.
pub async fn apply_lwt<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    context: &str,
) -> Result<bool, E> {
    apply_lwt_at(session, query, values, Stmt::Lwt, context).await
}

/// [`apply_lwt`] as a statement of `kind`: [`Stmt::Lwt`], or
/// [`Stmt::LwtAll`] for the commit phase at `ALL`. The serial phase runs at
/// `LOCAL_SERIAL` for both.
///
/// # Errors
/// Returns an error if Cassandra does not acknowledge the statement at the
/// level of `kind` or the response cannot be parsed.
pub(crate) async fn apply_lwt_at<E: FromDbError>(
    session: &Arc<CassandraSession>,
    query: &str,
    values: QueryValues,
    kind: Stmt,
    context: &str,
) -> Result<bool, E> {
    let result = session.run(kind, query, values).await.map_err(|e| {
        tracing::error!("{context} lwt failed: {e}");
        E::statement_failed(context, &e)
    })?;
    lwt_applied_flag(&result, context)
}

/// The `[applied]` flag of an LWT response, `false` when the response has no row.
///
/// # Errors
/// Returns an error if the response body cannot be parsed.
pub fn lwt_applied_flag<E: FromDbError>(
    result: &cdrs_tokio::frame::Envelope,
    context: &str,
) -> Result<bool, E> {
    use cdrs_tokio::types::IntoRustByName;

    let body = result.response_body().map_err(|e| {
        tracing::error!("{context} lwt response_body failed: {e}");
        E::statement_failed(context, &e)
    })?;

    Ok(body
        .into_rows()
        .and_then(|rows| rows.into_iter().next())
        .and_then(|row| row.get_r_by_name("[applied]").ok())
        .unwrap_or(false))
}

#[cfg(test)]
#[path = "cassandra_util_error_tests.rs"]
mod error_tests;

#[cfg(test)]
mod tests {
    use super::{Stmt, batch, batch_level_error, params, params_paged, shape_error};

    fn one_insert(builder: cdrs_tokio::query::BatchQueryBuilder) -> cdrs_tokio::query::QueryBatch {
        builder
            .add_query(
                "INSERT INTO ks.t (id) VALUES (1)",
                QueryValues::SimpleValues(vec![]),
            )
            .build()
            .expect("a batch")
    }

    #[test]
    fn only_a_batch_from_batch_has_the_policy_levels() {
        assert_eq!(batch_level_error(&one_insert(batch())), None);
        assert!(
            batch_level_error(&one_insert(cdrs_tokio::query::BatchQueryBuilder::new())).is_some()
        );
        assert!(batch_level_error(&one_insert(Default::default())).is_some());
        assert!(
            batch_level_error(&one_insert(
                cdrs_tokio::query::BatchQueryBuilder::new()
                    .with_consistency(Consistency::LocalQuorum)
            ))
            .is_some(),
            "LOCAL_QUORUM without LOCAL_SERIAL"
        );
    }

    #[test]
    fn a_read_must_be_a_select() {
        assert_eq!(
            shape_error(Stmt::Read, "SELECT a FROM ks.t WHERE pk = ?"),
            None
        );
        assert_eq!(shape_error(Stmt::SerialRead, "select a from ks.t"), None);
        assert_eq!(
            shape_error(
                Stmt::Read,
                "SELECT role FROM system_auth.roles WHERE role = ?"
            ),
            None,
            "system_auth is replicated, so it is not a SystemRead"
        );
        assert!(shape_error(Stmt::Read, "SELECT token(?) AS t FROM system.local").is_some());
        assert!(
            shape_error(
                Stmt::SerialRead,
                "SELECT table_name FROM system_schema.tables"
            )
            .is_some()
        );
        assert!(shape_error(Stmt::Read, "UPDATE ks.t SET a = 1 WHERE pk = ?").is_some());
        assert!(shape_error(Stmt::SerialRead, "DELETE FROM ks.t WHERE pk = ?").is_some());
    }

    #[test]
    fn a_system_read_must_read_a_system_table() {
        assert_eq!(
            shape_error(
                Stmt::SystemRead,
                "SELECT keyspace_name FROM system_schema.keyspaces"
            ),
            None
        );
        assert_eq!(
            shape_error(Stmt::SystemRead, "SELECT data_center FROM system.local"),
            None
        );
        assert!(shape_error(Stmt::SystemRead, "SELECT role FROM system_auth.roles").is_some());
        assert!(shape_error(Stmt::SystemRead, "SELECT a FROM ks.t").is_some());
        assert!(shape_error(Stmt::SystemRead, "DELETE FROM system.local").is_some());
    }

    #[test]
    fn a_write_has_no_condition() {
        assert_eq!(
            shape_error(Stmt::Write, "INSERT INTO ks.t (a) VALUES (?)"),
            None
        );
        assert_eq!(
            shape_error(Stmt::Write, "UPDATE ks.t SET a = ? WHERE pk = ?"),
            None
        );
        assert_eq!(
            shape_error(Stmt::Write, "DELETE FROM ks.t WHERE pk = ?"),
            None
        );
        assert_eq!(
            shape_error(
                Stmt::Write,
                "BEGIN BATCH\nINSERT INTO ks.t (a) VALUES (1)\nAPPLY BATCH"
            ),
            None
        );
        assert!(
            shape_error(Stmt::Write, "INSERT INTO ks.t (a) VALUES (?) IF NOT EXISTS").is_some()
        );
        assert!(shape_error(Stmt::Write, "UPDATE ks.t SET a = ? WHERE pk = ? IF a = ?").is_some());
        assert!(shape_error(Stmt::Write, "DELETE FROM ks.t WHERE pk = ? IF EXISTS").is_some());
        assert!(shape_error(Stmt::Write, "SELECT a FROM ks.t").is_some());
    }

    #[test]
    fn an_lwt_has_a_condition() {
        assert_eq!(
            shape_error(Stmt::Lwt, "INSERT INTO ks.t (a) VALUES (?) IF NOT EXISTS"),
            None
        );
        assert_eq!(
            shape_error(Stmt::Lwt, "UPDATE ks.t SET a = ? WHERE pk = ? IF a = null"),
            None
        );
        assert!(shape_error(Stmt::Lwt, "UPDATE ks.t SET a = ? WHERE pk = ?").is_some());
        assert!(shape_error(Stmt::Lwt, "SELECT a FROM ks.t").is_some());
    }

    #[test]
    fn ddl_is_create_alter_drop_or_a_role_statement() {
        for cql in [
            "CREATE TABLE IF NOT EXISTS ks.t (a int PRIMARY KEY)",
            "ALTER TABLE ks.t ADD b int",
            "DROP KEYSPACE IF EXISTS ks",
            "CREATE ROLE IF NOT EXISTS 'app' WITH PASSWORD = 'x' AND LOGIN = true",
            "GRANT 'app' TO 'admin'",
            "REVOKE 'app' FROM 'admin'",
        ] {
            assert_eq!(shape_error(Stmt::Ddl, cql), None, "{cql}");
        }
        assert!(shape_error(Stmt::Ddl, "INSERT INTO ks.t (a) VALUES (1)").is_some());
    }

    #[test]
    fn a_quoted_if_is_not_a_condition() {
        assert_eq!(
            shape_error(Stmt::Write, "INSERT INTO ks.t (a) VALUES ('IF x = 1')"),
            None
        );
        assert_eq!(
            shape_error(
                Stmt::Write,
                "UPDATE ks.t SET \"IF\" = 'it''s IF' WHERE pk = ?"
            ),
            None
        );
        assert!(shape_error(Stmt::Lwt, "INSERT INTO ks.t (a) VALUES ('IF')").is_some());
    }
    use cdrs_tokio::consistency::Consistency;
    use cdrs_tokio::query::QueryValues;

    fn levels(kind: Stmt) -> (Consistency, Option<Consistency>) {
        let built = params(kind, QueryValues::SimpleValues(vec![]));
        (
            built.query_params.consistency,
            built.query_params.serial_consistency,
        )
    }

    #[test]
    fn reads_and_writes_run_at_local_quorum() {
        assert_eq!(levels(Stmt::Read), (Consistency::LocalQuorum, None));
        assert_eq!(levels(Stmt::Write), (Consistency::LocalQuorum, None));
    }

    #[test]
    fn an_lwt_runs_paxos_at_local_serial_and_commits_at_local_quorum() {
        assert_eq!(
            levels(Stmt::Lwt),
            (Consistency::LocalQuorum, Some(Consistency::LocalSerial))
        );
    }

    #[test]
    fn a_serial_read_runs_at_local_serial() {
        assert_eq!(levels(Stmt::SerialRead), (Consistency::LocalSerial, None));
    }

    #[test]
    fn the_all_kinds_run_at_all() {
        assert_eq!(levels(Stmt::ReadAll), (Consistency::All, None));
        assert_eq!(levels(Stmt::WriteAll), (Consistency::All, None));
        assert_eq!(
            levels(Stmt::LwtAll),
            (Consistency::All, Some(Consistency::LocalSerial))
        );
    }

    #[test]
    fn a_write_all_has_no_condition_and_an_lwt_all_has_one() {
        let plain = "UPDATE ks.t SET a = ? WHERE pk = ?";
        let conditional = "UPDATE ks.t SET a = ? WHERE pk = ? IF a = ?";
        assert_eq!(shape_error(Stmt::WriteAll, plain), None);
        assert!(shape_error(Stmt::WriteAll, conditional).is_some());
        assert_eq!(shape_error(Stmt::LwtAll, conditional), None);
        assert!(shape_error(Stmt::LwtAll, plain).is_some());
    }

    #[test]
    fn a_read_all_must_be_a_select_of_a_replicated_table() {
        assert_eq!(
            shape_error(Stmt::ReadAll, "SELECT a FROM ks.t WHERE pk = ?"),
            None
        );
        assert!(shape_error(Stmt::ReadAll, "SELECT a FROM system.local").is_some());
        assert!(shape_error(Stmt::ReadAll, "DELETE FROM ks.t WHERE pk = ?").is_some());
    }

    fn paged_levels(kind: Stmt) -> (Consistency, Option<Consistency>) {
        let built = params_paged(kind, QueryValues::SimpleValues(vec![]), 10, None);
        (
            built.query_params.consistency,
            built.query_params.serial_consistency,
        )
    }

    #[test]
    fn a_page_of_a_read_has_the_level_of_its_kind() {
        for kind in [
            Stmt::Read,
            Stmt::SerialRead,
            Stmt::ReadAll,
            Stmt::SystemRead,
        ] {
            assert_eq!(paged_levels(kind), levels(kind), "{kind:?}");
        }
    }

    #[test]
    fn a_page_has_its_size_and_its_paging_state() {
        let first = params_paged(Stmt::Read, QueryValues::SimpleValues(vec![]), 25, None);
        assert_eq!(first.query_params.page_size, Some(25));
        assert_eq!(first.query_params.paging_state, None);
        let state = cdrs_tokio::types::CBytes::new(vec![1, 2, 3]);
        let next = params_paged(
            Stmt::Read,
            QueryValues::SimpleValues(vec![]),
            25,
            Some(state.clone()),
        );
        assert_eq!(next.query_params.page_size, Some(25));
        assert_eq!(next.query_params.paging_state, Some(state));
    }

    #[test]
    fn only_a_read_can_be_paged() {
        for kind in [
            Stmt::Read,
            Stmt::SerialRead,
            Stmt::ReadAll,
            Stmt::SystemRead,
        ] {
            assert!(kind.is_read(), "{kind:?}");
        }
        for kind in [
            Stmt::Write,
            Stmt::Lwt,
            Stmt::WriteAll,
            Stmt::LwtAll,
            Stmt::Ddl,
        ] {
            assert!(!kind.is_read(), "{kind:?}");
        }
    }

    #[test]
    fn ddl_and_system_reads_run_at_one() {
        assert_eq!(levels(Stmt::Ddl), (Consistency::One, None));
        assert_eq!(levels(Stmt::SystemRead), (Consistency::One, None));
    }

    #[test]
    fn params_keep_the_values() {
        let values = QueryValues::SimpleValues(vec![1_i32.into()]);
        let built = params(Stmt::Write, values.clone());
        assert_eq!(built.query_params.values, Some(values));
    }

    /// A node that is bootstrapping refuses a read before it contacts a
    /// replica. A one-node cluster cannot produce that error. On one node,
    /// cdrs-tokio 9.1.0 returns the Unavailable error itself, where 9.0.2
    /// returned [`super::NO_NODES`]. A read that timed out is transient too
    /// (#1624). A read that a replica failed is not, and no write is.
    #[test]
    fn only_a_read_that_no_replica_ran_or_that_timed_out_is_transient() {
        use super::FromDbError as _;
        use crate::test_hooks::read_error;
        use cdrs_tokio::consistency::Consistency;
        use cdrs_tokio::error::Error;
        use cdrs_tokio::frame::message_error::{ErrorBody, ErrorType, UnavailableError};
        use extenddb_storage::error::StorageError;

        let refused = |ty| Error::Server {
            body: ErrorBody {
                message: String::new(),
                ty,
            },
            addr: std::net::SocketAddr::from(([127, 0, 0, 1], 9042)),
        };
        let unavailable = || {
            refused(ErrorType::Unavailable(UnavailableError {
                cl: Consistency::LocalQuorum,
                required: 3,
                alive: 2,
            }))
        };
        let no_nodes = || Error::General(super::NO_NODES.to_owned());
        for (kind, error, transient) in [
            (Stmt::Read, unavailable(), true),
            (Stmt::Write, unavailable(), false),
            (Stmt::Read, refused(ErrorType::IsBootstrapping), true),
            (Stmt::Write, refused(ErrorType::IsBootstrapping), false),
            (Stmt::Read, no_nodes(), true),
            (Stmt::Write, no_nodes(), false),
            (Stmt::Read, read_error(0x1200), true),
            (Stmt::SerialRead, read_error(0x1200), true),
            (Stmt::Lwt, read_error(0x1200), false),
            (Stmt::Read, read_error(0x1300), false),
            (
                Stmt::Read,
                Error::General("No active connections".to_owned()),
                false,
            ),
        ] {
            let mapped = StorageError::from_driver(String::new(), kind, &error);
            let found = matches!(mapped, StorageError::Transient(_));
            assert_eq!(found, transient, "{kind:?}: {error}");
        }
    }

    #[test]
    fn a_batch_runs_at_local_quorum_and_local_serial() {
        let built = batch()
            .add_query(
                "INSERT INTO ks.t (id) VALUES (1)",
                QueryValues::SimpleValues(vec![]),
            )
            .build()
            .expect("a batch");
        assert_eq!(built.request.consistency, Consistency::LocalQuorum);
        assert_eq!(
            built.request.serial_consistency,
            Some(Consistency::LocalSerial)
        );
    }
}
