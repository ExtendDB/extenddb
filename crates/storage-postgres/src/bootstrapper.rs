// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PostgreSQL` implementation of `Bootstrapper`.
//!
//! Handles `CREATE DATABASE`, schema migrations, user provisioning, and
//! teardown using PostgreSQL-specific DDL. Connection pools are created
//! lazily as needed during the bootstrap sequence.

use async_trait::async_trait;
use extenddb_storage::bootstrapper::{
    AdminBootstrapResult, BootstrapConfig, Bootstrapper,
    helpers::{
        check_conflict, check_conflict_redacted, extract_arg, generate_account_id,
        generate_encryption_key, generate_random_password, hash_password_async,
    },
};
use extenddb_storage::management_store::{OpError, OpResult};
use extenddb_storage::migrations::{AdminRole, Target};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::sync::OnceCell;

/// Utilities for bootstrapping a `PostgreSQL` backend store.
///
/// Holds the bootstrap configuration and lazily-created connection pools.
/// The admin pool connects to the `postgres` database for DDL operations
/// and is created lazily on first use. Commands that only need the catalog
/// database (e.g. `migrate`) never open an admin connection.
pub struct PostgresBootstrapper {
    config: BootstrapConfig,
    admin_pool: OnceCell<PgPool>,
    /// The host or port came from the connection string's query after a
    /// password key, so messages name them without their values.
    endpoint_hidden: crate::connect_options::AfterPassword,
}

impl PostgresBootstrapper {
    /// Create a new bootstrapper. The admin pool is created lazily on
    /// first use, so this constructor never opens a database connection.
    #[must_use]
    pub fn new(config: BootstrapConfig) -> Self {
        Self {
            config,
            admin_pool: OnceCell::new(),
            endpoint_hidden: crate::connect_options::AfterPassword::default(),
        }
    }

    /// Connect to the `postgres` database as the admin user eagerly.
    /// Equivalent to `new()` followed by an immediate admin pool init.
    pub async fn connect(config: BootstrapConfig) -> OpResult<Self> {
        let store = Self::new(config);
        // Force admin pool creation to fail fast on connection errors.
        store.admin_pool().await?;
        Ok(store)
    }

    /// Get or create the admin pool (connects to the `postgres` database).
    async fn admin_pool(&self) -> OpResult<&PgPool> {
        self.admin_pool
            .get_or_try_init(|| async {
                PgPoolOptions::new()
                    .max_connections(1)
                    .connect_with(admin_connect_options(&self.config))
                    .await
                    .map_err(|e| OpError::Internal(admin_connect_error(self, &e)))
            })
            .await
    }

    /// Build `PgConnectOptions` for the application user connecting to a named database.
    fn app_connect_opts(&self, database: &str) -> PgConnectOptions {
        PgConnectOptions::new()
            .host(&self.config.host)
            .port(self.config.port)
            .username(&self.config.app_user)
            .password(&self.config.app_password)
            .database(database)
    }

    /// Build the connection URL for the application user and a named database.
    ///
    /// URL-encodes all components to handle special characters:
    /// - Unix socket paths (e.g., `/var/run/postgresql` → `%2Fvar%2Frun%2Fpostgresql`)
    /// - Passwords with special chars (e.g., `pass@word` → `pass%40word`)
    /// - Database names with special chars
    ///
    /// `PostgreSQL`'s libpq automatically decodes percent-encoded values per RFC 3986.
    ///
    /// An IPv6 literal such as `[::1]` is written as it is: the brackets are
    /// URL syntax, and an encoded `%5B%3A%3A1%5D` is a name no resolver finds.
    /// An address without brackets (`::1`, from `--pg-host` or a `host` query
    /// parameter) is put in brackets, for the same reason.
    fn app_connection_url(&self, database: &str) -> String {
        let host = &self.config.host;
        let host_encoded = if is_ipv6_literal(host) {
            std::borrow::Cow::Borrowed(host.as_str())
        } else if host.parse::<std::net::Ipv6Addr>().is_ok() {
            std::borrow::Cow::Owned(format!("[{host}]"))
        } else {
            urlencoding::encode(host)
        };
        let user_encoded = urlencoding::encode(&self.config.app_user);
        let pass_encoded = urlencoding::encode(&self.config.app_password);
        let db_encoded = urlencoding::encode(database);

        format!(
            "postgresql://{}:{}@{}:{}/{}",
            user_encoded, pass_encoded, host_encoded, self.config.port, db_encoded,
        )
    }

    /// Open a one-shot pool to the given database as the application user.
    async fn app_pool(&self, database: &str) -> OpResult<PgPool> {
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(self.app_connect_opts(database))
            .await
            .map_err(|e| OpError::Internal(format!("Cannot connect to {database}: {e}")))
    }

    /// Return the catalog connection URL (for config file generation).
    pub fn catalog_connection_url(&self) -> String {
        self.app_connection_url(&self.config.catalog_db)
    }
}

#[async_trait]
impl Bootstrapper for PostgresBootstrapper {
    async fn ensure_app_user(&self) -> OpResult<()> {
        let user = &self.config.app_user;
        let password = &self.config.app_password;
        let admin = self.admin_pool().await?;

        println!("--- Ensuring application user '{user}' exists...");
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname = $1)")
                .bind(user)
                .fetch_one(admin)
                .await
                .map_err(|e| OpError::Internal(format!("Check user exists: {e}")))?;

        if exists {
            println!("    User '{user}' already exists.");
            return Ok(());
        }

        // CREATE ROLE doesn't support parameterized passwords, so we use format!.
        // Strict allowlist prevents SQL injection via backslash, NUL, semicolon, newline.
        if !password
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.,!@#$%^&*()+=~` ".contains(c))
        {
            return Err(OpError::Validation(
                "Application password contains disallowed characters. \
                 Only ASCII letters, digits, and -_.,!@#$%^&*()+=~` space are permitted."
                    .to_owned(),
            ));
        }
        let sql = format!("CREATE USER \"{user}\" WITH PASSWORD '{password}'");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(admin)
            .await
            .map_err(|e| OpError::Internal(format!("Create user: {e}")))?;
        println!("    Created user '{user}'.");
        Ok(())
    }

    async fn grant_app_role_to_admin(&self) -> OpResult<()> {
        let admin = self.admin_pool().await?;
        if self.config.admin_user == self.config.app_user {
            return Ok(());
        }
        let grant_sql = format!(
            "GRANT \"{}\" TO \"{}\"",
            self.config.app_user, self.config.admin_user
        );
        sqlx::query(sqlx::AssertSqlSafe(grant_sql))
            .execute(admin)
            .await
            .map_err(|e| {
                OpError::Internal(format!(
                    "Cannot grant {} to {}: {e}",
                    self.config.app_user, self.config.admin_user
                ))
            })?;
        Ok(())
    }

    async fn create_catalog_db(&self) -> OpResult<()> {
        create_database(
            self.admin_pool().await?,
            &self.config.catalog_db,
            &self.config.app_user,
        )
        .await
    }

    async fn create_data_db(&self) -> OpResult<()> {
        create_database(
            self.admin_pool().await?,
            &self.config.data_db,
            &self.config.app_user,
        )
        .await
    }

    async fn record_data_connection(&self) -> OpResult<()> {
        let pool = self.app_pool(&self.config.catalog_db).await?;
        let data_conn = self.app_connection_url(&self.config.data_db);

        println!("--- Recording data database connection in catalog...");
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('data_database_connection_string', $1) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(&data_conn)
        .execute(&pool)
        .await
        .map_err(|e| OpError::Internal(format!("Record data connection: {e}")))?;

        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('data_database_name', $1) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(&self.config.data_db)
        .execute(&pool)
        .await
        .map_err(|e| OpError::Internal(format!("Record data db name: {e}")))?;

        Ok(())
    }

    async fn bootstrap_encryption_key(&self) -> OpResult<()> {
        let pool = self.app_pool(&self.config.catalog_db).await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM settings WHERE key = 'encryption_key')",
        )
        .fetch_one(&pool)
        .await
        .map_err(|e| OpError::Internal(format!("Check encryption key: {e}")))?;

        if exists {
            println!("--- Encryption key already exists, skipping.");
            return Ok(());
        }

        println!("--- Generating AES-256-GCM encryption key...");
        let key_b64 = generate_encryption_key().map_err(OpError::Internal)?;

        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('encryption_key', $1) \
             ON CONFLICT (key) DO NOTHING",
        )
        .bind(&key_b64)
        .execute(&pool)
        .await
        .map_err(|e| OpError::Internal(format!("Store encryption key: {e}")))?;

        println!("    Encryption key stored.");
        Ok(())
    }

    async fn bootstrap_default_account(&self) -> OpResult<()> {
        let pool = self.app_pool(&self.config.catalog_db).await?;
        // Reuse the existing account when already bootstrapped, otherwise create
        // the single default account. Either way, record its id as the canonical
        // default account so callers never infer it from list ordering. The
        // settings write is idempotent, so it also backfills the marker for
        // catalogs bootstrapped before it existed.
        let account_id: String =
            match sqlx::query_scalar("SELECT account_id FROM accounts ORDER BY account_id LIMIT 1")
                .fetch_optional(&pool)
                .await
                .map_err(|e| OpError::Internal(format!("Check accounts: {e}")))?
            {
                Some(id) => {
                    println!("--- Default account already exists, skipping.");
                    id
                }
                None => {
                    let id = generate_account_id();
                    println!("--- Creating default account '{id}'...");
                    sqlx::query(
                        "INSERT INTO accounts (account_id, account_name) VALUES ($1, $2) \
                     ON CONFLICT (account_id) DO NOTHING",
                    )
                    .bind(&id)
                    .bind("default")
                    .execute(&pool)
                    .await
                    .map_err(|e| OpError::Internal(format!("Create account: {e}")))?;
                    println!("    Account ID: {id}");
                    id
                }
            };
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('default_account_id', $1) \
             ON CONFLICT (key) DO NOTHING",
        )
        .bind(&account_id)
        .execute(&pool)
        .await
        .map_err(|e| OpError::Internal(format!("Record default account id: {e}")))?;
        Ok(())
    }

    async fn bootstrap_admin_user(
        &self,
        env_user: Option<&str>,
        env_password: Option<&str>,
    ) -> OpResult<AdminBootstrapResult> {
        let pool = self.app_pool(&self.config.catalog_db).await?;
        let admin_name = env_user.unwrap_or("admin");

        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_users WHERE admin_name = $1)")
                .bind(admin_name)
                .fetch_one(&pool)
                .await
                .map_err(|e| OpError::Internal(format!("Check admin user: {e}")))?;

        if exists {
            println!("--- Admin user '{admin_name}' already exists, skipping.");
            return Ok(AdminBootstrapResult {
                username: admin_name.to_owned(),
                generated_password: None,
                already_existed: true,
                from_env: false,
            });
        }

        println!("--- Creating admin user '{admin_name}'...");
        let (password, from_env) = match env_password {
            Some(p) => (p.to_owned(), true),
            None => (generate_random_password(), false),
        };
        let hash = hash_password_async(password.clone()).await?;

        sqlx::query(
            "INSERT INTO admin_users (admin_name, password_hash) VALUES ($1, $2) \
             ON CONFLICT (admin_name) DO NOTHING",
        )
        .bind(admin_name)
        .bind(&hash)
        .execute(&pool)
        .await
        .map_err(|e| OpError::Internal(format!("Create admin user: {e}")))?;

        Ok(AdminBootstrapResult {
            username: admin_name.to_owned(),
            generated_password: if from_env { None } else { Some(password) },
            already_existed: false,
            from_env,
        })
    }

    async fn has_admin_user(&self) -> OpResult<bool> {
        let pool = self.app_pool(&self.config.catalog_db).await?;
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_users)")
            .fetch_one(&pool)
            .await
            .map_err(|e| OpError::Internal(format!("Check admin users: {e}")))
    }

    async fn list_table_names(&self) -> OpResult<Vec<String>> {
        let Ok(pool) = self.app_pool(&self.config.catalog_db).await else {
            return Ok(Vec::new());
        };
        let tables: Vec<(String,)> =
            sqlx::query_as("SELECT table_name FROM tables ORDER BY table_name")
                .fetch_all(&pool)
                .await
                .unwrap_or_default();
        Ok(tables.into_iter().map(|(n,)| n).collect())
    }

    async fn get_data_db_name(&self) -> OpResult<Option<String>> {
        let Ok(pool) = self.app_pool(&self.config.catalog_db).await else {
            return Ok(None);
        };
        let row = sqlx::query_as::<_, (String,)>(
            "SELECT value FROM settings WHERE key = 'data_database_name'",
        )
        .fetch_optional(&pool)
        .await
        .unwrap_or(None);
        Ok(row.map(|(v,)| v))
    }

    async fn drop_databases(&self, data_db: &str) -> OpResult<()> {
        let admin = self.admin_pool().await?;
        if !data_db.is_empty() {
            println!("--- Dropping data database '{data_db}'...");
            let sql = format!("DROP DATABASE IF EXISTS \"{data_db}\"");
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(admin)
                .await
                .map_err(|e| OpError::Internal(format!("Drop data database: {e}")))?;
        }

        let catalog = &self.config.catalog_db;
        println!("--- Dropping catalog database '{catalog}'...");
        let sql = format!("DROP DATABASE IF EXISTS \"{catalog}\"");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(admin)
            .await
            .map_err(|e| OpError::Internal(format!("Drop catalog database: {e}")))?;

        Ok(())
    }

    fn catalog_database_name(&self) -> String {
        self.config.catalog_db.clone()
    }

    fn endpoint_info(&self) -> String {
        shown_endpoint(self)
    }

    fn catalog_connection_url(&self) -> String {
        self.app_connection_url(&self.config.catalog_db)
    }

    /// The catalog's and the data database's connection strings, the data
    /// database's name and the admin role, as this bootstrapper resolved
    /// them; migration 1 records the data database's rows.
    fn init_target(&self) -> Target {
        Target {
            location: self.catalog_connection_url(),
            data_store: Some(self.config.data_db.clone()),
            admin: Some(AdminRole {
                user: self.config.admin_user.clone(),
                password: self.config.admin_password.clone(),
            }),
            data_connection: Some(self.app_connection_url(&self.config.data_db)),
            ..Target::default()
        }
    }

    fn generate_backend_config_section(&self) -> String {
        format!(
            r#"[storage.postgres]
connection_string = "{}"
# pool_size = 20                 # Max connections for data operations (default 20, min 10)
# catalog_pool_size =            # Max connections for management/catalog ops (defaults to pool_size, min 10)"#,
            self.catalog_connection_url()
        )
    }
}

// ── Helpers ────────────────────────────────────────────────────────────

/// Create a database, aborting if it already exists.
async fn create_database(pool: &PgPool, name: &str, owner: &str) -> OpResult<()> {
    println!("--- Creating database '{name}'...");
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(name)
            .fetch_one(pool)
            .await
            .map_err(|e| OpError::Internal(format!("Check database exists: {e}")))?;

    if exists {
        return Err(OpError::AlreadyExists(format!(
            "Database '{name}' already exists. Run 'destroy' first, then re-run 'init'."
        )));
    }

    // CREATE DATABASE doesn't support parameterized names.
    let sql = format!("CREATE DATABASE \"{name}\" OWNER \"{owner}\"");
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .map_err(|e| OpError::Internal(format!("Create database '{name}': {e}")))?;
    println!("    Created.");
    Ok(())
}

impl PostgresBootstrapper {
    /// Create a bootstrapper from config file and CLI args. Parses
    /// Postgres-specific arguments and merges with config.
    pub async fn from_config(
        config_path: &str,
        cli_args: &[String],
    ) -> Result<Self, extenddb_storage::error::StorageError> {
        use extenddb_storage::error::StorageError;

        // Extract Postgres-specific CLI args
        let pg_host = extract_arg(cli_args, "--pg-host");
        let pg_port = extract_arg(cli_args, "--pg-port").and_then(|s| s.parse().ok());
        let pg_user = extract_arg(cli_args, "--pg-user");
        let pg_pass = extract_arg(cli_args, "--pg-pass");
        let data_db = extract_arg(cli_args, "--data-db");
        let catalog_db = extract_arg(cli_args, "--catalog-db");
        let extenddb_user = extract_arg(cli_args, "--extenddb-user");
        let extenddb_pass = extract_arg(cli_args, "--extenddb-pass");

        let mut endpoint_hidden = crate::connect_options::AfterPassword::default();
        // Load config file if it exists
        let (host, port, user, password, catalog_db_name) = if std::path::Path::new(config_path)
            .exists()
        {
            println!("--- Loading defaults from {config_path}");

            // Parse connection string from config
            let config_content = std::fs::read_to_string(config_path)
                .map_err(|e| StorageError::Internal(format!("Failed to read config: {e}")))?;
            let app_config = extenddb_storage::config::redact::parse_toml(&config_content)
                .map_err(|e| StorageError::Internal(format!("Failed to parse config: {e}")))?;

            let conn_str = app_config
                .get("storage")
                .and_then(|s| s.get("postgres"))
                .and_then(|p| p.get("connection_string"))
                .and_then(|c| c.as_str())
                .ok_or_else(|| {
                    StorageError::Internal("Missing storage.postgres.connection_string".into())
                })?;

            let parts = crate::config::parse_connection_string(conn_str)
                .map_err(|e| StorageError::Internal(format!("Invalid connection string: {e}")))?;
            // `init` and `destroy` build their connections from the parts, and
            // `init` writes the string back: a query option the parts cannot
            // carry (`sslmode`, `sslrootcert`, ...) would be dropped unseen.
            crate::config::refuse_uncarried_options(conn_str)
                .map_err(|e| StorageError::Internal(format!("Invalid connection string: {e}")))?;

            // Check for conflicts between CLI args and config values
            endpoint_hidden = crate::connect_options::endpoint_after_password(conn_str);
            if endpoint_hidden.host {
                check_conflict_redacted(pg_host.as_ref(), &parts.host, "--pg-host")?;
            } else {
                check_conflict(pg_host.as_ref(), &parts.host, "--pg-host")?;
            }
            if endpoint_hidden.port {
                check_conflict_redacted(pg_port.as_ref(), &parts.port, "--pg-port")?;
            } else {
                check_conflict(pg_port.as_ref(), &parts.port, "--pg-port")?;
            }
            check_conflict(extenddb_user.as_ref(), &parts.user, "--extenddb-user")?;
            check_conflict_redacted(extenddb_pass.as_ref(), &parts.password, "--extenddb-pass")?;

            if let Some(ref cli_catalog) = catalog_db
                && cli_catalog != &parts.database
            {
                return Err(StorageError::Internal(format!(
                    "--catalog-db '{}' conflicts with config file catalog database '{}'",
                    cli_catalog, parts.database
                )));
            }

            (
                parts.host,
                parts.port,
                parts.user,
                parts.password,
                parts.database,
            )
        } else {
            // No config file - use defaults
            (
                "localhost".to_string(),
                5432,
                "extenddb".to_string(),
                "extenddb-local-dev".to_string(),
                "extenddb_catalog".to_string(),
            )
        };

        // CLI args override config (or use config values if no CLI arg provided)
        // A value given on the command line is the one used, and is shown.
        endpoint_hidden.host &= pg_host.is_none();
        endpoint_hidden.port &= pg_port.is_none();
        let resolved_host = pg_host.unwrap_or(host);
        let resolved_port = pg_port.unwrap_or(port);
        let resolved_admin_user = pg_user
            .unwrap_or_else(|| std::env::var("USER").unwrap_or_else(|_| "postgres".to_owned()));
        let resolved_catalog_db = catalog_db.unwrap_or(catalog_db_name);
        let explicit_data_db = data_db.is_some();
        let final_data_db = data_db.unwrap_or_else(|| derive_data_db_name(&resolved_catalog_db));
        let resolved_app_user = extenddb_user.unwrap_or(user);
        let resolved_app_password = extenddb_pass.unwrap_or(password);

        let config = BootstrapConfig {
            host: resolved_host,
            port: resolved_port,
            admin_user: resolved_admin_user,
            admin_password: pg_pass,
            app_user: resolved_app_user,
            app_password: resolved_app_password,
            catalog_db: resolved_catalog_db,
            data_db: final_data_db,
        };

        // The message alone: `{e:?}` here nested the variant name into the text
        // (`Internal("Cannot connect as admin: ...")`), and the CLI wrapped it again.
        let op_message = |e: OpError| match e {
            OpError::Validation(m)
            | OpError::AlreadyExists(m)
            | OpError::NotFound(m)
            | OpError::HasDependents(m)
            | OpError::Internal(m)
            | OpError::Database { message: m, .. } => m,
        };
        let mut store = Self::new(config);
        store.endpoint_hidden = endpoint_hidden;
        store
            .admin_pool()
            .await
            .map_err(|e| StorageError::Internal(op_message(e)))?;
        // An existing catalog knows its data database: `init` stores the name
        // in its settings. Without `--data-db`, that name wins over the
        // `<catalog-db>` minus `_catalog` derivation, so `migrate` and the
        // other commands reach the data database of a deployment that was
        // initialised with another name. A catalog without the setting (or no
        // catalog yet, as during `init`) keeps the derivation.
        if !explicit_data_db
            && let Some(stored) = store
                .get_data_db_name()
                .await
                .map_err(|e| StorageError::Internal(op_message(e)))?
            && stored != store.config.data_db
        {
            println!(
                "--- Data database '{stored}' (recorded in the catalog's settings; the derived \
                 name would have been '{}')",
                store.config.data_db
            );
            store.config.data_db = stored;
        }
        Ok(store)
    }
}

/// The data database name `init` uses when `--data-db` is not given:
/// `<catalog-db>` without its `_catalog` suffix.
pub(crate) fn derive_data_db_name(catalog_db: &str) -> String {
    catalog_db
        .strip_suffix("_catalog")
        .unwrap_or(catalog_db)
        .to_owned()
}

/// The options of the admin connection, which runs `CREATE USER ... WITH
/// PASSWORD '...'`. Statement logging is off: sqlx logs the text of a
/// statement at its slow-statement threshold (a warning after one second), and
/// that text holds the application role's password.
fn admin_connect_options(config: &BootstrapConfig) -> PgConnectOptions {
    use sqlx::ConnectOptions as _;
    let opts = PgConnectOptions::new()
        .host(&config.host)
        .port(config.port)
        .username(&config.admin_user)
        .database("postgres")
        .disable_statement_logging();
    match config.admin_password {
        Some(ref pass) => opts.password(pass),
        None => opts,
    }
}

/// One line naming the role and server the admin connection tried, and what
/// to pass instead. When `--pg-user` is absent the role defaults to `$USER`,
/// which is rarely a PostgreSQL role with a password, so the hint matters.
fn admin_connect_error(store: &PostgresBootstrapper, e: &sqlx::Error) -> String {
    format!(
        "Cannot connect to PostgreSQL at {} as admin user \"{}\": {e}. Pass the admin role \
         with --pg-user <role> and its password in the EXTENDDB_PG_PASSWORD environment \
         variable.",
        shown_endpoint(store),
        store.config.admin_user
    )
}

/// `host:port`, with words in place of a part that may be part of a
/// password.
fn shown_endpoint(store: &PostgresBootstrapper) -> String {
    const WHY: &str = "not shown, since the query of the connection string gives";
    let (host, port) = (&store.config.host, store.config.port);
    match (store.endpoint_hidden.host, store.endpoint_hidden.port) {
        (false, false) => format!("{host}:{port}"),
        (true, true) => format!(
            "the host and port of the connection string ({WHY} them after the password \
             parameter)"
        ),
        (true, false) => format!(
            "the host of the connection string ({WHY} it after the password parameter) and \
             port {port}"
        ),
        (false, true) => format!(
            "host {host} and the port of the connection string ({WHY} it after the password \
             parameter)"
        ),
    }
}

/// `host` is an IPv6 address in brackets, as the URL parser hands it over.
fn is_ipv6_literal(host: &str) -> bool {
    host.strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .is_some_and(|h| h.parse::<std::net::Ipv6Addr>().is_ok())
}

#[cfg(test)]
mod tests {
    /// The URL `init` writes for an IPv6 host reads back to the same host,
    /// port, user, password and database, and so does one for a socket path.
    #[test]
    fn the_app_connection_url_reads_back_for_an_ipv6_host_and_a_socket() {
        for host in [
            "[::1]",
            "[2001:db8::7]",
            "/var/run/postgresql",
            "db.example",
        ] {
            let bootstrapper = PostgresBootstrapper::new(BootstrapConfig {
                host: host.to_owned(),
                port: 5433,
                admin_user: "postgres".to_owned(),
                admin_password: None,
                app_user: "app user".to_owned(),
                app_password: "p@ss:w/rd?#x".to_owned(),
                catalog_db: "cat".to_owned(),
                data_db: "data".to_owned(),
            });
            let url = bootstrapper.app_connection_url("cat");
            let parts = crate::config::parse_connection_string(&url).expect("must read back");
            assert_eq!(parts.host, host, "{url}");
            assert_eq!(parts.port, 5433, "{url}");
            assert_eq!(parts.user, "app user", "{url}");
            assert_eq!(parts.password, "p@ss:w/rd?#x", "{url}");
            assert_eq!(parts.database, "cat", "{url}");
            let theirs: sqlx::postgres::PgConnectOptions = url.parse().expect("sqlx reads it");
            assert_eq!(theirs.get_port(), 5433, "{url}");
        }
        assert!(!super::is_ipv6_literal("[not-an-address]"));
        assert!(!super::is_ipv6_literal("::1"));
    }

    /// An IPv6 address without brackets is written in brackets, so the URL
    /// reads back to the same address.
    #[test]
    fn the_app_connection_url_brackets_an_ipv6_address_given_without_brackets() {
        // The URL parser writes an address in its short form.
        for (host, shown) in [
            ("::1", "[::1]"),
            ("2001:db8::7", "[2001:db8::7]"),
            ("0:0:0:0:0:0:0:1", "[::1]"),
        ] {
            let bootstrapper = PostgresBootstrapper::new(BootstrapConfig {
                host: host.to_owned(),
                port: 5433,
                admin_user: "postgres".to_owned(),
                admin_password: None,
                app_user: "app".to_owned(),
                app_password: "Zq7made-up".to_owned(),
                catalog_db: "cat".to_owned(),
                data_db: "data".to_owned(),
            });
            let url = bootstrapper.app_connection_url("cat");
            assert!(url.contains(&format!("@[{host}]:5433/")), "{url}");
            let parts = crate::config::parse_connection_string(&url).expect("must read back");
            assert_eq!(parts.host, shown, "{url}");
            assert_eq!(parts.port, 5433, "{url}");
            let theirs: sqlx::postgres::PgConnectOptions = url.parse().expect("sqlx reads it");
            assert_eq!(theirs.get_port(), 5433, "{url}");
        }
        // Control: a name that only looks like an address is still encoded.
        let bootstrapper = PostgresBootstrapper::new(BootstrapConfig {
            host: "::1.example".to_owned(),
            port: 5433,
            admin_user: "postgres".to_owned(),
            admin_password: None,
            app_user: "app".to_owned(),
            app_password: "Zq7made-up".to_owned(),
            catalog_db: "cat".to_owned(),
            data_db: "data".to_owned(),
        });
        assert!(
            bootstrapper
                .app_connection_url("cat")
                .contains("%3A%3A1.example"),
            "a non-address host must stay encoded"
        );
    }

    /// sqlx logs a statement it ran slowly with its text, and the admin
    /// connection runs `CREATE USER ... WITH PASSWORD '...'`.
    #[test]
    fn the_admin_connection_does_not_log_statements() {
        let config = BootstrapConfig {
            host: "h".to_owned(),
            port: 5432,
            admin_user: "postgres".to_owned(),
            admin_password: Some("sentinel-secret-1441".to_owned()),
            app_user: "app".to_owned(),
            app_password: "sentinel-secret-1441".to_owned(),
            catalog_db: "catalog".to_owned(),
            data_db: "data".to_owned(),
        };
        let shown = format!("{:?}", super::admin_connect_options(&config));
        // The Debug text holds the password, so the message must not print it.
        assert!(
            shown.contains("statements_level: Off, slow_statements_level: Off"),
            "the admin connection still logs statements"
        );
    }

    use super::*;
    use extenddb_storage::bootstrapper::BootstrapConfig;

    /// `extenddb migrate`/`init`/`destroy` print this error as the whole
    /// reason they stopped (it used to read
    /// `Internal("Internal(\"Cannot connect as admin: ...\")")`).
    #[tokio::test]
    async fn an_admin_connection_failure_is_one_plain_line_naming_the_user() {
        // Port 1 on loopback: nothing listens, so the connect fails at once.
        let args: Vec<String> = [
            "extenddb",
            "migrate",
            "--pg-host",
            "127.0.0.1",
            "--pg-port",
            "1",
            "--pg-user",
            "someadmin",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let Err(err) = PostgresBootstrapper::from_config("/nonexistent/extenddb.toml", &args).await
        else {
            panic!("connecting to 127.0.0.1:1 succeeded");
        };
        let extenddb_storage::error::StorageError::Internal(msg) = &err else {
            panic!("unexpected error variant: {err:?}");
        };
        assert!(!msg.contains("Internal("), "{msg}");
        assert!(!msg.contains('\n'), "{msg}");
        assert!(
            msg.starts_with(
                "Cannot connect to PostgreSQL at 127.0.0.1:1 as admin user \"someadmin\": "
            ),
            "{msg}"
        );
        assert!(msg.contains("--pg-user"), "{msg}");
        assert!(msg.contains("EXTENDDB_PG_PASSWORD"), "{msg}");
    }
    #[test]
    fn test_connection_url_tcp_host() {
        let config = BootstrapConfig {
            host: "localhost".to_string(),
            port: 5432,
            admin_user: "postgres".to_string(),
            admin_password: None,
            app_user: "extenddb".to_string(),
            app_password: "testpass".to_string(),
            catalog_db: "extenddb_catalog".to_string(),
            data_db: "extenddb".to_string(),
        };
        let bootstrapper = PostgresBootstrapper::new(config);
        let url = bootstrapper.catalog_connection_url();

        assert_eq!(
            url,
            "postgresql://extenddb:testpass@localhost:5432/extenddb_catalog"
        );
    }

    #[test]
    fn test_connection_url_unix_socket() {
        let config = BootstrapConfig {
            host: "/var/run/postgresql".to_string(),
            port: 5432,
            admin_user: "postgres".to_string(),
            admin_password: None,
            app_user: "extenddb".to_string(),
            app_password: "testpass".to_string(),
            catalog_db: "extenddb_catalog".to_string(),
            data_db: "extenddb".to_string(),
        };
        let bootstrapper = PostgresBootstrapper::new(config);
        let url = bootstrapper.catalog_connection_url();

        assert_eq!(
            url,
            "postgresql://extenddb:testpass@%2Fvar%2Frun%2Fpostgresql:5432/extenddb_catalog"
        );
    }

    #[test]
    fn test_connection_url_password_with_special_chars() {
        let config = BootstrapConfig {
            host: "localhost".to_string(),
            port: 5432,
            admin_user: "postgres".to_string(),
            admin_password: None,
            app_user: "extenddb".to_string(),
            app_password: "pass@word:with/special".to_string(),
            catalog_db: "extenddb_catalog".to_string(),
            data_db: "extenddb".to_string(),
        };
        let bootstrapper = PostgresBootstrapper::new(config);
        let url = bootstrapper.catalog_connection_url();

        assert_eq!(
            url,
            "postgresql://extenddb:pass%40word%3Awith%2Fspecial@localhost:5432/extenddb_catalog"
        );
    }

    #[tokio::test]
    async fn test_connection_url_round_trip_tcp() {
        let config = BootstrapConfig {
            host: "localhost".to_string(),
            port: 5432,
            admin_user: "postgres".to_string(),
            admin_password: None,
            app_user: "extenddb".to_string(),
            app_password: "testpass".to_string(),
            catalog_db: "extenddb_catalog".to_string(),
            data_db: "extenddb".to_string(),
        };
        let bootstrapper = PostgresBootstrapper::new(config);
        let url = bootstrapper.catalog_connection_url();

        // Should parse without error
        let opts = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .expect("Generated URL should parse");

        // Verify parsed values match original config
        assert_eq!(opts.get_host(), "localhost");
        assert_eq!(opts.get_port(), 5432);
        assert_eq!(opts.get_username(), "extenddb");
        assert_eq!(opts.get_database().unwrap(), "extenddb_catalog");
    }

    #[tokio::test]
    async fn test_connection_url_round_trip_unix_socket() {
        let config = BootstrapConfig {
            host: "/var/run/postgresql".to_string(),
            port: 5432,
            admin_user: "postgres".to_string(),
            admin_password: None,
            app_user: "extenddb".to_string(),
            app_password: "testpass".to_string(),
            catalog_db: "extenddb_catalog".to_string(),
            data_db: "extenddb".to_string(),
        };
        let bootstrapper = PostgresBootstrapper::new(config);
        let url = bootstrapper.catalog_connection_url();

        // Should parse without error - this is the key test
        let opts = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .expect("Generated URL should parse");

        // Note: sqlx may show "localhost" for get_host() even with a Unix socket path,
        // but the actual connection uses the percent-encoded socket path correctly.
        // The important thing is that the URL parses and the connection will work.
        assert_eq!(opts.get_port(), 5432);
        assert_eq!(opts.get_username(), "extenddb");
        assert_eq!(opts.get_database().unwrap(), "extenddb_catalog");
    }
}
