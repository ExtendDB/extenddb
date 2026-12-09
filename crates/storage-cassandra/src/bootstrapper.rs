// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! Cassandra implementation of `Bootstrapper`.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use async_trait::async_trait;
use cdrs_tokio::TryFromRow;
use cdrs_tokio::frame::TryFromRow as TryFromRowTrait;
use extenddb_storage::bootstrapper::{
    AdminBootstrapResult, BootstrapConfig, Bootstrapper,
    helpers::{
        check_conflict, check_conflict_redacted, extract_arg, generate_account_id,
        generate_encryption_key, generate_random_password, hash_password_async,
    },
};
use extenddb_storage::management_store::{OpError, OpResult};

use extenddb_storage::migrations::{AdminRole, HeldLock, Target};

use crate::config::{CassandraStorageConfig, CassandraTlsConfig};
use crate::engine::CassandraEngine;

mod guards;
use guards::{HeldLease, check_datacenter, check_keyspace_prefix, check_name};

/// The name of a keyspace prefix that comes from the config file, for errors.
const PREFIX_IN_CONFIG: &str = "the keyspace prefix (keyspace_prefix in the config file)";

/// Refuse to connect while an `EXTENDDB__STORAGE__CASSANDRA__TLS__<KEY>`
/// variable is among `names`. `init` and `destroy` read
/// `[storage.cassandra.tls]` from the config file only, while the other
/// commands apply the variables over the file, so the admin session would
/// connect otherwise than `serve`: in plaintext when the file has no section.
/// A name matches in any case, as the `EXTENDDB__` loader matches it.
fn refuse_tls_variables(
    names: impl Iterator<Item = std::ffi::OsString>,
    config_path: &str,
) -> Result<(), extenddb_storage::error::StorageError> {
    let mut set: Vec<String> = names
        .filter_map(|name| name.into_string().ok())
        .filter(|name| {
            let name = name.to_ascii_uppercase();
            name == "EXTENDDB__STORAGE__CASSANDRA__TLS"
                || name.starts_with("EXTENDDB__STORAGE__CASSANDRA__TLS__")
        })
        .collect();
    if set.is_empty() {
        return Ok(());
    }
    set.sort();
    Err(extenddb_storage::error::StorageError::Internal(format!(
        "{} set in the environment, and init and destroy read [storage.cassandra.tls] from \
         the config file only: write the section into {config_path} and unset the variables",
        set.join(", ")
    )))
}

// Helper structs for parsing Cassandra rows
#[derive(Debug, Clone, TryFromRow)]
struct TableNameRow {
    table_name: String,
}

#[derive(Debug, Clone, TryFromRow)]
struct KeyspaceNameRow {
    keyspace_name: String,
}

/// Cassandra bootstrapper for init/destroy/migrate operations.
pub struct CassandraBootstrapper {
    engine: CassandraEngine,
    config: BootstrapConfig,
    keyspace_prefix: String,
    /// The connection string of the admin session, without credentials and
    /// with its `[storage.cassandra.tls]`; [`Bootstrapper::init_target`] adds
    /// the admin role.
    engine_connection_string: String,
    /// The lease of the migration lock `init` holds while the bootstrap rows
    /// are written, set by [`Bootstrapper::hold`].
    held: HeldLease,
    /// The replication `init` creates its keyspaces with, written to the
    /// config so `serve` creates later account keyspaces the same way.
    replication_factor: u32,
    datacenter: String,
    /// `[storage.cassandra.tls]` of the config file `init` read, written
    /// back into the config it generates.
    tls: Option<CassandraTlsConfig>,
}

/// The replication factor and datacenter `init` uses: `--replication-factor`
/// and `--datacenter` when given, else the config file's values when there is
/// one (`init --overwrite`), else 1 and `datacenter1`, for a single node. A
/// flag that disagrees with the config file is refused, as for the other
/// flags, and so is a replication factor that is not a positive integer.
fn resolve_replication(
    cli_replication_factor: Option<&str>,
    cli_datacenter: Option<&str>,
    in_file: Option<(u32, &str)>,
) -> Result<(u32, String), extenddb_storage::error::StorageError> {
    use extenddb_storage::error::StorageError;

    let cli_replication_factor = cli_replication_factor
        .map(|rf| match rf.parse::<u32>() {
            Ok(n) if n > 0 => Ok(n),
            _ => Err(StorageError::Internal(format!(
                "Invalid --replication-factor '{rf}': must be a positive integer"
            ))),
        })
        .transpose()?;
    let (replication_factor, datacenter) = match in_file {
        Some((file_rf, file_dc)) => {
            if file_rf == 0 {
                return Err(StorageError::Internal(
                    "replication_factor in the config file must be a positive integer".to_owned(),
                ));
            }
            check_conflict(
                cli_replication_factor.as_ref(),
                &file_rf,
                "--replication-factor",
            )?;
            check_conflict(
                cli_datacenter.map(str::to_owned).as_ref(),
                &file_dc.to_owned(),
                "--datacenter",
            )?;
            check_datacenter("the datacenter in the config file", file_dc)?;
            (file_rf, file_dc.to_owned())
        }
        None => {
            let datacenter = cli_datacenter.unwrap_or("datacenter1");
            check_datacenter("the datacenter (--datacenter)", datacenter)?;
            (cli_replication_factor.unwrap_or(1), datacenter.to_owned())
        }
    };
    Ok((replication_factor, datacenter))
}

impl CassandraBootstrapper {
    /// Create a new bootstrapper from Cassandra config.
    pub async fn new(
        cassandra_config: &CassandraStorageConfig,
        bootstrap_config: BootstrapConfig,
    ) -> OpResult<Self> {
        let engine = CassandraEngine::new(cassandra_config, "us-east-1")
            .await
            .map_err(|e| OpError::Internal(format!("Create engine: {e}")))?;

        Ok(Self {
            engine,
            config: bootstrap_config,
            keyspace_prefix: cassandra_config.keyspace_prefix.clone(),
            engine_connection_string: cassandra_config.connection_string_without_credentials(),
            held: HeldLease::default(),
            replication_factor: cassandra_config.replication_factor,
            datacenter: cassandra_config.datacenter.clone(),
            tls: cassandra_config.tls.clone(),
        })
    }

    /// Grant the application role what `migrate`, `serve` and CreateAccount
    /// need under `CassandraAuthorizer` on `keyspace`, which `init` creates as
    /// the admin role, so the application role holds no permission on it
    /// yet: see [`crate::migrations::grants`]. A role that creates a keyspace
    /// holds every permission on it, so the keyspaces CreateAccount creates
    /// need no grant. Under `AllowAllAuthorizer` nothing is granted.
    async fn grant_app_role(&self, keyspace: &str, account: bool) -> OpResult<()> {
        let session = self.engine.session_arc();
        let role = &self.config.app_user;
        // Checked against the held lease before each request, so a holder
        // whose lease has lapsed sends no further GRANT.
        let what = format!("Grant on {keyspace}");
        let granted = crate::migrations::grant_role(
            &session,
            keyspace,
            role,
            account,
            || self.held.check_run(&what),
            || self.held.progress(),
        )
        .await
        .map_err(|e| OpError::Internal(e.to_string()))?;
        if let Some(authorizer) = granted {
            println!("    Granted '{role}' its permissions on {keyspace} ({authorizer}).");
        }
        Ok(())
    }

    /// Create a bootstrapper from config file and CLI args. Parses
    /// Cassandra-specific arguments and merges with config.
    pub async fn from_config(
        config_path: &str,
        cli_args: &[String],
    ) -> Result<Self, extenddb_storage::error::StorageError> {
        use extenddb_storage::error::StorageError;

        refuse_tls_variables(std::env::vars_os().map(|(name, _)| name), config_path)?;

        // Extract Cassandra-specific CLI args
        let cassandra_contact_points = extract_arg(cli_args, "--cassandra-contact-points");
        let cassandra_user = extract_arg(cli_args, "--cassandra-user");
        let cassandra_pass = extract_arg(cli_args, "--cassandra-pass");
        let keyspace_prefix_flag = extract_arg(cli_args, "--keyspace-prefix");
        let (keyspace_prefix, prefix_note) = fold_prefix_flag(keyspace_prefix_flag.as_deref())?;
        if let Some(note) = prefix_note {
            println!("{note}");
        }
        let replication_factor = extract_arg(cli_args, "--replication-factor");
        let datacenter = extract_arg(cli_args, "--datacenter");
        let extenddb_user = extract_arg(cli_args, "--extenddb-user");
        let extenddb_pass = extract_arg(cli_args, "--extenddb-pass");

        // Load config file if it exists; its `[storage.cassandra.tls]` is the
        // admin session's too.
        let mut tls = None;
        let (contact_points, user, password, prefix, replication_in_file) = if std::path::Path::new(
            config_path,
        )
        .exists()
        {
            println!("--- Loading defaults from {config_path}");

            // Parse Cassandra config from file
            let config_content = std::fs::read_to_string(config_path)
                .map_err(|e| StorageError::Internal(format!("Failed to read config: {e}")))?;
            let app_config = extenddb_storage::config::redact::parse_toml(&config_content)
                .map_err(|e| StorageError::Internal(format!("Failed to parse config: {e}")))?;

            let cassandra_config = app_config
                .get("storage")
                .and_then(|s| s.get("cassandra"))
                .ok_or_else(|| {
                    StorageError::Internal("Missing storage.cassandra section".into())
                })?;

            let mut config: CassandraStorageConfig =
                cassandra_config
                    .clone()
                    .try_into()
                    .map_err(|e: toml::de::Error| {
                        StorageError::Internal(format!("Invalid Cassandra config: {e}"))
                    })?;
            // As the loader does, so the section `init` writes names the
            // files `serve` reads after it changes its directory to `/`.
            if let Ok(cwd) = std::env::current_dir() {
                extenddb_storage::config::StorageConfig::make_paths_absolute(&mut config, &cwd);
            }

            // Check for conflicts between CLI args and config values
            if let Some(ref cli_cp) = cassandra_contact_points {
                let cli_list: Vec<&str> = cli_cp.split(',').collect();
                let config_list: Vec<&str> = config
                    .contact_points
                    .iter()
                    .map(std::string::String::as_str)
                    .collect();
                if cli_list != config_list {
                    return Err(StorageError::Internal(format!(
                        "--cassandra-contact-points '{}' conflicts with config file contact points '{}'",
                        cli_cp,
                        config.contact_points.join(",")
                    )));
                }
            }

            check_conflict(
                extenddb_user.as_ref(),
                config.username.as_ref().unwrap_or(&"extenddb".to_string()),
                "--extenddb-user",
            )?;
            check_conflict_redacted(
                extenddb_pass.as_ref(),
                config
                    .password
                    .as_ref()
                    .unwrap_or(&"extenddb-local-dev".to_string()),
                "--extenddb-pass",
            )?;

            if let Some(ref cli_prefix) = keyspace_prefix
                && cli_prefix != &config.keyspace_prefix
            {
                return Err(StorageError::Internal(format!(
                    "--keyspace-prefix '{}' conflicts with config file keyspace prefix '{}'",
                    keyspace_prefix_flag.as_deref().unwrap_or(cli_prefix),
                    config.keyspace_prefix
                )));
            }

            tls = config.tls;
            (
                config.contact_points,
                config.username.unwrap_or_else(|| "extenddb".to_string()),
                config
                    .password
                    .unwrap_or_else(|| "extenddb-local-dev".to_string()),
                config.keyspace_prefix,
                Some((config.replication_factor, config.datacenter)),
            )
        } else {
            // No config file - use defaults (single-node dev environment)
            (
                vec!["localhost:9042".to_string()],
                "extenddb".to_string(),
                "extenddb-local-dev".to_string(),
                "extenddb".to_string(),
                None,
            )
        };
        let (resolved_replication_factor, resolved_datacenter) = resolve_replication(
            replication_factor.as_deref(),
            datacenter.as_deref(),
            replication_in_file
                .as_ref()
                .map(|(rf, dc)| (*rf, dc.as_str())),
        )?;

        // CLI args override config (or use config values if no CLI arg provided)
        let resolved_contact_points = cassandra_contact_points.map_or(contact_points, |cp| {
            cp.split(',')
                .map(std::string::ToString::to_string)
                .collect()
        });
        let resolved_admin_user = cassandra_user
            .unwrap_or_else(|| std::env::var("USER").unwrap_or_else(|_| "cassandra".to_owned()));
        let resolved_keyspace_prefix = keyspace_prefix.unwrap_or(prefix);
        let resolved_app_user = extenddb_user.unwrap_or(user);
        let resolved_app_password = extenddb_pass.unwrap_or(password);
        check_name("the application role (--extenddb-user)", &resolved_app_user)?;
        // A flag was checked, as typed, by `fold_prefix_flag`. Only a prefix
        // from the config file or the default is checked here. This checks
        // the characters only: `destroy` must still read a config whose
        // prefix is too long, to drop the catalog an older `init` left.
        // `ensure_app_user` checks the length for `init`.
        if keyspace_prefix_flag.is_none() {
            check_name(PREFIX_IN_CONFIG, &resolved_keyspace_prefix)?;
        }

        // Extract host and port from first contact point
        let (host, port) = resolved_contact_points
            .first()
            .and_then(|cp| {
                let parts: Vec<&str> = cp.split(':').collect();
                if parts.len() == 2 {
                    Some((parts[0].to_string(), parts[1].parse().ok()?))
                } else {
                    None
                }
            })
            .unwrap_or_else(|| ("localhost".to_string(), 9042));

        let bootstrap_config = BootstrapConfig {
            host,
            port,
            admin_user: resolved_admin_user.clone(),
            admin_password: cassandra_pass.clone(),
            app_user: resolved_app_user,
            app_password: resolved_app_password,
            catalog_db: format!("{resolved_keyspace_prefix}_catalog"),
            data_db: String::new(), // Not used for Cassandra
        };

        // For bootstrap operations, connect as admin user
        let mut cassandra_config = CassandraStorageConfig {
            contact_points: resolved_contact_points,
            username: Some(resolved_admin_user),
            password: cassandra_pass,
            keyspace_prefix: resolved_keyspace_prefix,
            replication_factor: resolved_replication_factor,
            datacenter: resolved_datacenter,
            max_connections: 10,
            tls,
            cached_connection_string: None,
            instance_id: None,
        };
        cassandra_config
            .refuse_query_mark()
            .map_err(StorageError::Internal)?;
        cassandra_config.ensure_cached_connection_string();

        // The message alone, not `{e:?}`, which nested the variant name into it.
        Self::new(&cassandra_config, bootstrap_config)
            .await
            .map_err(|e| match e {
                OpError::Validation(m)
                | OpError::AlreadyExists(m)
                | OpError::NotFound(m)
                | OpError::HasDependents(m)
                | OpError::Internal(m)
                | OpError::Database { message: m, .. } => StorageError::Internal(m),
            })
    }
}

impl CassandraBootstrapper {
    /// Refuse `keyspace` when its RF or datacenter differs from the ones this
    /// `init` uses. `CREATE KEYSPACE IF NOT EXISTS` keeps a keyspace an
    /// earlier `init` created, with that `init`'s RF and datacenter. Without
    /// this check, `init` would write its own values to `extenddb.toml`, and
    /// the file would not describe the keyspaces.
    ///
    /// The error offers `DROP KEYSPACE` only for a keyspace that holds no
    /// data: no table, or for the catalog keyspace only the `settings` table
    /// that `init` creates before it takes the lock. For a keyspace that
    /// holds other tables, it offers only the fixes that keep the data, with
    /// the steps in the order that keeps every write for the keyspace's
    /// change ([`crate::migrations::alter_steps`]).
    ///
    /// With `unreadable`, the catalog's status read failed: the keyspace has
    /// more replicas than the cluster has nodes, and an `init` with the
    /// keyspace's values stops again. The error then does not offer them.
    async fn refuse_other_replication(&self, keyspace: &str, unreadable: bool) -> OpResult<()> {
        let found = crate::migrations::replication_differs(
            self.engine.session(),
            keyspace,
            &self.datacenter,
            self.replication_factor,
        )
        .await
        .map_err(|e| OpError::Internal(e.to_string()))?;
        let Some((found, change)) = found else {
            return Ok(());
        };
        let tables = crate::migrations::tables_of(self.engine.session(), keyspace)
            .await
            .map_err(|e| OpError::Internal(e.to_string()))?;
        let is_catalog = keyspace == self.engine.catalog_keyspace();
        let holds_no_data = tables.iter().all(|table| is_catalog && table == "settings");
        let mismatch = format!(
            "Keyspace {keyspace} already exists with replication {found}, but this init \
             uses replication factor {} in datacenter {}.",
            self.replication_factor, self.datacenter
        );
        let same_values = if unreadable {
            "To fix it, "
        } else {
            "Give init the values the keyspace has (with --replication-factor and \
             --datacenter, or in extenddb.toml for init --overwrite). Or "
        };
        Err(OpError::Internal(if holds_no_data {
            format!(
                "{mismatch} The keyspace holds no data. {same_values}change the keyspace \
                 with ALTER KEYSPACE, or remove it with DROP KEYSPACE {keyspace} \
                 (docs/cassandra-setup.md, Keyspace replication)."
            )
        } else {
            let what = if is_catalog {
                "a deployment's catalog"
            } else {
                "an account's tables"
            };
            format!(
                "{mismatch} The keyspace holds {what}: do not drop it. {same_values}{} \
                 (docs/cassandra-setup.md, Keyspace replication).",
                crate::migrations::alter_steps(change)
            )
        }))
    }

    /// Refuse a catalog keyspace that exists, is not a catalog, and holds
    /// what another program put there ([`foreign_contents`]), naming it.
    /// Then refuse a catalog keyspace whose RF or datacenter differs from
    /// the ones this `init` uses. `init` calls it before it writes anything,
    /// the application role included, and again before it creates the
    /// keyspace.
    ///
    /// An initialized catalog, other than one whose `init` stopped before
    /// its admin user ([`finishes_a_stopped_init`]), gets no replication
    /// check: `init` refuses it under the lock as already initialized, and
    /// advice to change its replication would only change a live catalog.
    /// Returns whether the catalog is such a catalog.
    ///
    /// [`foreign_contents`]: crate::migrations::foreign_contents
    /// [`finishes_a_stopped_init`]: extenddb_storage::bootstrapper::finishes_a_stopped_init
    async fn refuse_a_foreign_keyspace(&self) -> OpResult<bool> {
        let keyspace = self.engine.catalog_keyspace();
        let session = self.engine.session_arc();
        let status =
            match crate::migrations::catalog_status(session.clone(), &self.keyspace_prefix).await {
                Ok(status) => status,
                Err(e) => {
                    // The status read is at QUORUM, so it fails on a catalog
                    // keyspace that an earlier `init` left with more replicas
                    // than the cluster has nodes. The RF check reads at ONE
                    // and names the cause, so its error comes first.
                    self.refuse_other_replication(&keyspace, true).await?;
                    return Err(OpError::Internal(e.to_string()));
                }
            };
        if status == extenddb_storage::migrations::CatalogStatus::Uninitialized {
            let foreign = crate::migrations::foreign_contents(&session, &keyspace)
                .await
                .map_err(|e| OpError::Internal(e.to_string()))?;
            if !foreign.is_empty() {
                return Err(OpError::AlreadyExists(format!(
                    "Keyspace '{keyspace}' exists and is not an ExtendDB catalog: it holds \
                     {}. Choose another --keyspace-prefix.",
                    foreign.join(", ")
                )));
            }
        } else if !extenddb_storage::bootstrapper::finishes_a_stopped_init(self, &status).await? {
            return Ok(true);
        }
        // After the foreign-keyspace check, so a keyspace of another program
        // gets that error, whatever its replication.
        self.refuse_other_replication(&keyspace, false).await?;
        Ok(false)
    }

    /// The lowest account id in the catalog's `accounts` table, read through
    /// the held lease: the default account of an `init` that wrote its row
    /// and stopped before its admin user.
    async fn first_account(&self) -> OpResult<Option<String>> {
        let keyspace = self.engine.catalog_keyspace();
        let rows = self
            .held
            .request(
                "Read the accounts",
                crate::cassandra_util::query_rows::<extenddb_storage::error::StorageError>(
                    &self.engine.session_arc(),
                    &format!("SELECT account_id FROM {keyspace}.accounts"),
                    cdrs_tokio::query_values!(),
                    "bootstrap_default_account",
                ),
            )
            .await?;
        let ids = crate::cassandra_util::map_rows(
            rows,
            |row| {
                crate::cassandra_util::get_column::<String, OpError>(
                    row,
                    "account_id",
                    "bootstrap_default_account",
                )
            },
            "bootstrap_default_account",
        )?;
        Ok(ids.into_iter().min())
    }

    /// Create `account_id`'s keyspace when it is missing, run every account
    /// migration on it through the runner, as CreateAccount does, and grant
    /// the application role its permissions on it, all under the lease of
    /// the lock `init` holds: the CREATE KEYSPACE through the held lease with
    /// the bound of a schema statement under the lock, and the account run
    /// checking the lease before each write and recording progress on it.
    /// Each step is safe to send again, so a resumed `init` completes a
    /// keyspace an earlier one created.
    async fn complete_account_keyspace(&self, account_id: &str) -> OpResult<()> {
        let account_keyspace = self.engine.account_keyspace(account_id);
        println!("--- Creating account keyspace...");
        self.held
            .request_within(
                "Create account keyspace",
                crate::migrations::LOCKED_DDL_TIMEOUT,
                self.engine.create_keyspace(&account_keyspace),
            )
            .await?;
        self.refuse_other_replication(&account_keyspace, false)
            .await?;
        println!("--- Running the account migrations for the default account...");
        self.held.check("Migrate the default account's keyspace")?;
        let session = self.engine.session_arc();
        let release = env!("CARGO_PKG_VERSION");
        let run = match self.held.handle() {
            Some(lease) => {
                crate::migrations::migrate_account_under(
                    session,
                    &self.keyspace_prefix,
                    &account_keyspace,
                    release,
                    lease,
                )
                .await
            }
            None => {
                crate::migrations::migrate_account(
                    session,
                    &self.keyspace_prefix,
                    &account_keyspace,
                    release,
                )
                .await
            }
        };
        run.map_err(|e| OpError::Internal(format!("Migrate the default account's keyspace: {e}")))?;
        // `init` created this keyspace as the admin role, so the application
        // role holds no permission on it yet.
        self.grant_app_role(&account_keyspace, true).await
    }
}

#[async_trait]
impl Bootstrapper for CassandraBootstrapper {
    async fn ensure_app_user(&self) -> OpResult<()> {
        // `init`'s first step, so a prefix too long for an account keyspace
        // is refused before `init` creates the role or the catalog. A flag
        // was checked in `fold_prefix_flag`, so a prefix refused here came
        // from the config file.
        check_keyspace_prefix(PREFIX_IN_CONFIG, &self.keyspace_prefix).map_err(|e| {
            OpError::Validation(match e {
                extenddb_storage::error::StorageError::Internal(message) => message,
                other => other.to_string(),
            })
        })?;
        // A keyspace of another program, or a catalog keyspace with another
        // RF or datacenter, is refused before the role exists, so a refused
        // `init` creates nothing.
        self.refuse_a_foreign_keyspace().await?;
        let user = &self.config.app_user;
        let password = &self.config.app_password;

        println!("--- Ensuring application user '{user}' exists...");

        // Check if user exists
        let check_cql = "SELECT role FROM system_auth.roles WHERE role = ?";
        let exists = self
            .engine
            .session()
            .run(
                Stmt::Read,
                check_cql,
                cdrs_tokio::query_values!(user.as_str()),
            )
            .await
            .ok()
            .and_then(|frame| frame.response_body().ok())
            .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
            .is_some_and(|rows| !rows.is_empty());

        if exists {
            if password.is_empty() {
                return Err(OpError::AlreadyExists(format!(
                    "Application role '{user}' already exists. \
                     Supply its password with --extenddb-pass (or EXTENDDB_APP_PASSWORD) \
                     to regenerate the config, or run 'extenddb destroy' first."
                )));
            }
            println!("    User '{user}' already exists; using supplied password.");
            return Ok(());
        }

        // Validate password character set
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

        // Create user with password
        let create_cql = format!(
            "CREATE ROLE IF NOT EXISTS '{user}' WITH PASSWORD = '{password}' AND LOGIN = true"
        );
        self.engine
            .session()
            .run(
                Stmt::Ddl,
                create_cql,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            )
            .await
            .map_err(|e| OpError::Internal(format!("Create user: {e}")))?;

        println!("    Created user '{user}'.");
        Ok(())
    }

    async fn grant_app_role_to_admin(&self) -> OpResult<()> {
        if self.config.admin_user == self.config.app_user {
            return Ok(());
        }

        // Check if admin already has the app role
        let check_cql =
            "SELECT role, member FROM system_auth.role_members WHERE role = ? AND member = ?";
        let already_granted = self
            .engine
            .session()
            .run(
                Stmt::Read,
                check_cql,
                cdrs_tokio::query_values!(
                    self.config.app_user.as_str(),
                    self.config.admin_user.as_str()
                ),
            )
            .await
            .ok()
            .and_then(|frame| frame.response_body().ok())
            .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
            .is_some_and(|rows| !rows.is_empty());

        if already_granted {
            return Ok(());
        }

        let grant_cql = format!(
            "GRANT '{}' TO '{}'",
            self.config.app_user, self.config.admin_user
        );
        self.engine
            .session()
            .run(
                Stmt::Ddl,
                grant_cql,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            )
            .await
            .map_err(|e| {
                OpError::Internal(format!(
                    "Cannot grant {} to {}: {}",
                    self.config.app_user, self.config.admin_user, e
                ))
            })?;
        Ok(())
    }

    /// Create the catalog keyspace and its `settings` table with
    /// `IF NOT EXISTS`, wait for schema agreement, and grant the application
    /// role what it needs. The migration lock is a row of `settings`, so
    /// `init` creates the table before it takes the lock; the catalog is
    /// created under the lock, which refuses one that is already
    /// initialized. Two `init`s that start together can both send these two
    /// statements before either holds the lock; that window is accepted. A
    /// keyspace of the catalog's name that holds tables and is not a catalog
    /// is refused before anything is written to it.
    async fn create_catalog_db(&self) -> OpResult<()> {
        let keyspace = self.engine.catalog_keyspace();
        println!("--- Creating catalog keyspace '{keyspace}'...");
        let session = self.engine.session_arc();
        let initialized = self.refuse_a_foreign_keyspace().await?;
        self.engine
            .create_keyspace(&keyspace)
            .await
            .map_err(|e| OpError::Internal(format!("Create catalog keyspace: {e}")))?;
        if !initialized {
            self.refuse_other_replication(&keyspace, false).await?;
        }
        crate::migrations::create_lock_table(&session, &keyspace)
            .await
            .map_err(|e| OpError::Internal(e.to_string()))?;
        self.grant_app_role(&keyspace, false).await?;
        println!("    Created.");
        Ok(())
    }

    async fn create_data_db(&self) -> OpResult<()> {
        // Cassandra uses per-account keyspaces, not a single data keyspace
        println!("--- Cassandra uses per-account keyspaces (created on demand)");
        Ok(())
    }

    async fn record_data_connection(&self) -> OpResult<()> {
        // Not applicable for Cassandra (no separate data connection)
        Ok(())
    }

    /// Keep the lease of the lock `init` holds, checked before each
    /// bootstrap row; a lock another backend took carries none.
    fn hold(&self, lock: &HeldLock) {
        if let Some(lease) = crate::migrations::lease_of(lock) {
            self.held.hold(lease);
        }
    }

    /// Store a new encryption key unless the catalog has one, with
    /// `INSERT ... IF NOT EXISTS`, so a key a concurrent `init` stored first
    /// is never replaced: credentials a server encrypted with it stay
    /// readable. Nothing else writes that row.
    async fn bootstrap_encryption_key(&self) -> OpResult<()> {
        let keyspace = self.engine.catalog_keyspace();
        println!("--- Generating AES-256-GCM encryption key...");
        let key_b64 = generate_encryption_key().map_err(OpError::Internal)?;
        let insert_cql = format!(
            "INSERT INTO {keyspace}.settings (key, value) VALUES ('encryption_key', ?) IF NOT \
             EXISTS"
        );
        let applied = self
            .held
            .request(
                "Store encryption key",
                crate::cassandra_util::apply_lwt::<extenddb_storage::error::StorageError>(
                    &self.engine.session_arc(),
                    &insert_cql,
                    cdrs_tokio::query_values!(key_b64),
                    "bootstrap_encryption_key",
                ),
            )
            .await?;
        if applied {
            println!("    Encryption key stored.");
        } else {
            println!("--- Encryption key already exists, skipping.");
        }
        Ok(())
    }

    /// Create the default account unless the catalog has an account, whose
    /// keyspace is completed instead, so an `init` resumed after this step
    /// creates no second account. The keyspace is created and migrated, and
    /// the application role granted its permissions on it, before the
    /// `accounts` row is written: the catalog's status reads the account
    /// keyspaces from `accounts`, so an `init` stopped before the row leaves
    /// a catalog whose status is `Current`, which a resumed `init` finishes.
    async fn bootstrap_default_account(&self) -> OpResult<()> {
        let keyspace = self.engine.catalog_keyspace();
        if let Some(account_id) = self.first_account().await? {
            println!("--- Default account already exists; completing its keyspace.");
            return self.complete_account_keyspace(&account_id).await;
        }

        let account_id = generate_account_id();
        let account_name = "default";
        self.complete_account_keyspace(&account_id).await?;

        let insert_cql = format!(
            "INSERT INTO {keyspace}.accounts (account_id, account_name, created_at) \
             VALUES (?, ?, toTimestamp(now())) IF NOT EXISTS"
        );
        let applied = self
            .held
            .request(
                "Create account",
                crate::cassandra_util::apply_lwt::<extenddb_storage::error::StorageError>(
                    &self.engine.session_arc(),
                    &insert_cql,
                    cdrs_tokio::query_values!(account_id.as_str(), account_name),
                    "bootstrap_default_account",
                ),
            )
            .await?;
        if applied {
            println!("--- Default account created");
        } else {
            println!("--- Default account already exists, skipping.");
        }
        Ok(())
    }

    async fn bootstrap_admin_user(
        &self,
        env_user: Option<&str>,
        env_password: Option<&str>,
    ) -> OpResult<AdminBootstrapResult> {
        let keyspace = self.engine.catalog_keyspace();

        let username = env_user.unwrap_or("admin");

        println!("--- Creating admin user...");

        let (password, from_env) = match env_password {
            Some(p) => (p.to_owned(), true),
            None => (generate_random_password(), false),
        };

        // Hash password (using bcrypt in blocking task to avoid blocking async runtime)
        let password_hash = hash_password_async(password.clone()).await?;

        // Insert admin user — IF NOT EXISTS makes this safe for concurrent bootstrap
        let insert_cql = format!(
            "INSERT INTO {keyspace}.admin_users (admin_name, password_hash) VALUES (?, ?) IF NOT EXISTS"
        );

        let applied = self
            .held
            .request(
                "Create admin user",
                crate::cassandra_util::apply_lwt::<extenddb_storage::error::StorageError>(
                    &self.engine.session_arc(),
                    &insert_cql,
                    cdrs_tokio::query_values!(username, password_hash),
                    "bootstrap_admin_user",
                ),
            )
            .await?;

        if !applied {
            println!("--- Admin user already exists, skipping.");
            return Ok(AdminBootstrapResult {
                username: username.to_string(),
                generated_password: None,
                already_existed: true,
                from_env,
            });
        }

        let generated_password = if from_env { None } else { Some(password) };

        Ok(AdminBootstrapResult {
            username: username.to_string(),
            generated_password,
            already_existed: false,
            from_env,
        })
    }

    /// Read at `LOCAL_QUORUM`: `init` finishes a catalog this answers `false`
    /// for, so a replica that missed the admin user's write must not answer.
    async fn has_admin_user(&self) -> OpResult<bool> {
        let keyspace = self.engine.catalog_keyspace();
        let rows = self
            .held
            .request(
                "Read the admin users",
                crate::cassandra_util::query_rows::<extenddb_storage::error::StorageError>(
                    &self.engine.session_arc(),
                    &format!("SELECT admin_name FROM {keyspace}.admin_users LIMIT 1"),
                    cdrs_tokio::query_values!(),
                    "has_admin_user",
                ),
            )
            .await?;
        Ok(!rows.is_empty())
    }

    async fn list_table_names(&self) -> OpResult<Vec<String>> {
        let keyspace = self.engine.catalog_keyspace();

        let cql = format!("SELECT table_name FROM {keyspace}.tables ORDER BY table_name");
        let rows = match self
            .engine
            .session()
            .run(
                Stmt::Read,
                cql,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            )
            .await
        {
            Ok(frame) => frame
                .response_body()
                .ok()
                .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
                .unwrap_or_default(),
            Err(_) => return Ok(Vec::new()),
        };

        let table_names: Vec<String> = rows
            .into_iter()
            .filter_map(|row| {
                TryFromRowTrait::try_from_row(row)
                    .ok()
                    .map(|r: TableNameRow| r.table_name)
            })
            .collect();

        Ok(table_names)
    }

    async fn get_data_db_name(&self) -> OpResult<Option<String>> {
        // Cassandra doesn't have a single data database
        Ok(None)
    }

    async fn drop_databases(&self, _data_db: &str) -> OpResult<()> {
        println!("--- Dropping all ExtendDB keyspaces...");

        let cql = "SELECT keyspace_name FROM system_schema.keyspaces";
        let rows = self
            .engine
            .session()
            .run(
                Stmt::SystemRead,
                cql,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            )
            .await
            .map_err(|e| OpError::Internal(format!("List keyspaces: {e}")))?
            .response_body()
            .map_err(|e| OpError::Internal(format!("Get response: {e}")))?
            .into_rows()
            .ok_or_else(|| OpError::Internal("No rows returned".to_string()))?;

        let all_keyspaces: Vec<String> = rows
            .into_iter()
            .filter_map(|row| {
                TryFromRowTrait::try_from_row(row)
                    .ok()
                    .map(|r: KeyspaceNameRow| r.keyspace_name)
            })
            .collect();
        let (keyspaces, left_alone) = split_keyspaces(all_keyspaces, &self.keyspace_prefix);

        for keyspace in &left_alone {
            println!("{}", left_alone_line(keyspace, &self.keyspace_prefix));
        }
        let dropped = keyspaces.len();
        for keyspace in keyspaces {
            println!("    Dropping keyspace: {keyspace}");
            self.engine
                .drop_keyspace(&keyspace)
                .await
                .map_err(|e| OpError::Internal(e.to_string()))?;
        }

        // `DROP KEYSPACE` returns once the node that took it has applied it;
        // the other nodes follow later. A read of `system_schema` on another
        // node, or an `init` that follows at once, would find the keyspace
        // still there. The wait runs when nothing was dropped too: a run that
        // dropped keyspaces and then timed out in the wait leaves a second run
        // that finds nothing to drop, and the nodes may still disagree.
        finish_destroy(dropped, left_alone.len(), || {
            crate::migrations::wait_for_agreement(
                self.engine.session(),
                crate::migrations::AGREEMENT_TIMEOUT,
            )
        })
        .await
    }

    /// The deployment `init` creates, reached as the admin role `init`
    /// connects with.
    fn init_target(&self) -> Target {
        Target {
            location: self.engine_connection_string.clone(),
            data_store: None,
            admin: Some(AdminRole {
                user: self.config.admin_user.clone(),
                password: self.config.admin_password.clone(),
            }),
            data_connection: None,
            ..Target::default()
        }
    }

    fn catalog_database_name(&self) -> String {
        self.engine.catalog_keyspace()
    }

    fn endpoint_info(&self) -> String {
        self.config.host.clone() + ":" + &self.config.port.to_string()
    }

    fn catalog_connection_url(&self) -> String {
        format!("{}:{}", self.config.host, self.config.port)
    }

    fn generate_backend_config_section(&self) -> String {
        Self::backend_config_section(
            &self.catalog_connection_url(),
            &self.keyspace_prefix,
            &self.config.app_user,
            &self.config.app_password,
            self.replication_factor,
            &self.datacenter,
            self.tls.as_ref(),
        )
    }
}

impl CassandraBootstrapper {
    /// Pure helper so the output can be tested without a live Cassandra connection.
    ///
    /// Writes the application role `ensure_app_user` created or verified, so
    /// `serve` logs in as it: a node with `PasswordAuthenticator` refuses a
    /// connection without credentials. The values are TOML-quoted (a role
    /// that already existed keeps whatever password the operator supplied).
    /// `write_config` makes the file 0600.
    ///
    /// Writes the replication factor and datacenter `init` created its
    /// keyspaces with, so the account keyspaces `serve` creates later match.
    ///
    /// Writes `tls`, the `[storage.cassandra.tls]` of the config file `init`
    /// read: `enabled = false` when it is false and each key that is set,
    /// TOML-quoted, so `serve` and the commands connect as `init` did.
    fn backend_config_section(
        contact_point: &str,
        keyspace_prefix: &str,
        app_user: &str,
        app_password: &str,
        replication_factor: u32,
        datacenter: &str,
        tls: Option<&CassandraTlsConfig>,
    ) -> String {
        let user = toml::Value::String(app_user.to_owned());
        let password = toml::Value::String(app_password.to_owned());
        let datacenter = toml::Value::String(datacenter.to_owned());
        let mut section = format!(
            r#"[storage.cassandra]
contact_points = ["{contact_point}"]
username = {user}               # Application role
password = {password}
keyspace_prefix = "{keyspace_prefix}"
replication_factor = {replication_factor}           # Use 3 or more for a multi-node cluster
datacenter = {datacenter}
max_connections = 10"#
        );
        if let Some(tls) = tls {
            section.push_str("\n\n[storage.cassandra.tls]");
            if !tls.enabled {
                section.push_str("\nenabled = false");
            }
            for (key, value) in tls.set_keys() {
                section.push_str(&format!(
                    "\n{key} = {}",
                    toml::Value::String(value.to_owned())
                ));
            }
        }
        section
    }
}

/// Split the keyspaces of a cluster into those `destroy` drops and those it
/// leaves in place but names to the operator.
///
/// `destroy` drops a keyspace only when it is this deployment's catalog
/// (`<prefix>_catalog`) or one of its account keyspaces (`<prefix>_account_`
/// and a 12-digit account id). A keyspace that merely starts with `<prefix>_`
/// belongs to something else: another deployment whose prefix begins with
/// this one (`acme_test` beside `acme`), or a keyspace an operator created by
/// hand. Dropping it loses data that no command of this deployment owns.
/// A keyspace that does not start with `<prefix>_` is ignored without a
/// word, as the system keyspaces are.
///
/// Each list keeps the order of `keyspaces`.
fn split_keyspaces(keyspaces: Vec<String>, prefix: &str) -> (Vec<String>, Vec<String>) {
    let start = format!("{prefix}_");
    let mut owned = Vec::new();
    let mut left_alone = Vec::new();
    for keyspace in keyspaces {
        if crate::migrations::is_deployment_keyspace(&keyspace, prefix) {
            owned.push(keyspace);
        } else if keyspace.starts_with(&start) {
            left_alone.push(keyspace);
        }
    }
    (owned, left_alone)
}

/// The `--keyspace-prefix` flag as `init` uses it: checked as typed, so an
/// error shows what the operator wrote, and then in lower case (see
/// `fold_keyspace_prefix`). The second value is the line to print when the
/// fold changed the prefix.
fn fold_prefix_flag(
    flag: Option<&str>,
) -> Result<(Option<String>, Option<String>), extenddb_storage::error::StorageError> {
    let Some(given) = flag else {
        return Ok((None, None));
    };
    check_keyspace_prefix("the keyspace prefix (--keyspace-prefix)", given)?;
    let folded = crate::config::fold_keyspace_prefix(given);
    let note = (folded != given).then(|| {
        format!(
            "--- Keyspace prefix '{given}' is used as '{folded}': Cassandra stores a \
             keyspace name in lower case."
        )
    });
    Ok((Some(folded), note))
}

/// The end of `destroy`: wait with `wait` until the nodes agree on the
/// schema, then print the summary.
///
/// When the wait fails after keyspaces were dropped, the error says so and
/// says to run `destroy` again, which waits again. When nothing was dropped,
/// the error says that and names the disagreement.
async fn finish_destroy<W, Fut>(dropped: usize, left_alone: usize, wait: W) -> OpResult<()>
where
    W: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), extenddb_storage::migrations::MigrationError>>,
{
    wait().await.map_err(|e| {
        OpError::Internal(if dropped > 0 {
            format!(
                "{dropped} keyspace(s) were dropped, but {e}; check the nodes \
                 (`nodetool status`) and run `extenddb destroy` again to wait again"
            )
        } else {
            format!("no keyspace was dropped, and {e}")
        })
    })?;
    println!("{}", drop_summary(dropped, left_alone));
    Ok(())
}

/// The line `destroy` prints for a keyspace that starts with `<prefix>_` and
/// that it leaves in place.
fn left_alone_line(keyspace: &str, prefix: &str) -> String {
    format!(
        "    Leaving keyspace {keyspace}: it starts with `{prefix}_` but is not this \
         deployment's catalog or an account keyspace"
    )
}

/// The last line `destroy` prints. It says whether any keyspace was
/// dropped, and gives the number of other keyspaces left in place when that
/// number is above 0. It does not say "All ... dropped" when it found none
/// to drop, because a wrong prefix or another cluster also finds none.
fn drop_summary(dropped: usize, left_alone: usize) -> String {
    match (dropped, left_alone) {
        (0, 0) => "    No keyspace of this deployment found to drop".to_owned(),
        (0, left) => format!(
            "    No keyspace of this deployment found to drop. {left} other keyspace(s) left in place"
        ),
        (_, 0) => "    All ExtendDB keyspaces dropped".to_owned(),
        (_, left) => {
            format!("    ExtendDB keyspaces dropped. {left} other keyspace(s) left in place")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CassandraBootstrapper, CassandraStorageConfig, CassandraTlsConfig, drop_summary,
        finish_destroy, fold_prefix_flag, left_alone_line, split_keyspaces,
    };

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn destroy_names_each_keyspace_it_leaves_and_counts_them() {
        assert_eq!(
            left_alone_line("cui_reports", "cui"),
            "    Leaving keyspace cui_reports: it starts with `cui_` but is not this \
             deployment's catalog or an account keyspace"
        );
        assert_eq!(drop_summary(2, 0), "    All ExtendDB keyspaces dropped");
        assert_eq!(
            drop_summary(2, 3),
            "    ExtendDB keyspaces dropped. 3 other keyspace(s) left in place"
        );
        assert_eq!(
            drop_summary(0, 1),
            "    No keyspace of this deployment found to drop. 1 other keyspace(s) left in place"
        );
    }

    /// A destroy that finds nothing of the deployment does not report that
    /// keyspaces were dropped, with or without keyspaces left in place. A
    /// wrong prefix or another cluster finds nothing too.
    #[test]
    fn destroy_that_drops_nothing_does_not_say_it_dropped() {
        for left in [0, 3] {
            let line = drop_summary(0, left);
            assert!(!line.contains("All"), "{line}");
            assert!(!line.contains("keyspaces dropped"), "{line}");
            assert!(
                line.starts_with("    No keyspace of this deployment"),
                "{line}"
            );
        }
    }

    /// `--keyspace-prefix` is checked as typed and then lower-cased, and the
    /// operator is told when it changed.
    #[test]
    fn the_prefix_flag_is_checked_as_typed_then_lower_cased() {
        assert_eq!(fold_prefix_flag(None).expect("no flag"), (None, None));
        assert_eq!(
            fold_prefix_flag(Some("acme_1")).expect("lower case"),
            (Some("acme_1".to_owned()), None)
        );
        let (prefix, note) = fold_prefix_flag(Some("Acme_1")).expect("mixed case");
        assert_eq!(prefix.as_deref(), Some("acme_1"));
        let note = note.expect("a note");
        assert!(
            note.contains("'Acme_1'") && note.contains("'acme_1'"),
            "{note}"
        );
        // The error shows what the operator typed, not the lower-case form.
        let err = format!(
            "{:?}",
            fold_prefix_flag(Some("Acme-1")).expect_err("a dash")
        );
        assert!(err.contains("Acme-1") && !err.contains("acme-1"), "{err}");
    }

    /// `destroy` waits for the nodes to agree on the schema, once, whether it
    /// dropped keyspaces or found none: a second run after a wait that timed
    /// out finds nothing to drop, and the nodes may still disagree.
    #[tokio::test]
    async fn destroy_waits_for_the_nodes_to_agree_on_every_run() {
        for (dropped, left_alone) in [(3, 0), (2, 1), (0, 0), (0, 2)] {
            let waits = std::cell::Cell::new(0);
            let result = finish_destroy(dropped, left_alone, || {
                waits.set(waits.get() + 1);
                async { Ok(()) }
            })
            .await;
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(waits.get(), 1, "dropped {dropped}, left {left_alone}");
        }
    }

    /// A wait that fails is an error that says the keyspaces were dropped and
    /// says what to do.
    #[tokio::test]
    async fn destroy_whose_wait_fails_says_the_keyspaces_were_dropped() {
        let result = finish_destroy(2, 0, || async {
            Err(extenddb_storage::migrations::MigrationError::Store(
                "the live Cassandra nodes did not agree on the schema within 30 s: n1".to_owned(),
            ))
        })
        .await;
        let message = format!("{:?}", result.expect_err("an error"));
        assert!(
            message
                .contains("2 keyspace(s) were dropped, but the live Cassandra nodes did not agree")
                && message.contains("run `extenddb destroy` again"),
            "{message}"
        );
    }

    /// A wait that fails when nothing was dropped does not say that
    /// keyspaces were dropped.
    #[tokio::test]
    async fn destroy_that_dropped_nothing_does_not_say_it_dropped_keyspaces() {
        let result = finish_destroy(0, 1, || async {
            Err(extenddb_storage::migrations::MigrationError::Store(
                "the live Cassandra nodes did not agree on the schema within 30 s: n1".to_owned(),
            ))
        })
        .await;
        let message = format!("{:?}", result.expect_err("an error"));
        assert!(
            message.contains("no keyspace was dropped, and the live Cassandra nodes did not agree")
                && !message.contains("were dropped"),
            "{message}"
        );
    }

    /// The keyspaces of issue #645: the deployment `cui` beside a second
    /// deployment (`cui_test`) and a keyspace made by hand (`cui_reports`).
    #[test]
    fn destroy_keeps_the_keyspaces_of_another_deployment_with_the_same_start() {
        let (owned, left_alone) = split_keyspaces(
            names(&[
                "cui_catalog",
                "cui_account_111122223333",
                "cui_reports",
                "cui_test_account_123456789012",
                "cui_test_catalog",
                "system",
                "system_schema",
            ]),
            "cui",
        );
        assert_eq!(owned, names(&["cui_catalog", "cui_account_111122223333"]));
        assert_eq!(
            left_alone,
            names(&[
                "cui_reports",
                "cui_test_account_123456789012",
                "cui_test_catalog"
            ])
        );
    }

    #[test]
    fn backend_config_section_uses_actual_keyspace_prefix() {
        let section = CassandraBootstrapper::backend_config_section(
            "cassandra-node-1:9042",
            "mycompany",
            "extenddb",
            "pw",
            1,
            "datacenter1",
            None,
        );
        assert!(
            section.contains("keyspace_prefix = \"mycompany\""),
            "config must use the supplied prefix, got:\n{section}"
        );
        assert!(
            !section.contains("keyspace_prefix = \"extenddb\""),
            "config must not contain hardcoded 'extenddb' prefix, got:\n{section}"
        );
        assert!(section.contains("contact_points = [\"cassandra-node-1:9042\"]"));
    }

    /// `init` once left `username`/`password` commented out, so `serve`
    /// connected without credentials and a `PasswordAuthenticator` node
    /// refused it. The section must parse into the config `serve` reads,
    /// carrying the application role, including a password with TOML-special
    /// characters (a pre-existing role's password is not validated), and the
    /// `[storage.cassandra.tls]` of the file `init` read (issue #472).
    #[test]
    fn backend_config_section_carries_the_application_role() {
        let tls = CassandraTlsConfig {
            enabled: false,
            ca_path: Some(r#"/etc/extenddb/ca "a"\b 'c' #d.pem"#.to_owned()),
            server_name: Some("cassandra.internal".to_owned()),
            client_cert_path: Some("/etc/extenddb/client.pem".to_owned()),
            client_key_path: Some("/etc/extenddb/client-key.pem".to_owned()),
        };
        for (password, tls) in [
            ("extenddb-local-dev", None),
            (r#"a"b\c 'd' #e"#, None),
            ("", None),
            ("pw", Some(tls)),
        ] {
            let section = CassandraBootstrapper::backend_config_section(
                "127.0.0.1:9042",
                "pfx",
                "app_role",
                password,
                1,
                "datacenter1",
                tls.as_ref(),
            );
            let doc: toml::Table = toml::from_str(&section).expect("section parses");
            let table = doc
                .get("storage")
                .and_then(|s| s.get("cassandra"))
                .and_then(toml::Value::as_table)
                .expect("storage.cassandra");
            let boxed = crate::config::deserialize_config(table)
                .expect("section is a CassandraStorageConfig");
            let config = boxed
                .as_any()
                .downcast_ref::<CassandraStorageConfig>()
                .expect("cassandra config");
            // No message: the section holds the password.
            assert_eq!(config.username.as_deref(), Some("app_role"));
            assert!(
                config.password.as_deref() == Some(password),
                "password not carried"
            );
            assert_eq!(config.keyspace_prefix, "pfx");
            assert_eq!(config.tls, tls);
        }
    }

    /// `init` once wrote `replication_factor = 1` and `datacenter1` whatever
    /// it created its keyspaces with, so the account keyspaces `serve`
    /// created later could differ from the catalog's.
    #[test]
    fn backend_config_section_carries_the_replication() {
        let section = CassandraBootstrapper::backend_config_section(
            "127.0.0.1:9042",
            "pfx",
            "app_role",
            "pw",
            3,
            "dc-east.1",
            None,
        );
        let doc: toml::Value = toml::from_str(&section).expect("section parses");
        let config: crate::config::CassandraStorageConfig = doc
            .get("storage")
            .and_then(|s| s.get("cassandra"))
            .expect("storage.cassandra")
            .clone()
            .try_into()
            .expect("section is a CassandraStorageConfig");
        assert_eq!(config.replication_factor, 3);
        assert_eq!(config.datacenter, "dc-east.1");
    }

    #[test]
    fn replication_defaults_to_one_replica_in_datacenter1() {
        assert_eq!(
            super::resolve_replication(None, None, None).expect("defaults"),
            (1, "datacenter1".to_owned())
        );
    }

    #[test]
    fn replication_flags_are_used_without_a_config_file() {
        assert_eq!(
            super::resolve_replication(Some("3"), Some("dc1"), None).expect("flags"),
            (3, "dc1".to_owned())
        );
    }

    /// The config file's datacenter was once ignored for `datacenter1`.
    #[test]
    fn replication_comes_from_the_config_file() {
        assert_eq!(
            super::resolve_replication(None, None, Some((3, "dc1"))).expect("file"),
            (3, "dc1".to_owned())
        );
        assert_eq!(
            super::resolve_replication(Some("3"), Some("dc1"), Some((3, "dc1")))
                .expect("agreeing flags"),
            (3, "dc1".to_owned())
        );
    }

    #[test]
    fn a_replication_flag_that_disagrees_with_the_config_file_is_refused() {
        for (rf, dc) in [(Some("1"), None), (None, Some("dc2"))] {
            let err = super::resolve_replication(rf, dc, Some((3, "dc1")))
                .expect_err("conflict refused")
                .to_string();
            assert!(err.contains("conflicts with config file"), "{err}");
        }
    }

    /// The bootstrapper refuses an RF that is not a positive integer, as
    /// clap does for the flag: from `--replication-factor`, and from the
    /// config file on `init --overwrite`.
    #[test]
    fn a_replication_factor_that_is_not_a_positive_integer_is_refused() {
        for rf in ["0", "-1", "three", ""] {
            let err = super::resolve_replication(Some(rf), None, None)
                .expect_err("refused")
                .to_string();
            assert!(err.contains("must be a positive integer"), "{rf}: {err}");
        }
        let err = super::resolve_replication(None, None, Some((0, "dc1")))
            .expect_err("zero in the file refused")
            .to_string();
        assert!(err.contains("must be a positive integer"), "{err}");
    }

    /// The error names where the bad datacenter came from: the flag, or the
    /// config file on `init --overwrite`.
    #[test]
    fn a_bad_datacenter_error_names_its_source() {
        let from_flag = super::resolve_replication(None, Some("dc 1"), None)
            .expect_err("refused")
            .to_string();
        assert!(from_flag.contains("--datacenter"), "{from_flag}");

        let from_file = super::resolve_replication(None, None, Some((1, "dc 1")))
            .expect_err("refused")
            .to_string();
        assert!(
            from_file.contains("datacenter in the config file")
                && !from_file.contains("--datacenter"),
            "{from_file}"
        );
    }

    #[test]
    fn a_datacenter_that_would_break_the_create_keyspace_is_refused() {
        for dc in ["", "dc'1", "dc 1", "dc1}"] {
            assert!(
                super::resolve_replication(None, Some(dc), None).is_err(),
                "{dc:?} accepted"
            );
        }
    }

    /// `init` with an `--extenddb-pass` that differs from the config file's
    /// password refuses, and the error carries neither password (issue #1441).
    /// The refusal comes before any connection, so no Cassandra is needed.
    #[tokio::test]
    async fn init_password_conflict_error_has_neither_password() {
        const FILE_PASS: &str = "file-pass-sentinel-1441";
        const CLI_PASS: &str = "cli-pass-sentinel-1441";
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("extenddb.toml");
        std::fs::write(
            &path,
            format!(
                "[storage.cassandra]\ncontact_points = [\"localhost:9042\"]\n\
                 username = \"extenddb\"\npassword = \"{FILE_PASS}\"\n"
            ),
        )
        .expect("write config");
        let args = vec!["--extenddb-pass".to_owned(), CLI_PASS.to_owned()];
        let err =
            match CassandraBootstrapper::from_config(path.to_str().expect("utf-8"), &args).await {
                Ok(_) => panic!("a conflicting --extenddb-pass must be refused"),
                Err(e) => format!("{e} / {e:?}"),
            };
        assert!(err.contains("--extenddb-pass"), "{err}");
        assert!(
            !err.contains(FILE_PASS) && !err.contains(CLI_PASS),
            "the error carries a password: {err}"
        );
    }

    /// `init` refuses a contact point with a `?` from its flag before it
    /// connects, as the loader refuses one from the file: the connection
    /// string `init_target()` carries would read the rest as its TLS query.
    #[tokio::test]
    async fn init_refuses_a_question_mark_in_the_contact_point_flag() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("absent.toml");
        let args = ["--cassandra-contact-points", "127.0.0.1:18690?tls=false&x="].map(String::from);
        let err =
            match CassandraBootstrapper::from_config(path.to_str().expect("utf-8"), &args).await {
                Ok(_) => panic!("a contact point with a `?` must be refused"),
                Err(e) => e.to_string(),
            };
        assert!(
            err.contains("contact_points: \"127.0.0.1:18690?tls=false&x=\" holds a `?`"),
            "{err}"
        );
    }

    /// The config file of the child run of
    /// `init_refuses_tls_variables_before_it_connects`.
    const TLS_VARIABLE_CHILD_CONFIG: &str = "EXTENDDB_TEST_TLS_VARIABLE_CHILD_CONFIG";

    /// The child run: `from_config` with the config file the parent wrote
    /// and the TLS variable the parent set. Returns at once in any other run.
    #[tokio::test]
    async fn tls_variable_child() {
        let Some(path) = std::env::var_os(TLS_VARIABLE_CHILD_CONFIG) else {
            return;
        };
        let Err(e) = CassandraBootstrapper::from_config(path.to_str().expect("utf-8"), &[]).await
        else {
            panic!("connected");
        };
        println!("=== refused: {e}");
    }

    /// With an `EXTENDDB__STORAGE__CASSANDRA__TLS__<KEY>` variable set, in
    /// either case, `init` and `destroy` refuse before they connect to the
    /// contact point. The config file has no TLS section, so a connection
    /// would be in plaintext. Each run is a child process, which has the
    /// variable in its environment.
    #[test]
    fn init_refuses_tls_variables_before_it_connects() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("local address").port();
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("extenddb.toml");
        std::fs::write(
            &path,
            format!("[storage.cassandra]\ncontact_points = [\"127.0.0.1:{port}\"]\n"),
        )
        .expect("write config");
        for variable in [
            "EXTENDDB__STORAGE__CASSANDRA__TLS__CA_PATH",
            "extenddb__storage__cassandra__tls__server_name",
        ] {
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "bootstrapper::tests::tls_variable_child"])
                .args(["--nocapture", "--test-threads=1"])
                .env(TLS_VARIABLE_CHILD_CONFIG, &path)
                .env(variable, "/etc/extenddb/cassandra-ca.pem")
                .output()
                .expect("child");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success(), "{variable}: {output:?}");
            let refused = format!(
                "=== refused: Internal error: {variable} set in the environment, and init and \
                 destroy read \
                 [storage.cassandra.tls] from the config file only: write the section into {}",
                path.display()
            );
            assert!(stdout.contains(&refused), "{variable}: {stdout}");
            let accepted = listener.accept().map(|(_, from)| from);
            assert!(
                accepted
                    .as_ref()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock),
                "{variable}: the contact point got a connection: {accepted:?}"
            );
        }
    }
}
