// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb catalog-check`: integrity check for the catalog and data databases.
//!
//! Detects data relations no catalog row names, catalog rows whose data
//! relations are gone, and catalog inconsistencies. Refuses to run while the
//! server is up (PID file check).
//!
//! The data relations are named by the storage backend from catalog ids, so
//! checks 1 and 2 run through the backend's `DiagnosticsStore`, which
//! computes the expected names with the same functions the engine uses to
//! create them. Checks 3 and 4 read the catalog with raw `sqlx` queries, as
//! the command always has; they need direct access to cross-reference catalog
//! rows against each other.
//!
//! Only a PostgreSQL catalog answers those queries, so the command opens a
//! PostgreSQL connection on PostgreSQL only. Another backend's connection
//! string is not a PostgreSQL URL, and it can hold that backend's password.
//! On another backend checks 3 and 4 do not run, checks 1 and 2 run if its
//! `DiagnosticsStore` implements them, and the command prints each check
//! that did not run with the reason.

use clap::Args;
use sqlx::postgres::PgPoolOptions;

use extenddb_config as config;
use extenddb_storage::diagnostics::{DiagError, OrphanDrop, StorageRelationCheck};

/// Why checks 3 and 4 do not run on a backend other than PostgreSQL.
const POSTGRES_ONLY: &str = "this check runs on PostgreSQL only";

#[derive(Args)]
pub struct CatalogCheckArgs {
    /// Path to configuration file
    #[arg(short, long, default_value = "extenddb.toml")]
    config: String,

    /// Clean up orphaned tables (default: report only)
    #[arg(long)]
    fix: bool,
}

// A linear sequence of 4 independent checks. Splitting it into helpers would
// scatter the logic without improving readability, and each helper would need
// the same pool and fix parameters threaded through.
#[allow(clippy::too_many_lines)]
pub async fn run(args: CatalogCheckArgs, release: &str) -> anyhow::Result<()> {
    if !std::path::Path::new(&args.config).exists() {
        anyhow::bail!(
            "Config file '{}' not found. Run 'extenddb init' to set up a deployment, \
             or use --config <path> to specify a different location.",
            args.config,
        );
    }
    let app_config = config::load(&args.config)?;
    let port = app_config.server.port;
    let run_dir = config::expand_tilde(&app_config.server.run_dir);

    // Refuse to run while server is up. A server configured with port 0
    // names its PID file for the port the system gave it, so then every PID
    // file in the run directory counts.
    let pid_paths: Vec<std::path::PathBuf> = if port == 0 {
        std::fs::read_dir(&run_dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("extenddb-") && name.ends_with(".pid"))
            })
            .collect()
    } else {
        vec![extenddb_config::pid_file_path(&run_dir, port)]
    };
    for pid_path in pid_paths {
        if let Ok(contents) = std::fs::read_to_string(&pid_path)
            && let Ok(pid) = contents.trim().parse::<i32>()
            && crate::util::is_process_alive(pid)
        {
            anyhow::bail!(
                "Server is running (PID {pid}). Stop it with `extenddb stop` before \
                 running catalog-check."
            );
        }
    }

    println!("=== extenddb catalog-check ===");
    let mut errors = 0u32;
    let mut not_run = 0u32;

    // Connect to catalog, on PostgreSQL only (see the module comment).
    let catalog_pool = if crate::util::is_postgres() {
        // This pool is the driver's own, not the backend's: the warnings the
        // backend logs where it connects are logged here.
        extenddb_storage::operations::warn_before_connect(app_config.storage.connection_config());
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(app_config.storage.connection_config())
            .await
            .map_err(|e| anyhow::anyhow!("Cannot connect to catalog: {e}"))?;
        println!("Connected to catalog.");
        Some(pool)
    } else {
        None
    };

    // The key that opens the data database connection string row of a
    // catalog with a key ring: the KEK of `[auth.encryption] key_file`, read
    // after the locked key store is set up, as `verify` reads it (RFC-0000
    // sections 7 and 12). Without `key_file`, the catalog key, which opens no
    // such row.
    let key_source = crate::util::status_key_source(&app_config, true)?;

    // On another backend, the catalog status as `verify` reads it, before
    // the diagnostics store opens: the read writes nothing, so a catalog
    // that no `init` created is refused and not created.
    if catalog_pool.is_none()
        && let Some(migrations) = extenddb_storage::migrations::installed()
    {
        use extenddb_storage::migrations::{CatalogStatus, MigrationError, Target, advice};
        let location = app_config.storage.connection_config();
        let target = Target {
            key_source: key_source.clone(),
            ..Target::at(location)
        };
        let refusal = match migrations.status(&target).await {
            Ok(status @ CatalogStatus::Uninitialized) => Some(MigrationError::Status(status)),
            Ok(_) => None,
            Err(e) => Some(e),
        };
        if let Some(e) = refusal {
            let shown = config::redact_password(location);
            let advice = advice::AdviceFor::new(
                release,
                shown,
                Some(migrations),
                &target,
                Some(&args.config),
            );
            anyhow::bail!("{}", advice::error_message(&e, &advice.advice()));
        }
        println!("Connected to catalog.");
    }

    // The backend's own view of its data relations. It connects to the data
    // database the catalog names, and refuses a catalog that names none, as
    // this command always has.
    let diag_store = extenddb_storage::diagnostics_store::create_diagnostics_store(
        app_config.storage.connection_config(),
    )
    .await
    .map_err(|e| anyhow::anyhow!("Cannot open the storage backend's diagnostics: {e}"))?;
    // A store that does not implement the comparison gives the reason that
    // checks 1 and 2 print.
    let compared = diag_store.check_storage_relations(&key_source).await;
    let (relations, relations_not_run) = match compared {
        Ok(relations) => {
            println!("Compared data relations with the catalog.");
            (relations, None)
        }
        Err(DiagError::Unsupported(reason)) => (StorageRelationCheck::default(), Some(reason)),
        Err(DiagError::NotConfigured(msg)) => anyhow::bail!("{msg}"),
        Err(e) => anyhow::bail!("Cannot compare data relations with the catalog: {e}"),
    };
    println!();

    // Check 1: Orphaned data tables (in data DB but no catalog row names them).
    println!("--- Checking for orphaned data tables...");
    if let Some(reason) = &relations_not_run {
        println!("  NOT RUN: {reason}");
        not_run += 1;
    } else if relations.orphaned.is_empty() {
        println!("  OK: No orphaned tables.");
    } else {
        println!("  FOUND: {} orphaned table(s):", relations.orphaned.len());
        for name in &relations.orphaned {
            println!("    - {name}");
        }
        errors += u32::try_from(relations.orphaned.len()).unwrap_or(u32::MAX);

        if args.fix {
            println!("  Cleaning up orphaned tables...");
            // The backend waits for the index changes in flight, checks each
            // relation against the catalog again, and drops each one that no
            // row names with a short lock wait of its own.
            match diag_store
                .drop_orphaned_relations(&key_source, relations.orphaned.clone())
                .await
            {
                Ok(outcomes) => {
                    for (name, outcome) in &outcomes {
                        match outcome {
                            OrphanDrop::Dropped => println!("    Dropped: {name}"),
                            OrphanDrop::AlreadyGone => println!(
                                "    Already gone: {name} (another session dropped it first)"
                            ),
                            OrphanDrop::Kept(reason) => println!("    Kept: {name} ({reason})"),
                            OrphanDrop::Failed(e) => println!("    FAILED to drop {name}: {e}"),
                        }
                    }
                }
                Err(e) => println!("  FAILED to clean up orphaned tables: {e}"),
            }
        }
    }

    // Check 2: Missing data tables (a catalog row names them, data DB lacks them).
    println!("--- Checking for missing data tables...");
    if let Some(reason) = &relations_not_run {
        println!("  NOT RUN: {reason}");
        not_run += 1;
    } else if relations.missing.is_empty() {
        println!("  OK: All catalog tables have backing data tables.");
    } else {
        println!(
            "  FOUND: {} missing data table(s):",
            relations.missing.len()
        );
        for entry in &relations.missing {
            println!("    - {} ({})", entry.relation, entry.owner);
        }
        errors += u32::try_from(relations.missing.len()).unwrap_or(u32::MAX);
    }

    // Check 3: Indexes without parent table in catalog.
    println!("--- Checking for orphaned index catalog entries...");
    if let Some(catalog_pool) = &catalog_pool {
        let orphaned_indexes: Vec<(String,)> = sqlx::query_as(
            "SELECT i.index_name FROM indexes i \
             LEFT JOIN tables t ON i.table_id = t.table_id \
             WHERE t.table_id IS NULL",
        )
        .fetch_all(catalog_pool)
        .await?;
        if orphaned_indexes.is_empty() {
            println!("  OK: No orphaned index catalog entries.");
        } else {
            println!(
                "  FOUND: {} orphaned index catalog entries:",
                orphaned_indexes.len()
            );
            for (name,) in &orphaned_indexes {
                println!("    - {name}");
            }
            errors += u32::try_from(orphaned_indexes.len()).unwrap_or(u32::MAX);
        }
    } else {
        println!("  NOT RUN: {POSTGRES_ONLY}");
        not_run += 1;
    }

    // Check 4: Tables stuck in transitional states.
    println!("--- Checking for stuck transitions...");
    if let Some(catalog_pool) = &catalog_pool {
        let stuck: Vec<(String, String)> = sqlx::query_as(
            "SELECT table_name, table_status FROM tables \
             WHERE table_status IN ('CREATING', 'DELETING') \
             AND status_transition_at < NOW() - INTERVAL '10 minutes'",
        )
        .fetch_all(catalog_pool)
        .await?;
        if stuck.is_empty() {
            println!("  OK: No stuck transitions.");
        } else {
            println!("  FOUND: {} stuck table(s):", stuck.len());
            for (name, status) in &stuck {
                println!("    - {name} ({status})");
            }
            errors += u32::try_from(stuck.len()).unwrap_or(u32::MAX);
        }
    } else {
        println!("  NOT RUN: {POSTGRES_ONLY}");
        not_run += 1;
    }

    println!();
    if errors == 0 && not_run > 0 {
        println!("=== 0 issue(s) found; {not_run} check(s) did not run ===");
    } else if errors == 0 {
        println!("=== HEALTHY: All catalog checks passed ===");
    } else {
        println!("=== {errors} issue(s) found ===");
        if !args.fix {
            println!("Run with --fix to clean up orphaned data tables.");
        }
        std::process::exit(1);
    }

    Ok(())
}
