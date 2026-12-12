// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb destroy` — tear down a extenddb deployment (REQ-CAT-012).
//!
//! Reads config, enumerates tables, requires `--yes` to confirm, drops both
//! databases. The backup store (`[backup.store]`) is not touched: it is the
//! copy that survives destroy, and `extenddb backup purge --confirm` is the
//! command that deletes it.

use clap::Args;

use extenddb_config as config;

#[derive(Args)]
#[allow(clippy::doc_markdown)] // Clap help text, not rustdoc
pub struct DestroyArgs {
    /// Path to configuration file
    #[arg(short, long, default_value = "extenddb.toml")]
    config: String,

    /// PostgreSQL admin user (for DROP DATABASE)
    #[arg(long, default_value_t = config::whoami("postgres"))]
    pg_user: String,

    /// PostgreSQL admin password.
    /// Prefer `EXTENDDB_PG_PASSWORD` to keep the value out of process arguments.
    #[arg(long)]
    pg_pass: Option<String>,

    /// Confirm destruction (required, no interactive prompt). The backup store is left
    /// untouched; use `extenddb backup purge --confirm` to delete its backups.
    #[arg(long)]
    yes: bool,
}

pub async fn run(args: DestroyArgs) -> anyhow::Result<()> {
    if !std::path::Path::new(&args.config).exists() {
        anyhow::bail!(
            "Config file '{}' not found. Nothing to destroy, or use --config <path> \
             to specify a different location.",
            args.config,
        );
    }
    let app_config = config::load(&args.config)?;
    let backend = &app_config.storage.backend;

    // Collect CLI args for backend-specific parsing. The environment-sourced
    // secret is appended only to this in-process copy, not OS-visible argv.
    let mut cli_args: Vec<String> = std::env::args().collect();
    crate::util::append_secret_arg(
        &mut cli_args,
        "--pg-pass",
        std::env::var_os("EXTENDDB_PG_PASSWORD"),
        "EXTENDDB_PG_PASSWORD",
    )?;

    println!("=== extenddb destroy ===");
    println!("Config:           {}", args.config);
    println!();

    // Create bootstrap store for catalog queries and database teardown.
    let bootstrap =
        extenddb_storage::bootstrapper::create_bootstrapper(&args.config, &cli_args).await;

    let mut data_db = String::new();

    if let Ok(ref bootstrap) = bootstrap {
        let catalog_db = bootstrap.catalog_database_name();
        let endpoint = bootstrap.endpoint_info();
        println!("Catalog database: {catalog_db}");
        println!("{backend}:         {endpoint}");
        println!();

        println!("--- Tables in catalog:");
        let tables = bootstrap.list_table_names().await.unwrap_or_default();
        if tables.is_empty() {
            println!("  (none)");
        } else {
            for name in &tables {
                println!("  {name}");
            }
        }

        // Get data database name.
        if let Ok(Some(db)) = bootstrap.get_data_db_name().await {
            data_db = db;
            println!();
            println!("Data database:    {data_db}");
        }
    } else {
        println!("--- (could not connect to catalog)");
    }

    println!();
    println!("WARNING: This will permanently destroy ALL data in both databases.");
    println!(
        "The backup store ([backup.store]) is left untouched; `extenddb backup purge --confirm` \
         deletes its backups. Its extenddb-store.json names this catalog, so a catalog \
         re-created with `init` finds the store owned by another catalog (on the default \
         SQLite root, the server's warning, which leaves the store unconfigured) until \
         `extenddb backup sync --adopt-store` makes it the owner and gives its backups rows."
    );
    println!();

    if !args.yes {
        anyhow::bail!(
            "--yes is required to confirm destruction. This will permanently destroy \
             ALL data in both databases."
        );
    }

    // For drop, we need a fresh bootstrap store connected as admin (not to the
    // catalog DB we're about to drop). The existing bootstrap store's admin pool
    // connects to the `postgres` database, so we can reuse it.
    if !data_db.is_empty() {
        // Defense-in-depth: validate even though this came from the catalog.
        config::validate_identifier(&data_db, "data database name")?;
    }

    // Reconnect as admin for DDL operations (the catalog pool must be dropped
    // before we can DROP DATABASE).
    drop(bootstrap);
    let bootstrap = extenddb_storage::bootstrapper::create_bootstrapper(&args.config, &cli_args)
        .await
        .map_err(|e| {
            let e = crate::cmd_migrate::storage_err(e);
            // A connection string the bootstrapper refuses is not a failed
            // connection: nothing connected.
            if e.to_string().starts_with("Invalid connection string") {
                e
            } else {
                anyhow::anyhow!("Cannot connect as admin: {e}")
            }
        })?;

    bootstrap
        .drop_databases(&data_db)
        .await
        .map_err(crate::cmd_migrate::op_err)?;

    println!();
    println!("=== extenddb destroy complete ===");
    Ok(())
}
