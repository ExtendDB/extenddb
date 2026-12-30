// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the Cassandra migration table that need no database.

use extenddb_storage::migrations::{
    Body, Kind, Migration, MigrationId, RELEASED_THROUGH, StoreKind, check_released,
    refuse_additive,
};

use super::{ACCOUNT_BASELINE, CATALOG_BASELINE, RELEASED, migration};

#[test]
fn the_released_bodies_match_their_checksums() {
    let lines = check_released("cassandra", migration, RELEASED, RELEASED_THROUGH)
        .unwrap_or_else(|e| panic!("{e}"));
    println!("{lines}");
}

#[test]
fn no_migration_is_additive_before_the_old_binary_job() {
    refuse_additive("cassandra", migration).unwrap_or_else(|e| panic!("{e}"));
}

/// The text a stored creation time reads as, which a principal's
/// `aws:userid` hashes: what an earlier release read
/// (`from_unix_timestamp(millis / 1000)`), what this release reads, and what
/// it reads once migration 14 has set the time to whole seconds, which is
/// the earlier release's text. `time` writes no fraction for a whole second
/// in RFC 3339. The last row is before 1970, where `/ 1000` divides toward
/// zero.
#[test]
fn migration_14_gives_a_creation_time_the_text_an_earlier_release_read() {
    use crate::cassandra_util::timestamp_to_datetime;
    use extenddb_storage::management_store::OpError;
    use time::format_description::well_known::Rfc3339;

    let text = |time: time::OffsetDateTime| time.format(&Rfc3339).expect("RFC 3339");
    let read = |millis| text(timestamp_to_datetime::<OpError>(millis, "test").expect("a time"));
    for (stored, earlier, now) in [
        (1_123, "1970-01-01T00:00:01Z", "1970-01-01T00:00:01.123Z"),
        (1_999, "1970-01-01T00:00:01Z", "1970-01-01T00:00:01.999Z"),
        (1_000, "1970-01-01T00:00:01Z", "1970-01-01T00:00:01Z"),
        (-1_500, "1969-12-31T23:59:59Z", "1969-12-31T23:59:58.5Z"),
    ] {
        let before = time::OffsetDateTime::from_unix_timestamp(stored / 1000).expect("a time");
        assert_eq!(text(before), earlier, "{stored}");
        assert_eq!(read(stored), now, "{stored}");
        let migrated = super::m0014_principal_creation_seconds::whole_seconds(stored);
        assert_eq!(read(migrated), earlier, "{stored}");
    }
}

/// Every `ALTER TABLE ... ADD` of migration 1's catalog body is read as a
/// column that may be missing from a table an `init` left, and each one is
/// a column of migration 1's schema.
#[test]
fn the_columns_migration_1_adds_with_alter_are_read_from_its_body() {
    let added = super::baseline_added_columns();
    let statements = CATALOG_BASELINE
        .lines()
        .filter(|line| line.trim_start().starts_with("ALTER TABLE"))
        .count();
    assert_eq!(added.len(), statements, "{added:?}");
    assert!(
        added.contains(&("tables", "ttl_backfill_cursor")),
        "{added:?}"
    );
    assert!(
        added.contains(&("backups_by_arn", "definition")),
        "{added:?}"
    );
    let expected: super::postcheck::Definitions =
        serde_json::from_str(super::CATALOG_EXPECTED).expect("expected definitions");
    for (table, column) in &added {
        assert!(
            expected.columns.contains_key(&format!("{table}.{column}")),
            "{table}.{column} is not in migration 1's schema"
        );
    }
}

#[test]
fn every_migration_records_a_row_in_the_catalog_and_names_its_stores() {
    for id in MigrationId::ALL {
        let kinds = migration(id).store_kinds();
        assert_eq!(kinds.first(), Some(&StoreKind::Catalog), "{id}");
        assert!(!kinds.contains(&StoreKind::Data), "{id}");
    }
    assert_eq!(
        migration(MigrationId::Baseline).store_kinds(),
        [StoreKind::Catalog, StoreKind::Account]
    );
    assert_eq!(
        migration(MigrationId::ResourceTagConditionKeys).store_kinds(),
        [StoreKind::Catalog]
    );
    for id in [
        MigrationId::SortKeyDefinitions,
        MigrationId::IndexTableBaseKey,
        MigrationId::RestoreProgress,
    ] {
        assert!(matches!(migration(id), Migration::NotApplicable(_)), "{id}");
    }
    for id in MigrationId::ALL {
        if let Migration::Applies { kind, .. } = migration(id) {
            assert_eq!(kind, Kind::Breaking, "{id}");
        }
    }
}

#[test]
fn the_baselines_write_no_setting_except_deleting_the_marker() {
    for (store, text) in [("catalog", CATALOG_BASELINE), ("account", ACCOUNT_BASELINE)] {
        let statements = super::cql::statements("ks", store, text).expect(store);
        for statement in &statements {
            let upper = statement.text.to_ascii_uppercase();
            if upper.contains("KS.SETTINGS") && !upper.starts_with("CREATE TABLE") {
                assert_eq!(
                    statement.text, "DELETE FROM ks.settings WHERE key = 'resource_tag_migration'",
                    "{store}"
                );
            }
            if upper.starts_with("CREATE") {
                assert!(upper.contains("IF NOT EXISTS"), "{}", statement.text);
            }
            if upper.starts_with("ALTER TABLE") {
                assert!(upper.contains(" ADD IF NOT EXISTS "), "{}", statement.text);
            }
        }
    }
}

#[test]
fn migration_16_creates_deleted_table_streams_in_the_catalog_and_runs_again() {
    let migration = migration(MigrationId::DeletedTableStreams);
    assert_eq!(migration.store_kinds(), [StoreKind::Catalog]);
    let Body::File { text, .. } = &migration.bodies()[0].body else {
        panic!("migration 16's body is a file");
    };
    let statements = super::cql::statements("ks", "0016", text).expect("qualified");
    let texts: Vec<&str> = statements.iter().map(|s| s.text.as_str()).collect();
    assert_eq!(texts.len(), 2, "{texts:?}");
    assert!(texts[0].starts_with("CREATE TABLE IF NOT EXISTS ks.deleted_table_streams"));
    assert!(texts[0].contains("PRIMARY KEY ((account_id), table_name, table_id)"));
    assert_eq!(
        texts[1],
        "CREATE INDEX IF NOT EXISTS ON ks.deleted_table_streams (table_id)"
    );
}

#[test]
fn the_baselines_record_every_legacy_file() {
    // A release before 0.1.15 runs no legacy file once every version it knows is
    // recorded in its ledger.
    for version in 1..=5 {
        assert!(
            CATALOG_BASELINE.contains(&format!(
                "INSERT INTO schema_history (version, description) VALUES ({version}, "
            )),
            "catalog {version}"
        );
    }
    for version in 1..=2 {
        assert!(
            ACCOUNT_BASELINE.contains(&format!(
                "INSERT INTO schema_history (version, description) VALUES ({version}, "
            )),
            "account {version}"
        );
    }
    let baseline = migration(MigrationId::Baseline);
    let Body::File { text, .. } = &baseline.bodies()[0].body else {
        panic!("migration 1's catalog body is a file");
    };
    assert!(text.contains("CREATE TABLE IF NOT EXISTS extenddb_servers"));
}

#[test]
fn a_statement_under_the_lock_is_bounded_inside_the_lease_margin() {
    // A statement the holder sent before its deadline is done before its
    // row can expire, so a second migrator never runs beside it (the
    // module header's rule). CreateAccount holds no lease and gets the
    // longer bound a loaded node needs.
    let times = super::LeaseTimes::DEFAULT;
    assert!(super::backend::ddl_bound(true) < times.margin);
    // It is under the stall too, since the runner records progress when a
    // statement completes, so a statement that takes the whole bound does
    // not stop the renewal.
    assert!(super::backend::ddl_bound(true) < times.stall);
    assert_eq!(
        super::backend::ddl_bound(true),
        super::connect::LOCKED_DDL_TIMEOUT
    );
    // Measured on one node under ten parallel migration tests: a table drop
    // took 14.8 s, which the request timeout cut and this bound covers.
    assert!(super::backend::ddl_bound(true) >= std::time::Duration::from_secs(15));
    assert!(super::backend::ddl_bound(true) > super::connect::REQUEST_TIMEOUT);
    assert_eq!(
        super::backend::ddl_bound(false),
        super::connect::UNLOCKED_DDL_TIMEOUT
    );
    assert!(super::backend::ddl_bound(false) > super::backend::ddl_bound(true));
}

#[test]
fn the_settings_table_is_created_with_the_bound_of_a_schema_statement_outside_the_lock() {
    // init and migrate create the settings table before the lock exists,
    // because the lock is a row of it, so the CREATE TABLE holds no lease.
    // Under the request timeout it failed on a node shared with the direct
    // integration suite: "create the settings table: no answer within 10 s".
    assert_eq!(
        super::SETTINGS_TABLE_BOUND,
        super::connect::UNLOCKED_DDL_TIMEOUT
    );
    assert!(super::SETTINGS_TABLE_BOUND > super::connect::REQUEST_TIMEOUT);
}
