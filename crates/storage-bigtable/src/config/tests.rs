// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `BigtableStorageConfig` and `deserialize_config`.

use super::*;

#[test]
fn default_config_does_not_point_at_emulator() {
    let cfg = BigtableStorageConfig::default();
    assert!(cfg.project_id.is_empty());
    assert!(cfg.instance_id.is_empty());
    assert_eq!(cfg.emulator_host, None);
}

#[test]
fn config_url_roundtrip_preserves_app_profile_and_pool_sizes() {
    let cfg = BigtableStorageConfig {
        project_id: "my-proj".to_string(),
        instance_id: "my-inst".to_string(),
        data_instance_id: Some("my-data-inst".to_string()),
        app_profile_id: Some("single-cluster-profile".to_string()),
        credentials_path: Some("/var/secrets/gcp key & sa.json".to_string()),
        pool_size: 48,
        catalog_pool_size: Some(12),
        ..BigtableStorageConfig::default()
    };
    let url = cfg.connection_string();
    assert!(url.contains("app_profile_id=single-cluster-profile"));
    assert!(url.contains("pool_size=48"));
    assert!(url.contains("catalog_pool_size=12"));

    let parsed = BigtableStorageConfig::from_connection_string(&url).unwrap();
    assert_eq!(parsed.project_id, "my-proj");
    assert_eq!(parsed.instance_id, "my-inst");
    assert_eq!(parsed.data_instance_id.as_deref(), Some("my-data-inst"));
    assert_eq!(
        parsed.app_profile_id.as_deref(),
        Some("single-cluster-profile")
    );
    assert_eq!(
        parsed.credentials_path.as_deref(),
        Some("/var/secrets/gcp key & sa.json")
    );
    assert_eq!(parsed.pool_size, 48);
    assert_eq!(parsed.catalog_pool_size, Some(12));

    let p1 = cfg.connection_config().as_ptr();
    let p2 = cfg.connection_config().as_ptr();
    assert_eq!(p1, p2);
}

#[test]
fn config_deserializes_app_profile_alias_and_emulator_aliases() {
    let raw = r#"
        project_id = "p1"
        instance_id = "i1"
        app_profile = "single-cluster"
    "#;
    let table: toml::Table = toml::from_str(raw).unwrap();
    let boxed = deserialize_config(&table).unwrap();
    let cfg = boxed
        .as_any()
        .downcast_ref::<BigtableStorageConfig>()
        .expect("BigtableStorageConfig");
    assert_eq!(cfg.app_profile_id.as_deref(), Some("single-cluster"));

    let p2 = BigtableStorageConfig::from_connection_string(
        "bigtable://proj/inst?emulator_host=127.0.0.1:9090&app_profile=prof1",
    )
    .unwrap();
    assert_eq!(p2.emulator_host.as_deref(), Some("127.0.0.1:9090"));
    assert_eq!(p2.app_profile_id.as_deref(), Some("prof1"));
}

#[test]
fn string_coercion_accepts_env_var_overrides() {
    let raw = r#"
        project_id = "p-env"
        instance_id = "i-env"
        pool_size = "32"
        catalog_pool_size = "10"
        sweeper_cadence_secs = "15"
        intent_timeout_secs = "45"
        ttl_scan_cadence_secs = "90"
        gsi_reconcile_cadence_secs = "120"
    "#;
    let table: toml::Table = toml::from_str(raw).expect("test TOML parses");
    let boxed = deserialize_config(&table).expect("string-coerced config");
    assert_eq!(boxed.max_connections(), 32);
    assert_eq!(boxed.max_catalog_connections(), 10);
    let cfg = boxed
        .as_any()
        .downcast_ref::<BigtableStorageConfig>()
        .expect("BigtableStorageConfig");
    assert_eq!(cfg.project_id, "p-env");
    assert_eq!(cfg.instance_id, "i-env");
    assert_eq!(cfg.pool_size, 32);
    assert_eq!(cfg.catalog_pool_size, Some(10));
    assert_eq!(cfg.sweeper_cadence_secs, 15);
    assert_eq!(cfg.intent_timeout_secs, 45);
    assert_eq!(cfg.ttl_scan_cadence_secs, 90);
    assert_eq!(cfg.gsi_reconcile_cadence_secs, 120);
}

#[test]
fn deserialize_refuses_with_the_key_named() {
    let parse_err = |doc: &str| {
        let table: toml::Table = toml::from_str(doc).expect("test TOML parses");
        deserialize_config(&table).expect_err(doc)
    };

    assert_eq!(
        deserialize_config(&toml::Table::new()).expect_err("missing project_id"),
        "Failed to parse bigtable config: missing field `project_id`"
    );
    assert_eq!(
        parse_err(r#"project_id = "p""#),
        "Failed to parse bigtable config: missing field `instance_id`"
    );

    let unknown = parse_err(
        r#"
        project_id = "p"
        instance_id = "i"
        replication_factor = 3
        "#,
    );
    assert!(
        unknown.starts_with(
            "Failed to parse bigtable config: unknown field `replication_factor`, expected one of"
        ),
        "unexpected unknown-field error: {unknown}"
    );

    let rows = [
        (
            r#"pool_size = "four""#,
            r#"Failed to parse bigtable config: pool_size: invalid u32 value "four": invalid digit found in string"#,
        ),
        (
            "pool_size = -1",
            "Failed to parse bigtable config: pool_size: invalid value: integer `-1`, expected a u32 or its string form",
        ),
        (
            r#"catalog_pool_size = "-1""#,
            r#"Failed to parse bigtable config: catalog_pool_size: invalid u32 value "-1": invalid digit found in string"#,
        ),
        (
            r#"sweeper_cadence_secs = "abc""#,
            r#"Failed to parse bigtable config: sweeper_cadence_secs: invalid u64 value "abc": invalid digit found in string"#,
        ),
        (
            r#"intent_timeout_secs = "sixty""#,
            r#"Failed to parse bigtable config: intent_timeout_secs: invalid u64 value "sixty": invalid digit found in string"#,
        ),
        (
            "intent_timeout_secs = -1",
            "Failed to parse bigtable config: intent_timeout_secs: invalid value: integer `-1`, expected a u64 or its string form",
        ),
        (
            "intent_timeout_secs = false",
            "Failed to parse bigtable config: intent_timeout_secs: invalid type: boolean `false`, expected a u64 or its string form",
        ),
        (
            r#"ttl_scan_cadence_secs = "-5""#,
            r#"Failed to parse bigtable config: ttl_scan_cadence_secs: invalid u64 value "-5": invalid digit found in string"#,
        ),
        (
            "gsi_reconcile_cadence_secs = -2",
            "Failed to parse bigtable config: gsi_reconcile_cadence_secs: invalid value: integer `-2`, expected a u64 or its string form",
        ),
        (
            "credentials_path = 12345",
            "Failed to parse bigtable config: credentials_path: invalid type: integer `12345`, expected a string",
        ),
    ];
    for (line, expected) in rows {
        let doc = format!("project_id = \"p\"\ninstance_id = \"i\"\n{line}");
        assert_eq!(parse_err(&doc), expected, "{line}");
    }
}
