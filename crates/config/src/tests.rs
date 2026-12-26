// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `extenddb_config`.

use super::*;

#[test]
fn server_region_outside_the_arn_class_is_a_startup_warning() {
    let mut server = ServerConfig::default();
    assert!(server.startup_warnings().is_empty(), "default region");
    server.region = "LOCAL".to_owned();
    let warnings = server.startup_warnings();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].title.contains("server.region"));
}

#[test]
fn expand_tilde_with_home() {
    let home = std::env::var("HOME").unwrap();
    assert_eq!(expand_tilde("~/foo/bar"), format!("{home}/foo/bar"));
    assert_eq!(expand_tilde("~"), home);
}

#[test]
fn expand_tilde_no_tilde() {
    assert_eq!(expand_tilde("/absolute/path"), "/absolute/path");
    assert_eq!(expand_tilde("relative/path"), "relative/path");
}

#[test]
fn expand_tilde_not_home_prefix() {
    // ~user should NOT be expanded (we only handle ~/...)
    assert_eq!(expand_tilde("~user/foo"), "~user/foo");
}

#[test]
fn pid_file_path_formats_port() {
    assert_eq!(
        pid_file_path("/run/extenddb", 18443),
        PathBuf::from("/run/extenddb/extenddb-18443.pid")
    );
}

/// Build a config from the same environment source `load` uses, fed
/// from the given variables instead of the process environment, over an
/// optional TOML file body.
fn config_from(file: &str, vars: &[(&str, &str)]) -> config::Config {
    let mut env = config::Map::new();
    for (name, value) in vars {
        env.insert((*name).to_owned(), (*value).to_owned());
    }
    config::Config::builder()
        .add_source(config::File::from_str(file, config::FileFormat::Toml))
        .add_source(environment(env))
        .build()
        .expect("sources build")
}

/// Issue #539: a list key set through the environment arrives as one
/// string and deserializes to the list the array form gives.
#[test]
fn import_and_export_paths_load_from_environment_variables() {
    let cfg = config_from(
        "",
        &[
            ("EXTENDDB__IMPORT__PATHS", "/data/in, /data/shared"),
            ("EXTENDDB__EXPORT__PATHS", "/data/out"),
        ],
    );
    let import: ImportExportPathConfig = cfg.get("import").expect("import section");
    assert_eq!(import.paths, vec!["/data/in", "/data/shared"]);
    let export: ImportExportPathConfig = cfg.get("export").expect("export section");
    assert_eq!(export.paths, vec!["/data/out"]);
}

/// The environment overrides the file's array, and an empty variable is an
/// empty list.
#[test]
fn an_environment_list_replaces_the_file_array() {
    let file = "[import]\npaths = [\"/from/file\"]\n[export]\npaths = [\"/from/file\"]\n";
    let cfg = config_from(
        file,
        &[
            ("EXTENDDB__IMPORT__PATHS", "/from/env"),
            ("EXTENDDB__EXPORT__PATHS", ""),
        ],
    );
    let import: ImportExportPathConfig = cfg.get("import").expect("import section");
    assert_eq!(import.paths, vec!["/from/env"]);
    let export: ImportExportPathConfig = cfg.get("export").expect("export section");
    assert!(export.paths.is_empty());
    // Without the variables the file array is read as written.
    let cfg = config_from(file, &[]);
    let import: ImportExportPathConfig = cfg.get("import").expect("import section");
    assert_eq!(import.paths, vec!["/from/file"]);
}

/// The `[storage.<backend>]` table is handed to the backend as raw TOML,
/// and an environment value reaches it as a string. The backends'
/// `string_coerce` fields exist for this shape; this pins it so the
/// backend-level string-form tests stay a faithful reproduction.
#[test]
fn storage_section_values_from_the_environment_arrive_as_strings() {
    let cfg = config_from(
        "[storage.sqlite]\npath = \":memory:\"\n",
        &[
            ("EXTENDDB__STORAGE__SQLITE__POOL_SIZE", "4"),
            (
                "EXTENDDB__STORAGE__CASSANDRA__CONTACT_POINTS",
                "a:9042,b:9042",
            ),
        ],
    );
    let storage: toml::Value = cfg.get("storage").expect("storage table");
    assert_eq!(
        storage["sqlite"]["pool_size"],
        toml::Value::String("4".to_owned())
    );
    assert_eq!(
        storage["cassandra"]["contact_points"],
        toml::Value::String("a:9042,b:9042".to_owned())
    );
}

/// `collect_vars` over an environment of `(name, value)` byte pairs in
/// order: the settings it reads, or the name (as the error prints it) of
/// the variable it refuses.
#[cfg(unix)]
#[test]
fn collect_vars_keeps_extenddb_variables_and_refuses_them_when_not_utf8() {
    use std::os::unix::ffi::OsStringExt;
    type Vars = &'static [(&'static [u8], &'static [u8])];
    type Settings = &'static [(&'static str, &'static str)];
    let cases: [(&str, Vars, Result<Settings, &str>); 13] = [
        ("other value not UTF-8", &[(b"LANG_X", b"\xff")], Ok(&[])),
        ("other name not UTF-8", &[(b"LANG_\xff", b"1")], Ok(&[])),
        ("other variable", &[(b"LANG_X", b"C.UTF-8")], Ok(&[])),
        (
            "one underscore",
            &[(b"EXTENDDB_SERVER__PORT", b"\xff")],
            Ok(&[]),
        ),
        ("prefix inside", &[(b"XEXTENDDB__SERVER", b"\xff")], Ok(&[])),
        (
            "setting",
            &[(b"EXTENDDB__SERVER__PORT", b"9000")],
            Ok(&[("server.port", "9000")]),
        ),
        (
            "setting in lowercase",
            &[(b"extenddb__server__port", b"9000")],
            Ok(&[("server.port", "9000")]),
        ),
        (
            "setting value not UTF-8",
            &[(b"EXTENDDB__SERVER__REGION", b"us-\xff")],
            Err(r#""EXTENDDB__SERVER__REGION""#),
        ),
        (
            "setting name not UTF-8",
            &[(b"EXTENDDB__SERVER__\xff", b"1")],
            Err(r#""EXTENDDB__SERVER__\xFF""#),
        ),
        (
            "other variable not UTF-8, then a setting",
            &[
                (b"LANG_\xff", b"\xff"),
                (b"EXTENDDB__SERVER__PORT", b"9000"),
            ],
            Ok(&[("server.port", "9000")]),
        ),
        (
            "two settings",
            &[
                (b"EXTENDDB__SERVER__PORT", b"1"),
                (b"EXTENDDB__SERVER__REGION", b"eu-west-1"),
            ],
            Ok(&[("server.port", "1"), ("server.region", "eu-west-1")]),
        ),
        (
            "one setting in two letter cases",
            &[
                (b"EXTENDDB__SERVER__PORT", b"1"),
                (b"extenddb__server__port", b"2"),
            ],
            Ok(&[("server.port", "2")]),
        ),
        (
            "one setting with `.` and with `__`",
            &[
                (b"EXTENDDB__SERVER.PORT", b"1"),
                (b"EXTENDDB__SERVER__PORT", b"2"),
            ],
            Ok(&[("server.port", "2")]),
        ),
    ];
    for (row, vars, expected) in cases {
        let vars = vars.iter().map(|(name, value)| {
            (
                OsString::from_vec(name.to_vec()),
                OsString::from_vec(value.to_vec()),
            )
        });
        let settings: Result<config::Map<String, config::ValueKind>, String> = collect_vars(vars)
            .map(|settings| {
                settings
                    .into_iter()
                    .map(|(key, value)| (key, value.kind))
                    .collect()
            })
            .map_err(|error| error.to_string());
        let expected = expected
            .map(|settings| {
                settings
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).into()))
                    .collect()
            })
            .map_err(|name| {
                format!(
                    "environment variable {name} is not valid UTF-8; every EXTENDDB__ \
                     variable is a setting, and a setting must be UTF-8 text. Unset it, or \
                     give it a UTF-8 name and value."
                )
            });
        assert_eq!(settings, expected, "{row}");
    }
}

/// `server.foreground` as `load` reads it: the file's `[server]` table, then
/// `EXTENDDB__SERVER__FOREGROUND` over it.
fn foreground_from(file: &str, var: Option<&str>) -> Result<bool, String> {
    let vars: Vec<_> = var
        .map(|v| ("EXTENDDB__SERVER__FOREGROUND", v))
        .into_iter()
        .collect();
    config_from(file, &vars)
        .get::<ServerConfig>("server")
        .map(|server| server.foreground)
        .map_err(|e| e.to_string())
}

/// Issue #138: foreground mode is off unless the file or the environment
/// turns it on, and the environment wins over the file.
#[test]
fn server_foreground_is_read_from_the_file_and_the_environment() {
    assert!(!ServerConfig::default().foreground);
    assert_eq!(foreground_from("[server]\n", None), Ok(false), "default");
    assert_eq!(
        foreground_from("[server]\nforeground = true\n", None),
        Ok(true),
        "file"
    );
    assert_eq!(
        foreground_from("[server]\nforeground = false\n", None),
        Ok(false),
        "file off"
    );
    for value in ["1", "true", "TRUE", "yes", "On"] {
        assert_eq!(
            foreground_from("[server]\n", Some(value)),
            Ok(true),
            "environment {value:?}"
        );
    }
    for value in ["0", "false", "no", "OFF"] {
        assert_eq!(
            foreground_from("[server]\nforeground = true\n", Some(value)),
            Ok(false),
            "environment {value:?} over the file"
        );
    }
    assert_eq!(
        foreground_from("[server]\nforeground = false\n", Some("1")),
        Ok(true),
        "environment over the file"
    );
}

/// A value that is not a boolean is refused.
#[test]
fn server_foreground_refuses_a_value_that_is_not_a_boolean() {
    for (file, var) in [
        ("[server]\n", Some("maybe")),
        ("[server]\n", Some("")),
        ("[server]\n", Some("2")),
        ("[server]\nforeground = \"maybe\"\n", None),
    ] {
        let err = foreground_from(file, var).expect_err("not a boolean");
        assert!(
            err.contains("expected a boolean"),
            "{file:?} {var:?}: {err}"
        );
    }
}

/// A stand-in for the Cassandra section's deserializer: a required key and
/// one table, `tls`, both refusing unknown keys as the real ones do.
fn cassandra_section(table: &toml::Table) -> Result<(), String> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Tls {
        ca_path: Option<String>,
        server_name: Option<String>,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Section {
        contact_points: Vec<String>,
        tls: Option<Tls>,
    }
    extenddb_storage::config::parse_table::<Section>(table, "cassandra").map(drop)
}

/// A stand-in for a backend section with no table, as PostgreSQL's, SQLite's
/// and MongoDB's: a required key and an optional scalar.
fn flat_section(table: &toml::Table) -> Result<(), String> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Section {
        connection_string: String,
        path: Option<String>,
    }
    extenddb_storage::config::parse_table::<Section>(table, "postgres").map(drop)
}

/// The `[storage]` table of a TOML file body.
fn storage_table(file: &str) -> toml::Table {
    let root: toml::Table = file.parse().expect("the file is TOML");
    root["storage"].as_table().expect("[storage] table").clone()
}

/// Issue #1638: `[storage.tls]`, the Cassandra TLS section written one level
/// too high, is refused with the key and the section it was meant to be,
/// rather than dropped so that the sessions connect in plaintext.
#[test]
fn a_table_under_storage_that_names_no_backend_is_refused() {
    let storage = storage_table(
        "[storage]\nbackend = \"cassandra\"\n\
         [storage.cassandra]\ncontact_points = [\"127.0.0.1:9042\"]\n\
         [storage.tls]\nca_path = \"/etc/ca.pem\"\nserver_name = \"node1\"\n",
    );
    assert_eq!(
        check_storage_keys(&storage, "cassandra", cassandra_section),
        Err(
            "unknown key `tls` in [storage]; it accepts `backend` and the \
             [storage.postgres|sqlite|mongodb|cassandra] sections; \
             did you mean [storage.cassandra.tls]?"
                .to_owned()
        )
    );
}

/// An unknown key that is not a table, such as a top-level key placed after
/// the `[storage]` header, is refused without the section hint.
#[test]
fn a_scalar_under_storage_other_than_backend_is_refused() {
    let storage = storage_table(
        "[storage]\nbackend = \"sqlite\"\ndocs_dir = \"/docs\"\n\
         [storage.sqlite]\npath = \":memory:\"\n",
    );
    assert_eq!(
        check_storage_keys(&storage, "sqlite", flat_section),
        Err(
            "unknown key `docs_dir` in [storage]; it accepts `backend` and the \
             [storage.postgres|sqlite|mongodb|cassandra] sections"
                .to_owned()
        )
    );
}

/// `backend` and the sections of all four backends stay accepted, so one
/// file can carry every backend's section; so does a file without `backend`.
#[test]
fn storage_accepts_backend_and_every_backend_section() {
    let storage = storage_table(
        "[storage]\nbackend = \"postgres\"\n\
         [storage.postgres]\nconnection_string = \"postgresql://localhost/c\"\n\
         [storage.sqlite]\npath = \":memory:\"\n\
         [storage.mongodb]\nconnection_string = \"mongodb://localhost\"\n\
         [storage.cassandra]\ncontact_points = [\"127.0.0.1:9042\"]\n\
         [storage.cassandra.tls]\nca_path = \"/etc/ca.pem\"\n",
    );
    assert_eq!(
        check_storage_keys(&storage, "postgres", flat_section),
        Ok(())
    );
    let storage = storage_table("[storage.sqlite]\npath = \":memory:\"\n");
    assert_eq!(check_storage_keys(&storage, "sqlite", flat_section), Ok(()));
}

/// An environment variable that names a table outside the backend sections
/// reaches `[storage]` as that table and is refused like the file form.
#[test]
fn a_storage_table_from_the_environment_that_names_no_backend_is_refused() {
    let cfg = config_from(
        "[storage.cassandra]\ncontact_points = \"127.0.0.1:9042\"\n",
        &[("EXTENDDB__STORAGE__TLS__CA_PATH", "/etc/ca.pem")],
    );
    let storage: toml::Table = cfg.get("storage").expect("storage table");
    let err =
        check_storage_keys(&storage, "cassandra", cassandra_section).expect_err("`tls` is refused");
    assert!(
        err.contains("unknown key `tls`") && err.contains("[storage.cassandra.tls]"),
        "{err}"
    );
    let cfg = config_from(
        "[storage.cassandra]\ncontact_points = \"127.0.0.1:9042\"\n",
        &[("EXTENDDB__STORAGE__CASSANDRA__TLS__CA_PATH", "/etc/ca.pem")],
    );
    let storage: toml::Table = cfg.get("storage").expect("storage table");
    assert_eq!(
        check_storage_keys(&storage, "cassandra", cassandra_section),
        Ok(())
    );
}

/// The installed backend's own section is accepted when its name is not one
/// of the four in-tree backends, as for a backend built out of tree.
#[test]
fn storage_accepts_the_installed_backend_section_by_its_own_name() {
    let storage = storage_table(
        "[storage]\nbackend = \"foodb\"\n[storage.foodb]\nendpoint = \"x\"\n\
         [storage.postgres]\nconnection_string = \"postgresql://localhost/c\"\n",
    );
    assert_eq!(check_storage_keys(&storage, "foodb", flat_section), Ok(()));
    // The name is accepted only as the installed backend's.
    assert_eq!(
        check_storage_keys(&storage, "postgres", flat_section),
        Err(
            "unknown key `foodb` in [storage]; it accepts `backend` and the \
             [storage.postgres|sqlite|mongodb|cassandra] sections"
                .to_owned()
        )
    );
}

/// A misspelled backend section is pointed at the installed backend's
/// section, not nested under it.
#[test]
fn a_misspelled_backend_section_is_pointed_at_the_installed_one() {
    for (key, backend) in [
        ("postgresql", "postgres"),
        ("mongo", "mongodb"),
        ("sqlite3", "sqlite"),
        ("cass", "cassandra"),
        ("Postgresql", "postgres"),
    ] {
        let storage = storage_table(&format!("[storage.{key}]\nx = 1\n"));
        assert_eq!(
            check_storage_keys(&storage, backend, flat_section),
            Err(format!(
                "unknown key `{key}` in [storage]; it accepts `backend` and the \
                 [storage.postgres|sqlite|mongodb|cassandra] sections; \
                 did you mean [storage.{backend}]?"
            )),
            "{key}"
        );
    }
}

/// The nested hint names only a section the installed backend has: a backend
/// without a `tls` table gives `[storage.tls]` no hint, nor a table that names
/// a scalar key of the backend or a key it does not have at all.
#[test]
fn the_nested_hint_names_only_a_section_the_backend_has() {
    for key in ["tls", "pg", "casandra", "path"] {
        let storage = storage_table(&format!(
            "[storage]\nbackend = \"postgres\"\n[storage.{key}]\nca_path = \"/etc/ca.pem\"\n"
        ));
        assert_eq!(
            check_storage_keys(&storage, "postgres", flat_section),
            Err(format!(
                "unknown key `{key}` in [storage]; it accepts `backend` and the \
                 [storage.postgres|sqlite|mongodb|cassandra] sections"
            )),
            "{key}"
        );
    }
    // Cassandra has `tls` but not `pg` or `casandra`.
    for (key, hint) in [
        ("tls", "; did you mean [storage.cassandra.tls]?"),
        ("pg", ""),
        ("casandra", ""),
    ] {
        let storage = storage_table(&format!("[storage.{key}]\nca_path = \"/etc/ca.pem\"\n"));
        assert_eq!(
            check_storage_keys(&storage, "cassandra", cassandra_section),
            Err(format!(
                "unknown key `{key}` in [storage]; it accepts `backend` and the \
                 [storage.postgres|sqlite|mongodb|cassandra] sections{hint}"
            )),
            "{key}"
        );
    }
}
