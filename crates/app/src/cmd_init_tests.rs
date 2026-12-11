// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `init` under the migration lock: a store that is not a catalog is created
//! through its migrations, a catalog whose migrations are applied and that
//! has no admin user is finished with the rows it lacks, and a catalog with
//! an admin user is refused.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use extenddb_storage::bootstrapper::{AdminBootstrapResult, Bootstrapper};
use extenddb_storage::management_store::OpResult;
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, HeldLock, Kind, LedgerRow, Listed, MigrationError,
    MigrationId, Pending, RunKind, RunReport, StoreKind, Target,
};

use super::init_on_runner;

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, entry: &str) {
    log.lock().unwrap().push(entry.to_owned());
}

struct FakeMigrations {
    status: CatalogStatus,
    log: Log,
}

#[async_trait]
impl CatalogMigrations for FakeMigrations {
    fn listed(&self, _id: MigrationId) -> Listed {
        Listed::NotApplicable("fake")
    }
    fn backup_advice(&self, target: &Target) -> String {
        format!("back up {}", target.location)
    }
    async fn status(&self, _target: &Target) -> Result<CatalogStatus, MigrationError> {
        record(&self.log, "status");
        Ok(self.status.clone())
    }
    async fn catalog_ledger(&self, _: &Target) -> Result<Vec<LedgerRow>, MigrationError> {
        Ok(Vec::new())
    }
    async fn lock(&self, target: &Target, _: Duration) -> Result<HeldLock, MigrationError> {
        record(&self.log, "lock");
        Ok(HeldLock::new(target.location.as_str(), ()))
    }
    async fn run(
        &self,
        _lock: &HeldLock,
        _release: &str,
        kind: RunKind,
    ) -> Result<RunReport, MigrationError> {
        assert_eq!(kind, RunKind::Create);
        record(&self.log, "run the migrations");
        Ok(RunReport::default())
    }
    async fn forget(&self, _lock: &HeldLock, _id: u32) -> Result<(), MigrationError> {
        unreachable!("init forgets nothing")
    }
    async fn release(&self, _lock: HeldLock) {
        record(&self.log, "release");
    }
}

struct FakeBootstrapper {
    admin: bool,
    log: Log,
}

#[async_trait]
impl Bootstrapper for FakeBootstrapper {
    async fn ensure_app_user(&self) -> OpResult<()> {
        Ok(())
    }
    async fn grant_app_role_to_admin(&self) -> OpResult<()> {
        Ok(())
    }
    async fn create_catalog_db(&self) -> OpResult<()> {
        Ok(())
    }
    async fn create_data_db(&self) -> OpResult<()> {
        Ok(())
    }
    async fn record_data_connection(&self) -> OpResult<()> {
        record(&self.log, "data connection");
        Ok(())
    }
    async fn bootstrap_encryption_key(&self) -> OpResult<()> {
        record(&self.log, "encryption key");
        Ok(())
    }
    async fn bootstrap_default_account(&self) -> OpResult<()> {
        record(&self.log, "default account");
        Ok(())
    }
    async fn bootstrap_admin_user(
        &self,
        _env_user: Option<&str>,
        _env_password: Option<&str>,
    ) -> OpResult<AdminBootstrapResult> {
        record(&self.log, "admin user");
        Ok(AdminBootstrapResult {
            username: "admin".to_owned(),
            generated_password: Some("generated".to_owned()),
            already_existed: false,
            from_env: false,
        })
    }
    async fn has_admin_user(&self) -> OpResult<bool> {
        record(&self.log, "has an admin user?");
        Ok(self.admin)
    }
    async fn list_table_names(&self) -> OpResult<Vec<String>> {
        Ok(Vec::new())
    }
    async fn get_data_db_name(&self) -> OpResult<Option<String>> {
        Ok(None)
    }
    async fn drop_databases(&self, _data_db: &str) -> OpResult<()> {
        unreachable!("init drops nothing")
    }
    fn catalog_database_name(&self) -> String {
        "fake".to_owned()
    }
    fn endpoint_info(&self) -> String {
        "fake".to_owned()
    }
    fn catalog_connection_url(&self) -> String {
        "fake://catalog".to_owned()
    }
    fn hold(&self, _lock: &HeldLock) {
        record(&self.log, "hold");
    }
    fn generate_backend_config_section(&self) -> String {
        String::new()
    }
}

/// `init_on_runner` on a catalog of `status` whose admin users `admin`
/// says exist: its result and every call it made and line it printed
/// (`say: <line>`), in order.
async fn init(status: CatalogStatus, admin: bool) -> (anyhow::Result<String>, Vec<String>) {
    let log = Log::default();
    let migrations = FakeMigrations {
        status,
        log: Arc::clone(&log),
    };
    let bootstrapper = FakeBootstrapper {
        admin,
        log: Arc::clone(&log),
    };
    let said = Arc::clone(&log);
    let mut say = move |line: &str| record(&said, &format!("say: {line}"));
    let result = init_on_runner(
        &bootstrapper,
        &migrations,
        "1.0.0-test",
        (None, None),
        &mut say,
    )
    .await
    .map(|admin| admin.username);
    let calls = log.lock().unwrap().clone();
    (result, calls)
}

const CREATING: &str = "say: --- Creating the catalog through its migrations...";

const ROWS: [&str; 5] = [
    "hold",
    "encryption key",
    "default account",
    "admin user",
    "data connection",
];

fn calls(first: &[&str], last: &[&str]) -> Vec<String> {
    first.iter().chain(last).map(|c| (*c).to_owned()).collect()
}

#[tokio::test]
async fn a_store_that_is_not_a_catalog_is_created_then_given_its_rows() {
    let (result, log) = init(CatalogStatus::Uninitialized, false).await;
    assert_eq!(result.expect("init"), "admin");
    let mut expected = calls(&["lock", "status", CREATING, "run the migrations"], &ROWS);
    expected.push("release".to_owned());
    assert_eq!(log, expected);
}

/// What an `init` stopped after its migrations leaves: every migration is
/// recorded and there is no admin user. `init` runs no migration, prints
/// one line saying it finishes a stopped `init` before the rows, and writes
/// the rows, each of which the backend writes only when it is missing.
#[tokio::test]
async fn a_current_catalog_without_an_admin_user_is_finished_without_a_migration() {
    let latest = MigrationId::LATEST.number();
    let current = CatalogStatus::Current { version: latest };
    let (result, log) = init(current, false).await;
    assert_eq!(result.expect("init"), "admin");
    let finishing = format!(
        "say: --- Finishing a stopped init: the catalog is at migration {latest} and has no \
         admin user."
    );
    let mut expected = calls(
        &["lock", "status", "has an admin user?", finishing.as_str()],
        &ROWS,
    );
    expected.push("release".to_owned());
    assert_eq!(log, expected);
}

/// A catalog with an admin user, and one whose migrations are not all
/// applied, are refused as initialized, with nothing run or written and the
/// lock released. The output is what `init` printed before it finished
/// stopped catalogs: the line before the migrations, then the refusal.
#[tokio::test]
async fn a_catalog_with_an_admin_user_or_pending_migrations_is_refused() {
    let current = CatalogStatus::Current {
        version: MigrationId::LATEST.number(),
    };
    let (result, log) = init(current, true).await;
    let message = result.expect_err("refused").to_string();
    assert_eq!(
        message,
        format!(
            "the catalog is already initialized (the catalog is at migration {}); use \
             'extenddb migrate' for pending migrations",
            MigrationId::LATEST.number()
        )
    );
    assert_eq!(
        log,
        calls(
            &["lock", "status", "has an admin user?", CREATING],
            &["release"]
        )
    );

    let behind = CatalogStatus::Behind {
        version: Some(1),
        pending: vec![Pending {
            id: 2,
            name: "resource_tag_condition_keys",
            store: StoreKind::Catalog,
            store_name: "fake".to_owned(),
            kind: Kind::Breaking,
        }],
    };
    let (result, log) = init(behind, false).await;
    let message = result.expect_err("refused").to_string();
    assert!(message.contains("already initialized"), "{message}");
    assert_eq!(log, calls(&["lock", "status", CREATING], &["release"]));
}

mod admin_variables {
    use std::ffi::OsString;

    use super::super::admin_from_env;

    fn os(value: &str) -> Option<OsString> {
        Some(OsString::from(value))
    }

    fn refusal(user: Option<OsString>, password: Option<OsString>) -> String {
        admin_from_env(user, password)
            .expect_err("refused")
            .to_string()
    }

    /// An unset or empty variable is no value, so `init` generates it.
    #[test]
    fn an_unset_or_empty_variable_is_no_value() {
        assert_eq!(admin_from_env(None, None).unwrap(), (None, None));
        assert_eq!(admin_from_env(os(""), os("")).unwrap(), (None, None));
    }

    /// A name and a password the management API accepts are passed on as given.
    #[test]
    fn a_valid_name_and_password_are_passed_on() {
        let (user, password) = admin_from_env(os("ops-Admin_1"), os("Made-up-pw-1")).unwrap();
        assert_eq!(user.as_deref(), Some("ops-Admin_1"));
        assert_eq!(password.as_deref(), Some("Made-up-pw-1"));
    }

    /// The name rule is 1 to 64 letters, digits, `-` or `_`, as in the
    /// management API: 64 characters pass, 65 and any other character fail.
    #[test]
    fn the_admin_name_follows_the_management_api_rule() {
        assert!(admin_from_env(os(&"a".repeat(64)), None).is_ok());
        assert!(admin_from_env(os("a"), None).is_ok());
        for bad in [
            "a".repeat(65),
            "ops admin".to_owned(),
            "ops.admin".to_owned(),
            "ops/admin".to_owned(),
            "opsé".to_owned(),
            "ops\nadmin".to_owned(),
        ] {
            assert_eq!(
                refusal(os(&bad), None),
                "EXTENDDB_ADMIN_USER is not valid: admin_name must be 1-64 characters, \
                 alphanumeric, hyphens, or underscores",
                "{bad:?}"
            );
        }
    }

    /// The password limit is 72 bytes, the bcrypt limit, not 72 characters.
    #[test]
    fn the_admin_password_is_limited_to_72_bytes() {
        assert!(admin_from_env(None, os(&"p".repeat(72))).is_ok());
        // 36 two-byte characters are 72 bytes; 37 are 74.
        assert!(admin_from_env(None, os(&"é".repeat(36))).is_ok());
        for bad in ["p".repeat(73), "é".repeat(37)] {
            assert_eq!(
                refusal(None, os(&bad)),
                "EXTENDDB_ADMIN_PASSWORD is not valid: password must not exceed 72 bytes \
                 (bcrypt limit)"
            );
        }
    }

    /// A refusal names the variable and the rule and never the value.
    #[test]
    fn a_refusal_does_not_show_the_value() {
        let long = "q".repeat(80);
        let message = refusal(os("bad name"), os(&long));
        assert!(
            !message.contains("bad name") && !message.contains(&long),
            "{message}"
        );
        let message = refusal(None, os(&long));
        assert!(!message.contains(&long), "{message}");
    }

    /// A value that is not UTF-8 is refused, as `append_secret_arg` refuses
    /// one for the other secrets of `init`. It is not read as unset.
    #[cfg(unix)]
    #[test]
    fn a_value_that_is_not_utf8_is_refused() {
        use std::os::unix::ffi::OsStringExt;
        let bad = || Some(OsString::from_vec(vec![b'a', 0xff, b'b']));
        assert_eq!(
            refusal(bad(), None),
            "EXTENDDB_ADMIN_USER must contain valid UTF-8"
        );
        assert_eq!(
            refusal(None, bad()),
            "EXTENDDB_ADMIN_PASSWORD must contain valid UTF-8"
        );
    }

    /// The name and the password `init` generates when the variables are unset
    /// pass the management API's checks, so the default path still works.
    #[test]
    fn the_generated_default_passes_the_checks() {
        use extenddb_storage::admin_credentials::{validate_admin_name, validate_admin_password};
        validate_admin_name("admin").unwrap();
        for _ in 0..200 {
            let generated = extenddb_storage::bootstrapper::helpers::generate_random_password();
            validate_admin_password(&generated).unwrap();
            admin_from_env(os("admin"), Some(OsString::from(generated))).unwrap();
        }
    }
}
