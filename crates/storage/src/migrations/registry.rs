// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The migrations this binary carries, numbered once for every backend.
//!
//! The list below is the only place an id is added: it generates the enum,
//! [`MigrationId::ALL`], the names and the descriptions, and
//! [`MigrationId::LATEST`] is the last entry of `ALL`. Every backend's table
//! then fails to compile until it has an arm for the new id.

macro_rules! migration_ids {
    ($(
        $(#[$meta:meta])*
        $variant:ident = $number:literal, $name:literal, $description:literal;
    )+) => {
        /// A migration's number, the same on every backend. The discriminant
        /// is the id written to every ledger and never changes once released.
        #[repr(u32)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum MigrationId {
            $( $(#[$meta])* $variant = $number, )+
        }

        impl MigrationId {
            /// Every id this binary carries, in order.
            pub const ALL: [Self; [$($number),+].len()] = [$(Self::$variant),+];

            /// The name recorded beside the number, and used in file names.
            #[must_use]
            pub const fn name(self) -> &'static str {
                match self {
                    $( Self::$variant => $name, )+
                }
            }

            /// One line for `migrate --list`.
            #[must_use]
            pub const fn description(self) -> &'static str {
                match self {
                    $( Self::$variant => $description, )+
                }
            }
        }
    };
}

migration_ids! {
    /// Creates the catalog schema on an empty store and brings every released
    /// catalog to it.
    Baseline = 1, "baseline",
        "create the catalog schema, or bring a released catalog to it";
    /// Rewrites stored policies from `dynamodb:ResourceTag/<key>` to
    /// `aws:ResourceTag/<key>`.
    ResourceTagConditionKeys = 2, "resource_tag_condition_keys",
        "rewrite dynamodb:ResourceTag condition keys in stored policies to aws:ResourceTag";
    /// Restores sort key attribute definitions that the pre-fix `UpdateTable`
    /// deleted (#259).
    SortKeyDefinitions = 3, "sort_key_definitions",
        "restore sort key attribute definitions an UpdateTable before the #259 fix deleted";
    /// Gives every index table its base key index.
    IndexTableBaseKey = 4, "index_table_base_key",
        "give every secondary index table its base key index";
    /// Drops the `continuous_backups` table. The engine answers the
    /// point-in-time recovery operations without storage (#335), so no
    /// request reads or writes it. A later migration must not create a table
    /// named `continuous_backups`: `--reconverge` runs this drop again before
    /// it.
    DropContinuousBackups = 5, "drop_continuous_backups",
        "drop the continuous_backups table, which no request reads or writes since #335";
    /// Creates the catalog index of backups (`backup_index`), the restore
    /// job fields on the restore registrations, the maintenance claim record
    /// and the catalog id.
    BackupCatalogIndex = 6, "backup_catalog_index",
        "create the backup catalog index, the restore job fields, the maintenance claim \
         record and the catalog id";
    /// Adds the PostgreSQL `stream_pending` table. A write stores its stream
    /// record there, and the record gets its sequence number after the write
    /// commits, so a reader never passes a number that a later commit fills
    /// in (#808).
    StreamPending = 7, "stream_pending",
        "add stream_pending, which holds a PostgreSQL stream record until its write commits";
    /// Creates `restore_progress` in the PostgreSQL data database, where a
    /// store-backed restore records each data file it applied; the other
    /// backends keep that progress on the job record and have nothing to do.
    /// Declared `Kind::Breaking` on PostgreSQL although a new table is
    /// additive by CONTRIBUTING's step 4: declaring `Kind::Additive` needs
    /// the old-binary job, which does not exist yet.
    RestoreProgress = 8, "restore_progress",
        "create the restore progress table of store-backed restores in the PostgreSQL data \
         database";
    /// Adds a nullable `warm_throughput` column to the `tables` and `indexes`
    /// catalog tables, where the `WarmThroughput` a client set on a table or
    /// a global secondary index is stored.
    WarmThroughput = 9, "warm_throughput",
        "add a nullable warm_throughput column to the tables and indexes catalogs";
    /// Replaces the catalog's `metrics` table with `account_metrics`, whose
    /// key has the account a row was recorded for, so two accounts' tables
    /// of the same name keep their own rows (#728). The rows of `metrics`
    /// are dropped, not copied: they carry no account, and the server keeps
    /// metrics for a day. A later migration must not create a table named
    /// `metrics`: `--reconverge` runs migration 1, which creates it, and then
    /// this drop again before the later one.
    AccountMetrics = 10, "account_metrics",
        "replace the metrics table with account_metrics, keyed by account; drops the rows \
         recorded without one";
    /// Rewrites the stored documents that carry attribute names through the
    /// escape that lets a PostgreSQL catalog hold U+0000 in a name (#367).
    AttributeNameEscape = 11, "attribute_name_escape",
        "store attribute names through the escape that lets PostgreSQL jsonb hold U+0000";
    /// Makes every access key ID unique. PostgreSQL, SQLite and Cassandra key
    /// `access_keys` by the ID; MongoDB had no unique index on it, so an
    /// import stored a second key under an ID that a key already had.
    UniqueAccessKeyIds = 12, "unique_access_key_ids",
        "make every access key ID unique, which the MongoDB catalog did not enforce";
    /// Re-encodes the strings a PostgreSQL store holds from an earlier
    /// release into the escape that stores U+0000 (#364).
    EscapeControlChars = 13, "escape_control_chars",
        "re-encode the strings PostgreSQL stores so that they can hold U+0000";
    /// Sets the creation time of every Cassandra user and role to the whole
    /// second that earlier releases read, so that each keeps its
    /// `aws:userid` once creation times are read to the millisecond (#1831).
    PrincipalCreationSeconds = 14, "principal_creation_seconds",
        "set the creation times of Cassandra users and roles to whole seconds, which keeps \
         their aws:userid";
    /// Adds a nullable `table_class_updates` column to the `tables` catalog
    /// table. It holds the times of a table's `TableClass` changes of the
    /// last 30 days. After two changes in 30 days, UpdateTable refuses a
    /// `TableClass` that names `STANDARD` or `STANDARD_INFREQUENT_ACCESS`
    /// with no other member (#2013).
    TableClassUpdates = 15, "table_class_updates",
        "add a nullable table_class_updates column to the tables catalog";
    /// Gives the MongoDB `idempotency_tokens` collection a TTL index of 600 s
    /// in place of migration 1's 540 s. A `TransactWriteItems` token is then
    /// kept for 10 minutes, as on the service (#2485).
    IdempotencyTokenTtl = 16, "idempotency_token_ttl",
        "keep MongoDB TransactWriteItems tokens for 10 minutes: a TTL index of 600 s in place \
         of 540 s";
    /// Replaces the Cassandra catalog's `login_attempts` table with
    /// `login_attempts_by_principal` and `login_attempts_by_source`, which
    /// hold one row for each failed login: two failures in one millisecond
    /// are two rows (#2089), and the count of a source address reads one
    /// partition (#696). The rows of `login_attempts` are not copied: the
    /// limiter counts the failures of the last 15 minutes only. TRUNCATE
    /// empties `login_attempts` and keeps the table, which no release reads:
    /// under `CassandraAuthorizer` the application role may not drop it. A
    /// later migration must not give `login_attempts` a use on Cassandra:
    /// `--reconverge` runs this TRUNCATE again.
    LoginAttemptsBySource = 17, "login_attempts_by_source",
        "replace the Cassandra login_attempts table with one row per failed login, keyed by \
         principal and by source address; drops the recorded failures";
}

/// Highest id that has shipped in a release. Bodies at or below it are frozen:
/// each backend pins their checksums, kinds and convergent flags, and
/// `forget` refuses them. Each release PR raises it to the last id
/// (CONTRIBUTING.md, "Adding a catalog migration", step 7).
pub const RELEASED_THROUGH: u32 = 17;

impl MigrationId {
    /// The highest id this binary carries.
    pub const LATEST: Self = Self::ALL[Self::ALL.len() - 1];

    /// The number recorded in the ledgers.
    #[must_use]
    pub const fn number(self) -> u32 {
        self as u32
    }

    /// The id with this number, if this binary carries it.
    #[must_use]
    pub fn from_number(number: u32) -> Option<Self> {
        Self::ALL.into_iter().find(|id| id.number() == number)
    }
}

impl std::fmt::Display for MigrationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.number(), self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::{MigrationId, RELEASED_THROUGH};

    #[test]
    fn ids_are_numbered_from_one_without_gaps() {
        for (i, id) in MigrationId::ALL.iter().enumerate() {
            assert_eq!(id.number() as usize, i + 1, "{id:?}");
            assert_eq!(MigrationId::from_number(id.number()), Some(*id));
        }
        assert_eq!(MigrationId::ALL.last(), Some(&MigrationId::LATEST));
        assert_eq!(MigrationId::from_number(0), None);
        assert_eq!(
            MigrationId::from_number(MigrationId::LATEST.number() + 1),
            None
        );
    }

    #[test]
    fn names_are_unique_snake_case() {
        let mut names: Vec<&str> = MigrationId::ALL.iter().map(|id| id.name()).collect();
        for name in &names {
            assert!(
                name.chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                "{name}"
            );
        }
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), MigrationId::ALL.len());
    }

    #[test]
    fn the_released_bound_is_within_the_list() {
        assert!(RELEASED_THROUGH == 0 || MigrationId::from_number(RELEASED_THROUGH).is_some());
    }
}
