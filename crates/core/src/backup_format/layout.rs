// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Store key layout for a backup prefix, and the backup ARN.
//!
//! A backup lives under `<account_id>/<table_name>/<backup_id>/` in the store
//! and holds the fixed object names defined here plus numbered data files
//! under `data/`.
//!
//! This module is the one implementation of the backup id and the backup ARN
//! shape `arn:<partition>:dynamodb:<region>:<account>:table/<table>/backup/<id>`.
//! The engine and every storage backend reach it through
//! `extenddb_storage::util` (`check_backup_arn`, `parse_backup_arn`,
//! `is_backup_id`, `format_backup_id`, ...), which re-exports the functions
//! defined here; the field split itself is [`crate::arn::fields`], the same
//! split authorization uses, so the engine and authorization cannot read a
//! different resource from one string. One other reader remains:
//! `extenddb_storage::util::is_backup_resource_arn` splits the string with
//! its own `splitn(6, ':')` to tell a backup ARN from a table ARN. [`BackupArn`] is the owned form the off-host backup format
//! uses: it adds the store-prefix rules (a table name that is only dots is
//! refused, since `.` and `..` are path components) on top of
//! [`check_backup_arn`], and turns the ARN into a store prefix.
//!
//! Every component is validated on construction, whether it comes from an ARN
//! string or from the engine's own fields, so a prefix can never contain a
//! separator, a traversal component, or a control character: the store's key
//! validation is a second line, not the first.

use super::FormatError;
use super::error::truncated;

/// The `ExtendDB` manifest, written last; its presence marks a complete backup.
pub const EXTENDDB_MANIFEST_FILE: &str = "extenddb-manifest.json";

/// The sha256 of the manifest's bytes, written before the manifest. See
/// [`super::verify_manifest_checksum`] and, for the write order,
/// [`super::BackupDocuments`].
pub const MANIFEST_CHECKSUM_FILE: &str = "extenddb-manifest.sha256";

/// The `DynamoDB` export summary manifest.
pub const SUMMARY_MANIFEST_FILE: &str = "manifest-summary.json";

/// The `DynamoDB` export files manifest.
pub const FILES_MANIFEST_FILE: &str = "manifest-files.json";

/// The prefix that holds only data files, so `ImportTable` against it never
/// sees a manifest.
pub const DATA_PREFIX: &str = "data/";

/// The first component of a store key that is reserved for exports
/// (`<root>/exports/...`). No account id is spelled this way (account ids
/// are digits), and [`classify_store_key`] names it rather than relying on
/// that.
pub const EXPORTS_COMPONENT: &str = "exports";

/// The third component of a store key that is reserved for the change-log
/// archive (`<root>/<account>/<table>/changelog/...`). It is not a backup id.
pub const CHANGELOG_COMPONENT: &str = "changelog";

/// Longest table name `DynamoDB` accepts, kept here as a path-safety bound:
/// a longer component would exceed common filesystem name limits. The
/// engine's configurable minimum length is not enforced here; a shorter name
/// the engine accepted is a valid ARN component. The engine's
/// `max_table_name_length` can be raised above 255; a table with a longer
/// name has a backup ARN `check_backup_arn` accepts and this type refuses,
/// so the off-host backup path cannot write it (`CreateBackup` refuses it up
/// front through [`check_store_prefix_table_name`]).
pub const MAX_TABLE_NAME_LEN: usize = 255;

/// The key of the `index`-th data file within a backup prefix:
/// `data/000001.json.gz` for index 1.
#[must_use]
pub fn data_file_key(index: u32) -> String {
    format!("{DATA_PREFIX}{index:06}.json.gz")
}

// ---------------------------------------------------------------------------
// Backup id
// ---------------------------------------------------------------------------

/// Digits of the epoch-millisecond prefix of a backup id. The service
/// zero-pads to 14 (`01489602797149-73d8d5bc`); 13 digits cover today's
/// instants, so the padding is visible as a leading zero.
pub const BACKUP_ID_MILLIS_DIGITS: usize = 14;

/// Format a backup id from its parts: 14-digit zero-padded epoch
/// milliseconds, `-`, 8 lowercase hex digits. The random suffix is part of
/// the identifier, not decoration: a timestamp alone makes a backup id
/// derivable by anyone who knows roughly when the backup ran, and the suffix
/// keeps two backups created in the same millisecond apart.
/// `extenddb_storage::util::new_backup_id` draws the suffix.
#[must_use]
pub fn format_backup_id(epoch_millis: u64, suffix: u32) -> String {
    format!("{epoch_millis:0BACKUP_ID_MILLIS_DIGITS$}-{suffix:08x}")
}

fn all_digits(s: &str, n: usize) -> bool {
    s.len() == n && s.bytes().all(|b| b.is_ascii_digit())
}

/// Whether `s` is `n` lowercase hex digits.
pub(super) fn lower_hex(s: &str, n: usize) -> bool {
    s.len() == n
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Whether `id` is a backup id this codebase ever issued: 14 or 13 digits,
/// `-`, 8 lowercase hex digits (the 14-digit form is the current one; the
/// 13-digit form is what every backend issued before the shared id), or 13
/// bare digits (epoch milliseconds with no suffix, the form PostgreSQL issued
/// in v0.1.0 to v0.1.2 and MongoDB before its suffix was added). No build has
/// put a UUID in a backup ARN, so none is accepted.
#[must_use]
pub fn is_backup_id(id: &str) -> bool {
    match id.split_once('-') {
        Some((millis, suffix)) => {
            (all_digits(millis, BACKUP_ID_MILLIS_DIGITS)
                || all_digits(millis, BACKUP_ID_MILLIS_DIGITS - 1))
                && lower_hex(suffix, 8)
        }
        None => all_digits(id, BACKUP_ID_MILLIS_DIGITS - 1),
    }
}

/// The epoch milliseconds a backup id (or a whole backup ARN) was minted at,
/// or `None` if it is not in the shape [`format_backup_id`] produces.
#[must_use]
pub fn backup_id_epoch_millis(id_or_arn: &str) -> Option<u64> {
    let id = id_or_arn.rsplit('/').next()?;
    let (millis, suffix) = id.split_once('-')?;
    if !all_digits(millis, BACKUP_ID_MILLIS_DIGITS) || !lower_hex(suffix, 8) {
        return None;
    }
    millis.parse().ok()
}

/// The instant a backup id from [`format_backup_id`] was minted, as epoch
/// seconds with millisecond precision. This is the backup's
/// `BackupCreationDateTime`: the off-host backup job mints the id from the
/// instant its snapshot pinned (design 5.1), and the manifest parser requires
/// `backup_creation_date_time` to equal this value, so the ARN, the manifest
/// and the API agree on one instant.
#[must_use]
#[allow(clippy::cast_precision_loss)] // epoch ms fit f64's 53-bit mantissa
pub fn backup_creation_date_time(id_or_arn: &str) -> Option<f64> {
    backup_id_epoch_millis(id_or_arn).map(|ms| ms as f64 / 1000.0)
}

// ---------------------------------------------------------------------------
// Backup ARN
// ---------------------------------------------------------------------------

/// The parts of a well-formed backup ARN, borrowed from the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupArnParts<'a> {
    /// The ARN with one trailing line terminator removed
    /// ([`trim_backup_arn`]), as the other fields were read from it.
    pub arn: &'a str,
    pub partition: &'a str,
    pub region: &'a str,
    pub account_id: &'a str,
    pub table_name: &'a str,
    pub backup_id: &'a str,
}

/// Why a string is not a backup ARN, by the text the service answers for
/// `DescribeBackup`, `DeleteBackup` and `RestoreTableFromBackup` (measured on
/// `DynamoDB` in us-east-1 on 21 Nov 2026).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupArnError {
    /// Not `arn:<partition>:<service>:<region>:<account>:table/<name>/backup/<id>`
    /// with a partition and a service that are not empty, an account of
    /// `[0-9]`, a table name of `[a-zA-Z0-9_.-]` and an id of at least 3 UTF-16
    /// code units, or over [`MAX_BACKUP_ARN_LEN`] bytes. The service's text:
    /// `Invalid Backup ARN`. The service gives this text to an id of 0, 1 or 2
    /// UTF-16 code units and the text of [`Self::Id`] to one of 3. It counts
    /// the id as sent, a trailing line terminator included
    /// ([`short_backup_id`]).
    Invalid,
    /// A partition outside `[a-zA-Z0-9-]`, a service other than `dynamodb` or
    /// a region outside `[a-z0-9-]`. The service's text: `Invalid Request:
    /// BackupArn is not valid` (measured on 19 Dec 2026 for the partition and
    /// the service).
    Field,
    /// The backup id is neither the current shape nor one an earlier build
    /// issued (see [`is_backup_id`]), a control character or a `:` in it
    /// included. The service's text: `Invalid Request: BackupArn is not
    /// valid`. The engine answers the service's id shape in upper-case hex as
    /// not found when the partition is the one it serves.
    Id,
}

impl std::fmt::Display for BackupArnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "not a backup ARN",
            Self::Field => "a partition, service or region of another form",
            Self::Id => "not a backup id",
        })
    }
}

/// The longest `BackupArn` the service model accepts (`BackupArn` shape,
/// botocore 1.33.13: max 1024).
pub const MAX_BACKUP_ARN_LEN: usize = 1024;

/// Whether every byte is in `allowed` or an ASCII alphanumeric.
fn ascii_word(s: &str, allowed: &[u8]) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || allowed.contains(&b))
}

/// The region shape a backup ARN may carry: non-empty `[a-z0-9-]`. The
/// manifest checks a table ARN's region with the same predicate, the engine
/// checks `server.region` with it before forming a backup ARN at
/// `CreateBackup`, and the startup warning about `server.region` speaks for
/// it.
#[must_use]
pub fn is_region(s: &str) -> bool {
    ascii_word(s, b"-") && !s.bytes().any(|b| b.is_ascii_uppercase())
}

/// The store-prefix rules on a table name, the two inputs [`check_backup_arn`]
/// accepts that a [`BackupArn`] refuses: a name over [`MAX_TABLE_NAME_LEN`]
/// bytes, or made only of dots (`.` and `..` are path components; a longer
/// run of dots is a legal `DynamoDB` name but is refused to keep the rule
/// simple). The engine applies them at `CreateBackup`, before the ARN is
/// formed, so the refusal names the rule whatever the name's length.
///
/// # Errors
///
/// [`FormatError::InvalidArn`] naming the rule the name breaks.
pub fn check_store_prefix_table_name(table_name: &str) -> Result<(), FormatError> {
    if table_name.len() > MAX_TABLE_NAME_LEN {
        return Err(FormatError::InvalidArn(format!(
            "table name of {} bytes is longer than {MAX_TABLE_NAME_LEN}",
            table_name.len()
        )));
    }
    if table_name.bytes().all(|b| b == b'.') {
        return Err(FormatError::InvalidArn(format!(
            "table name {:?} is only dots",
            truncated(table_name)
        )));
    }
    Ok(())
}

/// Strip one trailing line terminator (`\r\n`, `\n`, `\r`, U+0085, U+2028 or
/// U+2029) from a `BackupArn`. The service ignores it and refuses every other
/// whitespace around the ARN (measured on 2026-11-21, the whitespace rows of
/// `tests/test_backup_restore_fidelity.py`). Other whitespace stays for
/// [`check_backup_arn`] to refuse. Authorization and the engine strip with
/// this function before they read the backup, so they act on the same
/// string.
#[must_use]
pub fn trim_backup_arn(arn: &str) -> &str {
    arn.strip_suffix("\r\n")
        .or_else(|| arn.strip_suffix(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']))
        .unwrap_or(arn)
}

/// The part of `arn` after its last `/` as sent, a trailing line terminator
/// included, when it is one or two UTF-16 code units long. The service counts
/// a backup id this way: `Invalid Backup ARN` for an id of one or two code
/// units, such as `1 `, ` \n` or `\r\r`, and `Invalid Request: BackupArn is
/// not valid` for an id of three that ends in a line terminator, such as
/// `  \n` (measured in December 2026). A character above U+FFFF is two code
/// units, so two U+1F600, or U+1F600 and `\n`, are not valid (measured on
/// 19 Dec 2026).
#[must_use]
pub fn short_backup_id(arn: &str) -> Option<&str> {
    let id = arn.rsplit_once('/').map_or("", |(_, id)| id);
    matches!(id.encode_utf16().count(), 1 | 2).then_some(id)
}

/// True when the backup id of `arn` as sent ([`short_backup_id`]) is one or
/// two whitespace characters. The service answers `Invalid Backup ARN` before
/// the IAM decision for an id of a space, two spaces, a tab or two line
/// feeds. It refuses an id of three spaces after that decision (both measured
/// on 2026-12-08). Its answer to an id of other whitespace, such as U+00A0,
/// was not measured. The server checks it before authorization on
/// DescribeBackup and DeleteBackup.
#[must_use]
pub fn has_blank_backup_id(arn: &str) -> bool {
    short_backup_id(arn).is_some_and(|id| id.trim().is_empty())
}

/// Format a backup ARN from its parts. The one place the string is built;
/// `extenddb_storage::util::backup_arn` and [`BackupArn`] call it.
#[must_use]
pub fn format_backup_arn(
    partition: &str,
    region: &str,
    account_id: &str,
    table_name: &str,
    backup_id: &str,
) -> String {
    format!("arn:{partition}:dynamodb:{region}:{account_id}:table/{table_name}/backup/{backup_id}")
}

/// Parse a backup ARN, or `None` if [`check_backup_arn`] refuses it.
#[must_use]
pub fn parse_backup_arn(arn: &str) -> Option<BackupArnParts<'_>> {
    check_backup_arn(arn).ok()
}

/// Parse a backup ARN after stripping one trailing line terminator with
/// [`trim_backup_arn`], with the length limit below applied to what remains,
/// refusing one that is not exactly six colon-separated fields, not
/// `arn:<partition>:dynamodb:...`, has an empty or malformed region, account,
/// or table name, a resource other than `table/<name>/backup/<id>`, a control
/// or non-ASCII character, more than [`MAX_BACKUP_ARN_LEN`] bytes, or an id
/// that is not a backup id ([`is_backup_id`]). A character no field allows is
/// refused with the class of the field it is in. The region and partition are
/// checked for shape only: an ARN in another region of the caller's account
/// resolves on the service, so the engine substitutes its own region rather
/// than refuse it, and the engine decides which partitions it serves.
///
/// The field split is [`crate::arn::fields`], shared with authorization.
///
/// # Errors
///
/// [`BackupArnError`], one class per service text.
pub fn check_backup_arn(arn: &str) -> Result<BackupArnParts<'_>, BackupArnError> {
    let sent = arn;
    let arn = trim_backup_arn(arn);
    if arn.len() > MAX_BACKUP_ARN_LEN {
        return Err(BackupArnError::Invalid);
    }
    let f = crate::arn::fields(arn).ok_or(BackupArnError::Invalid)?;
    // `fields` keeps any further `:` inside the resource. One in the backup
    // id is refused as `Id`, and one elsewhere in the resource as `Invalid`
    // by the checks below.
    if f.partition.is_empty()
        || f.service.is_empty()
        || f.account.is_empty()
        || !f.account.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(BackupArnError::Invalid);
    }
    let parts: Vec<&str> = f.resource.split('/').collect();
    let ["table", table_name, "backup", backup_id] = parts.as_slice() else {
        return Err(BackupArnError::Invalid);
    };
    // The table-name alphabet is CreateTable's, from the function CreateTable
    // calls (`validate_table_name_chars`), so a name CreateTable accepts is a
    // name this parser accepts. The id is counted as sent, its line
    // terminator included (`short_backup_id`).
    if table_name.is_empty()
        || crate::validation::validate_table_name_chars(table_name).is_err()
        || backup_id.is_empty()
        || short_backup_id(sent).is_some()
    {
        return Err(BackupArnError::Invalid);
    }
    if !ascii_word(f.partition, b"-") || f.service != "dynamodb" || !is_region(f.region) {
        return Err(BackupArnError::Field);
    }
    if !is_backup_id(backup_id) {
        return Err(BackupArnError::Id);
    }
    Ok(BackupArnParts {
        arn,
        partition: f.partition,
        region: f.region,
        account_id: f.account,
        table_name,
        backup_id,
    })
}

/// A validated backup ARN.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupArn {
    partition: String,
    region: String,
    account_id: String,
    table_name: String,
    backup_id: String,
}

impl BackupArn {
    /// Build an ARN from its components, validating each with the rules of
    /// [`check_backup_arn`] (the components are formatted and parsed back, so
    /// one that carries a `:` or `/` cannot shift the fields) plus the
    /// store-prefix rules: the table name is at most 255 bytes and is not
    /// made only of dots (`.` and `..` are path components; a longer run of
    /// dots is a legal `DynamoDB` name but is refused to keep the rule
    /// simple). The backup id must be one this codebase issues
    /// ([`is_backup_id`]), which no dot-only string is.
    ///
    /// # Errors
    ///
    /// Returns [`FormatError::InvalidArn`] naming the component that failed.
    pub fn new(
        partition: &str,
        region: &str,
        account_id: &str,
        table_name: &str,
        backup_id: &str,
    ) -> Result<Self, FormatError> {
        let formatted = format_backup_arn(partition, region, account_id, table_name, backup_id);
        let parts = check_backup_arn(&formatted).map_err(|e| {
            FormatError::InvalidArn(format!(
                "{e}: partition {:?}, region {:?}, account id {:?}, table name {:?}, \
                 backup id {:?}",
                truncated(partition),
                truncated(region),
                truncated(account_id),
                truncated(table_name),
                truncated(backup_id)
            ))
        })?;
        // A separator inside a component would have parsed back as different
        // fields, and a trailing line terminator on the backup id would have
        // been stripped away.
        if (
            parts.partition,
            parts.region,
            parts.account_id,
            parts.table_name,
            parts.backup_id,
        ) != (partition, region, account_id, table_name, backup_id)
        {
            return Err(FormatError::InvalidArn(format!(
                "a component contains a separator or surrounding whitespace: {:?}",
                truncated(&formatted)
            )));
        }
        Self::from_parts(&parts)
    }

    /// Parse an ARN of the shape
    /// `arn:<partition>:dynamodb:<region>:<account>:table/<table>/backup/<id>`
    /// with [`check_backup_arn`] and the store-prefix rules of [`Self::new`].
    ///
    /// # Errors
    ///
    /// Returns [`FormatError::InvalidArn`] when the string does not have that
    /// shape or a component fails validation.
    pub fn parse(arn: &str) -> Result<Self, FormatError> {
        // The input may come from an untrusted manifest; report a bounded
        // slice of it, not the whole string.
        let shown = || truncated(trim_backup_arn(arn));
        let parts = check_backup_arn(arn)
            .map_err(|e| FormatError::InvalidArn(format!("{:?}: {e}", shown())))?;
        Self::from_parts(&parts).map_err(|e| match e {
            FormatError::InvalidArn(reason) => {
                FormatError::InvalidArn(format!("{:?}: {reason}", shown()))
            }
            other => other,
        })
    }

    /// The store-prefix rules over already-checked parts
    /// ([`check_store_prefix_table_name`]): the two rules `check_backup_arn`
    /// does not apply, and the only two inputs it accepts that this type
    /// refuses.
    fn from_parts(parts: &BackupArnParts<'_>) -> Result<Self, FormatError> {
        check_store_prefix_table_name(parts.table_name)?;
        Ok(Self {
            partition: parts.partition.to_owned(),
            region: parts.region.to_owned(),
            account_id: parts.account_id.to_owned(),
            table_name: parts.table_name.to_owned(),
            backup_id: parts.backup_id.to_owned(),
        })
    }

    /// The ARN string.
    #[must_use]
    pub fn to_arn_string(&self) -> String {
        format_backup_arn(
            &self.partition,
            &self.region,
            &self.account_id,
            &self.table_name,
            &self.backup_id,
        )
    }

    /// The store key prefix for this backup:
    /// `<account_id>/<table_name>/<backup_id>/`.
    #[must_use]
    pub fn store_prefix(&self) -> String {
        format!(
            "{}/{}/{}/",
            self.account_id, self.table_name, self.backup_id
        )
    }

    /// Partition field (`aws`, `aws-cn`, `aws-us-gov`).
    #[must_use]
    pub fn partition(&self) -> &str {
        &self.partition
    }

    /// Region field.
    #[must_use]
    pub fn region(&self) -> &str {
        &self.region
    }

    /// Account id field.
    #[must_use]
    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    /// Table name from the resource path.
    #[must_use]
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// Backup id from the resource path.
    #[must_use]
    pub fn backup_id(&self) -> &str {
        &self.backup_id
    }

    /// Whether `other` names this backup: the same partition, account,
    /// table and backup id, in any region. A manifest a server of another
    /// region wrote names the backup in that region, and the row of the
    /// backup carries the region of the server that holds it; readers that
    /// compare the two accept a difference in the region alone.
    #[must_use]
    pub fn names_same_backup(&self, other: &Self) -> bool {
        self.partition == other.partition
            && self.account_id == other.account_id
            && self.table_name == other.table_name
            && self.backup_id == other.backup_id
    }

    /// This backup's ARN spelled in `region`, or `None` when `region` is
    /// not one an ARN can carry ([`check_backup_arn`]'s alphabet).
    #[must_use]
    pub fn in_region(&self, region: &str) -> Option<Self> {
        Self::new(
            &self.partition,
            region,
            &self.account_id,
            &self.table_name,
            &self.backup_id,
        )
        .ok()
    }
}

impl std::fmt::Display for BackupArn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_arn_string())
    }
}

impl std::str::FromStr for BackupArn {
    type Err = FormatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

// ---------------------------------------------------------------------------
// Store keys
// ---------------------------------------------------------------------------

/// What a key of a store listing is, relative to the backup prefixes
/// [`BackupArn::store_prefix`] forms. See [`classify_store_key`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreKey<'a> {
    /// Fewer than four components: a file at the root (the store's identity
    /// file), or one directly in an account's or a table's directory. No
    /// object of a backup has such a key.
    Outside,
    /// Under a reserved component, the one named: [`EXPORTS_COMPONENT`] first,
    /// or [`CHANGELOG_COMPONENT`] third.
    Reserved(&'static str),
    /// Under `<a>/<b>/<c>/`, whose three components are not the prefix of a
    /// backup a manifest can describe.
    NotABackup {
        /// `<a>/<b>/<c>/`, a slice of the key.
        prefix: &'a str,
        /// Why, with the untrusted components cut to a bounded length.
        reason: String,
    },
    /// Under the prefix of a backup.
    Backup {
        /// `<account>/<table>/<backup_id>/`, a slice of the key, equal to
        /// [`BackupArn::store_prefix`] of every ARN with these components.
        prefix: &'a str,
        /// The account id component.
        account_id: &'a str,
        /// The table name component.
        table_name: &'a str,
        /// The backup id component, in the 14-digit shape
        /// [`format_backup_id`] produces.
        backup_id: &'a str,
    },
}

/// Classify a key of a store listing (relative to the store's root): under a
/// backup prefix `<account>/<table>/<backup_id>/`, under a reserved component,
/// under three components that are not a backup prefix, or outside every
/// prefix.
///
/// A backup prefix is one whose components [`BackupArn::new`] accepts, in any
/// partition and region (so a component carrying a separator, surrounding
/// whitespace, a control or non-ASCII character, or a traversal component
/// such as `..` is refused), and whose id has the 14-digit shape: only that
/// shape carries the instant a manifest's `backup_creation_date_time` must
/// equal, so a prefix under an earlier build's id (13 digits, with or without
/// a suffix) holds no manifest this build can read.
#[must_use]
pub fn classify_store_key(key: &str) -> StoreKey<'_> {
    let mut parts = key.splitn(4, '/');
    let account_id = parts.next().unwrap_or_default();
    let table_name = parts.next();
    if account_id == EXPORTS_COMPONENT && table_name.is_some() {
        return StoreKey::Reserved(EXPORTS_COMPONENT);
    }
    let (Some(table_name), Some(backup_id), Some(_)) = (table_name, parts.next(), parts.next())
    else {
        return StoreKey::Outside;
    };
    if backup_id == CHANGELOG_COMPONENT {
        return StoreKey::Reserved(CHANGELOG_COMPONENT);
    }
    let prefix = &key[..account_id.len() + table_name.len() + backup_id.len() + 3];
    match store_prefix_problem(account_id, table_name, backup_id) {
        Some(reason) => StoreKey::NotABackup { prefix, reason },
        None => StoreKey::Backup {
            prefix,
            account_id,
            table_name,
            backup_id,
        },
    }
}

/// The account id, table name and backup id of the backup prefix `key` is
/// under, or `None` when [`classify_store_key`] finds it outside every backup
/// prefix, under a reserved component, or under components that are not a
/// backup prefix.
#[must_use]
pub fn parse_store_prefix(key: &str) -> Option<(&str, &str, &str)> {
    match classify_store_key(key) {
        StoreKey::Backup {
            account_id,
            table_name,
            backup_id,
            ..
        } => Some((account_id, table_name, backup_id)),
        StoreKey::Outside | StoreKey::Reserved(_) | StoreKey::NotABackup { .. } => None,
    }
}

/// Why three path components are not a backup prefix, or `None` when they
/// are. The rules are [`BackupArn::new`]'s; the partition and region given to
/// it are placeholders that pass, since a prefix carries neither.
fn store_prefix_problem(account_id: &str, table_name: &str, backup_id: &str) -> Option<String> {
    const PARTITION: &str = "aws";
    const REGION: &str = "us-east-1";
    if BackupArn::new(PARTITION, REGION, account_id, table_name, backup_id).is_ok() {
        return backup_id_epoch_millis(backup_id).is_none().then(|| {
            format!(
                "backup id {:?} has an earlier build's shape, which no manifest carries",
                truncated(backup_id)
            )
        });
    }
    // Name the class of the refusal without the placeholder partition and
    // region, which `BackupArn::new`'s own message would show.
    let formatted = format_backup_arn(PARTITION, REGION, account_id, table_name, backup_id);
    Some(match check_backup_arn(&formatted) {
        Err(BackupArnError::Id) => format!("{:?} is not a backup id", truncated(backup_id)),
        // The placeholder partition and region pass, so `Field` is not reached.
        Err(BackupArnError::Invalid | BackupArnError::Field) => format!(
            "account id {:?}, table name {:?} and backup id {:?} are not the components of a \
             backup ARN",
            truncated(account_id),
            truncated(table_name),
            truncated(backup_id)
        ),
        Ok(_) => match check_store_prefix_table_name(table_name) {
            Err(e) => e.to_string(),
            Ok(()) => "a component has surrounding whitespace".to_owned(),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARN: &str =
        "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/01489602797149-73d8d5bc";

    #[test]
    fn store_prefix_shape() {
        let arn = BackupArn::parse(ARN).unwrap();
        assert_eq!(
            arn.store_prefix(),
            "123456789012/Music/01489602797149-73d8d5bc/"
        );
    }

    #[test]
    fn data_file_key_is_zero_padded() {
        assert_eq!(data_file_key(1), "data/000001.json.gz");
        assert_eq!(data_file_key(42), "data/000042.json.gz");
        assert_eq!(data_file_key(1_000_000), "data/1000000.json.gz");
    }

    #[test]
    fn parse_valid_arn() {
        let arn = BackupArn::parse(ARN).unwrap();
        assert_eq!(arn.partition(), "aws");
        assert_eq!(arn.region(), "us-east-1");
        assert_eq!(arn.account_id(), "123456789012");
        assert_eq!(arn.table_name(), "Music");
        assert_eq!(arn.backup_id(), "01489602797149-73d8d5bc");
        assert_eq!(arn.to_arn_string(), ARN);
        assert_eq!(arn.to_string(), ARN);
        assert_eq!(ARN.parse::<BackupArn>().unwrap(), arn);
    }

    /// Two spellings of one backup differ in the region alone; a change in
    /// the partition, account, table or id names another backup.
    #[test]
    fn same_backup_in_another_region() {
        let arn = BackupArn::parse(ARN).unwrap();
        let west = arn.in_region("us-west-2").unwrap();
        assert_eq!(
            west.to_arn_string(),
            "arn:aws:dynamodb:us-west-2:123456789012:table/Music/backup/01489602797149-73d8d5bc"
        );
        assert!(arn.names_same_backup(&west));
        assert!(west.names_same_backup(&arn));
        assert!(arn.names_same_backup(&arn));
        for other in [
            "arn:aws-cn:dynamodb:us-east-1:123456789012:table/Music/backup/01489602797149-73d8d5bc",
            "arn:aws:dynamodb:us-east-1:123456789013:table/Music/backup/01489602797149-73d8d5bc",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Songs/backup/01489602797149-73d8d5bc",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/01489602797149-73d8d5bd",
        ] {
            let other = BackupArn::parse(other).unwrap();
            assert!(!arn.names_same_backup(&other), "{other}");
        }
        assert_eq!(arn.in_region("us east"), None, "outside the ARN alphabet");
        assert_eq!(arn.in_region(""), None);
    }

    #[test]
    fn other_partitions_parse() {
        for arn in [
            "arn:aws-cn:dynamodb:cn-north-1:123456789012:table/Music/backup/01489602797149-73d8d5bc",
            "arn:aws-us-gov:dynamodb:us-gov-west-1:123456789012:table/Music/backup/01489602797149-73d8d5bc",
        ] {
            let parsed = BackupArn::parse(arn).unwrap();
            assert_eq!(parsed.to_arn_string(), arn);
        }
    }

    #[test]
    fn new_and_parse_agree() {
        let built = BackupArn::new(
            "aws",
            "eu-west-1",
            "000000000001",
            "My.Table-2",
            "01489602797149-73d8d5bc",
        )
        .unwrap();
        let parsed = BackupArn::parse(&built.to_arn_string()).unwrap();
        assert_eq!(parsed, built);
        assert_eq!(
            built.store_prefix(),
            "000000000001/My.Table-2/01489602797149-73d8d5bc/"
        );
        // Every id shape `is_backup_id` accepts is a valid prefix component.
        for id in ["1489602797149-73d8d5bc", "1489602797149"] {
            BackupArn::new("aws", "eu-west-1", "000000000001", "t", id).unwrap();
        }
    }

    #[test]
    fn parse_rejects_malformed_arns() {
        const ID: &str = "01489602797149-73d8d5bc";
        for arn in [
            "",
            "arn:aws:dynamodb",
            "arn:aws:dynamodb:us-east-1",
            "arn:aws:dynamodb:us-east-1:123456789012",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music",
            &format!("arn:aws:dynamodb:us-east-1::table/Music/backup/{ID}"),
            &format!("arn:aws:dynamodb::123456789012:table/Music/backup/{ID}"),
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table//backup/{ID}"),
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/",
            &format!("arn:aws:dynamodb:us-east-1:123456789012:index/Music/backup/{ID}"),
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/{ID}/b"),
            &format!("arn:aws:s3:us-east-1:123456789012:table/Music/backup/{ID}"),
            &format!("arn::dynamodb:us-east-1:123456789012:table/Music/backup/{ID}"),
            // Extra colon fields: the account must be field 4, nothing else.
            &format!("arn:aws:dynamodb:us-east-1:evil:123456789012:table/Music/backup/{ID}"),
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/{ID}:x"),
            // Traversal and separators inside components.
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table/../backup/{ID}"),
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/..",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/a\\b",
            &format!("arn:aws:dynamodb:us-east-1:12345678 9012:table/Music/backup/{ID}"),
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table/Mu sic/backup/{ID}"),
            // Account is digits; region is lowercase.
            &format!("arn:aws:dynamodb:us-east-1:12345678901x:table/Music/backup/{ID}"),
            &format!("arn:aws:dynamodb:US-EAST-1:123456789012:table/Music/backup/{ID}"),
            // Ids no build issued.
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/1",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/a4b1d6c2-0000-4000-8000-000000000000",
            // Dot-only names are traversal components.
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table/./backup/{ID}"),
            &format!("arn:aws:dynamodb:us-east-1:123456789012:table/..../backup/{ID}"),
        ] {
            assert!(
                BackupArn::parse(arn).is_err(),
                "expected rejection for {arn:?}"
            );
        }
        let long = "a".repeat(256);
        assert!(
            BackupArn::parse(&format!(
                "arn:aws:dynamodb:us-east-1:123456789012:table/{long}/backup/{ID}"
            ))
            .is_err()
        );
        // One trailing line terminator is stripped (`trim_backup_arn`); the
        // parsed ARN is the stripped one.
        let padded = format!("{ARN}\n");
        assert_eq!(BackupArn::parse(&padded).unwrap().to_arn_string(), ARN);
    }

    /// `check_backup_arn` and `BackupArn::parse` agree on every input except
    /// the store-prefix rules `BackupArn` adds.
    #[test]
    fn check_and_typed_parse_agree() {
        for arn in [
            ARN,
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/1489602797149-73d8d5bc",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/1489602797149",
            "arn:aws-cn:dynamodb:cn-north-1:123456789012:table/a.b/backup/01489602797149-73d8d5bc",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/1",
            "arn:aws:dynamodb:us-east-1:123456789012:table/Mu sic/backup/01489602797149-73d8d5bc",
            "not-an-arn",
        ] {
            let checked = check_backup_arn(arn);
            let typed = BackupArn::parse(arn);
            assert_eq!(checked.is_ok(), typed.is_ok(), "{arn}");
            if let (Ok(c), Ok(t)) = (checked, typed) {
                assert_eq!(c.partition, t.partition());
                assert_eq!(c.region, t.region());
                assert_eq!(c.account_id, t.account_id());
                assert_eq!(c.table_name, t.table_name());
                assert_eq!(c.backup_id, t.backup_id());
            }
        }
        // The two divergences: a dot-only table name and a name over 255
        // bytes are legal ARNs but not store prefixes.
        for arn in [
            "arn:aws:dynamodb:us-east-1:123456789012:table/.../backup/01489602797149-73d8d5bc"
                .to_owned(),
            format!(
                "arn:aws:dynamodb:us-east-1:123456789012:table/{}/backup/01489602797149-73d8d5bc",
                "a".repeat(256)
            ),
        ] {
            assert!(check_backup_arn(&arn).is_ok(), "{arn}");
            assert!(BackupArn::parse(&arn).is_err(), "{arn}");
        }
        // A 255-byte name is both.
        let max = format!(
            "arn:aws:dynamodb:us-east-1:123456789012:table/{}/backup/01489602797149-73d8d5bc",
            "a".repeat(255)
        );
        assert!(BackupArn::parse(&max).is_ok());
    }

    /// The id rule is a grid over millis length and suffix length, not a
    /// list of instances; and the error classes map to the service's texts
    /// (measured 21 Nov 2026), so they are pinned here where the parser lives.
    #[test]
    fn id_shape_grid_and_error_classes() {
        for millis_len in 0..=16usize {
            for suffix_len in 0..=10usize {
                let id = format!("{}-{}", "1".repeat(millis_len), "a".repeat(suffix_len));
                let expected = (millis_len == 13 || millis_len == 14) && suffix_len == 8;
                assert_eq!(is_backup_id(&id), expected, "{id}");
            }
            let bare = "1".repeat(millis_len);
            assert_eq!(is_backup_id(&bare), millis_len == 13, "{bare}");
        }
        let arn_with =
            |id: &str| format!("arn:aws:dynamodb:us-east-1:123456789012:table/Music/backup/{id}");
        for (arn, class) in [
            (arn_with("1"), BackupArnError::Invalid),
            (
                arn_with("a4b1d6c2-0000-4000-8000-000000000000"),
                BackupArnError::Id,
            ),
            (format!("{}:x", arn_with(ID)), BackupArnError::Id),
            (format!("{}/x", arn_with(ID)), BackupArnError::Invalid),
            (
                arn_with(ID).replace("us-east-1", "US-EAST-1"),
                BackupArnError::Field,
            ),
            (
                arn_with(ID).replace("123456789012", "12345678901x"),
                BackupArnError::Invalid,
            ),
            (
                arn_with(ID).replace(":dynamodb:", ":s3:"),
                BackupArnError::Field,
            ),
        ] {
            assert_eq!(check_backup_arn(&arn).unwrap_err(), class, "{arn:?}");
        }
        // Over the service maximum, with the trimmed length reported rather
        // than the input.
        let long = arn_with(&format!("{}-73d8d5bc", "1".repeat(1100)));
        let err = BackupArn::parse(&long).unwrap_err().to_string();
        assert!(err.contains("bytes>"), "{err}");
        assert!(err.len() < 200, "{}", err.len());
    }

    #[test]
    fn format_is_the_one_string() {
        let arn = format_backup_arn(
            "aws",
            "us-east-1",
            "123456789012",
            "Music",
            "01489602797149-73d8d5bc",
        );
        assert_eq!(arn, ARN);
        assert_eq!(BackupArn::parse(ARN).unwrap().to_arn_string(), arn);
    }

    #[test]
    fn only_one_trailing_line_terminator_is_stripped() {
        let rows: &[(&str, &str, bool)] = &[
            ("", "", true),
            ("", "\n", true),
            ("", "\r\n", true),
            ("", "\r", true),
            ("", "\u{85}", true),
            ("", "\u{2028}", true),
            ("", "\u{2029}", true),
            ("", "\n\n", false),
            ("", "\r\n\r\n", false),
            ("", "\n\r", false),
            ("", " ", false),
            ("", "\u{a0}", false),
            (" ", "", false),
            ("\n", "", false),
        ];
        for (before, after, resolves) in rows {
            let spelled = format!("{before}{ARN}{after}");
            assert_eq!(trim_backup_arn(&spelled) == ARN, *resolves, "{spelled:?}");
            // Whitespace before the ARN is `Invalid`. Whitespace after it
            // stays in the backup id, which is then `Id`.
            let refused = if before.is_empty() {
                BackupArnError::Id
            } else {
                BackupArnError::Invalid
            };
            let expected = (!*resolves).then_some(refused);
            assert_eq!(check_backup_arn(&spelled).err(), expected, "{spelled:?}");
        }
    }

    #[test]
    fn ids_are_fourteen_zero_padded_digits_and_eight_hex() {
        assert_eq!(
            format_backup_id(1_489_602_797_149, 0x73d8_d5bc),
            "01489602797149-73d8d5bc"
        );
        assert_eq!(format_backup_id(5, 1), "00000000000005-00000001");
        assert!(is_backup_id(&format_backup_id(5, 1)));
        assert_eq!(backup_id_epoch_millis(ARN), Some(1_489_602_797_149));
        assert!((backup_creation_date_time(ARN).unwrap() - 1_489_602_797.149).abs() < 1e-6);
        for bad in [
            "1489602797149-73d8d5bc",
            "01489602797149-73D8D5BC",
            "01489602797149",
            "0148960279714x-73d8d5bc",
            "01489602797149-73d8d5b",
            "a4b1d6c2-0000-4000-8000-000000000000",
        ] {
            assert_eq!(backup_id_epoch_millis(bad), None, "{bad}");
        }
    }

    #[test]
    fn new_rejects_bad_components() {
        const ID: &str = "01489602797149-73d8d5bc";
        assert!(BackupArn::new("aws", "us-east-1", "1234", "Music", "a/b").is_err());
        assert!(BackupArn::new("aws", "us-east-1", "12/34", "Music", ID).is_err());
        assert!(BackupArn::new("aws", "us-east-1", "1234", "Music", "...").is_err());
        assert!(BackupArn::new("aws", "us-east-1", "1234", "...", ID).is_err());
        // Short names are the engine's call (its minimum length is
        // configurable); the ARN accepts them.
        BackupArn::new("aws", "us-east-1", "1234", "ab", ID).unwrap();
        // The error names the failing input when it is short enough to show
        // whole (`truncated`: 80 bytes).
        let err = BackupArn::parse(&format!(
            "arn:aws:dynamodb:us-east-1:1:table/Mu sic/backup/{ID}"
        ))
        .unwrap_err();
        assert!(err.to_string().contains("Mu sic"), "{err}");
        assert!(BackupArn::new("aws", "us:east", "1234", "Music", ID).is_err());
        assert!(BackupArn::new("", "us-east-1", "1234", "Music", ID).is_err());
        // The character rules refuse whitespace in a component. The one
        // exception is a trailing line terminator on the backup id, which the
        // parse strips; the round-trip comparison catches that one.
        assert!(BackupArn::new("aws", "us-east-1", "1234", "Music ", ID).is_err());
        assert!(BackupArn::new("aws", "us-east-1", " 1234", "Music", ID).is_err());
        assert!(BackupArn::new(" aws", "us-east-1", "1234", "Music", ID).is_err());
        assert!(BackupArn::new("aws", "us-east-1", "1234", "Music", &format!("{ID}\n")).is_err());
        assert!(BackupArn::new("aws", "us-east-1", "1234", "Music", &format!("{ID} ")).is_err());
        // Dots inside names are fine; DynamoDB allows them. So are a leading
        // dot, a trailing dot and a run of dots beside other characters: the
        // rule refuses a name made only of dots, not one that starts with
        // them.
        for dotted in ["a.b.c", ".cfg", "a.", "a..b", "..a", "a.."] {
            BackupArn::new("aws", "us-east-1", "1234", dotted, ID)
                .unwrap_or_else(|e| panic!("{dotted}: {e}"));
            check_store_prefix_table_name(dotted).unwrap_or_else(|e| panic!("{dotted}: {e}"));
        }
        for only_dots in [".", "..", "...", "...."] {
            let err = check_store_prefix_table_name(only_dots).unwrap_err();
            assert!(
                err.to_string().contains("is only dots"),
                "{only_dots}: {err}"
            );
        }
    }

    #[test]
    fn fixed_object_names() {
        assert_eq!(EXTENDDB_MANIFEST_FILE, "extenddb-manifest.json");
        assert_eq!(MANIFEST_CHECKSUM_FILE, "extenddb-manifest.sha256");
        assert_eq!(SUMMARY_MANIFEST_FILE, "manifest-summary.json");
        assert_eq!(FILES_MANIFEST_FILE, "manifest-files.json");
        assert_eq!(DATA_PREFIX, "data/");
        assert_eq!(EXPORTS_COMPONENT, "exports");
        assert_eq!(CHANGELOG_COMPONENT, "changelog");
    }

    const ID: &str = "01489602797149-73d8d5bc";

    fn not_a_backup(key: &str) -> String {
        match classify_store_key(key) {
            StoreKey::NotABackup { prefix, reason } => {
                assert!(key.starts_with(prefix), "{key:?}: {prefix:?}");
                assert_eq!(prefix.matches('/').count(), 3, "{key:?}: {prefix:?}");
                assert!(prefix.ends_with('/'), "{key:?}: {prefix:?}");
                assert_eq!(parse_store_prefix(key), None, "{key:?}");
                reason
            }
            other => panic!("{key:?}: expected NotABackup, got {other:?}"),
        }
    }

    #[test]
    fn store_keys_under_a_backup_prefix_parse_to_its_components() {
        for name in [
            EXTENDDB_MANIFEST_FILE,
            MANIFEST_CHECKSUM_FILE,
            "data/000001.json.gz",
            "data/a/b/c",
        ] {
            let key = format!("123456789012/Music/{ID}/{name}");
            assert_eq!(
                classify_store_key(&key),
                StoreKey::Backup {
                    prefix: &format!("123456789012/Music/{ID}/"),
                    account_id: "123456789012",
                    table_name: "Music",
                    backup_id: ID,
                },
                "{key}"
            );
            assert_eq!(
                parse_store_prefix(&key),
                Some(("123456789012", "Music", ID)),
                "{key}"
            );
        }
        // The prefix is the one `BackupArn::store_prefix` forms, whatever the
        // ARN's partition and region.
        for (partition, region, table) in [
            ("aws", "us-east-1", "Music"),
            ("aws-cn", "cn-north-1", "My.Table-2"),
            ("aws-us-gov", "us-gov-west-1", "a_b"),
        ] {
            let arn = BackupArn::new(partition, region, "000000000001", table, ID).unwrap();
            let key = format!("{}{EXTENDDB_MANIFEST_FILE}", arn.store_prefix());
            let StoreKey::Backup { prefix, .. } = classify_store_key(&key) else {
                panic!("{key}");
            };
            assert_eq!(prefix, arn.store_prefix());
            assert_eq!(
                parse_store_prefix(&key),
                Some((arn.account_id(), arn.table_name(), arn.backup_id()))
            );
        }
        // A table named like a reserved component is a table: `exports` is
        // reserved only first and `changelog` only third.
        for table in [EXPORTS_COMPONENT, CHANGELOG_COMPONENT] {
            let key = format!("123/{table}/{ID}/{EXTENDDB_MANIFEST_FILE}");
            assert_eq!(parse_store_prefix(&key), Some(("123", table, ID)), "{key}");
        }
    }

    #[test]
    fn store_keys_outside_every_prefix_and_under_reserved_components_are_skipped() {
        for key in [
            "",
            "extenddb-store.json",
            "123456789012",
            "123456789012/Music",
            "123456789012/Music/file",
            &format!("123456789012/Music/{ID}"),
            // A file named like a reserved component, not under it.
            EXPORTS_COMPONENT,
            "123456789012/Music/changelog",
        ] {
            assert_eq!(classify_store_key(key), StoreKey::Outside, "{key:?}");
            assert_eq!(parse_store_prefix(key), None, "{key:?}");
        }
        for key in [
            "exports/",
            "exports/x",
            "exports/123456789012/Music",
            &format!("exports/123456789012/{ID}/{EXTENDDB_MANIFEST_FILE}"),
            &format!("exports/Music/{ID}/{EXTENDDB_MANIFEST_FILE}"),
        ] {
            assert_eq!(
                classify_store_key(key),
                StoreKey::Reserved(EXPORTS_COMPONENT),
                "{key:?}"
            );
            assert_eq!(parse_store_prefix(key), None, "{key:?}");
        }
        for key in [
            "123456789012/Music/changelog/",
            "123456789012/Music/changelog/000001.json.gz",
            &format!("123456789012/Music/changelog/{ID}/{EXTENDDB_MANIFEST_FILE}"),
        ] {
            assert_eq!(
                classify_store_key(key),
                StoreKey::Reserved(CHANGELOG_COMPONENT),
                "{key:?}"
            );
            assert_eq!(parse_store_prefix(key), None, "{key:?}");
        }
        // The reserved words are matched whole and by case: another
        // component in their place is an account or an id like any other.
        for key in [
            "Exports/Music/x/y",
            "exportsx/Music/x/y",
            "123/Music/Changelog/x",
            "123/Music/changelogs/x",
        ] {
            not_a_backup(key);
        }
    }

    /// The id grid of `id_shape_grid_and_error_classes`, applied to the third
    /// component: only the 14-digit shape is a backup prefix; the shapes an
    /// earlier build issued are refused with their own reason, and every
    /// other string is not a backup id.
    #[test]
    fn store_prefix_ids_are_the_fourteen_digit_shape_only() {
        let mut ids: Vec<String> = Vec::new();
        for millis_len in 0..=16usize {
            for suffix_len in 0..=10usize {
                ids.push(format!(
                    "{}-{}",
                    "1".repeat(millis_len),
                    "a".repeat(suffix_len)
                ));
            }
            ids.push("1".repeat(millis_len));
        }
        ids.extend(
            [
                "01489602797149-73D8D5BC",
                "01489602797149-73d8d5bg",
                "0148960279714x-73d8d5bc",
                "01489602797149_73d8d5bc",
                "01489602797149-73d8d5bc-0",
                "-01489602797149-73d8d5bc",
                "a4b1d6c2-0000-4000-8000-000000000000",
            ]
            .map(str::to_owned),
        );
        let (mut adopted, mut earlier, mut refused) = (0, 0, 0);
        for id in &ids {
            let key = format!("123456789012/Music/{id}/{EXTENDDB_MANIFEST_FILE}");
            if backup_id_epoch_millis(id).is_some() {
                assert_eq!(
                    parse_store_prefix(&key),
                    Some(("123456789012", "Music", id.as_str())),
                    "{id}"
                );
                adopted += 1;
            } else if is_backup_id(id) {
                let reason = not_a_backup(&key);
                assert!(reason.contains("earlier build's shape"), "{id}: {reason}");
                earlier += 1;
            } else {
                let reason = not_a_backup(&key);
                // An id of fewer than 3 UTF-16 code units is refused as a
                // malformed path before the id rule is reached.
                let expected = if id.encode_utf16().count() < 3 {
                    "are not the components of a backup ARN"
                } else {
                    "not a backup id"
                };
                assert!(reason.contains(expected), "{id}: {reason}");
                refused += 1;
            }
        }
        // Every class was reached: the 14-digit form; 13 digits with a
        // suffix and 13 bare digits; the rest.
        assert_eq!((adopted, earlier), (1, 2), "{ids:?}");
        assert!(refused > 100, "{refused}");
    }

    #[test]
    fn store_prefix_components_with_traversal_or_separators_are_refused() {
        let long = "a".repeat(MAX_TABLE_NAME_LEN + 1);
        for key in [
            // Traversal components.
            format!("123/../{ID}/x"),
            format!("123/./{ID}/x"),
            format!("123/..../{ID}/x"),
            format!("../Music/{ID}/x"),
            format!("./Music/{ID}/x"),
            "123/Music/../x".to_owned(),
            "123/Music/./x".to_owned(),
            // Empty components.
            format!("/Music/{ID}/x"),
            format!("123//{ID}/x"),
            "123/Music//x".to_owned(),
            // Separators and characters a component cannot carry.
            format!("12:3/Music/{ID}/x"),
            format!("123/Mu:sic/{ID}/x"),
            format!("123/Music/{ID}:x/x"),
            format!("12\\3/Music/{ID}/x"),
            format!("123/Mu\\sic/{ID}/x"),
            format!("123/Music/{ID}\\x/x"),
            format!("123/Mu sic/{ID}/x"),
            format!("123/Music\t/{ID}/x"),
            format!("123/Music/{ID} /x"),
            format!("123/Music/{ID}\n/x"),
            format!(" 123/Music/{ID}/x"),
            format!("123/Mu\u{0}sic/{ID}/x"),
            format!("123/Mus\u{e9}c/{ID}/x"),
            // An account is digits; a table name is at most 255 bytes.
            format!("12345678901x/Music/{ID}/x"),
            format!("arn:aws/Music/{ID}/x"),
            format!("123/{long}/{ID}/x"),
        ] {
            let reason = not_a_backup(&key);
            assert!(!reason.is_empty(), "{key:?}");
            // The placeholder partition and region never reach the reason.
            assert!(!reason.contains("us-east-1"), "{key:?}: {reason}");
        }
        // The reasons name the rule where one rule applies.
        assert!(not_a_backup(&format!("123/../{ID}/x")).contains("is only dots"));
        assert!(not_a_backup(&format!("123/Music/{ID}\n/x")).contains("surrounding whitespace"));
        assert!(not_a_backup(&format!("123/{long}/{ID}/x")).contains("longer than 255"));
        // The reason is bounded however long the components are.
        let huge = "x".repeat(100_000);
        let reason = not_a_backup(&format!("{huge}/{huge}/{huge}/x"));
        assert!(reason.len() < 1_000, "{}", reason.len());
    }
}
