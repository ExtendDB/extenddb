// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The account limits `CreateTable` and `UpdateTable` enforce: the table quota
//! (`max_tables_per_account`) and the provisioned-capacity maxima
//! (`per_table_max_rcu`, `per_table_max_wcu`, `per_account_max_rcu`,
//! `per_account_max_wcu`).
//!
//! The checks are pure: the engine reads the account's tables and passes in
//! what it found. Every refusal but [`check_table_capacity_bounds`] is
//! `LimitExceededException`. The capacity sentences are the ones Amazon
//! `DynamoDB` returns, measured on 2026-10-31, 2026-11-16 and 2026-11-27; the
//! table-quota sentence was not measured.

use crate::error::DynamoDbError;
use crate::limits::LimitsConfig;
use crate::types::{
    BillingMode, CreateTableInput, ProvisionedThroughput, ProvisionedThroughputDescription,
    TableDescription, UpdateTableInput,
};

/// The closing sentence of every provisioned-capacity refusal.
const LIMITS_GUIDE: &str = "Refer to the Amazon DynamoDB Developer Guide for current limits \
                            and how to request higher limits.";

/// The largest figure a table's `ReadCapacityUnits` or `WriteCapacityUnits`
/// may carry. Measured 2026-11-14 and 2026-11-18 on `CreateTable` and
/// `UpdateTable`: 1000000000001 and every larger figure are out of bounds.
const MAX_TABLE_CAPACITY_UNITS: i64 = 1_000_000_000_000;

/// Read and write capacity units held by a table and its global secondary
/// indexes, or by every table in an account.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CapacityUnits {
    pub read: i64,
    pub write: i64,
}

impl CapacityUnits {
    /// `self` plus `other`, saturating at `i64::MAX`.
    #[must_use]
    pub fn saturating_add(self, other: Self) -> Self {
        Self {
            read: self.read.saturating_add(other.read),
            write: self.write.saturating_add(other.write),
        }
    }

    /// `self` plus `other` as the service's `CreateTable` sum adds them: write
    /// units wrap past `i64::MAX` (measured 2026-12-25) and read units
    /// saturate at it. The service adds read figures past about 2^62 another
    /// way (#2948).
    fn create_table_add(self, other: Self) -> Self {
        Self {
            read: self.read.saturating_add(other.read),
            write: self.write.wrapping_add(other.write),
        }
    }

    fn of(throughput: &ProvisionedThroughput) -> Self {
        Self {
            read: throughput.read_capacity_units,
            write: throughput.write_capacity_units,
        }
    }

    fn of_description(throughput: &ProvisionedThroughputDescription) -> Self {
        Self {
            read: throughput.read_capacity_units,
            write: throughput.write_capacity_units,
        }
    }
}

/// The two units a refusal can name, in the order the service checks them.
#[derive(Debug, Clone, Copy)]
enum Unit {
    Read,
    Write,
}

impl Unit {
    const BOTH: [Self; 2] = [Self::Read, Self::Write];

    fn name(self) -> &'static str {
        match self {
            Self::Read => "ReadCapacityUnits",
            Self::Write => "WriteCapacityUnits",
        }
    }

    fn of(self, units: CapacityUnits) -> i64 {
        match self {
            Self::Read => units.read,
            Self::Write => units.write,
        }
    }

    fn table_max(self, limits: &LimitsConfig) -> i64 {
        self.limit(limits.per_table_max_rcu, limits.per_table_max_wcu)
    }

    fn account_max(self, limits: &LimitsConfig) -> i64 {
        self.limit(limits.per_account_max_rcu, limits.per_account_max_wcu)
    }

    /// `read` or `write`, whichever this unit is, as an `i64`. A limit above
    /// `i64::MAX` is `i64::MAX`.
    fn limit(self, read: u64, write: u64) -> i64 {
        let limit = match self {
            Self::Read => read,
            Self::Write => write,
        };
        i64::try_from(limit).unwrap_or(i64::MAX)
    }
}

/// What a `CreateTable` request provisions: the table's units plus those of
/// every global secondary index, write units wrapping past `i64::MAX`.
/// `None` for an on-demand table.
#[must_use]
pub fn create_table_capacity(input: &CreateTableInput) -> Option<CapacityUnits> {
    create_table_sum(input, CapacityUnits::create_table_add)
}

/// The units of `input`'s table and indexes, added with `add`.
fn create_table_sum(
    input: &CreateTableInput,
    add: fn(CapacityUnits, CapacityUnits) -> CapacityUnits,
) -> Option<CapacityUnits> {
    if input.billing_mode.unwrap_or(BillingMode::Provisioned) == BillingMode::PayPerRequest {
        return None;
    }
    let table = CapacityUnits::of(input.provisioned_throughput.as_ref()?);
    Some(
        input
            .global_secondary_indexes
            .iter()
            .flatten()
            .filter_map(|gsi| gsi.provisioned_throughput.as_ref())
            .map(CapacityUnits::of)
            .fold(table, add),
    )
}

/// What a table and its global secondary indexes hold, as `DescribeTable`
/// reports them. An on-demand table holds none.
#[must_use]
pub fn table_capacity(desc: &TableDescription) -> CapacityUnits {
    if is_on_demand(desc) {
        return CapacityUnits::default();
    }
    let table = CapacityUnits::of_description(&desc.provisioned_throughput);
    desc.global_secondary_indexes
        .iter()
        .flatten()
        .filter_map(|gsi| gsi.provisioned_throughput.as_ref())
        .map(CapacityUnits::of_description)
        .fold(table, CapacityUnits::saturating_add)
}

fn is_on_demand(desc: &TableDescription) -> bool {
    desc.billing_mode_summary
        .as_ref()
        .is_some_and(|b| b.billing_mode == BillingMode::PayPerRequest)
}

/// Whether `input` sets a provisioned throughput, on the table or on a global
/// secondary index it creates. Only such a request can raise the capacity a
/// table holds.
#[must_use]
pub fn changes_provisioned_capacity(input: &UpdateTableInput) -> bool {
    input.provisioned_throughput.is_some()
        || input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter_map(|u| u.create.as_ref())
            .any(|c| c.provisioned_throughput.is_some())
}

/// Whether `input` sets the `ProvisionedThroughput` of a global secondary
/// index the table has, through an index `Update`.
#[must_use]
pub fn updates_index_capacity(input: &UpdateTableInput) -> bool {
    input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.update.as_ref())
        .any(|u| u.provisioned_throughput.is_some())
}

/// What the table `existing` and its global secondary indexes would hold once
/// `input` applies: its throughput or the one `input` sets, the indexes it
/// keeps (at the units an index `Update` sets, if any) and the indexes
/// `input` creates. `None` when `input` sets no provisioned throughput, or
/// when the table is on-demand afterwards.
#[must_use]
pub fn update_table_capacity(
    existing: &TableDescription,
    input: &UpdateTableInput,
) -> Option<CapacityUnits> {
    if !changes_provisioned_capacity(input) && !updates_index_capacity(input) {
        return None;
    }
    let on_demand_after = match input.billing_mode {
        Some(mode) => mode == BillingMode::PayPerRequest,
        None => is_on_demand(existing),
    };
    if on_demand_after {
        return None;
    }
    let updates = input
        .global_secondary_index_updates
        .as_deref()
        .unwrap_or(&[]);
    let deleted = |name: &str| {
        updates
            .iter()
            .filter_map(|u| u.delete.as_ref())
            .any(|d| d.index_name == name)
    };
    let table = input.provisioned_throughput.as_ref().map_or(
        CapacityUnits::of_description(&existing.provisioned_throughput),
        CapacityUnits::of,
    );
    let updated = |name: &str| {
        updates
            .iter()
            .filter_map(|u| u.update.as_ref())
            .find(|u| u.index_name == name)
            .and_then(crate::types::UpdateGsiAction::provisioned_throughput_units)
    };
    let kept = existing
        .global_secondary_indexes
        .iter()
        .flatten()
        .filter(|gsi| !deleted(&gsi.index_name))
        .filter_map(|gsi| match updated(&gsi.index_name) {
            Some(units) => Some(CapacityUnits::of(&units)),
            None => gsi
                .provisioned_throughput
                .as_ref()
                .map(CapacityUnits::of_description),
        });
    let created = updates
        .iter()
        .filter_map(|u| u.create.as_ref())
        .filter_map(|c| c.provisioned_throughput.as_ref())
        .map(CapacityUnits::of);
    Some(
        kept.chain(created)
            .fold(table, CapacityUnits::saturating_add),
    )
}

/// Refuse a `CreateTable` that would provision more than the account, the
/// table or one of its global secondary indexes may hold.
///
/// `reserved` is what the account's tables hold already. The account maximum
/// is checked first, against what the request provisions
/// ([`create_table_capacity`]), read units before write units. Like the
/// service, the sum of `reserved` and the request's write units wraps past
/// `i64::MAX`, so the account check passes on a sum that wraps below the
/// maximum, and the per-table and per-index checks answer (measured
/// 2026-12-25). Read units saturate at `i64::MAX`. Then the
/// table's own throughput is checked against the per-table maximum, and then
/// each index's throughput against the same maximum, with the per-index
/// sentence. The service does not hold the table and its indexes together to
/// the per-table maximum: a table at 20001 read units with an index at 20000
/// is created under a per-table maximum of 40000 (measured 2026-11-27).
/// Last, every request that passed those checks has the account maximum
/// checked again on a sum that saturates at `i64::MAX`, so a wrapped sum
/// never admits a request over it. With the default maxima no wrapped sum
/// passes the per-index check. A `reserved` figure near `i64::MAX`, a raised
/// per-table maximum or a raised `max_gsis_per_table` can pass it.
///
/// # Errors
///
/// `LimitExceededException` naming the first unit over a maximum, and the
/// index that holds it.
pub fn check_create_table_capacity(
    input: &CreateTableInput,
    reserved: CapacityUnits,
    limits: &LimitsConfig,
    region: &str,
) -> Result<(), DynamoDbError> {
    let Some(requested) = create_table_capacity(input) else {
        return Ok(());
    };
    let total = reserved.create_table_add(requested);
    for unit in Unit::BOTH {
        let limit = unit.account_max(limits);
        if unit.of(total) > limit {
            return Err(account_refusal(
                unit,
                region,
                unit.of(reserved),
                limit,
                None,
                unit.of(requested),
            ));
        }
    }
    let table = input.provisioned_throughput.as_ref().map(|t| (t, None));
    let indexes = input
        .global_secondary_indexes
        .iter()
        .flatten()
        .filter_map(|gsi| {
            let throughput = gsi.provisioned_throughput.as_ref()?;
            Some((throughput, Some(gsi.index_name.as_str())))
        });
    for (throughput, index) in table.into_iter().chain(indexes) {
        let requested = CapacityUnits::of(throughput);
        for unit in Unit::BOTH {
            let max = unit.table_max(limits);
            if unit.of(requested) > max {
                return Err(per_table_refusal(unit, index, requested, max, region));
            }
        }
    }
    let capped = create_table_sum(input, CapacityUnits::saturating_add).unwrap_or_default();
    for unit in Unit::BOTH {
        let limit = unit.account_max(limits);
        let (reserved, requested) = (unit.of(reserved), unit.of(capped));
        if reserved.saturating_add(requested) > limit {
            return Err(account_refusal(
                unit, region, reserved, limit, None, requested,
            ));
        }
    }
    Ok(())
}

/// Refuse a table's `ProvisionedThroughput` that carries a figure above
/// [`MAX_TABLE_CAPACITY_UNITS`]. Checked after the minimum of 1, as measured
/// on 2026-11-18. An index's figure is held to the per-index maximum instead.
///
/// # Errors
///
/// `ValidationException` naming the first figure out of bounds.
pub fn check_table_capacity_bounds(pt: &ProvisionedThroughput) -> Result<(), DynamoDbError> {
    let units = CapacityUnits::of(pt);
    for unit in Unit::BOTH {
        let value = unit.of(units);
        if value > MAX_TABLE_CAPACITY_UNITS {
            return Err(DynamoDbError::ValidationException(format!(
                "Given value {value} for {} is out of bounds",
                unit.name()
            )));
        }
    }
    Ok(())
}

/// Refuse an `UpdateTable` that would raise a table or the account above its
/// maximum.
///
/// `table_request` is the table's own `ProvisionedThroughput` from the request,
/// checked against the per-table maximum first, as measured. Then the account:
/// `reserved` is what the account holds now, including `current`, what this
/// table and its indexes hold now, which `after` replaces. A unit the request
/// does not raise is not refused, so a table can still be lowered after an
/// operator lowers a maximum below what it holds. An on-demand table holds no
/// units, whatever figures it kept from before its switch, so every figure of
/// a switch back to `PROVISIONED` is a raise.
///
/// # Errors
///
/// `LimitExceededException` naming the first unit over a maximum.
pub fn check_update_table_capacity(
    table_request: Option<&ProvisionedThroughput>,
    existing: &TableDescription,
    reserved: CapacityUnits,
    after: CapacityUnits,
    limits: &LimitsConfig,
    region: &str,
) -> Result<(), DynamoDbError> {
    if let Some(request) = table_request {
        let requested = CapacityUnits::of(request);
        let held = if is_on_demand(existing) {
            CapacityUnits::default()
        } else {
            CapacityUnits::of_description(&existing.provisioned_throughput)
        };
        for unit in Unit::BOTH {
            let max = unit.table_max(limits);
            if unit.of(requested) > max && unit.of(requested) > unit.of(held) {
                return Err(per_table_refusal(unit, None, requested, max, region));
            }
        }
    }
    let current = table_capacity(existing);
    for unit in Unit::BOTH {
        let limit = unit.account_max(limits);
        let (reserved, current, after) = (unit.of(reserved), unit.of(current), unit.of(after));
        if after > current && reserved.saturating_sub(current).saturating_add(after) > limit {
            return Err(account_refusal(
                unit,
                region,
                reserved,
                limit,
                Some(current),
                after,
            ));
        }
    }
    Ok(())
}

/// Refuse an `UpdateTable` index `Update` whose `ProvisionedThroughput` puts a
/// unit above the per-table maximum, with the per-index sentence. The
/// service answers it ahead of the check that the index exists (measured
/// 2026-12-09 at 40001 units and 2027-01-01 at 150001 on an index the table
/// does not have). A unit at or below what the index holds now is not
/// refused, as for the table's own units.
///
/// # Errors
///
/// `LimitExceededException` naming the first such unit and its index.
pub fn check_index_update_capacity(
    input: &UpdateTableInput,
    existing: &TableDescription,
    limits: &LimitsConfig,
    region: &str,
) -> Result<(), DynamoDbError> {
    let updates = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.update.as_ref());
    for update in updates {
        let Some(requested) = update.provisioned_throughput_units() else {
            continue;
        };
        let requested = CapacityUnits::of(&requested);
        let held = existing
            .global_secondary_indexes
            .iter()
            .flatten()
            .find(|gsi| gsi.index_name == update.index_name)
            .and_then(|gsi| gsi.provisioned_throughput.as_ref())
            .map_or(CapacityUnits::default(), CapacityUnits::of_description);
        for unit in Unit::BOTH {
            let max = unit.table_max(limits);
            if unit.of(requested) > max && unit.of(requested) > unit.of(held) {
                return Err(per_table_refusal(
                    unit,
                    Some(&update.index_name),
                    requested,
                    max,
                    region,
                ));
            }
        }
    }
    Ok(())
}

/// Refuse a `CreateTable` in an account that holds `max_tables_per_account`
/// tables already.
///
/// The service's sentence for this refusal was not measured. This one states
/// the quota the way the `LimitExceededException` reference documents it.
///
/// # Errors
///
/// `LimitExceededException` when `existing` is at or above the quota.
pub fn check_table_count(existing: usize, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    if existing >= limits.max_tables_per_account {
        return Err(DynamoDbError::LimitExceededException(format!(
            "There is a soft account quota of {} tables.",
            limits.max_tables_per_account
        )));
    }
    Ok(())
}

/// The per-table sentence, or with `index` the per-index one, which names the
/// same per-table maximum (measured 2026-11-16 and 2026-11-27).
fn per_table_refusal(
    unit: Unit,
    index: Option<&str>,
    requested: CapacityUnits,
    max: i64,
    region: &str,
) -> DynamoDbError {
    let requested = unit.of(requested);
    let unit = unit.name();
    let (subject, scope) = match index {
        Some(name) => (format!("{unit} for index {name}"), "index"),
        None => (unit.to_owned(), "table"),
    };
    DynamoDbError::LimitExceededException(format!(
        "The requested {subject}, {requested}, is above the per {scope} maximum for the account \
         in {region}. Per table maximum: {max}. {LIMITS_GUIDE}"
    ))
}

/// The account sentence. `table_now`, set on `UpdateTable`, is what the table
/// and its indexes hold before the request, and `requested` what they would
/// hold after it; on `CreateTable` `requested` is the new table's units.
fn account_refusal(
    unit: Unit,
    region: &str,
    reserved: i64,
    limit: i64,
    table_now: Option<i64>,
    requested: i64,
) -> DynamoDbError {
    let unit = unit.name();
    let table = table_now.map_or_else(String::new, |now| {
        format!(" Current {unit} provisioned for the table and indexes: {now}.")
    });
    DynamoDbError::LimitExceededException(format!(
        "This request would have caused the {unit} limit to be exceeded for the account in \
         {region}. Current {unit} reserved by the account: {reserved}. Limit: {limit}.{table} \
         Requested: {requested}. {LIMITS_GUIDE}"
    ))
}

#[cfg(test)]
#[path = "provisioned_limits_tests.rs"]
mod tests;
