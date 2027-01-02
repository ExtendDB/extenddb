// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
mod gsi_throughput;
pub mod index_budget;
mod key_attribute_names;
mod key_definitions;
mod key_size;
pub mod number;
pub mod provisioned_limits;
pub mod restorable_item;
pub mod tag;
mod unused_definitions;
mod vector_decimal;
pub mod vector_item;
mod vector_members;
pub mod warm_throughput;

pub use key_attribute_names::{
    DUPLICATE_KEY_ATTRIBUTE, TOO_FEW_DEFINITIONS, repeats_a_key_attribute,
    validate_distinct_key_attributes,
};
pub use key_definitions::{
    keys_not_defined, validate_definition_count, validate_hash_and_range_differ,
    validate_keys_defined, validate_unique_attribute_definitions,
};
pub use key_size::validate_query_key_sizes;
pub use restorable_item::{
    RestorableItemError, RestorableItemReason, RestorableKeySchema, RestorableLimits,
    SHOWN_VALUE_BYTES, validate_restorable_item,
};
pub use tag::{
    empty_tag_list, null_tag_list, tag_list_is_empty, tag_list_is_null, validate_folded_tag_prefix,
    validate_tag_count, validate_tag_keys, validate_tags, validate_tags_member,
};
pub use vector_item::{
    MAX_HASH_KEY_SIZE, MAX_INLINE_FILTER_SIZE, validate_vector_write,
    validate_vector_write_changed, validate_vector_write_strict, vector_components,
    vector_components_strict, vector_norm,
};
pub use warm_throughput::{
    DELETE_GSI_WITH_WARM_THROUGHPUT, DELETION_PROTECTION_MUST_BE_ONLY_OPERATION,
    INDEX_CHANGE_WITH_STREAM_CHANGE, ON_DEMAND_THROUGHPUT_NEEDS_BILLING_MODE,
    SSE_MUST_BE_ONLY_OPERATION, TABLE_CLASS_MUST_BE_ONLY_OPERATION,
    WARM_THROUGHPUT_MUST_BE_ONLY_OPERATION, WarmThroughputSubject,
    validate_create_table_warm_throughput, validate_created_gsi_warm_throughput,
    validate_warm_throughput_is_only_operation, validate_warm_throughput_on_create,
    validate_warm_throughput_on_update,
};

pub mod table_name_length;

use crate::error::{DynamoDbError, ErrorMessageKey, error_message};
use crate::limits::LimitsConfig;
use crate::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, DeleteItemInput,
    GetItemInput, Item, KeySchemaElement, KeyType, MAX_VECTOR_INDEXES_PER_TABLE, PutItemInput,
    ReturnValues, ScalarAttributeType, Select, TableKeyInfo, UpdateItemInput,
    VECTOR_INDEX_COUNT_LIMIT_CREATE, VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST, item_size_bytes,
};

/// Validate a table name per Virtual `DynamoDB` rules.
/// REQ-LIM-020: 3-255 chars. REQ-LIM-021: [a-zA-Z0-9_.-]
pub fn validate_table_name(name: &str, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    if name.is_empty() {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameEmpty,
            &[],
        )));
    }
    if name.len() < limits.min_table_name_length {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameTooShort,
            &[name],
        )));
    }
    if name.len() > limits.max_table_name_length {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameTooLong,
            &[name],
        )));
    }
    validate_table_name_chars(name)?;
    Ok(())
}

/// Validate only the character set and max length of a table name.
///
/// Used for defense-in-depth on pagination tokens like `ExclusiveStartTableName`,
/// where real `DynamoDB` does not enforce the 3-character minimum but we still want
/// to ensure only safe characters reach storage.
pub fn validate_table_name_chars(name: &str) -> Result<(), DynamoDbError> {
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameInvalidChars,
            &[name],
        )));
    }
    Ok(())
}

/// The service model's constraints on a name member, `min` to `max`
/// characters of the table-name alphabet, with the service's texts, the
/// length clause first. DynamoDB lists the two clauses of an index name in
/// either order.
///
/// The length is counted in characters (Unicode scalar values). DynamoDB
/// counts an index name this way: it refuses two U+1F600 as shorter than 3
/// and accepts the length of 128 of them (measured in us-east-1 on
/// 2026-11-14).
///
/// An empty value is outside the pattern, which needs one character.
/// DynamoDB answers an empty index name, `BackupName` or `TableName` with
/// the length clause and the pattern clause (measured in us-east-1 on
/// 2026-11-18 and 2026-11-20).
///
/// # Errors
///
/// `ValidationException` with one clause per failed constraint.
pub fn validate_name_member(
    value: &str,
    path: &str,
    bounds: (usize, usize),
) -> Result<(), DynamoDbError> {
    validate_name_members(&[(value, path)], bounds)
}

/// The count of failed constraints after which DynamoDB checks no more
/// members. It lists every clause of the member that reaches the count, so an
/// answer that reaches it lists 10 or 11 clauses, and its count says the
/// same. Measured in us-east-1 on 2026-12-03 with the index names of the
/// override lists of a RestoreTableFromBackup: 100 and 5000 bad names in each
/// list got 10 clauses, six names that fail both constraints got the 10
/// clauses of the first five, 3 bad names in the LSI list and 100 in the GSI
/// list got the 3 and the first 7, and nine names that fail one constraint
/// before a name that fails both got 11, in one list and across the two
/// lists. The engine's PartiQL request checks list at most 10 clauses,
/// `MAX_PARTS` in `crates/engine/src/request_limits.rs`.
const CLAUSE_LIMIT: usize = 10;

/// [`validate_name_member`] on several `(value, path)` members, answered in
/// one message that lists each member's clauses in the order of `members`, up
/// to the member that brings the count to 10 (`CLAUSE_LIMIT`).
///
/// # Errors
///
/// `ValidationException` with one clause per failed constraint.
pub fn validate_name_members<P: AsRef<str>>(
    members: &[(&str, P)],
    bounds: (usize, usize),
) -> Result<(), DynamoDbError> {
    validate_members(members, bounds, true)
}

/// [`validate_name_members`], with the pattern clause only when `pattern`
/// is `true`.
fn validate_members<P: AsRef<str>>(
    members: &[(&str, P)],
    (min, max): (usize, usize),
    pattern: bool,
) -> Result<(), DynamoDbError> {
    let too_short = format!("Member must have length greater than or equal to {min}");
    let too_long = format!("Member must have length less than or equal to {max}");
    let mut failed = Vec::new();
    for (value, path) in members {
        if failed.len() >= CLAUSE_LIMIT {
            break;
        }
        let (value, path) = (*value, path.as_ref());
        let length = value.chars().count();
        if length < min {
            failed.push((value, path, too_short.as_str()));
        } else if length > max {
            failed.push((value, path, too_long.as_str()));
        }
        if pattern && (value.is_empty() || validate_table_name_chars(value).is_err()) {
            failed.push((
                value,
                path,
                "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            ));
        }
    }
    if failed.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        crate::error::validation_errors(&failed),
    ))
}

/// Validate an index name: 3 to 255 characters of `[a-zA-Z0-9_.-]`. Each
/// failed constraint is reported at `location`, the member path of the name
/// (`globalSecondaryIndexes.<n>.member.indexName`, 1-based), as DynamoDB
/// reports it for the GSI, LSI and vector index members of CreateTable and
/// UpdateTable (measured in us-east-1 on 2026-11-06, 2026-11-14 and
/// 2026-11-18).
///
/// Defense-in-depth: prevents SQL injection via index names that are
/// interpolated into DDL identifiers in storage-postgres. A name that passes
/// is ASCII, so its length in bytes is its length in characters.
///
/// # Errors
///
/// `ValidationException` from [`validate_name_member`].
pub fn validate_index_name(name: &str, location: &str) -> Result<(), DynamoDbError> {
    validate_name_member(name, location, INDEX_NAME_BOUNDS)
}

/// The length bounds of an index name, in characters.
pub const INDEX_NAME_BOUNDS: (usize, usize) = (3, 255);

#[cfg(test)]
mod index_name_tests;

#[cfg(test)]
mod index_key_arithmetic_tests;

/// The length bounds of an attribute name in a `KeySchema` or
/// `AttributeDefinitions` member, in characters. `CreateTable` checks them
/// with its other member constraints, in the engine.
pub const KEY_ATTRIBUTE_NAME_BOUNDS: (usize, usize) = (1, 255);

#[cfg(test)]
mod key_attribute_name_length_tests;

/// Validate a `CreateTable` request: the table name, then
/// [`validate_create_table_constraints`], then
/// [`validate_create_table_definition`]. `handle_create_table` calls the two
/// groups itself, with its tag check between them. A restore calls
/// [`validate_recorded_table`].
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub fn validate_create_table(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    validate_create_table_with(input, limits, false, &[])
}

/// [`validate_create_table`] for a request whose `null_projections` the
/// typed read holds with another `ProjectionType` (see
/// [`validate_create_table_definition`]). ImportTable calls this.
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub fn validate_create_table_with_null_projections(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    validate_create_table_with(input, limits, false, null_projections)
}

/// Validate the `CreateTable` input a restore builds from a recorded table.
/// It applies the rules of [`validate_create_table`] except six, which
/// earlier releases did not apply at `CreateTable`, so that their backups
/// restore: the projection limit of a vector index (`CreateTable` and
/// `UpdateTable` of 1.2.0 and earlier releases accepted a vector index over
/// it), the one that refuses a key schema naming an attribute twice
/// (1.0.0's `CreateTable` accepted three such global secondary index rows
/// and an `UpdateTable` index `Create` accepted them too; the table's own
/// repeated-name rule is skipped as well), the one that
/// refuses an index key schema whose HASH and RANGE elements name one
/// attribute (#1073), a name defined twice in
/// `AttributeDefinitions`, a key schema with more keys than there are
/// definitions, and the count of its vector indexes in the budget of
/// projected attributes and in the count of global secondary indexes, which
/// 1.2.0 did not count them in. Every key of each key schema still needs a
/// definition.
///
/// # Errors
///
/// As [`validate_create_table`].
pub fn validate_recorded_table(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    validate_create_table_with(input, limits, true, &[])
}

fn validate_create_table_with(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    recorded: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    validate_table_name(&input.table_name, limits)?;
    validate_create_table_constraints(input)?;
    validate_create_table_definition_with(input, limits, recorded, null_projections)
}

/// The `CreateTable` checks the service makes before a tag key that reads
/// `aws:` once U+017F is read as `s`: each index name, the table's throughput
/// against its billing mode, and the throughput minimum of a provisioned
/// table's GSIs (measured 2026-11-24). Then the table's capacity bound,
/// which the service checks after the minimum (measured 2026-11-18). Its order
/// against that tag key is not measured.
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub fn validate_create_table_constraints(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    for (position, gsi) in input.global_secondary_indexes.iter().flatten().enumerate() {
        validate_index_name(
            &gsi.index_name,
            &format!("globalSecondaryIndexes.{}.member.indexName", position + 1),
        )?;
    }
    for (position, lsi) in input.local_secondary_indexes.iter().flatten().enumerate() {
        validate_index_name(
            &lsi.index_name,
            &format!("localSecondaryIndexes.{}.member.indexName", position + 1),
        )?;
    }
    validate_provisioned_throughput(input)?;
    if let Some(pt) = &input.provisioned_throughput {
        provisioned_limits::check_table_capacity_bounds(pt)?;
    }
    Ok(())
}

/// The rest of the `CreateTable` checks, which the service makes after that
/// tag key. Measured on 2026-11-20 and 2026-11-24: two HASH keys, a third key
/// schema element, an undefined or unused attribute definition, a GSI's
/// throughput on an on-demand table and `StreamEnabled` without a view type.
/// Measured on 2026-12-09: a provisioned table's GSI with no throughput.
///
/// When `allow_multipart_table_keys` is `true`, base tables may have up to 4 HASH
/// and 4 RANGE key schema elements (preview extension). GSIs always allow multi-part
/// keys regardless of this flag.
///
/// `null_projections` are the indexes whose `ProjectionType` the request
/// sent as null or left out. The typed read holds another value for them.
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub fn validate_create_table_definition(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    validate_create_table_definition_with(input, limits, false, null_projections)
}

/// An index whose `ProjectionType` a request sent as null or left out, by
/// its list and its position in the list, from 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NullProjectionType {
    pub list: IndexList,
    pub position: usize,
}

/// The index lists of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexList {
    Local,
    Global,
    Vector,
}

/// The service's answer to a [`NullProjectionType`].
pub const UNKNOWN_PROJECTION_TYPE_NULL: &str =
    "One or more parameter values were invalid: Unknown ProjectionType: null";

/// [`validate_create_table_definition`] for a request, or for a recorded
/// table, which skips the rules [`validate_recorded_table`] names.
fn validate_create_table_definition_with(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    recorded: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    // The keySchema length, then the table's key schema against the
    // definitions and a name defined twice, all before the key schema shape
    // checks (measured 2026-10-26 and 2026-11-25; see key_definitions.rs).
    // Beside an empty index list, a vector index with `Dimensions` 0 answers
    // before an undefined table key (measured 2026-12-14). Its order against
    // the keySchema length, a name defined twice, a repeated table key name
    // and the key schema shape checks is not measured.
    validate_key_schema_size(input, limits.allow_multipart_table_keys)?;
    if empty_index_list(input).is_some() {
        vector_members::validate_vector_index_member_constraints(input)?;
    }
    if !recorded {
        validate_definition_count(&input.key_schema, &input.attribute_definitions)?;
    }
    // A multi-part table key schema may name one attribute as HASH and RANGE,
    // as in earlier releases, and a backup can record such a table.
    if !limits.allow_multipart_table_keys {
        validate_hash_and_range_differ(&input.key_schema)?;
    }
    // A table key schema that repeats a name answers ahead of a name defined
    // twice, where an index key schema answers after it (measured
    // 2026-12-13).
    if !recorded {
        validate_distinct_key_attributes(&input.key_schema)?;
        validate_unique_attribute_definitions(&input.attribute_definitions)?;
    }
    // Order of the new rule, from rows measured against the service
    // (us-east-1, 2026-12-05 and 2026-12-08): the table's billing check is
    // in `validate_create_table_constraints`, which runs first. The table's
    // own rule runs above, ahead of the duplicate definition check and the
    // shape checks of `validate_key_schema`. Each index follows in
    // turn, and an index whose key schema repeats a name answers the rule
    // before its own shape checks. A GSI runs its billing checks first, then
    // the table's key definitions, then the rule. An LSI runs no billing
    // check: it runs the table's key definitions, then the rule. GSIs are
    // checked before LSIs, as on main, except that an LSI rule answers
    // ahead of the GSI key schema faults (`validate_lsi_rule_before_gsis`). A provisioned GSI with no throughput
    // (`gsi_throughput`, measured 2026-12-09) answers before its own repeated
    // name, as it does before that index's other faults; the rule of an
    // earlier GSI or of an LSI still answers first. The other definition
    // checks, and the shape checks of an index that does not repeat a name,
    // keep main's place. The GSI billing check stays before the attribute
    // definition checks, as measured on 2026-12-05 (2 of 2). Main always
    // checked the definitions first; this branch moves the billing check ahead.
    validate_key_schema(input, limits.allow_multipart_table_keys)?;
    validate_index_lists_not_empty(input, limits, !recorded, null_projections)?;
    gsi_throughput::validate_gsi_throughput_specified(input, limits, !recorded, null_projections)?;
    validate_lsi_rule_before_gsis(input, limits, !recorded, null_projections)?;
    validate_gsi_key_schemas(input, limits, !recorded, null_projections)?;
    validate_lsi_key_schemas(input, limits, !recorded, null_projections)?;
    validate_gsi_provisioned_throughput(input, usize::MAX)?;
    validate_attribute_definitions(input, recorded, limits, null_projections)?;
    validate_lsi_count(input, limits)?;
    validate_lsi_requires_range_key(input)?;
    validate_index_names_and_projections(input, null_projections, None)?;
    // The service answers the faults of the vector indexes, then the budget
    // of projected attributes, then an unused definition (measured
    // 2026-12-17). A recorded table (`validate_recorded_table`) skips the
    // projection limit of a vector index.
    validate_vector_indexes(input, !recorded)?;
    // A recorded table (`validate_recorded_table`) keeps its vector indexes
    // out of the budget, as 1.2.0 counted, so the backup of a table 1.2.0
    // created restores.
    let vector_projected = vector_projected_attribute_count(
        input
            .vector_indexes
            .iter()
            .flatten()
            .filter(|_| !recorded)
            .map(|vi| {
                (
                    vi.projection.as_ref(),
                    vi.vector_attribute.attribute_name.as_str(),
                    vi.search_schema.as_deref(),
                )
            }),
    );
    validate_projected_attribute_total(
        projected_non_key_attribute_count(
            input
                .global_secondary_indexes
                .iter()
                .flatten()
                .map(|i| &i.projection)
                .chain(
                    input
                        .local_secondary_indexes
                        .iter()
                        .flatten()
                        .map(|i| &i.projection),
                ),
        ) + vector_projected,
    )?;
    unused_definitions::validate_attribute_definitions_used(input)?;
    // Then the stream rule, the billing mode of the vector indexes, the GSI
    // count and the vector index count (measured 2026-12-17).
    validate_stream_specification(input)?;
    validate_vector_index_billing(input)?;
    validate_gsi_count(input, limits, recorded)?;
    validate_vector_index_count(input)?;
    validate_create_table_warm_throughput(input)?;
    Ok(())
}

/// Refuse an empty `LocalSecondaryIndexes` list, then an empty
/// `GlobalSecondaryIndexes` list: with both empty, DynamoDB names
/// `LocalSecondaryIndexes` (measured 2026-11-14). An absent member passes.
/// DynamoDB checks the table, then an empty `LocalSecondaryIndexes` list,
/// then the faults of the local secondary indexes, then an empty
/// `GlobalSecondaryIndexes` list, then the faults of each GSI (measured
/// 2026-11-18 and 2026-12-14). When [`empty_index_list`] names a list,
/// `validate_create_table_definition_with` checks the member constraints of
/// each vector index before the table's key schema against the definitions.
/// Beside an empty list, the service answers a vector index with
/// `Dimensions` 0 before an undefined table key (measured 2026-12-14). Its
/// order against the other table key checks is not measured. A table
/// capacity of 0, also a member constraint, comes before an empty
/// `GlobalSecondaryIndexes` list (measured 2026-12-14).
fn validate_index_lists_not_empty(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    let member = match empty_index_list(input) {
        Some(member @ "LocalSecondaryIndexes") => {
            validate_table_key_definitions(input)?;
            member
        }
        Some(member) => {
            validate_local_index_faults(
                input,
                limits,
                refuse_repeated_key_attribute,
                null_projections,
            )?;
            validate_unique_index_names(input)?;
            member
        }
        None => return Ok(()),
    };
    Err(DynamoDbError::ValidationException(error_message(
        ErrorMessageKey::IndexListEmpty,
        &[member],
    )))
}

/// The index list member that [`validate_index_lists_not_empty`] refuses as
/// an empty list, `LocalSecondaryIndexes` when both are empty, or `None`. An
/// empty `LocalSecondaryIndexes` list beside a GSI with an empty key schema
/// gives `None`: that key schema keeps its answer from
/// `validate_gsi_key_schemas`, as in `gsi_throughput`, because the service
/// reports it as a member constraint.
fn empty_index_list(input: &CreateTableInput) -> Option<&'static str> {
    let gsis = input.global_secondary_indexes.as_deref();
    if matches!(input.local_secondary_indexes.as_deref(), Some([])) {
        let empty_key_schema = gsis
            .unwrap_or_default()
            .iter()
            .any(|g| g.key_schema.is_empty());
        (!empty_key_schema).then_some("LocalSecondaryIndexes")
    } else {
        matches!(gsis, Some([])).then_some("GlobalSecondaryIndexes")
    }
}

#[cfg(test)]
mod empty_index_list_tests;
#[cfg(test)]
mod hash_and_range_tests;
#[cfg(test)]
mod index_projection_order_tests;
#[cfg(test)]
mod vector_create_order_tests;

/// The table's key definitions, then the faults of the local secondary
/// indexes in the order the service reports them before a provisioned GSI
/// with no throughput (`gsi_throughput`): their key schema, their count, a
/// table without a range key, then each LSI in turn, its undefined key and
/// its projection. The service also reports the count, the range key and
/// each LSI in turn before an empty `GlobalSecondaryIndexes` list.
fn validate_local_index_faults(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    validate_table_key_definitions(input)?;
    let recorded = !refuse_repeated_key_attribute;
    validate_lsi_key_schemas(
        input,
        limits,
        refuse_repeated_key_attribute,
        null_projections,
    )?;
    validate_lsi_count(input, limits)?;
    validate_lsi_requires_range_key(input)?;
    // The projection of an earlier LSI, its null ProjectionType first,
    // answers before an undefined key of a later one (measured 2026-12-28
    // and 2026-12-31 beside an empty `GlobalSecondaryIndexes` list and
    // beside a GSI with no throughput).
    let lsis = input.local_secondary_indexes.iter().flatten();
    key_definitions::validate_earlier_indexes(
        input,
        IndexList::Local,
        null_projections,
        recorded,
        lsis.map(|l| (&l.key_schema, &l.projection)),
    )
}

/// Most attributes a table may project across all of its indexes: the
/// `NonKeyAttributes` of its global and local secondary indexes, and what
/// [`vector_index_projected_attributes`] counts for each vector index that
/// projects `INCLUDE` or `KEYS_ONLY`. An attribute projected into two indexes
/// counts twice.
pub const MAX_PROJECTED_NON_KEY_ATTRIBUTES: usize = 100;

/// The attributes the service counts in [`MAX_PROJECTED_NON_KEY_ATTRIBUTES`]
/// for one vector index that projects `INCLUDE` or `KEYS_ONLY`, given its
/// projection, its vector attribute and its search schema: the names of its
/// `NonKeyAttributes`, its vector attribute and its `INLINE_FILTER` elements,
/// each name once, and no `HASH` element (measured in us-east-1 on
/// 2026-12-17). [`vector_projected_attribute_count`] leaves out a vector index
/// that projects `ALL`.
fn vector_index_projected_attributes(
    projection: Option<&crate::types::Projection>,
    vector_attribute: &str,
    search_schema: Option<&[crate::types::SearchSchemaElement]>,
) -> usize {
    let mut names: std::collections::HashSet<&str> = projection
        .iter()
        .flat_map(|p| p.non_key_attributes.iter().flatten())
        .map(String::as_str)
        .collect();
    names.insert(vector_attribute);
    names.extend(
        search_schema
            .iter()
            .copied()
            .flatten()
            .filter(|e| e.element_type == crate::types::SearchSchemaElementType::InlineFilter)
            .map(|e| e.attribute_name.as_str()),
    );
    names.len()
}

/// What the given vector indexes add to [`MAX_PROJECTED_NON_KEY_ATTRIBUTES`],
/// each given by its projection, its vector attribute and its search schema:
/// [`vector_index_projected_attributes`] for each one, and nothing for one
/// that projects `ALL` (measured in us-east-1 on 2026-12-17). `CreateTable`
/// counts the request's vector indexes, and the index `Create` actions of
/// `UpdateTable` count the table's and the created one.
pub fn vector_projected_attribute_count<'a>(
    indexes: impl IntoIterator<
        Item = (
            Option<&'a crate::types::Projection>,
            &'a str,
            Option<&'a [crate::types::SearchSchemaElement]>,
        ),
    >,
) -> usize {
    indexes
        .into_iter()
        .filter(|(projection, _, _)| {
            !projection.is_some_and(|p| p.projection_type == crate::types::ProjectionType::All)
        })
        .map(|(projection, attribute, schema)| {
            vector_index_projected_attributes(projection, attribute, schema)
        })
        .sum()
}

/// The number of `NonKeyAttributes` the given projections name, counted the
/// way [`MAX_PROJECTED_NON_KEY_ATTRIBUTES`] counts them.
pub fn projected_non_key_attribute_count<'a>(
    projections: impl IntoIterator<Item = &'a crate::types::Projection>,
) -> usize {
    projections
        .into_iter()
        .map(|p| p.non_key_attributes.as_ref().map_or(0, Vec::len))
        .sum()
}

/// Refuse a table whose indexes project more than
/// [`MAX_PROJECTED_NON_KEY_ATTRIBUTES`] attributes in total. Used by
/// `CreateTable` (and so by `RestoreTableFromBackup`, which validates its
/// target as a `CreateTable`) and by the GSI creation of `UpdateTable`. The
/// service answers both with this text (measured in us-east-1 on 2026-12-17).
///
/// # Errors
///
/// `ValidationException` when `projected` exceeds the limit.
pub fn validate_projected_attribute_total(projected: usize) -> Result<(), DynamoDbError> {
    if projected > MAX_PROJECTED_NON_KEY_ATTRIBUTES {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Number of projected attributes in all \
             indexes exceeds limit of {MAX_PROJECTED_NON_KEY_ATTRIBUTES}, number of projected \
             attributes:{projected}"
        )));
    }
    Ok(())
}

/// The constraint the service names for a capacity figure below 1.
const AT_LEAST_ONE: &str = "Member must have value greater than or equal to 1";

/// Add a `(value, member path)` fault for each capacity figure below 1,
/// `writeCapacityUnits` first, as the service lists them. `prefix` is the
/// request path to the `ProvisionedThroughput`.
fn below_minimum_faults(
    read_capacity_units: i64,
    write_capacity_units: i64,
    prefix: &str,
    faults: &mut Vec<(String, String)>,
) {
    for (value, unit) in [
        (write_capacity_units, "writeCapacityUnits"),
        (read_capacity_units, "readCapacityUnits"),
    ] {
        if value < 1 {
            faults.push((value.to_string(), format!("{prefix}.{unit}")));
        }
    }
}

/// One `ValidationException` naming the faults, or `None` when there is
/// none. The service names and counts the first 10 only (measured 2026-12-02
/// with 20 and 21 indexes below 1).
fn below_minimum_error(faults: &[(String, String)]) -> Option<DynamoDbError> {
    if faults.is_empty() {
        return None;
    }
    let clauses: Vec<(&str, &str, &str)> = faults
        .iter()
        .take(CLAUSE_LIMIT)
        .map(|(value, path)| (value.as_str(), path.as_str(), AT_LEAST_ONE))
        .collect();
    Some(DynamoDbError::ValidationException(
        crate::error::validation_errors(&clauses),
    ))
}

/// DynamoDB's `ValidationException` for a `ReadCapacityUnits` or
/// `WriteCapacityUnits` below 1, or `None` when both are at least 1.
///
/// `prefix` is the request path to the `ProvisionedThroughput`, such as
/// `"provisionedThroughput"` for UpdateTable or
/// `"provisionedThroughputOverride"` for RestoreTableFromBackup. The service
/// writes one constraint clause per member below 1, `writeCapacityUnits`
/// first, and counts them in the lead sentence.
pub fn provisioned_below_minimum_error(
    read_capacity_units: i64,
    write_capacity_units: i64,
    prefix: &str,
) -> Option<DynamoDbError> {
    let mut faults = Vec::new();
    below_minimum_faults(
        read_capacity_units,
        write_capacity_units,
        prefix,
        &mut faults,
    );
    below_minimum_error(&faults)
}

/// Refuse an `UpdateTable` GSI `Create` throughput below 1 read or write
/// unit, naming the index. This keeps ExtendDB's older text; the service
/// names `globalSecondaryIndexUpdates.<n>.member.create.provisionedThroughput`
/// members. `CreateTable` names each index member in
/// [`validate_provisioned_throughput`]. A GSI given no throughput is accepted,
/// as before.
///
/// # Errors
///
/// `ValidationException` naming the index.
pub fn validate_index_throughput_minimum(
    index_name: &str,
    throughput: Option<&crate::types::ProvisionedThroughput>,
) -> Result<(), DynamoDbError> {
    match throughput {
        Some(t) if t.read_capacity_units < 1 || t.write_capacity_units < 1 => {
            Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: ReadCapacityUnits and \
                 WriteCapacityUnits must both be greater than or equal to 1 for index: \
                 {index_name}"
            )))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod search_schema_shape_tests {
    use super::{MAX_SEARCH_SCHEMA_INLINE_FILTERS, validate_search_schema_shape};
    use crate::types::{SearchSchemaElement, SearchSchemaElementType};

    fn element(name: &str, element_type: SearchSchemaElementType) -> SearchSchemaElement {
        SearchSchemaElement {
            attribute_name: name.to_owned(),
            element_type,
        }
    }

    fn hash(name: &str) -> SearchSchemaElement {
        element(name, SearchSchemaElementType::Hash)
    }

    fn filter(name: &str) -> SearchSchemaElement {
        element(name, SearchSchemaElementType::InlineFilter)
    }

    #[test]
    fn no_search_schema_is_allowed() {
        // The HASH element is optional: an index without one searches the table.
        validate_search_schema_shape(None).expect("absent schema is valid");
    }

    #[test]
    fn one_hash_is_allowed() {
        validate_search_schema_shape(Some(&[hash("t")])).expect("one HASH is valid");
    }

    /// The case that mattered: a two-HASH schema was accepted and then could not be
    /// honoured, because the query side requires a condition for every HASH while a
    /// backend resolves the scope from the first and demotes the rest.
    #[test]
    fn two_hash_elements_are_rejected_with_the_measured_message() {
        let err = validate_search_schema_shape(Some(&[hash("a"), hash("b")]))
            .expect_err("two HASH elements must be rejected");
        assert_eq!(
            format!("{err}"),
            "One or more parameter values were invalid: Value '2' at 'SearchSchema' \
             failed to satisfy constraint: Member must have HASH count less than or \
             equal to 1"
        );
    }

    #[test]
    fn the_inline_filter_cap_is_a_boundary_not_a_range() {
        let at_cap: Vec<_> = (0..MAX_SEARCH_SCHEMA_INLINE_FILTERS)
            .map(|i| filter(&format!("f{i}")))
            .collect();
        validate_search_schema_shape(Some(&at_cap)).expect("the cap itself is allowed");

        let over_cap: Vec<_> = (0..=MAX_SEARCH_SCHEMA_INLINE_FILTERS)
            .map(|i| filter(&format!("f{i}")))
            .collect();
        let err = validate_search_schema_shape(Some(&over_cap))
            .expect_err("one over the cap must be rejected");
        assert_eq!(
            format!("{err}"),
            "One or more parameter values were invalid: Value '19' at 'SearchSchema' \
             failed to satisfy constraint: Member must have INLINE_FILTER count less \
             than or equal to 18"
        );
    }

    /// Pins the measured number. The query-side cap (`MAX_SEARCH_CONDITIONS`)
    /// allows eighteen inline filters too, but it is a separate constant measured
    /// separately, so a change to one must not be carried over to the other
    /// without its own measurement.
    #[test]
    fn the_inline_filter_cap_is_eighteen_as_measured() {
        assert_eq!(MAX_SEARCH_SCHEMA_INLINE_FILTERS, 18);
    }

    #[test]
    fn a_hash_plus_filters_is_allowed() {
        let mut elements = vec![hash("t")];
        elements.extend((0..MAX_SEARCH_SCHEMA_INLINE_FILTERS).map(|i| filter(&format!("f{i}"))));
        validate_search_schema_shape(Some(&elements))
            .expect("one HASH plus the filter cap is valid");
    }
}

/// Maximum `HASH` elements in a vector index search schema.
///
/// Measured against the live service 2026-08-06. Without this check the contract
/// accepted a schema it then could not honour: `validate_conditions_against_search_schema`
/// requires a condition for EVERY declared HASH, while a backend resolving the scope
/// takes the first HASH and demotes the rest to filters. So a two-HASH schema was
/// internally contradictory rather than merely unvalidated.
const MAX_SEARCH_SCHEMA_HASH: usize = 1;

/// Maximum `INLINE_FILTER` elements in a vector index search schema.
///
/// Measured against the live service 2026-08-06 as **18**, which is deliberately
/// recorded rather than derived. The query-side cap (`MAX_SEARCH_CONDITIONS`,
/// one HASH plus eighteen filters, measured 2026-10-29) is the same number, but
/// the two are checked at different points and are kept as separate constants.
const MAX_SEARCH_SCHEMA_INLINE_FILTERS: usize = 18;

/// Validate the shape of a vector index search schema.
///
/// Messages measured against the live service 2026-08-06 by signing raw requests,
/// since no published SDK models vector indexes:
///
/// ```text
/// One or more parameter values were invalid: Value '2' at 'SearchSchema' failed to
/// satisfy constraint: Member must have HASH count less than or equal to 1
/// ```
///
/// Note the field is `SearchSchema` in its request-shape capitalisation, not the
/// lower-camel positional path used by the projection message: the service is not
/// internally consistent here, so each message is reproduced as observed rather
/// than normalised.
fn validate_search_schema_shape(
    search_schema: Option<&[crate::types::SearchSchemaElement]>,
) -> Result<(), DynamoDbError> {
    let Some(elements) = search_schema else {
        return Ok(());
    };
    let hash_count = elements
        .iter()
        .filter(|e| e.element_type == crate::types::SearchSchemaElementType::Hash)
        .count();
    if hash_count > MAX_SEARCH_SCHEMA_HASH {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Value '{hash_count}' at \
             'SearchSchema' failed to satisfy constraint: Member must have HASH count \
             less than or equal to {MAX_SEARCH_SCHEMA_HASH}"
        )));
    }
    let filter_count = elements
        .iter()
        .filter(|e| e.element_type == crate::types::SearchSchemaElementType::InlineFilter)
        .count();
    if filter_count > MAX_SEARCH_SCHEMA_INLINE_FILTERS {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Value '{filter_count}' at \
             'SearchSchema' failed to satisfy constraint: Member must have \
             INLINE_FILTER count less than or equal to \
             {MAX_SEARCH_SCHEMA_INLINE_FILTERS}"
        )));
    }
    Ok(())
}

/// Rules that apply to one vector index specification, wherever it arrives from.
///
/// Each index needs a `Projection`, a well-formed name, `Dimensions` in `1..=4096`,
/// a non-empty vector attribute name, and a search schema within the measured HASH
/// and `INLINE_FILTER` caps. The distance function is enforced by the type system
/// through enum deserialization.
///
/// Multi-fault parity is deliberately not attempted: the service aggregates faults
/// (`"N validation errors detected"`) with its own field ordering, whereas this
/// returns the first fault it finds and hardcodes a count of one. Single-fault
/// wording is measured and exact, which is what a client parsing one error sees.
///
/// `CreateTable` and `UpdateTable`'s create action carry the same shape, so they
/// get the same rules: a malformed index is rejected identically whichever path
/// it arrives by, rather than each handler enforcing its own subset.
///
/// `position` numbers the element within its request list, from 1, because that is
/// how the service numbers it in the message below.
/// Attribute-definition rules for one vector index, applied on both paths.
///
/// Both are decidable from the request alone, so they belong here rather than
/// in a backend: the vector attribute must NOT be declared in
/// `AttributeDefinitions` (the opposite of the rule for key attributes), and
/// every `SearchSchema` element MUST be. Measured 2026-08-13; on `UpdateTable`
/// the search-schema definition must be present in that request even when the
/// attribute is already declared on the table.
fn validate_vector_index_attribute_definitions(
    vi: &crate::types::VectorIndexSpecification,
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    refuse_declared_vector_attribute(vi, attribute_definitions)?;
    refuse_undeclared_search_schema(vi, attribute_definitions)
}

fn refuse_declared_vector_attribute(
    vi: &crate::types::VectorIndexSpecification,
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let vector_attr = &vi.vector_attribute.attribute_name;
    if attribute_definitions
        .iter()
        .any(|ad| &ad.attribute_name == vector_attr)
    {
        return Err(DynamoDbError::ValidationException(
            crate::types::vector_attribute_conflicting_definition(vector_attr),
        ));
    }
    Ok(())
}

fn refuse_undeclared_search_schema(
    vi: &crate::types::VectorIndexSpecification,
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    for element in vi.search_schema.iter().flatten() {
        if !attribute_definitions
            .iter()
            .any(|ad| ad.attribute_name == element.attribute_name)
        {
            return Err(DynamoDbError::ValidationException(
                crate::types::VECTOR_SEARCH_SCHEMA_UNDECLARED.to_owned(),
            ));
        }
    }
    Ok(())
}

use vector_members::{
    validate_vector_attribute_named, validate_vector_index_dimensions_at_least_one,
    validate_vector_index_members, validate_vector_index_projection_present,
};

/// `member_path` is the request-model path to the index element, without the
/// trailing leaf: `vectorIndexes.{n}.member` on CreateTable and
/// `vectorIndexUpdates.{n}.member.create` on UpdateTable, both 1-based.
/// The `.create` segment on the update path is measured, not inferred:
/// probed live 2026-08-24 (us-east-1) with client-side validation disabled,
/// a `Create` with `Dimensions: 0` answers
/// `Value '0' at 'vectorIndexUpdates.1.member.create.dimensions' ...`.
fn validate_one_vector_index(
    vi: &crate::types::VectorIndexSpecification,
    member_path: &str,
) -> Result<(), DynamoDbError> {
    validate_vector_index_projection_present(vi, member_path)?;
    validate_index_name(&vi.index_name, &format!("{member_path}.indexName"))?;
    validate_search_schema_shape(vi.search_schema.as_deref())?;
    validate_vector_index_dimensions_at_least_one(vi, member_path)?;
    if vi.dimensions > 4096 {
        // Verified against the service 2026-08-05: Dimensions=4097 and 8192
        // both return exactly this message.
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Number of dimensions must be \
             between 1 and 4096 inclusive."
                .to_owned(),
        ));
    }
    validate_vector_attribute_named(vi)
}

/// Most attributes one vector index may project.
const MAX_VECTOR_INDEX_PROJECTED_ATTRIBUTES: usize = 20;

/// Refuse a vector index that projects more than
/// [`MAX_VECTOR_INDEX_PROJECTED_ATTRIBUTES`] attributes, as
/// [`vector_index_projected_attributes`] counts them (measured in us-east-1 on
/// 2026-12-15).
fn validate_vector_index_projected_attributes(
    vi: &crate::types::VectorIndexSpecification,
) -> Result<(), DynamoDbError> {
    let projected = vector_index_projected_attributes(
        vi.projection.as_ref(),
        &vi.vector_attribute.attribute_name,
        vi.search_schema.as_deref(),
    );
    if projected > MAX_VECTOR_INDEX_PROJECTED_ATTRIBUTES {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Number of projected attributes for a \
             vector index exceeds limit of {MAX_VECTOR_INDEX_PROJECTED_ATTRIBUTES}, number of \
             projected attributes:{projected}"
        )));
    }
    Ok(())
}

/// The vector index checks of `CreateTable` that the service makes before the
/// budget of projected attributes: an empty list, then the member constraints
/// of every index, then for each index its shape, its undefined `SearchSchema`
/// attribute and its projection limit, then conflicting dimensions, then a
/// vector attribute in `AttributeDefinitions` (measured in us-east-1 on
/// 2026-12-15 and 2026-12-17). `check_projected_attributes` is `false` for a
/// recorded table, which [`validate_recorded_table`] restores.
fn validate_vector_indexes(
    input: &CreateTableInput,
    check_projected_attributes: bool,
) -> Result<(), DynamoDbError> {
    let Some(vis) = input.vector_indexes.as_ref() else {
        return Ok(());
    };
    if vis.is_empty() {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::IndexListEmpty,
            &["VectorIndexes"],
        )));
    }
    vector_members::validate_vector_index_member_constraints(input)?;
    for (position, vi) in vis.iter().enumerate() {
        validate_one_vector_index(vi, &format!("vectorIndexes.{}.member", position + 1))?;
        refuse_undeclared_search_schema(vi, &input.attribute_definitions)?;
        if check_projected_attributes {
            validate_vector_index_projected_attributes(vi)?;
        }
    }

    // Several indexes may share one vector attribute, but they must agree on its
    // Dimensions: the attribute stores one vector, so two indexes declaring
    // different sizes for it contradict each other. The service rejects the
    // create naming the attribute; wording pinned by the ground-truth runs of
    // 2026-08-24 (us-east-1 and eu-west-2 both answer exactly this). The first
    // index that differs from the first one on its attribute answers.
    let mut first_dimensions = std::collections::HashMap::new();
    for vi in vis {
        let first = *first_dimensions
            .entry(vi.vector_attribute.attribute_name.as_str())
            .or_insert(vi.dimensions);
        if first != vi.dimensions {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Conflicting attribute \
                 definition for '{}'. All VectorIndexes on the same vector attribute \
                 must use the same dimensions.",
                vi.vector_attribute.attribute_name
            )));
        }
    }

    // A vector attribute must NOT be declared in AttributeDefinitions, even
    // when it is also a key attribute: `VectorAttributeDefinition` carries no
    // type. Measured against the service on 2026-08-11.
    vis.iter()
        .try_for_each(|vi| refuse_declared_vector_attribute(vi, &input.attribute_definitions))
}

/// The billing mode of a table with vector indexes, which the service checks
/// after the stream rule and before the GSI count (measured in us-east-1 on
/// 2026-12-17).
fn validate_vector_index_billing(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    if input.vector_indexes.is_none() {
        return Ok(());
    }

    // Vector indexes are supported only on on-demand tables. Documented under
    // "Requirements and limitations" and again in the quota table, which lists
    // vector index capacity mode as on-demand only. `BillingMode` defaults to
    // PROVISIONED when absent, so an omitted BillingMode is a rejection too.
    //
    // Wording measured against the service on 2026-08-11 and held in the
    // constant, which the UpdateTable paths share: the service returns one
    // string for every direction of this rule. `validate_vector_indexes` has
    // refused an empty list before this runs.
    if input.billing_mode.unwrap_or(BillingMode::Provisioned) != BillingMode::PayPerRequest {
        return Err(DynamoDbError::ValidationException(
            VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST.to_owned(),
        ));
    }
    Ok(())
}

/// The count of a table's vector indexes, which the service checks after the
/// GSI count (measured in us-east-1 on 2026-12-17).
fn validate_vector_index_count(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    // Wording measured against the service on 2026-08-11. Note the service does not
    // echo the offending count here, unlike its SearchSchema messages, so neither
    // does this.
    if input.vector_indexes.as_ref().map_or(0, Vec::len) > MAX_VECTOR_INDEXES_PER_TABLE {
        return Err(DynamoDbError::ValidationException(
            VECTOR_INDEX_COUNT_LIMIT_CREATE.to_owned(),
        ));
    }
    Ok(())
}

/// The member constraints of each element of an `UpdateTable` request's
/// `VectorIndexUpdates`, at `vectorIndexUpdates.<n>.member` from 1: those of a
/// `Create`, and the index name of a `Delete`. The service checks every
/// element's before its billing and index update rules, and before the rules of
/// [`validate_vector_index_updates`] (measured 2026-12-15).
///
/// # Errors
///
/// `ValidationException` for the first failed constraint.
pub fn validate_vector_index_update_members(
    updates: Option<&Vec<crate::types::VectorIndexUpdate>>,
) -> Result<(), DynamoDbError> {
    for (position, update) in updates.into_iter().flatten().enumerate() {
        let member_path = format!("vectorIndexUpdates.{}.member", position + 1);
        if let Some(create) = &update.create {
            validate_vector_index_members(create, &format!("{member_path}.create"))?;
        }
        if let Some(delete) = &update.delete {
            validate_index_name(
                &delete.index_name,
                &format!("{member_path}.delete.indexName"),
            )?;
        }
    }
    Ok(())
}

/// Validate the vector index changes on an `UpdateTable` request.
///
/// Deliberately limited to what core can decide from the request alone. It does
/// not check whether a created name is already taken, or whether a deleted index
/// exists, because the service's error for a name clash changes CLASS with the
/// state of the existing index, `ValidationException` when it is ACTIVE and
/// `ResourceInUseException` while it is still creating, and `TableKeyInfo` does
/// not carry index status. Reporting the wrong class would be worse than leaving
/// it to the layer that knows. Those messages are recorded as
/// [`VECTOR_INDEX_ALREADY_EXISTS`](crate::types::VECTOR_INDEX_ALREADY_EXISTS) and
/// [`VECTOR_INDEX_CREATE_IN_USE_PREFIX`](crate::types::VECTOR_INDEX_CREATE_IN_USE_PREFIX)
/// so both backends produce identical text.
///
/// The caller checks [`validate_vector_index_update_members`] first. The
/// service checks the rules here after its billing mode rules, its
/// `GlobalSecondaryIndexUpdates` rules and its refusal of a switch to
/// `PROVISIONED`, and before its stream rules: each element carries a
/// `Create` or a `Delete`, and each `Create` has the shape `CreateTable`
/// requires, its `SearchSchema` attributes defined, no vector attribute
/// defined, a projection that passes the rule `CreateTable` applies, and at
/// most 20 projected attributes. The service checks the elements in order and
/// answers the first fault (measured 2026-12-17: `[{}, Create with an
/// undefined SearchSchema attribute]` answers the element rule, and a
/// `KEYS_ONLY` projection of an earlier element answers before an undefined
/// attribute of a later one). The service checks [`online_index_limit`]
/// later.
///
/// # Errors
/// Returns [`DynamoDbError::ValidationException`] for the first element with
/// no action, or a create action that carries a malformed index.
pub fn validate_vector_index_updates(
    updates: Option<&Vec<crate::types::VectorIndexUpdate>>,
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_vector_index_updates_with(updates, attribute_definitions, &[])
}

/// [`validate_vector_index_updates`], where `null_projections` are the
/// Creates whose `ProjectionType` the request sent as null or left out.
///
/// # Errors
///
/// As [`validate_vector_index_updates`].
pub fn validate_vector_index_updates_with(
    updates: Option<&Vec<crate::types::VectorIndexUpdate>>,
    attribute_definitions: &[AttributeDefinition],
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    let Some(updates) = updates else {
        return Ok(());
    };
    if updates.is_empty() {
        return Ok(());
    }
    // The request-model rules of every element come before the one online
    // index limit. The ordering is measured, not chosen: probed live
    // 2026-08-24 (us-east-1), a two-action request carrying a malformed
    // create (a Dimensions of 0, or a missing Projection) answers the
    // model-layer ValidationException for the malformed element, not the
    // subscriber limit. (The service aggregates multiple model faults into one
    // "N validation errors detected" message; single-fault reporting here is
    // the same deliberate divergence documented on validate_one_vector_index.)
    for (position, update) in updates.iter().enumerate() {
        match (&update.create, &update.delete) {
            (None, None) => {
                return Err(DynamoDbError::ValidationException(
                    "One or more parameter values were invalid: One of VectorIndexUpdate.Create \
                     or VectorIndexUpdate.Delete must not be null"
                        .to_owned(),
                ));
            }
            (Some(create), _) => {
                validate_one_vector_index(
                    create,
                    &format!("vectorIndexUpdates.{}.member.create", position + 1),
                )?;
                validate_vector_index_attribute_definitions(create, attribute_definitions)?;
                null_fault(null_projections, IndexList::Vector, position)?;
                // The projection type, then the count, after the attribute
                // definitions (measured 2026-12-15).
                if let Some(projection) = &create.projection {
                    check_projection(projection)?;
                }
                validate_vector_index_projected_attributes(create)?;
            }
            (None, Some(_)) => {}
        }
    }
    Ok(())
}

/// The one online index limit of an `UpdateTable` request that carries
/// `VectorIndexUpdates`: it creates or deletes one index at most, counting
/// its vector index and global secondary index actions together. The service
/// checks it after the stream rules and the table lookup (measured
/// 2026-12-17). The caller has checked that each `GlobalSecondaryIndexUpdates`
/// element carries one action, as `validate_gsi_updates` of the engine does.
///
/// A request with a table `ProvisionedThroughput` is not counted. The service
/// answers it with `You cannot create or delete index while updating table
/// IOPS` before the limit, beside a GSI action and beside vector actions alone
/// (measured 2026-12-17). The engine does not make that rule (#1742), so the
/// later rules answer such a request. On a `PAY_PER_REQUEST` table the billing
/// mode rules refuse the throughput. On a `PROVISIONED` table, which has no
/// vector index, a vector `Delete` gets `ResourceNotFoundException` and a
/// vector `Create` gets `Vector indexes are only supported for
/// PAY_PER_REQUEST tables`.
///
/// # Errors
///
/// `LimitExceededException` for a second index action.
pub fn online_index_limit(input: &crate::types::UpdateTableInput) -> Result<(), DynamoDbError> {
    let updates = input.vector_index_updates.as_deref().unwrap_or_default();
    if updates.is_empty() || input.provisioned_throughput.is_some() {
        return Ok(());
    }
    // One online index action per call, enforced with the online-index
    // machinery's own error class and wording. Pinned by the ground-truth runs
    // of 2026-08-24 (us-east-1 and eu-west-2): two well-formed Create actions
    // in one UpdateTable answer LimitExceededException with exactly this
    // sentence. A global secondary index Create or Delete beside a vector
    // index Create or Delete answers it too (measured 2026-12-17), so each
    // global secondary index element without an Update counts as one.
    let actions = updates
        .iter()
        .map(|u| usize::from(u.create.is_some()) + usize::from(u.delete.is_some()))
        .sum::<usize>()
        + input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter(|u| u.update.is_none())
            .count();
    if actions > 1 {
        return Err(DynamoDbError::LimitExceededException(
            crate::types::ONLINE_INDEX_LIMIT.to_owned(),
        ));
    }
    Ok(())
}

/// Validates a single index projection against real DynamoDB rules:
/// `INCLUDE` requires a non-empty `NonKeyAttributes`, while `KEYS_ONLY`
/// and `ALL` must not carry `NonKeyAttributes`.
fn check_projection(projection: &crate::types::Projection) -> Result<(), DynamoDbError> {
    let has_attrs = projection
        .non_key_attributes
        .as_ref()
        .is_some_and(|attrs| !attrs.is_empty());
    let message = match projection.projection_type {
        crate::types::ProjectionType::Include if !has_attrs => {
            Some("ProjectionType is INCLUDE, but NonKeyAttributes is not specified")
        }
        crate::types::ProjectionType::KeysOnly if has_attrs => {
            Some("ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified")
        }
        crate::types::ProjectionType::All if has_attrs => {
            Some("ProjectionType is ALL, but NonKeyAttributes is specified")
        }
        _ => None,
    };
    if let Some(message) = message {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {message}"
        )));
    }
    Ok(())
}

/// A repeated index name, then the projection, of each LSI, then of each GSI,
/// then of each vector index (measured 2026-12-25: an LSI's projection fault
/// answers before a GSI's, and a GSI's repeated name before its own null
/// `ProjectionType`). A null or missing `ProjectionType` is the first fault
/// of its projection.
fn validate_index_names_and_projections(
    input: &CreateTableInput,
    null_projections: &[NullProjectionType],
    before: Option<(IndexList, usize)>,
) -> Result<(), DynamoDbError> {
    // The member constraints of the vector indexes come before any null
    // `ProjectionType` (measured 2026-12-28: `Dimensions` 0 beside an LSI or
    // GSI with a null `ProjectionType` answers the dimensions clause).
    if !null_projections.is_empty() {
        vector_members::validate_vector_index_member_constraints(input)?;
    }
    let lsis = input.local_secondary_indexes.iter().flatten();
    let gsis = input.global_secondary_indexes.iter().flatten();
    let vectors = input.vector_indexes.iter().flatten();
    let indexes = lsis
        .map(|lsi| {
            (
                IndexList::Local,
                &lsi.index_name,
                Some(&lsi.projection),
                None,
            )
        })
        .enumerate()
        .chain(
            gsis.map(|gsi| {
                (
                    IndexList::Global,
                    &gsi.index_name,
                    Some(&gsi.projection),
                    None,
                )
            })
            .enumerate(),
        )
        .chain(
            vectors
                .map(|vi| {
                    (
                        IndexList::Vector,
                        &vi.index_name,
                        vi.projection.as_ref(),
                        Some(vi),
                    )
                })
                .enumerate(),
        );
    let mut names = std::collections::HashSet::new();
    for (position, (list, name, projection, vector)) in indexes {
        if before == Some((list, position)) {
            break;
        }
        if !names.insert(name) {
            return Err(duplicate_index_name(name));
        }
        if null_projections.contains(&NullProjectionType { list, position }) {
            // A vector index answers its own dimensions range first
            // (measured 2026-12-28 with `Dimensions` 100000).
            if let Some(vi) = vector {
                validate_one_vector_index(vi, &format!("vectorIndexes.{}.member", position + 1))?;
            }
        }
        null_fault(null_projections, list, position)?;
        if let Some(projection) = projection {
            check_projection(projection)?;
        }
    }
    Ok(())
}

fn duplicate_index_name(name: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: Duplicate index name: {name}"
    ))
}

/// Validate the `StreamSpecification`: a disabled stream must not also specify a
/// `StreamViewType`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when `StreamEnabled` is false
/// but a `StreamViewType` is present, or `StreamEnabled` is true without one
/// (measured 2026-10-24; its order against the other CreateTable checks is not
/// measured, so it sits with the other stream check).
fn validate_stream_specification(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    if let Some(stream) = &input.stream_specification {
        if !stream.stream_enabled && stream.stream_view_type.is_some() {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Table is being created with a stream disabled, UpdateViewType should not be specified".to_owned(),
            ));
        }
        if stream.stream_enabled && stream.stream_view_type.is_none() {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Table is being created with a stream enabled, UpdateViewType is required".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Format `KeySchema` elements in `DynamoDB`'s Java-toString style for error messages.
#[must_use]
pub fn format_key_schema_value(ks: &[KeySchemaElement]) -> String {
    let elements: Vec<String> = ks
        .iter()
        .map(|e| {
            let kt = match e.key_type {
                KeyType::Hash => "HASH",
                KeyType::Range => "RANGE",
            };
            format!(
                "KeySchemaElement(attributeName={}, keyType={})",
                e.attribute_name, kt
            )
        })
        .collect();
    format!("[{}]", elements.join(", "))
}

/// Maximum number of HASH or RANGE elements in a multi-part key schema.
const MAX_MULTIPART_KEY_ELEMENTS: usize = 4;

/// The table key schema's member constraints: present, and at most two
/// elements unless multi-part table keys are allowed.
fn validate_key_schema_size(
    input: &CreateTableInput,
    allow_multipart: bool,
) -> Result<(), DynamoDbError> {
    if input.key_schema.is_empty() {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::KeySchemaTooMany,
            &[],
        )));
    }
    if !allow_multipart && input.key_schema.len() > 2 {
        let ks_repr = format_key_schema_value(&input.key_schema);
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{ks_repr}' at 'keySchema' failed to satisfy constraint: \
             Member must have length less than or equal to 2"
        )));
    }
    Ok(())
}

/// The table key schema's shape, after [`validate_key_schema_size`]: a HASH
/// element first, then a RANGE element when there are two (or the multi-part
/// rules).
fn validate_key_schema(
    input: &CreateTableInput,
    allow_multipart: bool,
) -> Result<(), DynamoDbError> {
    if input
        .key_schema
        .first()
        .is_some_and(|k| k.key_type != KeyType::Hash)
    {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::KeySchemaFirstNotHash,
            &[],
        )));
    }

    if allow_multipart {
        validate_multipart_key_schema(&input.key_schema, "table")?;
    }
    if !allow_multipart
        && input
            .key_schema
            .get(1)
            .is_some_and(|k| k.key_type != KeyType::Range)
    {
        // Standard DynamoDB: 1 HASH + optional 1 RANGE
        return Err(DynamoDbError::ValidationException(
            "Invalid KeySchema: The second KeySchemaElement is not a RANGE key type".to_owned(),
        ));
    }
    Ok(())
}

/// Validate a multi-part key schema: all HASH elements first, then all RANGE elements,
/// up to 4 of each type.
fn validate_multipart_key_schema(
    key_schema: &[KeySchemaElement],
    context: &str,
) -> Result<(), DynamoDbError> {
    let hash_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Hash)
        .count();
    let range_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Range)
        .count();

    if hash_count == 0 {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {context} KeySchema must have at least one HASH key"
        )));
    }
    if hash_count > MAX_MULTIPART_KEY_ELEMENTS {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {context} KeySchema exceeds maximum of {MAX_MULTIPART_KEY_ELEMENTS} HASH key attributes"
        )));
    }
    if range_count > MAX_MULTIPART_KEY_ELEMENTS {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {context} KeySchema exceeds maximum of {MAX_MULTIPART_KEY_ELEMENTS} RANGE key attributes"
        )));
    }

    // HASH elements must come before RANGE elements
    let mut seen_range = false;
    for ks in key_schema {
        match ks.key_type {
            KeyType::Hash => {
                if seen_range {
                    return Err(DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: {context} KeySchema: HASH key attributes must precede RANGE key attributes"
                    )));
                }
            }
            KeyType::Range => {
                seen_range = true;
            }
        }
    }
    Ok(())
}

/// An LSI whose HASH and RANGE elements name one attribute answers ahead of
/// the GSI key schema faults measured on 2026-12-24 (2 of 2 each), so its
/// LSI checks run before [`validate_gsi_key_schemas`]. An empty GSI key
/// schema still answers this rule where the service answers its length
/// constraint (#1109). When no LSI repeats a name, the LSI faults keep their
/// place after the GSIs (#1493).
fn validate_lsi_rule_before_gsis(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    let repeats = input
        .local_secondary_indexes
        .iter()
        .flatten()
        .any(|lsi| validate_hash_and_range_differ(&lsi.key_schema).is_err());
    if refuse_repeated_key_attribute && repeats {
        validate_lsi_key_schemas(input, limits, true, null_projections)?;
    }
    Ok(())
}

/// Validate GSI key schemas: 1–4 HASH elements followed by 0–4 RANGE elements.
/// Multi-part keys are always allowed on GSIs.
fn validate_gsi_key_schemas(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    validate_gsi_key_schema_list(
        input,
        limits,
        input
            .global_secondary_indexes
            .as_deref()
            .unwrap_or_default(),
        refuse_repeated_key_attribute,
        null_projections,
    )
}

/// [`validate_gsi_key_schemas`] for the given indexes of `input`.
fn validate_gsi_key_schema_list(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    gsis: &[crate::types::GsiInput],
    refuse_repeated_key_attribute: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    for (position, gsi) in gsis.iter().enumerate() {
        if refuse_repeated_key_attribute && repeats_a_key_attribute(&gsi.key_schema) {
            validate_gsi_provisioned_throughput(input, usize::MAX)?;
            validate_table_key_definitions(input)?;
            validate_definition_count(&gsi.key_schema, &input.attribute_definitions)?;
            validate_distinct_key_attributes(&gsi.key_schema)?;
        }
        // A HASH and a RANGE on one name answers after the faults of the
        // LSIs, the GSI billing checks, and the key definitions and
        // projection of each earlier GSI (measured 2026-12-24), a null
        // ProjectionType too (measured 2026-12-31).
        if refuse_repeated_key_attribute
            && let Err(refusal) = validate_hash_and_range_differ(&gsi.key_schema)
        {
            validate_local_index_faults(
                input,
                limits,
                refuse_repeated_key_attribute,
                null_projections,
            )?;
            key_definitions::validate_unique_lsi_names(input)?;
            validate_gsi_provisioned_throughput(input, position + 1)?;
            key_definitions::validate_earlier_indexes(
                input,
                IndexList::Global,
                null_projections,
                false,
                gsis[..position]
                    .iter()
                    .map(|g| (&g.key_schema, &g.projection)),
            )?;
            validate_definition_count(&gsi.key_schema, &input.attribute_definitions)?;
            return Err(refusal);
        }
        if gsi.key_schema.is_empty() {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: No defined key schema for index: {}",
                gsi.index_name
            )));
        }
        if gsi.key_schema[0].key_type != KeyType::Hash {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Index KeySchema: The first KeySchemaElement is not a HASH type".to_owned(),
            ));
        }
        validate_multipart_key_schema(&gsi.key_schema, &format!("Index {}", gsi.index_name))?;
    }
    Ok(())
}

/// Validate LSI key schemas: each must have exactly 2 elements, HASH key must match
/// the table's HASH key, second element must be RANGE.
/// LSIs do not support multi-part keys (same as real `DynamoDB`).
fn validate_lsi_key_schemas(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    let Some(lsis) = &input.local_secondary_indexes else {
        return Ok(());
    };
    let table_hash_key = &input.key_schema[0].attribute_name;
    for (position, lsi) in lsis.iter().enumerate() {
        if refuse_repeated_key_attribute && repeats_a_key_attribute(&lsi.key_schema) {
            validate_table_key_definitions(input)?;
            validate_distinct_key_attributes(&lsi.key_schema)?;
        }
        // A HASH and a RANGE on one name answers after the LSI count, a
        // table with no range key, and the key definitions and projection of
        // each earlier LSI (measured 2026-12-24), a null ProjectionType too
        // (measured 2026-12-31).
        if refuse_repeated_key_attribute
            && let Err(refusal) = validate_hash_and_range_differ(&lsi.key_schema)
        {
            validate_table_key_definitions(input)?;
            validate_lsi_count(input, limits)?;
            validate_lsi_requires_range_key(input)?;
            key_definitions::validate_earlier_indexes(
                input,
                IndexList::Local,
                null_projections,
                false,
                lsis[..position]
                    .iter()
                    .map(|l| (&l.key_schema, &l.projection)),
            )?;
            return Err(refusal);
        }
        match lsi.key_schema.as_slice() {
            [hash, range] => {
                if hash.key_type != KeyType::Hash {
                    return Err(DynamoDbError::ValidationException(
                        "One or more parameter values were invalid: Index KeySchema: The first KeySchemaElement is not a HASH type".to_owned(),
                    ));
                }
                if hash.attribute_name != *table_hash_key {
                    return Err(DynamoDbError::ValidationException(
                        "One or more parameter values were invalid: Table KeySchema: The HASH key of a local secondary index must be the same as the HASH key of the table".to_owned(),
                    ));
                }
                if range.key_type != KeyType::Range {
                    return Err(DynamoDbError::ValidationException(
                        "One or more parameter values were invalid: Index KeySchema: The second KeySchemaElement is not a RANGE type".to_owned(),
                    ));
                }
            }
            [] | [_] => {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: No defined key schema for index: {}",
                    lsi.index_name
                )));
            }
            _ => {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Too many KeySchema attributes for index: {}",
                    lsi.index_name
                )));
            }
        }
    }
    Ok(())
}

/// Every key attribute of the table has a definition. The service answers
/// this before the repeated-name rule of a global or local secondary index
/// (measured 2026-12-08); [`validate_attribute_definitions`] repeats it with
/// the other indexes' keys.
fn validate_table_key_definitions(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    validate_keys_defined(&input.key_schema, &input.attribute_definitions)
}

/// Rules 1 and 4 of `key_definitions.rs` on the key schema of one index. A
/// recorded table skips rule 1 (see [`validate_recorded_table`]).
fn validate_index_key_definitions(
    key_schema: &[KeySchemaElement],
    defs: &[AttributeDefinition],
    recorded: bool,
) -> Result<(), DynamoDbError> {
    if !recorded {
        validate_definition_count(key_schema, defs)?;
    }
    validate_keys_defined(key_schema, defs)
}

/// Rule 4 of `key_definitions.rs` on the table's key schema, then rules 1
/// and 4 on each LSI's and then each GSI's key schema
/// (`validate_index_key_definitions`). A recorded table skips rule 1. The
/// service checks the vector index attributes in `validate_vector_indexes`
/// and an unused definition in `unused_definitions` later (measured
/// 2026-12-17).
fn validate_attribute_definitions(
    input: &CreateTableInput,
    recorded: bool,
    limits: &LimitsConfig,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    // Every key attribute must have a definition: the table's key schema, then
    // each LSI's, then each GSI's (measured order, see key_definitions.rs). The
    // table's definition count came first, in
    // `validate_create_table_definition_with`.
    validate_table_key_definitions(input)?;
    let lsis = input.local_secondary_indexes.iter().flatten();
    let gsis = input.global_secondary_indexes.iter().flatten();
    let index_schemas = lsis
        .map(|lsi| (IndexList::Local, &lsi.key_schema))
        .enumerate()
        .chain(
            gsis.map(|gsi| (IndexList::Global, &gsi.key_schema))
                .enumerate(),
        );
    for (position, (list, schema)) in index_schemas {
        let Err(fault) =
            validate_index_key_definitions(schema, &input.attribute_definitions, recorded)
        else {
            continue;
        };
        // The service walks each index in turn, its key definitions, then its
        // name and projection: a null ProjectionType of an earlier index
        // answers before an undefined key of a later one (measured
        // 2026-12-28). The LSI count and range key come first.
        if !null_projections.is_empty() {
            validate_lsi_count(input, limits)?;
            validate_lsi_requires_range_key(input)?;
            validate_index_names_and_projections(input, null_projections, Some((list, position)))?;
        }
        return Err(fault);
    }
    Ok(())
}

/// The answer to an index whose `ProjectionType` the request sent as null or
/// left out.
fn null_fault(
    null_projections: &[NullProjectionType],
    list: IndexList,
    position: usize,
) -> Result<(), DynamoDbError> {
    if null_projections.contains(&NullProjectionType { list, position }) {
        return Err(DynamoDbError::ValidationException(
            UNKNOWN_PROJECTION_TYPE_NULL.to_owned(),
        ));
    }
    Ok(())
}

/// Validate table-level throughput against the effective billing mode. On a
/// PROVISIONED table that has a `ProvisionedThroughput`, also refuse a figure
/// below 1 of any GSI.
///
/// # Errors
///
/// Returns [`DynamoDbError::ValidationException`] when required provisioned
/// throughput is absent or invalid, or when throughput is supplied for an
/// on-demand table.
pub fn validate_provisioned_throughput(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let billing = input.billing_mode.unwrap_or(BillingMode::Provisioned);
    match billing {
        BillingMode::Provisioned => {
            let Some(pt) = &input.provisioned_throughput else {
                return Err(DynamoDbError::ValidationException(
                    "No provisioned throughput specified for the table".to_owned(),
                ));
            };
            // The service names the capacity figures below 1 in one message:
            // the GSIs in position order, then the table (measured 2026-12-02,
            // us-east-1).
            let mut faults = Vec::new();
            for (i, gsi) in input.global_secondary_indexes.iter().flatten().enumerate() {
                if let Some(t) = &gsi.provisioned_throughput {
                    below_minimum_faults(
                        t.read_capacity_units,
                        t.write_capacity_units,
                        &format!(
                            "globalSecondaryIndexes.{}.member.provisionedThroughput",
                            i + 1
                        ),
                        &mut faults,
                    );
                }
            }
            below_minimum_faults(
                pt.read_capacity_units,
                pt.write_capacity_units,
                "provisionedThroughput",
                &mut faults,
            );
            if let Some(e) = below_minimum_error(&faults) {
                return Err(e);
            }
        }
        BillingMode::PayPerRequest => {
            if input.provisioned_throughput.is_some() {
                return Err(DynamoDbError::ValidationException(
                    "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

/// Reject `ProvisionedThroughput` on GSIs when the table uses `PayPerRequest`.
/// Real `DynamoDB` returns: "One or more parameter values were invalid:
/// `ProvisionedThroughput` should not be specified for index: <name> when
/// `BillingMode` is `PAY_PER_REQUEST`"
fn validate_gsi_provisioned_throughput(
    input: &CreateTableInput,
    through: usize,
) -> Result<(), DynamoDbError> {
    let billing = input.billing_mode.unwrap_or(BillingMode::Provisioned);
    if billing != BillingMode::PayPerRequest {
        return Ok(());
    }
    if let Some(gsis) = &input.global_secondary_indexes {
        for gsi in gsis.iter().take(through) {
            if gsi.provisioned_throughput.is_some() {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: \
                     ProvisionedThroughput should not be specified for index: {} \
                     when BillingMode is PAY_PER_REQUEST",
                    gsi.index_name
                )));
            }
        }
    }
    Ok(())
}

/// The count of a table's global secondary indexes, in which the service
/// counts its vector indexes too (measured in us-east-1 on 2026-12-19). A
/// recorded table (`validate_recorded_table`) keeps its vector indexes out of
/// the count, as 1.2.0 counted.
fn validate_gsi_count(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    recorded: bool,
) -> Result<(), DynamoDbError> {
    let vector_indexes = input
        .vector_indexes
        .as_ref()
        .filter(|_| !recorded)
        .map_or(0, Vec::len);
    if input.global_secondary_indexes.as_ref().map_or(0, Vec::len) + vector_indexes
        > limits.max_gsis_per_table
    {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: GlobalSecondaryIndex count exceeds the \
             per-table limit of {}",
            limits.max_gsis_per_table
        )));
    }
    Ok(())
}

fn validate_lsi_count(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if let Some(lsis) = &input.local_secondary_indexes
        && lsis.len() > limits.max_lsis_per_table
    {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: LocalSecondaryIndexes count exceeds limit of {}",
            limits.max_lsis_per_table
        )));
    }
    Ok(())
}

/// Validate a `PutItem` request.
///
/// Checks table name, item size, key presence/types, and `ReturnValues`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
///
/// `item_size_before_key_sizes` is set for a PartiQL `INSERT`, which answers
/// the item size ahead of the key sizes.
pub fn validate_put_item(
    input: &PutItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    item_size_before_key_sizes: bool,
) -> Result<(), DynamoDbError> {
    validate_table_name(&input.table_name, limits)?;

    // REQ-DATA-001: PutItem only supports NONE and ALL_OLD
    if !matches!(
        input.return_values,
        ReturnValues::None | ReturnValues::AllOld
    ) {
        return Err(DynamoDbError::ValidationException(
            "Return values set to invalid value".to_owned(),
        ));
    }

    // The attribute-name size check is not here: the service reports it
    // ahead of the table lookup, so the handler runs it before this.
    validate_item_keys(&input.item, key_schema, attr_defs)?;
    // A PartiQL INSERT answers the item size ahead of the key sizes
    // (measured 2026-12-31: ExecuteStatement and BatchExecuteStatement with a
    // key of 2049 bytes and an item over the limit answer the item size).
    if item_size_before_key_sizes {
        validate_item_size(&input.item, limits.max_item_size_bytes)?;
    }
    validate_key_sizes(&input.item, key_schema, limits)?;

    // A map or list value over the item size limit comes after the key
    // checks and ahead of the item's own size (measured 2026-12-25: a key of
    // 2049 bytes beside an item over the limit answers the key; a value over
    // the limit beside an item over the limit answers the value).
    crate::expression::check_expression_value_item_sizes(
        input.expression_attribute_values.iter().flatten(),
        limits,
    )?;

    validate_item_size(&input.item, limits.max_item_size_bytes)
}

/// Validate a `GetItem` request.
///
/// Checks table name and key presence/types.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_get_item(
    input: &GetItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(&input.table_name, limits)?;
    validate_key_only(&input.key, key_schema, attr_defs)?;
    validate_key_sizes(&input.key, key_schema, limits)?;
    Ok(())
}

/// Validate a `DeleteItem` request.
///
/// Checks table name, key presence/types, and `ReturnValues`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_delete_item(
    input: &DeleteItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(&input.table_name, limits)?;

    // DeleteItem only supports NONE and ALL_OLD
    if !matches!(
        input.return_values,
        ReturnValues::None | ReturnValues::AllOld
    ) {
        return Err(DynamoDbError::ValidationException(
            "Return values set to invalid value".to_owned(),
        ));
    }

    validate_key_only(&input.key, key_schema, attr_defs)?;
    validate_key_sizes(&input.key, key_schema, limits)?;
    Ok(())
}

/// Validate an `UpdateItem` request.
///
/// Checks table name, key presence/types, and `ReturnValues`.
/// `UpdateExpression` parsing is handled separately by the expression engine.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_update_item(
    input: &UpdateItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(&input.table_name, limits)?;
    validate_key_only(&input.key, key_schema, attr_defs)?;
    validate_key_sizes(&input.key, key_schema, limits)?;

    if let Some(updates) = &input.attribute_updates {
        // `number::operations::attribute_updates_nesting` refuses these ahead
        // of the table lookup on the server path, so this cannot fail there.
        validate_attribute_values_nesting_depth(updates.values().filter_map(|u| u.value.as_ref()))?;
        // Legacy AttributeUpdates values carry the bare numeric-value message,
        // matching real DynamoDB (no ExpressionAttributeValues wrapper).
        for update in updates.values() {
            if let Some(v) = &update.value {
                validate_attribute_number(v)?;
            }
        }
    }

    Ok(())
}

/// The request form an attribute name arrived in, which selects the wording
/// of the size refusal (REQ-LIM-004).
///
/// Measured on the service (2026-10-21, us-east-1) with a 65,536-byte name:
///
/// | Request form | Refusal |
/// |---|---|
/// | `PutItem` item, `UpdateItem` value map key or `AttributeUpdates` name | `1 validation error detected: Attribute name is too large, must be less than 65536 bytes` |
/// | `PutItem`, `UpdateItem` or `DeleteItem` `ExpressionAttributeNames` value | the same, followed by ` for key #n` |
/// | `TransactWriteItems` `Put` item, `BatchWriteItem` `PutRequest` item | `Attribute name is too large, must be less than 65536 bytes` |
/// | `TransactWriteItems` `Put`, `Update`, `Delete` or `ConditionCheck` `ExpressionAttributeNames` value | `ExpressionAttributeNames contains invalid value: Attribute name is too large, must be less than 65536 bytes for key #n` |
/// | `TransactWriteItems` `Put` or `Update` map key inside an `ExpressionAttributeValues` value | `ExpressionAttributeValues contains invalid value: Attribute name is too large, must be less than 65536 bytes for key :v` |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttributeNameRequestForm {
    /// A standalone `PutItem`, `UpdateItem` or `DeleteItem` request.
    SingleItem,
    /// A member of a `TransactWriteItems` request.
    TransactionMember,
    /// A `PutRequest` of a `BatchWriteItem` request. It carries no
    /// expression maps.
    BatchRequest,
    /// A `SearchVectors` request: `Attribute name is too large, must be less
    /// than 65536 bytes for key #n`, without the `1 validation error
    /// detected: ` prefix (measured on DynamoDB 2026-11-24). Its callers pass
    /// no `ExpressionAttributeValues`.
    SearchRequest,
}

/// Validate that no attribute name exceeds the maximum allowed size (REQ-LIM-004).
///
/// Top-level names and map keys at every depth are measured in UTF-8 bytes.
/// `form` selects the refusal wording (see [`AttributeNameRequestForm`]).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if any attribute name exceeds the limit.
pub fn validate_attribute_name_sizes(
    item: &Item,
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
) -> Result<(), DynamoDbError> {
    for (name, value) in item {
        check_attribute_name_size(name, limits, form)?;
        check_nested_attribute_name_sizes(value, limits, form)?;
    }
    Ok(())
}

/// Validate the attribute names a request brings in through its expression
/// maps (REQ-LIM-004): `PutItem`, `UpdateItem`, `DeleteItem` and every
/// `TransactWriteItems` member.
///
/// Every `ExpressionAttributeNames` value is checked, used or not, and the
/// refusal names the placeholder (`for key #n`). Every map key inside every
/// `ExpressionAttributeValues` value is checked at every depth; a standalone
/// request refuses it with the prefixed sentence alone, a transaction member
/// names the value placeholder (`for key :v`). Each map is visited in sorted
/// key order so the reported placeholder is deterministic. The order of the
/// two maps follows the request form, as measured on the service
/// (2026-10-21) with a long name in each map: a standalone `UpdateItem`
/// reports the `ExpressionAttributeNames` placeholder, a transacted `Update`
/// reports the `ExpressionAttributeValues` placeholder. Both checks are input
/// validation: callers run them ahead of the condition, the index-key checks
/// and any storage access. `form` selects the wording (see
/// [`AttributeNameRequestForm`]).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for the first name over the limit.
pub fn validate_expression_attribute_name_sizes(
    names: Option<&std::collections::HashMap<String, String>>,
    values: Option<&std::collections::HashMap<String, AttributeValue>>,
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
) -> Result<(), DynamoDbError> {
    if matches!(
        form,
        AttributeNameRequestForm::SingleItem | AttributeNameRequestForm::SearchRequest
    ) {
        check_expression_attribute_names(names, limits, form)?;
        check_expression_attribute_values(values, limits, form)
    } else {
        check_expression_attribute_values(values, limits, form)?;
        check_expression_attribute_names(names, limits, form)
    }
}

/// The `ExpressionAttributeNames` half of
/// [`validate_expression_attribute_name_sizes`].
fn check_expression_attribute_names(
    names: Option<&std::collections::HashMap<String, String>>,
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
) -> Result<(), DynamoDbError> {
    if let Some(names) = names {
        let mut placeholders: Vec<&String> = names.keys().collect();
        placeholders.sort();
        for placeholder in placeholders {
            if names[placeholder].len() > limits.max_attribute_name_bytes {
                return Err(DynamoDbError::ValidationException(
                    expression_attribute_name_too_large(
                        limits,
                        form,
                        "ExpressionAttributeNames",
                        placeholder,
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// The `ExpressionAttributeValues` half of
/// [`validate_expression_attribute_name_sizes`].
fn check_expression_attribute_values(
    values: Option<&std::collections::HashMap<String, AttributeValue>>,
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
) -> Result<(), DynamoDbError> {
    if let Some(values) = values {
        let mut placeholders: Vec<&String> = values.keys().collect();
        placeholders.sort();
        for placeholder in placeholders {
            if form == AttributeNameRequestForm::SingleItem {
                check_nested_attribute_name_sizes(&values[placeholder], limits, form)?;
            } else if nested_attribute_name_too_large(&values[placeholder], limits) {
                return Err(DynamoDbError::ValidationException(
                    expression_attribute_name_too_large(
                        limits,
                        form,
                        "ExpressionAttributeValues",
                        placeholder,
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Validate the attribute names of a legacy `AttributeUpdates` map: each
/// attribute it names and the map keys inside each supplied value, with the
/// standalone `UpdateItem` wording (REQ-LIM-004).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for the first name over the limit.
pub fn validate_attribute_updates_name_sizes(
    updates: &std::collections::HashMap<String, crate::types::AttributeValueUpdate>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let form = AttributeNameRequestForm::SingleItem;
    let mut names: Vec<&String> = updates.keys().collect();
    names.sort();
    for name in names {
        check_attribute_name_size(name, limits, form)?;
        if let Some(value) = &updates[name].value {
            check_nested_attribute_name_sizes(value, limits, form)?;
        }
    }
    Ok(())
}

/// The service's refusal for an attribute name over the limit, worded for
/// the request form. The figure is the first refused size, one more than the
/// configured maximum.
fn attribute_name_too_large(limits: &LimitsConfig, form: AttributeNameRequestForm) -> String {
    let sentence = format!(
        "Attribute name is too large, must be less than {} bytes",
        limits.max_attribute_name_bytes.saturating_add(1)
    );
    match form {
        AttributeNameRequestForm::SingleItem => format!("1 validation error detected: {sentence}"),
        AttributeNameRequestForm::TransactionMember
        | AttributeNameRequestForm::BatchRequest
        | AttributeNameRequestForm::SearchRequest => sentence,
    }
}

/// The refusal for an over-limit name that arrived through an expression
/// map, naming the placeholder. A standalone request uses the prefixed
/// sentence; a transaction member names the map the placeholder belongs to.
fn expression_attribute_name_too_large(
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
    map: &str,
    placeholder: &str,
) -> String {
    let refusal = attribute_name_too_large(limits, form);
    match form {
        AttributeNameRequestForm::SingleItem | AttributeNameRequestForm::SearchRequest => {
            format!("{refusal} for key {placeholder}")
        }
        AttributeNameRequestForm::TransactionMember | AttributeNameRequestForm::BatchRequest => {
            format!("{map} contains invalid value: {refusal} for key {placeholder}")
        }
    }
}

fn check_attribute_name_size(
    name: &str,
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
) -> Result<(), DynamoDbError> {
    if name.len() > limits.max_attribute_name_bytes {
        return Err(DynamoDbError::ValidationException(
            attribute_name_too_large(limits, form),
        ));
    }
    Ok(())
}

fn check_nested_attribute_name_sizes(
    value: &AttributeValue,
    limits: &LimitsConfig,
    form: AttributeNameRequestForm,
) -> Result<(), DynamoDbError> {
    if nested_attribute_name_too_large(value, limits) {
        return Err(DynamoDbError::ValidationException(
            attribute_name_too_large(limits, form),
        ));
    }
    Ok(())
}

/// Whether any map key inside `value`, at any depth, exceeds the limit.
fn nested_attribute_name_too_large(value: &AttributeValue, limits: &LimitsConfig) -> bool {
    match value {
        AttributeValue::M(map) => map.iter().any(|(name, nested)| {
            name.len() > limits.max_attribute_name_bytes
                || nested_attribute_name_too_large(nested, limits)
        }),
        AttributeValue::L(list) => list
            .iter()
            .any(|nested| nested_attribute_name_too_large(nested, limits)),
        _ => false,
    }
}

/// Validate that an item contains all required key attributes with correct types.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if a key attribute is missing or has the wrong type.
pub fn validate_item_keys(
    item: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        let value = item.get(&ks.attribute_name).ok_or_else(|| {
            DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Missing the key {} in the item",
                ks.attribute_name
            ))
        })?;
        validate_key_attribute_type(&ks.attribute_name, value, attr_defs)?;
    }
    Ok(())
}

/// Validate that a key map contains exactly the key attributes and nothing else.
///
/// A key with an attribute missing, an attribute of the wrong type, or an
/// extra attribute is refused with `The provided key element does not match
/// the schema` on every key-shaped API (GetItem, DeleteItem, UpdateItem, the
/// batch and transaction key paths; measured against Amazon DynamoDB
/// 2026-10-14). Only `PutItem`, whose key arrives inside the item, names the
/// attribute (see [`validate_item_keys`]). An empty key value keeps its own
/// message.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if the key has extra/missing attributes or wrong types.
pub fn validate_key_only(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_key_shape(key, key_schema, attr_defs, |ks, value| {
        validate_no_empty_key_value(&ks.attribute_name, value)
    })
}

/// [`validate_key_only`] without the empty-value rule: the count, the missing
/// attribute and the type of every key attribute, and nothing else. The
/// transaction key pass uses it because the service reports an empty key value
/// only after every shape error of the same item, even one on a later key
/// attribute (measured 2026-10-27).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if the key has extra/missing attributes or wrong types.
pub fn validate_key_shape_only(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_key_shape(key, key_schema, attr_defs, |_, _| Ok(()))
}

/// The key checks of a `TransactGetItems` item, in the service's order: those
/// of [`validate_key_only`], with each key attribute's size checked after its
/// empty value and before the next key attribute (measured 2027-01-02). So an
/// empty partition key comes ahead of a sort key of the wrong type or over its
/// size, and a partition key over its size comes ahead of an empty sort key.
/// ExtendDB's `TransactWriteItems` checks the type of every key attribute
/// first (see [`validate_key_shape_only`]). DynamoDB does not (#3239).
///
/// # Errors
///
/// The outer `Err` is an empty key value, which the service answers as a
/// top-level `ValidationException`. The inner `Err` is any other fault of the
/// key, the item's cancellation reason.
pub fn validate_transact_get_key(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    limits: &LimitsConfig,
) -> Result<Result<(), DynamoDbError>, DynamoDbError> {
    let mut empty = false;
    let fault = validate_key_shape(key, key_schema, attr_defs, |ks, value| {
        let not_empty = validate_no_empty_key_value(&ks.attribute_name, value);
        empty = not_empty.is_err();
        not_empty.and_then(|()| check_key_size(ks, value, limits))
    });
    match fault {
        Err(err) if empty => Err(err),
        reason => Ok(reason),
    }
}

/// The attribute count of `key`, then for each key attribute in schema order:
/// its presence, its type, then `after_type`.
fn validate_key_shape(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    mut after_type: impl FnMut(&KeySchemaElement, &AttributeValue) -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    // Must contain exactly the key attributes
    let expected_count = key_schema.len();
    if key.len() != expected_count {
        return Err(key_schema_mismatch());
    }

    for ks in key_schema {
        let value = key
            .get(&ks.attribute_name)
            .ok_or_else(key_schema_mismatch)?;
        validate_key_attribute_type(&ks.attribute_name, value, attr_defs)
            .map_err(remap_key_shape_errors)?;
        after_type(ks, value)?;
    }
    Ok(())
}

/// Key validation for the batch and transaction key paths. Same rules and
/// message as [`validate_key_only`]; kept as a separate name for the callers.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on key count, missing key, or type mismatch.
pub fn validate_batch_key_only(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_key_only(key, key_schema, attr_defs)
}

/// `BatchWriteItem` Put key validation: a missing or mistyped key attribute
/// inside the item is `The provided key element does not match the schema`,
/// where `PutItem` names the attribute (measured 2026-10-14).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on missing key or type mismatch.
pub fn validate_batch_item_keys(
    item: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_item_keys(item, key_schema, attr_defs).map_err(remap_key_shape_errors)
}

fn key_schema_mismatch() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "The provided key element does not match the schema".to_owned(),
    )
}

/// Remap the item-shaped key messages (`Missing the key`, `Type mismatch for
/// key`) to the key-shaped `The provided key element does not match the
/// schema`.
fn remap_key_shape_errors(err: DynamoDbError) -> DynamoDbError {
    match &err {
        DynamoDbError::ValidationException(msg)
            if msg.contains("Type mismatch for key ") || msg.contains("Missing the key ") =>
        {
            key_schema_mismatch()
        }
        _ => err,
    }
}

/// Validate that a key attribute value matches the expected scalar type from `AttributeDefinitions`.
fn validate_key_attribute_type(
    attr_name: &str,
    value: &AttributeValue,
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let expected_type = attr_defs
        .iter()
        .find(|ad| ad.attribute_name == attr_name)
        .map(|ad| ad.attribute_type);

    let Some(expected) = expected_type else {
        return Ok(());
    };

    let matches = matches!(
        (expected, value),
        (ScalarAttributeType::S, AttributeValue::S(_))
            | (ScalarAttributeType::N, AttributeValue::N(_))
            | (ScalarAttributeType::B, AttributeValue::B(_))
    );

    if !matches {
        let type_char = match expected {
            ScalarAttributeType::S => "S",
            ScalarAttributeType::N => "N",
            ScalarAttributeType::B => "B",
        };
        let actual_tag = attribute_value_type_tag(value);
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Type mismatch for key {attr_name} expected: {type_char} actual: {actual_tag}"
        )));
    }

    Ok(())
}

/// Validate that a key attribute value is not empty.
///
/// `DynamoDB` rejects empty-string and empty-binary values in key positions,
/// returning a `ValidationException` with a type-specific error message.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if `value` is an empty string
/// (`S("")`) or empty binary (`B(<empty>)`).
pub fn validate_no_empty_key_value(
    attr_name: &str,
    value: &AttributeValue,
) -> Result<(), DynamoDbError> {
    let kind = match value {
        AttributeValue::S(s) if s.is_empty() => Some("string"),
        AttributeValue::B(b) if b.is_empty() => Some("binary"),
        _ => None,
    };
    if let Some(kind) = kind {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values are not valid. \
             The AttributeValue for a key attribute cannot contain an empty {kind} value. \
             Key: {attr_name}"
        )));
    }
    Ok(())
}

/// A secondary index's name and key schema, for index-key validation.
///
/// Decouples [`validate_index_keys`] from the storage layer's index metadata
/// type: callers build these refs from whatever index representation they hold.
pub struct IndexKeyRef<'a> {
    pub index_name: &'a str,
    pub key_schema: &'a [KeySchemaElement],
}

/// The secondary indexes `key_info` carries, global ones first.
#[must_use]
pub fn index_key_refs(key_info: &TableKeyInfo) -> Vec<IndexKeyRef<'_>> {
    key_info
        .global_secondary_indexes
        .iter()
        .chain(&key_info.local_secondary_indexes)
        .map(|idx| IndexKeyRef {
            index_name: &idx.index_name,
            key_schema: &idx.key_schema,
        })
        .collect()
}

/// The `DynamoDB` type tag for an `AttributeValue`, used in `Actual: <tag>`
/// error text (e.g. `N`, `L`, `BOOL`).
fn attribute_value_type_tag(v: &AttributeValue) -> &'static str {
    match v {
        AttributeValue::S(_) => "S",
        AttributeValue::N(_) => "N",
        AttributeValue::B(_) => "B",
        AttributeValue::SS(_) => "SS",
        AttributeValue::NS(_) => "NS",
        AttributeValue::BS(_) => "BS",
        AttributeValue::Bool(_) => "BOOL",
        AttributeValue::Null => "NULL",
        AttributeValue::L(_) => "L",
        AttributeValue::M(_) => "M",
    }
}

/// The scalar type tag (`S`, `N`, or `B`) for a declared attribute type.
fn scalar_type_tag(t: ScalarAttributeType) -> &'static str {
    match t {
        ScalarAttributeType::S => "S",
        ScalarAttributeType::N => "N",
        ScalarAttributeType::B => "B",
    }
}

/// Context for a secondary-index empty-key error, selecting the message form.
#[derive(Debug, Clone, Copy)]
pub enum SecondaryIndexEmptyContext {
    /// The value came directly from a written item (PutItem / Put transaction).
    Item,
    /// The value was produced by an UpdateExpression (Update transaction).
    UpdateExpression,
}

/// Validate that secondary-index key attributes present in `item` match their
/// declared scalar type.
///
/// Indexes are checked in name order, so when an attribute keys more than one
/// index the alphabetically-first index name is the one reported (matching
/// observed `DynamoDB` behaviour).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on the first index key attribute
/// whose value type does not match its declared scalar type.
pub fn validate_index_key_types(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    for idx in ordered_indexes(indexes) {
        for ks in idx.key_schema {
            let Some(value) = item.get(&ks.attribute_name) else {
                continue;
            };
            let Some(expected) = attr_defs
                .iter()
                .find(|ad| ad.attribute_name == ks.attribute_name)
                .map(|ad| ad.attribute_type)
            else {
                continue;
            };
            let matches = matches!(
                (expected, value),
                (ScalarAttributeType::S, AttributeValue::S(_))
                    | (ScalarAttributeType::N, AttributeValue::N(_))
                    | (ScalarAttributeType::B, AttributeValue::B(_))
            );
            if !matches {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Type mismatch for Index Key {} Expected: {} Actual: {} IndexName: {}",
                    ks.attribute_name,
                    scalar_type_tag(expected),
                    attribute_value_type_tag(value),
                    idx.index_name
                )));
            }
        }
    }
    Ok(())
}

/// Validate that secondary-index key attributes present in the item an
/// UpdateExpression produced match their declared scalar type, reporting with
/// the wording `DynamoDB` uses for a value written from an attribute reference
/// or from `if_not_exists`.
///
/// The service checks an operand whose type the statement fixes (a
/// placeholder, `list_append`, arithmetic) before the condition with the
/// per-index `Type mismatch for Index Key` wording (see
/// [`validate_index_key_literal_operands`]). A value that comes from an
/// attribute reference or the fallback of `if_not_exists` is only known once
/// the statement has been applied, and is then reported with this message,
/// which names neither the attribute nor the index.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on the first wrong-typed
/// index key attribute, indexes in name order.
pub fn validate_index_key_types_after_update(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_index_key_types(item, indexes, attr_defs).map_err(|_| {
        DynamoDbError::ValidationException(
            "The update expression attempted to update the secondary index key to unsupported type"
                .to_owned(),
        )
    })
}

/// Validate that no secondary-index key attribute in `item` is an empty string
/// or empty binary value.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` naming the alphabetically-first
/// index for the first empty index key attribute found. The message form is
/// selected by `ctx`.
pub fn validate_index_key_not_empty(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
    ctx: SecondaryIndexEmptyContext,
) -> Result<(), DynamoDbError> {
    for idx in ordered_indexes(indexes) {
        for ks in idx.key_schema {
            let Some(value) = item.get(&ks.attribute_name) else {
                continue;
            };
            // The message names the offending value's kind: "string" for S,
            // "binary" for B, in both message forms (measured; the binary
            // wording was previously hardcoded to "string").
            let kind = match value {
                AttributeValue::S(s) if s.is_empty() => "string",
                AttributeValue::B(b) if b.is_empty() => "binary",
                _ => continue,
            };
            {
                let msg = match ctx {
                    SecondaryIndexEmptyContext::Item => format!(
                        "One or more parameter values are not valid. A value specified for a secondary index key is not supported. \
                         The AttributeValue for a key attribute cannot contain an empty {kind} value. IndexName: {}, IndexKey: {}",
                        idx.index_name, ks.attribute_name
                    ),
                    SecondaryIndexEmptyContext::UpdateExpression => format!(
                        "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. \
                         The AttributeValue for a key attribute cannot contain an empty {kind} value."
                    ),
                };
                return Err(DynamoDbError::ValidationException(msg));
            }
        }
    }
    Ok(())
}

/// Validate secondary-index key attributes for a written item: scalar type match
/// first, then non-empty. Convenience wrapper over [`validate_index_key_types`]
/// and [`validate_index_key_not_empty`] for the PutItem / BatchWriteItem paths,
/// where both faults are reported as a top-level `ValidationException`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on the first offending index key.
pub fn validate_index_keys(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_index_key_types(item, indexes, attr_defs)?;
    validate_index_key_not_empty(item, indexes, SecondaryIndexEmptyContext::Item)
}

/// Indexes sorted by name, so the alphabetically-first index that uses a
/// violating attribute is the one reported.
fn ordered_indexes<'b, 'a>(indexes: &'b [IndexKeyRef<'a>]) -> Vec<&'b IndexKeyRef<'a>> {
    let mut ordered: Vec<&IndexKeyRef<'_>> = indexes.iter().collect();
    ordered.sort_by(|a, b| a.index_name.cmp(b.index_name));
    ordered
}

/// The type an update operand produces that is known from the statement
/// alone, `None` when only the item can tell (an attribute path, or
/// `if_not_exists`, whose result is the stored value when the path exists).
///
/// A placeholder has its value's type. `list_append` always yields a list
/// and arithmetic always a number, whatever their operands read, and the
/// service checks both on the statement like a placeholder (measured
/// 2026-10-31: `SET sidx = list_append(l, :l)` and `SET sidx = n + :one` on a
/// string key are type faults ahead of the condition).
fn literal_operand_type(
    expr: &crate::expression::Expr,
    maps: &crate::expression::ExpressionMaps,
) -> Option<&'static str> {
    use crate::expression::Expr;
    match expr {
        Expr::Placeholder(name) => maps.values.get(name).map(attribute_value_type_tag),
        Expr::Function { name, .. } if name.eq_ignore_ascii_case("list_append") => Some("L"),
        Expr::Arithmetic { .. } => Some("N"),
        _ => None,
    }
}

/// Validate, before a condition is evaluated or a statement applied, that every
/// `SET`, `ADD` or `DELETE` action whose target is a secondary-index key
/// attribute and whose operand's type the statement fixes (a placeholder,
/// `list_append`, arithmetic) carries a value of the key's declared type.
///
/// `DynamoDB` runs this check on the statement text ahead of the condition and
/// ahead of applying the statement, so it is reported even when the condition
/// would fail or another action in the statement could not be applied. A value
/// written from an attribute reference or from `if_not_exists` is not checked
/// here; the storage layer checks the written item afterwards and reports it
/// with the computed-value wording.
///
/// `ADD` of a number onto a number key keeps the key's type and passes. `ADD`
/// or `DELETE` of a set onto any index key, and `ADD` of a number onto a
/// string or binary key, are type mismatches, because the result cannot be a
/// scalar of the declared type. The indexes are walked in byte order of their
/// names and each index's key attributes in key schema order, whatever the
/// order of the actions.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the index-key type
/// mismatch wording naming the attribute, the expected and actual types and
/// the first index in that walk that keys the attribute.
pub fn validate_index_key_literal_operands(
    actions: &[crate::expression::UpdateAction],
    indexes: &[IndexKeyRef<'_>],
    attr_defs: &[AttributeDefinition],
    maps: &crate::expression::ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let dialect = if maps.finished_item_sizing {
        IndexKeyDialect::ExecuteStatement
    } else {
        IndexKeyDialect::UpdateExpression
    };
    validate_index_key_literal_operands_as(actions, indexes, attr_defs, maps, dialect)
}

/// The API a statement came in by, which decides the `Actual` text of an
/// arithmetic value and the order in which the faults of several index keys
/// are reported (measured 2026-12-18; the order of the names inside the
/// braces varies on the service, so tests compare them as a set).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexKeyDialect {
    /// `UpdateItem` and `TransactWriteItems`: `{N,HD,DOUBLE,FLOAT}`. The
    /// indexes are walked in name order, each one's key attributes in key
    /// schema order, whatever the order of the actions.
    UpdateExpression,
    /// `ExecuteStatement`: five names, no `DECIMAL`. The service names five or
    /// six by table, whichever way a GSI was made; ExtendDB names five.
    ExecuteStatement,
    /// `ExecuteTransaction` and `BatchExecuteStatement`: six names.
    PartiqlWrite,
}

impl IndexKeyDialect {
    fn arithmetic_types(self) -> &'static str {
        match self {
            Self::UpdateExpression => "{N,HD,DOUBLE,FLOAT}",
            Self::ExecuteStatement => "{HD, N, FLOAT, DOUBLE, INT}",
            Self::PartiqlWrite => PARTIQL_WRITE_ARITHMETIC_TYPES,
        }
    }
}

/// The `Actual` text of an arithmetic value in `ExecuteTransaction` and
/// `BatchExecuteStatement`.
pub const PARTIQL_WRITE_ARITHMETIC_TYPES: &str = "{HD, DECIMAL, N, FLOAT, DOUBLE, INT}";

/// [`validate_index_key_literal_operands`] for the dialect of the caller. A
/// `PartiQL` statement walks its assignments in the order written, and for
/// each one the indexes in name order, as `UpdateItem` did before. The order
/// in which the service walks the indexes of a `PartiQL` statement is a
/// function of the index names that is not their order (measured 2026-12-18),
/// and is not copied.
///
/// # Errors
///
/// As [`validate_index_key_literal_operands`].
pub fn validate_index_key_literal_operands_as(
    actions: &[crate::expression::UpdateAction],
    indexes: &[IndexKeyRef<'_>],
    attr_defs: &[AttributeDefinition],
    maps: &crate::expression::ExpressionMaps,
    dialect: IndexKeyDialect,
) -> Result<(), DynamoDbError> {
    use crate::expression::{Expr, PathElement, UpdateAction};
    if indexes.is_empty() {
        return Ok(());
    }
    let mut assigned = Vec::new();
    for action in actions {
        let (path, operand, is_set) = match action {
            UpdateAction::Set { path, value } => (path, value, true),
            UpdateAction::Add { path, value } | UpdateAction::Delete { path, value } => {
                (path, value, false)
            }
            UpdateAction::Remove { .. } => continue,
        };
        // Only a top-level attribute can be an index key.
        if path.len() != 1 {
            continue;
        }
        let Some(PathElement::Attribute(raw)) = path.first() else {
            continue;
        };
        let attr: &str = match raw.strip_prefix('#') {
            Some(alias) => maps.resolve_name(alias)?,
            None => raw.as_str(),
        };
        let Some(actual) = literal_operand_type(operand, maps) else {
            continue;
        };
        let arithmetic = is_set && matches!(operand, Expr::Arithmetic { .. });
        assigned.push((attr, actual, is_set, arithmetic));
    }
    let ordered = ordered_indexes(indexes);
    let fault_of = |idx: &IndexKeyRef<'_>, ks: &KeySchemaElement, assigned_one: usize| {
        let (attr, actual, is_set, arithmetic) = assigned[assigned_one];
        if ks.attribute_name != attr {
            return None;
        }
        let expected = attr_defs
            .iter()
            .find(|ad| ad.attribute_name == attr)
            .map(|ad| ad.attribute_type)?;
        // SET must supply the declared type. ADD of a number onto a number
        // key keeps the type and passes here (a string operand to ADD is an
        // expression-level error the parser reports); ADD or DELETE of a
        // set, or ADD of a number onto a string or binary key, cannot leave
        // a scalar of the declared type.
        let ok = if is_set {
            scalar_type_tag(expected) == actual
        } else {
            match actual {
                "N" => expected == ScalarAttributeType::N,
                "SS" | "NS" | "BS" => false,
                // Any other operand type is an expression-level operand
                // error the evaluator reports.
                _ => true,
            }
        };
        let actual = if arithmetic {
            dialect.arithmetic_types()
        } else {
            actual
        };
        (!ok).then(|| {
            DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Type mismatch for Index Key {} Expected: {} Actual: {} IndexName: {}",
                attr,
                scalar_type_tag(expected),
                actual,
                idx.index_name
            ))
        })
    };
    if dialect == IndexKeyDialect::UpdateExpression {
        // The first fault by index, then by key schema order within the
        // index, whatever the order of the actions and the kind of operand
        // (measured 2026-12-18).
        for idx in &ordered {
            for ks in idx.key_schema {
                for n in 0..assigned.len() {
                    if let Some(err) = fault_of(idx, ks, n) {
                        return Err(err);
                    }
                }
            }
        }
    } else {
        for n in 0..assigned.len() {
            for idx in &ordered {
                for ks in idx.key_schema {
                    if let Some(err) = fault_of(idx, ks, n) {
                        return Err(err);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Validate the `Select` value against `ProjectionExpression` / `AttributesToGet`
/// presence and `IndexName`. Shared by Query and Scan so both reject the same
/// invalid combinations with the same messages.
///
/// Rules (matching real DynamoDB, in this order):
/// 1. A `ProjectionExpression` with `ALL_ATTRIBUTES`, `ALL_PROJECTED_ATTRIBUTES`,
///    or `COUNT` is rejected (reported before the `IndexName` requirement).
/// 2. `SPECIFIC_ATTRIBUTES` requires a `ProjectionExpression` (or legacy
///    `AttributesToGet`).
/// 3. `ALL_PROJECTED_ATTRIBUTES` requires an `IndexName`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for any of the above.
pub fn validate_select_projection(
    select: Option<Select>,
    has_projection: bool,
    has_attributes_to_get: bool,
    has_index_name: bool,
) -> Result<(), DynamoDbError> {
    if has_projection {
        let incompatible = match select {
            Some(Select::AllAttributes) => Some("ALL_ATTRIBUTES"),
            Some(Select::AllProjectedAttributes) => Some("ALL_PROJECTED_ATTRIBUTES"),
            Some(Select::Count) => Some("only the Count"),
            _ => None,
        };
        if let Some(what) = incompatible {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get {what}"
            )));
        }
    }
    if matches!(select, Some(Select::SpecificAttributes))
        && !has_projection
        && !has_attributes_to_get
    {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression \
             when choosing to get SPECIFIC_ATTRIBUTES"
                .to_owned(),
        ));
    }
    if matches!(select, Some(Select::AllProjectedAttributes)) && !has_index_name {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName".to_owned(),
        ));
    }
    Ok(())
}

/// Reject requests that mix legacy (non-expression) and expression parameters.
///
/// Each slice lists the API's parameters as `(name, present)` pairs in the
/// canonical order Amazon DynamoDB reports them. If at least one parameter is
/// present on each side, the error message lists every present parameter.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when both sides are non-empty.
pub fn validate_no_expression_param_mixing(
    non_expression: &[(&str, bool)],
    expression: &[(&str, bool)],
) -> Result<(), DynamoDbError> {
    // Happy path allocates nothing; the name lists are built only on error.
    let any_present = |params: &[(&str, bool)]| params.iter().any(|(_, p)| *p);
    if !any_present(non_expression) || !any_present(expression) {
        return Ok(());
    }
    fn present_names(params: &[(&str, bool)]) -> String {
        params
            .iter()
            .filter(|(_, p)| *p)
            .map(|(n, _)| *n)
            .collect::<Vec<_>>()
            .join(", ")
    }
    Err(DynamoDbError::ValidationException(format!(
        "Can not use both expression and non-expression parameters in the same request: \
         Non-expression parameters: {{{}}} Expression parameters: {{{}}}",
        present_names(non_expression),
        present_names(expression)
    )))
}

/// Validate `ConditionalOperator` accompanies a legacy Filter/Expected with
/// two or more conditions, matching Amazon DynamoDB.
///
/// `condition_count` is the number of entries in the request's legacy
/// `ScanFilter`/`QueryFilter`/`Expected` map (0 when absent or empty).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when `ConditionalOperator` is
/// present with fewer than two legacy conditions.
pub fn validate_conditional_operator_usage(
    conditional_operator_present: bool,
    condition_count: usize,
) -> Result<(), DynamoDbError> {
    if !conditional_operator_present {
        return Ok(());
    }
    match condition_count {
        0 => Err(DynamoDbError::ValidationException(
            "ConditionalOperator cannot be used without Filter or Expected".to_owned(),
        )),
        1 => Err(DynamoDbError::ValidationException(
            "ConditionalOperator can only be used when Filter or Expected has two or more elements"
                .to_owned(),
        )),
        _ => Ok(()),
    }
}

/// Reject `Select=ALL_ATTRIBUTES` against a global secondary index whose
/// projection type is not `ALL` (such an index cannot serve every attribute).
/// Shared by Query and Scan so both reject with the identical message; a no-op
/// unless a GSI is targeted with `Select=ALL_ATTRIBUTES`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when the combination is invalid.
pub fn validate_all_attributes_index_support(
    select: Option<Select>,
    is_gsi: bool,
    projection_is_all: bool,
    index_name: &str,
) -> Result<(), DynamoDbError> {
    if matches!(select, Some(Select::AllAttributes)) && is_gsi && !projection_is_all {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not \
             supported for global secondary index {index_name} because its projection type is not ALL"
        )));
    }
    Ok(())
}

/// Validate partition key and sort key sizes against limits.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if a key value exceeds its size limit.
pub fn validate_key_sizes(
    item: &Item,
    key_schema: &[KeySchemaElement],
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        if let Some(value) = item.get(&ks.attribute_name) {
            validate_no_empty_key_value(&ks.attribute_name, value)?;
            check_key_size(ks, value, limits)?;
        }
    }
    Ok(())
}

/// Validate only the byte-size limit of primary-key values (no empty-value
/// check).
///
/// Used by the transaction path, which surfaces an oversized key as a per-item
/// `TransactionCanceledException` / `ValidationError` cancellation reason, while
/// an empty key value remains a top-level `ValidationException` — matching real
/// `DynamoDB`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if a key value exceeds its size limit.
pub fn validate_key_size_limits(
    item: &Item,
    key_schema: &[KeySchemaElement],
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        if let Some(value) = item.get(&ks.attribute_name) {
            check_key_size(ks, value, limits)?;
        }
    }
    Ok(())
}

/// Validate only that primary-key values are non-empty (no size check).
///
/// The transaction path uses this to keep the empty-key rejection as a
/// top-level `ValidationException` (real `DynamoDB` behavior) while the size
/// limit is enforced separately as a per-item cancellation reason.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if a key value is empty.
pub fn validate_key_not_empty(
    item: &Item,
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        if let Some(value) = item.get(&ks.attribute_name) {
            validate_no_empty_key_value(&ks.attribute_name, value)?;
        }
    }
    Ok(())
}

/// Check a single primary-key value against its size limit. Hash and range use
/// different wording, matching Amazon `DynamoDB` (the hash variant has no space
/// before the size).
fn check_key_size(
    ks: &KeySchemaElement,
    value: &AttributeValue,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let size = key_size::key_value_byte_size(value);
    let max_size = match ks.key_type {
        KeyType::Hash => limits.max_partition_key_size_bytes,
        KeyType::Range => limits.max_sort_key_size_bytes,
    };
    if size > max_size {
        return Err(match ks.key_type {
            KeyType::Hash => key_size::hash_key_too_large(max_size),
            KeyType::Range => key_size::range_keys_too_large(max_size),
        });
    }
    Ok(())
}

/// Validate that an item does not exceed the maximum allowed size.
///
/// Called by the storage layer after applying update expressions to ensure
/// the resulting item is within the 400 KB limit.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if the item exceeds the limit.
pub fn validate_item_size(item: &Item, max_bytes: usize) -> Result<(), DynamoDbError> {
    let size = item_size_bytes(item);
    if size > max_bytes {
        return Err(DynamoDbError::ValidationException(
            "Item size has exceeded the maximum allowed size".to_owned(),
        ));
    }
    Ok(())
}

/// The wording the service uses when an update, standalone or transacted, would
/// exceed the item size limit.
pub const ITEM_SIZE_TO_UPDATE_EXCEEDED: &str =
    "Item size to update has exceeded the maximum allowed size";

/// Size a standalone `UpdateItem` the way the service does: the finished item,
/// with the key and the attributes the update leaves alone, and the statement
/// figure of `update_statement_size`, each against `max_bytes`. The legacy
/// `AttributeUpdates` form, which the engine desugars into `SET`, `ADD`,
/// `REMOVE` and `DELETE` clauses, answers to the same two limits.
///
/// `finished` is the whole finished item; `actions` are the statement's clauses
/// with `#name` placeholders still in place, resolved here through `maps`.
///
/// An update translated from a PartiQL `UPDATE` (`maps.finished_item_sizing`)
/// is sized by the finished item alone, as
/// [`validate_transact_update_item_size`] sizes a transacted Update: at a
/// three-byte key, `UPDATE ... SET p = ?` writes a finished item of exactly
/// 409,600 bytes, two `SET` clauses or an `if_not_exists` add nothing, and one
/// byte more is refused with the update wording, in `ExecuteStatement` and
/// `BatchExecuteStatement` alike (measured us-east-1, 2026-11-04).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the update wording when
/// either the statement figure or the finished item exceeds `max_bytes`.
pub fn validate_update_item_size(
    finished: &Item,
    actions: &[crate::expression::UpdateAction],
    maps: &crate::expression::ExpressionMaps,
    max_bytes: usize,
) -> Result<(), DynamoDbError> {
    if maps.finished_item_sizing {
        return validate_transact_update_item_size(finished, max_bytes);
    }
    if update_statement_size(actions, maps)? > max_bytes || item_size_bytes(finished) > max_bytes {
        return Err(DynamoDbError::ValidationException(
            ITEM_SIZE_TO_UPDATE_EXCEEDED.to_owned(),
        ));
    }
    Ok(())
}

/// Size a transacted `Update` by its statement alone, before the transaction
/// opens: the figure of [`update_statement_size`] against `max_bytes`, with the
/// update wording. The service refuses the whole call with this top-level
/// error, ahead of every condition (measured 2026-12-23). An update translated
/// from a PartiQL `UPDATE` (`maps.finished_item_sizing`) has no statement
/// figure and passes.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the update wording when the
/// statement figure exceeds `max_bytes`.
pub fn validate_update_statement_size(
    actions: &[crate::expression::UpdateAction],
    maps: &crate::expression::ExpressionMaps,
    max_bytes: usize,
) -> Result<(), DynamoDbError> {
    if !maps.finished_item_sizing && update_statement_size(actions, maps)? > max_bytes {
        return Err(DynamoDbError::ValidationException(
            ITEM_SIZE_TO_UPDATE_EXCEEDED.to_owned(),
        ));
    }
    Ok(())
}

/// The bytes of the value placeholders in the operand of a `SET` or `ADD`
/// clause, each at its item size, once for each use. A document path operand
/// and the value read through it count nothing, and a function or an
/// arithmetic operator adds nothing of its own.
fn update_operand_size(
    expr: &crate::expression::Expr,
    maps: &crate::expression::ExpressionMaps,
) -> usize {
    use crate::expression::Expr;
    match expr {
        Expr::Placeholder(name) => maps
            .values
            .get(name)
            .map_or(0, crate::types::attribute_value_size),
        Expr::Function { args, .. } => args.iter().map(|arg| update_operand_size(arg, maps)).sum(),
        Expr::Arithmetic { left, right, .. } => {
            update_operand_size(left, maps) + update_operand_size(right, maps)
        }
        _ => 0,
    }
}

/// The statement figure of a standalone `UpdateItem`: for each `SET` or `ADD`
/// clause, each distinct attribute name in its target path, with an alias
/// counted as the name it stands for and a list index counted as nothing, plus
/// the [`update_operand_size`] of its operand. A name repeated in one path
/// counts once, and again in each other clause. A `REMOVE` or `DELETE` clause
/// counts nothing, and so do the key and the placeholder names.
fn update_statement_size(
    actions: &[crate::expression::UpdateAction],
    maps: &crate::expression::ExpressionMaps,
) -> Result<usize, DynamoDbError> {
    use crate::expression::{PathElement, UpdateAction, resolve_element_name};
    let mut bytes = 0;
    for action in actions {
        if let UpdateAction::Set { path, value } | UpdateAction::Add { path, value } = action {
            let mut names = std::collections::HashSet::new();
            for element in path {
                if let PathElement::Attribute(_) = element {
                    names.insert(resolve_element_name(element, maps)?);
                }
            }
            bytes += names.iter().map(|name| name.len()).sum::<usize>();
            bytes += update_operand_size(value, maps);
        }
    }
    Ok(bytes)
}

/// Size a transacted `Update` by its finished item against the limit, with the
/// update wording. Measured against the service (us-east-1, 2026-10-19): a
/// transacted Update accepts a finished item of exactly the limit and cancels
/// one byte over with this wording. The service also holds a transacted Update
/// to the statement figure of [`update_statement_size`], which the engine
/// checks before the transaction opens with [`validate_update_statement_size`].
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the update wording when the
/// finished item exceeds `max_bytes`.
pub fn validate_transact_update_item_size(
    finished: &Item,
    max_bytes: usize,
) -> Result<(), DynamoDbError> {
    if item_size_bytes(finished) > max_bytes {
        return Err(DynamoDbError::ValidationException(
            ITEM_SIZE_TO_UPDATE_EXCEEDED.to_owned(),
        ));
    }
    Ok(())
}

fn validate_lsi_requires_range_key(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let has_lsi = input
        .local_secondary_indexes
        .as_ref()
        .is_some_and(|v| !v.is_empty());
    if !has_lsi {
        return Ok(());
    }
    let has_range = input.key_schema.len() >= 2 && input.key_schema[1].key_type == KeyType::Range;
    if !has_range {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex".to_owned(),
        ));
    }
    Ok(())
}

fn validate_attribute_number(value: &AttributeValue) -> Result<(), DynamoDbError> {
    match value {
        AttributeValue::N(n) => {
            number::validate_and_normalize_number(n)?;
        }
        AttributeValue::NS(set) => {
            for n in set {
                number::validate_and_normalize_number(n)?;
            }
        }
        AttributeValue::L(list) => {
            for v in list {
                validate_attribute_number(v)?;
            }
        }
        AttributeValue::M(map) => {
            for v in map.values() {
                validate_attribute_number(v)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Maximum total nesting levels (M/L wrappers plus the leaf) `DynamoDB` allows.
pub(crate) const MAX_ITEM_NESTING_DEPTH: usize = 32;

/// Validate that no attribute value in `item` nests beyond `MAX_ITEM_NESTING_DEPTH`.
pub fn validate_item_nesting_depth(item: &Item) -> Result<(), DynamoDbError> {
    for value in item.values() {
        check_attribute_value_depth(value, 0)?;
    }
    Ok(())
}

/// Validate nesting depth on attribute values introduced outside of an `Item`
/// (`ExpressionAttributeValues`, `AttributeUpdates`, `Expected`).
pub fn validate_attribute_values_nesting_depth<'a, I>(values: I) -> Result<(), DynamoDbError>
where
    I: IntoIterator<Item = &'a AttributeValue>,
{
    for v in values {
        check_attribute_value_depth(v, 0)?;
    }
    Ok(())
}

/// Validate the nesting of one `ExpressionAttributeValues` value of a
/// transaction item. The service accepts a value with as many wrappers as an
/// item may hold plus one, and refuses one more (measured 2026-10-27: a
/// `ConditionCheck` value 32 `M` wrappers deep is accepted, 33 is refused,
/// while a `Put` item attribute 32 deep is refused). A value that is stored
/// then meets the item limit, which is checked separately.
pub fn validate_expression_value_nesting_depth(
    value: &AttributeValue,
) -> Result<(), DynamoDbError> {
    match value {
        AttributeValue::M(map) => map
            .values()
            .try_for_each(|v| check_attribute_value_depth(v, 0)),
        AttributeValue::L(list) => list
            .iter()
            .try_for_each(|v| check_attribute_value_depth(v, 0)),
        _ => Ok(()),
    }
}

fn check_attribute_value_depth(
    value: &AttributeValue,
    current_depth: usize,
) -> Result<(), DynamoDbError> {
    match value {
        AttributeValue::M(map) => {
            let next = current_depth + 1;
            if next >= MAX_ITEM_NESTING_DEPTH {
                return Err(nesting_depth_error());
            }
            for v in map.values() {
                check_attribute_value_depth(v, next)?;
            }
        }
        AttributeValue::L(list) => {
            let next = current_depth + 1;
            if next >= MAX_ITEM_NESTING_DEPTH {
                return Err(nesting_depth_error());
            }
            for v in list {
                check_attribute_value_depth(v, next)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn nesting_depth_error() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit".to_owned(),
    )
}

fn validate_unique_index_names(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let mut names = std::collections::HashSet::new();
    if let Some(gsis) = &input.global_secondary_indexes {
        for gsi in gsis {
            if !names.insert(&gsi.index_name) {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Duplicate index name: {}",
                    gsi.index_name
                )));
            }
        }
    }
    if let Some(lsis) = &input.local_secondary_indexes {
        for lsi in lsis {
            if !names.insert(&lsi.index_name) {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Duplicate index name: {}",
                    lsi.index_name
                )));
            }
        }
    }
    if let Some(vis) = &input.vector_indexes {
        for vi in vis {
            if !names.insert(&vi.index_name) {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Duplicate index name: {}",
                    vi.index_name
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    /// A create arriving by UpdateTable gets the same rules as one arriving by
    /// CreateTable, including the field name in the message path.
    #[test]
    fn update_table_creates_get_the_same_rules_as_create_table() {
        use crate::types::{DeleteVectorIndexAction, VectorIndexUpdate};
        let spec = |projection| VectorIndexSpecification {
            index_name: "vidx".to_owned(),
            dimensions: 4,
            distance_function: DistanceFunction::Cosine,
            vector_attribute: VectorAttribute {
                attribute_name: "emb".to_owned(),
            },
            search_schema: None,
            projection,
        };
        let all = || {
            Some(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            })
        };

        // None and empty are not changes, so an ordinary UpdateTable is unaffected.
        assert!(validate_vector_index_updates(None, &[]).is_ok());
        assert!(validate_vector_index_updates(Some(&Vec::new()), &[]).is_ok());

        // Missing projection is caught here too, under this request's field name.
        let updates = vec![crate::types::VectorIndexUpdate {
            create: Some(spec(None)),
            delete: None,
        }];
        let err = validate_vector_index_updates(Some(&updates), &[])
            .expect_err("a malformed create must be rejected on this path as well");
        match err {
            DynamoDbError::ValidationException(m) => assert!(
                m.contains("vectorIndexUpdates.1.member.create.projection"),
                "should name this request's field and element: {m}"
            ),
            other => panic!("expected ValidationException, got {other:?}"),
        }

        // Dimensions bound applies here too.
        let updates = vec![crate::types::VectorIndexUpdate {
            create: Some(VectorIndexSpecification {
                dimensions: 4097,
                ..spec(all())
            }),
            delete: None,
        }];
        assert!(validate_vector_index_updates(Some(&updates), &[]).is_err());

        // A well-formed single create passes, and a single delete passes; two
        // actions in one request are refused by the one-online-action rule
        // with the online-index machinery's own error class (pinned by the
        // ground-truth runs of 2026-08-24).
        let updates = vec![VectorIndexUpdate {
            create: Some(spec(all())),
            delete: None,
        }];
        assert!(validate_vector_index_updates(Some(&updates), &[]).is_ok());
        let updates = vec![VectorIndexUpdate {
            create: None,
            delete: Some(DeleteVectorIndexAction {
                index_name: "other".to_owned(),
            }),
        }];
        assert!(validate_vector_index_updates(Some(&updates), &[]).is_ok());
        let updates = vec![
            VectorIndexUpdate {
                create: Some(spec(all())),
                delete: None,
            },
            VectorIndexUpdate {
                create: None,
                delete: Some(DeleteVectorIndexAction {
                    index_name: "other".to_owned(),
                }),
            },
        ];
        let mut input: crate::types::UpdateTableInput =
            serde_json::from_value(serde_json::json!({"TableName": "t"})).unwrap();
        input.vector_index_updates = Some(updates);
        match online_index_limit(&input)
            .expect_err("two online index actions in one call must be refused")
        {
            DynamoDbError::LimitExceededException(m) => assert_eq!(
                m,
                "Subscriber limit exceeded: Only 1 online index can be created or deleted \
                 simultaneously per table"
            ),
            other => panic!("expected LimitExceededException, got {other:?}"),
        }
    }

    /// The answers of `validate_vector_index_updates`, then `online_index_limit`,
    /// measured on the service on 2026-12-17 (the element with no action on 13
    /// to 20 Nov 2026). Global secondary index actions alone are not counted
    /// here (#1742). A GSI `Update` beside a vector `Create` and a table
    /// `ProvisionedThroughput` beside two index actions get no limit.
    #[test]
    fn vector_index_actions_get_the_measured_answers() {
        use serde_json::json;
        let vector = |projection: serde_json::Value| {
            json!({"Create": {"IndexName": "vix", "VectorAttribute": {"AttributeName": "emb"},
                "Dimensions": 3, "DistanceFunction": "COSINE", "Projection": projection}})
        };
        let filtered = json!({"Create": {"IndexName": "vix-f",
            "VectorAttribute": {"AttributeName": "emb"}, "Dimensions": 3,
            "DistanceFunction": "COSINE", "Projection": {"ProjectionType": "ALL"},
            "SearchSchema": [{"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}]}});
        let gsi_create = json!({"Create": {"IndexName": "byTitle",
            "KeySchema": [{"AttributeName": "title", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}}});
        let gsi_delete = json!({"Delete": {"IndexName": "gone"}});
        let gsi_update = json!({"Update": {"IndexName": "by-tenant",
            "OnDemandThroughput": {"MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 10}}});
        let all = json!({"ProjectionType": "ALL"});
        let keys_only = json!({"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["label"]});
        let invalid = |m: &str| {
            Some((
                "ValidationException",
                format!("One or more parameter values were invalid: {m}"),
            ))
        };
        let no_action =
            invalid("One of VectorIndexUpdate.Create or VectorIndexUpdate.Delete must not be null");
        let keys_only_refused =
            invalid("ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified");
        let limit = Some((
            "LimitExceededException",
            crate::types::ONLINE_INDEX_LIMIT.to_owned(),
        ));
        let rows = [
            (json!({"VectorIndexUpdates": [{}]}), no_action.clone()),
            (
                json!({"VectorIndexUpdates": [{}, filtered.clone()]}),
                no_action,
            ),
            (
                json!({"VectorIndexUpdates": [vector(keys_only.clone()), filtered.clone()]}),
                keys_only_refused.clone(),
            ),
            (
                json!({"VectorIndexUpdates": [filtered, vector(keys_only.clone())]}),
                Some((
                    "ValidationException",
                    crate::types::VECTOR_SEARCH_SCHEMA_UNDECLARED.to_owned(),
                )),
            ),
            (
                json!({"VectorIndexUpdates": [vector(keys_only)],
                    "GlobalSecondaryIndexUpdates": [gsi_create]}),
                keys_only_refused,
            ),
            (
                json!({"VectorIndexUpdates": [vector(all.clone())],
                    "GlobalSecondaryIndexUpdates": [gsi_create]}),
                limit.clone(),
            ),
            (
                json!({"VectorIndexUpdates": [vector(all.clone())],
                    "GlobalSecondaryIndexUpdates": [gsi_delete]}),
                limit.clone(),
            ),
            (
                json!({"VectorIndexUpdates": [{"Delete": {"IndexName": "gone"}}],
                    "GlobalSecondaryIndexUpdates": [gsi_create]}),
                limit,
            ),
            (
                json!({"VectorIndexUpdates": [vector(all.clone())],
                    "GlobalSecondaryIndexUpdates": [gsi_update]}),
                None,
            ),
            (
                json!({"VectorIndexUpdates": [vector(all.clone()), vector(all.clone())],
                    "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
                None,
            ),
            (json!({"VectorIndexUpdates": [vector(all)]}), None),
            (
                json!({"GlobalSecondaryIndexUpdates": [gsi_create, gsi_delete]}),
                None,
            ),
        ];
        for (members, expected) in rows {
            let mut request = json!({"TableName": "t"});
            request
                .as_object_mut()
                .unwrap()
                .extend(members.as_object().unwrap().clone());
            let input: crate::types::UpdateTableInput =
                serde_json::from_value(request.clone()).unwrap();
            let answer = validate_vector_index_updates(
                input.vector_index_updates.as_ref(),
                input.attribute_definitions.as_deref().unwrap_or_default(),
            )
            .and_then(|()| online_index_limit(&input))
            .err()
            .map(|e| (e.error_type().to_owned(), e.message().to_owned()));
            let expected = expected.map(|(error, message)| (error.to_owned(), message));
            assert_eq!(answer, expected, "{request}");
        }
    }

    use crate::types::{DistanceFunction, VectorAttribute, VectorIndexSpecification};

    /// The service requires `Projection` on every vector index, and numbers the
    /// offending element from 1. Measured on 2026-08-06 by bypassing botocore's
    /// client-side check so the request reached the service. Asserted exactly,
    /// because a client parsing the path would be misled by 0-based numbering.
    /// Builds a vector index spec for the update-path parity test below. The
    /// asserted messages were measured against the live service on 2026-08-13
    /// (us-east-1), so the test pins service wording, not our own.
    fn vi_spec_with_schema(name: &str, attr: &str, schema: &[&str]) -> VectorIndexSpecification {
        VectorIndexSpecification {
            index_name: name.to_owned(),
            vector_attribute: VectorAttribute {
                attribute_name: attr.to_owned(),
            },
            dimensions: 8,
            distance_function: DistanceFunction::Cosine,
            projection: Some(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            }),
            search_schema: if schema.is_empty() {
                None
            } else {
                Some(
                    schema
                        .iter()
                        .map(|n| crate::types::SearchSchemaElement {
                            attribute_name: (*n).to_owned(),
                            element_type: crate::types::SearchSchemaElementType::Hash,
                        })
                        .collect(),
                )
            },
        }
    }
    /// The same two attribute-definition rules apply on the update path, against
    /// the definitions carried by THAT request. Measured: omitting the
    /// definition fails even when the attribute is already on the table.
    #[test]
    fn update_path_applies_the_attribute_definition_rules() {
        let check = |create: VectorIndexSpecification, definitions: Vec<AttributeDefinition>| {
            let mut input: crate::types::UpdateTableInput =
                serde_json::from_value(serde_json::json!({"TableName": "t"})).unwrap();
            input.vector_index_updates = Some(vec![crate::types::VectorIndexUpdate {
                create: Some(create),
                delete: None,
            }]);
            input.attribute_definitions = Some(definitions);
            validate_vector_index_updates(
                input.vector_index_updates.as_ref(),
                input.attribute_definitions.as_deref().unwrap_or_default(),
            )
        };
        let create = || vi_spec_with_schema("vidx", "emb", &["tenant"]);
        let err = check(create(), vec![make_ad("pk", ScalarAttributeType::S)]).unwrap_err();
        assert_eq!(
            err.to_string(),
            crate::types::VECTOR_SEARCH_SCHEMA_UNDECLARED
        );
        check(
            create(),
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("tenant", ScalarAttributeType::S),
            ],
        )
        .unwrap();

        let declared = vi_spec_with_schema("vidx", "emb", &[]);
        let err = check(declared, vec![make_ad("emb", ScalarAttributeType::S)]).unwrap_err();
        assert_eq!(
            err.to_string(),
            crate::types::vector_attribute_conflicting_definition("emb")
        );
    }

    #[test]
    fn missing_vector_index_projection_matches_the_service_message() {
        fn spec(projection: Option<Projection>) -> VectorIndexSpecification {
            VectorIndexSpecification {
                index_name: "vidx".to_owned(),
                dimensions: 4,
                distance_function: DistanceFunction::Cosine,
                vector_attribute: VectorAttribute {
                    attribute_name: "emb".to_owned(),
                },
                search_schema: None,
                projection,
            }
        }
        let all = || {
            Some(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            })
        };

        // First element omitted: reported as element 1.
        let input = CreateTableInput {
            table_name: "t".to_owned(),
            vector_indexes: Some(vec![spec(None)]),
            ..Default::default()
        };
        let err = validate_vector_indexes(&input, true).expect_err("must be rejected");
        assert!(
            format!("{err:?}").contains("vectorIndexes.1.member.projection"),
            "expected element 1 in the path: {err:?}"
        );

        // Second element omitted: reported as element 2, not 1.
        let input = CreateTableInput {
            table_name: "t".to_owned(),
            vector_indexes: Some(vec![spec(all()), spec(None)]),
            ..Default::default()
        };
        let err = validate_vector_indexes(&input, true).expect_err("must be rejected");
        match err {
            DynamoDbError::ValidationException(m) => assert_eq!(
                m,
                "1 validation error detected: Value null at \
                 'vectorIndexes.2.member.projection' failed to satisfy constraint: \
                 Member must not be null"
            ),
            other => panic!("expected ValidationException, got {other:?}"),
        }

        // Present on every element: accepted. PAY_PER_REQUEST is required because a
        // vector index is only valid on an on-demand table, which this function now
        // enforces; the projection is what this case is about.
        let input = CreateTableInput {
            table_name: "t".to_owned(),
            billing_mode: Some(BillingMode::PayPerRequest),
            vector_indexes: Some(vec![spec(all()), spec(all())]),
            ..Default::default()
        };
        assert!(validate_vector_indexes(&input, true).is_ok());
    }

    use super::*;
    use crate::types::{GsiInput, Projection, ProjectionType};

    fn make_ks(name: &str, key_type: KeyType) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: name.to_owned(),
            key_type,
        }
    }

    fn make_ad(name: &str, attr_type: ScalarAttributeType) -> AttributeDefinition {
        AttributeDefinition {
            attribute_name: name.to_owned(),
            attribute_type: attr_type,
        }
    }

    fn base_input(
        key_schema: Vec<KeySchemaElement>,
        attr_defs: Vec<AttributeDefinition>,
    ) -> CreateTableInput {
        CreateTableInput {
            table_name: "TestTable".to_owned(),
            key_schema,
            attribute_definitions: attr_defs,
            billing_mode: Some(BillingMode::PayPerRequest),
            table_throughput_mode: None,
            provisioned_throughput: None,
            global_secondary_indexes: None,
            local_secondary_indexes: None,
            vector_indexes: None,
            stream_specification: None,
            sse_specification: None,
            tags: None,
            deletion_protection_enabled: None,
            table_class: None,
            on_demand_throughput: None,
            warm_throughput: None,
        }
    }

    /// Helper: a minimal well-formed vector index specification for these tests.
    fn vi_spec(name: &str) -> crate::types::VectorIndexSpecification {
        crate::types::VectorIndexSpecification {
            index_name: name.to_owned(),
            vector_attribute: crate::types::VectorAttribute {
                attribute_name: "emb".to_owned(),
            },
            dimensions: 8,
            distance_function: crate::types::DistanceFunction::Cosine,
            search_schema: None,
            projection: Some(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            }),
        }
    }

    /// The vector attribute must not be declared in `AttributeDefinitions`.
    ///
    /// Measured against the service on 2026-08-11. Before this, naming the table's
    /// own partition key as the vector attribute was ACCEPTED, because `pk`
    /// satisfied both the definition-exists and definition-is-used checks, so the
    /// conflict was invisible to every rule that ran.
    ///
    /// Both shapes are asserted: an ordinary extra definition, and the key case,
    /// because only the latter passes the surrounding checks and so is the one that
    /// actually got through.
    #[test]
    fn a_vector_attribute_must_not_be_declared_in_attribute_definitions() {
        let expected = "One or more parameter values were invalid: Conflicting attribute \
                        definition for 'emb'. An attribute cannot be defined in \
                        AttributeDefinitions when used as a VectorAttribute.";
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("emb", ScalarAttributeType::S),
            ],
        );
        input.vector_indexes = Some(vec![vi_spec("vidx")]);
        let err = validate_create_table(&input, &LimitsConfig::default())
            .expect_err("a declared vector attribute must be refused");
        assert_eq!(format!("{err}"), expected);

        // The key case: the attribute is legitimately a key AND the vector
        // attribute, which is what previously slipped through.
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![make_ad("pk", ScalarAttributeType::S)],
        );
        let mut spec = vi_spec("vidx");
        spec.vector_attribute.attribute_name = "pk".to_owned();
        input.vector_indexes = Some(vec![spec]);
        let err = validate_create_table(&input, &LimitsConfig::default())
            .expect_err("the partition key must not double as the vector attribute");
        assert!(
            format!("{err}").contains("Conflicting attribute definition for 'pk'"),
            "{err}"
        );
    }

    /// A vector index's projection is subject to the same INCLUDE rule as a GSI's.
    ///
    /// `validate_index_projections` iterated GSIs and LSIs only, so a vector index
    /// could declare INCLUDE with no NonKeyAttributes and be accepted where the
    /// service refuses it. The message already existed and was already correct;
    /// only the iteration was missing, so this asserts the message to pin that the
    /// shared rule is what is being applied rather than a restatement of it.
    #[test]
    fn a_vector_index_projection_obeys_the_include_rule() {
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![make_ad("pk", ScalarAttributeType::S)],
        );
        let mut spec = vi_spec("vidx");
        spec.projection = Some(Projection {
            projection_type: ProjectionType::Include,
            non_key_attributes: None,
        });
        input.vector_indexes = Some(vec![spec]);
        let err = validate_index_names_and_projections(&input, &[], None)
            .expect_err("INCLUDE without NonKeyAttributes must be refused");
        assert_eq!(
            format!("{err}"),
            "One or more parameter values were invalid: ProjectionType is INCLUDE, but \
             NonKeyAttributes is not specified"
        );

        // An absent projection is a different fault, reported elsewhere, and must
        // not be reported twice with different wording.
        let mut spec = vi_spec("vidx");
        spec.projection = None;
        input.vector_indexes = Some(vec![spec]);
        validate_index_names_and_projections(&input, &[], None)
            .expect("an absent projection is validate_one_vector_index's fault to report");
    }

    /// A SearchSchema attribute with no definition gets the service's own wording,
    /// which differs from the GSI key-attribute message this previously reused.
    ///
    /// The distinction matters because the two messages carry different amounts of
    /// detail: the GSI one names the attribute and lists every definition, while
    /// the service says only that one element is undefined.
    #[test]
    fn an_undefined_search_schema_attribute_uses_its_own_message() {
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![make_ad("pk", ScalarAttributeType::S)],
        );
        let mut spec = vi_spec("vidx");
        spec.search_schema = Some(vec![crate::types::SearchSchemaElement {
            attribute_name: "cat".to_owned(),
            element_type: crate::types::SearchSchemaElementType::Hash,
        }]);
        input.vector_indexes = Some(vec![spec]);
        let err = validate_create_table(&input, &LimitsConfig::default())
            .expect_err("an undefined SearchSchema attribute must be refused");
        assert_eq!(
            format!("{err}"),
            "One or more parameter values were invalid: One element in SearchSchema is not \
             defined in attribute definitions"
        );
    }

    /// Both table-level vector messages, pinned to what the service returns.
    #[test]
    fn the_table_level_vector_messages_match_the_service() {
        // Billing mode. PROVISIONED is the default when BillingMode is absent, so
        // the omitted case is asserted too.
        for billing in [Some(BillingMode::Provisioned), None] {
            let mut input = base_input(
                vec![make_ks("pk", KeyType::Hash)],
                vec![make_ad("pk", ScalarAttributeType::S)],
            );
            input.billing_mode = billing;
            input.vector_indexes = Some(vec![vi_spec("vidx")]);
            let err = validate_vector_index_billing(&input)
                .expect_err("a vector index requires PAY_PER_REQUEST");
            assert_eq!(
                format!("{err}"),
                "One or more parameter values were invalid: Vector indexes are only \
                 supported for PAY_PER_REQUEST tables"
            );
        }

        // The per-table cap, asserted as a boundary so an off-by-one cannot hide.
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![make_ad("pk", ScalarAttributeType::S)],
        );
        let at_cap: Vec<_> = (0..MAX_VECTOR_INDEXES_PER_TABLE)
            .map(|i| vi_spec(&format!("idx{i}")))
            .collect();
        input.vector_indexes = Some(at_cap);
        validate_vector_index_count(&input).expect("the cap itself is allowed");

        let over_cap: Vec<_> = (0..=MAX_VECTOR_INDEXES_PER_TABLE)
            .map(|i| vi_spec(&format!("idx{i}")))
            .collect();
        input.vector_indexes = Some(over_cap);
        let err = validate_vector_index_count(&input).expect_err("one over the cap is refused");
        assert_eq!(
            format!("{err}"),
            format!(
                "One or more parameter values were invalid: VectorIndex count exceeds the \
                 per-table limit of {MAX_VECTOR_INDEXES_PER_TABLE}"
            )
        );

        // Both messages are now taken from the shared constants rather than
        // inlined here, and the count constant spells its limit out as a literal.
        // Assert the two agree, so raising the limit cannot leave the message
        // stating the old one.
        assert_eq!(
            VECTOR_INDEX_COUNT_LIMIT_CREATE,
            format!(
                "One or more parameter values were invalid: VectorIndex count exceeds the \
                 per-table limit of {MAX_VECTOR_INDEXES_PER_TABLE}"
            )
        );
    }

    /// `CreateTable` refuses a vector index over the projection limit, and a
    /// restore of a recorded table with such an index is not refused.
    #[test]
    fn a_restore_skips_the_vector_index_projection_limit() {
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![make_ad("pk", ScalarAttributeType::S)],
        );
        let mut spec = vi_spec("vidx");
        spec.projection = Some(Projection {
            projection_type: ProjectionType::Include,
            non_key_attributes: Some((0..20).map(|i| format!("a{i}")).collect()),
        });
        input.vector_indexes = Some(vec![spec]);
        let limits = LimitsConfig::default();
        let err = validate_create_table(&input, &limits).expect_err("21 projected attributes");
        assert_eq!(
            format!("{err}"),
            "One or more parameter values were invalid: Number of projected attributes for a \
             vector index exceeds limit of 20, number of projected attributes:21"
        );
        validate_recorded_table(&input, &limits).expect("a recorded table restores");
    }

    #[test]
    fn standard_table_rejects_multipart_keys() {
        let limits = LimitsConfig::default(); // allow_multipart_table_keys = false
        let input = base_input(
            vec![make_ks("pk1", KeyType::Hash), make_ks("pk2", KeyType::Hash)],
            vec![
                make_ad("pk1", ScalarAttributeType::S),
                make_ad("pk2", ScalarAttributeType::S),
            ],
        );
        assert!(validate_create_table(&input, &limits).is_err());
    }

    #[test]
    fn multipart_table_keys_allowed_when_enabled() {
        let limits = LimitsConfig {
            allow_multipart_table_keys: true,
            ..Default::default()
        };
        let input = base_input(
            vec![
                make_ks("pk1", KeyType::Hash),
                make_ks("pk2", KeyType::Hash),
                make_ks("sk1", KeyType::Range),
            ],
            vec![
                make_ad("pk1", ScalarAttributeType::S),
                make_ad("pk2", ScalarAttributeType::S),
                make_ad("sk1", ScalarAttributeType::S),
            ],
        );
        assert!(validate_create_table(&input, &limits).is_ok());
    }

    /// Earlier releases accepted a multi-part table key schema with a HASH and
    /// a RANGE on one name, so a restore of such a table still passes.
    /// `CreateTable` refuses the shape with one definition by the definition
    /// count.
    #[test]
    fn a_multipart_table_hash_and_range_on_one_name_restores() {
        let limits = LimitsConfig {
            allow_multipart_table_keys: true,
            ..Default::default()
        };
        let input = base_input(
            vec![make_ks("a", KeyType::Hash), make_ks("a", KeyType::Range)],
            vec![make_ad("a", ScalarAttributeType::S)],
        );
        validate_recorded_table(&input, &limits).unwrap();
        assert_eq!(
            validate_create_table(&input, &limits)
                .unwrap_err()
                .to_string(),
            "Invalid KeySchema: Some index key attribute have no definition"
        );
    }

    #[test]
    fn gsi_multipart_keys_always_allowed() {
        let limits = LimitsConfig::default(); // allow_multipart_table_keys = false
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk1", ScalarAttributeType::S),
                make_ad("gsi_pk2", ScalarAttributeType::S),
                make_ad("gsi_sk", ScalarAttributeType::N),
            ],
        );
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: "my-gsi".to_owned(),
            key_schema: vec![
                make_ks("gsi_pk1", KeyType::Hash),
                make_ks("gsi_pk2", KeyType::Hash),
                make_ks("gsi_sk", KeyType::Range),
            ],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_ok());
    }

    #[test]
    fn gsi_rejects_more_than_4_hash_keys() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("a", ScalarAttributeType::S),
                make_ad("b", ScalarAttributeType::S),
                make_ad("c", ScalarAttributeType::S),
                make_ad("d", ScalarAttributeType::S),
                make_ad("e", ScalarAttributeType::S),
            ],
        );
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: "my-gsi".to_owned(),
            key_schema: vec![
                make_ks("a", KeyType::Hash),
                make_ks("b", KeyType::Hash),
                make_ks("c", KeyType::Hash),
                make_ks("d", KeyType::Hash),
                make_ks("e", KeyType::Hash),
            ],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_err());
    }

    #[test]
    fn gsi_rejects_hash_after_range() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("a", ScalarAttributeType::S),
                make_ad("b", ScalarAttributeType::S),
                make_ad("c", ScalarAttributeType::S),
            ],
        );
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: "my-gsi".to_owned(),
            key_schema: vec![
                make_ks("a", KeyType::Hash),
                make_ks("b", KeyType::Range),
                make_ks("c", KeyType::Hash), // HASH after RANGE — invalid
            ],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_err());
    }

    #[test]
    fn attribute_name_within_limit_passes() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert("ok_name".to_owned(), AttributeValue::S("v".to_owned()));
        assert!(validate_attribute_name_sizes(&item, &limits, SINGLE).is_ok());
    }

    #[test]
    fn gsi_provisioned_throughput_rejected_on_pay_per_request() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk", ScalarAttributeType::S),
            ],
        );
        input.billing_mode = Some(BillingMode::PayPerRequest);
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: "my-gsi".to_owned(),
            key_schema: vec![make_ks("gsi_pk", KeyType::Hash)],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: Some(crate::types::ProvisionedThroughput {
                read_capacity_units: 5,
                write_capacity_units: 5,
            }),
            warm_throughput: None,
        }]);
        let err = validate_create_table(&input, &limits).unwrap_err();
        assert!(
            err.to_string()
                .contains("ProvisionedThroughput should not be specified for index: my-gsi"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn gsi_without_provisioned_throughput_accepted_on_pay_per_request() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk", ScalarAttributeType::S),
            ],
        );
        input.billing_mode = Some(BillingMode::PayPerRequest);
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: "my-gsi".to_owned(),
            key_schema: vec![make_ks("gsi_pk", KeyType::Hash)],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_ok());
    }

    #[test]
    fn attribute_name_exceeding_limit_rejected() {
        let limits = LimitsConfig {
            max_attribute_name_bytes: 10,
            ..Default::default()
        };
        let mut item = Item::new();
        item.insert("a".repeat(11), AttributeValue::S("v".to_owned()));
        let err = validate_attribute_name_sizes(&item, &limits, SINGLE).unwrap_err();
        assert_eq!(
            err.to_string(),
            "1 validation error detected: Attribute name is too large, must be less than 11 bytes"
        );
    }

    fn provisioned_with_gsi(gsi_throughput: Option<(i64, i64)>) -> CreateTableInput {
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk", ScalarAttributeType::S),
            ],
        );
        input.billing_mode = Some(BillingMode::Provisioned);
        input.provisioned_throughput = Some(crate::types::ProvisionedThroughput {
            read_capacity_units: 5,
            write_capacity_units: 5,
        });
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: "my-gsi".to_owned(),
            key_schema: vec![make_ks("gsi_pk", KeyType::Hash)],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: gsi_throughput.map(|(read, write)| {
                crate::types::ProvisionedThroughput {
                    read_capacity_units: read,
                    write_capacity_units: write,
                }
            }),
            warm_throughput: None,
        }]);
        input
    }

    #[test]
    fn gsi_throughput_below_one_is_rejected_on_provisioned() {
        let limits = LimitsConfig::default();
        // Literal oracle strings (not rebuilt by the production algorithm), so
        // a wrong order, noun, prefix or value echo would fail here.
        let both = "2 validation errors detected: Value '0' at \
            'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to \
            satisfy constraint: Member must have value greater than or equal to 1; Value '0' at \
            'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to \
            satisfy constraint: Member must have value greater than or equal to 1";
        let read0 = "1 validation error detected: Value '0' at \
            'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to \
            satisfy constraint: Member must have value greater than or equal to 1";
        let write0 = "1 validation error detected: Value '0' at \
            'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to \
            satisfy constraint: Member must have value greater than or equal to 1";
        let read_neg = "1 validation error detected: Value '-1' at \
            'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to \
            satisfy constraint: Member must have value greater than or equal to 1";
        let write_neg = "1 validation error detected: Value '-1' at \
            'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to \
            satisfy constraint: Member must have value greater than or equal to 1";
        for ((read, write), expected) in [
            ((0, 0), both),
            ((0, 5), read0),
            ((5, 0), write0),
            ((-1, 5), read_neg),
            ((5, -1), write_neg),
        ] {
            let err = validate_create_table(&provisioned_with_gsi(Some((read, write))), &limits)
                .unwrap_err();
            assert_eq!(err.to_string(), expected, "{:?}", (read, write));
        }
    }

    #[test]
    fn table_throughput_below_one_is_rejected_on_provisioned() {
        let limits = LimitsConfig::default();
        let provisioned = |read: i64, write: i64| {
            let mut input = base_input(
                vec![make_ks("pk", KeyType::Hash)],
                vec![make_ad("pk", ScalarAttributeType::S)],
            );
            input.billing_mode = Some(BillingMode::Provisioned);
            input.provisioned_throughput = Some(crate::types::ProvisionedThroughput {
                read_capacity_units: read,
                write_capacity_units: write,
            });
            input
        };
        // Both members below 1: two clauses, writeCapacityUnits first.
        assert_eq!(
            validate_create_table(&provisioned(0, 0), &limits)
                .unwrap_err()
                .to_string(),
            "2 validation errors detected: Value '0' at \
             'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must \
             have value greater than or equal to 1; Value '0' at \
             'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must \
             have value greater than or equal to 1"
        );
        assert_eq!(
            validate_create_table(&provisioned(0, 5), &limits)
                .unwrap_err()
                .to_string(),
            "1 validation error detected: Value '0' at 'provisionedThroughput.readCapacityUnits' \
             failed to satisfy constraint: Member must have value greater than or equal to 1"
        );
        assert_eq!(
            validate_create_table(&provisioned(5, 0), &limits)
                .unwrap_err()
                .to_string(),
            "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' \
             failed to satisfy constraint: Member must have value greater than or equal to 1"
        );
        assert_eq!(
            validate_create_table(&provisioned(-1, 5), &limits)
                .unwrap_err()
                .to_string(),
            "1 validation error detected: Value '-1' at 'provisionedThroughput.readCapacityUnits' \
             failed to satisfy constraint: Member must have value greater than or equal to 1"
        );
        assert!(validate_create_table(&provisioned(1, 1), &limits).is_ok());
    }

    #[test]
    fn gsi_throughput_below_one_names_the_offending_index_position() {
        let limits = LimitsConfig::default();
        // First GSI valid, second below 1: the error names index 2.
        let mut input = provisioned_with_gsi(Some((3, 4)));
        let good = input.global_secondary_indexes.as_ref().unwrap()[0].clone();
        let mut bad = good.clone();
        bad.index_name = "second-gsi".to_owned();
        bad.provisioned_throughput = Some(crate::types::ProvisionedThroughput {
            read_capacity_units: 5,
            write_capacity_units: 0,
        });
        input.global_secondary_indexes = Some(vec![good, bad]);
        assert_eq!(
            validate_create_table(&input, &limits)
                .unwrap_err()
                .to_string(),
            "1 validation error detected: Value '0' at \
             'globalSecondaryIndexes.2.member.provisionedThroughput.writeCapacityUnits' failed to \
             satisfy constraint: Member must have value greater than or equal to 1"
        );
    }

    /// The table's throughput and each GSI's, and DynamoDB's answer to the
    /// CreateTable (us-east-1, 2026-12-02, each request sent twice; one
    /// request id each): every figure below 1 in one message, the GSIs in
    /// position order, then the table.
    #[test]
    fn every_throughput_below_one_is_named_in_one_message() {
        let limits = LimitsConfig::default();
        type Figures<'a> = ((i64, i64), &'a [(i64, i64)], &'a str);
        let cases: [Figures; 6] = [
            // 8LST1QDV5DUS7669HMA9TVQ3TRVV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (0, 5),
                &[(5, 0)],
                "2 validation errors detected: Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
            // C84JLKS4M0I79F6DQOE84TTU0NVV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (1, 1),
                &[(0, 5), (5, 0)],
                "2 validation errors detected: Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.2.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
            // FUGVSA9J2LHIGPA6NTJH3MB20FVV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (1, 1),
                &[(0, 0), (0, 7)],
                "3 validation errors detected: Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.2.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
            // ECJ6QNC017E7A6PSFNQPGG814VVV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (0, 1),
                &[(1, 1), (0, 7)],
                "2 validation errors detected: Value '0' at 'globalSecondaryIndexes.2.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
            // DV6G086VOTKH19S6S1F2008EM3VV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (0, 0),
                &[(0, 0)],
                "4 validation errors detected: Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
            // NOB1NS2I4DAS9SJAFI756Q7V47VV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (1, 1),
                &[(1, 1), (1, 1), (0, -1)],
                "2 validation errors detected: Value '-1' at 'globalSecondaryIndexes.3.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.3.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
        ];
        for ((read, write), gsis, expected) in cases {
            let mut input = provisioned_with_gsi(None);
            input.provisioned_throughput = Some(crate::types::ProvisionedThroughput {
                read_capacity_units: read,
                write_capacity_units: write,
            });
            let template = input.global_secondary_indexes.take().unwrap().remove(0);
            input.global_secondary_indexes = Some(
                gsis.iter()
                    .enumerate()
                    .map(|(i, &(r, w))| GsiInput {
                        index_name: format!("gsi{}", i + 1),
                        provisioned_throughput: Some(crate::types::ProvisionedThroughput {
                            read_capacity_units: r,
                            write_capacity_units: w,
                        }),
                        ..template.clone()
                    })
                    .collect(),
            );
            assert_eq!(
                validate_create_table(&input, &limits)
                    .unwrap_err()
                    .to_string(),
                expected,
                "table {:?}, GSIs {gsis:?}",
                (read, write)
            );
        }
    }

    /// With more than 10 figures below 1 the service names and counts the
    /// first 10 (us-east-1, 2026-12-02, each request sent twice; one request
    /// id each).
    #[test]
    fn at_most_ten_throughput_faults_are_named() {
        let limits = LimitsConfig::default();
        type Case<'a> = ((i64, i64), (i64, i64), usize, &'a str);
        let cases: [Case; 2] = [
            // 304SUTC21FJ84B055SFDRQ81F3VV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (1, 1),
                (0, 0),
                20,
                "10 validation errors detected: Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.2.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.2.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.3.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.3.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.4.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.4.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.5.member.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.5.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
            // 1JER8L1TAQBLBJ6NP2AP6HOAEVVV4KQNSO5AEMVJF66Q9ASUAAJG
            (
                (0, 1),
                (0, 1),
                21,
                "10 validation errors detected: Value '0' at 'globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.2.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.3.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.4.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.5.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.6.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.7.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.8.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.9.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1; Value '0' at 'globalSecondaryIndexes.10.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1",
            ),
        ];
        for ((read, write), (gsi_read, gsi_write), count, expected) in cases {
            let mut input = provisioned_with_gsi(None);
            input.provisioned_throughput = Some(crate::types::ProvisionedThroughput {
                read_capacity_units: read,
                write_capacity_units: write,
            });
            let template = input.global_secondary_indexes.take().unwrap().remove(0);
            input.global_secondary_indexes = Some(
                (1..=count)
                    .map(|i| GsiInput {
                        index_name: format!("gsi{i}"),
                        provisioned_throughput: Some(crate::types::ProvisionedThroughput {
                            read_capacity_units: gsi_read,
                            write_capacity_units: gsi_write,
                        }),
                        ..template.clone()
                    })
                    .collect(),
            );
            assert_eq!(
                validate_create_table(&input, &limits)
                    .unwrap_err()
                    .to_string(),
                expected,
                "{count} GSIs"
            );
        }
    }

    #[test]
    fn gsi_throughput_of_one_is_accepted_and_none_refused_on_provisioned() {
        let limits = LimitsConfig::default();
        assert!(validate_create_table(&provisioned_with_gsi(Some((1, 1))), &limits).is_ok());
        // Refused, as the service does (measured 2026-12-09, us-east-1).
        assert_eq!(
            validate_create_table(&provisioned_with_gsi(None), &limits)
                .unwrap_err()
                .to_string(),
            "One or more parameter values were invalid: ProvisionedThroughput is not specified \
             for index: my-gsi"
        );
    }

    #[test]
    fn provisioned_below_minimum_error_matches_the_service() {
        // One member below 1: a single clause naming that member.
        assert_eq!(
            provisioned_below_minimum_error(5, 0, "provisionedThroughput")
                .unwrap()
                .to_string(),
            "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' \
             failed to satisfy constraint: Member must have value greater than or equal to 1"
        );
        assert_eq!(
            provisioned_below_minimum_error(-1, 5, "provisionedThroughput")
                .unwrap()
                .to_string(),
            "1 validation error detected: Value '-1' at 'provisionedThroughput.readCapacityUnits' \
             failed to satisfy constraint: Member must have value greater than or equal to 1"
        );
        // Both below 1: two clauses, writeCapacityUnits first, plural lead.
        assert_eq!(
            provisioned_below_minimum_error(0, 0, "provisionedThroughput")
                .unwrap()
                .to_string(),
            "2 validation errors detected: Value '0' at \
             'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must \
             have value greater than or equal to 1; Value '0' at \
             'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must \
             have value greater than or equal to 1"
        );
        // Both at least 1: no error.
        assert!(provisioned_below_minimum_error(1, 1, "provisionedThroughput").is_none());
        // Extreme i64 echoes verbatim (Long member), not a float.
        assert_eq!(
            provisioned_below_minimum_error(i64::MIN, 5, "provisionedThroughput")
                .unwrap()
                .to_string(),
            "1 validation error detected: Value '-9223372036854775808' at \
             'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must \
             have value greater than or equal to 1"
        );
    }

    #[test]
    fn more_than_one_hundred_projected_attributes_are_rejected() {
        let limits = LimitsConfig::default();
        let include = |range: std::ops::Range<usize>| Projection {
            projection_type: ProjectionType::Include,
            non_key_attributes: Some(range.map(|i| format!("a{i}")).collect()),
        };
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash), make_ks("sk", KeyType::Range)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("sk", ScalarAttributeType::S),
                make_ad("gsi_pk", ScalarAttributeType::S),
                make_ad("lsk", ScalarAttributeType::S),
            ],
        );
        let with = |input: &mut CreateTableInput, gsi_end: usize, lsi_end: usize| {
            input.global_secondary_indexes = Some(vec![GsiInput {
                index_name: "my-gsi".to_owned(),
                key_schema: vec![make_ks("gsi_pk", KeyType::Hash)],
                projection: include(0..gsi_end),
                provisioned_throughput: None,
                warm_throughput: None,
            }]);
            input.local_secondary_indexes = Some(vec![crate::types::LsiInput {
                index_name: "my-lsi".to_owned(),
                key_schema: vec![make_ks("pk", KeyType::Hash), make_ks("lsk", KeyType::Range)],
                projection: include(gsi_end..lsi_end),
            }]);
        };
        with(&mut input, 60, 100);
        assert!(validate_create_table(&input, &limits).is_ok());
        with(&mut input, 60, 101);
        let err = validate_create_table(&input, &limits).unwrap_err();
        assert!(
            err.to_string()
                .contains("exceeds limit of 100, number of projected attributes:101"),
            "{err}"
        );
    }

    /// Limits with a short attribute-name cap, so the nested tests can build
    /// oversized names without 64 KB strings.
    fn short_name_limits() -> LimitsConfig {
        LimitsConfig {
            max_attribute_name_bytes: 10,
            ..Default::default()
        }
    }

    /// The refusal under `short_name_limits`: the first refused size is 11.
    const SHORT_TOO_LARGE: &str =
        "1 validation error detected: Attribute name is too large, must be less than 11 bytes";

    /// The same refusal without the prefix, as a transaction `Put` member and
    /// a batch `PutRequest` word it.
    const SHORT_TOO_LARGE_BARE: &str = "Attribute name is too large, must be less than 11 bytes";

    const SINGLE: AttributeNameRequestForm = AttributeNameRequestForm::SingleItem;
    const TRANSACTION: AttributeNameRequestForm = AttributeNameRequestForm::TransactionMember;
    const BATCH: AttributeNameRequestForm = AttributeNameRequestForm::BatchRequest;

    #[test]
    fn item_name_over_limit_in_transaction_and_batch_uses_the_bare_sentence() {
        let mut top = Item::new();
        top.insert("a".repeat(11), AttributeValue::S("v".to_owned()));
        let mut nested = Item::new();
        nested.insert("doc".to_owned(), map_with_key("k".repeat(11)));
        for item in [top, nested] {
            for form in [TRANSACTION, BATCH] {
                let err =
                    validate_attribute_name_sizes(&item, &short_name_limits(), form).unwrap_err();
                assert!(matches!(err, DynamoDbError::ValidationException(_)));
                assert_eq!(err.to_string(), SHORT_TOO_LARGE_BARE, "{form:?}");
            }
            let err =
                validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).unwrap_err();
            assert_eq!(err.to_string(), SHORT_TOO_LARGE);
        }
    }

    #[test]
    fn transaction_expression_name_over_limit_names_the_map_and_placeholder() {
        let n = names(&[("#n", "a".repeat(11))]);
        let err = validate_expression_attribute_name_sizes(
            Some(&n),
            None,
            &short_name_limits(),
            TRANSACTION,
        )
        .unwrap_err();
        assert!(matches!(err, DynamoDbError::ValidationException(_)));
        assert_eq!(
            err.to_string(),
            format!(
                "ExpressionAttributeNames contains invalid value: {SHORT_TOO_LARGE_BARE} for key #n"
            )
        );
    }

    #[test]
    fn transaction_expression_value_map_key_over_limit_names_the_value_placeholder() {
        let deep = {
            let mut mid = Item::new();
            mid.insert("ok".to_owned(), map_with_key("k".repeat(11)));
            AttributeValue::M(mid)
        };
        let in_list = AttributeValue::L(vec![map_with_key("k".repeat(11))]);
        for value in [map_with_key("k".repeat(11)), deep, in_list] {
            let v = values(&[(":a", AttributeValue::S("x".to_owned())), (":v", value)]);
            let err = validate_expression_attribute_name_sizes(
                None,
                Some(&v),
                &short_name_limits(),
                TRANSACTION,
            )
            .unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "ExpressionAttributeValues contains invalid value: {SHORT_TOO_LARGE_BARE} for key :v"
                )
            );
        }
    }

    #[test]
    fn transaction_expression_values_are_checked_before_names() {
        let n = names(&[("#n", "a".repeat(11))]);
        let v = values(&[(":v", map_with_key("k".repeat(11)))]);
        let err = validate_expression_attribute_name_sizes(
            Some(&n),
            Some(&v),
            &short_name_limits(),
            TRANSACTION,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "ExpressionAttributeValues contains invalid value: {SHORT_TOO_LARGE_BARE} for key :v"
            )
        );
    }

    #[test]
    fn transaction_expression_maps_within_limit_pass() {
        let n = names(&[("#n", "a".repeat(10))]);
        let v = values(&[(":v", map_with_key("k".repeat(10)))]);
        assert!(
            validate_expression_attribute_name_sizes(
                Some(&n),
                Some(&v),
                &short_name_limits(),
                TRANSACTION
            )
            .is_ok()
        );
    }

    #[test]
    fn nested_map_key_exceeding_limit_rejected() {
        let mut inner = Item::new();
        inner.insert("b".repeat(11), AttributeValue::S("v".to_owned()));
        let mut item = Item::new();
        item.insert("doc".to_owned(), AttributeValue::M(inner));
        let err = validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).unwrap_err();
        assert_eq!(err.to_string(), SHORT_TOO_LARGE);
    }

    #[test]
    fn map_key_nested_inside_list_exceeding_limit_rejected() {
        let mut inner = Item::new();
        inner.insert("c".repeat(11), AttributeValue::Bool(true));
        let mut item = Item::new();
        item.insert(
            "rows".to_owned(),
            AttributeValue::L(vec![
                AttributeValue::S("first".to_owned()),
                AttributeValue::M(inner),
            ]),
        );
        let err = validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).unwrap_err();
        assert_eq!(err.to_string(), SHORT_TOO_LARGE);
    }

    #[test]
    fn deeply_nested_map_key_exceeding_limit_rejected() {
        // M -> L -> M -> M: the oversized key sits four levels down.
        let mut leaf = Item::new();
        leaf.insert("d".repeat(11), AttributeValue::Null);
        let mut mid = Item::new();
        mid.insert("ok".to_owned(), AttributeValue::M(leaf));
        let mut top = Item::new();
        top.insert(
            "list".to_owned(),
            AttributeValue::L(vec![AttributeValue::M(mid)]),
        );
        let mut item = Item::new();
        item.insert("root".to_owned(), AttributeValue::M(top));
        assert!(validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).is_err());
    }

    #[test]
    fn nested_map_keys_within_limit_pass() {
        let mut inner = Item::new();
        inner.insert("a".repeat(10), AttributeValue::S("v".to_owned()));
        inner.insert("short".to_owned(), AttributeValue::N("1".to_owned()));
        let mut item = Item::new();
        item.insert("doc".to_owned(), AttributeValue::M(inner.clone()));
        item.insert(
            "rows".to_owned(),
            AttributeValue::L(vec![AttributeValue::M(inner)]),
        );
        assert!(validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).is_ok());
    }

    #[test]
    fn nested_name_limit_counts_utf8_bytes_not_chars() {
        // Five two-byte characters is ten bytes: at the cap. Six is over.
        let mut at_cap = Item::new();
        at_cap.insert("é".repeat(5), AttributeValue::Null);
        let mut item = Item::new();
        item.insert("doc".to_owned(), AttributeValue::M(at_cap));
        assert!(validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).is_ok());

        let mut over = Item::new();
        over.insert("é".repeat(6), AttributeValue::Null);
        let mut item = Item::new();
        item.insert("doc".to_owned(), AttributeValue::M(over));
        assert!(validate_attribute_name_sizes(&item, &short_name_limits(), SINGLE).is_err());
    }

    #[test]
    fn attribute_name_limit_message_at_default_limit() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert("a".repeat(65_535), AttributeValue::Null);
        assert!(validate_attribute_name_sizes(&item, &limits, SINGLE).is_ok());

        let mut item = Item::new();
        item.insert("a".repeat(65_536), AttributeValue::Null);
        let err = validate_attribute_name_sizes(&item, &limits, SINGLE).unwrap_err();
        assert!(matches!(err, DynamoDbError::ValidationException(_)));
        assert_eq!(
            err.to_string(),
            "1 validation error detected: Attribute name is too large, must be less than 65536 bytes"
        );
    }

    fn names(pairs: &[(&str, String)]) -> std::collections::HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }

    fn values(
        pairs: &[(&str, AttributeValue)],
    ) -> std::collections::HashMap<String, AttributeValue> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }

    fn map_with_key(key: String) -> AttributeValue {
        let mut inner = Item::new();
        inner.insert(key, AttributeValue::S("v".to_owned()));
        AttributeValue::M(inner)
    }

    #[test]
    fn expression_name_over_limit_names_the_placeholder() {
        let n = names(&[("#n", "a".repeat(11))]);
        let err =
            validate_expression_attribute_name_sizes(Some(&n), None, &short_name_limits(), SINGLE)
                .unwrap_err();
        assert!(matches!(err, DynamoDbError::ValidationException(_)));
        assert_eq!(err.to_string(), format!("{SHORT_TOO_LARGE} for key #n"));
    }

    #[test]
    fn expression_name_at_limit_passes() {
        let n = names(&[("#n", "a".repeat(10)), ("#m", "short".to_owned())]);
        assert!(
            validate_expression_attribute_name_sizes(Some(&n), None, &short_name_limits(), SINGLE)
                .is_ok()
        );
    }

    #[test]
    fn expression_name_limit_counts_utf8_bytes() {
        // Five two-byte characters is ten bytes: at the cap. Six is over.
        let at_cap = names(&[("#n", "é".repeat(5))]);
        assert!(
            validate_expression_attribute_name_sizes(
                Some(&at_cap),
                None,
                &short_name_limits(),
                SINGLE
            )
            .is_ok()
        );
        let over = names(&[("#n", "é".repeat(6))]);
        assert!(
            validate_expression_attribute_name_sizes(
                Some(&over),
                None,
                &short_name_limits(),
                SINGLE
            )
            .is_err()
        );
    }

    #[test]
    fn expression_names_report_the_first_placeholder_in_sorted_order() {
        let n = names(&[
            ("#zz", "z".repeat(11)),
            ("#b", "b".repeat(11)),
            ("#ok", "x".to_owned()),
        ]);
        let err =
            validate_expression_attribute_name_sizes(Some(&n), None, &short_name_limits(), SINGLE)
                .unwrap_err();
        assert_eq!(err.to_string(), format!("{SHORT_TOO_LARGE} for key #b"));
    }

    #[test]
    fn expression_value_map_key_over_limit_uses_the_bare_message() {
        let v = values(&[(":v", map_with_key("k".repeat(11)))]);
        let err =
            validate_expression_attribute_name_sizes(None, Some(&v), &short_name_limits(), SINGLE)
                .unwrap_err();
        assert!(matches!(err, DynamoDbError::ValidationException(_)));
        assert_eq!(err.to_string(), SHORT_TOO_LARGE);
    }

    #[test]
    fn expression_value_map_key_inside_list_and_deeper_is_checked() {
        let in_list = AttributeValue::L(vec![
            AttributeValue::S("first".to_owned()),
            map_with_key("k".repeat(11)),
        ]);
        let mut mid = Item::new();
        mid.insert("ok".to_owned(), map_with_key("k".repeat(11)));
        let deep = AttributeValue::M(mid);
        for value in [in_list, deep] {
            let v = values(&[(":v", value)]);
            let err = validate_expression_attribute_name_sizes(
                None,
                Some(&v),
                &short_name_limits(),
                SINGLE,
            )
            .unwrap_err();
            assert_eq!(err.to_string(), SHORT_TOO_LARGE);
        }
    }

    #[test]
    fn expression_values_without_long_map_keys_pass() {
        // A long string VALUE is not a name; only map keys are measured.
        let v = values(&[
            (":s", AttributeValue::S("s".repeat(100))),
            (":m", map_with_key("k".repeat(10))),
            (
                ":l",
                AttributeValue::L(vec![AttributeValue::N("1".to_owned())]),
            ),
        ]);
        assert!(
            validate_expression_attribute_name_sizes(None, Some(&v), &short_name_limits(), SINGLE)
                .is_ok()
        );
    }

    #[test]
    fn expression_names_are_checked_before_values() {
        let n = names(&[("#n", "a".repeat(11))]);
        let v = values(&[(":v", map_with_key("k".repeat(11)))]);
        let err = validate_expression_attribute_name_sizes(
            Some(&n),
            Some(&v),
            &short_name_limits(),
            SINGLE,
        )
        .unwrap_err();
        assert_eq!(err.to_string(), format!("{SHORT_TOO_LARGE} for key #n"));
    }

    #[test]
    fn expression_maps_absent_pass() {
        assert!(
            validate_expression_attribute_name_sizes(None, None, &short_name_limits(), SINGLE)
                .is_ok()
        );
    }

    fn attribute_update(
        action: &str,
        value: Option<AttributeValue>,
    ) -> crate::types::AttributeValueUpdate {
        crate::types::AttributeValueUpdate {
            value,
            action: action.to_owned(),
        }
    }

    #[test]
    fn attribute_updates_name_over_limit_rejected() {
        let mut updates = std::collections::HashMap::new();
        updates.insert(
            "a".repeat(11),
            attribute_update("PUT", Some(AttributeValue::S("x".to_owned()))),
        );
        let err =
            validate_attribute_updates_name_sizes(&updates, &short_name_limits()).unwrap_err();
        assert_eq!(err.to_string(), SHORT_TOO_LARGE);

        let mut updates = std::collections::HashMap::new();
        updates.insert("a".repeat(11), attribute_update("DELETE", None));
        assert!(validate_attribute_updates_name_sizes(&updates, &short_name_limits()).is_err());
    }

    #[test]
    fn attribute_updates_map_key_inside_value_rejected() {
        let mut updates = std::collections::HashMap::new();
        updates.insert(
            "doc".to_owned(),
            attribute_update("PUT", Some(map_with_key("k".repeat(11)))),
        );
        let err =
            validate_attribute_updates_name_sizes(&updates, &short_name_limits()).unwrap_err();
        assert_eq!(err.to_string(), SHORT_TOO_LARGE);
    }

    #[test]
    fn attribute_updates_within_limit_pass() {
        let mut updates = std::collections::HashMap::new();
        updates.insert(
            "a".repeat(10),
            attribute_update("PUT", Some(map_with_key("k".repeat(10)))),
        );
        updates.insert("b".to_owned(), attribute_update("DELETE", None));
        assert!(validate_attribute_updates_name_sizes(&updates, &short_name_limits()).is_ok());
    }

    #[test]
    fn validate_key_sizes_rejects_empty_binary_partition_key() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::B(Vec::new()));
        let err = validate_key_sizes(&item, &[make_ks("pk", KeyType::Hash)], &limits).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("empty binary value"), "got: {msg}");
        assert!(msg.contains("Key: pk"), "got: {msg}");
    }

    #[test]
    fn validate_key_sizes_still_rejects_empty_string_partition_key() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S(String::new()));
        let err = validate_key_sizes(&item, &[make_ks("pk", KeyType::Hash)], &limits).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("empty string value"), "got: {msg}");
        assert!(msg.contains("Key: pk"), "got: {msg}");
    }

    #[test]
    fn validate_key_sizes_accepts_non_empty_binary_partition_key() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::B(vec![0x00]));
        assert!(validate_key_sizes(&item, &[make_ks("pk", KeyType::Hash)], &limits).is_ok());
    }

    #[test]
    fn validate_key_sizes_rejects_oversized_hash_key() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        let big = "a".repeat(limits.max_partition_key_size_bytes + 1);
        item.insert("pk".to_owned(), AttributeValue::S(big));
        let err = validate_key_sizes(&item, &[make_ks("pk", KeyType::Hash)], &limits).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Size of hashkey has exceeded the maximum size limit"),
            "got: {msg}"
        );
    }

    #[test]
    fn validate_key_sizes_rejects_oversized_range_key() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        let big = "b".repeat(limits.max_sort_key_size_bytes + 1);
        item.insert("sk".to_owned(), AttributeValue::S(big));
        let err = validate_key_sizes(&item, &[make_ks("sk", KeyType::Range)], &limits).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Aggregated size of all range keys has exceeded the size limit"),
            "got: {msg}"
        );
    }

    #[test]
    fn validate_key_sizes_accepts_key_at_limit() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert(
            "pk".to_owned(),
            AttributeValue::S("a".repeat(limits.max_partition_key_size_bytes)),
        );
        assert!(validate_key_sizes(&item, &[make_ks("pk", KeyType::Hash)], &limits).is_ok());
    }

    #[test]
    fn validate_key_size_limits_rejects_oversized_but_ignores_empty() {
        // Size-only helper: oversized hash key rejected with the exact message,
        // but an empty key value is NOT rejected here (that stays a separate,
        // top-level check for the transaction path).
        let limits = LimitsConfig::default();
        let mut big = Item::new();
        big.insert(
            "pk".to_owned(),
            AttributeValue::S("a".repeat(limits.max_partition_key_size_bytes + 1)),
        );
        let err =
            validate_key_size_limits(&big, &[make_ks("pk", KeyType::Hash)], &limits).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: \
             Size of hashkey has exceeded the maximum size limit of2048 bytes"
        );

        let mut empty = Item::new();
        empty.insert("pk".to_owned(), AttributeValue::S(String::new()));
        assert!(
            validate_key_size_limits(&empty, &[make_ks("pk", KeyType::Hash)], &limits).is_ok(),
            "size-only check must ignore empty key values"
        );
    }

    #[test]
    fn validate_key_size_limits_range_message_matches_amazon_dynamodb() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert(
            "sk".to_owned(),
            AttributeValue::S("b".repeat(limits.max_sort_key_size_bytes + 1)),
        );
        let err =
            validate_key_size_limits(&item, &[make_ks("sk", KeyType::Range)], &limits).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: \
             Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
        );
    }

    #[test]
    fn validate_key_not_empty_rejects_empty_but_ignores_oversized() {
        // Empty-only helper: rejects an empty key value, but a merely-oversized
        // (non-empty) key passes (size is enforced separately).
        let limits = LimitsConfig::default();
        let mut empty = Item::new();
        empty.insert("pk".to_owned(), AttributeValue::S(String::new()));
        assert!(validate_key_not_empty(&empty, &[make_ks("pk", KeyType::Hash)]).is_err());

        let mut big = Item::new();
        big.insert(
            "pk".to_owned(),
            AttributeValue::S("a".repeat(limits.max_partition_key_size_bytes + 1)),
        );
        assert!(
            validate_key_not_empty(&big, &[make_ks("pk", KeyType::Hash)]).is_ok(),
            "empty-only check must ignore oversized (non-empty) key values"
        );
    }

    #[test]
    fn validate_key_sizes_hash_message_matches_amazon_dynamodb() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert(
            "pk".to_owned(),
            AttributeValue::S("a".repeat(limits.max_partition_key_size_bytes + 1)),
        );
        let err = validate_key_sizes(&item, &[make_ks("pk", KeyType::Hash)], &limits).unwrap_err();
        // Exact wording, including Amazon DynamoDB's missing space before the size.
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: \
             Size of hashkey has exceeded the maximum size limit of2048 bytes"
        );
    }

    #[test]
    fn validate_key_sizes_range_message_matches_amazon_dynamodb() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert(
            "sk".to_owned(),
            AttributeValue::S("b".repeat(limits.max_sort_key_size_bytes + 1)),
        );
        let err = validate_key_sizes(&item, &[make_ks("sk", KeyType::Range)], &limits).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: \
             Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
        );
    }

    #[test]
    fn validate_key_only_rejects_empty_binary_key() {
        let mut key = Item::new();
        key.insert("pk".to_owned(), AttributeValue::B(Vec::new()));
        let err = validate_key_only(
            &key,
            &[make_ks("pk", KeyType::Hash)],
            &[make_ad("pk", ScalarAttributeType::B)],
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("empty binary value"), "got: {msg}");
        assert!(msg.contains("Key: pk"), "got: {msg}");
    }

    #[test]
    fn validate_key_only_rejects_empty_string_key() {
        let mut key = Item::new();
        key.insert("pk".to_owned(), AttributeValue::S(String::new()));
        let err = validate_key_only(
            &key,
            &[make_ks("pk", KeyType::Hash)],
            &[make_ad("pk", ScalarAttributeType::S)],
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("empty string value"), "got: {msg}");
        assert!(msg.contains("Key: pk"), "got: {msg}");
    }

    #[test]
    fn validate_key_only_accepts_non_empty_binary_key() {
        let mut key = Item::new();
        key.insert("pk".to_owned(), AttributeValue::B(vec![0xff]));
        assert!(
            validate_key_only(
                &key,
                &[make_ks("pk", KeyType::Hash)],
                &[make_ad("pk", ScalarAttributeType::B)],
            )
            .is_ok()
        );
    }

    fn update_input_no_directives() -> UpdateItemInput {
        UpdateItemInput {
            table_name: "TestTable".to_owned(),
            key: {
                let mut k = Item::new();
                k.insert("pk".to_owned(), AttributeValue::S("p".to_owned()));
                k
            },
            update_expression: None,
            condition_expression: None,
            expression_attribute_names: None,
            expression_attribute_values: None,
            return_values: ReturnValues::None,
            expected: None,
            conditional_operator: None,
            attribute_updates: None,
            return_values_on_condition_check_failure: Default::default(),
            return_consumed_capacity: Default::default(),
            return_item_collection_metrics: Default::default(),
        }
    }

    #[test]
    fn update_item_no_update_expression_or_attribute_updates_accepted() {
        // DynamoDB treats UpdateItem with only TableName + Key as a no-op
        // upsert. Validation must not reject it.
        let limits = LimitsConfig::default();
        let key_schema = vec![make_ks("pk", KeyType::Hash)];
        let attr_defs = vec![make_ad("pk", ScalarAttributeType::S)];
        let input = update_input_no_directives();
        assert!(validate_update_item(&input, &limits, &key_schema, &attr_defs).is_ok());
    }

    #[test]
    fn update_item_empty_attribute_updates_map_accepted() {
        // An empty AttributeUpdates map is equivalent to no directives.
        let limits = LimitsConfig::default();
        let key_schema = vec![make_ks("pk", KeyType::Hash)];
        let attr_defs = vec![make_ad("pk", ScalarAttributeType::S)];
        let mut input = update_input_no_directives();
        input.attribute_updates = Some(std::collections::HashMap::new());
        assert!(validate_update_item(&input, &limits, &key_schema, &attr_defs).is_ok());
    }

    #[test]
    fn update_item_empty_string_update_expression_passes_validation() {
        // Validation must let Some("") through so the engine's tokenize_for
        // produces the DynamoDB-compatible "The expression can not be empty;"
        // message. PR #24 (ef8b94f) protects this routing; we keep it.
        let limits = LimitsConfig::default();
        let key_schema = vec![make_ks("pk", KeyType::Hash)];
        let attr_defs = vec![make_ad("pk", ScalarAttributeType::S)];
        let mut input = update_input_no_directives();
        input.update_expression = Some(String::new());
        assert!(validate_update_item(&input, &limits, &key_schema, &attr_defs).is_ok());
    }

    #[test]
    fn update_item_rejects_bad_number_in_attribute_updates() {
        // Legacy AttributeUpdates path: bare numeric-value message, no
        // ExpressionAttributeValues wrapper (matches real DynamoDB).
        let limits = LimitsConfig::default();
        let key_schema = vec![make_ks("pk", KeyType::Hash)];
        let attr_defs = vec![make_ad("pk", ScalarAttributeType::S)];
        let mut input = update_input_no_directives();
        let mut updates = std::collections::HashMap::new();
        updates.insert(
            "bad".to_owned(),
            crate::types::AttributeValueUpdate {
                value: Some(AttributeValue::N("not_a_num".to_owned())),
                action: "PUT".to_owned(),
            },
        );
        input.attribute_updates = Some(updates);
        let err = validate_update_item(&input, &limits, &key_schema, &attr_defs).unwrap_err();
        assert_eq!(
            err.to_string(),
            "The parameter cannot be converted to a numeric value: not_a_num"
        );
    }

    fn nested_map(depth: usize) -> AttributeValue {
        let mut leaf = AttributeValue::S("leaf".to_owned());
        for _ in 0..depth {
            let mut m = std::collections::BTreeMap::new();
            m.insert("a".to_owned(), leaf);
            leaf = AttributeValue::M(m);
        }
        leaf
    }

    fn nested_list(depth: usize) -> AttributeValue {
        let mut leaf = AttributeValue::S("leaf".to_owned());
        for _ in 0..depth {
            leaf = AttributeValue::L(vec![leaf]);
        }
        leaf
    }

    #[test]
    fn nesting_depth_at_limit_accepted() {
        // 31 wrappers + leaf = 32 total levels, DynamoDB's hard cap.
        let mut item = Item::new();
        item.insert("deep".to_owned(), nested_map(MAX_ITEM_NESTING_DEPTH - 1));
        validate_item_nesting_depth(&item).expect("32 total levels must be accepted");
    }

    #[test]
    fn nesting_depth_one_over_limit_rejected_for_map() {
        let mut item = Item::new();
        item.insert("deep".to_owned(), nested_map(MAX_ITEM_NESTING_DEPTH));
        let err = validate_item_nesting_depth(&item).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn nesting_depth_one_over_limit_rejected_for_list() {
        let mut item = Item::new();
        item.insert("deep".to_owned(), nested_list(MAX_ITEM_NESTING_DEPTH));
        let err = validate_item_nesting_depth(&item).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn nesting_depth_mixed_map_and_list_counted_together() {
        let mut leaf = AttributeValue::S("leaf".to_owned());
        for i in 0..MAX_ITEM_NESTING_DEPTH {
            leaf = if i % 2 == 0 {
                AttributeValue::L(vec![leaf])
            } else {
                let mut m = std::collections::BTreeMap::new();
                m.insert("a".to_owned(), leaf);
                AttributeValue::M(m)
            };
        }
        let mut item = Item::new();
        item.insert("deep".to_owned(), leaf);
        let err = validate_item_nesting_depth(&item).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn nesting_depth_attribute_values_iterator_at_limit_accepted() {
        let v = nested_map(MAX_ITEM_NESTING_DEPTH - 1);
        validate_attribute_values_nesting_depth(std::iter::once(&v))
            .expect("32 total levels via iterator must be accepted");
    }

    #[test]
    fn nesting_depth_attribute_values_iterator_one_over_rejected() {
        let v = nested_map(MAX_ITEM_NESTING_DEPTH);
        let err = validate_attribute_values_nesting_depth(std::iter::once(&v)).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn nesting_depth_visits_all_top_level_attributes() {
        // Only one of three top-level attributes is over the limit. The
        // recursion must inspect every attribute and reject.
        let mut item = Item::new();
        item.insert("shallow_a".to_owned(), AttributeValue::S("a".to_owned()));
        item.insert("deep".to_owned(), nested_map(MAX_ITEM_NESTING_DEPTH));
        item.insert("shallow_b".to_owned(), AttributeValue::N("42".to_owned()));
        let err = validate_item_nesting_depth(&item).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn nesting_depth_visits_all_map_children() {
        // A wide Map: many children, only one is over the limit.
        let mut wide = std::collections::BTreeMap::new();
        wide.insert("a".to_owned(), AttributeValue::S("x".to_owned()));
        wide.insert("b".to_owned(), nested_map(MAX_ITEM_NESTING_DEPTH - 1));
        wide.insert("c".to_owned(), nested_map(MAX_ITEM_NESTING_DEPTH));
        wide.insert("d".to_owned(), AttributeValue::N("1".to_owned()));
        let mut item = Item::new();
        item.insert("wide".to_owned(), AttributeValue::M(wide));
        let err = validate_item_nesting_depth(&item).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn nesting_depth_visits_all_list_elements() {
        // A wide List: many elements, only one element is over the limit.
        let wide = vec![
            AttributeValue::S("x".to_owned()),
            nested_map(MAX_ITEM_NESTING_DEPTH - 1),
            AttributeValue::Bool(true),
            nested_map(MAX_ITEM_NESTING_DEPTH),
            AttributeValue::N("3".to_owned()),
        ];
        let mut item = Item::new();
        item.insert("wide".to_owned(), AttributeValue::L(wide));
        let err = validate_item_nesting_depth(&item).unwrap_err();
        assert!(
            err.to_string()
                .contains("Nesting Levels have exceeded supported limits"),
            "unexpected error: {err}"
        );
    }

    fn idx<'a>(name: &'a str, attr: &'a str) -> (String, Vec<KeySchemaElement>) {
        (name.to_owned(), vec![make_ks(attr, KeyType::Hash)])
    }

    #[test]
    fn index_key_type_mismatch_names_alphabetically_first_index() {
        // lsi1sk keys both gsi1 and lsi1; declared S but written as N.
        let owned = [idx("lsi1", "lsi1sk"), idx("gsi1", "lsi1sk")];
        let refs: Vec<IndexKeyRef<'_>> = owned
            .iter()
            .map(|(n, ks)| IndexKeyRef {
                index_name: n,
                key_schema: ks,
            })
            .collect();
        let attr_defs = vec![make_ad("lsi1sk", ScalarAttributeType::S)];
        let mut item = Item::new();
        item.insert("lsi1sk".to_owned(), AttributeValue::N("5".to_owned()));

        let err = validate_index_key_types(&item, &refs, &attr_defs).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: Type mismatch for Index Key lsi1sk Expected: S Actual: N IndexName: gsi1"
        );
    }

    #[test]
    fn select_projection_incompatible_messages() {
        let cases = [
            (Select::AllAttributes, "ALL_ATTRIBUTES"),
            (Select::AllProjectedAttributes, "ALL_PROJECTED_ATTRIBUTES"),
            (Select::Count, "only the Count"),
        ];
        for (select, what) in cases {
            let body =
                format!("Cannot specify the ProjectionExpression when choosing to get {what}");
            let err = validate_select_projection(Some(select), true, false, true).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("1 validation error detected: {body}")
            );
        }
    }

    #[test]
    fn select_specific_attributes_requires_projection() {
        // No projection and no AttributesToGet -> rejected.
        let err = validate_select_projection(Some(Select::SpecificAttributes), false, false, false)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression \
             when choosing to get SPECIFIC_ATTRIBUTES"
        );
        let err = validate_select_projection(Some(Select::SpecificAttributes), false, false, true)
            .unwrap_err();
        assert!(err.to_string().starts_with("1 validation error detected: "));
        // A projection satisfies it.
        assert!(
            validate_select_projection(Some(Select::SpecificAttributes), true, false, false)
                .is_ok()
        );
        // Legacy AttributesToGet satisfies it.
        assert!(
            validate_select_projection(Some(Select::SpecificAttributes), false, true, false)
                .is_ok()
        );
    }

    #[test]
    fn select_all_projected_requires_index() {
        let err =
            validate_select_projection(Some(Select::AllProjectedAttributes), false, false, false)
                .unwrap_err();
        assert_eq!(
            err.to_string(),
            "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"
        );
        assert!(
            validate_select_projection(Some(Select::AllProjectedAttributes), false, false, true)
                .is_ok()
        );
    }

    #[test]
    fn index_key_non_scalar_reports_actual_l() {
        let owned = [idx("gsi1", "lsi1sk")];
        let refs: Vec<IndexKeyRef<'_>> = owned
            .iter()
            .map(|(n, ks)| IndexKeyRef {
                index_name: n,
                key_schema: ks,
            })
            .collect();
        let attr_defs = vec![make_ad("lsi1sk", ScalarAttributeType::S)];
        let mut item = Item::new();
        item.insert("lsi1sk".to_owned(), AttributeValue::L(vec![]));
        let err = validate_index_key_types(&item, &refs, &attr_defs).unwrap_err();
        assert!(err.to_string().contains("Actual: L"), "got: {err}");
    }

    #[test]
    fn index_key_empty_messages_by_context() {
        let owned = [idx("gsi1", "lsi1sk")];
        let refs: Vec<IndexKeyRef<'_>> = owned
            .iter()
            .map(|(n, ks)| IndexKeyRef {
                index_name: n,
                key_schema: ks,
            })
            .collect();
        let mut item = Item::new();
        item.insert("lsi1sk".to_owned(), AttributeValue::S(String::new()));

        let put_err = validate_index_key_not_empty(&item, &refs, SecondaryIndexEmptyContext::Item)
            .unwrap_err();
        assert_eq!(
            put_err.to_string(),
            "One or more parameter values are not valid. A value specified for a secondary index key is not supported. \
             The AttributeValue for a key attribute cannot contain an empty string value. IndexName: gsi1, IndexKey: lsi1sk"
        );

        let upd_err = validate_index_key_not_empty(
            &item,
            &refs,
            SecondaryIndexEmptyContext::UpdateExpression,
        )
        .unwrap_err();
        assert_eq!(
            upd_err.to_string(),
            "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. \
             The AttributeValue for a key attribute cannot contain an empty string value."
        );
    }

    #[test]
    fn valid_index_key_passes() {
        let owned = [idx("gsi1", "lsi1sk")];
        let refs: Vec<IndexKeyRef<'_>> = owned
            .iter()
            .map(|(n, ks)| IndexKeyRef {
                index_name: n,
                key_schema: ks,
            })
            .collect();
        let attr_defs = vec![make_ad("lsi1sk", ScalarAttributeType::S)];
        let mut item = Item::new();
        item.insert("lsi1sk".to_owned(), AttributeValue::S("ok".to_owned()));
        assert!(validate_index_keys(&item, &refs, &attr_defs).is_ok());
    }

    #[test]
    fn select_projection_rule_precedes_index_rule() {
        // ALL_PROJECTED_ATTRIBUTES + ProjectionExpression + no IndexName: the
        // ProjectionExpression rule is reported, not the IndexName one.
        let err =
            validate_select_projection(Some(Select::AllProjectedAttributes), true, false, false)
                .unwrap_err();
        assert!(
            err.to_string().contains("ALL_PROJECTED_ATTRIBUTES")
                && err
                    .to_string()
                    .contains("Cannot specify the ProjectionExpression"),
            "got: {err}"
        );
    }

    #[test]
    fn gsi_include_projection_requires_non_key_attributes() {
        use crate::types::{GsiInput, Projection, ProjectionType};
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsipk", ScalarAttributeType::S),
            ],
        );
        let gsi = |non_key: Option<Vec<String>>| GsiInput {
            index_name: "gsi_inc".to_owned(),
            key_schema: vec![make_ks("gsipk", KeyType::Hash)],
            projection: Projection {
                projection_type: ProjectionType::Include,
                non_key_attributes: non_key,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        };

        input.global_secondary_indexes = Some(vec![gsi(None)]);
        let err = validate_create_table(&input, &LimitsConfig::default()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
        );

        // Empty NonKeyAttributes is also rejected.
        input.global_secondary_indexes = Some(vec![gsi(Some(vec![]))]);
        assert!(validate_create_table(&input, &LimitsConfig::default()).is_err());

        // A non-empty NonKeyAttributes list is accepted.
        input.global_secondary_indexes = Some(vec![gsi(Some(vec!["extra".to_owned()]))]);
        assert!(validate_create_table(&input, &LimitsConfig::default()).is_ok());
    }

    #[test]
    fn keys_only_and_all_projections_reject_non_key_attributes() {
        use crate::types::{GsiInput, LsiInput, Projection, ProjectionType};

        // GSI cases: table keyed on `pk`, GSI keyed on `gsipk`.
        let gsi_input = |ptype: ProjectionType, non_key: Option<Vec<String>>| {
            let mut input = base_input(
                vec![make_ks("pk", KeyType::Hash)],
                vec![
                    make_ad("pk", ScalarAttributeType::S),
                    make_ad("gsipk", ScalarAttributeType::S),
                ],
            );
            input.global_secondary_indexes = Some(vec![GsiInput {
                index_name: "gsi1".to_owned(),
                key_schema: vec![make_ks("gsipk", KeyType::Hash)],
                projection: Projection {
                    projection_type: ptype,
                    non_key_attributes: non_key,
                },
                provisioned_throughput: None,
                warm_throughput: None,
            }]);
            input
        };

        // LSI case: table keyed on `pk`+`sk`, LSI alternate sort key `lsisk`.
        let lsi_input = |ptype: ProjectionType, non_key: Option<Vec<String>>| {
            let mut input = base_input(
                vec![make_ks("pk", KeyType::Hash), make_ks("sk", KeyType::Range)],
                vec![
                    make_ad("pk", ScalarAttributeType::S),
                    make_ad("sk", ScalarAttributeType::S),
                    make_ad("lsisk", ScalarAttributeType::S),
                ],
            );
            input.local_secondary_indexes = Some(vec![LsiInput {
                index_name: "lsi1".to_owned(),
                key_schema: vec![
                    make_ks("pk", KeyType::Hash),
                    make_ks("lsisk", KeyType::Range),
                ],
                projection: Projection {
                    projection_type: ptype,
                    non_key_attributes: non_key,
                },
            }]);
            input
        };

        // GSI KEYS_ONLY + NonKeyAttributes -> rejected.
        let err = validate_create_table(
            &gsi_input(ProjectionType::KeysOnly, Some(vec!["x".to_owned()])),
            &LimitsConfig::default(),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"
        );

        // GSI ALL + NonKeyAttributes -> rejected.
        let err = validate_create_table(
            &gsi_input(ProjectionType::All, Some(vec!["x".to_owned()])),
            &LimitsConfig::default(),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: ProjectionType is ALL, but NonKeyAttributes is specified"
        );

        // LSI KEYS_ONLY + NonKeyAttributes -> rejected.
        let err = validate_create_table(
            &lsi_input(ProjectionType::KeysOnly, Some(vec!["x".to_owned()])),
            &LimitsConfig::default(),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"
        );

        // KEYS_ONLY / ALL without NonKeyAttributes are accepted.
        assert!(
            validate_create_table(
                &gsi_input(ProjectionType::KeysOnly, None),
                &LimitsConfig::default()
            )
            .is_ok()
        );
        assert!(
            validate_create_table(
                &gsi_input(ProjectionType::All, Some(vec![])),
                &LimitsConfig::default()
            )
            .is_ok()
        );
    }

    #[test]
    fn stream_disabled_with_view_type_is_rejected() {
        use crate::types::{StreamSpecification, StreamViewType};
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![make_ad("pk", ScalarAttributeType::S)],
        );
        input.stream_specification = Some(StreamSpecification {
            stream_enabled: false,
            stream_view_type: Some(StreamViewType::NewAndOldImages),
        });
        let err = validate_create_table(&input, &LimitsConfig::default()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: Table is being created with a stream disabled, UpdateViewType should not be specified"
        );

        // Disabled with no view type is fine.
        input.stream_specification = Some(StreamSpecification {
            stream_enabled: false,
            stream_view_type: None,
        });
        assert!(validate_create_table(&input, &LimitsConfig::default()).is_ok());

        // Enabled with a view type is fine.
        input.stream_specification = Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewImage),
        });
        assert!(validate_create_table(&input, &LimitsConfig::default()).is_ok());

        // Enabled without a view type is refused (measured 2026-10-24).
        input.stream_specification = Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: None,
        });
        let err = validate_create_table(&input, &LimitsConfig::default()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: Table is being created with a stream enabled, UpdateViewType is required"
        );
    }

    #[test]
    fn test_expression_param_mixing_lists_present_params_in_order() {
        let err = validate_no_expression_param_mixing(
            &[
                ("AttributesToGet", true),
                ("ScanFilter", true),
                ("ConditionalOperator", true),
            ],
            &[("ProjectionExpression", true), ("FilterExpression", true)],
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet, ScanFilter, ConditionalOperator} \
             Expression parameters: {ProjectionExpression, FilterExpression}"
        );
    }

    #[test]
    fn test_expression_param_mixing_skips_absent_params() {
        let err = validate_no_expression_param_mixing(
            &[("ScanFilter", false), ("ConditionalOperator", true)],
            &[("ProjectionExpression", false), ("FilterExpression", true)],
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {ConditionalOperator} \
             Expression parameters: {FilterExpression}"
        );
    }

    #[test]
    fn test_expression_param_mixing_allows_one_side_only() {
        assert!(
            validate_no_expression_param_mixing(
                &[("ScanFilter", true), ("ConditionalOperator", true)],
                &[("FilterExpression", false)],
            )
            .is_ok()
        );
        assert!(
            validate_no_expression_param_mixing(
                &[("ScanFilter", false)],
                &[("FilterExpression", true), ("ProjectionExpression", true)],
            )
            .is_ok()
        );
        assert!(validate_no_expression_param_mixing(&[], &[]).is_ok());
    }

    #[test]
    fn test_conditional_operator_requires_conditions() {
        let err = validate_conditional_operator_usage(true, 0).unwrap_err();
        assert_eq!(
            err.to_string(),
            "ConditionalOperator cannot be used without Filter or Expected"
        );

        let err = validate_conditional_operator_usage(true, 1).unwrap_err();
        assert_eq!(
            err.to_string(),
            "ConditionalOperator can only be used when Filter or Expected has two or more elements"
        );

        assert!(validate_conditional_operator_usage(true, 2).is_ok());
        assert!(validate_conditional_operator_usage(true, 5).is_ok());
    }

    #[test]
    fn test_conditional_operator_absent_is_ok() {
        assert!(validate_conditional_operator_usage(false, 0).is_ok());
        assert!(validate_conditional_operator_usage(false, 1).is_ok());
    }
}

#[cfg(test)]
mod update_size_tests {
    //! Direct unit tests for the `UpdateItem` statement sizer. The rule is the
    //! one measured against the service in us-east-1 on 2026-12-09, 2026-12-10
    //! and 2026-12-12, exercised end to end by `tests/test_item_size_at_limit.py`.
    //! These assert it at the function boundary so a developer can run them
    //! with `cargo test` and no server.

    use super::{
        ITEM_SIZE_TO_UPDATE_EXCEEDED, update_statement_size, validate_update_item_size,
        validate_update_statement_size,
    };
    use crate::expression::{ExpressionMaps, UpdateAction, parse_update, tokenize};
    use crate::types::{AttributeValue, Item};

    fn s(v: &str) -> AttributeValue {
        AttributeValue::S(v.to_owned())
    }

    fn n(v: &str) -> AttributeValue {
        AttributeValue::N(v.to_owned())
    }

    /// Parse an update expression into actions plus a maps table whose names
    /// and values are keyed as the parser keys them (without the `#` or `:`).
    fn build(
        expr: &str,
        names: &[(&str, &str)],
        values: &[(&str, AttributeValue)],
    ) -> (Vec<UpdateAction>, ExpressionMaps) {
        let actions = parse_update(&tokenize(expr).unwrap()).unwrap();
        let names = names
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let values = values
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        (actions, ExpressionMaps::new(names, values))
    }

    /// (expression, names, values, statement bytes)
    type Row<'a> = (
        &'a str,
        Vec<(&'a str, &'a str)>,
        Vec<(&'a str, AttributeValue)>,
        usize,
    );

    #[test]
    fn the_statement_counts_target_names_and_values_given() {
        let wxyz = || s("wxyz");
        let n38 = "12345678901234567890123456789012345678";
        let rows: Vec<Row> = vec![
            ("SET p = :v", vec![], vec![("v", wxyz())], 5),
            (
                "SET a = :v, b = :w",
                vec![],
                vec![("v", wxyz()), ("w", s("y"))],
                7,
            ),
            ("SET m.a = :v", vec![], vec![("v", wxyz())], 6),
            ("SET p[1] = :v", vec![], vec![("v", wxyz())], 5),
            ("SET #ten = :v", vec![("ten", "p")], vec![("v", wxyz())], 5),
            ("SET a.a = :v", vec![], vec![("v", wxyz())], 5),
            ("SET m.k.m = :v", vec![], vec![("v", wxyz())], 6),
            (
                "SET #n.#m = :v",
                vec![("n", "p"), ("m", "p")],
                vec![("v", wxyz())],
                5,
            ),
            (
                "SET p = if_not_exists(qqqqqqqqqq, :v)",
                vec![],
                vec![("v", wxyz())],
                5,
            ),
            (
                "SET c = if_not_exists(c, :v), d = if_not_exists(d, :v)",
                vec![],
                vec![("v", wxyz())],
                10,
            ),
            (
                "SET p = list_append(if_not_exists(p, :e), :v)",
                vec![],
                vec![
                    ("e", AttributeValue::L(vec![])),
                    ("v", AttributeValue::L(vec![wxyz()])),
                ],
                12,
            ),
            (
                "SET n = :x - :y",
                vec![],
                vec![("x", n("99")), ("y", n("1"))],
                5,
            ),
            ("SET n = n + :one", vec![], vec![("one", n("1"))], 3),
            ("SET p = q", vec![], vec![], 1),
            ("ADD n :n", vec![], vec![("n", n(n38))], 21),
            ("REMOVE pppppppppp", vec![], vec![], 0),
            (
                "SET p = :v REMOVE q DELETE s :e",
                vec![],
                vec![
                    ("v", wxyz()),
                    ("e", AttributeValue::SS(["abc".to_owned()].into())),
                ],
                5,
            ),
        ];
        for (expr, names, values, expected) in rows {
            let (actions, maps) = build(expr, &names, &values);
            assert_eq!(
                update_statement_size(&actions, &maps).unwrap(),
                expected,
                "{expr}"
            );
        }
    }

    /// `SET p = if_not_exists(p, :v)` with a ten-byte `:v`, an 11-byte
    /// statement, on an item that already holds `p` as one byte: the finished
    /// item `{p: "z"}` is 2 bytes.
    fn statement_over_a_small_item() -> (Vec<UpdateAction>, ExpressionMaps, Item) {
        let (actions, maps) = build(
            "SET p = if_not_exists(p, :v)",
            &[],
            &[("v", s("0123456789"))],
        );
        let mut finished = Item::new();
        finished.insert("p".to_owned(), s("z"));
        (actions, maps, finished)
    }

    #[test]
    fn statement_over_the_limit_is_refused_with_the_update_wording() {
        let (actions, maps, finished) = statement_over_a_small_item();
        assert!(validate_update_item_size(&finished, &actions, &maps, 11).is_ok());
        let err = validate_update_item_size(&finished, &actions, &maps, 10).unwrap_err();
        assert_eq!(err.to_string(), ITEM_SIZE_TO_UPDATE_EXCEEDED);
    }

    #[test]
    fn an_oversized_finished_item_is_refused_even_when_the_statement_fits() {
        // REMOVE q counts nothing; the finished item is 11 bytes.
        let (actions, maps) = build("REMOVE q", &[], &[]);
        let mut finished = Item::new();
        finished.insert("p".to_owned(), s("0123456789"));
        assert!(validate_update_item_size(&finished, &actions, &maps, 11).is_ok());
        let err = validate_update_item_size(&finished, &actions, &maps, 10).unwrap_err();
        assert_eq!(err.to_string(), ITEM_SIZE_TO_UPDATE_EXCEEDED);
    }

    #[test]
    fn a_partiql_update_is_sized_by_its_finished_item_alone() {
        // The 11-byte statement above is refused at 10 as an UpdateItem.
        // Translated from a PartiQL UPDATE, only the 2-byte finished item counts.
        let (actions, mut maps, finished) = statement_over_a_small_item();
        maps.finished_item_sizing = true;
        assert!(validate_update_item_size(&finished, &actions, &maps, 2).is_ok());
        let err = validate_update_item_size(&finished, &actions, &maps, 1).unwrap_err();
        assert_eq!(err.to_string(), ITEM_SIZE_TO_UPDATE_EXCEEDED);
    }

    #[test]
    fn a_transacted_update_is_held_to_its_statement_before_the_transaction() {
        let (actions, mut maps, _) = statement_over_a_small_item();
        assert!(validate_update_statement_size(&actions, &maps, 11).is_ok());
        let err = validate_update_statement_size(&actions, &maps, 10).unwrap_err();
        assert_eq!(err.to_string(), ITEM_SIZE_TO_UPDATE_EXCEEDED);
        // A PartiQL UPDATE has no statement figure.
        maps.finished_item_sizing = true;
        assert!(validate_update_statement_size(&actions, &maps, 1).is_ok());
    }
}
