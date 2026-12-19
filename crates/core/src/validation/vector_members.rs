// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member constraints of a vector index: checks `validate_one_vector_index`
//! makes, that `CreateTable` makes before its GSI throughput check, before an
//! empty index list and before the projection count, and that `UpdateTable`
//! makes before its billing and index update rules.

use crate::error::DynamoDbError;

/// The member constraints of each vector index of a `CreateTable` request,
/// at `vectorIndexes.<n>.member` from 1. The service reports them before the
/// throughput check of a provisioned table's GSI (measured 2026-12-09 beside a
/// GSI without throughput), and those of a later index before the projection
/// count of an earlier one (measured 2026-12-15).
pub(super) fn validate_vector_index_member_constraints(
    input: &crate::types::CreateTableInput,
) -> Result<(), DynamoDbError> {
    for (position, vi) in input.vector_indexes.iter().flatten().enumerate() {
        validate_vector_index_members(vi, &format!("vectorIndexes.{}.member", position + 1))?;
    }
    Ok(())
}

/// The member constraints of one vector index at `member_path`: a missing
/// `Projection`, the index name, `Dimensions` below 1 and an empty vector
/// attribute name.
pub(super) fn validate_vector_index_members(
    vi: &crate::types::VectorIndexSpecification,
    member_path: &str,
) -> Result<(), DynamoDbError> {
    validate_vector_index_projection_present(vi, member_path)?;
    super::validate_index_name(&vi.index_name, &format!("{member_path}.indexName"))?;
    validate_vector_index_dimensions_at_least_one(vi, member_path)?;
    validate_vector_attribute_named(vi)
}

pub(super) fn validate_vector_index_projection_present(
    vi: &crate::types::VectorIndexSpecification,
    member_path: &str,
) -> Result<(), DynamoDbError> {
    // Projection is required by the service. Reported with the service's own
    // message, which numbers the offending list element from 1, not 0. Measured
    // on 2026-08-06 by bypassing botocore's client-side check so the request
    // reached the service:
    //   Value null at 'vectorIndexes.1.member.projection' failed to satisfy
    //   constraint: Member must not be null
    // and re-measured on the update path 2026-08-24:
    //   Value null at 'vectorIndexUpdates.1.member.create.projection' ...
    if vi.projection.is_none() {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value null at \
             '{member_path}.projection' failed to satisfy constraint: \
             Member must not be null"
        )));
    }
    Ok(())
}

pub(super) fn validate_vector_index_dimensions_at_least_one(
    vi: &crate::types::VectorIndexSpecification,
    member_path: &str,
) -> Result<(), DynamoDbError> {
    // The two bounds are reported by DIFFERENT layers with different messages.
    // Dimensions below 1 never reaches the semantic check on the service: the
    // request model rejects it first, with the smithy-style single-fault
    // message. Measured 2026-08-24 in us-east-1 with botocore's client-side
    // validation disabled so Dimensions=0 reached the service:
    //   1 validation error detected: Value '0' at
    //   'vectorIndexes.1.member.dimensions' failed to satisfy constraint:
    //   Member must have value greater than or equal to 1
    if vi.dimensions < 1 {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{}' at \
             '{member_path}.dimensions' failed to satisfy constraint: \
             Member must have value greater than or equal to 1",
            vi.dimensions
        )));
    }
    Ok(())
}

pub(super) fn validate_vector_attribute_named(
    vi: &crate::types::VectorIndexSpecification,
) -> Result<(), DynamoDbError> {
    if vi.vector_attribute.attribute_name.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "VectorAttribute.AttributeName must not be empty".to_owned(),
        ));
    }
    Ok(())
}
