// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TagResource`, `UntagResource`, and `ListTagsOfResource` operation handlers.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    ListTagsOfResourceInput, ListTagsOfResourceOutput, TagResourceInput, UntagResourceInput,
};
use serde_json::Value;

use crate::OperationContext;
use crate::sanitize_storage_error;
use crate::serialize_output;

/// True for a table ARN naming a backup, export, or import. The service reports
/// these as not a `DynamoDB` resource ARN on a tag operation (measured live).
fn tag_subresource_not_dynamodb_resource(resource: &str) -> bool {
    resource
        .strip_prefix("table/")
        .is_some_and(|tail| matches!(tail.split('/').nth(1), Some("backup" | "export" | "import")))
}

/// True for a `table/...` resource whose sub-resource is anything other than a
/// stream (an index or an unknown kind; a backup, export or import is refused
/// earlier by `tag_subresource_not_dynamodb_resource`). Tags are accepted only
/// on a table or a stream.
fn tag_subresource_not_table_or_stream(resource: &str) -> bool {
    let Some(tail) = resource.strip_prefix("table/") else {
        return false;
    };
    let mut segs = tail.split('/');
    let _table = segs.next();
    !matches!(segs.next(), None | Some("") | Some("stream"))
}

/// True for a `table/<name>/stream/<label>` resource.
fn tag_subresource_is_stream(resource: &str) -> bool {
    resource
        .strip_prefix("table/")
        .is_some_and(|tail| tail.split('/').nth(1) == Some("stream"))
}

/// The refusal for a tag operation's ARN whose partition, service or region is
/// not this deployment's, or `None` when all three are. The rule is
/// [`extenddb_core::arn::ArnFields::in_deployment`], the predicate the server's
/// `StreamArn` scope check uses.
///
/// A stream ARN with another partition, service or region reaches this point
/// for an authorized principal (the server authorizes a tag operation's stream
/// ARN as sent, and refuses another account before authorization). The service
/// answers "Invalid StreamArn" here (measured live 2026-10-23,
/// ListTagsOfResource and TagResource for an admin and for a principal with
/// Allow * plus a Deny on the canonical ARN). The service's table message
/// differs (measured live).
fn deployment_scope_error(
    fields: &extenddb_core::arn::ArnFields<'_>,
    arn: &str,
    region: &str,
) -> Option<DynamoDbError> {
    if fields.in_deployment(region) {
        return None;
    }
    if tag_subresource_is_stream(fields.resource) {
        return Some(DynamoDbError::ValidationException(
            "Invalid StreamArn".to_owned(),
        ));
    }
    Some(DynamoDbError::ValidationException(format!(
        "Invalid TableArn: Invalid ResourceArn provided as input {arn}"
    )))
}

/// Extract the table name from a `DynamoDB` table ARN, using the one shared
/// resource parser ([`extenddb_core::arn::fields`]) so this layer splits an ARN
/// the same way authorization and the engine stream resolver do.
///
/// Expected format: `arn:aws:dynamodb:{region}:{account}:table/{name}[/...]`
fn extract_table_name_from_arn(arn: &str) -> Option<&str> {
    let resource = extenddb_core::arn::fields(arn)?.resource;
    let table_name = resource.strip_prefix("table/")?;
    // Strip any sub-resource (e.g. /index/foo, /stream/label).
    Some(table_name.split('/').next().unwrap_or(table_name))
}

/// Validate that the ARN refers to an existing table owned by the caller.
///
/// The error classes and messages below match `DynamoDB`, verified against the
/// service:
///
/// | Input | Result |
/// |---|---|
/// | Does not start with `arn:` | `ValidationException` (ARNs must start with `arn:`) |
/// | `DynamoDB` ARN whose resource is not a table | `ValidationException` (not a `DynamoDB` resource arn) |
/// | Non-`DynamoDB`-service ARN whose resource is not a table | `AccessDeniedException` |
/// | Table ARN naming a backup, export, or import | `ValidationException` (not a `DynamoDB` resource arn) |
/// | Table ARN naming an index or other sub-resource | `ValidationException` (only table or stream is accepted) |
/// | Account differs from the caller's | `AccessDeniedException` |
/// | `request_checks` fails (a tag key or value with U+0000) | its error; ahead of the existence check, and for a table ARN also ahead of the scope check |
/// | Table ARN with a different partition, service, or region | `ValidationException` (invalid `TableArn`) |
/// | Stream ARN with a different partition, service, or region | `ValidationException` (`Invalid StreamArn`) |
/// | Table does not exist | `ResourceNotFoundException` |
///
/// Account is checked before the partition, service, and region, matching the
/// service: a cross-account ARN is denied without revealing whether its other
/// fields are valid. For a table ARN, a no-permissions principal is denied by
/// authorization before this runs; the partition, service, region, and
/// existence errors therefore surface only for an authorized principal.
///
/// `request_checks` runs after the account check and before the existence
/// check, where the service checks the tags (measured 2026-12-01,
/// us-east-1). For a table ARN it also runs before the partition, service and
/// region checks; a stream ARN gets those checks first.
async fn validate_resource_arn(
    arn: &str,
    ctx: &OperationContext,
    request_checks: impl FnOnce() -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    if !arn.starts_with("arn:") {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: ARNs must start with 'arn:': {arn}"
        )));
    }

    // A string that is not shaped like an ARN (fewer than the five
    // colon-separated fields) is denied rather than reported as malformed.
    let Some(fields) = extenddb_core::arn::fields(arn) else {
        return Err(DynamoDbError::AccessDeniedException(
            "Access is denied".to_owned(),
        ));
    };
    let resource = fields.resource;

    if !resource.starts_with("table/") {
        // A DynamoDB ARN whose resource is not a table (a bare index, an
        // export, and so on) is reported as not a DynamoDB resource. An ARN for
        // another service is denied rather than reported as malformed, as the
        // service does.
        if fields.service == "dynamodb" {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Provided Arn is not a DynamoDB resource arn: {arn}"
            )));
        }
        return Err(DynamoDbError::AccessDeniedException(
            "Access is denied".to_owned(),
        ));
    }

    if tag_subresource_not_dynamodb_resource(resource) {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: \
             Provided Arn is not a DynamoDB resource arn: {arn}"
        )));
    }

    // Tags are accepted only on a table or a stream; an index or other
    // sub-resource is rejected.
    if tag_subresource_not_table_or_stream(resource) {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Invalid resource arn \
             provided, only table or stream is accepted. Provided resource arn: {arn}"
        )));
    }

    if fields.account != ctx.account_id.as_ref() {
        return Err(DynamoDbError::AccessDeniedException(
            "Access is denied".to_owned(),
        ));
    }

    // A stream ARN outside this deployment is refused before the tags, a
    // table ARN after them.
    let scope_error = deployment_scope_error(&fields, arn, &ctx.region);
    if tag_subresource_is_stream(resource) {
        if let Some(err) = scope_error {
            return Err(err);
        }
        request_checks()?;
    } else {
        request_checks()?;
        if let Some(err) = scope_error {
            return Err(err);
        }
    }

    let table_name = extract_table_name_from_arn(arn).ok_or_else(|| {
        DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: \
             Provided Arn is not a DynamoDB resource arn: {arn}"
        ))
    })?;

    // Verify the table exists via table_key_info (lightweight check).
    ctx.storage
        .table_key_info(&ctx.account_id, table_name)
        .await
        .map_err(|e| match e {
            extenddb_storage::error::StorageError::TableNotFound(_) => {
                DynamoDbError::ResourceNotFoundException(format!(
                    "Requested resource not found: ResourceArn: {arn} not found"
                ))
            }
            other => sanitize_storage_error(other),
        })?;

    Ok(())
}

/// Reject a tag key that contains U+0000, with the service's message
/// (measured 2026-11-24 on DynamoDB; the raw character is echoed). PostgreSQL
/// cannot bind U+0000 in a TEXT parameter, so without this check TagResource
/// and UntagResource answer 500 there; SQLite accepted it. The service answers
/// ValidationException to both operations, ahead of the existence check, and
/// for a table ARN ahead of the partition, service and region checks (see
/// [`validate_resource_arn`]).
fn reject_nul_tag_key(key: &str) -> Result<(), DynamoDbError> {
    if key.contains('\0') {
        return Err(DynamoDbError::ValidationException(format!(
            "The Tag Key provided is invalid, Key: {key}"
        )));
    }
    Ok(())
}

/// Reject a tag value that contains U+0000. See [`reject_nul_tag_key`].
fn reject_nul_tag_value(value: &str) -> Result<(), DynamoDbError> {
    if value.contains('\0') {
        return Err(DynamoDbError::ValidationException(format!(
            "The Tag Value provided is invalid, Value: {value}"
        )));
    }
    Ok(())
}

/// Handle `TagResource` — add or overwrite tags on a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ValidationException` if the resource ARN is empty, or a tag key or
/// value contains U+0000.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_tag_resource(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: TagResourceInput = serde_json::from_value(body).map_err(crate::deserialize_error)?;

    if input.resource_arn.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    validate_resource_arn(&input.resource_arn, ctx, || {
        input.tags.iter().try_for_each(|tag| {
            reject_nul_tag_key(&tag.key)?;
            reject_nul_tag_value(&tag.value)
        })
    })
    .await?;

    ctx.storage
        .tag_resource(&input.resource_arn, &input.tags)
        .await
        .map_err(sanitize_storage_error)?;

    // Drop any cached resource-tag entry so the new tags are visible to
    // ABAC policy evaluation immediately.
    ctx.auth_cache
        .invalidate_resource_tags(&input.resource_arn)
        .await;

    // TagResource returns an empty body on success.
    Ok(Value::Object(serde_json::Map::new()))
}

/// Handle `UntagResource` — remove tags by key from a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ValidationException` if the resource ARN is empty, or a tag key
/// contains U+0000.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_untag_resource(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: UntagResourceInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    if input.resource_arn.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    validate_resource_arn(&input.resource_arn, ctx, || {
        input
            .tag_keys
            .iter()
            .try_for_each(|key| reject_nul_tag_key(key))
    })
    .await?;

    ctx.storage
        .untag_resource(&input.resource_arn, &input.tag_keys)
        .await
        .map_err(sanitize_storage_error)?;

    ctx.auth_cache
        .invalidate_resource_tags(&input.resource_arn)
        .await;

    // UntagResource returns an empty body on success.
    Ok(Value::Object(serde_json::Map::new()))
}

/// Handle `ListTagsOfResource` — list all tags for a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ValidationException` if the resource ARN is empty.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_list_tags_of_resource(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: ListTagsOfResourceInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    if input.resource_arn.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    validate_resource_arn(&input.resource_arn, ctx, || Ok(())).await?;

    let tags = ctx
        .storage
        .list_tags(&input.resource_arn)
        .await
        .map_err(sanitize_storage_error)?;

    let output = ListTagsOfResourceOutput {
        tags,
        next_token: None, // All tags returned in one page.
    };
    serialize_output(&output)
}

#[cfg(test)]
mod tests {
    use super::{
        deployment_scope_error, reject_nul_tag_key, reject_nul_tag_value,
        tag_subresource_not_dynamodb_resource, tag_subresource_not_table_or_stream,
    };
    use extenddb_core::error::DynamoDbError;

    #[test]
    fn nul_tag_key_is_rejected_with_the_service_message() {
        match reject_nul_tag_key("k\u{0}") {
            Err(DynamoDbError::ValidationException(m)) => {
                assert_eq!(m, "The Tag Key provided is invalid, Key: k\u{0}");
            }
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn nul_tag_value_is_rejected_with_the_service_message() {
        match reject_nul_tag_value("v\u{0}") {
            Err(DynamoDbError::ValidationException(m)) => {
                assert_eq!(m, "The Tag Value provided is invalid, Value: v\u{0}");
            }
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn tag_key_and_value_without_nul_are_accepted() {
        assert!(reject_nul_tag_key("Environment").is_ok());
        assert!(reject_nul_tag_value("production").is_ok());
    }

    /// The tag handler refuses exactly the ARNs the shared predicate puts
    /// outside this deployment, the predicate the server's StreamArn scope
    /// check uses (`stream_arn_scope_uses_the_shared_predicate` in
    /// `crates/server/src/authz_resource/stream_scope.rs`), with the
    /// service's message for a stream and for a table.
    #[test]
    fn deployment_scope_uses_the_shared_predicate() {
        const R: &str = "us-east-1";
        let stream =
            "arn:aws:dynamodb:us-east-1:444455556666:table/T/stream/2026-10-20T16:17:40.188";
        let table = "arn:aws:dynamodb:us-east-1:444455556666:table/T";
        for base in [stream, table] {
            for arn in [
                base.to_owned(),
                base.replace("arn:aws:", "arn:aws-cn:"),
                base.replace("arn:aws:", "arn:aws-us-gov:"),
                base.replace(":dynamodb:", ":DynamoDB:"),
                base.replace(":dynamodb:", ":DYNAMODB:"),
                base.replace("us-east-1", "us-west-2"),
                base.replace("us-east-1", "US-EAST-1"),
                base.replace("us-east-1", ""),
            ] {
                let fields = extenddb_core::arn::fields(&arn).unwrap();
                let err = deployment_scope_error(&fields, &arn, R);
                assert_eq!(err.is_none(), fields.in_deployment(R), "{arn}");
                let expected = if base == stream {
                    "Invalid StreamArn".to_owned()
                } else {
                    format!("Invalid TableArn: Invalid ResourceArn provided as input {arn}")
                };
                match err {
                    None => assert_eq!(arn, base, "only the canonical ARN passes"),
                    Some(DynamoDbError::ValidationException(m)) => assert_eq!(m, expected),
                    Some(_) => panic!("{arn}: expected ValidationException"),
                }
            }
        }
    }

    #[test]
    fn tag_subresource_classification() {
        for r in [
            "table/t/backup/01-ab",
            "table/t/export/01-ab",
            "table/t/import/01-ab",
        ] {
            assert!(tag_subresource_not_dynamodb_resource(r), "{r}");
        }
        for r in [
            "table/t",
            "table/t/stream/2026-10-20T16:17:40.188",
            "table/t/index/g",
        ] {
            assert!(!tag_subresource_not_dynamodb_resource(r), "{r}");
        }
        assert!(tag_subresource_not_table_or_stream("table/t/index/g"));
        assert!(!tag_subresource_not_table_or_stream("table/t"));
        assert!(!tag_subresource_not_table_or_stream(
            "table/t/stream/2026-10-20T16:17:40.188"
        ));
    }
}
