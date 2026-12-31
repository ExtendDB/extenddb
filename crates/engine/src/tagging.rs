// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TagResource`, `UntagResource`, and `ListTagsOfResource` operation handlers.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    ListTagsOfResourceInput, ListTagsOfResourceOutput, TableStatus, TagResourceInput,
    UntagResourceInput,
};
use extenddb_core::validation::{
    empty_tag_list, null_tag_list, validate_folded_tag_prefix, validate_stream_tags_member,
    validate_tag_keys, validate_tag_keys_member, validate_tags, validate_tags_member,
};
use serde::Deserialize;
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

/// The table name of a `table/<name>[/<kind>/<id>]` resource, the shape
/// [`validate_arn_shape_and_account`] leaves. The fields come from the one
/// shared resource parser ([`extenddb_core::arn::fields`]), so this layer
/// splits an ARN the same way authorization and the engine stream resolver do.
fn table_name_of(resource: &str) -> &str {
    let tail = resource.strip_prefix("table/").unwrap_or(resource);
    tail.split('/').next().unwrap_or(tail)
}

/// What [`validate_resource_arn`] answers for a table that is `DELETING`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WhileDeleting {
    /// `ListTagsOfResource`: the table is listed until it is gone.
    Serve,
    /// `TagResource` and `UntagResource`: refused as a table still in use, unless
    /// the handler then finds the call changes no tag and serves it.
    Refuse,
}

/// Answer a tag operation on a table that is being deleted. The service
/// answers `TagResource` and `UntagResource` on a `DELETING` table's ARN with
/// `ResourceInUseException` and the sentence `DeleteTable` and `UpdateTable`
/// give in that window, and serves `ListTagsOfResource` (measured
/// 2026-11-03). These are its answers for the first 0.6 to 2.3 s after
/// `DeleteTable` returns. After that it answers all three with
/// `ResourceNotFoundException` while `DescribeTable` still reads `DELETING`
/// (measured 2026-11-20, five runs). ExtendDB keeps the first answers for the
/// whole window. On the table's stream ARN both writes are served in the same
/// window (measured 2026-10-26), so `resource` decides: a stream's tags belong
/// to the stream, which stays describable after its table is deleted. That
/// holds for the table's latest stream only. Any other label is
/// `ResourceNotFoundException`, the service's answer for a label that names no
/// stream (measured 2026-11-20 on a `DELETING` table). The key info carries no
/// status, and the data plane reads a `DELETING` table as found on PostgreSQL
/// and SQLite, so the status is read from the catalog
/// (`table_lifecycle::read_table_description`). A failed read answers as the
/// key-info read below would: a missing table names the ARN, and any other
/// error is a fault.
///
/// Returns whether the table is `DELETING` and the request is served: the
/// key-info read reports a `DELETING` row as not found on MongoDB and
/// Cassandra, so such a request skips it and every backend answers the window
/// the same way.
async fn refuse_while_deleting(
    table_name: &str,
    arn: &str,
    resource: &str,
    ctx: &OperationContext,
    while_deleting: WhileDeleting,
) -> Result<bool, DynamoDbError> {
    let desc = crate::table_lifecycle::read_table_description(table_name, ctx)
        .await
        .map_err(|e| arn_storage_error(e, arn))?;
    if desc.table_status != TableStatus::Deleting {
        return Ok(false);
    }
    if tag_subresource_is_stream(resource) {
        if desc.latest_stream_arn.as_deref() != Some(arn) {
            return Err(arn_storage_error(
                extenddb_storage::error::StorageError::TableNotFound(table_name.to_owned()),
                arn,
            ));
        }
    } else if while_deleting == WhileDeleting::Refuse {
        return Err(crate::create_table::table_being_deleted(table_name));
    }
    Ok(true)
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
/// | Table ARN with a different partition, service, or region | `ValidationException` (invalid `TableArn`) |
/// | Stream ARN with a different partition, service, or region | `ValidationException` (`Invalid StreamArn`) |
/// | Table does not exist | `ResourceNotFoundException` |
/// | Table is `DELETING`, for `TagResource` and `UntagResource` on the table ARN (`while_deleting` is `Refuse`) | `ResourceInUseException` (`Table is being deleted`), unless the write changes no tag: the handlers read the tags and serve it (#1457, measured on 2026-11-20 and 2026-12-24) |
/// | Table is `DELETING`, for `ListTagsOfResource` and for the table's latest stream ARN | served |
/// | Table is `DELETING`, for a stream ARN whose label is not the table's latest stream | `ResourceNotFoundException` |
///
/// Account is checked before the partition, service, and region, matching the
/// service: a cross-account ARN is denied without revealing whether its other
/// fields are valid. For a table ARN, a no-permissions principal is denied by
/// authorization before this runs; the partition, service, region, and
/// existence errors therefore surface only for an authorized principal.
///
/// The two halves are called separately by the tag-writing handlers, because
/// tag keys and values are checked between them: a request carrying an invalid
/// tag key is refused for the tag on a cross-region table ARN and on an ARN
/// naming no existing table, and denied on a cross-account ARN (measured). A
/// stream ARN with another partition, service or region is refused in the
/// first half, before the tags (measured 2026-11-20).
async fn validate_resource_arn(
    arn: &str,
    ctx: &OperationContext,
    while_deleting: WhileDeleting,
) -> Result<(), DynamoDbError> {
    let fields = validate_arn_shape_and_account(arn, &ctx.account_id, &ctx.region, None)?;
    validate_arn_region_and_table(fields, arn, ctx, while_deleting).await
}

/// First half of [`validate_resource_arn`]: the ARN prefix, its resource kind,
/// the account, and the deployment scope of a stream ARN. Returns the parsed
/// fields, whose resource is `table/<name>` or `table/<name>/stream/<label>`,
/// for the second half. `null_list` is returned for a stream ARN of the
/// caller's account ahead of its scope check.
fn validate_arn_shape_and_account<'a>(
    arn: &'a str,
    account_id: &str,
    region: &str,
    null_list: Option<DynamoDbError>,
) -> Result<extenddb_core::arn::ArnFields<'a>, DynamoDbError> {
    let fields = arn_shape_and_account(arn, account_id)?;
    if tag_subresource_is_stream(fields.resource) {
        if let Some(err) = null_list {
            return Err(err);
        }
        if let Some(err) = deployment_scope_error(&fields, arn, region) {
            return Err(err);
        }
    }
    Ok(fields)
}

/// [`validate_arn_shape_and_account`] without the partition, service and
/// region checks of a stream ARN.
fn arn_shape_and_account<'a>(
    arn: &'a str,
    account_id: &str,
) -> Result<extenddb_core::arn::ArnFields<'a>, DynamoDbError> {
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

    if fields.account != account_id {
        return Err(DynamoDbError::AccessDeniedException(
            "Access is denied".to_owned(),
        ));
    }

    Ok(fields)
}

/// Second half of [`validate_resource_arn`]: the partition, service and region,
/// then the table's existence. `fields` is the first half's parse of `arn`.
/// `while_deleting` gives the answer for a `DELETING` table.
async fn validate_arn_region_and_table(
    fields: extenddb_core::arn::ArnFields<'_>,
    arn: &str,
    ctx: &OperationContext,
    while_deleting: WhileDeleting,
) -> Result<(), DynamoDbError> {
    if let Some(err) = deployment_scope_error(&fields, arn, &ctx.region) {
        return Err(err);
    }

    let table_name = table_name_of(fields.resource);
    // A served request on a DELETING table skips the key-info read, which
    // reports such a row as not found on MongoDB and Cassandra.
    if refuse_while_deleting(table_name, arn, fields.resource, ctx, while_deleting).await? {
        return Ok(());
    }
    // Verify the table exists via table_key_info (lightweight check).
    ctx.storage
        .table_key_info(&ctx.account_id, table_name)
        .await
        .map_err(|e| arn_storage_error(e, arn))?;

    Ok(())
}

/// Report a storage error from the table lookup behind a resource ARN: a
/// missing table names the ARN, as the service does, and anything else is a
/// fault.
fn arn_storage_error(e: extenddb_storage::error::StorageError, arn: &str) -> DynamoDbError {
    match e {
        extenddb_storage::error::StorageError::TableNotFound(_) => {
            DynamoDbError::ResourceNotFoundException(format!(
                "Requested resource not found: ResourceArn: {arn} not found"
            ))
        }
        other => sanitize_storage_error(other),
    }
}

/// The answer to a `TagResource` or `UntagResource` body that does not read as
/// its typed input. The service refuses an absent or null tag key or value as
/// an invalid one, after the ARN checks that come before the tag checks
/// (measured 2026-12-24), so `tags_check` answers it here. On a stream ARN of
/// the caller's account `stream_check` answers it, ahead of the partition,
/// service and region checks of that ARN (measured 2026-12-31). An empty ARN
/// gets the shape check's `ARNs must start with 'arn:'` sentence, which the
/// service gives (#1825 tracks the other path's text). Any other failure, a
/// member of the wrong JSON type included, keeps the read's error.
fn unread_tags_refusal(
    body: &Value,
    tags_check: fn(&Value) -> Result<(), DynamoDbError>,
    stream_check: fn(&Value) -> Result<(), DynamoDbError>,
    ctx: &OperationContext,
    e: serde_json::Error,
) -> DynamoDbError {
    let Some(arn) = body.get("ResourceArn").and_then(Value::as_str) else {
        return crate::deserialize_error(e);
    };
    let (stream, refusal) = (stream_check(body).err(), tags_check(body).err());
    if stream.is_none() && refusal.is_none() {
        return crate::deserialize_error(e);
    }
    let fields = match arn_shape_and_account(arn, &ctx.account_id) {
        Ok(fields) => fields,
        Err(shape) => return shape,
    };
    stream
        .or_else(|| {
            tag_subresource_is_stream(fields.resource)
                .then(|| deployment_scope_error(&fields, arn, &ctx.region))
                .flatten()
        })
        .or(refusal)
        .unwrap_or_else(|| crate::deserialize_error(e))
}

/// Handle `TagResource` — add or overwrite tags on a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ResourceInUseException` if the ARN names a table that is being
/// deleted and the request changes a tag. A request that changes no tag is
/// served on such a table.
/// Returns `ValidationException` if the resource ARN is empty, `Tags` holds no
/// tag, or a tag key or value is outside the grammar the service accepts.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_tag_resource(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input = match TagResourceInput::deserialize(&body) {
        Ok(input) => input,
        Err(e) => {
            return Err(unread_tags_refusal(
                &body,
                validate_tags_member,
                validate_stream_tags_member,
                ctx,
                e,
            ));
        }
    };

    if input.resource_arn.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    let null_list = input.tags.is_none().then(|| null_tag_list(false));
    let fields = validate_arn_shape_and_account(
        &input.resource_arn,
        &ctx.account_id,
        &ctx.region,
        null_list,
    )?;
    let tags = input.tags.unwrap_or_default();
    if tags.is_empty() {
        return Err(empty_tag_list(false));
    }
    validate_tags(&tags)?;
    // The service refuses a key that folds to `aws:` ahead of a DELETING
    // table's ResourceInUseException (measured 2026-12-08, three runs), and an
    // absent table ahead of the key. The refusal of a DELETING table is the
    // only ResourceInUseException this check returns, so it is returned after
    // the key check.
    let checked =
        validate_arn_region_and_table(fields, &input.resource_arn, ctx, WhileDeleting::Refuse)
            .await;
    let deleting = match checked {
        Ok(()) => None,
        Err(refusal @ DynamoDbError::ResourceInUseException(_)) => Some(refusal),
        Err(other) => return Err(other),
    };
    validate_folded_tag_prefix(&tags)?;
    if let Some(refusal) = deleting {
        // The service serves a tag write that changes no tag on a DELETING table.
        let held = ctx
            .storage
            .list_tags(&input.resource_arn)
            .await
            .map_err(sanitize_storage_error)?;
        let changes = tags
            .iter()
            .any(|t| !held.iter().any(|h| h.key == t.key && h.value == t.value));
        if changes {
            return Err(refusal);
        }
        return Ok(Value::Object(serde_json::Map::new()));
    }

    ctx.storage
        .tag_resource(&input.resource_arn, &tags)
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
/// Returns `ResourceInUseException` if the ARN names a table that is being
/// deleted and the request removes a tag. A request that removes no tag is
/// served on such a table.
/// Returns `ValidationException` if the resource ARN is empty, `TagKeys` holds
/// no key, or a tag key is outside the grammar the service accepts.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_untag_resource(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input = match UntagResourceInput::deserialize(&body) {
        Ok(input) => input,
        Err(e) => {
            return Err(unread_tags_refusal(
                &body,
                validate_tag_keys_member,
                |_| Ok(()),
                ctx,
                e,
            ));
        }
    };

    if input.resource_arn.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    let null_list = input.tag_keys.is_none().then(|| null_tag_list(true));
    let fields = validate_arn_shape_and_account(
        &input.resource_arn,
        &ctx.account_id,
        &ctx.region,
        null_list,
    )?;
    let tag_keys = input.tag_keys.unwrap_or_default();
    if tag_keys.is_empty() {
        return Err(empty_tag_list(true));
    }
    validate_tag_keys(&tag_keys)?;
    match validate_arn_region_and_table(fields, &input.resource_arn, ctx, WhileDeleting::Refuse)
        .await
    {
        Ok(()) => {}
        // The DELETING refusal is the only ResourceInUseException this check
        // returns; a new in-use refusal there needs its own arm.
        Err(refusal @ DynamoDbError::ResourceInUseException(_)) => {
            // The service serves an untag that removes no tag on a DELETING table.
            let held = ctx
                .storage
                .list_tags(&input.resource_arn)
                .await
                .map_err(sanitize_storage_error)?;
            if tag_keys.iter().any(|k| held.iter().any(|h| &h.key == k)) {
                return Err(refusal);
            }
            return Ok(Value::Object(serde_json::Map::new()));
        }
        Err(other) => return Err(other),
    }

    ctx.storage
        .untag_resource(&input.resource_arn, &tag_keys)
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

    // Served while the table is DELETING, with the tags, as the service serves
    // it in the first seconds of the window (measured 2026-10-25; the later
    // answers are in `refuse_while_deleting`): the read is not a change to the
    // resource.
    validate_resource_arn(&input.resource_arn, ctx, WhileDeleting::Serve).await?;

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
        deployment_scope_error, table_name_of, tag_subresource_not_dynamodb_resource,
        tag_subresource_not_table_or_stream, validate_arn_shape_and_account,
    };
    use extenddb_core::error::DynamoDbError;

    #[test]
    fn table_name_of_strips_the_sub_resource() {
        assert_eq!(table_name_of("table/t"), "t");
        assert_eq!(table_name_of("table/t/stream/2026-10-20T16:17:40.188"), "t");
    }

    /// The first half refuses an index ARN and an export ARN with the
    /// service's texts. The server's gate answers both before the engine
    /// runs, so no wire test reaches these two checks.
    #[test]
    fn the_first_half_refuses_an_index_and_an_export_arn() {
        let table = "arn:aws:dynamodb:us-east-1:444455556666:table/T";
        for (arn, reason) in [
            (
                format!("{table}/index/g"),
                "Invalid resource arn provided, only table or stream is accepted. \
                 Provided resource arn",
            ),
            (
                format!("{table}/export/01700000000000-abcdef12"),
                "Provided Arn is not a DynamoDB resource arn",
            ),
        ] {
            match validate_arn_shape_and_account(&arn, "444455556666", "us-east-1", None) {
                Err(DynamoDbError::ValidationException(m)) => assert_eq!(
                    m,
                    format!("One or more parameter values were invalid: {reason}: {arn}")
                ),
                other => panic!("{arn}: {other:?}"),
            }
        }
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

    /// The refusal of an absent or null tag list is returned for a stream ARN
    /// of the caller's account ahead of its region check, and not for a table
    /// ARN or another account's stream ARN (measured 2026-12-24).
    #[test]
    fn the_null_list_refusal_is_a_stream_arns_after_the_account() {
        let null = || Some(DynamoDbError::ValidationException("null".to_owned()));
        let stream =
            "arn:aws:dynamodb:us-east-1:444455556666:table/T/stream/2020-01-01T00:00:00.000";
        let shape = |arn: &str, region: &str| {
            validate_arn_shape_and_account(arn, "444455556666", region, null()).map(|_| ())
        };
        for region in ["us-east-1", "eu-west-1"] {
            match shape(stream, region) {
                Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, "null", "{region}"),
                other => panic!("{region}: {other:?}"),
            }
        }
        assert!(
            shape(
                "arn:aws:dynamodb:us-east-1:444455556666:table/T",
                "us-east-1"
            )
            .is_ok()
        );
        assert!(matches!(
            shape(&stream.replace("444455556666", "111111111111"), "us-east-1"),
            Err(DynamoDbError::AccessDeniedException(_))
        ));
        assert!(validate_arn_shape_and_account(stream, "444455556666", "us-east-1", None).is_ok());
    }

    /// A table ARN with no tags is refused by the engine itself, ahead of the
    /// table lookup (measured 2026-12-24), so the WebAssembly path answers it
    /// without the server's check.
    #[tokio::test]
    async fn the_engine_refuses_a_table_arn_with_no_tags_ahead_of_the_lookup() {
        use super::{handle_tag_resource, handle_untag_resource};
        let ctx = crate::test_context::context_on(
            crate::test_context::memory_engine().await,
            "444455556666",
        );
        let arn = "arn:aws:dynamodb:us-east-1:444455556666:table/absent";
        let refused = |r: Result<serde_json::Value, DynamoDbError>| match r {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("{other:?}"),
        };
        for body in [
            serde_json::json!({ "ResourceArn": arn, "Tags": [] }),
            serde_json::json!({ "ResourceArn": arn }),
        ] {
            let m = refused(handle_tag_resource(body, &ctx).await);
            assert!(m.starts_with("Atleast one Tag needs"), "{m}");
        }
        let untag = serde_json::json!({ "ResourceArn": arn, "TagKeys": [] });
        let m = refused(handle_untag_resource(untag, &ctx).await);
        assert!(m.starts_with("Atleast one Tag Key needs"), "{m}");
        let tagged =
            serde_json::json!({ "ResourceArn": arn, "Tags": [{"Key": "k", "Value": "v"}] });
        let r = handle_tag_resource(tagged, &ctx).await;
        assert!(
            !matches!(&r, Err(DynamoDbError::ValidationException(m)) if m.starts_with("Atleast")),
            "{r:?}"
        );
    }
}

#[cfg(test)]
#[path = "tagging_deleting_tests.rs"]
mod deleting_tests;
