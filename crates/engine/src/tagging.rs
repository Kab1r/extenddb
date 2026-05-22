// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TagResource`, `UntagResource`, and `ListTagsOfResource` operation handlers.

use aws_sdk_dynamodb_server::output::{TagResourceOutput, UntagResourceOutput};
use extenddb_core::error::DynamoDbError;
use aws_sdk_dynamodb_server::input::{
    ListTagsOfResourceInput, TagResourceInput, UntagResourceInput,
};
use aws_sdk_dynamodb_server::output::ListTagsOfResourceOutput;

use crate::OperationContext;
use crate::sanitize_storage_error;

/// Extract the table name from a `DynamoDB` table ARN.
///
/// Expected format: `arn:aws:dynamodb:{region}:{account}:table/{name}[/...]`
fn extract_table_name_from_arn(arn: &str) -> Option<&str> {
    let resource = arn.strip_prefix("arn:aws:dynamodb:")?.split(':').nth(2)?;
    let table_name = resource.strip_prefix("table/")?;
    // Strip any sub-resource (e.g. /index/foo, /stream/label)
    Some(table_name.split('/').next().unwrap_or(table_name))
}

/// Extract the account ID from a DynamoDB table ARN.
fn extract_account_from_arn(arn: &str) -> Option<&str> {
    arn.strip_prefix("arn:aws:dynamodb:")?.split(':').nth(1)
}

/// Validate that the ARN refers to an existing table.
///
/// Returns `ResourceNotFoundException` if the table does not exist.
async fn validate_resource_arn(arn: &str, ctx: &OperationContext) -> Result<(), DynamoDbError> {
    let table_name = extract_table_name_from_arn(arn).ok_or_else(|| {
        DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{arn}' at 'resourceArn' failed to satisfy constraint: \
             Member must satisfy regular expression pattern: arn:aws:dynamodb:.+"
        ))
    })?;

    // Check the ARN's account matches the caller's account.
    if let Some(arn_account) = extract_account_from_arn(arn) {
        if arn_account != ctx.account_id.as_ref() {
            return Err(DynamoDbError::AccessDeniedException(
                "Access is denied".to_owned(),
            ));
        }
    }

    // Verify the table exists via table_key_info (lightweight check).
    ctx.storage
        .table_key_info(&ctx.account_id, table_name)
        .await
        .map_err(|e| match e {
            extenddb_storage::error::StorageError::TableNotFound(_) => {
                DynamoDbError::ResourceNotFoundException(format!(
                    "Requested resource not found: {arn}"
                ))
            }
            other => sanitize_storage_error(other),
        })?;

    Ok(())
}

/// Handle `TagResource` — add or overwrite tags on a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ValidationException` if the resource ARN is empty.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_tag_resource(
    input: TagResourceInput,
    ctx: &OperationContext,
) -> Result<TagResourceOutput, DynamoDbError> {
    if input.resource_arn.as_str().is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    validate_resource_arn(input.resource_arn.as_str(), ctx).await?;

    ctx.storage
        .tag_resource(input.resource_arn.as_str(), &input.tags)
        .await
        .map_err(sanitize_storage_error)?;

    Ok(TagResourceOutput {})
}

/// Handle `UntagResource` — remove tags by key from a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ValidationException` if the resource ARN is empty.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_untag_resource(
    input: UntagResourceInput,
    ctx: &OperationContext,
) -> Result<UntagResourceOutput, DynamoDbError> {
    if input.resource_arn.as_str().is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    validate_resource_arn(input.resource_arn.as_str(), ctx).await?;

    let tag_keys: Vec<String> = input
        .tag_keys
        .iter()
        .map(|k| k.as_str().to_owned())
        .collect();

    ctx.storage
        .untag_resource(input.resource_arn.as_str(), &tag_keys)
        .await
        .map_err(sanitize_storage_error)?;

    Ok(UntagResourceOutput {})
}

/// Handle `ListTagsOfResource` — list all tags for a resource.
///
/// # Errors
///
/// Returns `ResourceNotFoundException` if the resource does not exist.
/// Returns `ValidationException` if the resource ARN is empty.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_list_tags_of_resource(
    input: ListTagsOfResourceInput,
    ctx: &OperationContext,
) -> Result<ListTagsOfResourceOutput, DynamoDbError> {
    if input.resource_arn.as_str().is_empty() {
        return Err(DynamoDbError::ValidationException(
            "ResourceArn must not be empty".to_owned(),
        ));
    }

    validate_resource_arn(input.resource_arn.as_str(), ctx).await?;

    let tags = ctx
        .storage
        .list_tags(input.resource_arn.as_str())
        .await
        .map_err(sanitize_storage_error)?;

    Ok(ListTagsOfResourceOutput {
        tags: Some(tags),
        next_token: None, // All tags returned in one page.
    })
}
