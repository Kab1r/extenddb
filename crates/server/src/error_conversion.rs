// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Per-operation error converters: engine `DynamoDbError` → generated `*Error`.
//!
//! Because `DynamoDbError` (extenddb-core) and each `*Error` (aws-sdk-*-server)
//! are both foreign types, we cannot write `impl From<DynamoDbError> for *Error`
//! due to Rust's orphan rule. Instead, this module provides a plain conversion
//! function per operation.
//!
//! When the engine returns a variant the operation's Smithy model does not
//! enumerate, we fall back to the operation's `InternalServerError` variant
//! (if present) or `ValidationException`. The wire-level error code and message
//! from the engine are preserved.

use extenddb_core::error::DynamoDbError;

// ---------------------------------------------------------------------------
// Convenience constructors for generated error structs.
// Most fields are Option<String> for message; a few (ValidationException)
// require a non-optional String.
// ---------------------------------------------------------------------------

macro_rules! ddb_err {
    // Optional-message variant (most error structs)
    ($ty:path, opt $msg:expr) => {
        <$ty>::builder().message(Some($msg)).build()
    };
    // Required-message variant (ValidationException)
    ($ty:path, req $msg:expr) => {
        <$ty>::builder().message($msg).build().unwrap_or_else(|_| {
            // Should never fail when message is provided
            <$ty>::builder()
                .message("internal error".to_owned())
                .build()
                .expect("fallback always succeeds")
        })
    };
}

// Short alias: build an InternalServerError from either crate.
macro_rules! ddb_ise {
    (ddb, $msg:expr) => {
        aws_sdk_dynamodb_server::error::InternalServerError::builder()
            .message(Some($msg))
            .build()
    };
    (streams, $msg:expr) => {
        aws_sdk_dynamodbstreams_server::error::InternalServerError::builder()
            .message(Some($msg))
            .build()
    };
}

/// Convert any unmatched `DynamoDbError` to an `InternalServerError` for a
/// given operation, preserving the original error code and message.
fn to_ddb_ise(e: &DynamoDbError) -> aws_sdk_dynamodb_server::error::InternalServerError {
    let (code, msg) = e.code_and_message();
    aws_sdk_dynamodb_server::error::InternalServerError::builder()
        .message(Some(format!("[{code}] {msg}")))
        .build()
}

fn to_streams_ise(e: &DynamoDbError) -> aws_sdk_dynamodbstreams_server::error::InternalServerError {
    let (code, msg) = e.code_and_message();
    aws_sdk_dynamodbstreams_server::error::InternalServerError::builder()
        .message(Some(format!("[{code}] {msg}")))
        .build()
}

// ---------------------------------------------------------------------------
// DynamoDB operation converters
// ---------------------------------------------------------------------------

/// GetItem: InternalServerError, InvalidEndpointException,
/// ProvisionedThroughputExceededException, RequestLimitExceeded,
/// ResourceNotFoundException, ThrottlingException, ValidationException
pub(crate) fn convert_get_item_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::GetItemError {
    use aws_sdk_dynamodb_server::error::{GetItemError, InternalServerError,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => GetItemError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ProvisionedThroughputExceededException(m) => GetItemError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => GetItemError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ThrottlingException(m) => GetItemError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        ValidationException(m) => GetItemError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => GetItemError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => GetItemError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// PutItem: ConditionalCheckFailedException, InternalServerError,
/// InvalidEndpointException, ItemCollectionSizeLimitExceededException,
/// ProvisionedThroughputExceededException, ReplicatedWriteConflictException,
/// RequestLimitExceeded, ResourceNotFoundException, ThrottlingException,
/// TransactionConflictException, ValidationException
pub(crate) fn convert_put_item_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::PutItemError {
    use aws_sdk_dynamodb_server::error::{PutItemError, ConditionalCheckFailedException,
        InternalServerError, ItemCollectionSizeLimitExceededException,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, TransactionConflictException,
        ValidationException};
    use DynamoDbError::*;
    match e {
        ConditionalCheckFailedException(m, _) => PutItemError::ConditionalCheckFailedException(
            ddb_err!(ConditionalCheckFailedException, opt m)),
        ItemCollectionSizeLimitExceededException(m) => PutItemError::ItemCollectionSizeLimitExceededException(
            ddb_err!(ItemCollectionSizeLimitExceededException, opt m)),
        ProvisionedThroughputExceededException(m) => PutItemError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => PutItemError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => PutItemError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => PutItemError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        TransactionConflictException(m) => PutItemError::TransactionConflictException(
            ddb_err!(TransactionConflictException, opt m)),
        ValidationException(m) => PutItemError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => PutItemError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => PutItemError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// UpdateItem: ConditionalCheckFailedException, InternalServerError,
/// InvalidEndpointException, ItemCollectionSizeLimitExceededException,
/// ProvisionedThroughputExceededException, ReplicatedWriteConflictException,
/// RequestLimitExceeded, ResourceNotFoundException, ThrottlingException,
/// TransactionConflictException, ValidationException
pub(crate) fn convert_update_item_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::UpdateItemError {
    use aws_sdk_dynamodb_server::error::{UpdateItemError, ConditionalCheckFailedException,
        InternalServerError, ItemCollectionSizeLimitExceededException,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, TransactionConflictException,
        ValidationException};
    use DynamoDbError::*;
    match e {
        ConditionalCheckFailedException(m, _) => UpdateItemError::ConditionalCheckFailedException(
            ddb_err!(ConditionalCheckFailedException, opt m)),
        ItemCollectionSizeLimitExceededException(m) => UpdateItemError::ItemCollectionSizeLimitExceededException(
            ddb_err!(ItemCollectionSizeLimitExceededException, opt m)),
        ProvisionedThroughputExceededException(m) => UpdateItemError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => UpdateItemError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => UpdateItemError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => UpdateItemError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        TransactionConflictException(m) => UpdateItemError::TransactionConflictException(
            ddb_err!(TransactionConflictException, opt m)),
        ValidationException(m) => UpdateItemError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => UpdateItemError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => UpdateItemError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DeleteItem: ConditionalCheckFailedException, InternalServerError,
/// InvalidEndpointException, ItemCollectionSizeLimitExceededException,
/// ProvisionedThroughputExceededException, ReplicatedWriteConflictException,
/// RequestLimitExceeded, ResourceNotFoundException, ThrottlingException,
/// TransactionConflictException, ValidationException
pub(crate) fn convert_delete_item_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DeleteItemError {
    use aws_sdk_dynamodb_server::error::{DeleteItemError, ConditionalCheckFailedException,
        InternalServerError, ItemCollectionSizeLimitExceededException,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, TransactionConflictException,
        ValidationException};
    use DynamoDbError::*;
    match e {
        ConditionalCheckFailedException(m, _) => DeleteItemError::ConditionalCheckFailedException(
            ddb_err!(ConditionalCheckFailedException, opt m)),
        ItemCollectionSizeLimitExceededException(m) => DeleteItemError::ItemCollectionSizeLimitExceededException(
            ddb_err!(ItemCollectionSizeLimitExceededException, opt m)),
        ProvisionedThroughputExceededException(m) => DeleteItemError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => DeleteItemError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => DeleteItemError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => DeleteItemError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        TransactionConflictException(m) => DeleteItemError::TransactionConflictException(
            ddb_err!(TransactionConflictException, opt m)),
        ValidationException(m) => DeleteItemError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DeleteItemError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DeleteItemError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// Query: InternalServerError, InvalidEndpointException,
/// ProvisionedThroughputExceededException, RequestLimitExceeded,
/// ResourceNotFoundException, ThrottlingException, ValidationException
pub(crate) fn convert_query_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::QueryError {
    use aws_sdk_dynamodb_server::error::{QueryError, InternalServerError,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, ValidationException};
    use DynamoDbError::*;
    match e {
        ProvisionedThroughputExceededException(m) => QueryError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => QueryError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => QueryError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => QueryError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        ValidationException(m) => QueryError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => QueryError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => QueryError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// Scan: InternalServerError, InvalidEndpointException,
/// ProvisionedThroughputExceededException, RequestLimitExceeded,
/// ResourceNotFoundException, ThrottlingException, ValidationException
pub(crate) fn convert_scan_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::ScanError {
    use aws_sdk_dynamodb_server::error::{ScanError, InternalServerError,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, ValidationException};
    use DynamoDbError::*;
    match e {
        ProvisionedThroughputExceededException(m) => ScanError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => ScanError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => ScanError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => ScanError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        ValidationException(m) => ScanError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => ScanError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => ScanError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// BatchGetItem: InternalServerError, InvalidEndpointException,
/// ProvisionedThroughputExceededException, RequestLimitExceeded,
/// ResourceNotFoundException, ThrottlingException, ValidationException
pub(crate) fn convert_batch_get_item_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::BatchGetItemError {
    use aws_sdk_dynamodb_server::error::{BatchGetItemError, InternalServerError,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, ValidationException};
    use DynamoDbError::*;
    match e {
        ProvisionedThroughputExceededException(m) => BatchGetItemError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => BatchGetItemError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => BatchGetItemError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => BatchGetItemError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        ValidationException(m) => BatchGetItemError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => BatchGetItemError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => BatchGetItemError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// BatchWriteItem: InternalServerError, InvalidEndpointException,
/// ItemCollectionSizeLimitExceededException, ProvisionedThroughputExceededException,
/// ReplicatedWriteConflictException, RequestLimitExceeded,
/// ResourceNotFoundException, ThrottlingException, ValidationException
pub(crate) fn convert_batch_write_item_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::BatchWriteItemError {
    use aws_sdk_dynamodb_server::error::{BatchWriteItemError, InternalServerError,
        ItemCollectionSizeLimitExceededException, ProvisionedThroughputExceededException,
        RequestLimitExceeded, ResourceNotFoundException, ThrottlingException, ValidationException};
    use DynamoDbError::*;
    match e {
        ItemCollectionSizeLimitExceededException(m) => BatchWriteItemError::ItemCollectionSizeLimitExceededException(
            ddb_err!(ItemCollectionSizeLimitExceededException, opt m)),
        ProvisionedThroughputExceededException(m) => BatchWriteItemError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => BatchWriteItemError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => BatchWriteItemError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => BatchWriteItemError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        ValidationException(m) => BatchWriteItemError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => BatchWriteItemError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => BatchWriteItemError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// TransactGetItems: InternalServerError, InvalidEndpointException,
/// ProvisionedThroughputExceededException, RequestLimitExceeded,
/// ResourceNotFoundException, ThrottlingException,
/// TransactionCanceledException, ValidationException
pub(crate) fn convert_transact_get_items_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::TransactGetItemsError {
    use aws_sdk_dynamodb_server::error::{TransactGetItemsError, InternalServerError,
        ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException, ValidationException};
    use DynamoDbError::*;
    match e {
        TransactionCanceledException { message, .. } => {
            TransactGetItemsError::TransactionCanceledException(
                aws_sdk_dynamodb_server::error::TransactionCanceledException::builder()
                    .message(Some(message))
                    .build())
        }
        ProvisionedThroughputExceededException(m) => TransactGetItemsError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => TransactGetItemsError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => TransactGetItemsError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => TransactGetItemsError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        ValidationException(m) => TransactGetItemsError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => TransactGetItemsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => TransactGetItemsError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// TransactWriteItems: IdempotentParameterMismatchException, InternalServerError,
/// InvalidEndpointException, ProvisionedThroughputExceededException,
/// RequestLimitExceeded, ResourceNotFoundException, ThrottlingException,
/// TransactionCanceledException, TransactionInProgressException, ValidationException
pub(crate) fn convert_transact_write_items_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::TransactWriteItemsError {
    use aws_sdk_dynamodb_server::error::{TransactWriteItemsError, IdempotentParameterMismatchException,
        InternalServerError, ProvisionedThroughputExceededException, RequestLimitExceeded,
        ResourceNotFoundException, ThrottlingException,
        TransactionInProgressException, ValidationException};
    use DynamoDbError::*;
    match e {
        TransactionCanceledException { message, .. } => {
            TransactWriteItemsError::TransactionCanceledException(
                aws_sdk_dynamodb_server::error::TransactionCanceledException::builder()
                    .message(Some(message))
                    .build())
        }
        IdempotentParameterMismatchException(m) => TransactWriteItemsError::IdempotentParameterMismatchException(
            ddb_err!(IdempotentParameterMismatchException, opt m)),
        ProvisionedThroughputExceededException(m) => TransactWriteItemsError::ProvisionedThroughputExceededException(
            ddb_err!(ProvisionedThroughputExceededException, opt m)),
        RequestLimitExceeded(m) => TransactWriteItemsError::RequestLimitExceeded(
            ddb_err!(RequestLimitExceeded, opt m)),
        ResourceNotFoundException(m) => TransactWriteItemsError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ThrottlingException(m) => TransactWriteItemsError::ThrottlingException(
            ddb_err!(ThrottlingException, opt m)),
        TransactionInProgressException(m) => TransactWriteItemsError::TransactionInProgressException(
            ddb_err!(TransactionInProgressException, opt m)),
        ValidationException(m) => TransactWriteItemsError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => TransactWriteItemsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => TransactWriteItemsError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// CreateTable: InternalServerError, InvalidEndpointException,
/// LimitExceededException, ResourceInUseException, ValidationException
pub(crate) fn convert_create_table_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::CreateTableError {
    use aws_sdk_dynamodb_server::error::{CreateTableError, InternalServerError,
        LimitExceededException, ResourceInUseException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceInUseException(m) => CreateTableError::ResourceInUseException(
            ddb_err!(ResourceInUseException, opt m)),
        ValidationException(m) => CreateTableError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => CreateTableError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => CreateTableError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DeleteTable: InternalServerError, InvalidEndpointException,
/// LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException
pub(crate) fn convert_delete_table_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DeleteTableError {
    use aws_sdk_dynamodb_server::error::{DeleteTableError, InternalServerError,
        LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceInUseException(m) => DeleteTableError::ResourceInUseException(
            ddb_err!(ResourceInUseException, opt m)),
        ResourceNotFoundException(m) => DeleteTableError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => DeleteTableError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DeleteTableError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DeleteTableError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DescribeTable: InternalServerError, InvalidEndpointException,
/// ResourceNotFoundException, ValidationException
pub(crate) fn convert_describe_table_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DescribeTableError {
    use aws_sdk_dynamodb_server::error::{DescribeTableError, InternalServerError,
        ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => DescribeTableError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => DescribeTableError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DescribeTableError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DescribeTableError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// UpdateTable: InternalServerError, InvalidEndpointException,
/// LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException
pub(crate) fn convert_update_table_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::UpdateTableError {
    use aws_sdk_dynamodb_server::error::{UpdateTableError, InternalServerError,
        LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceInUseException(m) => UpdateTableError::ResourceInUseException(
            ddb_err!(ResourceInUseException, opt m)),
        ResourceNotFoundException(m) => UpdateTableError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => UpdateTableError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => UpdateTableError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => UpdateTableError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// ListTables: InternalServerError, InvalidEndpointException, ValidationException
pub(crate) fn convert_list_tables_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::ListTablesError {
    use aws_sdk_dynamodb_server::error::{ListTablesError, InternalServerError, ValidationException};
    use DynamoDbError::*;
    match e {
        ValidationException(m) => ListTablesError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => ListTablesError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => ListTablesError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// TagResource: InternalServerError, InvalidEndpointException,
/// LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException
pub(crate) fn convert_tag_resource_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::TagResourceError {
    use aws_sdk_dynamodb_server::error::{TagResourceError, InternalServerError,
        LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceInUseException(m) => TagResourceError::ResourceInUseException(
            ddb_err!(ResourceInUseException, opt m)),
        ResourceNotFoundException(m) => TagResourceError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => TagResourceError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => TagResourceError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => TagResourceError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// UntagResource: InternalServerError, InvalidEndpointException,
/// LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException
pub(crate) fn convert_untag_resource_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::UntagResourceError {
    use aws_sdk_dynamodb_server::error::{UntagResourceError, InternalServerError,
        LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceInUseException(m) => UntagResourceError::ResourceInUseException(
            ddb_err!(ResourceInUseException, opt m)),
        ResourceNotFoundException(m) => UntagResourceError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => UntagResourceError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => UntagResourceError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => UntagResourceError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// ListTagsOfResource: InternalServerError, InvalidEndpointException,
/// ResourceNotFoundException, ValidationException
pub(crate) fn convert_list_tags_of_resource_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::ListTagsOfResourceError {
    use aws_sdk_dynamodb_server::error::{ListTagsOfResourceError, InternalServerError,
        ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => ListTagsOfResourceError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => ListTagsOfResourceError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => ListTagsOfResourceError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => ListTagsOfResourceError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// UpdateTimeToLive: InternalServerError, InvalidEndpointException,
/// LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException
pub(crate) fn convert_update_time_to_live_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::UpdateTimeToLiveError {
    use aws_sdk_dynamodb_server::error::{UpdateTimeToLiveError, InternalServerError,
        LimitExceededException, ResourceInUseException, ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceInUseException(m) => UpdateTimeToLiveError::ResourceInUseException(
            ddb_err!(ResourceInUseException, opt m)),
        ResourceNotFoundException(m) => UpdateTimeToLiveError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => UpdateTimeToLiveError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => UpdateTimeToLiveError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => UpdateTimeToLiveError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DescribeTimeToLive: InternalServerError, InvalidEndpointException,
/// ResourceNotFoundException, ValidationException
pub(crate) fn convert_describe_time_to_live_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DescribeTimeToLiveError {
    use aws_sdk_dynamodb_server::error::{DescribeTimeToLiveError, InternalServerError,
        ResourceNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => DescribeTimeToLiveError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        ValidationException(m) => DescribeTimeToLiveError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DescribeTimeToLiveError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DescribeTimeToLiveError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// CreateBackup: BackupInUseException, ContinuousBackupsUnavailableException,
/// InternalServerError, InvalidEndpointException, LimitExceededException,
/// TableInUseException, TableNotFoundException, ValidationException
pub(crate) fn convert_create_backup_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::CreateBackupError {
    use aws_sdk_dynamodb_server::error::{CreateBackupError, InternalServerError,
        TableNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => CreateBackupError::TableNotFoundException(
            ddb_err!(TableNotFoundException, opt m)),
        ValidationException(m) => CreateBackupError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => CreateBackupError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => CreateBackupError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DeleteBackup: BackupInUseException, BackupNotFoundException,
/// InternalServerError, InvalidEndpointException, LimitExceededException, ValidationException
pub(crate) fn convert_delete_backup_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DeleteBackupError {
    use aws_sdk_dynamodb_server::error::{DeleteBackupError, BackupNotFoundException,
        InternalServerError, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => DeleteBackupError::BackupNotFoundException(
            ddb_err!(BackupNotFoundException, opt m)),
        ValidationException(m) => DeleteBackupError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DeleteBackupError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DeleteBackupError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DescribeBackup: BackupNotFoundException, InternalServerError,
/// InvalidEndpointException, ValidationException
pub(crate) fn convert_describe_backup_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DescribeBackupError {
    use aws_sdk_dynamodb_server::error::{DescribeBackupError, BackupNotFoundException,
        InternalServerError, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => DescribeBackupError::BackupNotFoundException(
            ddb_err!(BackupNotFoundException, opt m)),
        ValidationException(m) => DescribeBackupError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DescribeBackupError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DescribeBackupError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// ListBackups: InternalServerError, InvalidEndpointException, ValidationException
pub(crate) fn convert_list_backups_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::ListBackupsError {
    use aws_sdk_dynamodb_server::error::{ListBackupsError, InternalServerError, ValidationException};
    use DynamoDbError::*;
    match e {
        ValidationException(m) => ListBackupsError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => ListBackupsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => ListBackupsError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// RestoreTableFromBackup: BackupInUseException, BackupNotFoundException,
/// InternalServerError, InvalidEndpointException, LimitExceededException,
/// TableAlreadyExistsException, TableInUseException, ValidationException
pub(crate) fn convert_restore_table_from_backup_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::RestoreTableFromBackupError {
    use aws_sdk_dynamodb_server::error::{RestoreTableFromBackupError, BackupNotFoundException,
        InternalServerError, TableAlreadyExistsException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => RestoreTableFromBackupError::BackupNotFoundException(
            ddb_err!(BackupNotFoundException, opt m)),
        ResourceInUseException(m) => RestoreTableFromBackupError::TableAlreadyExistsException(
            ddb_err!(TableAlreadyExistsException, opt m)),
        ValidationException(m) => RestoreTableFromBackupError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => RestoreTableFromBackupError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => RestoreTableFromBackupError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DescribeContinuousBackups: InternalServerError, InvalidEndpointException,
/// TableNotFoundException, ValidationException
pub(crate) fn convert_describe_continuous_backups_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DescribeContinuousBackupsError {
    use aws_sdk_dynamodb_server::error::{DescribeContinuousBackupsError, InternalServerError,
        TableNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => DescribeContinuousBackupsError::TableNotFoundException(
            ddb_err!(TableNotFoundException, opt m)),
        ValidationException(m) => DescribeContinuousBackupsError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => DescribeContinuousBackupsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DescribeContinuousBackupsError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// UpdateContinuousBackups: ContinuousBackupsUnavailableException,
/// InternalServerError, InvalidEndpointException, TableNotFoundException, ValidationException
pub(crate) fn convert_update_continuous_backups_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::UpdateContinuousBackupsError {
    use aws_sdk_dynamodb_server::error::{UpdateContinuousBackupsError, InternalServerError,
        TableNotFoundException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => UpdateContinuousBackupsError::TableNotFoundException(
            ddb_err!(TableNotFoundException, opt m)),
        ValidationException(m) => UpdateContinuousBackupsError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => UpdateContinuousBackupsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => UpdateContinuousBackupsError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// RestoreTableToPointInTime: InternalServerError, InvalidEndpointException,
/// InvalidRestoreTimeException, LimitExceededException,
/// PointInTimeRecoveryUnavailableException, TableAlreadyExistsException,
/// TableInUseException, TableNotFoundException, ValidationException
pub(crate) fn convert_restore_table_to_point_in_time_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::RestoreTableToPointInTimeError {
    use aws_sdk_dynamodb_server::error::{RestoreTableToPointInTimeError, InternalServerError,
        TableNotFoundException, TableInUseException, ValidationException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => RestoreTableToPointInTimeError::TableNotFoundException(
            ddb_err!(TableNotFoundException, opt m)),
        ResourceInUseException(m) => RestoreTableToPointInTimeError::TableInUseException(
            ddb_err!(TableInUseException, opt m)),
        ValidationException(m) => RestoreTableToPointInTimeError::ValidationException(
            ddb_err!(ValidationException, req m)),
        InternalServerError(m) => RestoreTableToPointInTimeError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => RestoreTableToPointInTimeError::InternalServerError(to_ddb_ise(&other)),
    }
}

/// DescribeLimits: InternalServerError, InvalidEndpointException
pub(crate) fn convert_describe_limits_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodb_server::error::DescribeLimitsError {
    use aws_sdk_dynamodb_server::error::{DescribeLimitsError, InternalServerError};
    use DynamoDbError::*;
    match e {
        InternalServerError(m) => DescribeLimitsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DescribeLimitsError::InternalServerError(to_ddb_ise(&other)),
    }
}

// ---------------------------------------------------------------------------
// DynamoDB Streams operation converters
// ---------------------------------------------------------------------------

/// ListStreams: InternalServerError, ResourceNotFoundException, ValidationException
pub(crate) fn convert_list_streams_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodbstreams_server::error::ListStreamsError {
    use aws_sdk_dynamodbstreams_server::error::{ListStreamsError, InternalServerError,
        ResourceNotFoundException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => ListStreamsError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        InternalServerError(m) => ListStreamsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => ListStreamsError::InternalServerError(to_streams_ise(&other)),
    }
}

/// DescribeStream: InternalServerError, ResourceNotFoundException, ValidationException
pub(crate) fn convert_describe_stream_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodbstreams_server::error::DescribeStreamError {
    use aws_sdk_dynamodbstreams_server::error::{DescribeStreamError, InternalServerError,
        ResourceNotFoundException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => DescribeStreamError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        InternalServerError(m) => DescribeStreamError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => DescribeStreamError::InternalServerError(to_streams_ise(&other)),
    }
}

/// GetShardIterator: InternalServerError, ResourceNotFoundException,
/// TrimmedDataAccessException, ValidationException
pub(crate) fn convert_get_shard_iterator_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodbstreams_server::error::GetShardIteratorError {
    use aws_sdk_dynamodbstreams_server::error::{GetShardIteratorError, InternalServerError,
        ResourceNotFoundException};
    use DynamoDbError::*;
    match e {
        ResourceNotFoundException(m) => GetShardIteratorError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        InternalServerError(m) => GetShardIteratorError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => GetShardIteratorError::InternalServerError(to_streams_ise(&other)),
    }
}

/// GetRecords: ExpiredIteratorException, InternalServerError, LimitExceededException,
/// ResourceNotFoundException, TrimmedDataAccessException, ValidationException
pub(crate) fn convert_get_records_error(
    e: DynamoDbError,
) -> aws_sdk_dynamodbstreams_server::error::GetRecordsError {
    use aws_sdk_dynamodbstreams_server::error::{GetRecordsError, ExpiredIteratorException,
        InternalServerError, LimitExceededException, ResourceNotFoundException};
    use DynamoDbError::*;
    match e {
        ExpiredIteratorException(m) => GetRecordsError::ExpiredIteratorException(
            ddb_err!(ExpiredIteratorException, opt m)),
        ResourceNotFoundException(m) => GetRecordsError::ResourceNotFoundException(
            ddb_err!(ResourceNotFoundException, opt m)),
        InternalServerError(m) => GetRecordsError::InternalServerError(
            ddb_err!(InternalServerError, opt m)),
        other => GetRecordsError::InternalServerError(to_streams_ise(&other)),
    }
}
