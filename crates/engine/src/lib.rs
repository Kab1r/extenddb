// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Operation dispatch and business logic for extenddb.
//!
//! This crate sits between the HTTP server and the storage layer. It validates
//! inputs, dispatches operations by name, and translates storage errors into
//! `DynamoDB`-format error responses.

mod backup;
mod batch_get_item;
mod batch_write_item;
pub mod capacity_helpers;
mod create_table;
mod delete_item;
mod delete_table;
mod describe_endpoints;
mod describe_limits;
mod describe_table;
mod expected;
mod expression_helpers;
mod get_item;
mod import_export;
mod import_export_io;
mod index_helpers;
mod legacy_filter;
mod list_tables;
mod put_item;
mod query;
mod read_helpers;
mod scan;
pub mod stream_capture;
mod streams;
mod tagging;
mod transact_get_items;
mod transact_write_helpers;
mod transact_write_items;
mod ttl;
mod update_item;
mod update_table;

pub use backup::{
    handle_create_backup, handle_delete_backup, handle_describe_backup,
    handle_describe_continuous_backups, handle_list_backups, handle_restore_table_from_backup,
    handle_restore_table_to_point_in_time, handle_update_continuous_backups,
};
pub use batch_get_item::handle_batch_get_item;
pub use batch_write_item::handle_batch_write_item;
pub use create_table::handle_create_table;
pub use delete_item::handle_delete_item;
pub use delete_table::handle_delete_table;
pub use describe_endpoints::handle_describe_endpoints;
pub use describe_limits::handle_describe_limits;
pub use describe_table::handle_describe_table;
pub use get_item::handle_get_item;
pub use import_export::{handle_export_table, handle_import_table};
pub use list_tables::handle_list_tables;
pub use put_item::handle_put_item;
pub use query::handle_query;
pub use scan::handle_scan;
pub use streams::{
    handle_describe_stream, handle_get_records, handle_get_shard_iterator, handle_list_streams,
};
pub use tagging::{handle_list_tags_of_resource, handle_tag_resource, handle_untag_resource};
pub use transact_get_items::handle_transact_get_items;
pub use transact_write_items::handle_transact_write_items;
pub use ttl::{handle_describe_time_to_live, handle_update_time_to_live};
pub use update_item::handle_update_item;
pub use update_table::handle_update_table;

use std::path::PathBuf;
use std::sync::Arc;

use aws_smithy_http_server::protocol::aws_json_10::AwsJson1_0;
use aws_smithy_http_server::request::FromRequest;
use aws_smithy_http_server::response::IntoResponse;
use bytes::Bytes;
use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use http_body_util::{BodyExt, Full};
use serde::Serialize;

/// Check whether an operation name is recognized by the dispatch table.
///
/// Real DynamoDB validates the operation name before checking authentication.
/// An unknown operation with no auth headers returns `UnknownOperationException`,
/// not `MissingAuthenticationToken`. The server layer calls this before auth.
#[must_use]
pub fn is_known_operation(operation: &str) -> bool {
    matches!(
        operation,
        "CreateTable"
            | "DeleteTable"
            | "DescribeTable"
            | "ListTables"
            | "UpdateTable"
            | "DescribeEndpoints"
            | "DescribeLimits"
            | "PutItem"
            | "GetItem"
            | "DeleteItem"
            | "UpdateItem"
            | "Query"
            | "Scan"
            | "BatchGetItem"
            | "BatchWriteItem"
            | "TransactGetItems"
            | "TransactWriteItems"
            | "DescribeTimeToLive"
            | "UpdateTimeToLive"
            | "TagResource"
            | "UntagResource"
            | "ListTagsOfResource"
            | "DescribeStream"
            | "ListStreams"
            | "GetShardIterator"
            | "GetRecords"
            | "ImportTable"
            | "ExportTableToPointInTime"
            | "CreateBackup"
            | "DescribeBackup"
            | "ListBackups"
            | "DeleteBackup"
            | "RestoreTableFromBackup"
            | "DescribeContinuousBackups"
            | "UpdateContinuousBackups"
            | "RestoreTableToPointInTime"
    )
}

/// Serialize an operation output to JSON, logging and sanitizing any serialization failure.
///
/// Used by legacy handlers that still return `serde_json::Value` (e.g. import/export).
pub(crate) fn serialize_output(
    output: &impl Serialize,
) -> Result<serde_json::Value, DynamoDbError> {
    serde_json::to_value(output).map_err(|e| {
        tracing::error!(internal_error = %e, "failed to serialize operation output");
        DynamoDbError::InternalServerError("Internal server error".to_owned())
    })
}

/// Convert a `StorageError` into a sanitized `DynamoDbError`, logging internal details.
///
/// Use this for storage calls that don't go through `storage_err_to_dynamo`
/// (e.g., tagging, metadata operations that return `StorageError` directly).
pub(crate) fn sanitize_storage_error(e: extenddb_storage::error::StorageError) -> DynamoDbError {
    tracing::error!(internal_error = %e, "storage internal error");
    DynamoDbError::InternalServerError("Internal server error".to_owned())
}

/// Map a serde deserialization error to the appropriate DynamoDB error type.
///
/// Enum validation errors (produced by custom Deserialize impls) contain
/// "validation error detected" and should be returned as `ValidationException`.
/// All other deserialization failures are `SerializationException`.
pub(crate) fn deserialize_error(e: serde_json::Error) -> DynamoDbError {
    let msg = e.to_string();
    if msg.contains("validation error detected")
        || msg.contains("may not be empty")
        || msg.contains("contains duplicates")
    {
        DynamoDbError::ValidationException(msg)
    } else {
        DynamoDbError::SerializationException(format!(
            "Start of structure or map found where not expected: {e}"
        ))
    }
}

/// Pre-validate enum fields in a JSON body and return a combined error if multiple are invalid.
///
/// DynamoDB reports all invalid enum fields together rather than stopping at the first.
/// Each entry is `(json_field_name, api_field_name, valid_values)`.
pub(crate) fn validate_enum_fields(
    body: &serde_json::Value,
    fields: &[(&str, &str, &[&str])],
) -> Result<(), DynamoDbError> {
    let obj = match body.as_object() {
        Some(o) => o,
        None => return Ok(()),
    };
    let mut errors: Vec<String> = Vec::new();
    for &(json_name, api_name, valid) in fields {
        if let Some(val) = obj.get(json_name) {
            if let Some(s) = val.as_str() {
                if !valid.contains(&s) {
                    errors.push(format!(
                        "Value '{s}' at '{api_name}' failed to satisfy constraint: \
                         Member must satisfy enum value set: [{}]",
                        valid.join(", ")
                    ));
                }
            }
        }
    }
    if errors.is_empty() {
        return Ok(());
    }
    let count = errors.len();
    let msg = format!(
        "{count} validation error{} detected: {}",
        if count == 1 { "" } else { "s" },
        errors.join("; ")
    );
    Err(DynamoDbError::ValidationException(msg))
}
///
/// Populated by engine handlers so the server layer can record capacity,
/// returned item counts, and returned byte counts without parsing the JSON
/// response body.
#[derive(Debug, Default)]
pub struct DispatchMetrics {
    /// Consumed read capacity units (full item size, rounded up to 4 KB).
    pub read_capacity_units: f64,
    /// Consumed write capacity units (full item size, rounded up to 1 KB).
    pub write_capacity_units: f64,
    /// Number of items returned to the client.
    pub returned_item_count: u64,
    /// Total bytes of items returned to the client (pre-projection scanned size,
    /// consistent with how DynamoDB charges capacity on scanned data).
    pub returned_bytes: u64,
    /// GSI/LSI name when the operation targets a secondary index.
    /// Used to attribute metrics to the specific index.
    pub index_name: Option<String>,
}

/// Result of an engine dispatch: the JSON response body plus sideband metrics.
#[must_use]
pub struct DispatchResult {
    /// The serialized JSON response body.
    pub body: serde_json::Value,
    /// Sideband metrics for the metrics collector.
    pub metrics: DispatchMetrics,
}

impl DispatchResult {
    /// Create a result with no sideband metrics (control-plane operations).
    pub(crate) fn body_only(body: serde_json::Value) -> Self {
        Self {
            body,
            metrics: DispatchMetrics::default(),
        }
    }
}

/// Context passed to every operation handler.
/// Fix #9: region and `account_id` use Arc<str> to avoid per-request cloning.
///
/// # Catalog Query Discipline (P118)
///
/// For single-table item operations (`GetItem`, `PutItem`, `DeleteItem`,
/// `UpdateItem`, `Query`, `Scan`), the auth layer pre-fetches `TableKeyInfo`
/// and stores it in `pre_fetched_key_info`. Engine handlers MUST use this
/// pre-fetched value instead of calling `storage.table_key_info()` directly.
/// New per-request catalog roundtrips require justification in the discussion
/// file and principal reviewer approval.
pub struct OperationContext {
    pub storage: Arc<dyn extenddb_storage::StorageEngine>,
    pub limits: Arc<LimitsConfig>,
    pub region: Arc<str>,
    pub account_id: Arc<str>,
    /// Allowed directories for import file operations. Empty means imports
    /// are disabled (secure default).
    pub import_paths: Arc<[Arc<PathBuf>]>,
    /// Allowed directories for export file operations. Empty means exports
    /// are disabled (secure default).
    pub export_paths: Arc<[Arc<PathBuf>]>,
    /// Pre-fetched `TableKeyInfo` from the auth layer (P118 optimization #2).
    /// Populated for single-table item-level operations; `None` for table-level
    /// and batch/transact operations.
    pub pre_fetched_key_info: Option<extenddb_core::types::TableKeyInfo>,
}

impl OperationContext {
    /// Return pre-fetched `TableKeyInfo` if available and matching the requested
    /// table, otherwise fetch from storage. This is the single entry point for
    /// obtaining `TableKeyInfo` in engine handlers (P118 Catalog Query Discipline).
    pub(crate) async fn table_key_info(
        &self,
        table_name: &str,
    ) -> Result<extenddb_core::types::TableKeyInfo, extenddb_storage::error::StorageError> {
        if let Some(ref ki) = self.pre_fetched_key_info {
            if ki.table_name == table_name && *ki.account_id == *self.account_id {
                return Ok(ki.clone());
            }
        }
        self.storage
            .table_key_info(&self.account_id, table_name)
            .await
    }
}

/// Build a minimal HTTP request with the given JSON body bytes for deserialization.
///
/// The AWS JSON 1.0 protocol only requires `Content-Type: application/x-amz-json-1.0`.
/// The `accept_header_classifier` passes when there is no `Accept` header, so we
/// omit it to avoid content negotiation failures.
fn make_json_request(body: &[u8]) -> http::Request<Full<Bytes>> {
    http::Request::builder()
        .method("POST")
        .uri("/")
        .header("content-type", "application/x-amz-json-1.0")
        .body(Full::new(Bytes::copy_from_slice(body)))
        .expect("static request is valid")
}

/// Deserialize a typed input from raw JSON bytes using the generated `FromRequest` impl.
async fn deser_input<T>(body: &[u8]) -> Result<T, DynamoDbError>
where
    T: FromRequest<AwsJson1_0, Full<Bytes>>,
    <T as FromRequest<AwsJson1_0, Full<Bytes>>>::Rejection: std::fmt::Display,
{
    let request = make_json_request(body);
    T::from_request(request).await.map_err(|e| {
        let msg = e.to_string();
        if msg.contains("validation")
            || msg.contains("constraint")
            || msg.contains("must not be null")
            || msg.contains("must have length")
        {
            DynamoDbError::ValidationException(msg)
        } else {
            DynamoDbError::SerializationException(format!(
                "Start of structure or map found where not expected: {msg}"
            ))
        }
    })
}

/// Serialize a typed output to `serde_json::Value` using the generated `IntoResponse` impl.
///
/// Consumes the response body bytes, then parses them as JSON.
async fn ser_output<T>(output: T) -> Result<serde_json::Value, DynamoDbError>
where
    T: IntoResponse<AwsJson1_0>,
{
    let response = IntoResponse::<AwsJson1_0>::into_response(output);
    let body = response.into_body();
    let collected = BodyExt::collect(body).await.map_err(|_| {
        DynamoDbError::InternalServerError("Failed to collect response body".to_owned())
    })?;
    let bytes = collected.to_bytes();
    serde_json::from_slice(&bytes).map_err(|e| {
        tracing::error!(internal_error = %e, "failed to parse serialized response as JSON");
        DynamoDbError::InternalServerError("Internal server error".to_owned())
    })
}

/// Dispatch an operation by name.
///
/// Returns the JSON response body and sideband metrics for the metrics collector.
pub async fn dispatch(
    operation: &str,
    body: &[u8],
    ctx: &OperationContext,
    server_addr: &str,
) -> Result<DispatchResult, DynamoDbError> {
    match operation {
        "CreateTable" => {
            let input = deser_input(body).await?;
            let output = handle_create_table(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DeleteTable" => {
            let input = deser_input(body).await?;
            let output = handle_delete_table(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeTable" => {
            let input = deser_input(body).await?;
            let output = handle_describe_table(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "ListTables" => {
            let input = deser_input(body).await?;
            let output = handle_list_tables(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "UpdateTable" => {
            let input = deser_input(body).await?;
            let output = handle_update_table(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeEndpoints" => {
            let output = handle_describe_endpoints(server_addr)?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeLimits" => {
            let output = handle_describe_limits(&ctx.limits, ctx)?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "PutItem" => {
            let input = deser_input(body).await?;
            let output = handle_put_item(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "GetItem" => {
            let input = deser_input(body).await?;
            let output = handle_get_item(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DeleteItem" => {
            let input = deser_input(body).await?;
            let output = handle_delete_item(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "UpdateItem" => {
            let input = deser_input(body).await?;
            let output = handle_update_item(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "Query" => {
            let input = deser_input(body).await?;
            let output = handle_query(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "Scan" => {
            let input = deser_input(body).await?;
            let output = handle_scan(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "BatchGetItem" => {
            let input = deser_input(body).await?;
            let output = handle_batch_get_item(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "BatchWriteItem" => {
            let input = deser_input(body).await?;
            let output = handle_batch_write_item(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "TransactGetItems" => {
            let input = deser_input(body).await?;
            let output = handle_transact_get_items(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "TransactWriteItems" => {
            let input = deser_input(body).await?;
            let output = handle_transact_write_items(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeTimeToLive" => {
            let input = deser_input(body).await?;
            let output = handle_describe_time_to_live(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "UpdateTimeToLive" => {
            let input = deser_input(body).await?;
            let output = handle_update_time_to_live(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "TagResource" => {
            let input = deser_input(body).await?;
            let output = handle_tag_resource(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "UntagResource" => {
            let input = deser_input(body).await?;
            let output = handle_untag_resource(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "ListTagsOfResource" => {
            let input = deser_input(body).await?;
            let output = handle_list_tags_of_resource(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeStream" => {
            let input = deser_input(body).await?;
            let output = handle_describe_stream(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "ListStreams" => {
            let input = deser_input(body).await?;
            let output = handle_list_streams(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "GetShardIterator" => {
            let input = deser_input(body).await?;
            let output = handle_get_shard_iterator(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "GetRecords" => {
            let input = deser_input(body).await?;
            let output = handle_get_records(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "ImportTable" => {
            let input_value: serde_json::Value =
                serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
            handle_import_table(input_value, ctx)
                .await
                .map(DispatchResult::body_only)
        }
        "ExportTableToPointInTime" => {
            let input_value: serde_json::Value =
                serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
            handle_export_table(input_value, ctx)
                .await
                .map(DispatchResult::body_only)
        }
        "CreateBackup" => {
            let input = deser_input(body).await?;
            let output = backup::handle_create_backup(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeBackup" => {
            let input = deser_input(body).await?;
            let output = backup::handle_describe_backup(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "ListBackups" => {
            let input = deser_input(body).await?;
            let output = backup::handle_list_backups(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DeleteBackup" => {
            let input = deser_input(body).await?;
            let output = backup::handle_delete_backup(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "RestoreTableFromBackup" => {
            let input = deser_input(body).await?;
            let output = backup::handle_restore_table_from_backup(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "DescribeContinuousBackups" => {
            let input = deser_input(body).await?;
            let output = backup::handle_describe_continuous_backups(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "UpdateContinuousBackups" => {
            let input = deser_input(body).await?;
            let output = backup::handle_update_continuous_backups(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        "RestoreTableToPointInTime" => {
            let input = deser_input(body).await?;
            let output = backup::handle_restore_table_to_point_in_time(input, ctx).await?;
            ser_output(output).await.map(DispatchResult::body_only)
        }
        _ => Err(DynamoDbError::UnknownOperationException(String::new())),
    }
}

