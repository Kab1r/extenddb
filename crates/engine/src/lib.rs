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

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;

/// Convert a `StorageError` into a sanitized `DynamoDbError`, logging internal details.
///
/// Use this for storage calls that don't go through `storage_err_to_dynamo`
/// (e.g., tagging, metadata operations that return `StorageError` directly).
pub(crate) fn sanitize_storage_error(e: extenddb_storage::error::StorageError) -> DynamoDbError {
    tracing::error!(internal_error = %e, "storage internal error");
    DynamoDbError::InternalServerError("Internal server error".to_owned())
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
