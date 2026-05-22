// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! ExtendDB implementations of the generated Operations traits.
//!
//! These adapters bridge smithy-rs's per-operation trait method dispatch
//! (`aws_sdk_dynamodb_server::service_impl::DynamoDb20120810Operations`) to
//! ExtendDB's engine handlers. Each method is a one-liner that calls the
//! engine and translates the error into the per-op error enum.
//!
//! # Metrics (FIXME)
//! The generated router path does not yet plumb per-request metrics
//! (capacity units consumed, returned item counts, etc.). The `handler.rs`
//! path populated these via `DispatchResult::metrics`; restoring this
//! requires adding an `Arc<Mutex<DispatchMetrics>>` (or atomics) to
//! `OperationContext` so handlers can write metrics through `&self.ctx`,
//! and reading them back in the trait impls before returning. Deferred as
//! a follow-up task (Option B per Task 2.31 decision).

use std::sync::Arc;

use aws_sdk_dynamodb_server::service_impl::DynamoDb20120810Operations;
use aws_sdk_dynamodbstreams_server::service_impl::DynamoDbStreams20120810Operations;
use extenddb_core::limits::LimitsConfig;
use extenddb_engine::OperationContext;

use crate::error_conversion;

/// State shared across all operation methods. Holds a reference to the
/// `OperationContext` that the engine layer expects, plus fields that some
/// engine handlers need beyond the typed input.
#[derive(Clone)]
pub struct ExtendDb {
    pub ctx: Arc<OperationContext>,
    /// Server address string for `DescribeEndpoints`.
    pub server_addr: Arc<str>,
    /// Account-level limits for `DescribeLimits`.
    pub limits: Arc<LimitsConfig>,
}

impl ExtendDb {
    pub fn new(ctx: Arc<OperationContext>, server_addr: Arc<str>, limits: Arc<LimitsConfig>) -> Self {
        Self { ctx, server_addr, limits }
    }
}

impl DynamoDb20120810Operations for ExtendDb {
    // --- Item operations ---

    async fn get_item(
        &self,
        input: aws_sdk_dynamodb_server::input::GetItemInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::GetItemOutput,
        aws_sdk_dynamodb_server::error::GetItemError,
    > {
        extenddb_engine::handle_get_item(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_get_item_error)
    }

    async fn put_item(
        &self,
        input: aws_sdk_dynamodb_server::input::PutItemInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::PutItemOutput,
        aws_sdk_dynamodb_server::error::PutItemError,
    > {
        extenddb_engine::handle_put_item(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_put_item_error)
    }

    async fn update_item(
        &self,
        input: aws_sdk_dynamodb_server::input::UpdateItemInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::UpdateItemOutput,
        aws_sdk_dynamodb_server::error::UpdateItemError,
    > {
        extenddb_engine::handle_update_item(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_update_item_error)
    }

    async fn delete_item(
        &self,
        input: aws_sdk_dynamodb_server::input::DeleteItemInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DeleteItemOutput,
        aws_sdk_dynamodb_server::error::DeleteItemError,
    > {
        extenddb_engine::handle_delete_item(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_delete_item_error)
    }

    async fn query(
        &self,
        input: aws_sdk_dynamodb_server::input::QueryInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::QueryOutput,
        aws_sdk_dynamodb_server::error::QueryError,
    > {
        extenddb_engine::handle_query(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_query_error)
    }

    async fn scan(
        &self,
        input: aws_sdk_dynamodb_server::input::ScanInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::ScanOutput,
        aws_sdk_dynamodb_server::error::ScanError,
    > {
        extenddb_engine::handle_scan(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_scan_error)
    }

    // --- Batch / transact operations ---

    async fn batch_get_item(
        &self,
        input: aws_sdk_dynamodb_server::input::BatchGetItemInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::BatchGetItemOutput,
        aws_sdk_dynamodb_server::error::BatchGetItemError,
    > {
        extenddb_engine::handle_batch_get_item(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_batch_get_item_error)
    }

    async fn batch_write_item(
        &self,
        input: aws_sdk_dynamodb_server::input::BatchWriteItemInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::BatchWriteItemOutput,
        aws_sdk_dynamodb_server::error::BatchWriteItemError,
    > {
        extenddb_engine::handle_batch_write_item(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_batch_write_item_error)
    }

    async fn transact_get_items(
        &self,
        input: aws_sdk_dynamodb_server::input::TransactGetItemsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::TransactGetItemsOutput,
        aws_sdk_dynamodb_server::error::TransactGetItemsError,
    > {
        extenddb_engine::handle_transact_get_items(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_transact_get_items_error)
    }

    async fn transact_write_items(
        &self,
        input: aws_sdk_dynamodb_server::input::TransactWriteItemsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::TransactWriteItemsOutput,
        aws_sdk_dynamodb_server::error::TransactWriteItemsError,
    > {
        extenddb_engine::handle_transact_write_items(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_transact_write_items_error)
    }

    // --- Table management ---

    async fn create_table(
        &self,
        input: aws_sdk_dynamodb_server::input::CreateTableInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::CreateTableOutput,
        aws_sdk_dynamodb_server::error::CreateTableError,
    > {
        extenddb_engine::handle_create_table(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_create_table_error)
    }

    async fn delete_table(
        &self,
        input: aws_sdk_dynamodb_server::input::DeleteTableInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DeleteTableOutput,
        aws_sdk_dynamodb_server::error::DeleteTableError,
    > {
        extenddb_engine::handle_delete_table(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_delete_table_error)
    }

    async fn describe_table(
        &self,
        input: aws_sdk_dynamodb_server::input::DescribeTableInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeTableOutput,
        aws_sdk_dynamodb_server::error::DescribeTableError,
    > {
        extenddb_engine::handle_describe_table(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_describe_table_error)
    }

    async fn update_table(
        &self,
        input: aws_sdk_dynamodb_server::input::UpdateTableInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::UpdateTableOutput,
        aws_sdk_dynamodb_server::error::UpdateTableError,
    > {
        extenddb_engine::handle_update_table(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_update_table_error)
    }

    async fn list_tables(
        &self,
        input: aws_sdk_dynamodb_server::input::ListTablesInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::ListTablesOutput,
        aws_sdk_dynamodb_server::error::ListTablesError,
    > {
        extenddb_engine::handle_list_tables(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_list_tables_error)
    }

    // --- Tagging ---

    async fn tag_resource(
        &self,
        input: aws_sdk_dynamodb_server::input::TagResourceInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::TagResourceOutput,
        aws_sdk_dynamodb_server::error::TagResourceError,
    > {
        extenddb_engine::handle_tag_resource(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_tag_resource_error)
    }

    async fn untag_resource(
        &self,
        input: aws_sdk_dynamodb_server::input::UntagResourceInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::UntagResourceOutput,
        aws_sdk_dynamodb_server::error::UntagResourceError,
    > {
        extenddb_engine::handle_untag_resource(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_untag_resource_error)
    }

    async fn list_tags_of_resource(
        &self,
        input: aws_sdk_dynamodb_server::input::ListTagsOfResourceInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::ListTagsOfResourceOutput,
        aws_sdk_dynamodb_server::error::ListTagsOfResourceError,
    > {
        extenddb_engine::handle_list_tags_of_resource(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_list_tags_of_resource_error)
    }

    // --- TTL ---

    async fn update_time_to_live(
        &self,
        input: aws_sdk_dynamodb_server::input::UpdateTimeToLiveInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::UpdateTimeToLiveOutput,
        aws_sdk_dynamodb_server::error::UpdateTimeToLiveError,
    > {
        extenddb_engine::handle_update_time_to_live(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_update_time_to_live_error)
    }

    async fn describe_time_to_live(
        &self,
        input: aws_sdk_dynamodb_server::input::DescribeTimeToLiveInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeTimeToLiveOutput,
        aws_sdk_dynamodb_server::error::DescribeTimeToLiveError,
    > {
        extenddb_engine::handle_describe_time_to_live(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_describe_time_to_live_error)
    }

    // --- Backup / restore ---

    async fn create_backup(
        &self,
        input: aws_sdk_dynamodb_server::input::CreateBackupInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::CreateBackupOutput,
        aws_sdk_dynamodb_server::error::CreateBackupError,
    > {
        extenddb_engine::handle_create_backup(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_create_backup_error)
    }

    async fn delete_backup(
        &self,
        input: aws_sdk_dynamodb_server::input::DeleteBackupInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DeleteBackupOutput,
        aws_sdk_dynamodb_server::error::DeleteBackupError,
    > {
        extenddb_engine::handle_delete_backup(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_delete_backup_error)
    }

    async fn describe_backup(
        &self,
        input: aws_sdk_dynamodb_server::input::DescribeBackupInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeBackupOutput,
        aws_sdk_dynamodb_server::error::DescribeBackupError,
    > {
        extenddb_engine::handle_describe_backup(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_describe_backup_error)
    }

    async fn list_backups(
        &self,
        input: aws_sdk_dynamodb_server::input::ListBackupsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::ListBackupsOutput,
        aws_sdk_dynamodb_server::error::ListBackupsError,
    > {
        extenddb_engine::handle_list_backups(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_list_backups_error)
    }

    async fn restore_table_from_backup(
        &self,
        input: aws_sdk_dynamodb_server::input::RestoreTableFromBackupInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::RestoreTableFromBackupOutput,
        aws_sdk_dynamodb_server::error::RestoreTableFromBackupError,
    > {
        extenddb_engine::handle_restore_table_from_backup(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_restore_table_from_backup_error)
    }

    async fn describe_continuous_backups(
        &self,
        input: aws_sdk_dynamodb_server::input::DescribeContinuousBackupsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeContinuousBackupsOutput,
        aws_sdk_dynamodb_server::error::DescribeContinuousBackupsError,
    > {
        extenddb_engine::handle_describe_continuous_backups(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_describe_continuous_backups_error)
    }

    async fn update_continuous_backups(
        &self,
        input: aws_sdk_dynamodb_server::input::UpdateContinuousBackupsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::UpdateContinuousBackupsOutput,
        aws_sdk_dynamodb_server::error::UpdateContinuousBackupsError,
    > {
        extenddb_engine::handle_update_continuous_backups(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_update_continuous_backups_error)
    }

    async fn restore_table_to_point_in_time(
        &self,
        input: aws_sdk_dynamodb_server::input::RestoreTableToPointInTimeInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::RestoreTableToPointInTimeOutput,
        aws_sdk_dynamodb_server::error::RestoreTableToPointInTimeError,
    > {
        extenddb_engine::handle_restore_table_to_point_in_time(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_restore_table_to_point_in_time_error)
    }

    // --- Control-plane / informational ---

    // describe_endpoints: Error = Infallible, so returns Output directly (not Result).
    async fn describe_endpoints(
        &self,
        _input: aws_sdk_dynamodb_server::input::DescribeEndpointsInput,
    ) -> aws_sdk_dynamodb_server::output::DescribeEndpointsOutput {
        // Ignore the error: DescribeEndpoints is infallible; on failure return empty endpoints.
        extenddb_engine::handle_describe_endpoints(&self.server_addr)
            .unwrap_or_else(|_| aws_sdk_dynamodb_server::output::DescribeEndpointsOutput {
                endpoints: vec![],
            })
    }

    async fn describe_limits(
        &self,
        _input: aws_sdk_dynamodb_server::input::DescribeLimitsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeLimitsOutput,
        aws_sdk_dynamodb_server::error::DescribeLimitsError,
    > {
        extenddb_engine::handle_describe_limits(&self.limits, &self.ctx)
            .map_err(error_conversion::convert_describe_limits_error)
    }

    // import_table / export_table_to_point_in_time are handled by the
    // target_router fast-path before reaching smithy-rs. No override needed here.

    // The 4 unsupported import/export ops also short-circuit in target_router,
    // but we override them here as a safety net to avoid the trait's panic default
    // in case routing ever changes.

    async fn describe_import(
        &self,
        _input: aws_sdk_dynamodb_server::input::DescribeImportInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeImportOutput,
        aws_sdk_dynamodb_server::error::DescribeImportError,
    > {
        Err(aws_sdk_dynamodb_server::error::DescribeImportError::ValidationException(
            aws_sdk_dynamodb_server::error::ValidationException::builder()
                .message("DescribeImport is not supported".to_owned())
                .build()
                .expect("ValidationException message is required"),
        ))
    }

    async fn describe_export(
        &self,
        _input: aws_sdk_dynamodb_server::input::DescribeExportInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::DescribeExportOutput,
        aws_sdk_dynamodb_server::error::DescribeExportError,
    > {
        Err(aws_sdk_dynamodb_server::error::DescribeExportError::ValidationException(
            aws_sdk_dynamodb_server::error::ValidationException::builder()
                .message("DescribeExport is not supported".to_owned())
                .build()
                .expect("ValidationException message is required"),
        ))
    }

    async fn list_imports(
        &self,
        _input: aws_sdk_dynamodb_server::input::ListImportsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::ListImportsOutput,
        aws_sdk_dynamodb_server::error::ListImportsError,
    > {
        Err(aws_sdk_dynamodb_server::error::ListImportsError::ValidationException(
            aws_sdk_dynamodb_server::error::ValidationException::builder()
                .message("ListImports is not supported".to_owned())
                .build()
                .expect("ValidationException message is required"),
        ))
    }

    async fn list_exports(
        &self,
        _input: aws_sdk_dynamodb_server::input::ListExportsInput,
    ) -> Result<
        aws_sdk_dynamodb_server::output::ListExportsOutput,
        aws_sdk_dynamodb_server::error::ListExportsError,
    > {
        Err(aws_sdk_dynamodb_server::error::ListExportsError::ValidationException(
            aws_sdk_dynamodb_server::error::ValidationException::builder()
                .message("ListExports is not supported".to_owned())
                .build()
                .expect("ValidationException message is required"),
        ))
    }

    // Every other operation method (global tables, contributor insights, PartiQL,
    // resource policies, etc.) is intentionally not overridden — the trait's
    // default implementation panics with "operation not implemented".
}

impl DynamoDbStreams20120810Operations for ExtendDb {
    async fn list_streams(
        &self,
        input: aws_sdk_dynamodbstreams_server::input::ListStreamsInput,
    ) -> Result<
        aws_sdk_dynamodbstreams_server::output::ListStreamsOutput,
        aws_sdk_dynamodbstreams_server::error::ListStreamsError,
    > {
        extenddb_engine::handle_list_streams(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_list_streams_error)
    }

    async fn describe_stream(
        &self,
        input: aws_sdk_dynamodbstreams_server::input::DescribeStreamInput,
    ) -> Result<
        aws_sdk_dynamodbstreams_server::output::DescribeStreamOutput,
        aws_sdk_dynamodbstreams_server::error::DescribeStreamError,
    > {
        extenddb_engine::handle_describe_stream(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_describe_stream_error)
    }

    async fn get_shard_iterator(
        &self,
        input: aws_sdk_dynamodbstreams_server::input::GetShardIteratorInput,
    ) -> Result<
        aws_sdk_dynamodbstreams_server::output::GetShardIteratorOutput,
        aws_sdk_dynamodbstreams_server::error::GetShardIteratorError,
    > {
        extenddb_engine::handle_get_shard_iterator(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_get_shard_iterator_error)
    }

    async fn get_records(
        &self,
        input: aws_sdk_dynamodbstreams_server::input::GetRecordsInput,
    ) -> Result<
        aws_sdk_dynamodbstreams_server::output::GetRecordsOutput,
        aws_sdk_dynamodbstreams_server::error::GetRecordsError,
    > {
        extenddb_engine::handle_get_records(input, &self.ctx)
            .await
            .map_err(error_conversion::convert_get_records_error)
    }
}
