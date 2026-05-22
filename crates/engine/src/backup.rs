// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Engine handlers for DynamoDB backup and point-in-time recovery operations.

use aws_sdk_dynamodb_server::input::{
    CreateBackupInput, DeleteBackupInput, DescribeBackupInput, DescribeContinuousBackupsInput,
    ListBackupsInput, RestoreTableFromBackupInput, RestoreTableToPointInTimeInput,
    UpdateContinuousBackupsInput,
};
use aws_sdk_dynamodb_server::output::{
    CreateBackupOutput, DeleteBackupOutput, DescribeBackupOutput, DescribeContinuousBackupsOutput,
    ListBackupsOutput, RestoreTableFromBackupOutput, RestoreTableToPointInTimeOutput,
    UpdateContinuousBackupsOutput,
};
use extenddb_core::error::DynamoDbError;

use crate::OperationContext;

/// Handle `CreateBackup`.
pub(crate) async fn handle_create_backup(
    input: CreateBackupInput,
    ctx: &OperationContext,
) -> Result<CreateBackupOutput, DynamoDbError> {
    let details = ctx
        .storage
        .create_backup(
            &ctx.account_id,
            input.table_name.as_str(),
            input.backup_name.as_str(),
        )
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(CreateBackupOutput {
        backup_details: Some(details),
    })
}

/// Handle `DescribeBackup`.
pub(crate) async fn handle_describe_backup(
    input: DescribeBackupInput,
    ctx: &OperationContext,
) -> Result<DescribeBackupOutput, DynamoDbError> {
    let desc = ctx
        .storage
        .describe_backup(input.backup_arn.as_str())
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(DescribeBackupOutput {
        backup_description: Some(desc),
    })
}

/// Handle `ListBackups`.
pub(crate) async fn handle_list_backups(
    input: ListBackupsInput,
    ctx: &OperationContext,
) -> Result<ListBackupsOutput, DynamoDbError> {
    let table_name = input.table_name.as_ref().map(|t| t.as_str());
    let summaries = ctx
        .storage
        .list_backups(&ctx.account_id, table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(ListBackupsOutput {
        backup_summaries: Some(summaries),
        last_evaluated_backup_arn: None,
    })
}

/// Handle `DeleteBackup`.
pub(crate) async fn handle_delete_backup(
    input: DeleteBackupInput,
    ctx: &OperationContext,
) -> Result<DeleteBackupOutput, DynamoDbError> {
    let desc = ctx
        .storage
        .delete_backup(input.backup_arn.as_str())
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(DeleteBackupOutput {
        backup_description: Some(desc),
    })
}

/// Handle `RestoreTableFromBackup`.
pub(crate) async fn handle_restore_table_from_backup(
    input: RestoreTableFromBackupInput,
    ctx: &OperationContext,
) -> Result<RestoreTableFromBackupOutput, DynamoDbError> {
    let desc = ctx
        .storage
        .restore_table_from_backup(
            &ctx.account_id,
            input.target_table_name.as_str(),
            input.backup_arn.as_str(),
        )
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(RestoreTableFromBackupOutput {
        table_description: Some(desc),
    })
}

/// Handle `DescribeContinuousBackups`.
pub(crate) async fn handle_describe_continuous_backups(
    input: DescribeContinuousBackupsInput,
    ctx: &OperationContext,
) -> Result<DescribeContinuousBackupsOutput, DynamoDbError> {
    let desc = ctx
        .storage
        .describe_continuous_backups(&ctx.account_id, input.table_name.as_str())
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(DescribeContinuousBackupsOutput {
        continuous_backups_description: Some(desc),
    })
}

/// Handle `UpdateContinuousBackups`.
pub(crate) async fn handle_update_continuous_backups(
    input: UpdateContinuousBackupsInput,
    ctx: &OperationContext,
) -> Result<UpdateContinuousBackupsOutput, DynamoDbError> {
    let pitr_enabled = input
        .point_in_time_recovery_specification
        .point_in_time_recovery_enabled;

    let desc = ctx
        .storage
        .update_continuous_backups(&ctx.account_id, input.table_name.as_str(), pitr_enabled)
        .await
        .map_err(storage_err_to_dynamo)?;

    Ok(UpdateContinuousBackupsOutput {
        continuous_backups_description: Some(desc),
    })
}

/// Handle `RestoreTableToPointInTime`.
///
/// Point-in-time recovery is not yet implemented. The previous implementation
/// faked a restore by snapshotting the current table state (ignoring
/// `RestoreDateTime`), which violates tenet 1 (fidelity over features).
/// Until real PITR is implemented, return an error.
pub(crate) async fn handle_restore_table_to_point_in_time(
    _input: RestoreTableToPointInTimeInput,
    _ctx: &OperationContext,
) -> Result<RestoreTableToPointInTimeOutput, DynamoDbError> {
    // TODO(fidelity): Implement real PITR using PostgreSQL temporal/history
    // table approach — item_history table capturing every mutation, DISTINCT ON
    // query to reconstruct state at time T, 35-day retention via background
    // pruning.
    Err(DynamoDbError::ValidationException(
        "Point-in-time recovery restore is not yet supported".to_owned(),
    ))
}

/// Convert storage errors to DynamoDB errors.
fn storage_err_to_dynamo(e: extenddb_storage::error::StorageError) -> DynamoDbError {
    match e {
        extenddb_storage::error::StorageError::TableNotFound(msg) => {
            DynamoDbError::ResourceNotFoundException(msg)
        }
        extenddb_storage::error::StorageError::TableAlreadyExists(msg) => {
            DynamoDbError::ResourceInUseException(msg)
        }
        extenddb_storage::error::StorageError::Validation(msg) => {
            // Backup-not-found errors come through as Validation.
            if msg.contains("Backup not found") {
                DynamoDbError::ResourceNotFoundException(msg)
            } else {
                DynamoDbError::ValidationException(msg)
            }
        }
        other => {
            tracing::error!(internal_error = %other, "backup storage error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
    }
}
