// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use extenddb_core::error::DynamoDbError;
use aws_sdk_dynamodb_server::input::DeleteTableInput;
use aws_sdk_dynamodb_server::output::DeleteTableOutput;
use extenddb_core::validation::validate_table_name;

use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;

pub async fn handle_delete_table(
    input: DeleteTableInput,
    ctx: &OperationContext,
) -> Result<DeleteTableOutput, DynamoDbError> {
    validate_table_name(input.table_name.as_str(), &ctx.limits)?;

    let table_desc = ctx
        .storage
        .delete_table(&ctx.account_id, input)
        .await
        .map_err(storage_err_to_dynamo)?;

    let output = DeleteTableOutput {
        table_description: Some(table_desc),
    };
    Ok(output)
}
