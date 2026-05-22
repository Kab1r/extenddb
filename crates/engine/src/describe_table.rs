// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use extenddb_core::error::DynamoDbError;
use aws_sdk_dynamodb_server::input::DescribeTableInput;
use aws_sdk_dynamodb_server::output::DescribeTableOutput;
use extenddb_core::validation::validate_table_name;

use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;

pub async fn handle_describe_table(
    input: DescribeTableInput,
    ctx: &OperationContext,
) -> Result<DescribeTableOutput, DynamoDbError> {
    validate_table_name(input.table_name.as_str(), &ctx.limits)?;

    let table_desc = ctx
        .storage
        .describe_table(&ctx.account_id, input)
        .await
        .map_err(storage_err_to_dynamo)?;

    let output = DescribeTableOutput {
        table: Some(table_desc),
    };
    Ok(output)
}
