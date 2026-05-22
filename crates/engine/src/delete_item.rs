// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DeleteItem` operation handler.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use aws_sdk_dynamodb_server::input::DeleteItemInput;
use aws_sdk_dynamodb_server::model::{
    ReturnConsumedCapacity, ReturnItemCollectionMetrics, ReturnValue as ReturnValues,
    ReturnValuesOnConditionCheckFailure,
};
use aws_sdk_dynamodb_server::output::DeleteItemOutput;
use extenddb_core::types::item_size_bytes;
use extenddb_core::validation::{item_to_wire_map, wire_map_to_item};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::{storage_err_to_dynamo, storage_err_to_dynamo_with_ccf};
use crate::expression_helpers::resolve_condition;
use crate::stream_capture;

/// Handle a `DeleteItem` request.
///
/// Validates the input, deletes the item, and returns the old item if requested.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_delete_item(
    input: DeleteItemInput,
    ctx: &OperationContext,
) -> Result<DeleteItemOutput, DynamoDbError> {
    let key_info = ctx
        .table_key_info(input.table_name.as_str())
        .await
        .map_err(storage_err_to_dynamo)?;

    extenddb_core::validation::validate_delete_item(
        &input,
        &ctx.limits,
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )?;

    // Convert legacy Expected map from AttributeName keys to String keys.
    let expected_as_str: Option<HashMap<String, aws_sdk_dynamodb_server::model::ExpectedAttributeValue>> =
        input.expected.as_ref().map(|m| {
            m.iter()
                .map(|(k, v)| (k.as_str().to_owned(), v.clone()))
                .collect()
        });

    let (condition, maps) = resolve_condition(
        input.condition_expression.as_deref(),
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        expected_as_str.as_ref(),
        input.conditional_operator,
        &ctx.limits,
    )?;

    if input.expected.is_none() || input.expected.as_ref().is_some_and(|m| m.is_empty()) {
        let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &[],
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
        )?;
    }

    let return_old = matches!(input.return_values, Some(ref rv) if rv == &ReturnValues::AllOld);

    // Convert wire key to internal Item for storage.
    let key_item = wire_map_to_item(&input.key);

    let view_type = stream_capture::stream_view_type(&key_info);
    let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
        view_type: vt,
        user_identity: None,
        region: ctx.region.clone(),
    });
    let need_old_for_stream = stream.is_some();

    let old_item = ctx
        .storage
        .delete_item(
            &key_info,
            &key_item,
            return_old || need_old_for_stream,
            condition.as_ref(),
            &maps,
            stream.as_ref(),
        )
        .await
        .map_err(|e| {
            storage_err_to_dynamo_with_ccf(
                e,
                input
                    .return_values_on_condition_check_failure
                    .unwrap_or(ReturnValuesOnConditionCheckFailure::None),
            )
        })?;

    // Stream records are now captured atomically within the storage transaction.

    // Capacity metering: WCU based on deleted item size (or key size if item didn't exist).
    let wcu = capacity_helpers::write_capacity_units(
        old_item
            .as_ref()
            .map_or_else(|| item_size_bytes(&key_item), item_size_bytes),
    );

    let output = DeleteItemOutput {
        attributes: if return_old {
            old_item.map(|i| item_to_wire_map(&i))
        } else {
            None
        },
        consumed_capacity: capacity_helpers::write_capacity(
            input
                .return_consumed_capacity
                .unwrap_or(ReturnConsumedCapacity::None),
            input.table_name.as_str(),
            wcu,
        ),
        item_collection_metrics: capacity_helpers::item_metrics(
            input
                .return_item_collection_metrics
                .unwrap_or(ReturnItemCollectionMetrics::None),
            &key_info.key_schema,
            &key_item,
            key_info.has_lsi,
        ),
    };
    Ok(output)
}
