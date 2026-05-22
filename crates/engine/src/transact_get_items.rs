// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TransactGetItems` operation handler.

use aws_sdk_dynamodb_server::model::ItemResponseList;
use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{apply_projection, parse_projection, tokenize_for};
use aws_sdk_dynamodb_server::input::TransactGetItemsInput;
use aws_sdk_dynamodb_server::model::{ItemResponse, ReturnConsumedCapacity};
use aws_sdk_dynamodb_server::output::TransactGetItemsOutput;
use extenddb_core::types::item_size_bytes;
use extenddb_core::validation::{item_to_wire_map, wire_map_to_item};
use extenddb_storage::TransactGetOp;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;

/// Maximum number of items in a single `TransactGetItems` request.
const MAX_TRANSACT_GET_ITEMS: usize = 100;

/// Handle a `TransactGetItems` request.
///
/// Reads up to 100 items atomically in a single consistent snapshot.
/// All items are returned in the same order as the request.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_transact_get_items(
    input: TransactGetItemsInput,
    ctx: &OperationContext,
) -> Result<TransactGetItemsOutput, DynamoDbError> {
    if input.transact_items.inner().is_empty() {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned(),
        ));
    }

    if input.transact_items.inner().len() > MAX_TRANSACT_GET_ITEMS {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '[{}]' at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to 100",
            input
                .transact_items
                .inner()
                .iter()
                .map(|_| "TransactGetItem")
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    // Dedup check: no two operations on the same (table, key) pair.
    let mut seen_keys: std::collections::HashSet<String> =
        std::collections::HashSet::with_capacity(input.transact_items.inner().len());
    for tgi in input.transact_items.inner() {
        let dedup_key = format!(
            "{}|{:?}",
            tgi.get.table_name.as_str(),
            tgi.get.key
                .iter()
                .map(|(k, v)| format!("{}: {:?}", k.as_str(), v))
                .collect::<Vec<_>>()
        );
        if !seen_keys.insert(dedup_key) {
            return Err(DynamoDbError::ValidationException(
                "Transaction request cannot include multiple operations on one item".to_owned(),
            ));
        }
    }

    let mut key_infos = Vec::with_capacity(input.transact_items.inner().len());
    for tgi in input.transact_items.inner() {
        let key_info = ctx
            .storage
            .table_key_info(&ctx.account_id, tgi.get.table_name.as_str())
            .await
            .map_err(storage_err_to_dynamo)?;
        key_infos.push(key_info);
    }

    // Convert wire keys to internal Items for storage.
    let key_items: Vec<extenddb_core::types::Item> = input
        .transact_items
        .inner()
        .iter()
        .map(|tgi| wire_map_to_item(&tgi.get.key))
        .collect();

    // Build storage operations
    let ops: Vec<TransactGetOp<'_>> = key_items
        .iter()
        .zip(key_infos.iter())
        .map(|(key, ki)| TransactGetOp {
            key_info: ki,
            key,
        })
        .collect();

    let items = ctx
        .storage
        .transact_get_items(&ops)
        .await
        .map_err(storage_err_to_dynamo)?;

    // Capacity metering: RCU rounded per item, then summed (M-1).
    // TransactGetItems is always strongly consistent.
    let mut per_table_rcu: std::collections::HashMap<String, f64> =
        std::collections::HashMap::new();
    let _rcu: f64 = items
        .iter()
        .zip(input.transact_items.inner().iter())
        .filter_map(|(opt, tgi)| opt.as_ref().map(|item| (item, tgi.get.table_name.as_str())))
        .map(|(item, table_name)| {
            let item_rcu = capacity_helpers::read_capacity_units(item_size_bytes(item), true);
            *per_table_rcu.entry(table_name.to_owned()).or_default() += item_rcu;
            item_rcu
        })
        .sum();

    // Apply per-item projection and convert results back to wire format.
    let responses_vec: Vec<ItemResponse> = items
        .into_iter()
        .zip(input.transact_items.inner().iter())
        .map(|(opt, tgi)| {
            let maps = build_expression_maps(tgi.get.expression_attribute_names.as_ref(), None);
            if let Some(ref proj_str) = tgi.get.projection_expression {
                let proj_tokens = tokenize_for(
                    proj_str,
                    ctx.limits.max_expression_tokens,
                    "ProjectionExpression",
                )?;
                let projection = parse_projection(&proj_tokens)?;
                let mut extra_names = std::collections::HashSet::new();
                for path in &projection {
                    for el in path {
                        if let extenddb_core::expression::PathElement::Attribute(name) = el {
                            if let Some(ref_name) = name.strip_prefix('#') {
                                extra_names.insert(ref_name.to_owned());
                            }
                        }
                    }
                }
                extenddb_core::expression::validate_unused_attributes(
                    &maps.names,
                    &maps.values,
                    &[],
                    &[],
                    &extra_names,
                    &std::collections::HashSet::new(),
                )?;
                let item = opt
                    .map(|item| apply_projection(&item, &projection, &maps))
                    .transpose()?
                    .map(|i| item_to_wire_map(&i));
                Ok(ItemResponse { item })
            } else {
                extenddb_core::expression::validate_unused_attributes(
                    &maps.names,
                    &maps.values,
                    &[],
                    &[],
                    &std::collections::HashSet::new(),
                    &std::collections::HashSet::new(),
                )?;
                Ok(ItemResponse {
                    item: opt.as_ref().map(|i| item_to_wire_map(i)),
                })
            }
        })
        .collect::<Result<Vec<_>, DynamoDbError>>()?;

    let responses = ItemResponseList::try_from(responses_vec)
        .map_err(|_| DynamoDbError::InternalServerError("Internal server error".to_owned()))?;

    let consumed_capacity = capacity_helpers::batch_read_capacity(
        input
            .return_consumed_capacity
            .unwrap_or(ReturnConsumedCapacity::None),
        per_table_rcu.iter().map(|(t, cu)| (t.as_str(), *cu)),
    );

    let output = TransactGetItemsOutput {
        responses: Some(responses),
        consumed_capacity,
    };
    Ok(output)
}
