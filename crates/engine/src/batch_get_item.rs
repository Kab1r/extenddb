// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchGetItem` operation handler.

use std::collections::HashMap;

use aws_sdk_dynamodb_server::model::AttributeName;
use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{apply_projection, parse_projection};
use aws_sdk_dynamodb_server::input::BatchGetItemInput;
use aws_sdk_dynamodb_server::model::ReturnConsumedCapacity;
use aws_sdk_dynamodb_server::output::BatchGetItemOutput;
use extenddb_core::types::{Item, item_size_bytes};
use extenddb_core::validation::{item_to_wire_map, validate_batch_key_only, wire_map_to_item};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;

/// Maximum number of keys across all tables in a single `BatchGetItem` request.
const MAX_BATCH_GET_KEYS: usize = 100;

/// Handle a `BatchGetItem` request.
///
/// Reads items from one or more tables by primary key. Each table's keys are
/// fetched individually via `get_item`. `DynamoDB` limits: max 100 keys total,
/// max 16 MB response size.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_batch_get_item(
    input: BatchGetItemInput,
    ctx: &OperationContext,
) -> Result<BatchGetItemOutput, DynamoDbError> {
    // Validate: RequestItems must not be empty
    if input.request_items.inner().is_empty() {
        return Err(DynamoDbError::ValidationException(
            "The requestItems parameter is required for BatchGetItem".to_owned(),
        ));
    }

    // Validate: per-table keys <= 100 and each table has at least 1 key
    for (table_name, ka) in input.request_items.inner() {
        if ka.keys.inner().len() > MAX_BATCH_GET_KEYS {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value at 'RequestItems.{}.member.Keys' failed to satisfy constraint: \
                 Member must have length less than or equal to 100",
                table_name.as_str()
            )));
        }
        if ka.keys.inner().is_empty() {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '[]' at 'requestItems.{}.member.keys' failed to satisfy constraint: Member must have length greater than or equal to 1",
                table_name.as_str()
            )));
        }
    }

    // Validate: total keys across all tables <= 100
    let total_keys: usize = input
        .request_items
        .inner()
        .values()
        .map(|ka| ka.keys.inner().len())
        .sum();
    if total_keys > MAX_BATCH_GET_KEYS {
        return Err(DynamoDbError::ValidationException(
            "Too many items requested for the BatchGetItem call".to_owned(),
        ));
    }

    let mut responses: HashMap<aws_sdk_dynamodb_server::model::TableArn, Vec<HashMap<AttributeName, aws_sdk_dynamodb_server::model::AttributeValue>>> = HashMap::new();
    let mut total_rcu: f64 = 0.0;
    let mut total_pre_proj_bytes: usize = 0;
    let mut per_table_rcu: HashMap<String, f64> = HashMap::new();

    for (table_name, ka) in input.request_items.inner() {
        let key_info = ctx
            .storage
            .table_key_info(&ctx.account_id, table_name.as_str())
            .await
            .map_err(storage_err_to_dynamo)?;

        // Parse per-table projection. AttributesToGet is desugared into a
        // ProjectionExpression with synthetic name placeholders.
        if ka.projection_expression.is_some()
            && ka
                .attributes_to_get
                .as_ref()
                .is_some_and(|a| !a.inner().is_empty())
        {
            return Err(DynamoDbError::ValidationException(
                "Can not use both expression and non-expression parameters in the same request: \
                 Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"
                    .to_owned(),
            ));
        }

        let (effective_proj_str, extra_proj_names) = if ka.projection_expression.is_some() {
            (ka.projection_expression.clone(), HashMap::<String, AttributeName>::new())
        } else if let Some(attrs) = &ka.attributes_to_get {
            let mut names_map = HashMap::<String, AttributeName>::new();
            let placeholders: Vec<String> = attrs
                .inner()
                .iter()
                .enumerate()
                .map(|(i, attr)| {
                    let placeholder = format!("#_ag{i}");
                    names_map.insert(placeholder.clone(), attr.clone());
                    placeholder
                })
                .collect();
            (Some(placeholders.join(", ")), names_map)
        } else {
            (None, HashMap::new())
        };

        let projection = if let Some(ref proj_str) = effective_proj_str {
            let proj_tokens =
                crate::expression_helpers::tokenize_expression(proj_str, &ctx.limits)?;
            Some(parse_projection(&proj_tokens)?)
        } else {
            None
        };

        // Build expression maps: merge extra proj names with user-provided names.
        let maps = if extra_proj_names.is_empty() {
            build_expression_maps(ka.expression_attribute_names.as_ref(), None)
        } else {
            let mut merged_names: HashMap<String, AttributeName> = ka
                .expression_attribute_names
                .clone()
                .unwrap_or_default()
                .into_iter()
                .collect();
            merged_names.extend(extra_proj_names);
            build_expression_maps(Some(&merged_names), None)
        };

        let mut table_items: Vec<HashMap<AttributeName, aws_sdk_dynamodb_server::model::AttributeValue>> = Vec::new();
        let mut seen_keys: std::collections::HashSet<Vec<u8>> =
            std::collections::HashSet::with_capacity(ka.keys.inner().len());

        for wire_key in ka.keys.inner() {
            let key_bytes = serde_key_for_dedup(wire_key);
            if !seen_keys.insert(key_bytes) {
                return Err(DynamoDbError::ValidationException(
                    "Provided list of item keys contains duplicates".to_owned(),
                ));
            }
            let key_item: Item = wire_map_to_item(wire_key);
            validate_batch_key_only(
                &key_item,
                &key_info.key_schema,
                &key_info.attribute_definitions,
            )?;

            if let Some(item) = ctx
                .storage
                .get_item(&key_info, &key_item)
                .await
                .map_err(storage_err_to_dynamo)?
            {
                let size = item_size_bytes(&item);
                let strongly_consistent = ka.consistent_read == Some(true);
                let item_rcu = capacity_helpers::read_capacity_units(size, strongly_consistent);
                total_rcu += item_rcu;
                *per_table_rcu.entry(table_name.as_str().to_owned()).or_default() += item_rcu;
                total_pre_proj_bytes += size;
                let item = if let Some(ref paths) = projection {
                    apply_projection(&item, paths, &maps)?
                } else {
                    item
                };
                table_items.push(item_to_wire_map(&item));
            }
        }
        responses.insert(table_name.clone(), table_items);
    }

    let consumed_capacity = capacity_helpers::batch_read_capacity(
        input
            .return_consumed_capacity
            .unwrap_or(ReturnConsumedCapacity::None),
        per_table_rcu.iter().map(|(t, cu)| (t.as_str(), *cu)),
    );

    let _ = total_pre_proj_bytes;

    let output = BatchGetItemOutput {
        responses: Some(responses),
        unprocessed_keys: None,
        consumed_capacity,
    };
    Ok(output)
}

fn serde_key_for_dedup(
    key: &std::collections::HashMap<AttributeName, aws_sdk_dynamodb_server::model::AttributeValue>,
) -> Vec<u8> {
    // Use sorted key-value pairs for a stable canonical representation.
    let mut pairs: Vec<_> = key.iter().collect();
    pairs.sort_by_key(|(k, _)| k.as_str());
    format!("{pairs:?}").into_bytes()
}
