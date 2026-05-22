// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `GetItem` operation handler.
//!
//! REQ-DATA-002: `GetItem` with `ConsistentRead`.

use std::collections::HashMap;

use aws_sdk_dynamodb_server::model::AttributeName;
use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    apply_projection, parse_projection, tokenize_for, validate_no_reserved_words,
};
use aws_sdk_dynamodb_server::input::GetItemInput;
use aws_sdk_dynamodb_server::model::ReturnConsumedCapacity;
use aws_sdk_dynamodb_server::output::GetItemOutput;
use extenddb_core::types::item_size_bytes;
use extenddb_core::validation::{item_to_wire_map, wire_map_to_item};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;

/// Handle a `GetItem` request.
///
/// Validates the input, reads the item by primary key, and returns it.
/// A nonexistent item returns an empty response (HTTP 200), not an error.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_get_item(
    input: GetItemInput,
    ctx: &OperationContext,
) -> Result<GetItemOutput, DynamoDbError> {
    let key_info = ctx
        .table_key_info(input.table_name.as_str())
        .await
        .map_err(storage_err_to_dynamo)?;

    extenddb_core::validation::validate_get_item(
        &input,
        &ctx.limits,
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )?;

    let key_item = wire_map_to_item(&input.key);
    let item = ctx
        .storage
        .get_item(&key_info, &key_item)
        .await
        .map_err(storage_err_to_dynamo)?;

    // Capacity metering: full item size pre-projection, rounded up to 4 KB.
    let pre_projection_bytes = item.as_ref().map_or(0, item_size_bytes);
    let strongly_consistent = input.consistent_read == Some(true);
    let rcu = capacity_helpers::read_capacity_units(pre_projection_bytes, strongly_consistent);

    // Apply projection if requested.
    // M4: Mutual exclusivity — real DynamoDB rejects both at once.
    if input.projection_expression.is_some()
        && input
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

    // M2: Use name placeholders to avoid reserved-word collisions when
    // desugaring legacy AttributesToGet into a ProjectionExpression.
    // extra_proj_names: HashMap<String, AttributeName> (placeholder → real name as AttributeName)
    let (effective_projection, extra_proj_names) = if input.projection_expression.is_some() {
        (input.projection_expression.clone(), HashMap::<String, AttributeName>::new())
    } else if let Some(attrs) = &input.attributes_to_get {
        let mut names_map = HashMap::<String, AttributeName>::new();
        let placeholders: Vec<String> = attrs
            .inner()
            .iter()
            .enumerate()
            .map(|(i, attr)| {
                let placeholder = format!("#_ag{i}");
                // AttributeName is already the right type; clone it.
                names_map.insert(placeholder.clone(), attr.clone());
                placeholder
            })
            .collect();
        (Some(placeholders.join(", ")), names_map)
    } else {
        (None, HashMap::<String, AttributeName>::new())
    };

    let effective_proj_names: Option<HashMap<String, AttributeName>> =
        if extra_proj_names.is_empty() {
            input.expression_attribute_names.clone()
        } else {
            let mut merged = input.expression_attribute_names.clone().unwrap_or_default();
            merged.extend(extra_proj_names);
            Some(merged)
        };

    // Validate projection expression upfront (before item fetch result matters)
    if let Some(ref proj_str) = effective_projection {
        let proj_tokens = tokenize_for(
            proj_str,
            ctx.limits.max_expression_tokens,
            "ProjectionExpression",
        )?;
        if ctx.limits.enforce_reserved_keywords {
            validate_no_reserved_words(&proj_tokens)?;
        }
    }

    let item = match (&effective_projection, item) {
        (Some(proj_str), Some(fetched)) => {
            let proj_tokens = tokenize_for(
                proj_str,
                ctx.limits.max_expression_tokens,
                "ProjectionExpression",
            )?;
            let projection = parse_projection(&proj_tokens)?;
            let maps = build_expression_maps(effective_proj_names.as_ref(), None);
            Some(apply_projection(&fetched, &projection, &maps)?)
        }
        (_, item) => item,
    };

    let output = GetItemOutput {
        item: item.map(|i| item_to_wire_map(&i)),
        consumed_capacity: capacity_helpers::read_capacity(
            input.return_consumed_capacity.unwrap_or(ReturnConsumedCapacity::None),
            input.table_name.as_str(),
            rcu,
        ),
    };
    Ok(output)
}
