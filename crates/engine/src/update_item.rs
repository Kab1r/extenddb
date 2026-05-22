// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateItem` operation handler.
//!
//! REQ-DATA-003: `UpdateItem` with SET and REMOVE actions.
//! REQ-DATA-004: `ReturnValues` (`NONE`, `ALL_OLD`, `UPDATED_OLD`, `ALL_NEW`, `UPDATED_NEW`).

use std::collections::HashMap;

use aws_sdk_dynamodb_server::model::AttributeName;
use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    ExpressionMaps, PathElement, UpdateAction, parse_update_from, tokenize_for,
    validate_no_reserved_words,
};
use aws_sdk_dynamodb_server::input::UpdateItemInput;
use aws_sdk_dynamodb_server::model::{
    AttributeValue, AttributeValueUpdate, ReturnConsumedCapacity, ReturnItemCollectionMetrics,
    ReturnValue as ReturnValues, ReturnValuesOnConditionCheckFailure,
};
use aws_sdk_dynamodb_server::output::UpdateItemOutput;
use extenddb_core::types::{Item, TableKeyInfo, item_size_bytes};
use extenddb_core::validation::{item_to_wire_map, wire_map_to_item};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::{storage_err_to_dynamo, storage_err_to_dynamo_with_ccf};
use crate::expression_helpers::resolve_condition;
use crate::stream_capture;

/// Handle an `UpdateItem` request.
///
/// Validates the input, applies the update expression, and returns the
/// appropriate item snapshot based on `ReturnValues`.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_update_item(
    input: UpdateItemInput,
    ctx: &OperationContext,
) -> Result<UpdateItemOutput, DynamoDbError> {
    let key_info = ctx
        .table_key_info(input.table_name.as_str())
        .await
        .map_err(storage_err_to_dynamo)?;

    // Desugar legacy AttributeUpdates into UpdateExpression if present.
    // N.B. The literal `{AttributeUpdates}` / `{UpdateExpression}` in the error message
    // matches real DynamoDB's format — they are not Rust format placeholders.
    let (effective_update_expr, extra_expr_values, extra_expr_names) = if let Some(attr_updates) =
        &input.attribute_updates
    {
        if input.update_expression.is_some() {
            return Err(DynamoDbError::ValidationException(
                "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributeUpdates} Expression parameters: {UpdateExpression}".to_owned(),
            ));
        }
        desugar_attribute_updates(attr_updates)?
    } else {
        (
            input.update_expression.clone(),
            HashMap::<String, AttributeValue>::new(),
            HashMap::<String, AttributeName>::new(),
        )
    };

    // Merge extra expression values from desugaring with any existing ones.
    let effective_expr_values: Option<HashMap<String, AttributeValue>> =
        if extra_expr_values.is_empty() {
            input.expression_attribute_values.clone()
        } else {
            let mut merged = input
                .expression_attribute_values
                .clone()
                .unwrap_or_default();
            merged.extend(extra_expr_values);
            Some(merged)
        };

    // Merge extra expression attribute names from desugaring with any existing ones.
    let effective_expr_names: Option<HashMap<String, AttributeName>> =
        if extra_expr_names.is_empty() {
            input.expression_attribute_names.clone()
        } else {
            let mut merged = input.expression_attribute_names.clone().unwrap_or_default();
            merged.extend(extra_expr_names);
            Some(merged)
        };

    extenddb_core::validation::validate_update_item(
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
        effective_expr_names.as_ref(),
        effective_expr_values.as_ref(),
        expected_as_str.as_ref(),
        input.conditional_operator,
        &ctx.limits,
    )?;

    // Parse the update expression
    let update_expr = effective_update_expr.as_deref().unwrap_or("");
    let update_tokens = tokenize_for(
        update_expr,
        ctx.limits.max_expression_tokens,
        "UpdateExpression",
    )?;
    if ctx.limits.enforce_reserved_keywords {
        validate_no_reserved_words(&update_tokens)?;
    }
    let actions = parse_update_from(&update_tokens, update_expr)?;

    if input.expected.is_none() || input.expected.as_ref().is_some_and(|m| m.is_empty()) {
        let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &actions.iter().collect::<Vec<_>>(),
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
        )?;
    }

    // Validate that no update action targets a key attribute (REQ-DATA-003)
    validate_no_key_updates(&actions, &key_info, &maps)?;

    let return_old = matches!(
        input.return_values,
        Some(ReturnValues::AllOld) | Some(ReturnValues::UpdatedOld)
    );
    let return_new = matches!(
        input.return_values,
        Some(ReturnValues::AllNew) | Some(ReturnValues::UpdatedNew)
    );

    // Convert wire key to internal Item for storage.
    let key_item = wire_map_to_item(&input.key);

    let view_type = stream_capture::stream_view_type(&key_info);
    let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
        view_type: vt,
        user_identity: None,
        region: ctx.region.clone(),
    });
    let need_old_for_stream = stream.is_some();
    let need_new_for_stream = stream.is_some();

    let (old_item, new_item) = ctx
        .storage
        .update_item(
            &key_info,
            &key_item,
            &actions,
            return_old || need_old_for_stream,
            return_new || need_new_for_stream,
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

    // Capacity metering: WCU based on the larger of old/new item size.
    let old_bytes = old_item.as_ref().map_or(0, item_size_bytes);
    let new_bytes = new_item.as_ref().map_or(0, item_size_bytes);
    let wcu = capacity_helpers::write_capacity_units(old_bytes.max(new_bytes));

    // Select the appropriate return value.
    // UPDATED_OLD and UPDATED_NEW return only the attributes that were
    // targeted by the update expression (top-level attribute of each action path).
    let attributes = match input.return_values {
        None | Some(ReturnValues::None) => None,
        Some(ReturnValues::AllOld) => old_item.map(|i| item_to_wire_map(&i)),
        Some(ReturnValues::AllNew) => new_item.map(|i| item_to_wire_map(&i)),
        Some(ReturnValues::UpdatedOld) => old_item
            .map(|item| item_to_wire_map(&filter_to_updated_attrs(&item, &actions, &maps))),
        Some(ReturnValues::UpdatedNew) => new_item
            .map(|item| item_to_wire_map(&filter_to_updated_attrs(&item, &actions, &maps))),
        // Non-exhaustive: treat unknown variants as None.
        _ => None,
    };

    let output = UpdateItemOutput {
        attributes,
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

/// Validate that no update action targets a key attribute.
///
/// `DynamoDB` returns `ValidationException` if an `UpdateExpression` attempts
/// to SET or REMOVE a key attribute.
fn validate_no_key_updates(
    actions: &[UpdateAction],
    key_info: &TableKeyInfo,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    for action in actions {
        let path = match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path,
        };
        if let Some(PathElement::Attribute(name)) = path.first() {
            let resolved = if let Some(ref_name) = name.strip_prefix('#') {
                maps.resolve_name(ref_name)?
            } else {
                name.as_str()
            };
            for ks in &key_info.key_schema {
                if ks.attribute_name.as_str() == resolved {
                    return Err(DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Cannot update attribute {}. \
                         This attribute is part of the key",
                        ks.attribute_name.as_str()
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Filter an item to only the top-level attributes targeted by update actions.
///
/// `UPDATED_OLD` and `UPDATED_NEW` return only the attributes that were
/// modified by the update expression. The top-level attribute name is
/// extracted from each action's path (resolving `#name` references).
fn filter_to_updated_attrs(item: &Item, actions: &[UpdateAction], maps: &ExpressionMaps) -> Item {
    let mut result = Item::new();
    for action in actions {
        let path = match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path,
        };
        if let Some(PathElement::Attribute(name)) = path.first() {
            let resolved = name
                .strip_prefix('#')
                .and_then(|r| maps.names.get(r).map(String::as_str))
                .unwrap_or(name.as_str());
            if let Some(val) = item.get(resolved) {
                result.insert(resolved.to_owned(), val.clone());
            }
        }
    }
    result
}

/// Desugared legacy `AttributeUpdates`: (expression, values, names).
type DesugarResult = (
    Option<String>,
    HashMap<String, AttributeValue>,
    HashMap<String, AttributeName>,
);

/// Desugar legacy `AttributeUpdates` into an `UpdateExpression` string and
/// corresponding `ExpressionAttributeValues` and `ExpressionAttributeNames`.
///
/// The legacy API uses `AttributeValueUpdate` objects with `Action` (PUT, DELETE, ADD)
/// and an optional `Value`. This converts them to the modern expression syntax:
/// - `PUT` → `SET #attr = :val`
/// - `DELETE` with value (set type) → `DELETE #attr :val`
/// - `DELETE` without value → `REMOVE #attr`
/// - `ADD` → `ADD #attr :val`
fn desugar_attribute_updates(
    updates: &HashMap<AttributeName, AttributeValueUpdate>,
) -> Result<DesugarResult, DynamoDbError> {
    if updates.is_empty() {
        return Ok((None, HashMap::new(), HashMap::new()));
    }

    let mut set_clauses = Vec::new();
    let mut remove_clauses = Vec::new();
    let mut add_clauses = Vec::new();
    let mut delete_clauses = Vec::new();
    let mut expr_values: HashMap<String, AttributeValue> = HashMap::new();
    let mut expr_names: HashMap<String, AttributeName> = HashMap::new();

    for (idx, (attr_name, update)) in updates.iter().enumerate() {
        let action = update
            .action
            .as_ref()
            .map(|a| a.as_str())
            .unwrap_or("PUT")
            .to_uppercase();
        let val_placeholder = format!(":_au{idx}");
        // Use name placeholders to avoid reserved-word collisions.
        let name_placeholder = format!("#_an{idx}");
        expr_names.insert(name_placeholder.clone(), attr_name.clone());

        match action.as_str() {
            "PUT" => {
                let value = update.value.clone().ok_or_else(|| {
                    DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Value must be specified for PUT action on attribute {}", attr_name.as_str()
                    ))
                })?;
                set_clauses.push(format!("{name_placeholder} = {val_placeholder}"));
                expr_values.insert(val_placeholder, value);
            }
            "DELETE" => {
                if let Some(value) = &update.value {
                    // DELETE with value removes elements from a set.
                    delete_clauses.push(format!("{name_placeholder} {val_placeholder}"));
                    expr_values.insert(val_placeholder, value.clone());
                } else {
                    // DELETE without value removes the attribute entirely.
                    remove_clauses.push(name_placeholder);
                }
            }
            "ADD" => {
                let value = update.value.clone().ok_or_else(|| {
                    DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Value must be specified for ADD action on attribute {}", attr_name.as_str()
                    ))
                })?;
                add_clauses.push(format!("{name_placeholder} {val_placeholder}"));
                expr_values.insert(val_placeholder, value);
            }
            other => {
                return Err(DynamoDbError::ValidationException(format!(
                    "1 validation error detected: Value '{other}' at 'attributeUpdates.{}.member.action' \
                     failed to satisfy constraint: Member must satisfy enum value set: [ADD, PUT, DELETE]",
                    attr_name.as_str()
                )));
            }
        }
    }

    let mut parts = Vec::new();
    if !set_clauses.is_empty() {
        parts.push(format!("SET {}", set_clauses.join(", ")));
    }
    if !remove_clauses.is_empty() {
        parts.push(format!("REMOVE {}", remove_clauses.join(", ")));
    }
    if !add_clauses.is_empty() {
        parts.push(format!("ADD {}", add_clauses.join(", ")));
    }
    if !delete_clauses.is_empty() {
        parts.push(format!("DELETE {}", delete_clauses.join(", ")));
    }

    let expr = parts.join(" ");
    Ok((Some(expr), expr_values, expr_names))
}
