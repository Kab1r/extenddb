// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Update expression evaluator.
//!
//! Applies parsed `UpdateAction`s to an item, modifying it in place.
//! Supports SET (with arithmetic and `if_not_exists`) and REMOVE.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb_server::model::AttributeName;

use crate::error::DynamoDbError;
use aws_sdk_dynamodb_server::model::AttributeValue;

use super::ast::{ArithOp, Expr, PathElement, UpdateAction};
use super::resolver::{ExpressionMaps, resolve_element_name, resolve_path};

/// Apply a list of update actions to an item.
///
/// Modifies `item` in place. Actions are applied in order: all SET actions
/// first, then all REMOVE actions (matching `DynamoDB`'s documented behavior).
///
/// # Errors
///
/// Returns `ValidationException` for unresolvable placeholders or type errors.
pub fn apply_update(
    actions: &[UpdateAction],
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    // DynamoDB applies actions in order: SET, REMOVE, ADD, DELETE
    for action in actions {
        if let UpdateAction::Set { path, value } = action {
            let resolved_value = evaluate_set_value(value, item, maps)?;
            set_path(item, path, resolved_value, maps)?;
        }
    }
    for action in actions {
        if let UpdateAction::Remove { path } = action {
            remove_path(item, path, maps)?;
        }
    }
    for action in actions {
        if let UpdateAction::Add { path, value } = action {
            let resolved_value = evaluate_set_value(value, item, maps)?;
            apply_add(item, path, resolved_value, maps)?;
        }
    }
    for action in actions {
        if let UpdateAction::Delete { path, value } = action {
            let resolved_value = evaluate_set_value(value, item, maps)?;
            apply_delete(item, path, &resolved_value, maps)?;
        }
    }
    Ok(())
}

/// Evaluate a SET value expression to produce an `AttributeValue`.
fn evaluate_set_value(
    expr: &Expr,
    item: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<AttributeValue, DynamoDbError> {
    match expr {
        Expr::Placeholder(name) => Ok(maps.resolve_value_for(name, "UpdateExpression")?.clone()),
        Expr::Path(elements) => {
            resolve_path_to_value(elements, item, maps)?
                .cloned()
                .ok_or_else(|| {
                    DynamoDbError::ValidationException(
                        "The provided expression refers to an attribute that does not exist in the item"
                            .to_owned(),
                    )
                })
        }
        Expr::Arithmetic { left, op, right } => {
            let lv = evaluate_set_value(left, item, maps)?;
            let rv = evaluate_set_value(right, item, maps)?;
            evaluate_arithmetic(&lv, &rv, *op)
        }
        Expr::Function { name, args } => evaluate_set_function(name, args, item, maps),
        _ => Err(DynamoDbError::ValidationException(
            "Invalid UpdateExpression: unsupported value expression".to_owned(),
        )),
    }
}

/// Evaluate arithmetic: N + N or N - N.
fn evaluate_arithmetic(
    left: &AttributeValue,
    right: &AttributeValue,
    op: ArithOp,
) -> Result<AttributeValue, DynamoDbError> {
    let (AttributeValue::N(l), AttributeValue::N(r)) = (left, right) else {
        return Err(DynamoDbError::ValidationException(
            "An operand in the update expression has an incorrect data type".to_owned(),
        ));
    };

    let ld: bigdecimal::BigDecimal = l.parse().map_err(|_| {
        DynamoDbError::ValidationException("Invalid numeric value in expression".to_owned())
    })?;
    let rd: bigdecimal::BigDecimal = r.parse().map_err(|_| {
        DynamoDbError::ValidationException("Invalid numeric value in expression".to_owned())
    })?;

    let result = match op {
        ArithOp::Add => ld + rd,
        ArithOp::Sub => ld - rd,
    };

    Ok(AttributeValue::N(result.to_string()))
}

/// Evaluate SET functions: `if_not_exists(path, value)`.
fn evaluate_set_function(
    name: &str,
    args: &[Expr],
    item: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<AttributeValue, DynamoDbError> {
    match name {
        "if_not_exists" => {
            if args.len() != 2 {
                return Err(DynamoDbError::ValidationException(
                    "Invalid UpdateExpression: if_not_exists requires exactly two arguments"
                        .to_owned(),
                ));
            }
            // If the path exists, return its value; otherwise return the default
            if let Expr::Path(elements) = &args[0] {
                if let Some(existing) = resolve_path_to_value(elements, item, maps)? {
                    return Ok(existing.clone());
                }
            }
            evaluate_set_value(&args[1], item, maps)
        }
        "list_append" => {
            if args.len() != 2 {
                return Err(DynamoDbError::ValidationException(
                    "Invalid UpdateExpression: list_append requires exactly two arguments"
                        .to_owned(),
                ));
            }
            let left = evaluate_set_value(&args[0], item, maps)?;
            let right = evaluate_set_value(&args[1], item, maps)?;
            match (left, right) {
                (AttributeValue::L(mut a), AttributeValue::L(b)) => {
                    a.extend(b);
                    Ok(AttributeValue::L(a))
                }
                _ => Err(DynamoDbError::ValidationException(
                    "An operand in the update expression has an incorrect data type".to_owned(),
                )),
            }
        }
        _ => Err(DynamoDbError::ValidationException(format!(
            "Invalid UpdateExpression: unknown function '{name}'"
        ))),
    }
}

/// Apply an ADD action to an item.
///
/// `DynamoDB` ADD semantics:
/// - If the attribute doesn't exist and the value is a number, set it.
/// - If the attribute exists and is a number, add the value to it.
/// - If the value is a set (Ss/Ns/Bs), union it with the existing set (or create it).
///
/// Supports nested paths (e.g. `ADD myMap.counter :inc`).
fn apply_add(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    value: AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let last_element = path
        .last()
        .ok_or_else(|| DynamoDbError::ValidationException("Empty path in ADD".to_owned()))?;

    if path.len() == 1 {
        // Top-level attribute: item uses String keys
        let attr_name = resolve_attr_name(last_element, maps)?;
        let existing = item.get(&attr_name);
        let new_value = compute_add_value(existing, value)?;
        item.insert(attr_name, new_value);
    } else {
        // Nested path: navigate to parent M map, use AttributeName keys
        let parent = navigate_to_nested_map_or_create(item, path, maps)?;
        let attr_key = resolve_attr_name_key(last_element, maps)?;
        let existing = parent.get(&attr_key);
        let new_value = compute_add_value(existing, value)?;
        parent.insert(attr_key, new_value);
    }
    Ok(())
}

/// Compute the merged result of unioning `value` into `existing`; returns the
/// new `AttributeValue` or an error if the operands are type-incompatible.
fn compute_add_value(
    existing: Option<&AttributeValue>,
    value: AttributeValue,
) -> Result<AttributeValue, DynamoDbError> {
    match (existing, &value) {
        // Number or set: set if missing
        (
            None,
            AttributeValue::N(_)
            | AttributeValue::Ss(_)
            | AttributeValue::Ns(_)
            | AttributeValue::Bs(_),
        ) => Ok(value),
        // Number: add to existing
        (Some(AttributeValue::N(existing_n)), AttributeValue::N(add_n)) => {
            let ed: bigdecimal::BigDecimal = existing_n.parse().map_err(|_| {
                DynamoDbError::ValidationException("Invalid numeric value in expression".to_owned())
            })?;
            let ad: bigdecimal::BigDecimal = add_n.parse().map_err(|_| {
                DynamoDbError::ValidationException("Invalid numeric value in expression".to_owned())
            })?;
            Ok(AttributeValue::N((ed + ad).to_string()))
        }
        // String set: union with existing (deduplicate preserving order)
        (Some(AttributeValue::Ss(existing_set)), AttributeValue::Ss(add_set)) => {
            let mut merged = existing_set.clone();
            for item in add_set {
                if !merged.contains(item) {
                    merged.push(item.clone());
                }
            }
            Ok(AttributeValue::Ss(merged))
        }
        (Some(AttributeValue::Ns(existing_set)), AttributeValue::Ns(add_set)) => {
            let mut merged = existing_set.clone();
            for item in add_set {
                if !merged.contains(item) {
                    merged.push(item.clone());
                }
            }
            Ok(AttributeValue::Ns(merged))
        }
        (Some(AttributeValue::Bs(existing_set)), AttributeValue::Bs(add_set)) => {
            let mut merged = existing_set.clone();
            for item in add_set {
                if !merged.contains(item) {
                    merged.push(item.clone());
                }
            }
            Ok(AttributeValue::Bs(merged))
        }
        _ => Err(DynamoDbError::ValidationException(
            "An operand in the update expression has an incorrect data type".to_owned(),
        )),
    }
}

/// Apply a DELETE action to an item.
///
/// `DynamoDB` DELETE semantics: removes elements from a set.
/// The value must be a set of the same type as the existing attribute.
/// Supports nested paths (e.g. `DELETE myMap.tags :removeTags`).
fn apply_delete(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    value: &AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let last_element = path
        .last()
        .ok_or_else(|| DynamoDbError::ValidationException("Empty path in DELETE".to_owned()))?;

    if path.len() == 1 {
        // Top-level attribute: item uses String keys
        let attr_name = resolve_attr_name(last_element, maps)?;
        let Some(existing) = item.get(&attr_name) else {
            return Ok(()); // No-op if attribute doesn't exist
        };
        match compute_delete_value(existing, value)? {
            Some(new_value) => {
                item.insert(attr_name, new_value);
            }
            None => {
                item.remove(&attr_name);
            }
        }
    } else {
        // Nested path: navigate to parent M map (no-op if absent)
        let Some(parent) = navigate_to_nested_map(item, path, maps)? else {
            return Ok(()); // Parent path doesn't exist — no-op
        };
        let attr_key = resolve_attr_name_key(last_element, maps)?;
        let Some(existing) = parent.get(&attr_key) else {
            return Ok(()); // No-op if attribute doesn't exist
        };
        match compute_delete_value(existing, value)? {
            Some(new_value) => {
                parent.insert(attr_key, new_value);
            }
            None => {
                parent.remove(&attr_key);
            }
        }
    }
    Ok(())
}

/// Compute the new value for a DELETE (set-element-removal) operation.
///
/// Returns `None` if the resulting set is empty (caller should remove the attribute).
fn compute_delete_value(
    existing: &AttributeValue,
    remove: &AttributeValue,
) -> Result<Option<AttributeValue>, DynamoDbError> {
    match (existing, remove) {
        (AttributeValue::Ss(existing_set), AttributeValue::Ss(remove_set)) => {
            let remaining: Vec<_> = existing_set
                .iter()
                .filter(|v| !remove_set.contains(*v))
                .cloned()
                .collect();
            if remaining.is_empty() {
                Ok(None)
            } else {
                Ok(Some(AttributeValue::Ss(remaining)))
            }
        }
        (AttributeValue::Ns(existing_set), AttributeValue::Ns(remove_set)) => {
            let remaining: Vec<_> = existing_set
                .iter()
                .filter(|v| !remove_set.contains(*v))
                .cloned()
                .collect();
            if remaining.is_empty() {
                Ok(None)
            } else {
                Ok(Some(AttributeValue::Ns(remaining)))
            }
        }
        (AttributeValue::Bs(existing_set), AttributeValue::Bs(remove_set)) => {
            let remaining: Vec<_> = existing_set
                .iter()
                .filter(|v| !remove_set.contains(*v))
                .cloned()
                .collect();
            if remaining.is_empty() {
                Ok(None)
            } else {
                Ok(Some(AttributeValue::Bs(remaining)))
            }
        }
        _ => Err(DynamoDbError::ValidationException(
            "An operand in the update expression has an incorrect data type".to_owned(),
        )),
    }
}

/// Navigate a document path (depth >= 2) to the parent nested M map of the
/// leaf element, creating intermediate maps as needed. Used by ADD.
fn navigate_to_nested_map_or_create<'a>(
    item: &'a mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<&'a mut HashMap<AttributeName, AttributeValue>, DynamoDbError> {
    // path.len() >= 2 is guaranteed by the caller
    let first_name = resolve_attr_name(&path[0], maps)?;
    let current = item
        .entry(first_name)
        .or_insert_with(|| AttributeValue::M(HashMap::new()));

    navigate_nested_or_create(current, &path[1..path.len() - 1], maps)
}

/// Recursive helper for `navigate_to_nested_map_or_create`. `intermediate`
/// is the slice of path elements between the first (already consumed by the
/// caller) and the leaf (also handled by the caller) — empty when `current`
/// is already the target parent M map.
fn navigate_nested_or_create<'a>(
    current: &'a mut AttributeValue,
    intermediate: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<&'a mut HashMap<AttributeName, AttributeValue>, DynamoDbError> {
    if intermediate.is_empty() {
        // current must be an M map — return it
        match current {
            AttributeValue::M(map) => return Ok(map),
            _ => {
                return Err(DynamoDbError::ValidationException(
                    "The document path provided in the update expression is invalid for update"
                        .to_owned(),
                ));
            }
        }
    }

    match (&intermediate[0], current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let key = resolve_attr_name_key(&intermediate[0], maps)?;
            let next = map
                .entry(key)
                .or_insert_with(|| AttributeValue::M(HashMap::new()));
            navigate_nested_or_create(next, &intermediate[1..], maps)
        }
        (PathElement::Index(idx), AttributeValue::L(list)) => {
            if *idx < list.len() {
                navigate_nested_or_create(&mut list[*idx], &intermediate[1..], maps)
            } else {
                Err(DynamoDbError::ValidationException(
                    "The provided expression refers to an attribute that does not exist in the item"
                        .to_owned(),
                ))
            }
        }
        _ => Err(DynamoDbError::ValidationException(
            "The document path provided in the update expression is invalid for update".to_owned(),
        )),
    }
}

/// Navigate a document path (depth >= 2) to the parent nested M map of the
/// leaf element without creating intermediates. Returns `None` if absent.
/// Used by DELETE (no-op when path is absent).
fn navigate_to_nested_map<'a>(
    item: &'a mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<Option<&'a mut HashMap<AttributeName, AttributeValue>>, DynamoDbError> {
    // path.len() >= 2 is guaranteed by the caller
    let first_name = resolve_attr_name(&path[0], maps)?;
    let Some(current) = item.get_mut(&first_name) else {
        return Ok(None);
    };
    navigate_nested(current, &path[1..path.len() - 1], maps)
}

/// Recursive helper for `navigate_to_nested_map`. `intermediate` is the slice
/// of path elements between the first (already consumed by the caller) and
/// the leaf (also handled by the caller) — empty when `current` is already
/// the target parent M map. Returns `Ok(None)` for any missing or
/// type-mismatched step (DELETE is a no-op in those cases).
fn navigate_nested<'a>(
    current: &'a mut AttributeValue,
    intermediate: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<Option<&'a mut HashMap<AttributeName, AttributeValue>>, DynamoDbError> {
    if intermediate.is_empty() {
        match current {
            AttributeValue::M(map) => return Ok(Some(map)),
            _ => return Ok(None),
        }
    }

    match (&intermediate[0], current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let key = resolve_attr_name_key(&intermediate[0], maps)?;
            let Some(next) = map.get_mut(&key) else {
                return Ok(None);
            };
            navigate_nested(next, &intermediate[1..], maps)
        }
        (PathElement::Index(idx), AttributeValue::L(list)) => {
            if *idx < list.len() {
                navigate_nested(&mut list[*idx], &intermediate[1..], maps)
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

/// Set a value at a document path, creating intermediate maps as needed.
fn set_path(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    value: AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "Invalid UpdateExpression: empty path".to_owned(),
        ));
    }

    let first_name = resolve_attr_name(&path[0], maps)?;

    if path.len() == 1 {
        item.insert(first_name, value);
        return Ok(());
    }

    // Navigate to the parent, then set the final element
    let current = item
        .entry(first_name)
        .or_insert_with(|| AttributeValue::M(HashMap::new()));

    set_nested(current, &path[1..], value, maps)
}

fn set_nested(
    current: &mut AttributeValue,
    path: &[PathElement],
    value: AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.len() == 1 {
        match (&path[0], current) {
            (PathElement::Attribute(_), AttributeValue::M(map)) => {
                let key = resolve_attr_name_key(&path[0], maps)?;
                map.insert(key, value);
            }
            (PathElement::Index(idx), AttributeValue::L(list)) => {
                if *idx < list.len() {
                    list[*idx] = value;
                } else {
                    list.push(value);
                }
            }
            _ => {
                return Err(DynamoDbError::ValidationException(
                    "The document path provided in the update expression is invalid for update"
                        .to_owned(),
                ));
            }
        }
        return Ok(());
    }

    match (&path[0], current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let key = resolve_attr_name_key(&path[0], maps)?;
            match map.get_mut(&key) {
                Some(entry) => set_nested(entry, &path[1..], value, maps),
                None => Err(DynamoDbError::ValidationException(
                    "The document path provided in the update expression is invalid for update"
                        .to_owned(),
                )),
            }
        }
        (PathElement::Index(idx), AttributeValue::L(list)) => {
            if *idx < list.len() {
                set_nested(&mut list[*idx], &path[1..], value, maps)
            } else {
                Err(DynamoDbError::ValidationException(
                    "The provided expression refers to an attribute that does not exist in the item"
                        .to_owned(),
                ))
            }
        }
        _ => Err(DynamoDbError::ValidationException(
            "The document path provided in the update expression is invalid for update".to_owned(),
        )),
    }
}

/// Remove a value at a document path.
fn remove_path(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.is_empty() {
        return Ok(());
    }

    let first_name = resolve_attr_name(&path[0], maps)?;

    if path.len() == 1 {
        item.remove(&first_name);
        return Ok(());
    }

    let Some(current) = item.get_mut(&first_name) else {
        return Ok(()); // Path doesn't exist — REMOVE is a no-op
    };

    remove_nested(current, &path[1..], maps)
}

fn remove_nested(
    current: &mut AttributeValue,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.len() == 1 {
        match (&path[0], current) {
            (PathElement::Attribute(_), AttributeValue::M(map)) => {
                let key = resolve_attr_name_key(&path[0], maps)?;
                map.remove(&key);
            }
            (PathElement::Index(idx), AttributeValue::L(list)) if *idx < list.len() => {
                list.remove(*idx);
            }
            _ => {} // No-op for type mismatch
        }
        return Ok(());
    }

    match (&path[0], current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let key = resolve_attr_name_key(&path[0], maps)?;
            if let Some(next) = map.get_mut(&key) {
                remove_nested(next, &path[1..], maps)?;
            }
        }
        (PathElement::Index(idx), AttributeValue::L(list)) if *idx < list.len() => {
            remove_nested(&mut list[*idx], &path[1..], maps)?;
        }
        _ => {} // No-op
    }
    Ok(())
}

/// Resolve a path element to a `String` attribute name (for top-level item BTreeMap).
fn resolve_attr_name(
    element: &PathElement,
    maps: &ExpressionMaps,
) -> Result<String, DynamoDbError> {
    Ok(resolve_element_name(element, maps)?.into_owned())
}

/// Resolve a path element to an `AttributeName` key (for nested M HashMap).
fn resolve_attr_name_key(
    element: &PathElement,
    maps: &ExpressionMaps,
) -> Result<AttributeName, DynamoDbError> {
    let s = resolve_element_name(element, maps)?.into_owned();
    AttributeName::try_from(s).map_err(|e| {
        DynamoDbError::ValidationException(format!("Invalid attribute name in path: {e}"))
    })
}

/// Resolve a document path to a value reference.
///
/// Delegates to the shared `resolve_path` in `resolver.rs`.
fn resolve_path_to_value<'a>(
    elements: &[PathElement],
    item: &'a BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<Option<&'a AttributeValue>, DynamoDbError> {
    resolve_path(elements, item, maps)
}

#[cfg(test)]
#[path = "update_evaluator_tests.rs"]
mod tests;
