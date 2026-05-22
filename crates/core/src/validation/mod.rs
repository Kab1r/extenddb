// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
pub mod number;

use std::collections::HashMap;

use crate::error::{DynamoDbError, ErrorMessageKey, error_message};
use crate::limits::LimitsConfig;
use aws_sdk_dynamodb_server::input::{
    CreateTableInput, DeleteItemInput, GetItemInput, PutItemInput, UpdateItemInput,
};
use aws_sdk_dynamodb_server::model::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ReturnValue as ReturnValues, ScalarAttributeType,
};
use crate::types::{Item, item_size_bytes};
use aws_sdk_dynamodb_server::model::{AttributeName, KeySchema};

/// Convert a wire `HashMap<AttributeName, AttributeValue>` to an internal `Item`
/// (`BTreeMap<String, AttributeValue>`).
///
/// Used at the validator boundary so that the existing internal helpers
/// (`item_size_bytes`, `validate_item_keys`, etc.) keep their `&Item` signatures
/// and engine/storage code is not affected.
pub fn wire_map_to_item(map: &HashMap<AttributeName, AttributeValue>) -> Item {
    map.iter()
        .map(|(k, v)| (k.as_str().to_owned(), v.clone()))
        .collect()
}

/// Convert an internal `Item` (`BTreeMap<String, AttributeValue>`) to the wire
/// `HashMap<AttributeName, AttributeValue>` used in generated output types.
///
/// Attribute names that fail `AttributeName::try_from` (violate the 1–255
/// character constraint) are silently dropped — in practice, items that passed
/// validation on the way in will never fail here.
pub fn item_to_wire_map(item: &Item) -> HashMap<AttributeName, AttributeValue> {
    item.iter()
        .filter_map(|(k, v)| {
            AttributeName::try_from(k.clone()).ok().map(|an| (an, v.clone()))
        })
        .collect()
}

/// Validate a table name per Virtual `DynamoDB` rules.
/// REQ-LIM-020: 3-255 chars. REQ-LIM-021: [a-zA-Z0-9_.-]
pub fn validate_table_name(name: &str, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    if name.is_empty() {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameEmpty,
            &[],
        )));
    }
    if name.len() < limits.min_table_name_length {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameTooShort,
            &[name],
        )));
    }
    if name.len() > limits.max_table_name_length {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameTooLong,
            &[name],
        )));
    }
    validate_table_name_chars(name)?;
    Ok(())
}

/// Validate only the character set and max length of a table name.
///
/// Used for defense-in-depth on pagination tokens like `ExclusiveStartTableName`,
/// where real `DynamoDB` does not enforce the 3-character minimum but we still want
/// to ensure only safe characters reach storage.
pub fn validate_table_name_chars(name: &str) -> Result<(), DynamoDbError> {
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::TableNameInvalidChars,
            &[name],
        )));
    }
    Ok(())
}

/// Validate an index name per `DynamoDB` rules: 3–255 chars, `[a-zA-Z0-9_.-]+`.
///
/// Same character rules as table names. Defense-in-depth: prevents SQL injection
/// via index names that are interpolated into DDL identifiers in storage-postgres.
///
/// # Errors
///
/// Returns `ValidationException` if the name is too short, too long, or contains
/// invalid characters.
pub fn validate_index_name(name: &str) -> Result<(), DynamoDbError> {
    if name.len() < 3 || name.len() > 255 {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{name}' at 'indexName' failed to satisfy constraint: \
             Member must have length greater than or equal to 3 and less than or equal to 255"
        )));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{name}' at 'indexName' failed to satisfy constraint: \
             Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
        )));
    }
    Ok(())
}

/// Validate a `CreateTable` request.
///
/// When `allow_multipart_table_keys` is `true`, base tables may have up to 4 HASH
/// and 4 RANGE key schema elements (preview extension). GSIs always allow multi-part
/// keys regardless of this flag.
pub fn validate_create_table(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    validate_table_name(input.table_name.as_str(), limits)?;
    validate_key_schema(input, limits.allow_multipart_table_keys)?;
    validate_gsi_key_schemas(input)?;
    validate_lsi_key_schemas(input)?;
    validate_attribute_definitions(input)?;
    validate_provisioned_throughput(input)?;
    validate_gsi_provisioned_throughput(input)?;
    validate_gsi_count(input, limits)?;
    validate_lsi_count(input, limits)?;
    validate_lsi_requires_range_key(input)?;
    validate_unique_index_names(input)?;
    Ok(())
}

/// Format KeySchema elements in DynamoDB's Java-toString style for error messages.
fn format_key_schema_value(ks: &KeySchema) -> String {
    let elements: Vec<String> = ks
        .inner()
        .iter()
        .map(|e| {
            let kt = match e.key_type {
                KeyType::Hash => "HASH",
                KeyType::Range => "RANGE",
            };
            format!(
                "KeySchemaElement(attributeName={}, keyType={})",
                e.attribute_name.as_str(), kt
            )
        })
        .collect();
    format!("[{}]", elements.join(", "))
}

/// Maximum number of HASH or RANGE elements in a multi-part key schema.
const MAX_MULTIPART_KEY_ELEMENTS: usize = 4;

fn validate_key_schema(
    input: &CreateTableInput,
    allow_multipart: bool,
) -> Result<(), DynamoDbError> {
    let key_schema = input
        .key_schema
        .as_ref()
        .expect("key_schema validated by smithy framework");
    let ks_inner = key_schema.inner();

    if ks_inner.is_empty() {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::KeySchemaTooMany,
            &[],
        )));
    }
    if ks_inner[0].key_type != KeyType::Hash {
        return Err(DynamoDbError::ValidationException(error_message(
            ErrorMessageKey::KeySchemaFirstNotHash,
            &[],
        )));
    }

    if allow_multipart {
        validate_multipart_key_schema(ks_inner.as_slice(), "table")?;
    } else {
        // Standard DynamoDB: 1 HASH + optional 1 RANGE
        if ks_inner.len() > 2 {
            let ks_repr = format_key_schema_value(key_schema);
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{ks_repr}' at 'keySchema' failed to satisfy constraint: \
                 Member must have length less than or equal to 2"
            )));
        }
        if ks_inner.len() == 2 {
            if ks_inner[1].key_type != KeyType::Range {
                return Err(DynamoDbError::ValidationException(
                    "Second KeySchemaElement is not a RANGE type".to_owned(),
                ));
            }
            if ks_inner[0].attribute_name.as_str() == ks_inner[1].attribute_name.as_str() {
                return Err(DynamoDbError::ValidationException(
                    "Invalid KeySchema: Some index key attribute have no definition".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

/// Validate a multi-part key schema: all HASH elements first, then all RANGE elements,
/// up to 4 of each type.
fn validate_multipart_key_schema(
    key_schema: &[KeySchemaElement],
    context: &str,
) -> Result<(), DynamoDbError> {
    let hash_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Hash)
        .count();
    let range_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Range)
        .count();

    if hash_count == 0 {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {context} KeySchema must have at least one HASH key"
        )));
    }
    if hash_count > MAX_MULTIPART_KEY_ELEMENTS {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {context} KeySchema exceeds maximum of {MAX_MULTIPART_KEY_ELEMENTS} HASH key attributes"
        )));
    }
    if range_count > MAX_MULTIPART_KEY_ELEMENTS {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: {context} KeySchema exceeds maximum of {MAX_MULTIPART_KEY_ELEMENTS} RANGE key attributes"
        )));
    }

    // HASH elements must come before RANGE elements
    let mut seen_range = false;
    for ks in key_schema {
        match ks.key_type {
            KeyType::Hash => {
                if seen_range {
                    return Err(DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: {context} KeySchema: HASH key attributes must precede RANGE key attributes"
                    )));
                }
            }
            KeyType::Range => {
                seen_range = true;
            }
        }
    }
    Ok(())
}

/// Validate GSI key schemas: 1–4 HASH elements followed by 0–4 RANGE elements.
/// Multi-part keys are always allowed on GSIs.
fn validate_gsi_key_schemas(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let Some(gsis) = input.global_secondary_indexes.as_deref() else {
        return Ok(());
    };
    for gsi in gsis {
        validate_index_name(gsi.index_name.as_str())?;
        let ks_inner = gsi.key_schema.inner();
        if ks_inner.is_empty() {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: No defined key schema for index: {}",
                gsi.index_name.as_str()
            )));
        }
        if ks_inner[0].key_type != KeyType::Hash {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Index KeySchema: The first KeySchemaElement is not a HASH type".to_owned(),
            ));
        }
        validate_multipart_key_schema(ks_inner.as_slice(), &format!("Index {}", gsi.index_name.as_str()))?;
    }
    Ok(())
}

/// Validate LSI key schemas: each must have exactly 2 elements, HASH key must match
/// the table's HASH key, second element must be RANGE.
/// LSIs do not support multi-part keys (same as real DynamoDB).
fn validate_lsi_key_schemas(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let Some(lsis) = input.local_secondary_indexes.as_deref() else {
        return Ok(());
    };
    let table_ks = input
        .key_schema
        .as_ref()
        .expect("key_schema validated by smithy framework");
    let table_hash_key = table_ks.inner()[0].attribute_name.as_str();
    for lsi in lsis {
        validate_index_name(lsi.index_name.as_str())?;
        let ks_inner = lsi.key_schema.inner();
        match ks_inner.as_slice() {
            [hash, range] => {
                if hash.key_type != KeyType::Hash {
                    return Err(DynamoDbError::ValidationException(
                        "One or more parameter values were invalid: Index KeySchema: The first KeySchemaElement is not a HASH type".to_owned(),
                    ));
                }
                if hash.attribute_name.as_str() != table_hash_key {
                    return Err(DynamoDbError::ValidationException(
                        "One or more parameter values were invalid: Table KeySchema: The HASH key of a local secondary index must be the same as the HASH key of the table".to_owned(),
                    ));
                }
                if range.key_type != KeyType::Range {
                    return Err(DynamoDbError::ValidationException(
                        "One or more parameter values were invalid: Index KeySchema: The second KeySchemaElement is not a RANGE type".to_owned(),
                    ));
                }
            }
            [] | [_] => {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: No defined key schema for index: {}",
                    lsi.index_name.as_str()
                )));
            }
            _ => {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Too many KeySchema attributes for index: {}",
                    lsi.index_name.as_str()
                )));
            }
        }
    }
    Ok(())
}

fn validate_attribute_definitions(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let attr_defs = input.attribute_definitions.as_deref().unwrap_or(&[]);
    let key_schema = input
        .key_schema
        .as_ref()
        .expect("key_schema validated by smithy framework");
    let ks_inner = key_schema.inner();

    // Collect all key attribute names from table + GSIs + LSIs
    let mut key_attrs: Vec<&str> = ks_inner
        .iter()
        .map(|ks| ks.attribute_name.as_str())
        .collect();

    if let Some(gsis) = input.global_secondary_indexes.as_deref() {
        for gsi in gsis {
            for ks in gsi.key_schema.inner() {
                if !key_attrs.contains(&ks.attribute_name.as_str()) {
                    key_attrs.push(ks.attribute_name.as_str());
                }
            }
        }
    }
    if let Some(lsis) = input.local_secondary_indexes.as_deref() {
        for lsi in lsis {
            for ks in lsi.key_schema.inner() {
                if !key_attrs.contains(&ks.attribute_name.as_str()) {
                    key_attrs.push(ks.attribute_name.as_str());
                }
            }
        }
    }

    // Every key attribute must have a definition
    let def_names: Vec<&str> = attr_defs
        .iter()
        .map(|ad| ad.attribute_name.as_str())
        .collect();

    for attr in &key_attrs {
        if !def_names.contains(attr) {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Some index key attributes are not defined in AttributeDefinitions. Keys: [{attr}], AttributeDefinitions: [{}]",
                format_attr_defs(attr_defs)
            )));
        }
    }

    // Every definition must be used by a key
    for def in &def_names {
        if !key_attrs.contains(def) {
            return Err(DynamoDbError::ValidationException(error_message(
                ErrorMessageKey::AttrDefNotInKey,
                &[input.table_name.as_str()],
            )));
        }
    }

    Ok(())
}

fn format_attr_defs(defs: &[AttributeDefinition]) -> String {
    defs.iter()
        .map(|d| d.attribute_name.as_str().to_owned())
        .collect::<Vec<_>>()
        .join(", ")
}

fn validate_provisioned_throughput(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let billing = input
        .billing_mode
        .as_ref()
        .cloned()
        .unwrap_or(BillingMode::Provisioned);
    match billing {
        BillingMode::Provisioned => {
            let Some(pt) = &input.provisioned_throughput else {
                return Err(DynamoDbError::ValidationException(
                    "No provisioned throughput specified for the table".to_owned(),
                ));
            };
            if *pt.read_capacity_units.inner() < 1 || *pt.write_capacity_units.inner() < 1 {
                return Err(DynamoDbError::ValidationException(
                    "One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must both be greater than or equal to 1 for table".to_owned(),
                ));
            }
        }
        BillingMode::PayPerRequest => {
            if input.provisioned_throughput.is_some() {
                return Err(DynamoDbError::ValidationException(
                    "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

/// Reject `ProvisionedThroughput` on GSIs when the table uses `PayPerRequest`.
/// Real DynamoDB returns: "One or more parameter values were invalid:
/// ProvisionedThroughput should not be specified for index: <name> when
/// BillingMode is PAY_PER_REQUEST"
fn validate_gsi_provisioned_throughput(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let billing = input
        .billing_mode
        .as_ref()
        .cloned()
        .unwrap_or(BillingMode::Provisioned);
    if billing != BillingMode::PayPerRequest {
        return Ok(());
    }
    if let Some(gsis) = input.global_secondary_indexes.as_deref() {
        for gsi in gsis {
            if gsi.provisioned_throughput.is_some() {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: \
                     ProvisionedThroughput should not be specified for index: {} \
                     when BillingMode is PAY_PER_REQUEST",
                    gsi.index_name.as_str()
                )));
            }
        }
    }
    Ok(())
}

fn validate_gsi_count(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if let Some(gsis) = input.global_secondary_indexes.as_deref() {
        if gsis.len() > limits.max_gsis_per_table {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: GlobalSecondaryIndexes count exceeds limit of {}",
                limits.max_gsis_per_table
            )));
        }
    }
    Ok(())
}

fn validate_lsi_count(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if let Some(lsis) = input.local_secondary_indexes.as_deref() {
        if lsis.len() > limits.max_lsis_per_table {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: LocalSecondaryIndexes count exceeds limit of {}",
                limits.max_lsis_per_table
            )));
        }
    }
    Ok(())
}

/// Validate a `PutItem` request.
///
/// Checks table name, item size, key presence/types, and `ReturnValues`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_put_item(
    input: &PutItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(input.table_name.as_str(), limits)?;

    // REQ-DATA-001: PutItem only supports NONE and ALL_OLD
    let rv = input.return_values.as_ref();
    if !matches!(
        rv,
        None | Some(ReturnValues::None) | Some(ReturnValues::AllOld)
    ) {
        return Err(DynamoDbError::ValidationException(
            "Return values set to invalid value".to_owned(),
        ));
    }

    let item = wire_map_to_item(&input.item);
    validate_item_keys(&item, key_schema, attr_defs)?;
    validate_attribute_name_sizes(&item, limits)?;
    validate_item_numbers(&item)?;

    let size = item_size_bytes(&item);
    if size > limits.max_item_size_bytes {
        return Err(DynamoDbError::ValidationException(format!(
            "Item size has exceeded the maximum allowed size of {}",
            limits.max_item_size_bytes
        )));
    }

    validate_key_sizes(&item, key_schema, limits)?;

    Ok(())
}

/// Validate a `GetItem` request.
///
/// Checks table name and key presence/types.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_get_item(
    input: &GetItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(input.table_name.as_str(), limits)?;
    let key = wire_map_to_item(&input.key);
    validate_key_only(&key, key_schema, attr_defs)?;
    Ok(())
}

/// Validate a `DeleteItem` request.
///
/// Checks table name, key presence/types, and `ReturnValues`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_delete_item(
    input: &DeleteItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(input.table_name.as_str(), limits)?;

    // DeleteItem only supports NONE and ALL_OLD
    let rv = input.return_values.as_ref();
    if !matches!(
        rv,
        None | Some(ReturnValues::None) | Some(ReturnValues::AllOld)
    ) {
        return Err(DynamoDbError::ValidationException(
            "Return values set to invalid value".to_owned(),
        ));
    }

    let key = wire_map_to_item(&input.key);
    validate_key_only(&key, key_schema, attr_defs)?;
    Ok(())
}

/// Validate an `UpdateItem` request.
///
/// Checks table name, key presence/types, and `ReturnValues`.
/// `UpdateExpression` parsing is handled separately by the expression engine.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid input.
pub fn validate_update_item(
    input: &UpdateItemInput,
    limits: &LimitsConfig,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_table_name(input.table_name.as_str(), limits)?;
    let key = wire_map_to_item(&input.key);
    validate_key_only(&key, key_schema, attr_defs)?;

    // Either UpdateExpression or AttributeUpdates must be provided.
    // Note: an empty string UpdateExpression is "provided" but will fail later
    // with the correct "The expression can not be empty;" message from tokenize_for.
    let has_update_expr = input.update_expression.is_some();
    let has_attr_updates = input
        .attribute_updates
        .as_ref()
        .is_some_and(|u| !u.is_empty());

    if !has_update_expr && !has_attr_updates {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: An UpdateExpression must be provided"
                .to_owned(),
        ));
    }

    Ok(())
}

/// Validate that no attribute name exceeds the maximum allowed size (REQ-LIM-004).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if any attribute name exceeds the limit.
pub fn validate_attribute_name_sizes(
    item: &Item,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    for name in item.keys() {
        if name.len() > limits.max_attribute_name_bytes {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Size of attribute name '{}' \
                 has exceeded the maximum size limit of {} bytes",
                truncate_for_error(name),
                limits.max_attribute_name_bytes
            )));
        }
    }
    Ok(())
}

/// Truncate a string for inclusion in error messages.
fn truncate_for_error(s: &str) -> &str {
    let end = s.char_indices().nth(64).map_or(s.len(), |(idx, _)| idx);
    &s[..end]
}

/// Validate that an item contains all required key attributes with correct types.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if a key attribute is missing or has the wrong type.
pub fn validate_item_keys(
    item: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        let attr_name = ks.attribute_name.as_str();
        let value = item.get(attr_name).ok_or_else(|| {
            DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Missing the key {} in the item",
                attr_name
            ))
        })?;
        validate_key_attribute_type(attr_name, value, attr_defs)?;
    }
    Ok(())
}

/// Validate that a key map contains exactly the key attributes and nothing else.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if the key has extra/missing attributes or wrong types.
pub fn validate_key_only(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    // Must contain exactly the key attributes
    let expected_count = key_schema.len();
    if key.len() != expected_count {
        return Err(DynamoDbError::ValidationException(
            "The provided key element does not match the schema".to_owned(),
        ));
    }

    for ks in key_schema {
        let attr_name = ks.attribute_name.as_str();
        let value = key.get(attr_name).ok_or_else(|| {
            DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Missing the key {} in the item",
                attr_name
            ))
        })?;
        validate_key_attribute_type(attr_name, value, attr_defs)?;
    }
    Ok(())
}

/// Batch-specific key validation: uses `DynamoDB`'s batch error message for type mismatches.
///
/// Real `DynamoDB` returns "The provided key element does not match the schema" for
/// batch operations, not the single-item "Type mismatch" message.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on key count, missing key, or type mismatch.
pub fn validate_batch_key_only(
    key: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_key_only(key, key_schema, attr_defs).map_err(remap_key_type_mismatch)
}

/// Batch-specific item key validation: uses `DynamoDB`'s batch error message for type mismatches.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` on missing key or type mismatch.
pub fn validate_batch_item_keys(
    item: &Item,
    key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    validate_item_keys(item, key_schema, attr_defs).map_err(remap_key_type_mismatch)
}

/// Remap key type-mismatch errors to the batch/transaction-specific message.
///
/// Real DynamoDB uses "The provided key element does not match the schema"
/// for batch and transaction operations, not the single-item "Type mismatch"
/// message.
fn remap_key_type_mismatch(err: DynamoDbError) -> DynamoDbError {
    match &err {
        DynamoDbError::ValidationException(msg)
            if msg.contains("Type mismatch for key attribute") =>
        {
            DynamoDbError::ValidationException(
                "The provided key element does not match the schema".to_owned(),
            )
        }
        _ => err,
    }
}

/// Validate that a key attribute value matches the expected scalar type from `AttributeDefinitions`.
fn validate_key_attribute_type(
    attr_name: &str,
    value: &AttributeValue,
    attr_defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let expected_type = attr_defs
        .iter()
        .find(|ad| ad.attribute_name.as_str() == attr_name)
        .map(|ad| ad.attribute_type.clone());

    let Some(expected) = expected_type else {
        return Ok(());
    };

    let matches = matches!(
        (&expected, value),
        (ScalarAttributeType::S, AttributeValue::S(_))
            | (ScalarAttributeType::N, AttributeValue::N(_))
            | (ScalarAttributeType::B, AttributeValue::B(_))
    );

    if !matches {
        let type_char = match expected {
            ScalarAttributeType::S => "S",
            ScalarAttributeType::N => "N",
            ScalarAttributeType::B => "B",
        };
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Type mismatch for key attribute {attr_name}: expected: {type_char}"
        )));
    }

    Ok(())
}

/// Validate partition key and sort key sizes against limits.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if a key value exceeds its size limit.
pub fn validate_key_sizes(
    item: &Item,
    key_schema: &[KeySchemaElement],
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        let attr_name = ks.attribute_name.as_str();
        if let Some(value) = item.get(attr_name) {
            if matches!(value, AttributeValue::S(s) if s.is_empty()) {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: {}",
                    attr_name
                )));
            }
            let size = key_value_byte_size(value);
            let (max_size, key_label) = match ks.key_type {
                KeyType::Hash => (limits.max_partition_key_size_bytes, "partition key"),
                KeyType::Range => (limits.max_sort_key_size_bytes, "sort key"),
            };
            if size > max_size {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values are not valid. \
                     The {key_label} size must be between 1 and {max_size} bytes"
                )));
            }
        }
    }
    Ok(())
}

/// Get the byte size of a key attribute value.
fn key_value_byte_size(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(s) => s.len(),
        AttributeValue::N(n) => n.len(),
        AttributeValue::B(b) => b.as_ref().len(),
        _ => 0,
    }
}

/// Validate that an item does not exceed the maximum allowed size.
///
/// Called by the storage layer after applying update expressions to ensure
/// the resulting item is within the 400 KB limit.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` if the item exceeds the limit.
pub fn validate_item_size(item: &Item, max_bytes: usize) -> Result<(), DynamoDbError> {
    let size = item_size_bytes(item);
    if size > max_bytes {
        return Err(DynamoDbError::ValidationException(format!(
            "Item size has exceeded the maximum allowed size of {max_bytes}"
        )));
    }
    Ok(())
}

/// Validate all number values in an item are within DynamoDB limits.
pub fn validate_item_numbers(item: &Item) -> Result<(), DynamoDbError> {
    for value in item.values() {
        validate_attribute_number(value)?;
    }
    Ok(())
}

fn validate_lsi_requires_range_key(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let has_lsi = input
        .local_secondary_indexes
        .as_deref()
        .is_some_and(|v| !v.is_empty());
    if !has_lsi {
        return Ok(());
    }
    let key_schema = input
        .key_schema
        .as_ref()
        .expect("key_schema validated by smithy framework");
    let ks_inner = key_schema.inner();
    let has_range = ks_inner.len() >= 2 && ks_inner[1].key_type == KeyType::Range;
    if !has_range {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex".to_owned(),
        ));
    }
    Ok(())
}

fn validate_attribute_number(value: &AttributeValue) -> Result<(), DynamoDbError> {
    match value {
        AttributeValue::N(n) => {
            number::validate_and_normalize_number(n)?;
        }
        AttributeValue::Ns(set) => {
            for n in set {
                number::validate_and_normalize_number(n)?;
            }
        }
        AttributeValue::L(list) => {
            for v in list {
                validate_attribute_number(v)?;
            }
        }
        AttributeValue::M(map) => {
            for v in map.values() {
                validate_attribute_number(v)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_unique_index_names(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let mut names = std::collections::HashSet::new();
    if let Some(gsis) = input.global_secondary_indexes.as_deref() {
        for gsi in gsis {
            if !names.insert(gsi.index_name.as_str()) {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Duplicate index name: {}",
                    gsi.index_name.as_str()
                )));
            }
        }
    }
    if let Some(lsis) = input.local_secondary_indexes.as_deref() {
        for lsi in lsis {
            if !names.insert(lsi.index_name.as_str()) {
                return Err(DynamoDbError::ValidationException(format!(
                    "One or more parameter values were invalid: Duplicate index name: {}",
                    lsi.index_name.as_str()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb_server::model::{
        IndexName, KeySchemaAttributeName, KeySchema as WireKeySchema, Projection, ProjectionType,
    };
    use aws_sdk_dynamodb_server::model::{GlobalSecondaryIndex as GsiInput, ProvisionedThroughput};

    fn ksn(name: &str) -> KeySchemaAttributeName {
        KeySchemaAttributeName::try_from(name.to_owned()).unwrap()
    }

    fn make_ks(name: &str, key_type: KeyType) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: ksn(name),
            key_type,
        }
    }

    fn make_ad(name: &str, attr_type: ScalarAttributeType) -> AttributeDefinition {
        AttributeDefinition {
            attribute_name: ksn(name),
            attribute_type: attr_type,
        }
    }

    fn make_key_schema(elements: Vec<KeySchemaElement>) -> WireKeySchema {
        WireKeySchema::try_from(elements).unwrap()
    }

    fn make_table_name(name: &str) -> aws_sdk_dynamodb_server::model::TableArn {
        aws_sdk_dynamodb_server::model::TableArn::try_from(name.to_owned()).unwrap()
    }

    fn make_index_name(name: &str) -> IndexName {
        IndexName::try_from(name.to_owned()).unwrap()
    }

    fn base_input(
        key_schema: Vec<KeySchemaElement>,
        attr_defs: Vec<AttributeDefinition>,
    ) -> CreateTableInput {
        CreateTableInput {
            table_name: make_table_name("TestTable"),
            key_schema: Some(make_key_schema(key_schema)),
            attribute_definitions: Some(attr_defs),
            billing_mode: Some(BillingMode::PayPerRequest),
            provisioned_throughput: None,
            global_secondary_indexes: None,
            local_secondary_indexes: None,
            stream_specification: None,
            sse_specification: None,
            tags: None,
            deletion_protection_enabled: None,
            table_class: None,
            warm_throughput: None,
            resource_policy: None,
            on_demand_throughput: None,
            global_table_source_arn: None,
            global_table_settings_replication_mode: None,
        }
    }

    #[test]
    fn standard_table_rejects_multipart_keys() {
        let limits = LimitsConfig::default(); // allow_multipart_table_keys = false
        let input = base_input(
            vec![make_ks("pk1", KeyType::Hash), make_ks("pk2", KeyType::Hash)],
            vec![
                make_ad("pk1", ScalarAttributeType::S),
                make_ad("pk2", ScalarAttributeType::S),
            ],
        );
        assert!(validate_create_table(&input, &limits).is_err());
    }

    #[test]
    fn multipart_table_keys_allowed_when_enabled() {
        let limits = LimitsConfig {
            allow_multipart_table_keys: true,
            ..Default::default()
        };
        let input = base_input(
            vec![
                make_ks("pk1", KeyType::Hash),
                make_ks("pk2", KeyType::Hash),
                make_ks("sk1", KeyType::Range),
            ],
            vec![
                make_ad("pk1", ScalarAttributeType::S),
                make_ad("pk2", ScalarAttributeType::S),
                make_ad("sk1", ScalarAttributeType::S),
            ],
        );
        assert!(validate_create_table(&input, &limits).is_ok());
    }

    #[test]
    fn gsi_multipart_keys_always_allowed() {
        let limits = LimitsConfig::default(); // allow_multipart_table_keys = false
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk1", ScalarAttributeType::S),
                make_ad("gsi_pk2", ScalarAttributeType::S),
                make_ad("gsi_sk", ScalarAttributeType::N),
            ],
        );
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: make_index_name("my-gsi"),
            key_schema: make_key_schema(vec![
                make_ks("gsi_pk1", KeyType::Hash),
                make_ks("gsi_pk2", KeyType::Hash),
                make_ks("gsi_sk", KeyType::Range),
            ]),
            projection: Projection {
                projection_type: Some(ProjectionType::All),
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            on_demand_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_ok());
    }

    #[test]
    fn gsi_rejects_more_than_4_hash_keys() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("a", ScalarAttributeType::S),
                make_ad("b", ScalarAttributeType::S),
                make_ad("c", ScalarAttributeType::S),
                make_ad("d", ScalarAttributeType::S),
                make_ad("e", ScalarAttributeType::S),
            ],
        );
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: make_index_name("my-gsi"),
            key_schema: make_key_schema(vec![
                make_ks("a", KeyType::Hash),
                make_ks("b", KeyType::Hash),
                make_ks("c", KeyType::Hash),
                make_ks("d", KeyType::Hash),
                make_ks("e", KeyType::Hash),
            ]),
            projection: Projection {
                projection_type: Some(ProjectionType::All),
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            on_demand_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_err());
    }

    #[test]
    fn gsi_rejects_hash_after_range() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("a", ScalarAttributeType::S),
                make_ad("b", ScalarAttributeType::S),
                make_ad("c", ScalarAttributeType::S),
            ],
        );
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: make_index_name("my-gsi"),
            key_schema: make_key_schema(vec![
                make_ks("a", KeyType::Hash),
                make_ks("b", KeyType::Range),
                make_ks("c", KeyType::Hash), // HASH after RANGE — invalid
            ]),
            projection: Projection {
                projection_type: Some(ProjectionType::All),
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            on_demand_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_err());
    }

    #[test]
    fn attribute_name_within_limit_passes() {
        let limits = LimitsConfig::default();
        let mut item = Item::new();
        item.insert("ok_name".to_owned(), AttributeValue::S("v".to_owned()));
        assert!(validate_attribute_name_sizes(&item, &limits).is_ok());
    }

    #[test]
    fn gsi_provisioned_throughput_rejected_on_pay_per_request() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk", ScalarAttributeType::S),
            ],
        );
        input.billing_mode = Some(BillingMode::PayPerRequest);
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: make_index_name("my-gsi"),
            key_schema: make_key_schema(vec![make_ks("gsi_pk", KeyType::Hash)]),
            projection: Projection {
                projection_type: Some(ProjectionType::All),
                non_key_attributes: None,
            },
            provisioned_throughput: Some(ProvisionedThroughput {
                read_capacity_units: aws_sdk_dynamodb_server::model::PositiveLongObject::try_from(5i64).unwrap(),
                write_capacity_units: aws_sdk_dynamodb_server::model::PositiveLongObject::try_from(5i64).unwrap(),
            }),
            on_demand_throughput: None,
            warm_throughput: None,
        }]);
        let err = validate_create_table(&input, &limits).unwrap_err();
        assert!(
            err.to_string()
                .contains("ProvisionedThroughput should not be specified for index: my-gsi"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn gsi_without_provisioned_throughput_accepted_on_pay_per_request() {
        let limits = LimitsConfig::default();
        let mut input = base_input(
            vec![make_ks("pk", KeyType::Hash)],
            vec![
                make_ad("pk", ScalarAttributeType::S),
                make_ad("gsi_pk", ScalarAttributeType::S),
            ],
        );
        input.billing_mode = Some(BillingMode::PayPerRequest);
        input.global_secondary_indexes = Some(vec![GsiInput {
            index_name: make_index_name("my-gsi"),
            key_schema: make_key_schema(vec![make_ks("gsi_pk", KeyType::Hash)]),
            projection: Projection {
                projection_type: Some(ProjectionType::All),
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            on_demand_throughput: None,
            warm_throughput: None,
        }]);
        assert!(validate_create_table(&input, &limits).is_ok());
    }

    #[test]
    fn attribute_name_exceeding_limit_rejected() {
        let limits = LimitsConfig {
            max_attribute_name_bytes: 10,
            ..Default::default()
        };
        let mut item = Item::new();
        item.insert("a".repeat(11), AttributeValue::S("v".to_owned()));
        let err = validate_attribute_name_sizes(&item, &limits).unwrap_err();
        assert!(
            err.to_string().contains("Size of attribute name"),
            "unexpected error: {err}"
        );
    }
}
