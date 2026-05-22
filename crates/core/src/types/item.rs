// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! INTERNAL/HELPER definitions that survived Task 2.3.
//!
//! Per the deltas doc (`docs/integration-port-deltas.md`):
//! - `Item` is an INTERNAL alias for `BTreeMap<String, AttributeValue>` (Q1
//!   resolution: ExtendDB keeps a `BTreeMap` for deterministic key ordering
//!   even though the generated `AttributeValue::M` payload is `HashMap`).
//! - `extract_key`, `item_size_bytes`, and `attribute_value_size` are HELPERs
//!   that now operate on the generated `AttributeValue` from
//!   `aws_sdk_dynamodb_server`.
//!
//! All WIRE struct definitions that used to live here (`PutItemInput`,
//! `GetItemInput`, `ExpectedAttributeValue`, `ReturnValues`, etc.) are now
//! re-exported by `mod.rs` from the generated crate; their local definitions
//! were removed as part of this task.

use std::collections::BTreeMap;

use aws_sdk_dynamodb_server::model::{AttributeValue, KeySchemaElement};

/// A Virtual `DynamoDB` item — a map of attribute names to values.
///
/// Per the deltas doc Q1 resolution, ExtendDB-internal code uses `BTreeMap`
/// (not `HashMap`) so that iteration order is deterministic. Convert to/from
/// the generated `HashMap<AttributeName, AttributeValue>` shape (used by
/// `AttributeValue::M` and the various wire `key`/`item` map fields) at WIRE
/// boundaries.
pub type Item = BTreeMap<String, AttributeValue>;

/// Extract key attributes from a full item to build a key-only item.
///
/// Used to construct `LastEvaluatedKey` from the last scanned/queried item.
#[must_use]
pub fn extract_key(item: &Item, key_schema: &[KeySchemaElement]) -> Item {
    let mut key = BTreeMap::new();
    for ks in key_schema {
        let name = ks.attribute_name.as_str();
        if let Some(val) = item.get(name) {
            key.insert(name.to_owned(), val.clone());
        }
    }
    key
}

/// Calculate the size of a Virtual `DynamoDB` item in bytes.
///
/// `DynamoDB` item size = sum of (attribute name UTF-8 length + attribute value size)
/// for all attributes. This is used for the 400 KB item size limit check.
///
/// Reference: <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/CapacityUnitCalculations.html>
#[must_use]
pub fn item_size_bytes(item: &Item) -> usize {
    item.iter()
        .map(|(name, value)| name.len() + attribute_value_size(value))
        .sum()
}

/// Calculate the wire-format size of a single `AttributeValue`.
///
/// `DynamoDB` sizing rules:
/// - S: UTF-8 byte length
/// - N: string representation length (up to 38 significant digits + sign + decimal)
/// - B: raw byte length
/// - BOOL: 1 byte
/// - NULL: 1 byte
/// - L: 3 bytes overhead + sum of element sizes
/// - M: 3 bytes overhead + sum of (name length + value size) per entry
/// - SS/NS/BS: sum of element sizes
#[must_use]
pub fn attribute_value_size(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(s) => s.len(),
        AttributeValue::N(n) => n.len(),
        AttributeValue::B(b) => b.as_ref().len(),
        AttributeValue::Bool(_) | AttributeValue::Null(_) => 1,
        AttributeValue::L(list) => 3 + list.iter().map(attribute_value_size).sum::<usize>(),
        AttributeValue::M(map) => {
            3 + map
                .iter()
                .map(|(k, v)| k.as_str().len() + attribute_value_size(v))
                .sum::<usize>()
        }
        AttributeValue::Ss(set) => set.iter().map(String::len).sum(),
        AttributeValue::Ns(set) => set.iter().map(String::len).sum(),
        AttributeValue::Bs(set) => set.iter().map(|b| b.as_ref().len()).sum(),
    }
}
