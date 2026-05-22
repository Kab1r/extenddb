// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! INTERNAL/HELPER definitions that survived Task 2.3.
//!
//! Per the deltas doc (`docs/integration-port-deltas.md`):
//! - `TableKeyInfo`, `IndexInfo`, `IndexType` are INTERNAL cache shapes used
//!   by the engine layer to avoid extra `describe_table` round-trips. Their
//!   `key_schema`/`attribute_definitions`/`stream_specification` fields now
//!   reference the generated WIRE types (re-exported from `mod.rs`).
//! - `hash_key_elements`, `range_key_elements`, `is_multipart_key_schema` are
//!   HELPERs that classify the generated `KeySchemaElement` by its `KeyType`.
//!   They take and return references to the generated WIRE types.
//!
//! The WIRE types `KeySchemaElement`, `KeyType`, `AttributeDefinition`,
//! `ScalarAttributeType` are re-exported from `mod.rs` directly from
//! `aws_sdk_dynamodb_server`. Local serde-friendly duplicates with the same
//! names (`KeySchemaElement`, `KeyType`, `AttributeDefinition`,
//! `ScalarAttributeType`) remain at the bottom of this file because
//! `crates/core/src/types/table.rs` (kept by Task 2.3, awaiting a later
//! cleanup task) still uses them to keep its `#[derive(Deserialize)]`
//! structs compiling. Those local duplicates are not re-exported by
//! `mod.rs` and should be removed when `table.rs` is trimmed. To avoid
//! name collisions with the generated WIRE types, the helpers in this
//! file import the generated types under the `Wire*` aliases below.

use serde::{Deserialize, Serialize};

// Bring the generated WIRE types in with disambiguated names so the helpers
// below can be typed against them without colliding with the same-named
// local serde-friendly duplicates defined further down this file.
use aws_sdk_dynamodb_server::model::{
    KeySchemaElement as WireKeySchemaElement, KeyType as WireKeyType,
    Projection as WireProjection,
};

/// Lightweight key schema + attribute definitions for a table.
///
/// Used by data operations (`PutItem`, `GetItem`) that need key metadata
/// without the full `TableDescription` overhead. Includes stream specification
/// so write operations can check stream status without an extra SQL round-trip.
#[derive(Debug, Clone)]
pub struct TableKeyInfo {
    pub table_name: String,
    pub account_id: String,
    pub table_id: String,
    pub key_schema: Vec<aws_sdk_dynamodb_server::model::KeySchemaElement>,
    pub attribute_definitions: Vec<aws_sdk_dynamodb_server::model::AttributeDefinition>,
    /// Whether the table has at least one local secondary index.
    /// Used to decide whether `ItemCollectionMetrics` should be returned.
    pub has_lsi: bool,
    /// Stream specification for the table, if streams are configured.
    /// Cached here to avoid an extra `describe_table` call per write operation.
    pub stream_specification: Option<aws_sdk_dynamodb_server::model::StreamSpecification>,
}

/// Extract all HASH key elements from a key schema (preserving order).
#[must_use]
pub fn hash_key_elements(key_schema: &[WireKeySchemaElement]) -> Vec<&WireKeySchemaElement> {
    key_schema
        .iter()
        .filter(|ks| ks.key_type == WireKeyType::Hash)
        .collect()
}

/// Extract all RANGE key elements from a key schema (preserving order).
#[must_use]
pub fn range_key_elements(key_schema: &[WireKeySchemaElement]) -> Vec<&WireKeySchemaElement> {
    key_schema
        .iter()
        .filter(|ks| ks.key_type == WireKeyType::Range)
        .collect()
}

/// Returns `true` if the key schema has more than one HASH or more than one RANGE element.
#[must_use]
pub fn is_multipart_key_schema(key_schema: &[WireKeySchemaElement]) -> bool {
    let hash_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == WireKeyType::Hash)
        .count();
    let range_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == WireKeyType::Range)
        .count();
    hash_count > 1 || range_count > 1
}

/// Index type — GSI or LSI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexType {
    /// Global secondary index — different partition key allowed.
    Gsi,
    /// Local secondary index — same partition key as base table.
    Lsi,
}

/// Metadata for a secondary index, used by query/scan operations.
#[derive(Debug, Clone)]
pub struct IndexInfo {
    /// Name of the index.
    pub index_name: String,
    /// Unique identifier for the index (used as PG table name suffix).
    pub index_id: String,
    /// GSI or LSI.
    pub index_type: IndexType,
    /// Key schema of the index (HASH, optional RANGE).
    pub key_schema: Vec<aws_sdk_dynamodb_server::model::KeySchemaElement>,
    /// Projection configuration.
    pub projection: WireProjection,
}

// -----------------------------------------------------------------------------
// Local serde-friendly duplicates kept solely for `crates/core/src/types/table.rs`
// (which Task 2.3 left undeleted). Not re-exported by `mod.rs`. Slated for
// removal when `table.rs` is cleaned up.
// -----------------------------------------------------------------------------

/// Key schema element — local serde-deriving duplicate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeySchemaElement {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
    #[serde(rename = "KeyType")]
    pub key_type: KeyType,
}

/// Key type — HASH (partition key) or RANGE (sort key) — local duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum KeyType {
    #[serde(rename = "HASH")]
    Hash,
    #[serde(rename = "RANGE")]
    Range,
}

impl<'de> serde::Deserialize<'de> for KeyType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "HASH" => Ok(Self::Hash),
            "RANGE" => Ok(Self::Range),
            other => Err(serde::de::Error::custom(format!(
                "1 validation error detected: Value '{other}' at 'keySchema.1.member.keyType' \
                 failed to satisfy constraint: Member must satisfy enum value set: [HASH, RANGE]"
            ))),
        }
    }
}

/// Attribute definition — local serde-deriving duplicate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AttributeDefinition {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
    #[serde(rename = "AttributeType")]
    pub attribute_type: ScalarAttributeType,
}

/// Scalar attribute type — local serde-deriving duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ScalarAttributeType {
    S,
    N,
    B,
}

impl<'de> serde::Deserialize<'de> for ScalarAttributeType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "S" => Ok(Self::S),
            "N" => Ok(Self::N),
            "B" => Ok(Self::B),
            other => Err(serde::de::Error::custom(format!(
                "1 validation error detected: Value '{other}' at 'attributeDefinitions.1.member.attributeType' \
                 failed to satisfy constraint: Member must satisfy enum value set: [B, N, S]"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        IndexType, hash_key_elements, is_multipart_key_schema, range_key_elements,
    };
    use aws_sdk_dynamodb_server::model::{
        KeySchemaAttributeName, KeySchemaElement, KeyType,
    };

    fn ks(name: &str, key_type: KeyType) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: KeySchemaAttributeName::try_from(name.to_owned()).unwrap(),
            key_type,
        }
    }

    #[test]
    fn hash_key_elements_single() {
        let schema = vec![ks("pk", KeyType::Hash)];
        let hashes = hash_key_elements(&schema);
        assert_eq!(hashes.len(), 1);
        assert_eq!(hashes[0].attribute_name.as_str(), "pk");
    }

    #[test]
    fn hash_key_elements_with_range() {
        let schema = vec![ks("pk", KeyType::Hash), ks("sk", KeyType::Range)];
        let hashes = hash_key_elements(&schema);
        assert_eq!(hashes.len(), 1);
        assert_eq!(hashes[0].attribute_name.as_str(), "pk");
    }

    #[test]
    fn range_key_elements_present() {
        let schema = vec![ks("pk", KeyType::Hash), ks("sk", KeyType::Range)];
        let ranges = range_key_elements(&schema);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].attribute_name.as_str(), "sk");
    }

    #[test]
    fn range_key_elements_absent() {
        let schema = vec![ks("pk", KeyType::Hash)];
        let ranges = range_key_elements(&schema);
        assert!(ranges.is_empty());
    }

    #[test]
    fn is_multipart_single_hash() {
        let schema = vec![ks("pk", KeyType::Hash)];
        assert!(!is_multipart_key_schema(&schema));
    }

    #[test]
    fn is_multipart_hash_and_range() {
        let schema = vec![ks("pk", KeyType::Hash), ks("sk", KeyType::Range)];
        assert!(!is_multipart_key_schema(&schema));
    }

    #[test]
    fn is_multipart_two_hashes() {
        let schema = vec![ks("pk1", KeyType::Hash), ks("pk2", KeyType::Hash)];
        assert!(is_multipart_key_schema(&schema));
    }

    #[test]
    fn is_multipart_two_ranges() {
        let schema = vec![
            ks("pk", KeyType::Hash),
            ks("sk1", KeyType::Range),
            ks("sk2", KeyType::Range),
        ];
        assert!(is_multipart_key_schema(&schema));
    }

    // The previous serde-roundtrip tests for `KeySchemaElement`,
    // `AttributeDefinition`, and `ScalarAttributeType` targeted the local
    // serde-deriving duplicates kept for `table.rs`. They will be reinstated
    // (or replaced) against the generated WIRE types once the `av_serde`
    // helpers from Task 2.8 land.

    #[test]
    fn index_type_classifies_as_expected() {
        assert_ne!(IndexType::Gsi, IndexType::Lsi);
    }
}
