// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! ExtendDB-internal types.
//!
//! This module exports only types that are defined locally within ExtendDB —
//! engine-internal abstractions (`Item`, `TableKeyInfo`, `IndexInfo`),
//! helper functions (`extract_key`, `item_size_bytes`, etc.), local-filesystem
//! import/export shapes, and serialization helpers (`av_serde`, `catalog_serde`).
//!
//! Wire-shape types (inputs, outputs, models) come directly from the generated
//! `aws_sdk_dynamodb_server` and `aws_sdk_dynamodbstreams_server` crates.
//! Consumers import those directly; this module no longer re-exports them.

// Files that stay (mixed INTERNAL/HELPER + serialization helpers).
mod av_serde;
pub mod catalog_serde;
mod import_export;
mod item;
mod key_schema;
mod table;

// -----------------------------------------------------------------------------
// INTERNAL / HELPER re-exports from the surviving local modules.
// -----------------------------------------------------------------------------

// `av_serde.rs`: helpers to round-trip between `AttributeValue` /
// `Item` and `serde_json::Value` using DynamoDB JSON encoding, for use
// at Postgres JSON-column boundaries where the generated types lack
// Serialize/Deserialize.
pub use av_serde::{AvSerdeError, av_from_json, av_to_json, item_from_json, item_to_json};

// `item.rs`: `Item` is the canonical ExtendDB-internal alias
// (`BTreeMap<String, AttributeValue>` per Q1 resolution). The three helpers
// take/return `Item` and operate on the generated `AttributeValue`.
pub use item::{Item, attribute_value_size, extract_key, item_size_bytes};

// `key_schema.rs`: `TableKeyInfo`, `IndexInfo`, `IndexType` are
// engine-internal cache shapes with no wire equivalent. The three helpers
// classify `KeySchemaElement`s by their `KeyType` (Hash/Range).
pub use key_schema::{
    IndexInfo, IndexType, TableKeyInfo, hash_key_elements, is_multipart_key_schema,
    range_key_elements,
};

// `import_export.rs`: all items INTERNAL per Q4 resolution.
// ExtendDB's local-filesystem import/export path keeps these types; the six
// import/export DynamoDB ops are dropped from the supported set.
pub use import_export::{
    CsvOptions, ExportDescription, ExportFormat, ExportStatus, ExportTableToPointInTimeInput,
    ExportTableToPointInTimeOutput, FileSource, ImportStatus, ImportTableDescription,
    ImportTableInput, ImportTableOutput, InputFormat, InputFormatOptions, TableCreationParameters,
};

// `table.rs`: only `TimeToLiveSpecificationOutput` is INTERNAL (provisional —
// may flip to DELETE in Task 2.21).
pub use table::TimeToLiveSpecificationOutput;
