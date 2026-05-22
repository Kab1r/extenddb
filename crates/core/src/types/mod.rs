// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB-shaped types.
//!
//! As of the integration with `aws-community-server-sdk-rust`, wire-shape
//! types come from the generated `aws-sdk-dynamodb-server` and
//! `aws-sdk-dynamodbstreams-server` crates. ExtendDB-internal abstractions
//! (`Item`, `TableKeyInfo`, `IndexInfo`, `UserIdentity`-replacement types,
//! local-fs import/export shapes, etc.) stay defined here and reference the
//! generated `AttributeValue`.
//!
//! See `docs/integration-port-deltas.md` for the full classification and the
//! per-item rationale for every re-export, rename, and INTERNAL retention
//! below.

// Files that stay (mixed INTERNAL/HELPER + WIRE-by-re-export).
// The other former files (`attribute_value.rs`, `backup.rs`, `batch.rs`,
// `capacity.rs`, `query.rs`, `stream.rs`, `transaction.rs`) are deleted in
// Task 2.3 — their items are now re-exported from the generated crates
// below.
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
// take/return `Item` and now operate on the generated `AttributeValue` — they
// will be retyped in Task 2.4.
pub use item::{Item, attribute_value_size, extract_key, item_size_bytes};

// `key_schema.rs`: `TableKeyInfo`, `IndexInfo`, `IndexType` are
// engine-internal cache shapes with no wire equivalent. The three helpers
// classify `KeySchemaElement`s by their `KeyType` (Hash/Range). Per the
// deltas doc, these helpers will be retyped in Task 2.4 to operate on the
// generated `KeySchemaElement`.
pub use key_schema::{
    IndexInfo, IndexType, TableKeyInfo, hash_key_elements, is_multipart_key_schema,
    range_key_elements,
};

// `import_export.rs`: all items reclassified INTERNAL per Q4 resolution.
// ExtendDB's local-filesystem import/export path keeps these types; the six
// import/export DynamoDB ops are dropped from the supported set.
pub use import_export::{
    CsvOptions, ExportDescription, ExportFormat, ExportStatus, ExportTableToPointInTimeInput,
    ExportTableToPointInTimeOutput, FileSource, ImportStatus, ImportTableDescription,
    ImportTableInput, ImportTableOutput, InputFormat, InputFormatOptions, TableCreationParameters,
};

// `table.rs`: only `TimeToLiveSpecificationOutput` is INTERNAL (provisional —
// may flip to DELETE in Task 2.21). All other items in that file are
// WIRE-by-re-export from `aws_sdk_dynamodb_server` below.
pub use table::TimeToLiveSpecificationOutput;

// -----------------------------------------------------------------------------
// WIRE re-exports from `aws_sdk_dynamodb_server`.
//
// Every item below appears verbatim in the deltas doc's classification table
// with the generated path `aws_sdk_dynamodb_server::{model,input,output}::*`.
// Existence of each shape was verified by greping the generated crate at
// /home/kabir/Documents/aws-community-server-sdk-rust/crates/servers/dynamodb/src/.
// -----------------------------------------------------------------------------

pub use aws_sdk_dynamodb_server::input::{
    BatchGetItemInput, BatchWriteItemInput, CreateTableInput, DeleteItemInput, DeleteTableInput,
    DescribeTableInput, DescribeTimeToLiveInput, GetItemInput, ListTablesInput,
    ListTagsOfResourceInput, PutItemInput, QueryInput, ScanInput, TagResourceInput,
    TransactGetItemsInput, TransactWriteItemsInput, UntagResourceInput, UpdateItemInput,
    UpdateTableInput, UpdateTimeToLiveInput,
};

pub use aws_sdk_dynamodb_server::output::{
    BatchGetItemOutput, BatchWriteItemOutput, CreateTableOutput, DeleteItemOutput,
    DeleteTableOutput, DescribeLimitsOutput, DescribeTableOutput, DescribeTimeToLiveOutput,
    GetItemOutput, ListTablesOutput, ListTagsOfResourceOutput, PutItemOutput, QueryOutput,
    ScanOutput, TransactGetItemsOutput, TransactWriteItemsOutput, UpdateItemOutput,
    UpdateTableOutput, UpdateTimeToLiveOutput,
};

pub use aws_sdk_dynamodb_server::model::{
    AttributeDefinition, AttributeValue, AttributeValueUpdate, BackupDescription, BackupDetails,
    BackupSummary, BillingMode, BillingModeSummary, CancellationReason, Capacity, Condition,
    ConditionalOperator, ConsumedCapacity, ContinuousBackupsDescription, DeleteRequest,
    ExpectedAttributeValue, GlobalSecondaryIndexUpdate, ItemCollectionMetrics, ItemResponse,
    KeySchemaElement, KeysAndAttributes, KeyType, PointInTimeRecoveryDescription,
    Projection, ProjectionType, ProvisionedThroughput, ProvisionedThroughputDescription,
    PutRequest, ReturnConsumedCapacity, ReturnItemCollectionMetrics,
    ReturnValuesOnConditionCheckFailure, ScalarAttributeType, Select, SourceTableDetails,
    SseDescription, SseType, StreamSpecification, StreamViewType, Tag, TableDescription,
    TableStatus, TimeToLiveDescription, TimeToLiveSpecification, TimeToLiveStatus,
    TransactGetItem, TransactWriteItem, WriteRequest,
};

// -----------------------------------------------------------------------------
// WIRE re-exports from `aws_sdk_dynamodb_server` with renames (the upstream
// ExtendDB name differs from the generated name). See deltas doc Notes
// column for each row.
// -----------------------------------------------------------------------------

// ExtendDB exposed this enum as plural `ReturnValues`; the generated enum is
// singular `ReturnValue`. Keep ExtendDB's name as the public alias.
pub use aws_sdk_dynamodb_server::model::ReturnValue as ReturnValues;

// `Gsi*`/`Lsi*` shorthand aliases — generated names are fully qualified
// `GlobalSecondaryIndex*`/`LocalSecondaryIndex*`.
pub use aws_sdk_dynamodb_server::model::{
    CreateGlobalSecondaryIndexAction as CreateGsiAction,
    DeleteGlobalSecondaryIndexAction as DeleteGsiAction,
    GlobalSecondaryIndex as GsiInput,
    GlobalSecondaryIndexDescription as GsiDescription,
    LocalSecondaryIndex as LsiInput,
    LocalSecondaryIndexDescription as LsiDescription,
    UpdateGlobalSecondaryIndexAction as UpdateGsiAction,
};

// Transact* family — the generated names drop the `Transact` prefix
// (`Get`/`Put`/`Delete`/`Update`/`ConditionCheck`); ExtendDB keeps it for
// readability at the TransactWriteItems / TransactGetItems boundary.
pub use aws_sdk_dynamodb_server::model::{
    ConditionCheck as TransactConditionCheck, Delete as TransactDelete, Get as TransactGet,
    Put as TransactPut, Update as TransactUpdate,
};

// -----------------------------------------------------------------------------
// WIRE re-exports from `aws_sdk_dynamodbstreams_server`.
// -----------------------------------------------------------------------------

pub use aws_sdk_dynamodbstreams_server::input::{
    DescribeStreamInput, GetRecordsInput, GetShardIteratorInput, ListStreamsInput,
};

pub use aws_sdk_dynamodbstreams_server::output::{
    DescribeStreamOutput, GetRecordsOutput, GetShardIteratorOutput, ListStreamsOutput,
};

pub use aws_sdk_dynamodbstreams_server::model::{
    SequenceNumberRange, Shard, ShardIteratorType, StreamDescription, StreamStatus,
};

// -----------------------------------------------------------------------------
// WIRE re-exports from `aws_sdk_dynamodbstreams_server` with renames.
// Per Q2 / Q3 resolutions in the deltas doc.
// -----------------------------------------------------------------------------

// Q2: ExtendDB's `StreamRecord` (the full wrapper with event_id/event_name/
// user_identity) corresponds to the generated `Record`. The generated
// `StreamRecord` (the inner DynamoDB-data subset) is what ExtendDB called
// `StreamRecordData` — that one is NOT re-exported here; consumers reference
// it directly as `aws_sdk_dynamodbstreams_server::model::StreamRecord`.
pub use aws_sdk_dynamodbstreams_server::model::Record as StreamRecord;

// ExtendDB's `StreamSummary` corresponds to the generated `Stream` (both have
// stream_arn/table_name/stream_label).
pub use aws_sdk_dynamodbstreams_server::model::Stream as StreamSummary;

// Q3: ExtendDB's `UserIdentity` corresponds to the generated `Identity`; the
// wire shape is identical (principal_id, r#type), but ExtendDB used
// `identity_type` as the field name.
pub use aws_sdk_dynamodbstreams_server::model::Identity as UserIdentity;

// ExtendDB's `StreamEventName` is the generated `OperationType` enum
// (`Insert`/`Modify`/`Remove`).
pub use aws_sdk_dynamodbstreams_server::model::OperationType as StreamEventName;
