<!-- Working document for the phase-2-type-swap branch.
     Removed in Phase 3 Task 3.4. Not intended for upstream consumption. -->

# Port deltas — working doc for `phase-2-type-swap`

This is the canonical reference for Tasks 2.2–2.31. It enumerates every `pub`
item exported by `crates/core/src/types/` (per its `mod.rs`), classifies each
as WIRE / INTERNAL / HELPER, and names the generated location for every WIRE
item so the Task 2.2 re-export shim can be written mechanically.

**Generated paths used below.** Per inspection of the generated crates:

- `aws_sdk_dynamodb_server::model::*` — every modeled struct/enum (e.g.
  `AttributeValue`, `KeySchemaElement`, `Capacity`, `Projection`,
  `GlobalSecondaryIndex`, `BackupDescription`, `TableDescription`).
- `aws_sdk_dynamodb_server::input::*` — operation input shapes
  (`GetItemInput`, `PutItemInput`, `BatchWriteItemInput`, etc.).
- `aws_sdk_dynamodb_server::output::*` — operation output shapes
  (`GetItemOutput`, `PutItemOutput`, etc.).
- `aws_sdk_dynamodb_server::types::*` — only `Blob`, `DateTime`,
  `DateTimeFormat`, `DisplayErrorContext` (no shapes).
- `aws_sdk_dynamodbstreams_server::{model,input,output}::*` — same layout
  for the streams service.

**Critical structural deltas** that affect every WIRE re-export. Code that
consumes WIRE types will need to adapt to all of these:

1. **`AttributeValue::M` keys are `AttributeName` (newtype around `String`),
   not `String`.** ExtendDB's `Item` (`HashMap<String, AttributeValue>`) is
   *not* assignment-compatible with the generated `M(HashMap<AttributeName,
   AttributeValue>)` payload. Either (a) keep `Item = HashMap<String,
   AttributeValue>` and convert at every M boundary, or (b) redefine `Item =
   HashMap<AttributeName, AttributeValue>` and adapt every helper. Task 2.4
   needs to commit to one of these. **Default recommendation:** keep `Item =
   HashMap<String, AttributeValue>`, since `AttributeName` is `From<String>`-able
   and the engine code already speaks strings; add a thin `Item::into_av_m()`
   converter in `av_ext` (Task 2.5).
2. **Most "required" upstream fields are `Option<T>` on the generated side,
   because the Smithy models do not apply `@required`.** GetItemInput's
   `table_name` *is* required (and lands as bare `TableArn`, not `Option`),
   but its `attributes_to_get`, `consistent_read`, etc. are `Option<T>` on
   both sides. PutItemInput, by contrast, has *no* `@required` on most
   fields. Consumers (Task 2.9 onwards) must unwrap `Option<T>` on fields
   that ExtendDB previously took as bare values — see the `@required` deltas
   table below.
3. **Many scalar/string fields are wrapped in newtype shapes**
   (`TableName(String)`, `TableArn(String)`, `KeySchemaAttributeName(String)`,
   `AttributeName(String)`, `BackupName(String)`, `IndexName(String)`,
   `StreamArn(String)`, `ShardId(String)`, `SequenceNumber(String)`,
   `ShardIterator(String)`, `PositiveIntegerObject(i32)`,
   `PositiveLongObject(i64)`, `BackupSizeBytes(i64)`, `ScanSegment(i32)`,
   …). Each newtype is `pub(crate)`-construct, so callers use
   `TableName::try_from(s)` (validated) or read `.inner()`/`as_str()`. Plan
   helpers in Task 2.5 (`av_ext`) to bridge these idiomatically.
4. **`Item` cannot be a thin alias if we want method receivers.** ExtendDB
   currently does `Item = BTreeMap<String, AttributeValue>` (sorted). The
   generated crate uses `HashMap`. Engine code that relies on stable iter
   order (snapshot keys, hash digest of items) must either keep using a
   `BTreeMap`-flavored alias in ExtendDB-internal code or adopt explicit
   sorting at the boundaries. Task 2.4 needs to commit. **Default
   recommendation:** keep `Item = BTreeMap<String, AttributeValue>` in
   ExtendDB internals; convert at the WIRE boundary.

## File classification: `crates/core/src/types/`

For each file, every `pub` item is classified as WIRE (replace with
generated re-export), INTERNAL (keep, retype `AttributeValue` refs), or
HELPER (keep, retype).

| File | Item | Classification | Generated location (if WIRE) | Notes |
|------|------|----------------|------------------------------|-------|
| attribute_value.rs | `AttributeValue` | WIRE | `aws_sdk_dynamodb_server::model::AttributeValue` | Variants renamed: `SS/NS/BS` → `Ss/Ns/Bs`; `B(Vec<u8>)` → `B(Blob)`; `Null` (unit) → `Null(bool)`; `M(BTreeMap<String, AV>)` → `M(HashMap<AttributeName, AV>)`. ExtendDB also implements custom Serde for the DynamoDB JSON descriptor format — the generated crate emits its own protocol serde via `protocol_serde/`, so this hand-rolled serde must NOT be re-exported. ExtendDB callers that round-trip AVs to JSON for storage need an `av_ext` extension. |
| backup.rs | `BackupDescription` | WIRE | `aws_sdk_dynamodb_server::model::BackupDescription` | Generated: all fields `Option<T>` (no `@required`); ExtendDB had required `backup_details`/`source_table_details`. |
| backup.rs | `BackupDetails` | WIRE | `aws_sdk_dynamodb_server::model::BackupDetails` | Field types: `backup_arn: Option<BackupArn>`, `backup_size_bytes: Option<BackupSizeBytes>`, `backup_creation_date_time: Option<DateTime>`. |
| backup.rs | `BackupSummary` | WIRE | `aws_sdk_dynamodb_server::model::BackupSummary` | Same — generated has all `Option<T>`. ExtendDB version had required scalars. |
| backup.rs | `ContinuousBackupsDescription` | WIRE | `aws_sdk_dynamodb_server::model::ContinuousBackupsDescription` | |
| backup.rs | `PointInTimeRecoveryDescription` | WIRE | `aws_sdk_dynamodb_server::model::PointInTimeRecoveryDescription` | `earliest_restorable_date_time`/`latest_restorable_date_time` typed as `Option<DateTime>` not `Option<f64>`. |
| backup.rs | `SourceTableDetails` | WIRE | `aws_sdk_dynamodb_server::model::SourceTableDetails` | Generated has many more fields than ExtendDB's truncated version (table_arn, table_size_bytes, item_count, key_schema, etc. all as `Option<T>`). |
| batch.rs | `BatchGetItemInput` | WIRE | `aws_sdk_dynamodb_server::input::BatchGetItemInput` | `request_items: BatchGetRequestMap` (HashMap<TableArn, KeysAndAttributes> newtype). |
| batch.rs | `BatchGetItemOutput` | WIRE | `aws_sdk_dynamodb_server::output::BatchGetItemOutput` | |
| batch.rs | `BatchWriteItemInput` | WIRE | `aws_sdk_dynamodb_server::input::BatchWriteItemInput` | |
| batch.rs | `BatchWriteItemOutput` | WIRE | `aws_sdk_dynamodb_server::output::BatchWriteItemOutput` | |
| batch.rs | `DeleteRequest` | WIRE | `aws_sdk_dynamodb_server::model::DeleteRequest` | |
| batch.rs | `KeysAndAttributes` | WIRE | `aws_sdk_dynamodb_server::model::KeysAndAttributes` | `keys: KeyList` (newtype `Vec<HashMap<AttributeName, AttributeValue>>`). |
| batch.rs | `PutRequest` | WIRE | `aws_sdk_dynamodb_server::model::PutRequest` | |
| batch.rs | `WriteRequest` | WIRE | `aws_sdk_dynamodb_server::model::WriteRequest` | |
| capacity.rs | `Capacity` | WIRE | `aws_sdk_dynamodb_server::model::Capacity` | |
| capacity.rs | `ConsumedCapacity` | WIRE | `aws_sdk_dynamodb_server::model::ConsumedCapacity` | All fields `Option<T>` on generated side. ExtendDB had `read()`/`write()` constructors — those go into a `cap_ext` extension trait (Task 2.5) OR get inlined at the few call sites. |
| capacity.rs | `ItemCollectionMetrics` | WIRE | `aws_sdk_dynamodb_server::model::ItemCollectionMetrics` | ExtendDB had a `stub()` helper — move to extension trait. |
| capacity.rs | `ReturnConsumedCapacity` | WIRE | `aws_sdk_dynamodb_server::model::ReturnConsumedCapacity` | Generated is `#[non_exhaustive]` enum with `Indexes`, `None`, `Total` (named differently? — check). Plus `Unknown(UnknownVariantValue)`. |
| capacity.rs | `ReturnItemCollectionMetrics` | WIRE | `aws_sdk_dynamodb_server::model::ReturnItemCollectionMetrics` | |
| capacity.rs | `ReturnValuesOnConditionCheckFailure` | WIRE | `aws_sdk_dynamodb_server::model::ReturnValuesOnConditionCheckFailure` | |
| import_export.rs | `CsvOptions` | **INTERNAL** | n/a | Per Q4 resolution: all `import_export.rs` items reclassified INTERNAL. File stays in place; types remain used by ExtendDB's local-fs import/export path (CLI, management HTTP API). The corresponding generated DynamoDB ops (ImportTable, ExportTableToPointInTime, DescribeImport/Export, ListImports/Exports) are **dropped from supported ops** — the generated trait's default `panic!` is what callers hit. |
| import_export.rs | `ExportDescription` | **INTERNAL** | n/a | Per Q4 — see CsvOptions row. |
| import_export.rs | `ExportFormat` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `ExportStatus` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `ExportTableToPointInTimeInput` | **INTERNAL** | n/a | ExtendDB-specific divergence: uses `FilePath` (local fs) instead of required `S3Bucket`. Per Q4: op dropped from supported set; type stays for ExtendDB's CLI/management API. |
| import_export.rs | `ExportTableToPointInTimeOutput` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `FileSource` | **INTERNAL** | n/a | ExtendDB-specific replacement for `S3BucketSource`. Stays defined locally. |
| import_export.rs | `ImportStatus` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `ImportTableDescription` | **INTERNAL** | n/a | Per Q4 — file_source-shaped, no S3 fields. |
| import_export.rs | `ImportTableInput` | **INTERNAL** | n/a | ExtendDB-specific divergence: uses `FileSource` instead of required `S3BucketSource`. Per Q4: op dropped; type stays. |
| import_export.rs | `ImportTableOutput` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `InputFormat` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `InputFormatOptions` | **INTERNAL** | n/a | Per Q4. |
| import_export.rs | `TableCreationParameters` | **INTERNAL** | n/a | Per Q4. (Generated equivalent exists but is unreachable since the parent input ops are unsupported.) |
| item.rs | `AttributeValueUpdate` | WIRE | `aws_sdk_dynamodb_server::model::AttributeValueUpdate` | Generated has `action: Option<AttributeAction>` (enum) instead of ExtendDB's `action: String`. |
| item.rs | `ConditionalOperator` | WIRE | `aws_sdk_dynamodb_server::model::ConditionalOperator` | |
| item.rs | `DeleteItemInput` | WIRE | `aws_sdk_dynamodb_server::input::DeleteItemInput` | |
| item.rs | `DeleteItemOutput` | WIRE | `aws_sdk_dynamodb_server::output::DeleteItemOutput` | |
| item.rs | `ExpectedAttributeValue` | WIRE | `aws_sdk_dynamodb_server::model::ExpectedAttributeValue` | Generated has `comparison_operator: Option<ComparisonOperator>` (enum) instead of `Option<String>`. |
| item.rs | `GetItemInput` | WIRE | `aws_sdk_dynamodb_server::input::GetItemInput` | Canary for Task 2.9. See `@required` table below. |
| item.rs | `GetItemOutput` | WIRE | `aws_sdk_dynamodb_server::output::GetItemOutput` | |
| item.rs | `Item` | **INTERNAL** | n/a — alias for `BTreeMap<String, AttributeValue>` | Stays locally defined; the `AttributeValue` in the alias becomes the generated one. Generated equivalent (`HashMap<AttributeName, AttributeValue>` inside `AttributeValue::M`) is *not* a drop-in. Convert at WIRE boundaries. |
| item.rs | `PutItemInput` | WIRE | `aws_sdk_dynamodb_server::input::PutItemInput` | |
| item.rs | `PutItemOutput` | WIRE | `aws_sdk_dynamodb_server::output::PutItemOutput` | |
| item.rs | `ReturnValues` | WIRE | `aws_sdk_dynamodb_server::model::ReturnValue` | **Name change**: generated is `ReturnValue` (singular), not `ReturnValues`. Re-export under both names for source compatibility. |
| item.rs | `UpdateItemInput` | WIRE | `aws_sdk_dynamodb_server::input::UpdateItemInput` | |
| item.rs | `UpdateItemOutput` | WIRE | `aws_sdk_dynamodb_server::output::UpdateItemOutput` | |
| item.rs | `extract_key` | **HELPER** | n/a | Retype: takes `&Item` (which now contains generated `AttributeValue`) and `&[KeySchemaElement]`. Body unchanged. |
| item.rs | `item_size_bytes` | **HELPER** | n/a | Retype: walks the new `AttributeValue` variants (rename arms). |
| item.rs | `attribute_value_size` | **HELPER** | n/a | Match arms rebuild: `B(b)` is `Blob` (use `b.as_ref().len()`); `Bs(s)` is `Vec<Blob>` (sum `b.as_ref().len()`); `Null(_)` is `Null(bool)` not unit; `M(m)` walks `HashMap<AttributeName, AV>` (use `k.as_str().len()`). |
| key_schema.rs | `AttributeDefinition` | WIRE | `aws_sdk_dynamodb_server::model::AttributeDefinition` | Generated: `attribute_name: KeySchemaAttributeName` (newtype), `attribute_type: ScalarAttributeType`. |
| key_schema.rs | `IndexInfo` | **INTERNAL** | n/a | Internal cache type for engine; no Smithy equivalent. Retype `key_schema: Vec<KeySchemaElement>` to the generated KSE. |
| key_schema.rs | `IndexType` | **INTERNAL** | n/a | Internal enum (`Gsi`/`Lsi`) — engine-only classification, no wire shape. |
| key_schema.rs | `KeySchemaElement` | WIRE | `aws_sdk_dynamodb_server::model::KeySchemaElement` | Generated: `attribute_name: KeySchemaAttributeName` (newtype around String). |
| key_schema.rs | `KeyType` | WIRE | `aws_sdk_dynamodb_server::model::KeyType` | Generated `#[non_exhaustive]` adds `Unknown(UnknownVariantValue)`. |
| key_schema.rs | `ScalarAttributeType` | WIRE | `aws_sdk_dynamodb_server::model::ScalarAttributeType` | Generated `#[non_exhaustive]` adds `Unknown(...)`. |
| key_schema.rs | `TableKeyInfo` | **INTERNAL** | n/a | Internal cache type for the engine layer. Retype its `key_schema: Vec<KeySchemaElement>`, `attribute_definitions: Vec<AttributeDefinition>`, and `stream_specification: Option<StreamSpecification>` to the generated equivalents. |
| key_schema.rs | `hash_key_elements` | **HELPER** | n/a | Retype param to `&[KeySchemaElement]` (generated). The filter on `KeyType::Hash` still works (open enum match arm). |
| key_schema.rs | `range_key_elements` | **HELPER** | n/a | Same. |
| key_schema.rs | `is_multipart_key_schema` | **HELPER** | n/a | Same. |
| query.rs | `Condition` | WIRE | `aws_sdk_dynamodb_server::model::Condition` | Generated: `comparison_operator: ComparisonOperator` (enum, `@required`) not `String`. `attribute_value_list: Option<Vec<AttributeValue>>`. |
| query.rs | `QueryInput` | WIRE | `aws_sdk_dynamodb_server::input::QueryInput` | |
| query.rs | `QueryOutput` | WIRE | `aws_sdk_dynamodb_server::output::QueryOutput` | |
| query.rs | `ScanInput` | WIRE | `aws_sdk_dynamodb_server::input::ScanInput` | |
| query.rs | `ScanOutput` | WIRE | `aws_sdk_dynamodb_server::output::ScanOutput` | |
| query.rs | `Select` | WIRE | `aws_sdk_dynamodb_server::model::Select` | |
| stream.rs | `DescribeStreamInput` | WIRE | `aws_sdk_dynamodbstreams_server::input::DescribeStreamInput` | |
| stream.rs | `DescribeStreamOutput` | WIRE | `aws_sdk_dynamodbstreams_server::output::DescribeStreamOutput` | |
| stream.rs | `GetRecordsInput` | WIRE | `aws_sdk_dynamodbstreams_server::input::GetRecordsInput` | |
| stream.rs | `GetRecordsOutput` | WIRE | `aws_sdk_dynamodbstreams_server::output::GetRecordsOutput` | `records: Option<RecordList>` of `Record` (not `StreamRecord`). |
| stream.rs | `GetShardIteratorInput` | WIRE | `aws_sdk_dynamodbstreams_server::input::GetShardIteratorInput` | |
| stream.rs | `GetShardIteratorOutput` | WIRE | `aws_sdk_dynamodbstreams_server::output::GetShardIteratorOutput` | |
| stream.rs | `ListStreamsInput` | WIRE | `aws_sdk_dynamodbstreams_server::input::ListStreamsInput` | |
| stream.rs | `ListStreamsOutput` | WIRE | `aws_sdk_dynamodbstreams_server::output::ListStreamsOutput` | `streams: Option<StreamList>` of generated `Stream` (not `StreamSummary`). |
| stream.rs | `SequenceNumberRange` | WIRE | `aws_sdk_dynamodbstreams_server::model::SequenceNumberRange` | |
| stream.rs | `Shard` | WIRE | `aws_sdk_dynamodbstreams_server::model::Shard` | |
| stream.rs | `ShardIteratorType` | WIRE | `aws_sdk_dynamodbstreams_server::model::ShardIteratorType` | |
| stream.rs | `StreamDescription` | WIRE | `aws_sdk_dynamodbstreams_server::model::StreamDescription` | |
| stream.rs | `StreamEventName` | WIRE — **renamed** | `aws_sdk_dynamodbstreams_server::model::OperationType` | Generated enum is named `OperationType` with variants `Insert`/`Modify`/`Remove`. Re-export as `pub use OperationType as StreamEventName;` for source compat. |
| stream.rs | `StreamRecord` | WIRE — **renamed** | `aws_sdk_dynamodbstreams_server::model::Record` | **NAMING COLLISION.** ExtendDB's `StreamRecord` (the full wrapper with `event_id`/`event_name`/`user_identity`) corresponds to generated `Record`. Generated `StreamRecord` is the *inner* DynamoDB-data subset. Re-export as `pub use Record as StreamRecord;`. See Open Questions below. |
| stream.rs | `StreamRecordData` | WIRE — **same name, different role** | `aws_sdk_dynamodbstreams_server::model::StreamRecord` | ExtendDB's `StreamRecordData` (the inner data subset) corresponds to generated `StreamRecord`. Re-export as `pub use StreamRecord as StreamRecordData;` — note this competes with the rename above; the re-export shim must pick one canonical name per layer. **Default plan**: `pub use Record as StreamRecord;` (top-level), and `pub use StreamRecord as StreamRecordData;` is impossible in the same scope. **Resolution**: rename inside ExtendDB consumers — call the generated `StreamRecord` directly by its qualified path `aws_sdk_dynamodbstreams_server::model::StreamRecord` where currently `StreamRecordData` is used. Track this divergence as an open question. |
| stream.rs | `StreamStatus` | WIRE | `aws_sdk_dynamodbstreams_server::model::StreamStatus` | Generated `#[non_exhaustive]`. |
| stream.rs | `StreamSummary` | WIRE — **renamed** | `aws_sdk_dynamodbstreams_server::model::Stream` | Re-export as `pub use Stream as StreamSummary;`. Both have `stream_arn`/`table_name`/`stream_label`. |
| stream.rs | `UserIdentity` | WIRE — **renamed, partial divergence** | `aws_sdk_dynamodbstreams_server::model::Identity` | Generated `Identity` has `principal_id: Option<String>` and `r#type: Option<String>`; ExtendDB had required `identity_type: String` (note: ExtendDB serializes the field as `Type` via `#[serde(rename = "Type")]`, generated uses the raw field `r#type` and the smithy serde emits `Type`). Re-export as `pub use Identity as UserIdentity;`. Consumers that pattern-match on `identity_type` must rewrite to `r#type` (or use the accessor `identity.r#type()`). |
| table.rs | `BillingMode` | WIRE | `aws_sdk_dynamodb_server::model::BillingMode` | `#[non_exhaustive]`; variants `PayPerRequest`, `Provisioned`. |
| table.rs | `BillingModeSummary` | WIRE | `aws_sdk_dynamodb_server::model::BillingModeSummary` | |
| table.rs | `CreateGsiAction` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::CreateGlobalSecondaryIndexAction` | Re-export as `pub use CreateGlobalSecondaryIndexAction as CreateGsiAction;`. |
| table.rs | `CreateTableInput` | WIRE | `aws_sdk_dynamodb_server::input::CreateTableInput` | |
| table.rs | `CreateTableOutput` | WIRE | `aws_sdk_dynamodb_server::output::CreateTableOutput` | |
| table.rs | `DeleteGsiAction` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::DeleteGlobalSecondaryIndexAction` | Re-export under both names. |
| table.rs | `DeleteTableInput` | WIRE | `aws_sdk_dynamodb_server::input::DeleteTableInput` | |
| table.rs | `DeleteTableOutput` | WIRE | `aws_sdk_dynamodb_server::output::DeleteTableOutput` | |
| table.rs | `DescribeLimitsOutput` | WIRE | `aws_sdk_dynamodb_server::output::DescribeLimitsOutput` | |
| table.rs | `DescribeTableInput` | WIRE | `aws_sdk_dynamodb_server::input::DescribeTableInput` | |
| table.rs | `DescribeTableOutput` | WIRE | `aws_sdk_dynamodb_server::output::DescribeTableOutput` | |
| table.rs | `DescribeTimeToLiveInput` | WIRE | `aws_sdk_dynamodb_server::input::DescribeTimeToLiveInput` | |
| table.rs | `DescribeTimeToLiveOutput` | WIRE | `aws_sdk_dynamodb_server::output::DescribeTimeToLiveOutput` | |
| table.rs | `GlobalSecondaryIndexUpdate` | WIRE | `aws_sdk_dynamodb_server::model::GlobalSecondaryIndexUpdate` | Generated uses `CreateGlobalSecondaryIndexAction` etc. as nested actions. |
| table.rs | `GsiDescription` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::GlobalSecondaryIndexDescription` | Re-export as `pub use GlobalSecondaryIndexDescription as GsiDescription;`. |
| table.rs | `GsiInput` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::GlobalSecondaryIndex` | Re-export as `pub use GlobalSecondaryIndex as GsiInput;`. (Generated `GlobalSecondaryIndex` carries the same fields ExtendDB called `GsiInput`.) |
| table.rs | `ListTablesInput` | WIRE | `aws_sdk_dynamodb_server::input::ListTablesInput` | |
| table.rs | `ListTablesOutput` | WIRE | `aws_sdk_dynamodb_server::output::ListTablesOutput` | |
| table.rs | `ListTagsOfResourceInput` | WIRE | `aws_sdk_dynamodb_server::input::ListTagsOfResourceInput` | |
| table.rs | `ListTagsOfResourceOutput` | WIRE | `aws_sdk_dynamodb_server::output::ListTagsOfResourceOutput` | |
| table.rs | `LsiDescription` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::LocalSecondaryIndexDescription` | Re-export under both names. |
| table.rs | `LsiInput` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::LocalSecondaryIndex` | Re-export under both names. |
| table.rs | `Projection` | WIRE | `aws_sdk_dynamodb_server::model::Projection` | |
| table.rs | `ProjectionType` | WIRE | `aws_sdk_dynamodb_server::model::ProjectionType` | `#[non_exhaustive]`. |
| table.rs | `ProvisionedThroughput` | WIRE | `aws_sdk_dynamodb_server::model::ProvisionedThroughput` | |
| table.rs | `ProvisionedThroughputDescription` | WIRE | `aws_sdk_dynamodb_server::model::ProvisionedThroughputDescription` | Field types: `Option<PositiveLongObject>` (newtype around `i64`) for capacity units, `Option<DateTime>` for timestamps. |
| table.rs | `SseDescription` | WIRE | `aws_sdk_dynamodb_server::model::SseDescription` | |
| table.rs | `SseType` | WIRE | `aws_sdk_dynamodb_server::model::SseType` | |
| table.rs | `StreamSpecification` | WIRE | `aws_sdk_dynamodb_server::model::StreamSpecification` | The DynamoDB crate's `StreamSpecification` (used by `CreateTable`, `UpdateTable`); streams crate doesn't define it. |
| table.rs | `StreamViewType` | WIRE | `aws_sdk_dynamodb_server::model::StreamViewType` | Same shape in both dynamodb and dynamodbstreams crates — prefer the dynamodb one for CreateTable/UpdateTable inputs and the streams one for streams output. Re-export the dynamodb one as canonical; consumers in streams paths can use the streams crate's directly. |
| table.rs | `TableDescription` | WIRE | `aws_sdk_dynamodb_server::model::TableDescription` | Generated has many additional optional fields (replicas, archival summary, etc.). Constructors in ExtendDB engine must build via builder. |
| table.rs | `TableStatus` | WIRE | `aws_sdk_dynamodb_server::model::TableStatus` | `#[non_exhaustive]`; includes more variants than ExtendDB's `Creating/Active/Deleting/Updating` (e.g. `InaccessibleEncryptionCredentials`, `Archiving`, `Archived`). |
| table.rs | `Tag` | WIRE | `aws_sdk_dynamodb_server::model::Tag` | |
| table.rs | `TagResourceInput` | WIRE | `aws_sdk_dynamodb_server::input::TagResourceInput` | |
| table.rs | `TimeToLiveDescription` | WIRE | `aws_sdk_dynamodb_server::model::TimeToLiveDescription` | |
| table.rs | `TimeToLiveSpecification` | WIRE | `aws_sdk_dynamodb_server::model::TimeToLiveSpecification` | |
| table.rs | `TimeToLiveSpecificationOutput` | **INTERNAL** | n/a | ExtendDB-specific helper struct; the generated `UpdateTimeToLiveOutput` directly nests `TimeToLiveSpecification`. Provisional classification — may turn out to be DELETE if Task 2.21 rewrites `UpdateTimeToLiveOutput` consumers. |
| table.rs | `TimeToLiveStatus` | WIRE | `aws_sdk_dynamodb_server::model::TimeToLiveStatus` | |
| table.rs | `UntagResourceInput` | WIRE | `aws_sdk_dynamodb_server::input::UntagResourceInput` | |
| table.rs | `UpdateGsiAction` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::UpdateGlobalSecondaryIndexAction` | Re-export under both names. |
| table.rs | `UpdateTableInput` | WIRE | `aws_sdk_dynamodb_server::input::UpdateTableInput` | |
| table.rs | `UpdateTableOutput` | WIRE | `aws_sdk_dynamodb_server::output::UpdateTableOutput` | |
| table.rs | `UpdateTimeToLiveInput` | WIRE | `aws_sdk_dynamodb_server::input::UpdateTimeToLiveInput` | |
| table.rs | `UpdateTimeToLiveOutput` | WIRE | `aws_sdk_dynamodb_server::output::UpdateTimeToLiveOutput` | |
| transaction.rs | `CancellationReason` | WIRE | `aws_sdk_dynamodb_server::model::CancellationReason` | ExtendDB had `none()`/`condition_check_failed_with_item()`/`validation_error()` constructors — move to extension trait `cancel_ext` in Task 2.5. |
| transaction.rs | `ItemResponse` | WIRE | `aws_sdk_dynamodb_server::model::ItemResponse` | |
| transaction.rs | `TransactConditionCheck` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::ConditionCheck` | Re-export as `pub use ConditionCheck as TransactConditionCheck;`. |
| transaction.rs | `TransactDelete` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::Delete` | Re-export as `pub use Delete as TransactDelete;`. |
| transaction.rs | `TransactGet` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::Get` | Re-export as `pub use Get as TransactGet;`. |
| transaction.rs | `TransactGetItem` | WIRE | `aws_sdk_dynamodb_server::model::TransactGetItem` | |
| transaction.rs | `TransactGetItemsInput` | WIRE | `aws_sdk_dynamodb_server::input::TransactGetItemsInput` | |
| transaction.rs | `TransactGetItemsOutput` | WIRE | `aws_sdk_dynamodb_server::output::TransactGetItemsOutput` | |
| transaction.rs | `TransactPut` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::Put` | Re-export as `pub use Put as TransactPut;`. |
| transaction.rs | `TransactUpdate` | WIRE — **renamed** | `aws_sdk_dynamodb_server::model::Update` | Re-export as `pub use Update as TransactUpdate;`. |
| transaction.rs | `TransactWriteItem` | WIRE | `aws_sdk_dynamodb_server::model::TransactWriteItem` | |
| transaction.rs | `TransactWriteItemsInput` | WIRE | `aws_sdk_dynamodb_server::input::TransactWriteItemsInput` | |
| transaction.rs | `TransactWriteItemsOutput` | WIRE | `aws_sdk_dynamodb_server::output::TransactWriteItemsOutput` | |

## File-level deletion verdict

| File | Disposition |
|------|-------------|
| attribute_value.rs | **DELETE** — sole item (`AttributeValue`) is WIRE. Custom serde lives in the generated `protocol_serde/` and is replaced wholesale; ExtendDB-side serialization needs (e.g. snapshot files, hashing) move to `av_ext`. |
| backup.rs | **DELETE** — all items WIRE. |
| batch.rs | **DELETE** — all items WIRE. |
| capacity.rs | **DELETE** — all items WIRE. The `ConsumedCapacity::read()/write()` and `ItemCollectionMetrics::stub()` constructors move to an extension trait module (`av_ext` or a sibling `cap_ext`) in Task 2.5. |
| import_export.rs | **KEEP** — local-fs internal types; schema mismatch with generated S3-shaped imports/exports; ops dropped from supported set per Q4. All items INTERNAL; file stays as-is (no reduction). |
| item.rs | **KEEP — mixed** — `Item` is INTERNAL (type alias), `extract_key`/`item_size_bytes`/`attribute_value_size` are HELPERs. All struct types delete and re-export. Retype the three helpers in Task 2.4. |
| key_schema.rs | **KEEP — mixed** — `TableKeyInfo`, `IndexInfo`, `IndexType` are INTERNAL; `hash_key_elements`/`range_key_elements`/`is_multipart_key_schema` are HELPERs. WIRE items (`KeySchemaElement`, `AttributeDefinition`, `KeyType`, `ScalarAttributeType`) delete and re-export. |
| query.rs | **DELETE** — all items WIRE. |
| stream.rs | **DELETE** — all items WIRE (with renames/re-exports). The naming collision between ExtendDB's `StreamRecord`/`StreamRecordData` and the streams crate's `Record`/`StreamRecord` is resolved by re-exporting `Record as StreamRecord` and changing consumers that referenced `StreamRecordData` to use `aws_sdk_dynamodbstreams_server::model::StreamRecord` directly. See open questions. |
| table.rs | **KEEP — mixed** — `TimeToLiveSpecificationOutput` is provisionally INTERNAL (may flip to DELETE in Task 2.21). All other items WIRE. File is reduced to the one INTERNAL item only. |
| transaction.rs | **DELETE** — all items WIRE (with renames). `CancellationReason` constructors move to an extension trait in Task 2.5. |

## AttributeValue variant deltas

Compared by reading `attribute_value.rs` against
`aws_sdk_dynamodb_server::model::AttributeValue` (line 8361 of generated
`model.rs`).

| Upstream variant | Generated variant | Notes |
|------------------|-------------------|-------|
| `S(String)` | `S(::std::string::String)` | same |
| `N(String)` | `N(::std::string::String)` | same |
| `B(Vec<u8>)` | `B(::aws_smithy_types::Blob)` | wrap with `Blob::new(vec)`; unwrap with `blob.as_ref()` to get `&[u8]`, or `blob.into_inner()` for `Vec<u8>` |
| `Bool(bool)` | `Bool(bool)` | same |
| `Null` (unit) | `Null(bool)` | **shape change**: payload is a `bool` that should be `true` per the wire spec. Constructors: `AttributeValue::Null(true)`. Match arms: `AttributeValue::Null(_)`. |
| `SS(BTreeSet<String>)` | `Ss(::std::vec::Vec<::std::string::String>)` | **rename + collection change** — `Vec` not `Set` on the generated side (duplicates surface as `ValidationException` in the protocol-serde layer). Internal callers that need set semantics convert via `BTreeSet::from_iter`. |
| `NS(BTreeSet<String>)` | `Ns(::std::vec::Vec<::std::string::String>)` | same shape change as `Ss` |
| `BS(BTreeSet<Vec<u8>>)` | `Bs(::std::vec::Vec<::aws_smithy_types::Blob>)` | rename + Vec + Blob wrap |
| `L(Vec<AV>)` | `L(::std::vec::Vec<AttributeValue>)` | same |
| `M(BTreeMap<String, AV>)` | `M(::std::collections::HashMap<AttributeName, AttributeValue>)` | **key type & collection change**: keys are the `AttributeName` newtype (`pub fn as_str(&self) -> &str`, `try_from(String)`), and the map is `HashMap` not `BTreeMap`. Engine code that relies on deterministic key order must `BTreeMap::from_iter` at use sites. |

### Generated-only `AttributeValue` accessors (no upstream equivalent — useful as-is)

`as_s()`, `is_s()`, `as_n()`, `is_n()`, `as_b()`, `is_b()`, `as_ss()`,
`is_ss()`, `as_ns()`, `is_ns()`, `as_bs()`, `is_bs()`, `as_bool()`,
`is_bool()`, `as_null()`, `is_null()`, `as_l()`, `is_l()`, `as_m()`,
`is_m()`. Each returns `Result<&Inner, &Self>`. The upstream code doesn't
use these — ExtendDB consumers can adopt them in Task 2.5 onward instead of
manual `match`.

### Upstream helpers that need a home (extension trait or module-level fn)

Per Task 2.5 (`av_ext`):

- A constructor returning the canonical `Null` (so `AttributeValue::null()`
  is one call instead of `Null(true)`).
- `from_btreemap`/`into_btreemap` adapters for `M`.
- An `Item`→`HashMap<AttributeName, AttributeValue>` converter for boundary
  crossings.
- The custom DynamoDB-JSON serde lives only inside the protocol layer of
  the generated crates. Snapshot/storage paths that previously called
  `serde_json::from_value::<AttributeValue>` will need their own
  AV-to-storage-bytes encoder — copy the body of the deleted
  `attribute_value.rs` Serde impls into a `pg_av_codec` module under
  `crates/storage-postgres/` (or wherever the consumer lives). Track in
  the storage retyping plan below.

## Smithy `@required` deltas vs upstream field optionality

For each engine operation, ExtendDB's hand-written struct fields are
compared against the generated input/output. **Only GetItem is enumerated
fully** as the Task 2.9 canary; the table is extended per-op as later tasks
hit it.

| Operation | Field | Upstream type | Generated type | Conversion needed |
|-----------|-------|---------------|----------------|--------------------|
| GetItem | `table_name` | `String` | `TableArn` (newtype String, `@required`) | use `input.table_name().as_str()` |
| GetItem | `key` | `Item` (= `BTreeMap<String, AttributeValue>`) | `HashMap<AttributeName, AttributeValue>` (`@required`) | iterate via `input.key().iter().map(\|(k,v)\| (k.as_str().to_owned(), v))` — and AV variants must already be normalized to the generated form |
| GetItem | `attributes_to_get` | `Option<Vec<String>>` | `Option<AttributeNameList>` (newtype around `Vec<AttributeName>`) | unwrap newtype `.inner()`, walk strings via `.as_str()` |
| GetItem | `consistent_read` | `Option<bool>` | `Option<bool>` | same — `input.consistent_read()` returns `Option<bool>` |
| GetItem | `projection_expression` | `Option<String>` | `Option<String>` | `input.projection_expression()` returns `Option<&str>` |
| GetItem | `expression_attribute_names` | `Option<HashMap<String, String>>` | `Option<HashMap<String, AttributeName>>` | the **value** is newtype; walk via `.values().map(\|n\| n.as_str())` |
| GetItem | `return_consumed_capacity` | `ReturnConsumedCapacity` (with `default = ReturnConsumedCapacity::None`) | `Option<ReturnConsumedCapacity>` (not `@required`) | unwrap with `.unwrap_or(ReturnConsumedCapacity::None)` or use a small accessor in `cap_ext` |
| GetItem | `key_conditions` (legacy) | n/a — ExtendDB-only on QueryInput | n/a | ExtendDB carries legacy desugaring locally; generated input doesn't model `KeyConditions` separately — verify when Query hits Task 2.13 |

Add rows per-op as later tasks (2.10 PutItem, 2.11 DeleteItem, 2.12
UpdateItem, 2.13 Query, 2.14 Scan, 2.15 Batch, 2.16 Transact, etc.) hit
field-by-field mismatches.

### General pattern (apply per-op)

1. Required strings on the wire become `&Newtype` (not `&str`) on the
   accessor; call `.as_str()` or `.inner()`.
2. Required maps/lists are bare (not `Option<...>`) — but their values
   may be newtypes.
3. Optional fields generally stay `Option<T>`; if the upstream code took
   them as bare values with a default, swap in `.unwrap_or_default()` or
   route through a small accessor.
4. Outputs are typically built via `Builder` (`GetItemOutput::builder()
   .item(...).consumed_capacity(...).build()`), which **may panic** if the
   service shape has `@required` fields. The generated builder is the only
   public constructor (fields are `pub` but `#[non_exhaustive]` may apply).

## Storage trait method retyping plan

ExtendDB's storage traits live in `crates/storage/src/lib.rs`
(`TableEngine`, `DataEngine`, `MetadataEngine`, `StreamEngine`,
`WorkerStore`). Most signatures traffic in INTERNAL types
(`TableKeyInfo`, `IndexInfo`, `Item`, `UpdateAction`, `Expr`) and the
small set of WIRE inputs/outputs (`CreateTableInput`, `TableDescription`,
`UpdateTableInput`, `ListTablesInput`, `ListTablesOutput`,
`TimeToLiveDescription`, `Tag`). After the type swap:

| Trait::method | Old (relevant) param/return | New | Notes |
|---------------|-----------------------------|-----|-------|
| `TableEngine::create_table` | `CreateTableInput`, returns `TableDescription` | `aws_sdk_dynamodb_server::input::CreateTableInput`, returns `aws_sdk_dynamodb_server::model::TableDescription` | Engine impl: rebuild via generated builders (every output field becomes `Option<...>`; populate exhaustively). |
| `TableEngine::delete_table` | `DeleteTableInput`, returns `TableDescription` | generated | same |
| `TableEngine::describe_table` | `DescribeTableInput`, returns `TableDescription` | generated | same |
| `TableEngine::list_tables` | `ListTablesInput`, returns `ListTablesOutput` | generated | same |
| `TableEngine::update_table` | `UpdateTableInput`, returns `TableDescription` | generated | same |
| `TableEngine::table_key_info` | returns `TableKeyInfo` (INTERNAL) | unchanged shape; field types inside `TableKeyInfo` change | `key_schema`, `attribute_definitions`, `stream_specification` all retype to generated |
| `TableEngine::index_info` | returns `IndexInfo` (INTERNAL) | unchanged shape; nested types retype | `key_schema` retypes |
| `TableEngine::index_info_by_table_id` | same | same | |
| `DataEngine::put_item` | `Item`, `Option<&Expr>`, `&ExpressionMaps`, `Option<&StreamCapture>` → `Option<Item>` | same signature; `Item` alias points at generated `AttributeValue` | Body changes: AV variant arms rename, `Blob` wrapping for `B`/`Bs`, `Null(_)` matching. |
| `DataEngine::get_item` | `&TableKeyInfo`, `&Item` → `Option<Item>` | same | body adapts |
| `DataEngine::delete_item` | same shape | same | |
| `DataEngine::update_item` | same shape | same | |
| `DataEngine::query` / `scan` | same shape | same | |
| `DataEngine::transact_get_items` | `&[TransactGetOp<'_>]` → `Vec<Option<Item>>` | same | `TransactGetOp` is local; verify it doesn't quote WIRE types |
| `DataEngine::transact_write_items` | `&[TransactWriteOp<'_>]`, token, → `Result<()>` | same | same |
| `MetadataEngine::describe_ttl` | returns `TimeToLiveDescription` | generated | builder for the response |
| `MetadataEngine::tag_resource` / `list_tags` | `&[Tag]` / `Vec<Tag>` | generated `Tag` | direct swap |
| `StreamEngine::*` | uses ExtendDB's `StreamRecord`, `Shard`, `StreamDescription`, etc. | generated streams equivalents (`Record`, `Shard`, `StreamDescription`) | rename via re-export shim; body changes for `Option<...>` field access |

**Key insight**: because most consumer-facing types in the storage traits
are INTERNAL (`Item`, `TableKeyInfo`, `IndexInfo`, `UpdateAction`, `Expr`,
`ExpressionMaps`, `StreamCapture`) or the small set of WIRE shapes the
trait methods directly take/return, *trait signatures change minimally*.
What changes is:

1. The aliased `AttributeValue` inside `Item` is now the generated one →
   all impl bodies adjust variant arms.
2. The seven WIRE types in trait signatures (`CreateTableInput`,
   `DeleteTableInput`, `DescribeTableInput`, `ListTablesInput`,
   `ListTablesOutput`, `UpdateTableInput`, `TableDescription`,
   `TimeToLiveDescription`, `Tag`) are imported from the re-export shim,
   so the trait file's `use` statements change but the function
   signatures' visible identifiers don't.

This makes the storage crate port mostly a *body* rewrite (variant arms,
`Option<...>` unwraps) rather than a signature rewrite. **Storage trait
file order**: read `lib.rs` (traits) → `transact.rs` (transact op
representations) → `management_store/*.rs` → `crates/storage-postgres/src/*`
in Task 2.18.

## Resolved questions (recorded for context)

All four originally-open questions resolved 2026-05-21 (same day as Task 2.1
authoring). Decisions recorded here verbatim; subsequent Phase 2 tasks
execute against them.

1. **`Item` collection: `BTreeMap` vs `HashMap`?** **RESOLVED:** keep
   ExtendDB's `Item = BTreeMap<String, AttributeValue>`. Convert at WIRE
   boundaries when crossing into / out of `AttributeValue::M` (which is
   `HashMap<String, AttributeValue>` once the `AttributeName` newtype is
   factored out — note: per cross-check with the generated `model.rs`,
   `M` is `HashMap<AttributeName, AttributeValue>`, but `AttributeName`
   derefs / converts to/from `String` so `.into_iter().map(|(k,v)|
   (k.into(), v)).collect()` is the canonical bridge). Conversions are
   trivial collect calls; no perf concern at the volumes involved.
2. **Streams naming collision: `StreamRecord` vs `Record`/`StreamRecord`.**
   **RESOLVED:** re-export `aws_sdk_dynamodbstreams_server::model::Record
   as StreamRecord` for the full-record type. For ExtendDB's
   `StreamRecordData`: rewrite call sites in `crates/engine/src/streams.rs`
   (and any other consumer) to use
   `aws_sdk_dynamodbstreams_server::model::StreamRecord` directly (the
   inner data envelope). Do **not** try to re-export it under a colliding
   name in the same scope.
3. **`UserIdentity` divergence: required vs optional fields.** **RESOLVED:**
   re-export `aws_sdk_dynamodbstreams_server::model::Identity as
   UserIdentity`. Engine code that constructs values (TTL-originated
   deletions, etc.) wraps the strings in `Some(...)`. Wire shape is
   identical; no semantic loss.
4. **`ImportTableInput`/`ExportTableToPointInTimeInput` divergence.**
   **RESOLVED:** drop the six import/export ops (`ImportTable`,
   `ExportTableToPointInTime`, `DescribeImport`, `DescribeExport`,
   `ListImports`, `ListExports`) from the set of operations our
   service-impl overrides. They remain as **panicking trait defaults** in
   the generated dispatch. The S3-shaped Smithy models can't be reconciled
   with ExtendDB's local-fs path without silently mistranslating
   `S3Prefix → local path`, which would mislead AWS SDK clients.

   Concrete consequences (encoded in the doc below):

   - `crates/engine/src/import_export.rs` and
     `crates/engine/src/import_export_io.rs` **stay** in the codebase.
     ExtendDB's CLI and management HTTP API still call them for local-fs
     import/export. They are simply **not reachable via the generated
     DynamoDB wire endpoint**.
   - **Task 2.27** (port `crates/engine/src/import_export.rs`) becomes a
     **deletion from the supported-ops list** — skip entirely. The file's
     handlers don't need retyping because they aren't part of the
     generated trait surface; they take ExtendDB-internal types and
     continue to do so.
   - **Task 2.31** (write `service.rs`): do **not** add trait method
     overrides for `import_table`, `export_table_to_point_in_time`,
     `describe_import`, `describe_export`, `list_imports`, `list_exports`.
     They stay as `panic!("operation not implemented")` from the generated
     trait default.
   - **Classification table** (above): every item in
     `crates/core/src/types/import_export.rs` reclassified from WIRE to
     INTERNAL. File stays as-is (no item removal).
   - **File-disposition table** (above): `import_export.rs` flips from
     SPLIT/KEEP-reduced to plain **KEEP** with reason "local-fs internal
     types — schema mismatch with generated S3-shaped imports/exports;
     ops dropped from supported set per Q4".

### Standing notes (not blockers, recorded for later tasks)

- **`StreamSpecification` lives in dynamodb (not streams) crate.** It is
  used both by control-plane CreateTable/UpdateTable inputs and by
  ExtendDB's `TableKeyInfo` cache. Re-export from dynamodb. Streams crate
  does not redefine it.
- **Open enum variants and `#[non_exhaustive]`.** Every generated enum is
  `#[non_exhaustive]` and includes an `Unknown(UnknownVariantValue)`
  catch-all. Every `match` in ExtendDB consumers must add a wildcard arm.
  Anticipate compile errors in Tasks 2.9 onward and add wildcards that
  return `ValidationException` or treat as the default variant.

## Operations not supported by the generated dispatch

Per Q4 resolution, the following six DynamoDB operations are **dropped
from the set of operations our service-impl overrides**. They remain as
the generated trait's default `panic!("operation not implemented: <Svc>.<Op>")`
and are unreachable from the AWS-SDK-shaped wire endpoint. ExtendDB's
local-filesystem import/export functionality stays available via the CLI
and management HTTP API, which call `crates/engine/src/import_export.rs`
directly with ExtendDB-internal types.

| Operation | Reason |
|-----------|--------|
| `ImportTable` | Schema mismatch — Smithy model requires `S3BucketSource`; upstream is local-fs (`FileSource { path }`). |
| `ExportTableToPointInTime` | Schema mismatch — Smithy model requires `S3Bucket`; upstream is local-fs (`FilePath`). |
| `DescribeImport` | Returns `ImportTableDescription` which embeds `S3BucketSource`; upstream description embeds `FileSource`. |
| `DescribeExport` | Returns `ExportDescription` populated with S3 fields; upstream populates local-fs fields. |
| `ListImports` | Lists `ImportSummary` values whose S3 fields don't map to upstream's local-fs state. |
| `ListExports` | Lists `ExportSummary` values; same S3-vs-local-fs mismatch as `ListImports`. |

## Inventory totals (for the report)

- **Files in `crates/core/src/types/`:** 12 (`mod.rs` + 11 data files).
- **`pub` items enumerated:** ~117 (across all rows above; `mod.rs`
  itself has no `pub` items beyond the `pub use` re-exports).
- **WIRE:** 90 items (was 101 pre-Q4-resolution; 11 import/export shapes
  reclassified to INTERNAL when the ops were dropped from the supported
  set). Many WIRE re-exports require name/shape `pub use ... as ...;`
  aliases in the shim.
- **INTERNAL:** 21 items (was 10 pre-Q4): `Item`, `TableKeyInfo`,
  `IndexInfo`, `IndexType`, `TimeToLiveSpecificationOutput` (provisional),
  plus all 14 items in `crates/core/src/types/import_export.rs`
  (`AttributeDefinition`-free; `FileSource`, `ImportTableInput`,
  `ImportTableOutput`, `ImportTableDescription`, `ImportStatus`,
  `InputFormat`, `InputFormatOptions`, `CsvOptions`,
  `TableCreationParameters`, `ExportTableToPointInTimeInput`,
  `ExportTableToPointInTimeOutput`, `ExportDescription`, `ExportFormat`,
  `ExportStatus`) — 5 + 14 - already-INTERNAL-3 = 21 total.
- **HELPER:** 6 functions (`extract_key`, `item_size_bytes`,
  `attribute_value_size`, `hash_key_elements`, `range_key_elements`,
  `is_multipart_key_schema`).
- **Files marked DELETE in full:** 7 (`attribute_value.rs`, `backup.rs`,
  `batch.rs`, `capacity.rs`, `query.rs`, `stream.rs`, `transaction.rs`).
- **Files marked KEEP:** 4 (`item.rs` mixed, `key_schema.rs` mixed,
  `table.rs` mixed, `import_export.rs` fully INTERNAL per Q4 — no
  reduction, kept as-is).
