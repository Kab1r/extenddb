// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Types for `ImportTable` and `ExportTableToPointInTime` operations.
//!
//! extenddb uses `FileSource` (local filesystem) instead of `S3BucketSource`.
//! Import reads from a local path; export writes to a local path.

use serde::{Deserialize, Serialize};

use aws_sdk_dynamodb_server::model::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex as GsiInput, KeySchemaElement,
    ProvisionedThroughput,
};

// ---------------------------------------------------------------------------
// Private mirror types used for manual Deserialize impls below.
//
// The generated `AttributeDefinition`, `KeySchemaElement`, `BillingMode`,
// `ProvisionedThroughput`, and `GlobalSecondaryIndex` don't derive serde.
// We parse the JSON into these local mirrors (which do), then convert into
// the generated types so that the rest of the codebase (and the engine) can
// work with the canonical wire types.
// ---------------------------------------------------------------------------

mod raw {
    use serde::Deserialize;

    #[derive(Deserialize)]
    pub struct AttributeDefinition {
        #[serde(rename = "AttributeName")]
        pub attribute_name: String,
        #[serde(rename = "AttributeType")]
        pub attribute_type: String,
    }

    #[derive(Deserialize)]
    pub struct KeySchemaElement {
        #[serde(rename = "AttributeName")]
        pub attribute_name: String,
        #[serde(rename = "KeyType")]
        pub key_type: String,
    }

    #[derive(Deserialize)]
    pub struct ProvisionedThroughput {
        #[serde(rename = "ReadCapacityUnits")]
        pub read_capacity_units: i64,
        #[serde(rename = "WriteCapacityUnits")]
        pub write_capacity_units: i64,
    }

    #[derive(Deserialize)]
    pub struct Projection {
        #[serde(rename = "ProjectionType")]
        pub projection_type: Option<String>,
        #[serde(rename = "NonKeyAttributes")]
        pub non_key_attributes: Option<Vec<String>>,
    }

    // Note: `on_demand_throughput` and `warm_throughput` are intentionally NOT
    // round-tripped through this local-fs import path. They're meaningful only
    // for S3-shaped imports (which we don't support per Task 2.1 Q4). Any such
    // fields appearing in input JSON are silently dropped on deserialize; the
    // matching `convert_gsi` constructor pins them to `None`, and the
    // `Serialize` impl for `TableCreationParameters` omits them on output.
    #[derive(Deserialize)]
    pub struct GlobalSecondaryIndex {
        #[serde(rename = "IndexName")]
        pub index_name: String,
        #[serde(rename = "KeySchema")]
        pub key_schema: Vec<KeySchemaElement>,
        #[serde(rename = "Projection")]
        pub projection: Projection,
        #[serde(rename = "ProvisionedThroughput")]
        pub provisioned_throughput: Option<ProvisionedThroughput>,
    }

    #[derive(Deserialize)]
    pub struct TableCreationParameters {
        #[serde(rename = "TableName")]
        pub table_name: String,
        #[serde(rename = "AttributeDefinitions")]
        pub attribute_definitions: Vec<AttributeDefinition>,
        #[serde(rename = "KeySchema")]
        pub key_schema: Vec<KeySchemaElement>,
        #[serde(rename = "BillingMode")]
        pub billing_mode: Option<String>,
        #[serde(rename = "ProvisionedThroughput")]
        pub provisioned_throughput: Option<ProvisionedThroughput>,
        #[serde(rename = "GlobalSecondaryIndexes")]
        pub global_secondary_indexes: Option<Vec<GlobalSecondaryIndex>>,
    }
}

fn convert_attribute_definition(raw: raw::AttributeDefinition) -> Result<AttributeDefinition, String> {
    use aws_sdk_dynamodb_server::model::{KeySchemaAttributeName, ScalarAttributeType};
    let attribute_name = KeySchemaAttributeName::try_from(raw.attribute_name.clone())
        .map_err(|e| format!("invalid AttributeName '{}': {e}", raw.attribute_name))?;
    let attribute_type = ScalarAttributeType::try_from(raw.attribute_type.as_str())
        .map_err(|_| format!("invalid AttributeType '{}'", raw.attribute_type))?;
    Ok(AttributeDefinition { attribute_name, attribute_type })
}

fn convert_key_schema_element(raw: raw::KeySchemaElement) -> Result<KeySchemaElement, String> {
    use aws_sdk_dynamodb_server::model::{KeySchemaAttributeName, KeyType};
    let attribute_name = KeySchemaAttributeName::try_from(raw.attribute_name.clone())
        .map_err(|e| format!("invalid AttributeName '{}': {e}", raw.attribute_name))?;
    let key_type = KeyType::try_from(raw.key_type.as_str())
        .map_err(|_| format!("invalid KeyType '{}'", raw.key_type))?;
    Ok(KeySchemaElement { attribute_name, key_type })
}

fn convert_provisioned_throughput(raw: raw::ProvisionedThroughput) -> Result<ProvisionedThroughput, String> {
    use aws_sdk_dynamodb_server::model::PositiveLongObject;
    let read_capacity_units = PositiveLongObject::try_from(raw.read_capacity_units)
        .map_err(|e| format!("invalid ReadCapacityUnits {}: {e}", raw.read_capacity_units))?;
    let write_capacity_units = PositiveLongObject::try_from(raw.write_capacity_units)
        .map_err(|e| format!("invalid WriteCapacityUnits {}: {e}", raw.write_capacity_units))?;
    Ok(ProvisionedThroughput { read_capacity_units, write_capacity_units })
}

// Note: `on_demand_throughput` and `warm_throughput` are intentionally NOT
// round-tripped through this local-fs import path. They're meaningful only
// for S3-shaped imports (which we don't support per Task 2.1 Q4). The
// constructed `GsiInput` pins both fields to `None`; the `Serialize` impl on
// `TableCreationParameters` likewise omits them. A GSI constructed with these
// fields by some other path will lose them when serialized through this file;
// a JSON input carrying these fields will have them silently dropped on
// deserialize (see `raw::GlobalSecondaryIndex` above).
fn convert_gsi(raw: raw::GlobalSecondaryIndex) -> Result<GsiInput, String> {
    use aws_sdk_dynamodb_server::model::{
        IndexName, KeySchema, NonKeyAttributeName, NonKeyAttributeNameList, Projection,
        ProjectionType,
    };
    let index_name = IndexName::try_from(raw.index_name.clone())
        .map_err(|e| format!("invalid IndexName '{}': {e}", raw.index_name))?;
    let key_schema_elems: Result<Vec<KeySchemaElement>, String> = raw
        .key_schema
        .into_iter()
        .map(convert_key_schema_element)
        .collect();
    let key_schema = KeySchema::try_from(key_schema_elems?)
        .map_err(|e| format!("invalid KeySchema: {e}"))?;
    let projection_type = raw
        .projection
        .projection_type
        .map(|s| {
            ProjectionType::try_from(s.as_str())
                .map_err(|_| format!("invalid ProjectionType '{s}'"))
        })
        .transpose()?;
    let non_key_attributes = raw
        .projection
        .non_key_attributes
        .map(|names| {
            let converted: Result<Vec<NonKeyAttributeName>, String> = names
                .into_iter()
                .map(|n| {
                    NonKeyAttributeName::try_from(n.clone())
                        .map_err(|e| format!("invalid NonKeyAttribute '{n}': {e}"))
                })
                .collect();
            converted.and_then(|v| {
                NonKeyAttributeNameList::try_from(v)
                    .map_err(|e| format!("invalid NonKeyAttributeNameList: {e}"))
            })
        })
        .transpose()?;
    let projection = Projection {
        projection_type,
        non_key_attributes,
    };
    let provisioned_throughput = raw
        .provisioned_throughput
        .map(convert_provisioned_throughput)
        .transpose()?;
    Ok(GsiInput {
        index_name,
        key_schema,
        projection,
        provisioned_throughput,
        on_demand_throughput: None,
        warm_throughput: None,
    })
}

/// Input format for import operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputFormat {
    /// DynamoDB JSON format (`{"Item": {"pk": {"S": "val"}, ...}}`).
    #[serde(rename = "DYNAMODB_JSON")]
    DynamoDbJson,
    /// Amazon Ion text format.
    #[serde(rename = "ION")]
    Ion,
    /// Comma-separated values.
    #[serde(rename = "CSV")]
    Csv,
}

/// Export format (CSV is not supported for export).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExportFormat {
    /// DynamoDB JSON format.
    #[serde(rename = "DYNAMODB_JSON")]
    DynamoDbJson,
    /// Amazon Ion text format.
    #[serde(rename = "ION")]
    Ion,
}

/// CSV-specific import options.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CsvOptions {
    /// Column delimiter (default: comma).
    #[serde(rename = "Delimiter", default = "default_csv_delimiter")]
    pub delimiter: String,
    /// Column header names. If absent, the first row is used as headers.
    #[serde(rename = "HeaderList", skip_serializing_if = "Option::is_none")]
    pub header_list: Option<Vec<String>>,
}

fn default_csv_delimiter() -> String {
    ",".to_owned()
}

/// Format-specific import options.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InputFormatOptions {
    /// CSV options (only relevant when `InputFormat` is `CSV`).
    #[serde(rename = "Csv", skip_serializing_if = "Option::is_none")]
    pub csv: Option<CsvOptions>,
}

/// extenddb-specific file source (replaces `S3BucketSource`).
///
/// Points to a local filesystem path containing the data to import.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FileSource {
    /// Local filesystem path to the import data file or directory.
    #[serde(rename = "Path")]
    pub path: String,
}

/// Table creation parameters for import.
///
/// Both `Serialize` and `Deserialize` are implemented manually via the
/// `raw::*` mirror types in this module, because the embedded generated
/// types (`AttributeDefinition`, `KeySchemaElement`, `BillingMode`,
/// `ProvisionedThroughput`, `GlobalSecondaryIndex`) don't derive serde.
#[derive(Debug, Clone)]
pub struct TableCreationParameters {
    /// Table name.
    pub table_name: String,
    /// Attribute definitions.
    pub attribute_definitions: Vec<AttributeDefinition>,
    /// Key schema.
    pub key_schema: Vec<KeySchemaElement>,
    /// Billing mode.
    pub billing_mode: Option<BillingMode>,
    /// Provisioned throughput.
    pub provisioned_throughput: Option<ProvisionedThroughput>,
    /// Global secondary indexes.
    pub global_secondary_indexes: Option<Vec<GsiInput>>,
}

impl Serialize for TableCreationParameters {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        // Count how many fields we'll emit (always: TableName, AttributeDefinitions, KeySchema;
        // conditionally: BillingMode, ProvisionedThroughput, GlobalSecondaryIndexes).
        let field_count = 3
            + usize::from(self.billing_mode.is_some())
            + usize::from(self.provisioned_throughput.is_some())
            + usize::from(self.global_secondary_indexes.is_some());

        let mut map = serializer.serialize_map(Some(field_count))?;

        map.serialize_entry("TableName", &self.table_name)?;

        // AttributeDefinitions — each AttributeDefinition { attribute_name: KeySchemaAttributeName, attribute_type: ScalarAttributeType }
        let attr_defs: Vec<serde_json::Value> = self
            .attribute_definitions
            .iter()
            .map(|ad| {
                serde_json::json!({
                    "AttributeName": ad.attribute_name.as_str(),
                    "AttributeType": ad.attribute_type.as_str(),
                })
            })
            .collect();
        map.serialize_entry("AttributeDefinitions", &attr_defs)?;

        // KeySchema — each KeySchemaElement { attribute_name: KeySchemaAttributeName, key_type: KeyType }
        let key_schema: Vec<serde_json::Value> = self
            .key_schema
            .iter()
            .map(|ks| {
                serde_json::json!({
                    "AttributeName": ks.attribute_name.as_str(),
                    "KeyType": ks.key_type.as_str(),
                })
            })
            .collect();
        map.serialize_entry("KeySchema", &key_schema)?;

        if let Some(ref bm) = self.billing_mode {
            map.serialize_entry("BillingMode", bm.as_str())?;
        }

        if let Some(ref pt) = self.provisioned_throughput {
            let pt_val = serde_json::json!({
                "ReadCapacityUnits": pt.read_capacity_units.inner(),
                "WriteCapacityUnits": pt.write_capacity_units.inner(),
            });
            map.serialize_entry("ProvisionedThroughput", &pt_val)?;
        }

        if let Some(ref gsis) = self.global_secondary_indexes {
            // Note: `on_demand_throughput` and `warm_throughput` are intentionally
            // NOT round-tripped through this local-fs import path. They're
            // meaningful only for S3-shaped imports (which we don't support
            // per Task 2.1 Q4). A GSI constructed with these fields will lose
            // them on serialize; a JSON input carrying these fields will have
            // them silently dropped on deserialize (see `raw::GlobalSecondaryIndex`
            // and `convert_gsi`).
            let gsis_val: Vec<serde_json::Value> = gsis
                .iter()
                .map(|gsi| -> Result<serde_json::Value, S::Error> {
                    let ks: Vec<serde_json::Value> = gsi
                        .key_schema
                        .inner()
                        .iter()
                        .map(|ks| {
                            serde_json::json!({
                                "AttributeName": ks.attribute_name.as_str(),
                                "KeyType": ks.key_type.as_str(),
                            })
                        })
                        .collect();
                    let mut proj = serde_json::json!({});
                    if let Some(ref pt) = gsi.projection.projection_type {
                        proj["ProjectionType"] = serde_json::Value::String(pt.as_str().to_owned());
                    }
                    if let Some(ref nka) = gsi.projection.non_key_attributes {
                        let names: Vec<&str> = nka.inner().iter().map(|n| n.as_str()).collect();
                        proj["NonKeyAttributes"] =
                            serde_json::to_value(names).map_err(serde::ser::Error::custom)?;
                    }
                    let mut gsi_val = serde_json::json!({
                        "IndexName": gsi.index_name.as_str(),
                        "KeySchema": ks,
                        "Projection": proj,
                    });
                    if let Some(ref pt) = gsi.provisioned_throughput {
                        gsi_val["ProvisionedThroughput"] = serde_json::json!({
                            "ReadCapacityUnits": pt.read_capacity_units.inner(),
                            "WriteCapacityUnits": pt.write_capacity_units.inner(),
                        });
                    }
                    Ok(gsi_val)
                })
                .collect::<Result<_, _>>()?;
            map.serialize_entry("GlobalSecondaryIndexes", &gsis_val)?;
        }

        map.end()
    }
}

impl<'de> Deserialize<'de> for TableCreationParameters {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = raw::TableCreationParameters::deserialize(deserializer)?;

        let attribute_definitions: Vec<AttributeDefinition> = raw
            .attribute_definitions
            .into_iter()
            .map(convert_attribute_definition)
            .collect::<Result<_, _>>()
            .map_err(serde::de::Error::custom)?;

        let key_schema: Vec<KeySchemaElement> = raw
            .key_schema
            .into_iter()
            .map(convert_key_schema_element)
            .collect::<Result<_, _>>()
            .map_err(serde::de::Error::custom)?;

        let billing_mode = raw
            .billing_mode
            .map(|s| {
                BillingMode::try_from(s.as_str())
                    .map_err(|_| format!("invalid BillingMode '{s}'"))
            })
            .transpose()
            .map_err(serde::de::Error::custom)?;

        let provisioned_throughput = raw
            .provisioned_throughput
            .map(convert_provisioned_throughput)
            .transpose()
            .map_err(serde::de::Error::custom)?;

        let global_secondary_indexes = raw
            .global_secondary_indexes
            .map(|gsis| gsis.into_iter().map(convert_gsi).collect::<Result<Vec<_>, _>>())
            .transpose()
            .map_err(serde::de::Error::custom)?;

        Ok(TableCreationParameters {
            table_name: raw.table_name,
            attribute_definitions,
            key_schema,
            billing_mode,
            provisioned_throughput,
            global_secondary_indexes,
        })
    }
}

/// Input for `ImportTable`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportTableInput {
    /// extenddb-specific: local filesystem source (replaces `S3BucketSource`).
    #[serde(rename = "FileSource")]
    pub file_source: FileSource,
    /// Format of the source data.
    #[serde(rename = "InputFormat")]
    pub input_format: InputFormat,
    /// Format-specific options.
    #[serde(rename = "InputFormatOptions", skip_serializing_if = "Option::is_none")]
    pub input_format_options: Option<InputFormatOptions>,
    /// Table creation parameters.
    #[serde(rename = "TableCreationParameters")]
    pub table_creation_parameters: TableCreationParameters,
}

/// Import status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImportStatus {
    /// Import is in progress.
    #[serde(rename = "IN_PROGRESS")]
    InProgress,
    /// Import completed successfully.
    #[serde(rename = "COMPLETED")]
    Completed,
    /// Import failed.
    #[serde(rename = "FAILED")]
    Failed,
}

/// Description of an import operation.
#[derive(Debug, Clone, Serialize)]
pub struct ImportTableDescription {
    /// ARN of the import.
    #[serde(rename = "ImportArn")]
    pub import_arn: String,
    /// Current status.
    #[serde(rename = "ImportStatus")]
    pub import_status: ImportStatus,
    /// ARN of the target table.
    #[serde(rename = "TableArn")]
    pub table_arn: String,
    /// Table ID.
    #[serde(rename = "TableId", skip_serializing_if = "Option::is_none")]
    pub table_id: Option<String>,
    /// Source file path.
    #[serde(rename = "FileSource")]
    pub file_source: FileSource,
    /// Input format.
    #[serde(rename = "InputFormat")]
    pub input_format: InputFormat,
    /// Table creation parameters.
    #[serde(rename = "TableCreationParameters")]
    pub table_creation_parameters: TableCreationParameters,
    /// Number of errors.
    #[serde(rename = "ErrorCount")]
    pub error_count: i64,
    /// Number of items processed.
    #[serde(rename = "ProcessedItemCount")]
    pub processed_item_count: i64,
    /// Number of items imported.
    #[serde(rename = "ImportedItemCount")]
    pub imported_item_count: i64,
    /// Start time (epoch seconds).
    #[serde(rename = "StartTime", skip_serializing_if = "Option::is_none")]
    pub start_time: Option<f64>,
    /// End time (epoch seconds).
    #[serde(rename = "EndTime", skip_serializing_if = "Option::is_none")]
    pub end_time: Option<f64>,
    /// Failure code (if failed).
    #[serde(rename = "FailureCode", skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    /// Failure message (if failed).
    #[serde(rename = "FailureMessage", skip_serializing_if = "Option::is_none")]
    pub failure_message: Option<String>,
}

/// Output for `ImportTable`.
#[derive(Debug, Clone, Serialize)]
pub struct ImportTableOutput {
    /// Description of the import.
    #[serde(rename = "ImportTableDescription")]
    pub import_table_description: ImportTableDescription,
}

/// Input for `ExportTableToPointInTime`.
///
/// Accepts both the extenddb-specific `FilePath` field and the standard `DynamoDB`
/// fields (`S3Bucket`, `S3Prefix`, `ClientToken`, etc.). When `S3Prefix` is
/// provided, it is used as the local filesystem path. `S3Bucket`,
/// `S3BucketOwner`, `ExportTime`, and `ClientToken` are accepted but ignored.
#[derive(Debug, Clone, Deserialize)]
pub struct ExportTableToPointInTimeInput {
    /// ARN of the table to export.
    #[serde(rename = "TableArn")]
    pub table_arn: String,
    /// extenddb-specific: local filesystem path to write export data.
    #[serde(rename = "FilePath")]
    file_path: Option<String>,
    /// Standard `DynamoDB` field — used as file path when `FilePath` is absent.
    #[serde(rename = "S3Prefix")]
    s3_prefix: Option<String>,
    /// Standard `DynamoDB` field — accepted but ignored.
    #[serde(rename = "S3Bucket")]
    _s3_bucket: Option<String>,
    /// Standard `DynamoDB` field — accepted but ignored.
    #[serde(rename = "S3BucketOwner")]
    _s3_bucket_owner: Option<String>,
    /// Standard `DynamoDB` field — accepted but ignored.
    #[serde(rename = "ExportTime")]
    _export_time: Option<f64>,
    /// Standard `DynamoDB` field — accepted but ignored.
    #[serde(rename = "ClientToken")]
    _client_token: Option<String>,
    /// Standard `DynamoDB` field — accepted but ignored.
    #[serde(rename = "ExportType")]
    _export_type: Option<String>,
    /// Standard `DynamoDB` field — accepted but ignored.
    #[serde(rename = "IncrementalExportSpecification")]
    _incremental_export_spec: Option<serde_json::Value>,
    /// Export format (default: DYNAMODB_JSON).
    #[serde(rename = "ExportFormat")]
    pub export_format: Option<ExportFormat>,
}

impl ExportTableToPointInTimeInput {
    /// Resolve the output file path from either `FilePath` or `S3Prefix`.
    ///
    /// # Errors
    ///
    /// Returns an error message if neither field is provided.
    pub fn resolve_file_path(&self) -> Result<&str, &'static str> {
        if let Some(ref p) = self.file_path {
            return Ok(p.as_str());
        }
        if let Some(ref p) = self.s3_prefix {
            return Ok(p.as_str());
        }
        Err("Either FilePath or S3Prefix must be provided")
    }
}

/// Export status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExportStatus {
    /// Export completed successfully.
    #[serde(rename = "COMPLETED")]
    Completed,
    /// Export failed.
    #[serde(rename = "FAILED")]
    Failed,
}

/// Description of an export operation.
#[derive(Debug, Clone, Serialize)]
pub struct ExportDescription {
    /// ARN of the export.
    #[serde(rename = "ExportArn")]
    pub export_arn: String,
    /// Current status.
    #[serde(rename = "ExportStatus")]
    pub export_status: ExportStatus,
    /// ARN of the source table.
    #[serde(rename = "TableArn")]
    pub table_arn: String,
    /// Table ID.
    #[serde(rename = "TableId", skip_serializing_if = "Option::is_none")]
    pub table_id: Option<String>,
    /// Export format.
    #[serde(rename = "ExportFormat")]
    pub export_format: ExportFormat,
    /// Number of items exported.
    #[serde(rename = "ItemCount")]
    pub item_count: i64,
    /// Size in bytes.
    #[serde(rename = "BilledSizeBytes")]
    pub billed_size_bytes: i64,
    /// Start time (epoch seconds).
    #[serde(rename = "StartTime", skip_serializing_if = "Option::is_none")]
    pub start_time: Option<f64>,
    /// End time (epoch seconds).
    #[serde(rename = "EndTime", skip_serializing_if = "Option::is_none")]
    pub end_time: Option<f64>,
    /// Failure code (if failed).
    #[serde(rename = "FailureCode", skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    /// Failure message (if failed).
    #[serde(rename = "FailureMessage", skip_serializing_if = "Option::is_none")]
    pub failure_message: Option<String>,
}

/// Output for `ExportTableToPointInTime`.
#[derive(Debug, Clone, Serialize)]
pub struct ExportTableToPointInTimeOutput {
    /// Description of the export.
    #[serde(rename = "ExportDescription")]
    pub export_description: ExportDescription,
}
