// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Serde-json helpers for generated DynamoDB catalog types that do not derive
//! Serialize/Deserialize (KeySchemaElement, AttributeDefinition, Projection,
//! ProvisionedThroughput, StreamSpecification, etc.).
//!
//! Used at the Postgres catalog-column boundary where types are stored as JSONB
//! and must be serialized/deserialized without the generated crate having serde impls.

use aws_sdk_dynamodb_server::model::{
    AttributeDefinition, KeySchema, KeySchemaElement, KeyType, NonKeyAttributeNameList,
    Projection, ProjectionType, ProvisionedThroughput, ProvisionedThroughputDescription,
    ScalarAttributeType, StreamSpecification, StreamViewType,
};
use serde_json::{Map, Value, json};

/// Error type for catalog serialization/deserialization.
#[derive(Debug, thiserror::Error)]
pub enum CatalogSerdeError {
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    #[error("invalid value for field {field}: {msg}")]
    InvalidValue { field: &'static str, msg: String },
    #[error("unknown enum variant for {ty}: {value}")]
    UnknownVariant { ty: &'static str, value: String },
    #[error("constraint violation: {0}")]
    Constraint(String),
}

// ---------------------------------------------------------------------------
// KeyType
// ---------------------------------------------------------------------------

pub fn key_type_to_json(kt: &KeyType) -> Value {
    Value::String(kt.as_str().to_owned())
}

pub fn key_type_from_json(v: &Value) -> Result<KeyType, CatalogSerdeError> {
    let s = v.as_str().ok_or(CatalogSerdeError::MissingField("KeyType"))?;
    match s {
        "HASH" => Ok(KeyType::Hash),
        "RANGE" => Ok(KeyType::Range),
        other => Err(CatalogSerdeError::UnknownVariant { ty: "KeyType", value: other.to_owned() }),
    }
}

// ---------------------------------------------------------------------------
// ScalarAttributeType
// ---------------------------------------------------------------------------

pub fn scalar_attribute_type_to_json(sat: &ScalarAttributeType) -> Value {
    Value::String(sat.as_str().to_owned())
}

pub fn scalar_attribute_type_from_json(v: &Value) -> Result<ScalarAttributeType, CatalogSerdeError> {
    let s = v.as_str().ok_or(CatalogSerdeError::MissingField("ScalarAttributeType"))?;
    match s {
        "S" => Ok(ScalarAttributeType::S),
        "N" => Ok(ScalarAttributeType::N),
        "B" => Ok(ScalarAttributeType::B),
        other => Err(CatalogSerdeError::UnknownVariant { ty: "ScalarAttributeType", value: other.to_owned() }),
    }
}

// ---------------------------------------------------------------------------
// KeySchemaElement
// ---------------------------------------------------------------------------

pub fn key_schema_element_to_json(ks: &KeySchemaElement) -> Value {
    json!({
        "AttributeName": ks.attribute_name.as_str(),
        "KeyType": key_type_to_json(&ks.key_type),
    })
}

pub fn key_schema_element_from_json(v: &Value) -> Result<KeySchemaElement, CatalogSerdeError> {
    let obj = v.as_object().ok_or(CatalogSerdeError::MissingField("KeySchemaElement"))?;
    let attr_name_str = obj.get("AttributeName")
        .and_then(|v| v.as_str())
        .ok_or(CatalogSerdeError::MissingField("AttributeName"))?
        .to_owned();
    let attribute_name = aws_sdk_dynamodb_server::model::KeySchemaAttributeName::try_from(attr_name_str)
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
    let key_type = key_type_from_json(
        obj.get("KeyType").ok_or(CatalogSerdeError::MissingField("KeyType"))?
    )?;
    Ok(KeySchemaElement { attribute_name, key_type })
}

// ---------------------------------------------------------------------------
// KeySchema (newtype wrapping Vec<KeySchemaElement>)
// ---------------------------------------------------------------------------

pub fn key_schema_to_json(ks: &KeySchema) -> Value {
    Value::Array(ks.inner().iter().map(key_schema_element_to_json).collect())
}

pub fn key_schema_from_json(v: Value) -> Result<KeySchema, CatalogSerdeError> {
    let arr = v.as_array()
        .ok_or(CatalogSerdeError::MissingField("KeySchema array"))?;
    let elements: Result<Vec<KeySchemaElement>, _> = arr.iter()
        .map(key_schema_element_from_json)
        .collect();
    let elements = elements?;
    // Use the builder indirection: KeySchema validates length [1,2]
    // We can construct it directly since we're trusted internal code.
    // Actually, KeySchema(pub(crate) Vec<...>) is crate-private, so we
    // need to collect via a Vec<KeySchemaElement> and try_from.
    // KeySchema::try_from(Vec<KeySchemaElement>) should work.
    KeySchema::try_from(elements)
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))
}

// Convenience: deserialize from a serde_json::Value that is an array of
// KeySchemaElement objects (most callers store Vec<KeySchemaElement> directly,
// not the KeySchema newtype).
pub fn vec_key_schema_element_to_json(elements: &[KeySchemaElement]) -> Value {
    Value::Array(elements.iter().map(key_schema_element_to_json).collect())
}

pub fn vec_key_schema_element_from_json(v: Value) -> Result<Vec<KeySchemaElement>, CatalogSerdeError> {
    match v {
        Value::Array(arr) => arr.iter().map(key_schema_element_from_json).collect(),
        other => Err(CatalogSerdeError::InvalidValue {
            field: "KeySchema",
            msg: format!("expected array, got {other}"),
        }),
    }
}

// ---------------------------------------------------------------------------
// AttributeDefinition
// ---------------------------------------------------------------------------

pub fn attribute_definition_to_json(ad: &AttributeDefinition) -> Value {
    json!({
        "AttributeName": ad.attribute_name.as_str(),
        "AttributeType": scalar_attribute_type_to_json(&ad.attribute_type),
    })
}

pub fn attribute_definition_from_json(v: &Value) -> Result<AttributeDefinition, CatalogSerdeError> {
    let obj = v.as_object().ok_or(CatalogSerdeError::MissingField("AttributeDefinition"))?;
    let attr_name_str = obj.get("AttributeName")
        .and_then(|v| v.as_str())
        .ok_or(CatalogSerdeError::MissingField("AttributeName"))?
        .to_owned();
    let attribute_name = aws_sdk_dynamodb_server::model::KeySchemaAttributeName::try_from(attr_name_str)
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
    let attribute_type = scalar_attribute_type_from_json(
        obj.get("AttributeType").ok_or(CatalogSerdeError::MissingField("AttributeType"))?
    )?;
    Ok(AttributeDefinition { attribute_name, attribute_type })
}

pub fn vec_attribute_definition_to_json(ads: &[AttributeDefinition]) -> Value {
    Value::Array(ads.iter().map(attribute_definition_to_json).collect())
}

pub fn vec_attribute_definition_from_json(v: Value) -> Result<Vec<AttributeDefinition>, CatalogSerdeError> {
    match v {
        Value::Array(arr) => arr.iter().map(attribute_definition_from_json).collect(),
        other => Err(CatalogSerdeError::InvalidValue {
            field: "AttributeDefinitions",
            msg: format!("expected array, got {other}"),
        }),
    }
}

// ---------------------------------------------------------------------------
// ProjectionType
// ---------------------------------------------------------------------------

pub fn projection_type_to_json(pt: &ProjectionType) -> Value {
    Value::String(pt.as_str().to_owned())
}

pub fn projection_type_from_json(v: &Value) -> Result<ProjectionType, CatalogSerdeError> {
    let s = v.as_str().ok_or(CatalogSerdeError::MissingField("ProjectionType"))?;
    match s {
        "ALL" => Ok(ProjectionType::All),
        "KEYS_ONLY" => Ok(ProjectionType::KeysOnly),
        "INCLUDE" => Ok(ProjectionType::Include),
        other => Err(CatalogSerdeError::UnknownVariant { ty: "ProjectionType", value: other.to_owned() }),
    }
}

// ---------------------------------------------------------------------------
// Projection
// ---------------------------------------------------------------------------

pub fn projection_to_json(proj: &Projection) -> Value {
    let mut map = Map::new();
    if let Some(pt) = &proj.projection_type {
        map.insert("ProjectionType".into(), projection_type_to_json(pt));
    }
    if let Some(nka) = &proj.non_key_attributes {
        let arr: Vec<Value> = nka.inner().iter()
            .map(|a| Value::String(a.as_str().to_owned()))
            .collect();
        map.insert("NonKeyAttributes".into(), Value::Array(arr));
    }
    Value::Object(map)
}

pub fn projection_from_json(v: Value) -> Result<Projection, CatalogSerdeError> {
    let obj = match v {
        Value::Object(o) => o,
        other => return Err(CatalogSerdeError::InvalidValue {
            field: "Projection",
            msg: format!("expected object, got {other}"),
        }),
    };

    let projection_type = obj.get("ProjectionType")
        .map(projection_type_from_json)
        .transpose()?;

    let non_key_attributes = if let Some(nka_val) = obj.get("NonKeyAttributes") {
        let arr = nka_val.as_array()
            .ok_or(CatalogSerdeError::MissingField("NonKeyAttributes array"))?;
        let names: Result<Vec<aws_sdk_dynamodb_server::model::NonKeyAttributeName>, _> = arr.iter()
            .map(|v| {
                let s = v.as_str()
                    .ok_or(CatalogSerdeError::MissingField("NonKeyAttributeName string"))?
                    .to_owned();
                aws_sdk_dynamodb_server::model::NonKeyAttributeName::try_from(s)
                    .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))
            })
            .collect();
        let names = names?;
        Some(NonKeyAttributeNameList::try_from(names)
            .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?)
    } else {
        None
    };

    Ok(Projection { projection_type, non_key_attributes })
}

// ---------------------------------------------------------------------------
// StreamViewType
// ---------------------------------------------------------------------------

pub fn stream_view_type_from_json(v: &Value) -> Result<StreamViewType, CatalogSerdeError> {
    let s = v.as_str().ok_or(CatalogSerdeError::MissingField("StreamViewType"))?;
    match s {
        "KEYS_ONLY" => Ok(StreamViewType::KeysOnly),
        "NEW_IMAGE" => Ok(StreamViewType::NewImage),
        "OLD_IMAGE" => Ok(StreamViewType::OldImage),
        "NEW_AND_OLD_IMAGES" => Ok(StreamViewType::NewAndOldImages),
        other => Err(CatalogSerdeError::UnknownVariant { ty: "StreamViewType", value: other.to_owned() }),
    }
}

pub fn stream_view_type_to_json(svt: &StreamViewType) -> Value {
    Value::String(svt.as_str().to_owned())
}

// ---------------------------------------------------------------------------
// StreamSpecification
// ---------------------------------------------------------------------------

pub fn stream_specification_to_json(ss: &StreamSpecification) -> Value {
    let mut map = Map::new();
    map.insert("StreamEnabled".into(), Value::Bool(ss.stream_enabled));
    if let Some(svt) = &ss.stream_view_type {
        map.insert("StreamViewType".into(), stream_view_type_to_json(svt));
    }
    Value::Object(map)
}

pub fn stream_specification_from_json(v: Value) -> Result<StreamSpecification, CatalogSerdeError> {
    let obj = match v {
        Value::Object(o) => o,
        other => return Err(CatalogSerdeError::InvalidValue {
            field: "StreamSpecification",
            msg: format!("expected object, got {other}"),
        }),
    };

    let stream_enabled = obj.get("StreamEnabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let stream_view_type = obj.get("StreamViewType")
        .map(stream_view_type_from_json)
        .transpose()?;

    Ok(StreamSpecification { stream_enabled, stream_view_type })
}

pub fn opt_stream_specification_to_json(ss: Option<&StreamSpecification>) -> Option<Value> {
    ss.map(stream_specification_to_json)
}

pub fn opt_stream_specification_from_json(v: Option<Value>) -> Result<Option<StreamSpecification>, CatalogSerdeError> {
    v.map(stream_specification_from_json).transpose()
}

// ---------------------------------------------------------------------------
// ProvisionedThroughput (input type)
// ---------------------------------------------------------------------------

pub fn provisioned_throughput_to_json(pt: &ProvisionedThroughput) -> Value {
    json!({
        "ReadCapacityUnits": *pt.read_capacity_units.inner(),
        "WriteCapacityUnits": *pt.write_capacity_units.inner(),
    })
}

pub fn provisioned_throughput_from_json(v: Value) -> Result<ProvisionedThroughput, CatalogSerdeError> {
    let obj = match v {
        Value::Object(o) => o,
        other => return Err(CatalogSerdeError::InvalidValue {
            field: "ProvisionedThroughput",
            msg: format!("expected object, got {other}"),
        }),
    };
    let rcu = obj.get("ReadCapacityUnits")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let wcu = obj.get("WriteCapacityUnits")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let read_capacity_units = aws_sdk_dynamodb_server::model::PositiveLongObject::try_from(rcu)
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
    let write_capacity_units = aws_sdk_dynamodb_server::model::PositiveLongObject::try_from(wcu)
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
    Ok(ProvisionedThroughput { read_capacity_units, write_capacity_units })
}

// ---------------------------------------------------------------------------
// ProvisionedThroughputDescription (output type)
// ---------------------------------------------------------------------------

pub fn provisioned_throughput_description_to_json(ptd: &ProvisionedThroughputDescription) -> Value {
    let mut map = Map::new();
    if let Some(rcu) = &ptd.read_capacity_units {
        map.insert("ReadCapacityUnits".into(), Value::Number((*rcu.inner()).into()));
    }
    if let Some(wcu) = &ptd.write_capacity_units {
        map.insert("WriteCapacityUnits".into(), Value::Number((*wcu.inner()).into()));
    }
    if let Some(n) = &ptd.number_of_decreases_today {
        map.insert("NumberOfDecreasesToday".into(), Value::Number((*n.inner()).into()));
    }
    Value::Object(map)
}

pub fn provisioned_throughput_description_from_json(v: Value) -> Result<ProvisionedThroughputDescription, CatalogSerdeError> {
    let obj = match v {
        Value::Object(o) => o,
        other => return Err(CatalogSerdeError::InvalidValue {
            field: "ProvisionedThroughputDescription",
            msg: format!("expected object, got {other}"),
        }),
    };
    let rcu = obj.get("ReadCapacityUnits").and_then(|v| v.as_i64()).unwrap_or(0);
    let wcu = obj.get("WriteCapacityUnits").and_then(|v| v.as_i64()).unwrap_or(0);
    let nod = obj.get("NumberOfDecreasesToday").and_then(|v| v.as_i64()).unwrap_or(0);

    let read_capacity_units = Some(
        aws_sdk_dynamodb_server::model::NonNegativeLongObject::try_from(rcu)
            .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?
    );
    let write_capacity_units = Some(
        aws_sdk_dynamodb_server::model::NonNegativeLongObject::try_from(wcu)
            .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?
    );
    let number_of_decreases_today = Some(
        aws_sdk_dynamodb_server::model::PositiveLongObject::try_from(nod)
            .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?
    );

    Ok(ProvisionedThroughputDescription {
        read_capacity_units,
        write_capacity_units,
        number_of_decreases_today,
        last_increase_date_time: None,
        last_decrease_date_time: None,
    })
}

pub fn opt_provisioned_throughput_description_to_json(ptd: Option<&ProvisionedThroughputDescription>) -> Option<Value> {
    ptd.map(provisioned_throughput_description_to_json)
}

pub fn opt_provisioned_throughput_description_from_json(v: Option<Value>) -> Result<Option<ProvisionedThroughputDescription>, CatalogSerdeError> {
    v.map(provisioned_throughput_description_from_json).transpose()
}

// ---------------------------------------------------------------------------
// Stream record serde (Record / StreamRecord from dynamodbstreams-server)
// ---------------------------------------------------------------------------
//
// The generated `Record` (ExtendDB alias: `StreamRecord`) and its inner
// `dynamodbstreams_server::model::StreamRecord` do not derive Serialize /
// Deserialize. We manually convert them to/from `serde_json::Value` for
// storage in the `stream_records.record_data` JSONB column.
//
// Wire JSON shape (matches real DynamoDB Streams JSON):
//
// {
//   "eventID": "...",
//   "eventName": "INSERT" | "MODIFY" | "REMOVE",
//   "eventVersion": "1.1",
//   "eventSource": "aws:dynamodb",
//   "awsRegion": "...",
//   "dynamodb": {
//     "ApproximateCreationDateTime": <unix_seconds_f64>,
//     "Keys": { <attr-name>: { <ddb-type>: <value> }, ... },
//     "NewImage": { ... },
//     "OldImage": { ... },
//     "SequenceNumber": "...",
//     "SizeBytes": <i64>,
//     "StreamViewType": "NEW_AND_OLD_IMAGES" | ...
//   },
//   "userIdentity": { "principalId": "...", "type": "..." }
// }

use aws_sdk_dynamodbstreams_server::model::{
    Identity as StreamsIdentity,
    OperationType,
    Record as StreamRecord,
    StreamRecord as StreamsStreamRecord,
    StreamViewType as StreamsStreamViewType,
};

/// Serialize a dynamodbstreams `AttributeValue` into DynamoDB JSON format.
fn streams_av_to_json(av: &aws_sdk_dynamodbstreams_server::model::AttributeValue) -> Value {
    use aws_sdk_dynamodbstreams_server::model::AttributeValue;
    use base64::Engine;
    match av {
        AttributeValue::S(s) => json!({"S": s}),
        AttributeValue::N(n) => json!({"N": n}),
        AttributeValue::B(b) => json!({"B": base64::engine::general_purpose::STANDARD.encode(b.as_ref())}),
        AttributeValue::Bool(b) => json!({"BOOL": b}),
        AttributeValue::Null(n) => json!({"NULL": n}),
        AttributeValue::Ss(ss) => json!({"SS": ss}),
        AttributeValue::Ns(ns) => json!({"NS": ns}),
        AttributeValue::Bs(bs) => {
            let encoded: Vec<Value> = bs.iter()
                .map(|b| Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref())))
                .collect();
            json!({"BS": encoded})
        }
        AttributeValue::L(list) => {
            let items: Vec<Value> = list.iter().map(streams_av_to_json).collect();
            json!({"L": items})
        }
        AttributeValue::M(map) => {
            let obj: serde_json::Map<String, Value> = map.iter()
                .map(|(k, v)| (k.as_str().to_owned(), streams_av_to_json(v)))
                .collect();
            json!({"M": obj})
        }
        _ => Value::Null, // Unknown variant
    }
}

/// Deserialize a dynamodbstreams `AttributeValue` from DynamoDB JSON format.
fn streams_av_from_json(v: &Value) -> Result<aws_sdk_dynamodbstreams_server::model::AttributeValue, CatalogSerdeError> {
    use aws_sdk_dynamodbstreams_server::model::{AttributeName, AttributeValue};
    use base64::Engine;

    let obj = v.as_object().ok_or(CatalogSerdeError::MissingField("AttributeValue object"))?;
    if let Some(s) = obj.get("S").and_then(|v| v.as_str()) {
        return Ok(AttributeValue::S(s.to_owned()));
    }
    if let Some(n) = obj.get("N").and_then(|v| v.as_str()) {
        return Ok(AttributeValue::N(n.to_owned()));
    }
    if let Some(b_str) = obj.get("B").and_then(|v| v.as_str()) {
        let bytes = base64::engine::general_purpose::STANDARD.decode(b_str)
            .map_err(|e| CatalogSerdeError::InvalidValue { field: "B", msg: e.to_string() })?;
        return Ok(AttributeValue::B(aws_smithy_types::Blob::new(bytes)));
    }
    if let Some(b) = obj.get("BOOL").and_then(|v| v.as_bool()) {
        return Ok(AttributeValue::Bool(b));
    }
    if let Some(n) = obj.get("NULL").and_then(|v| v.as_bool()) {
        return Ok(AttributeValue::Null(n));
    }
    if let Some(arr) = obj.get("SS").and_then(|v| v.as_array()) {
        let ss: Vec<String> = arr.iter()
            .filter_map(|v| v.as_str().map(|s| s.to_owned()))
            .collect();
        return Ok(AttributeValue::Ss(ss));
    }
    if let Some(arr) = obj.get("NS").and_then(|v| v.as_array()) {
        let ns: Vec<String> = arr.iter()
            .filter_map(|v| v.as_str().map(|s| s.to_owned()))
            .collect();
        return Ok(AttributeValue::Ns(ns));
    }
    if let Some(arr) = obj.get("BS").and_then(|v| v.as_array()) {
        let bs: Result<Vec<aws_smithy_types::Blob>, _> = arr.iter()
            .map(|v| {
                let s = v.as_str().ok_or(CatalogSerdeError::MissingField("BS element"))?;
                let bytes = base64::engine::general_purpose::STANDARD.decode(s)
                    .map_err(|e| CatalogSerdeError::InvalidValue { field: "BS", msg: e.to_string() })?;
                Ok(aws_smithy_types::Blob::new(bytes))
            })
            .collect();
        return Ok(AttributeValue::Bs(bs?));
    }
    if let Some(arr) = obj.get("L").and_then(|v| v.as_array()) {
        let list: Result<Vec<AttributeValue>, _> = arr.iter().map(streams_av_from_json).collect();
        return Ok(AttributeValue::L(list?));
    }
    if let Some(m) = obj.get("M").and_then(|v| v.as_object()) {
        let map: Result<std::collections::HashMap<AttributeName, AttributeValue>, CatalogSerdeError> = m.iter()
            .map(|(k, v)| {
                let attr_name = AttributeName::try_from(k.clone())
                    .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
                let attr_val = streams_av_from_json(v)?;
                Ok((attr_name, attr_val))
            })
            .collect();
        return Ok(AttributeValue::M(map?));
    }
    Err(CatalogSerdeError::InvalidValue { field: "AttributeValue", msg: format!("unrecognized shape: {v}") })
}

/// Serialize an item map (HashMap<AttributeName, AttributeValue>) to JSON.
fn streams_item_to_json(
    item: &std::collections::HashMap<aws_sdk_dynamodbstreams_server::model::AttributeName, aws_sdk_dynamodbstreams_server::model::AttributeValue>,
) -> Value {
    let obj: serde_json::Map<String, Value> = item.iter()
        .map(|(k, v)| (k.as_str().to_owned(), streams_av_to_json(v)))
        .collect();
    Value::Object(obj)
}

/// Deserialize an item map from JSON.
fn streams_item_from_json(
    v: &Value,
) -> Result<std::collections::HashMap<aws_sdk_dynamodbstreams_server::model::AttributeName, aws_sdk_dynamodbstreams_server::model::AttributeValue>, CatalogSerdeError> {
    use aws_sdk_dynamodbstreams_server::model::AttributeName;
    let obj = v.as_object().ok_or(CatalogSerdeError::MissingField("item map"))?;
    obj.iter()
        .map(|(k, v)| {
            let attr_name = AttributeName::try_from(k.clone())
                .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
            let attr_val = streams_av_from_json(v)?;
            Ok((attr_name, attr_val))
        })
        .collect()
}

/// Serialize an `OperationType` to a JSON string.
fn operation_type_to_json(op: &OperationType) -> Value {
    Value::String(match op {
        OperationType::Insert => "INSERT".to_owned(),
        OperationType::Modify => "MODIFY".to_owned(),
        OperationType::Remove => "REMOVE".to_owned(),
        _ => "UNKNOWN".to_owned(),
    })
}

/// Deserialize an `OperationType` from a JSON string.
fn operation_type_from_json(v: &Value) -> Result<OperationType, CatalogSerdeError> {
    let s = v.as_str().ok_or(CatalogSerdeError::MissingField("eventName"))?;
    match s {
        "INSERT" => Ok(OperationType::Insert),
        "MODIFY" => Ok(OperationType::Modify),
        "REMOVE" => Ok(OperationType::Remove),
        other => Err(CatalogSerdeError::UnknownVariant { ty: "OperationType", value: other.to_owned() }),
    }
}

/// Serialize a `StreamsStreamViewType` to a JSON string.
fn streams_svt_to_json(svt: &StreamsStreamViewType) -> Value {
    Value::String(match svt {
        StreamsStreamViewType::KeysOnly => "KEYS_ONLY".to_owned(),
        StreamsStreamViewType::NewImage => "NEW_IMAGE".to_owned(),
        StreamsStreamViewType::OldImage => "OLD_IMAGE".to_owned(),
        StreamsStreamViewType::NewAndOldImages => "NEW_AND_OLD_IMAGES".to_owned(),
        _ => "KEYS_ONLY".to_owned(),
    })
}

/// Deserialize a `StreamsStreamViewType` from a JSON string.
fn streams_svt_from_json(v: &Value) -> Result<StreamsStreamViewType, CatalogSerdeError> {
    let s = v.as_str().ok_or(CatalogSerdeError::MissingField("StreamViewType"))?;
    match s {
        "KEYS_ONLY" => Ok(StreamsStreamViewType::KeysOnly),
        "NEW_IMAGE" => Ok(StreamsStreamViewType::NewImage),
        "OLD_IMAGE" => Ok(StreamsStreamViewType::OldImage),
        "NEW_AND_OLD_IMAGES" => Ok(StreamsStreamViewType::NewAndOldImages),
        other => Err(CatalogSerdeError::UnknownVariant { ty: "StreamViewType", value: other.to_owned() }),
    }
}

/// Serialize a `StreamsIdentity` (UserIdentity) to JSON.
fn identity_to_json(id: &StreamsIdentity) -> Value {
    let mut map = Map::new();
    if let Some(pid) = &id.principal_id {
        map.insert("principalId".into(), Value::String(pid.clone()));
    }
    if let Some(t) = &id.r#type {
        map.insert("type".into(), Value::String(t.clone()));
    }
    Value::Object(map)
}

/// Deserialize a `StreamsIdentity` from JSON.
fn identity_from_json(v: &Value) -> Result<StreamsIdentity, CatalogSerdeError> {
    let obj = v.as_object().ok_or(CatalogSerdeError::MissingField("userIdentity"))?;
    Ok(StreamsIdentity {
        principal_id: obj.get("principalId").and_then(|v| v.as_str()).map(|s| s.to_owned()),
        r#type: obj.get("type").and_then(|v| v.as_str()).map(|s| s.to_owned()),
    })
}

/// Serialize the inner `StreamsStreamRecord` to JSON.
fn streams_stream_record_to_json(sr: &StreamsStreamRecord) -> Value {
    let mut map = Map::new();

    if let Some(ts) = &sr.approximate_creation_date_time {
        // Store as unix seconds (f64).
        map.insert("ApproximateCreationDateTime".into(),
            Value::Number(serde_json::Number::from_f64(ts.as_secs_f64()).unwrap_or(serde_json::Number::from(0))));
    }
    if let Some(keys) = &sr.keys {
        map.insert("Keys".into(), streams_item_to_json(keys));
    }
    if let Some(new_image) = &sr.new_image {
        map.insert("NewImage".into(), streams_item_to_json(new_image));
    }
    if let Some(old_image) = &sr.old_image {
        map.insert("OldImage".into(), streams_item_to_json(old_image));
    }
    if let Some(seq) = &sr.sequence_number {
        map.insert("SequenceNumber".into(), Value::String(seq.as_str().to_owned()));
    }
    if let Some(sz) = &sr.size_bytes {
        map.insert("SizeBytes".into(), Value::Number((*sz.inner()).into()));
    }
    if let Some(svt) = &sr.stream_view_type {
        map.insert("StreamViewType".into(), streams_svt_to_json(svt));
    }

    Value::Object(map)
}

/// Deserialize the inner `StreamsStreamRecord` from JSON.
fn streams_stream_record_from_json(v: &Value) -> Result<StreamsStreamRecord, CatalogSerdeError> {
    use aws_sdk_dynamodbstreams_server::model::{PositiveLongObject, SequenceNumber};

    let obj = v.as_object().ok_or(CatalogSerdeError::MissingField("dynamodb object"))?;

    let approximate_creation_date_time = obj.get("ApproximateCreationDateTime")
        .and_then(|v| v.as_f64())
        .map(aws_smithy_types::DateTime::from_secs_f64);

    let keys = obj.get("Keys")
        .map(streams_item_from_json)
        .transpose()?;

    let new_image = obj.get("NewImage")
        .map(streams_item_from_json)
        .transpose()?;

    let old_image = obj.get("OldImage")
        .map(streams_item_from_json)
        .transpose()?;

    let sequence_number = obj.get("SequenceNumber")
        .and_then(|v| v.as_str())
        .map(|s| SequenceNumber::try_from(s.to_owned()))
        .transpose()
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;

    let size_bytes = obj.get("SizeBytes")
        .and_then(|v| v.as_i64())
        .map(|n| PositiveLongObject::try_from(n))
        .transpose()
        .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;

    let stream_view_type = obj.get("StreamViewType")
        .map(streams_svt_from_json)
        .transpose()?;

    Ok(StreamsStreamRecord {
        approximate_creation_date_time,
        keys,
        new_image,
        old_image,
        sequence_number,
        size_bytes,
        stream_view_type,
    })
}

/// Serialize a `StreamRecord` (= `Record`) to a `serde_json::Value`.
///
/// Used for storing stream records in the `stream_records.record_data` JSONB column.
pub fn stream_record_to_json(r: &StreamRecord) -> Value {
    let mut map = Map::new();

    if let Some(id) = &r.event_id {
        map.insert("eventID".into(), Value::String(id.clone()));
    }
    if let Some(name) = &r.event_name {
        map.insert("eventName".into(), operation_type_to_json(name));
    }
    if let Some(ver) = &r.event_version {
        map.insert("eventVersion".into(), Value::String(ver.clone()));
    }
    if let Some(src) = &r.event_source {
        map.insert("eventSource".into(), Value::String(src.clone()));
    }
    if let Some(region) = &r.aws_region {
        map.insert("awsRegion".into(), Value::String(region.clone()));
    }
    if let Some(ddb) = &r.dynamodb {
        map.insert("dynamodb".into(), streams_stream_record_to_json(ddb));
    }
    if let Some(uid) = &r.user_identity {
        map.insert("userIdentity".into(), identity_to_json(uid));
    }

    Value::Object(map)
}

/// Deserialize a `StreamRecord` (= `Record`) from a `serde_json::Value`.
///
/// Used for reading stream records from the `stream_records.record_data` JSONB column.
pub fn stream_record_from_json(v: Value) -> Result<StreamRecord, CatalogSerdeError> {
    let obj = match v {
        Value::Object(o) => o,
        other => return Err(CatalogSerdeError::InvalidValue {
            field: "StreamRecord",
            msg: format!("expected object, got {other}"),
        }),
    };

    let event_id = obj.get("eventID").and_then(|v| v.as_str()).map(|s| s.to_owned());
    let event_name = obj.get("eventName").map(operation_type_from_json).transpose()?;
    let event_version = obj.get("eventVersion").and_then(|v| v.as_str()).map(|s| s.to_owned());
    let event_source = obj.get("eventSource").and_then(|v| v.as_str()).map(|s| s.to_owned());
    let aws_region = obj.get("awsRegion").and_then(|v| v.as_str()).map(|s| s.to_owned());
    let dynamodb = obj.get("dynamodb")
        .map(streams_stream_record_from_json)
        .transpose()?;
    let user_identity = obj.get("userIdentity")
        .map(identity_from_json)
        .transpose()?;

    Ok(StreamRecord {
        event_id,
        event_name,
        event_version,
        event_source,
        aws_region,
        dynamodb,
        user_identity,
    })
}

// ---------------------------------------------------------------------------
// Item <-> streams-item conversion helpers
// ---------------------------------------------------------------------------
//
// `Item` = `BTreeMap<String, aws_sdk_dynamodb_server::model::AttributeValue>`
// `StreamsItem` = `HashMap<aws_sdk_dynamodbstreams_server::model::AttributeName,
//                          aws_sdk_dynamodbstreams_server::model::AttributeValue>`
//
// The two `AttributeValue` enums have the same shape but are different types;
// we convert via the DynamoDB JSON intermediate representation.

/// Convert a `dynamodb::AttributeValue` to a `dynamodbstreams::AttributeValue`
/// using DynamoDB JSON as the intermediate representation.
fn ddb_av_to_streams_av(
    av: &aws_sdk_dynamodb_server::model::AttributeValue,
) -> Result<aws_sdk_dynamodbstreams_server::model::AttributeValue, CatalogSerdeError> {
    let json = crate::types::av_to_json(av);
    streams_av_from_json(&json)
}

/// Convert an `Item` to a `HashMap<AttributeName, dynamodbstreams::AttributeValue>`.
pub fn item_to_streams_item(
    item: &std::collections::BTreeMap<String, aws_sdk_dynamodb_server::model::AttributeValue>,
) -> Result<
    std::collections::HashMap<
        aws_sdk_dynamodbstreams_server::model::AttributeName,
        aws_sdk_dynamodbstreams_server::model::AttributeValue,
    >,
    CatalogSerdeError,
> {
    use aws_sdk_dynamodbstreams_server::model::AttributeName as StreamsAttributeName;

    item.iter()
        .map(|(k, v)| {
            let attr_name = StreamsAttributeName::try_from(k.clone())
                .map_err(|e| CatalogSerdeError::Constraint(e.to_string()))?;
            let attr_val = ddb_av_to_streams_av(v)?;
            Ok((attr_name, attr_val))
        })
        .collect()
}
