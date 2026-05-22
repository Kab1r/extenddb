// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Convert between AttributeValue and DynamoDB-shaped serde_json::Value.
//!
//! Used at storage boundaries (Postgres JSON columns) since the generated
//! AttributeValue does not derive Serialize/Deserialize.

use std::collections::HashMap;

use aws_sdk_dynamodb_server::model::{AttributeName, AttributeValue};
use aws_smithy_types::Blob;
use base64::Engine as _;
use serde_json::{Map, Value};

#[derive(Debug, thiserror::Error)]
pub enum AvSerdeError {
    #[error("expected DynamoDB AttributeValue JSON object with single key")]
    NotAnAvObject,
    #[error("unknown AttributeValue type tag: {0}")]
    UnknownTag(String),
    #[error("invalid base64 for binary value: {0}")]
    InvalidBase64(#[from] base64::DecodeError),
    #[error("value for {tag} is not a {expected}")]
    BadValue { tag: &'static str, expected: &'static str },
    #[error("attribute name validation failed: {0}")]
    AttributeName(String),
}

pub fn av_to_json(av: &AttributeValue) -> Value {
    let mut map = Map::with_capacity(1);
    match av {
        AttributeValue::S(s) => { map.insert("S".into(), Value::String(s.clone())); }
        AttributeValue::N(n) => { map.insert("N".into(), Value::String(n.clone())); }
        AttributeValue::B(b) => {
            let encoded = base64::engine::general_purpose::STANDARD.encode(b.as_ref());
            map.insert("B".into(), Value::String(encoded));
        }
        AttributeValue::Bool(b) => { map.insert("BOOL".into(), Value::Bool(*b)); }
        AttributeValue::Null(_) => { map.insert("NULL".into(), Value::Bool(true)); }
        AttributeValue::Ss(ss) => { map.insert("SS".into(), Value::Array(ss.iter().map(|s| Value::String(s.clone())).collect())); }
        AttributeValue::Ns(ns) => { map.insert("NS".into(), Value::Array(ns.iter().map(|n| Value::String(n.clone())).collect())); }
        AttributeValue::Bs(bs) => {
            let arr = bs.iter()
                .map(|b| Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref())))
                .collect();
            map.insert("BS".into(), Value::Array(arr));
        }
        AttributeValue::L(items) => { map.insert("L".into(), Value::Array(items.iter().map(av_to_json).collect())); }
        AttributeValue::M(items) => {
            let m: Map<String, Value> = items.iter().map(|(k, v)| (k.as_str().to_owned(), av_to_json(v))).collect();
            map.insert("M".into(), Value::Object(m));
        }
        _ => { map.insert("NULL".into(), Value::Bool(true)); /* defensive: future variants */ }
    }
    Value::Object(map)
}

pub fn av_from_json(value: Value) -> Result<AttributeValue, AvSerdeError> {
    let Value::Object(mut obj) = value else { return Err(AvSerdeError::NotAnAvObject); };
    if obj.len() != 1 { return Err(AvSerdeError::NotAnAvObject); }
    let (tag, val) = obj.iter_mut().next().unwrap();
    let val = std::mem::take(val);
    Ok(match tag.as_str() {
        "S"    => AttributeValue::S(val.as_str().ok_or(AvSerdeError::BadValue { tag: "S", expected: "string" })?.to_owned()),
        "N"    => AttributeValue::N(val.as_str().ok_or(AvSerdeError::BadValue { tag: "N", expected: "string" })?.to_owned()),
        "B"    => {
            let s = val.as_str().ok_or(AvSerdeError::BadValue { tag: "B", expected: "string" })?;
            AttributeValue::B(Blob::new(base64::engine::general_purpose::STANDARD.decode(s)?))
        }
        "BOOL" => AttributeValue::Bool(val.as_bool().ok_or(AvSerdeError::BadValue { tag: "BOOL", expected: "bool" })?),
        "NULL" => AttributeValue::Null(true),
        "SS"   => {
            let arr = val.as_array().ok_or(AvSerdeError::BadValue { tag: "SS", expected: "array" })?;
            AttributeValue::Ss(arr.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
        }
        "NS"   => {
            let arr = val.as_array().ok_or(AvSerdeError::BadValue { tag: "NS", expected: "array" })?;
            AttributeValue::Ns(arr.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
        }
        "BS"   => {
            let arr = val.as_array().ok_or(AvSerdeError::BadValue { tag: "BS", expected: "array" })?;
            let blobs = arr.iter()
                .filter_map(|v| v.as_str())
                .map(|s| Ok::<_, AvSerdeError>(Blob::new(base64::engine::general_purpose::STANDARD.decode(s)?)))
                .collect::<Result<_, _>>()?;
            AttributeValue::Bs(blobs)
        }
        "L"    => {
            let arr = val.as_array().ok_or(AvSerdeError::BadValue { tag: "L", expected: "array" })?;
            let items = arr.iter().cloned().map(av_from_json).collect::<Result<_, _>>()?;
            AttributeValue::L(items)
        }
        "M"    => {
            let obj = val.as_object().ok_or(AvSerdeError::BadValue { tag: "M", expected: "object" })?;
            let items = obj.iter()
                .map(|(k, v)| {
                    let key = AttributeName::try_from(k.clone()).map_err(|e| AvSerdeError::AttributeName(e.to_string()))?;
                    Ok::<_, AvSerdeError>((key, av_from_json(v.clone())?))
                })
                .collect::<Result<HashMap<_, _>, _>>()?;
            AttributeValue::M(items)
        }
        other => return Err(AvSerdeError::UnknownTag(other.to_owned())),
    })
}

pub fn item_to_json(item: &std::collections::BTreeMap<String, AttributeValue>) -> Value {
    let m: Map<String, Value> = item.iter().map(|(k, v)| (k.clone(), av_to_json(v))).collect();
    Value::Object(m)
}

pub fn item_from_json(value: Value) -> Result<std::collections::BTreeMap<String, AttributeValue>, AvSerdeError> {
    let Value::Object(obj) = value else { return Err(AvSerdeError::NotAnAvObject); };
    obj.into_iter().map(|(k, v)| av_from_json(v).map(|av| (k, av))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s_roundtrip() {
        let av = AttributeValue::S("hello".into());
        assert_eq!(av_from_json(av_to_json(&av)).unwrap(), av);
    }

    #[test]
    fn binary_roundtrip() {
        let av = AttributeValue::B(Blob::new(vec![0, 1, 2, 0xff]));
        assert_eq!(av_from_json(av_to_json(&av)).unwrap(), av);
    }

    #[test]
    fn nested_map_roundtrip() {
        let mut inner = HashMap::new();
        inner.insert(AttributeName::try_from("k".to_owned()).unwrap(), AttributeValue::N("42".into()));
        let av = AttributeValue::M(inner);
        assert_eq!(av_from_json(av_to_json(&av)).unwrap(), av);
    }

    #[test]
    fn ss_roundtrip() {
        let av = AttributeValue::Ss(vec!["a".to_owned(), "b".to_owned()]);
        assert_eq!(av_from_json(av_to_json(&av)).unwrap(), av);
    }

    #[test]
    fn list_roundtrip() {
        let av = AttributeValue::L(vec![
            AttributeValue::S("x".to_owned()),
            AttributeValue::N("1".to_owned()),
            AttributeValue::Null(true),
        ]);
        assert_eq!(av_from_json(av_to_json(&av)).unwrap(), av);
    }

    #[test]
    fn unknown_tag_errors() {
        let v = serde_json::json!({ "ZZ": "bogus" });
        assert!(matches!(av_from_json(v), Err(AvSerdeError::UnknownTag(_))));
    }
}
