// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use aws_sdk_dynamodb_server::model::AttributeName;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::parse_update;
use std::collections::HashMap;

fn an(s: &str) -> AttributeName {
    AttributeName::try_from(s.to_owned()).unwrap()
}

fn apply(
    expr_str: &str,
    item: &mut BTreeMap<String, AttributeValue>,
    names: HashMap<String, String>,
    values: HashMap<String, AttributeValue>,
) -> Result<(), DynamoDbError> {
    let tokens = tokenize(expr_str)?;
    let actions = parse_update(&tokens)?;
    let maps = ExpressionMaps::new(names, values);
    apply_update(&actions, item, &maps)
}

#[test]
fn set_new_attribute() {
    let mut item = BTreeMap::new();
    item.insert("pk".into(), AttributeValue::S("key1".into()));
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("hello".into()));
    apply("SET greeting = :v", &mut item, HashMap::new(), values).unwrap();
    assert_eq!(
        item.get("greeting"),
        Some(&AttributeValue::S("hello".into()))
    );
}

#[test]
fn set_overwrite_attribute() {
    let mut item = BTreeMap::new();
    item.insert("name".into(), AttributeValue::S("old".into()));
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("new".into()));
    apply("SET name = :v", &mut item, HashMap::new(), values).unwrap();
    assert_eq!(item.get("name"), Some(&AttributeValue::S("new".into())));
}

#[test]
fn set_arithmetic_add() {
    let mut item = BTreeMap::new();
    item.insert("counter".into(), AttributeValue::N("10".into()));
    let mut values = HashMap::new();
    values.insert("inc".into(), AttributeValue::N("5".into()));
    apply(
        "SET counter = counter + :inc",
        &mut item,
        HashMap::new(),
        values,
    )
    .unwrap();
    assert_eq!(item.get("counter"), Some(&AttributeValue::N("15".into())));
}

#[test]
fn set_arithmetic_sub() {
    let mut item = BTreeMap::new();
    item.insert("stock".into(), AttributeValue::N("100".into()));
    let mut values = HashMap::new();
    values.insert("dec".into(), AttributeValue::N("3".into()));
    apply(
        "SET stock = stock - :dec",
        &mut item,
        HashMap::new(),
        values,
    )
    .unwrap();
    assert_eq!(item.get("stock"), Some(&AttributeValue::N("97".into())));
}

#[test]
fn set_if_not_exists_absent() {
    let mut item = BTreeMap::new();
    item.insert("pk".into(), AttributeValue::S("key1".into()));
    let mut values = HashMap::new();
    values.insert("d".into(), AttributeValue::N("0".into()));
    apply(
        "SET counter = if_not_exists(counter, :d)",
        &mut item,
        HashMap::new(),
        values,
    )
    .unwrap();
    assert_eq!(item.get("counter"), Some(&AttributeValue::N("0".into())));
}

#[test]
fn set_if_not_exists_present() {
    let mut item = BTreeMap::new();
    item.insert("counter".into(), AttributeValue::N("42".into()));
    let mut values = HashMap::new();
    values.insert("d".into(), AttributeValue::N("0".into()));
    apply(
        "SET counter = if_not_exists(counter, :d)",
        &mut item,
        HashMap::new(),
        values,
    )
    .unwrap();
    assert_eq!(item.get("counter"), Some(&AttributeValue::N("42".into())));
}

#[test]
fn remove_attribute() {
    let mut item = BTreeMap::new();
    item.insert("pk".into(), AttributeValue::S("key1".into()));
    item.insert("temp".into(), AttributeValue::S("gone".into()));
    apply("REMOVE temp", &mut item, HashMap::new(), HashMap::new()).unwrap();
    assert!(!item.contains_key("temp"));
}

#[test]
fn remove_nonexistent_is_noop() {
    let mut item = BTreeMap::new();
    item.insert("pk".into(), AttributeValue::S("key1".into()));
    let before = item.clone();
    apply("REMOVE missing", &mut item, HashMap::new(), HashMap::new()).unwrap();
    assert_eq!(item, before);
}

#[test]
fn add_to_number() {
    let mut item = BTreeMap::new();
    item.insert("counter".into(), AttributeValue::N("10".into()));
    let mut values = HashMap::new();
    values.insert("inc".into(), AttributeValue::N("5".into()));
    apply("ADD counter :inc", &mut item, HashMap::new(), values).unwrap();
    assert_eq!(item.get("counter"), Some(&AttributeValue::N("15".into())));
}

#[test]
fn add_creates_number_if_absent() {
    let mut item = BTreeMap::new();
    item.insert("pk".into(), AttributeValue::S("key1".into()));
    let mut values = HashMap::new();
    values.insert("inc".into(), AttributeValue::N("1".into()));
    apply("ADD counter :inc", &mut item, HashMap::new(), values).unwrap();
    assert_eq!(item.get("counter"), Some(&AttributeValue::N("1".into())));
}

#[test]
fn add_to_string_set() {
    let mut item = BTreeMap::new();
    item.insert(
        "colors".into(),
        AttributeValue::Ss(vec!["red".to_owned()]),
    );
    let mut values = HashMap::new();
    values.insert("c".into(), AttributeValue::Ss(vec!["blue".to_owned()]));
    apply("ADD colors :c", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::Ss(s)) = item.get("colors") {
        assert!(s.contains(&"red".to_owned()));
        assert!(s.contains(&"blue".to_owned()));
    } else {
        panic!("Expected Ss");
    }
}

#[test]
fn delete_from_string_set() {
    let mut item = BTreeMap::new();
    item.insert(
        "colors".into(),
        AttributeValue::Ss(vec!["red".to_owned(), "blue".to_owned(), "green".to_owned()]),
    );
    let mut values = HashMap::new();
    values.insert("rm".into(), AttributeValue::Ss(vec!["blue".to_owned()]));
    apply("DELETE colors :rm", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::Ss(s)) = item.get("colors") {
        assert!(s.contains(&"red".to_owned()));
        assert!(s.contains(&"green".to_owned()));
        assert!(!s.contains(&"blue".to_owned()));
    } else {
        panic!("Expected Ss");
    }
}

#[test]
fn delete_all_elements_removes_attribute() {
    let mut item = BTreeMap::new();
    item.insert(
        "tags".into(),
        AttributeValue::Ss(vec!["only".to_owned()]),
    );
    let mut values = HashMap::new();
    values.insert("rm".into(), AttributeValue::Ss(vec!["only".to_owned()]));
    apply("DELETE tags :rm", &mut item, HashMap::new(), values).unwrap();
    assert!(!item.contains_key("tags"));
}

#[test]
fn set_nested_path() {
    let mut inner = HashMap::new();
    inner.insert(an("city"), AttributeValue::S("old".into()));
    let mut item = BTreeMap::new();
    item.insert("address".into(), AttributeValue::M(inner));
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("NYC".into()));
    apply("SET address.city = :v", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::M(m)) = item.get("address") {
        assert_eq!(m.get(&an("city")), Some(&AttributeValue::S("NYC".into())));
    } else {
        panic!("Expected M");
    }
}

#[test]
fn set_list_index() {
    let mut item = BTreeMap::new();
    item.insert(
        "items".into(),
        AttributeValue::L(vec![
            AttributeValue::S("a".into()),
            AttributeValue::S("b".into()),
        ]),
    );
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("x".into()));
    apply("SET items[0] = :v", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::L(l)) = item.get("items") {
        assert_eq!(l[0], AttributeValue::S("x".into()));
        assert_eq!(l[1], AttributeValue::S("b".into()));
    } else {
        panic!("Expected L");
    }
}

#[test]
fn list_append_function() {
    let mut item = BTreeMap::new();
    item.insert(
        "tags".into(),
        AttributeValue::L(vec![AttributeValue::S("a".into())]),
    );
    let mut values = HashMap::new();
    values.insert(
        "new".into(),
        AttributeValue::L(vec![AttributeValue::S("b".into())]),
    );
    apply(
        "SET tags = list_append(tags, :new)",
        &mut item,
        HashMap::new(),
        values,
    )
    .unwrap();
    if let Some(AttributeValue::L(l)) = item.get("tags") {
        assert_eq!(l.len(), 2);
        assert_eq!(l[1], AttributeValue::S("b".into()));
    } else {
        panic!("Expected L");
    }
}

#[test]
fn name_ref_in_update() {
    let mut item = BTreeMap::new();
    item.insert("status".into(), AttributeValue::S("old".into()));
    let mut names = HashMap::new();
    names.insert("s".into(), "status".into());
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("new".into()));
    apply("SET #s = :v", &mut item, names, values).unwrap();
    assert_eq!(item.get("status"), Some(&AttributeValue::S("new".into())));
}

#[test]
fn set_list_index_zero_on_empty_list() {
    let mut item = BTreeMap::new();
    item.insert("mylist".into(), AttributeValue::L(vec![]));
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("hello".into()));
    apply("SET mylist[0] = :v", &mut item, HashMap::new(), values).unwrap();
    assert_eq!(
        item.get("mylist"),
        Some(&AttributeValue::L(vec![AttributeValue::S("hello".into())]))
    );
}

#[test]
fn set_list_index_beyond_bounds_appends() {
    let mut item = BTreeMap::new();
    item.insert(
        "mylist".into(),
        AttributeValue::L(vec![
            AttributeValue::S("a".into()),
            AttributeValue::S("b".into()),
            AttributeValue::S("c".into()),
        ]),
    );
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("appended".into()));
    apply("SET mylist[99] = :v", &mut item, HashMap::new(), values).unwrap();
    let list = match item.get("mylist") {
        Some(AttributeValue::L(l)) => l,
        _ => panic!("expected list"),
    };
    assert_eq!(list.len(), 4);
    assert_eq!(list[3], AttributeValue::S("appended".into()));
}

#[test]
fn set_list_index_within_bounds_replaces() {
    let mut item = BTreeMap::new();
    item.insert(
        "mylist".into(),
        AttributeValue::L(vec![
            AttributeValue::S("a".into()),
            AttributeValue::S("b".into()),
        ]),
    );
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("replaced".into()));
    apply("SET mylist[1] = :v", &mut item, HashMap::new(), values).unwrap();
    let list = match item.get("mylist") {
        Some(AttributeValue::L(l)) => l,
        _ => panic!("expected list"),
    };
    assert_eq!(list[1], AttributeValue::S("replaced".into()));
}

#[test]
fn set_intermediate_map_path_missing_fails() {
    let mut item = BTreeMap::new();
    let mut inner = HashMap::new();
    inner.insert(an("x"), AttributeValue::S("exists".into()));
    item.insert("a".into(), AttributeValue::M(inner));
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("hello".into()));
    let result = apply("SET a.b.c = :v", &mut item, HashMap::new(), values);
    assert!(result.is_err());
}

#[test]
fn add_to_nested_number_creates_path_if_absent() {
    // Exercises navigate_to_nested_map_or_create: myMap doesn't exist yet, so
    // the helper must create the intermediate map and insert counter into it.
    let mut item = BTreeMap::new();
    item.insert("pk".into(), AttributeValue::S("key1".into()));
    let mut values = HashMap::new();
    values.insert("inc".into(), AttributeValue::N("5".into()));
    apply("ADD myMap.counter :inc", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::M(m)) = item.get("myMap") {
        assert_eq!(
            m.get(&an("counter")),
            Some(&AttributeValue::N("5".into()))
        );
    } else {
        panic!("Expected M at myMap");
    }
}

#[test]
fn add_to_nested_existing_number() {
    // Exercises navigate_to_nested_map_or_create when the intermediate map
    // already exists and the leaf attribute exists — should add to it.
    let mut item = BTreeMap::new();
    let mut stats = HashMap::new();
    stats.insert(an("count"), AttributeValue::N("10".into()));
    item.insert("stats".into(), AttributeValue::M(stats));
    let mut values = HashMap::new();
    values.insert("inc".into(), AttributeValue::N("3".into()));
    apply("ADD stats.count :inc", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::M(m)) = item.get("stats") {
        assert_eq!(
            m.get(&an("count")),
            Some(&AttributeValue::N("13".into()))
        );
    } else {
        panic!("Expected M at stats");
    }
}

#[test]
fn delete_from_nested_string_set() {
    // Exercises navigate_to_nested_map for DELETE on a nested path.
    let mut item = BTreeMap::new();
    let mut my_map = HashMap::new();
    my_map.insert(
        an("tags"),
        AttributeValue::Ss(vec!["a".to_owned(), "b".to_owned(), "c".to_owned()]),
    );
    item.insert("myMap".into(), AttributeValue::M(my_map));
    let mut values = HashMap::new();
    values.insert("rm".into(), AttributeValue::Ss(vec!["b".to_owned()]));
    apply("DELETE myMap.tags :rm", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::M(m)) = item.get("myMap") {
        if let Some(AttributeValue::Ss(s)) = m.get(&an("tags")) {
            assert_eq!(s.len(), 2);
            assert!(s.contains(&"a".to_owned()));
            assert!(s.contains(&"c".to_owned()));
            assert!(!s.contains(&"b".to_owned()));
        } else {
            panic!("Expected Ss at myMap.tags");
        }
    } else {
        panic!("Expected M at myMap");
    }
}

#[test]
fn add_to_string_set_dedupes() {
    // Exercises the `if !merged.contains(item)` guard in compute_add_value
    // that replaced the old BTreeSet-based dedup. "green" appears in both
    // sides; the result must contain it exactly once.
    let mut item = BTreeMap::new();
    item.insert(
        "colors".into(),
        AttributeValue::Ss(vec!["red".to_owned(), "green".to_owned()]),
    );
    let mut values = HashMap::new();
    values.insert(
        "more".into(),
        AttributeValue::Ss(vec!["green".to_owned(), "blue".to_owned()]),
    );
    apply("ADD colors :more", &mut item, HashMap::new(), values).unwrap();
    if let Some(AttributeValue::Ss(s)) = item.get("colors") {
        assert_eq!(s.iter().filter(|c| *c == "green").count(), 1);
        assert!(s.contains(&"red".to_owned()));
        assert!(s.contains(&"green".to_owned()));
        assert!(s.contains(&"blue".to_owned()));
        assert_eq!(s.len(), 3);
    } else {
        panic!("Expected Ss");
    }
}
