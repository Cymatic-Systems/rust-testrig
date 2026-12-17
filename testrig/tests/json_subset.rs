//! Tests for the `json_subset` matcher and closure matchers.

use serde_json::json;
use testrig::assert::{Matcher, json_subset};

#[test]
fn matches_when_actual_has_extra_object_keys() {
    let matcher = json_subset(json!({"a": 1}));

    let result = matcher.check(&json!({"a": 1, "b": 2}));

    assert_eq!(result, Ok(()));
}

#[test]
fn matches_nested_objects_recursively() {
    let matcher = json_subset(json!({"user": {"id": 7}}));

    let result = matcher.check(&json!({"user": {"id": 7, "name": "x"}, "z": true}));

    assert_eq!(result, Ok(()));
}

#[test]
fn matches_equal_length_arrays_elementwise_with_subset_elements() {
    let matcher = json_subset(json!({"items": [{"sku": "a"}, {"sku": "b"}]}));

    let result = matcher.check(&json!({"items": [{"sku": "a", "q": 1}, {"sku": "b", "q": 2}]}));

    assert_eq!(result, Ok(()));
}

#[test]
fn rejects_arrays_of_different_length() {
    let matcher = json_subset(json!({"items": [1, 2]}));

    let result = matcher.check(&json!({"items": [1, 2, 3]}));

    assert!(result.is_err(), "expected Err, got {result:?}");
}

#[test]
fn rejects_unequal_scalar_with_dotted_path_note() {
    let matcher = json_subset(json!({"user": {"id": 8}}));

    let result = matcher.check(&json!({"user": {"id": 7}}));

    assert_eq!(result, Err("user.id 7 != 8".to_string()));
}

#[test]
fn rejects_top_level_string_mismatch_note() {
    let matcher = json_subset(json!({"status": "placed"}));

    let result = matcher.check(&json!({"status": "pending"}));

    assert_eq!(result, Err("status \"pending\" != \"placed\"".to_string()));
}

#[test]
fn reports_missing_key_with_array_index_path() {
    let matcher = json_subset(json!({"items": [{"sku": "a"}]}));

    let result = matcher.check(&json!({"items": [{"name": "a"}]}));

    assert_eq!(result, Err("missing key items.0.sku".to_string()));
}

#[test]
fn describe_starts_with_superset_sign_and_compact_json() {
    let matcher = json_subset(json!({"a": [1, 2]}));

    let described = matcher.describe();

    assert_eq!(described, "⊇ {\"a\":[1,2]}");
}

#[test]
fn closure_returning_true_is_ok() {
    let predicate = |n: &i32| *n > 0;

    let result = Matcher::<i32>::check(&predicate, &5);

    assert_eq!(result, Ok(()));
}

#[test]
fn closure_returning_false_is_err() {
    let predicate = |n: &i32| *n > 0;

    let result = Matcher::<i32>::check(&predicate, &-5);

    assert!(result.is_err(), "expected Err, got {result:?}");
}

#[test]
fn closure_describes_as_matches_predicate() {
    let predicate = |n: &i32| *n > 0;

    let described = Matcher::<i32>::describe(&predicate);

    assert_eq!(described, "matches predicate");
}
