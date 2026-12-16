//! Integration tests for `ComponentKey`.

use testrig::ComponentKey;

#[test]
fn same_kind_and_fields_give_equal_key_and_display() {
    let a = ComponentKey::new("pg")
        .field("version", 16)
        .field("db", "app");
    let b = ComponentKey::new("pg")
        .field("version", 16)
        .field("db", "app");

    assert_eq!(a, b);
    assert_eq!(a.to_string(), b.to_string());
}

#[test]
fn different_field_value_gives_different_key() {
    let a = ComponentKey::new("pg").field("version", 16);
    let b = ComponentKey::new("pg").field("version", 17);

    assert_ne!(a, b);
    assert_ne!(a.to_string(), b.to_string());
}

#[test]
fn field_order_matters() {
    let a = ComponentKey::new("pg").field("a", 1).field("b", 2);
    let b = ComponentKey::new("pg").field("b", 2).field("a", 1);

    assert_ne!(a, b);
}

#[test]
fn length_prefixing_separates_name_value_boundary() {
    let a = ComponentKey::new("k").field("ab", "c");
    let b = ComponentKey::new("k").field("a", "bc");
    let c = ComponentKey::new("k").field("abc", "");

    assert_ne!(a, c);
    assert_ne!(b, c);
}

#[test]
fn display_is_kind_dash_16_lowercase_hex() {
    let key = ComponentKey::new("redis").field("port", 6379);

    let shown = key.to_string();

    let hex = shown.strip_prefix("redis-").expect("kind prefix");
    assert_eq!(hex.len(), 16);
    assert!(
        hex.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "{hex}"
    );
}

#[test]
fn display_pads_to_16_hex_digits_with_no_fields() {
    let shown = ComponentKey::new("bare").to_string();

    assert_eq!(shown.len(), "bare-".len() + 16);
}

#[test]
fn kind_returns_kind() {
    let key = ComponentKey::new("pg").field("version", 16);

    assert_eq!(key.kind(), "pg");
}

#[test]
fn different_kind_gives_different_key() {
    let a = ComponentKey::new("pg").field("v", 1);
    let b = ComponentKey::new("redis").field("v", 1);

    assert_ne!(a, b);
}
