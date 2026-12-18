//! Tests for the redis component key: stable, and sensitive to image and repository.

use testrig::Component;
use testrig_redis::Redis;

/// Default image tag; update here if the default changes.
const DEFAULT_TAG: &str = "8.4-alpine";

#[test]
fn key_is_stable_across_calls() {
    let redis = Redis::new();

    assert_eq!(redis.key(), redis.key());
    assert_eq!(Redis::new().key(), Redis::new().key());
}

#[test]
fn key_changes_when_image_tag_differs() {
    let a = Redis::new().image("8.4-alpine");
    let b = Redis::new().image("7.2-alpine");

    assert_ne!(a.key(), b.key());
}

#[test]
fn key_changes_when_repository_differs() {
    let a = Redis::new().repository("redis");
    let b = Redis::new().repository("example/other-redis");

    assert_ne!(a.key(), b.key());
}

#[test]
fn default_key_equals_key_with_default_image_tag() {
    assert_eq!(Redis::new().key(), Redis::new().image(DEFAULT_TAG).key());
}
