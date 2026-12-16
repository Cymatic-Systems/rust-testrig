//! Integration tests for `SliceId`.

use std::collections::HashSet;
use std::thread;

use testrig::SliceId;

#[test]
fn random_id_is_12_chars() {
    let id = SliceId::random();

    assert_eq!(id.as_str().len(), 12, "id was {id}");
}

#[test]
fn random_id_starts_with_lowercase_letter() {
    for _ in 0..1_000 {
        let id = SliceId::random();

        let first = id.as_str().chars().next().unwrap();
        assert!(first.is_ascii_lowercase(), "id was {id}");
    }
}

#[test]
fn random_id_rest_is_lowercase_alphanumeric() {
    for _ in 0..1_000 {
        let id = SliceId::random();

        let bad = id
            .as_str()
            .chars()
            .skip(1)
            .find(|c| !(c.is_ascii_lowercase() || c.is_ascii_digit()));
        assert_eq!(bad, None, "id was {id}");
    }
}

#[test]
fn ten_thousand_random_ids_are_distinct() {
    let ids: HashSet<SliceId> = (0..10_000).map(|_| SliceId::random()).collect();

    assert_eq!(ids.len(), 10_000);
}

#[test]
fn ids_are_distinct_across_threads() {
    let handles: Vec<_> = (0..4)
        .map(|_| thread::spawn(|| (0..2_500).map(|_| SliceId::random()).collect::<Vec<_>>()))
        .collect();

    let ids: HashSet<SliceId> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();

    assert_eq!(ids.len(), 10_000);
}

#[test]
fn display_as_str_and_as_ref_give_same_string() {
    let id = SliceId::random();

    let displayed = id.to_string();
    let as_ref: &str = id.as_ref();

    assert_eq!(displayed, id.as_str());
    assert_eq!(as_ref, id.as_str());
}
