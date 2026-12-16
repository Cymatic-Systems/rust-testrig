//! Integration tests for the failure `Report` rendering.

use std::time::Duration;

use insta::assert_snapshot;
use testrig::assert::{Observed, Report, Timeout};

fn timeout(secs: u64, observed: Observed) -> Timeout {
    Timeout {
        waited: Duration::from_secs(secs),
        observed,
    }
}

#[test]
fn renders_the_documented_failure_shape() {
    let mut observed = Observed::default();
    observed.push(r#"key="order-41" value={"status":"placed","id":41}"#);
    observed.push(r#"key="order-42" value={"status":"pending","id":42}"#);
    observed.closest(1, r#"status "pending" != "placed""#);

    let text = Report::new("assert_record_created", "topic t7f3a.orders")
        .expected(r#"key = "order-42""#)
        .expected(r#"value ⊇ {"status":"placed"}"#)
        .timeout(timeout(10, observed), "records")
        .render();

    assert_snapshot!(text, @r#"
    assert_record_created failed after 10.0s on topic t7f3a.orders
      expected: key = "order-42", value ⊇ {"status":"placed"}
      observed 2 records:
        #0 key="order-41" value={"status":"placed","id":41}
        #1 key="order-42" value={"status":"pending","id":42}  <- closest: status "pending" != "placed"
    "#);
}

#[test]
fn shows_only_last_20_of_25_items_with_full_sequence_numbers() {
    let mut observed = Observed::default();
    for i in 0..25 {
        observed.push(format!("item-{i}"));
    }

    let text = Report::new("assert_record_created", "topic t")
        .expected("anything")
        .timeout(timeout(10, observed), "records")
        .render();

    assert_snapshot!(text, @"
    assert_record_created failed after 10.0s on topic t
      expected: anything
      observed 25 records:
        ... 5 earlier records not shown
        #5 item-5
        #6 item-6
        #7 item-7
        #8 item-8
        #9 item-9
        #10 item-10
        #11 item-11
        #12 item-12
        #13 item-13
        #14 item-14
        #15 item-15
        #16 item-16
        #17 item-17
        #18 item-18
        #19 item-19
        #20 item-20
        #21 item-21
        #22 item-22
        #23 item-23
        #24 item-24
    ");
}

#[test]
fn renders_observed_zero_when_nothing_was_seen() {
    let text = Report::new("assert_record_created", "topic t")
        .expected("anything")
        .timeout(timeout(3, Observed::default()), "records")
        .render();

    assert_snapshot!(text, @"
    assert_record_created failed after 3.0s on topic t
      expected: anything
      observed 0 records
    ");
}

#[test]
fn joins_multiple_expected_lines_with_comma() {
    let text = Report::new("a", "t")
        .expected("one")
        .expected("two")
        .timeout(timeout(1, Observed::default()), "rows")
        .render();

    assert!(text.contains("  expected: one, two\n"), "got: {text}");
}

#[test]
#[should_panic(expected = "observed 0 rows")]
fn fail_panics_with_the_rendered_text() {
    Report::new("a", "t")
        .expected("one")
        .timeout(timeout(1, Observed::default()), "rows")
        .fail();
}
