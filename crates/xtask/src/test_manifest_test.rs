use crate::test_manifest::{TestCase, TestStatus, parse_junit, parse_property_budget};

fn case(binary: &str, name: &str, status: TestStatus, duration_ms: u32) -> TestCase {
    TestCase { binary: binary.to_owned(), name: name.to_owned(), status, duration_ms }
}

/// Mirrors nextest 0.9 output with failure output not stored.
#[test]
fn junit_reads_outcomes_and_durations() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<testsuites name="nextest-run" tests="5" failures="2" errors="0">
    <testsuite name="etl::main" tests="5" disabled="0" errors="0" failures="2">
        <testcase name="replication::copy_ok" classname="etl::main" timestamp="2026-10-30T00:00:00Z" time="1.2346">
        </testcase>
        <testcase name="replication::copy_fails" classname="etl::main" time="0.500">
            <failure type="test failure with exit code 101"/>
        </testcase>
        <testcase name="replication::times_out" classname="etl::main" time="60.000">
            <failure type="test timeout">timed out</failure>
        </testcase>
        <testcase name="replication::flaky" classname="etl::main" time="0.001">
            <flakyFailure type="test failure"/>
        </testcase>
        <testcase name="replication::ignored" classname="etl::main" time="0.000">
            <skipped/>
        </testcase>
        <testcase name="a&amp;b" classname="xtask::bin/xtask" time="0"/>
    </testsuite>
</testsuites>"#;

    assert_eq!(
        parse_junit(xml).unwrap(),
        vec![
            case("etl::main", "replication::copy_ok", TestStatus::Passed, 1235),
            case("etl::main", "replication::copy_fails", TestStatus::Failed, 500),
            case("etl::main", "replication::times_out", TestStatus::Failed, 60_000),
            case("etl::main", "replication::flaky", TestStatus::Passed, 1),
            case("xtask::bin/xtask", "a&b", TestStatus::Passed, 0),
        ]
    );
}

#[test]
fn junit_rejects_malformed_reports() {
    for xml in [
        r#"<testsuites><testcase name="a" classname="b" time="1">"#,
        r#"<testsuites><testcase name="a" classname="b"/></testsuites>"#,
        r#"<testsuites><testcase name="a" classname="b" time="-1"/></testsuites>"#,
        r#"<testsuites><testcase name="a" classname="b" time="NaN"/></testsuites>"#,
        r#"<testsuites><testcase name="a" classname="b" time="1e12"/></testsuites>"#,
        r#"<testsuites><testcase name="a" classname="b" time="1"/><testcase name="a" classname="b" time="2"/></testsuites>"#,
        r#"<testsuites><testcase name="a" classname="b" time="1"></testsuites>"#,
        r#"<testsuites><testcase name="a&bogus;" classname="b" time="1"/></testsuites>"#,
    ] {
        assert!(parse_junit(xml).is_err(), "{xml}");
    }
}

#[test]
fn property_budget_is_unset_or_a_whole_number_of_seconds() {
    assert_eq!(parse_property_budget(None).unwrap(), None);
    assert_eq!(parse_property_budget(Some("30")).unwrap(), Some(30));
    assert_eq!(parse_property_budget(Some("4294967295")).unwrap(), Some(u32::MAX));

    for value in ["", "abc", "-1", "1.5", " 30", "4294967296"] {
        assert!(parse_property_budget(Some(value)).is_err(), "{value:?}");
    }
}
