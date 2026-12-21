//! Offline comparison of parsed JSON for COPY and CDC.

mod measure;

use std::{
    fmt::Display,
    io::{self, Write},
};

use etl::data::Json;
use serde_json::Value;

use crate::json_values::measure::{compare, compare_with_writer};

/// Format a value through its display implementation.
fn display(output: &mut Vec<u8>, value: &impl Display) -> io::Result<()> {
    write!(output, "{value}")
}

/// Synthetic batches with distinct values and recurring keys.
fn fixtures() -> Vec<(&'static str, Vec<String>)> {
    let orders = (0..4096)
        .map(|i| {
            let items = r#"[{"qty": 2, "price": 13.99}, {"qty": 1, "price": 5.25}]"#;
            let customer = format!(r#"{{"name": "buyer-{i}", "city": "London"}}"#);

            format!(
                r#"{{"id": {i}, "sku": "ABC-{i}", "paid": true, "items": {items}, "customer": {customer}}}"#
            )
        })
        .collect();

    let metadata = (0..8192)
        .map(|i| format!(r#"{{"id": {i}, "type": "document", "active": true}}"#))
        .collect();

    let numbers = (0..512)
        .map(|i| {
            let values = (0..128).map(|j| format!("{i}.{j:04}")).collect::<Vec<_>>();

            format!("[{}]", values.join(", "))
        })
        .collect();

    let documents = (0..512)
        .map(|i| format!(r#"{{"id": {i}, "text": "{}"}}"#, format!("body-{i:04} ").repeat(400)))
        .collect();

    let wide = (0..256)
        .map(|i| {
            let fields = (0..64)
                .rev()
                .map(|j| format!(r#""long_metadata_attribute_{j:02}": {i}"#))
                .collect::<Vec<_>>();

            format!("{{{}}}", fields.join(", "))
        })
        .collect();

    let repeated = (0..256)
        .map(|i| {
            let items = (0..32)
                .map(|j| format!(r#"{{"id": {j}, "name": "item-{i}", "ok": true}}"#))
                .collect::<Vec<_>>();

            format!("[{}]", items.join(", "))
        })
        .collect();

    let escaped = (0..2048)
        .map(|i| {
            let note = r#"line\n\t\u00e9 \ud83d\ude80 \"abc\""#;
            let types = r#"[null, true, {"id": 123456789012345678901234567890}]"#;

            format!(r#"{{"id": {i}, "note": "{note}", "types": {types}}}"#)
        })
        .collect();

    let duplicates = (0..256)
        .map(|i| format!(r#"{{"id": {i}, "note": "{}", "n\u006fte": "latest"}}"#, "x".repeat(4096)))
        .collect();

    let large = (0..32)
        .map(|i| format!(r#"{{"id": {i}, "body": "{}"}}"#, format!("body-{i:04} ").repeat(8192)))
        .collect();

    vec![
        ("metadata", metadata),
        ("orders", orders),
        ("decimals", numbers),
        ("documents", documents),
        ("wide", wide),
        ("repeated", repeated),
        ("escaped", escaped),
        ("duplicates", duplicates),
        ("large", large),
    ]
}

/// Compares the two JSON representations on synthetic batches.
///
/// # Errors
///
/// Returns an error if allocation counters, parsing or serialization fail.
pub fn main() -> anyhow::Result<()> {
    println!(
        "fixture     representation    parse ns    encode ns    drop ns    total ns    allocated \
         B    retained B    cold B   bytes match"
    );

    for (name, inputs) in fixtures() {
        compare(name, "serde-embedded", &inputs, str::parse::<Value>)?;
        compare(name, "etl-embedded", &inputs, str::parse::<Json>)?;
        compare_with_writer(name, "serde-display", &inputs, str::parse::<Value>, display)?;
        compare_with_writer(name, "etl-display", &inputs, str::parse::<Json>, display)?;
        compare_with_writer(name, "etl-compact", &inputs, str::parse::<Json>, |output, value| {
            value.write_compact(output)
        })?;
    }

    Ok(())
}
