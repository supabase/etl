//! Owned storage, size accounting and document lifetime.

use etl_json::Json;
use serde_json::Value;

#[test]
fn heap_estimate_counts_only_owned_storage() {
    let document: Json = r#"{"a":[1,true,"text",123456789012345678901234567890]}"#.parse().unwrap();

    // The pair, four array elements and root use seven eight-byte slots.
    // Only the string and exact number need separate text storage.
    let text_bytes = "text".len() + "123456789012345678901234567890".len();

    assert_eq!(document.heap_bytes(), 7 * 8 + text_bytes);
    assert_eq!("null".parse::<Json>().unwrap().heap_bytes(), 0);
}

#[test]
fn scalar_roots_and_empty_containers_need_no_node_buffer() {
    for input in ["true", "false", "null", "0", "-42", "[]", "{}"] {
        let doc: Json = input.parse().unwrap();

        assert_eq!(doc.heap_bytes(), 0);
        assert_eq!(doc, format!(" {input} ").parse().unwrap());
        assert_eq!(doc.to_string(), input);
        assert_eq!(serde_json::to_string(&doc).unwrap(), input);
    }

    for (input, expected, bytes) in [
        (r#""雪""#, r#""雪""#, 3),
        ("-0", "-0", 2),
        ("3.1415000", "3.1415000", 9),
        ("1E309", "1e+309", 6),
    ] {
        let doc: Json = input.parse().unwrap();

        assert_eq!(doc.heap_bytes(), bytes);
        assert_eq!(doc.to_string(), expected);
    }
}

#[test]
fn multibyte_keys_cross_the_inline_boundary_without_changing_order_or_equality() {
    let short = "雪雪";
    let long = "雪雪a";
    let inline: Json = format!(r#"{{"{short}":0}}"#).parse().unwrap();
    let stored: Json = format!(r#"{{"{long}":0}}"#).parse().unwrap();

    // Adding one byte makes the entire UTF-8 key move to the text buffer.
    assert_eq!(stored.heap_bytes(), inline.heap_bytes() + long.len());

    let input = format!(r#"{{"{long}":"first","{short}":"second"}}"#);
    let sorted = format!(r#"{{"{short}":"second","{long}":"first"}}"#);
    let document: Json = input.parse().unwrap();

    assert_eq!(document, sorted.parse().unwrap());
    assert_eq!(document.to_string(), sorted);
    assert_eq!(serde_json::to_string(&document).unwrap(), sorted);
}

#[test]
fn long_ranges_do_not_truncate_or_alias_other_nodes() {
    let indirect = usize::from(u16::MAX);

    for n in [indirect - 1, indirect, indirect + 1] {
        let text = "a".repeat(n);
        let array = format!("[{}0]", "0,".repeat(n - 1));
        let input = format!(
            r#"{{"z":"雪","{text}":["{text}",{array},{text_number}],"a":true}}"#,
            text_number = "9".repeat(n)
        );
        let expected = format!(
            r#"{{"a":true,"{text}":["{text}",{array},{number}],"z":"雪"}}"#,
            number = "9".repeat(n)
        );

        let document: Json = input.parse().unwrap();

        assert_eq!(document.to_string(), expected);
        assert_eq!(serde_json::to_string(&document).unwrap(), expected);
        assert_eq!(document, expected.parse().unwrap());
    }
}

#[test]
fn full_width_object_bounds_keep_key_value_pairs_aligned() {
    // Two slots per entry push the object past the inline range length.
    let count = usize::from(u16::MAX) / 2 + 1;
    let entries = (0..count).map(|i| format!(r#""k{i}":{i}"#)).collect::<Vec<_>>();
    let input = format!("{{{}}}", entries.join(","));
    let expected: Value = input.parse().unwrap();

    let doc: Json = input.parse().unwrap();

    assert_eq!(doc.to_string(), expected.to_string());
    assert_eq!(serde_json::to_string(&doc).unwrap(), expected.to_string());
}

#[test]
fn discarded_values_are_validated_and_released() {
    let huge = "x".repeat(128 * 1024);

    for extra in ["", r#""b":true,"#] {
        let text = format!(r#"{{"a":["{huge}"],{extra}"\u0061":1}}"#);
        let document: Json = text.parse().unwrap();
        let surviving = format!(r#"{{{extra}"a":1}}"#);
        let expected: Json = surviving.parse().unwrap();

        assert_eq!(document, expected);
        assert_eq!(document.heap_bytes(), expected.heap_bytes());

        let malformed = text.replace(&huge, r#"\ud800"#);
        assert!(malformed.parse::<Json>().is_err());
    }
}

#[test]
fn cyclic_overwrites_preserve_only_surviving_subtrees() {
    let repeated = "a".repeat(4096);
    let entries =
        (0..100).map(|i| format!(r#""k{}":[{i},"{repeated}{i:02}"]"#, i % 17)).collect::<Vec<_>>();
    let object = format!("{{{}}}", entries.join(","));

    // The nested object has to preserve earlier nodes and text when it
    // reclaims overwritten fields.
    for input in [&object, &format!(r#"[["left"],{object},"right"]"#)] {
        let expected: Value = input.parse().unwrap();
        let doc: Json = input.parse().unwrap();

        assert_eq!(doc.to_string(), expected.to_string());
        assert_eq!(doc.heap_bytes(), Json::from(expected).heap_bytes());
    }
}

#[test]
fn nested_objects_keep_the_last_values_across_duplicate_checks() {
    // Alternate two keys across several checks. Each child has enough
    // fields to trigger a check of its own if it counts its parent's bytes.
    let fields = (0..4096)
        .map(|i| format!(r#""{}":{{"a":{i},"b":1,"c":2,"d":3}}"#, i % 2))
        .collect::<Vec<_>>();
    let input = format!("{{{}}}", fields.join(","));
    let expected: Json =
        r#"{"0":{"a":4094,"b":1,"c":2,"d":3},"1":{"a":4095,"b":1,"c":2,"d":3}}"#.parse().unwrap();

    let document: Json = input.parse().unwrap();

    assert_eq!(document, expected);
    assert_eq!(document.heap_bytes(), expected.heap_bytes());
}

#[test]
fn discarding_a_field_preserves_compaction_of_earlier_siblings() {
    let child = r#"{"a":"discarded","b":1,"a":2}"#;
    let input = format!(r#"{{"left":{child},"right":{child},"right":0}}"#);
    let expected: Json = r#"{"left":{"a":2,"b":1},"right":0}"#.parse().unwrap();

    let document: Json = input.parse().unwrap();

    assert_eq!(document, expected);
    assert_eq!(document.heap_bytes(), expected.heap_bytes());
}

#[test]
fn documents_outlive_the_input_and_parser_scratch() {
    let input = String::from(r#"{"a":[1,true,"text"]}"#);
    let document: Json = input.parse().unwrap();
    drop(input);

    assert!(r#"{"a":[1,2,"b"#.parse::<Json>().is_err());
    let other: Json = r#"{"b":2}"#.parse().unwrap();

    assert_eq!(document.to_string(), r#"{"a":[1,true,"text"]}"#);
    assert_eq!(other.to_string(), r#"{"b":2}"#);
}

#[test]
fn debug_output_omits_document_contents() {
    let document: Json = r#"{"example_key":"example_value"}"#.parse().unwrap();
    let debug = format!("{document:?}");

    assert!(debug.contains("heap_bytes"));
    assert!(!debug.contains("example_key"));
    assert!(!debug.contains("example_value"));
}

#[test]
fn compaction_rebases_empty_values_and_long_ranges() {
    let large = "x".repeat(usize::from(u16::MAX));
    let input = format!(r#"{{"a":["{large}","gone",1,2,3,4,5],"b":["",[],{{}},"{large}"],"a":0}}"#);
    let expected = format!(r#"{{"a":0,"b":["",[],{{}},"{large}"]}}"#);

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), expected);
    assert_eq!(document.heap_bytes(), expected.parse::<Json>().unwrap().heap_bytes());
}

#[test]
fn repeated_strings_keep_batch_size_estimates_proportional_to_output() {
    let item = format!(r#""{}""#, "x".repeat(64 * 1024));
    let input = format!("[{}]", [item.as_str(); 16].join(","));

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), input);
    assert!(document.heap_bytes() >= input.len() / 2);
    assert!(document.heap_bytes() < input.len());
}

#[test]
fn large_documents_share_strings_and_verify_matches_after_overwrites() {
    let padding = "x".repeat(128 * 1024);
    let repeated = "abc".repeat(1024);
    let different = "abd".repeat(1024);
    let input = format!(
        r#"["{padding}",{{"a":"{repeated}","a":"{different}"}},"{repeated}","{repeated}"]"#
    );
    let expected = format!(r#"["{padding}",{{"a":"{different}"}},"{repeated}","{repeated}"]"#);

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), expected);
    assert_eq!(serde_json::to_string(&document).unwrap(), expected);
    assert!(document.heap_bytes() < padding.len() + different.len() + repeated.len() * 2);
}
