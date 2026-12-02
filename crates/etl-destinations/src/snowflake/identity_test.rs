use crate::snowflake::identity::legacy_compatible_pipeline_id;

#[test]
fn compatibility_preserves_numeric_encoding_without_aliasing_strings() {
    for (id, expected) in [
        ("150", serde_json::json!(150)),
        ("18446744073709551615", serde_json::json!(u64::MAX)),
        ("00150", serde_json::json!("00150")),
        ("18446744073709551616", serde_json::json!("18446744073709551616")),
        ("03dg2o5teb2eucxr9ggh3uie6", serde_json::json!("03dg2o5teb2eucxr9ggh3uie6")),
    ] {
        assert_eq!(serde_json::to_value(legacy_compatible_pipeline_id(id)).unwrap(), expected);
    }
}
