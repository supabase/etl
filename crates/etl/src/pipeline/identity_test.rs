use crate::pipeline::PipelineId;

#[test]
fn string_identity_is_preserved() {
    for value in ["150", "00150", "03dg2o5teb2eucxr9ggh3uie6", "pipeline-example"] {
        let id: PipelineId = value.parse().unwrap();
        assert_eq!(id.as_str(), value);
        let json = serde_json::json!(value);
        assert_eq!(serde_json::from_value::<PipelineId>(json.clone()).unwrap(), id);
        assert_eq!(serde_json::to_value(&id).unwrap(), json);
    }
    assert!(serde_json::from_str::<PipelineId>("150").is_err());
}
