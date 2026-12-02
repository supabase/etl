use serde::Deserialize;

use crate::shared::{DuckLakeTableName, Validate, validate_ducklake_table_namespace};

/// Namespace validation preserves flat layouts and literal identifier
/// contents.
#[test]
fn namespace_validation_preserves_flat_and_canonical_names() {
    for namespace in [None, Some("projecta"), Some("project_123"), Some("quoted.\"名")] {
        validate_ducklake_table_namespace(namespace).unwrap();
        let table =
            DuckLakeTableName::new("Public", "Orders").with_namespace(namespace.map(str::to_owned));
        table.validate().unwrap();
        assert_eq!(table.namespace(), namespace);
    }
}

/// Case variants cannot select the same DuckLake schema with distinct
/// replay keys.
#[test]
fn namespace_validation_rejects_noncanonical_case() {
    for namespace in ["ProjectA", "projectA", "PROJECTA", "quoted.\"A名"] {
        let error = validate_ducklake_table_namespace(Some(namespace)).unwrap_err();
        assert!(error.to_string().contains("lowercase ASCII"));
        let table =
            DuckLakeTableName::new("public", "orders").with_namespace(Some(namespace.to_owned()));
        assert!(table.validate().is_err());
        assert_eq!(table.namespace(), Some(namespace));
    }
}

/// Empty and NUL-containing namespaces remain invalid.
#[test]
fn namespace_validation_rejects_empty_and_nul() {
    for namespace in ["", "project\0a"] {
        assert!(validate_ducklake_table_namespace(Some(namespace)).is_err());
    }
}

/// Matches the permissive metadata parser in pre-namespace binaries.
#[derive(Debug, Deserialize, PartialEq)]
struct LegacyDuckLakeTableName {
    schema: String,
    table: String,
}

#[test]
fn legacy_metadata_and_replay_keys_are_unchanged() {
    let table: DuckLakeTableName =
        serde_json::from_str(r#"{"schema":"public","table":"orders"}"#).unwrap();
    assert_eq!(table.namespace(), None);
    assert_eq!(table.id(), "public.orders");
    assert_eq!(serde_json::to_string(&table).unwrap(), r#"{"schema":"public","table":"orders"}"#);
    assert_eq!(
        serde_json::from_str::<LegacyDuckLakeTableName>(&serde_json::to_string(&table).unwrap())
            .unwrap(),
        LegacyDuckLakeTableName { schema: "public".into(), table: "orders".into() }
    );
}

#[test]
fn namespaced_metadata_is_rejected_by_pre_namespace_binaries() {
    for namespace in ["project_a", "project_b", "quoted.\"名"] {
        let table =
            DuckLakeTableName::new("public", "orders").with_namespace(Some(namespace.into()));
        let metadata = serde_json::to_string(&table).unwrap();
        assert!(serde_json::from_str::<LegacyDuckLakeTableName>(&metadata).is_err());
        assert_eq!(serde_json::from_str::<DuckLakeTableName>(&metadata).unwrap(), table);
    }
}

#[test]
fn malformed_namespaced_metadata_cannot_fall_back_to_flat_layout() {
    for metadata in [
        r#"{"namespaced":["project_a","public"]}"#,
        r#"{"namespaced":["project_a","public","orders","extra"]}"#,
        r#"{"namespaced":null,"schema":"public","table":"orders"}"#,
        r#"{"namespace":"project_a","schema":"public","table":"orders"}"#,
    ] {
        assert!(serde_json::from_str::<DuckLakeTableName>(metadata).is_err());
    }
}

#[test]
fn namespaced_keys_distinguish_projects_and_identifier_boundaries() {
    let a = DuckLakeTableName::new("public", "orders").with_namespace(Some("project_a".into()));
    let b = DuckLakeTableName::new("public", "orders").with_namespace(Some("project_b".into()));
    assert_ne!(a.id(), b.id());
    let dotted = DuckLakeTableName::new("a.b", "c").with_namespace(Some("project_a".into()));
    let other = DuckLakeTableName::new("a", "b.c").with_namespace(Some("project_a".into()));
    assert_ne!(dotted.id(), other.id());
    // This legacy name would collide with an unescaped length-prefixed key.
    let legacy = DuckLakeTableName::new("v2:9:project_a3:a", "b1:c");
    assert_ne!(dotted.id(), legacy.id());
    for table in [&a, &b, &dotted, &other] {
        assert!(!table.id().contains('.'));
        assert!(!DuckLakeTableName::replay_key_matches_namespace(&table.id(), None));
    }
    assert!(DuckLakeTableName::replay_key_matches_namespace(&a.id(), Some("project_a")));
    assert!(!DuckLakeTableName::replay_key_matches_namespace(&b.id(), Some("project_a")));
    assert!(DuckLakeTableName::replay_key_matches_namespace(&legacy.id(), None));
    assert!(!DuckLakeTableName::replay_key_matches_namespace(&legacy.id(), Some("project_a")));
    assert_eq!(
        serde_json::from_str::<DuckLakeTableName>(&serde_json::to_string(&a).unwrap()).unwrap(),
        a
    );
    assert_eq!(dotted.schema_path(), "\"project_a\".\"a.b\"");
}

#[test]
fn metric_label_is_readable_and_leaves_id_unchanged() {
    let legacy = DuckLakeTableName::new("public", "orders");
    assert_eq!(legacy.metric_label(), "public.orders");
    assert_eq!(legacy.metric_label(), legacy.id());

    let namespaced =
        DuckLakeTableName::new("public", "orders").with_namespace(Some("project_a".into()));
    assert_eq!(namespaced.metric_label(), "project_a.public.orders");
    assert!(namespaced.id().starts_with("v2:"));
    assert_ne!(namespaced.id(), namespaced.metric_label());

    let literal = DuckLakeTableName::new("a.b:c", "d\"e").with_namespace(Some("p.q\"r:s".into()));
    assert_eq!(literal.metric_label(), "p.q\"r:s.a.b:c.d\"e");
}
