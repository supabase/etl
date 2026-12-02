use etl::schema::{TableId, TableName};

use crate::{snowflake::view::CompanionView, table_name::try_stringify_table_name};

#[test]
fn companion_names_do_not_collide_with_encoded_source_names() {
    let view = CompanionView::new("150".into(), TableId::new(42), "PUBLIC_USERS");
    assert_eq!(view.owner, "supabase-etl:view:v1:[150,42,\"PUBLIC_USERS\"]:");
    let long = format!("a{}b", "_".repeat(61));
    let parts = [
        "public",
        "users",
        "users_current",
        "users_current_pending",
        "_users",
        "users_",
        "_",
        "A_B",
        "current",
        "schéma",
        "用户",
        &long,
    ];
    let raw = parts
        .iter()
        .flat_map(|schema| {
            parts.iter().map(move |table| {
                try_stringify_table_name(&TableName::new((*schema).into(), (*table).into()))
                    .ok()
                    .map(|name| name.to_uppercase())
            })
        })
        .flatten()
        .collect::<std::collections::HashSet<_>>();
    for length in [239, 240] {
        let name = "é".repeat(length);
        let view = CompanionView::new("1".into(), TableId::new(1), &name);
        assert_eq!(view.name.starts_with("_ETL_"), length == 240);
        assert!(view.pending.chars().count() <= 255);
    }
    let mut views = std::collections::HashSet::new();
    for name in &raw {
        let view = CompanionView::new("1".into(), TableId::new(1), name);
        assert!(view.pending.chars().count() <= 255);
        assert!(!raw.contains(&view.name));
        assert!(!raw.contains(&view.pending));
        assert!(views.insert(view.name));
        assert!(views.insert(view.pending));
    }
}
