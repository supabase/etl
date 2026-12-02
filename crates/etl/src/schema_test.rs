use super::*;

fn create_test_table_schema() -> TableSchema {
    TableSchema::new(
        TableId::new(123),
        TableName::new("public".to_owned(), "test_table".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("age".to_owned(), Type::INT4, -1, 3, true),
        ],
    )
}
#[test]
fn replication_mask_try_build_all_columns_replicated() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> =
        ["id", "name", "age"].into_iter().map(String::from).collect();

    let mask = ReplicationMask::try_build(&schema, &replicated_columns).unwrap();

    assert_eq!(mask.as_slice(), &[1, 1, 1]);
}

#[test]
fn replication_mask_try_build_partial_columns_replicated() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> = ["id", "age"].into_iter().map(String::from).collect();

    let mask = ReplicationMask::try_build(&schema, &replicated_columns).unwrap();

    assert_eq!(mask.as_slice(), &[1, 0, 1]);
}

#[test]
fn replication_mask_try_build_no_columns_replicated() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> = HashSet::new();

    let mask = ReplicationMask::try_build(&schema, &replicated_columns).unwrap();

    assert_eq!(mask.as_slice(), &[0, 0, 0]);
}

#[test]
fn replication_mask_try_build_unknown_column_error() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> =
        ["id", "unknown_column"].into_iter().map(String::from).collect();

    let result = ReplicationMask::try_build(&schema, &replicated_columns);

    assert!(result.is_err());
    let err = result.unwrap_err();
    match err {
        SchemaError::UnknownReplicatedColumns(columns) => {
            assert_eq!(columns, vec!["unknown_column".to_owned()]);
        }
        _ => panic!("expected UnknownReplicatedColumns error"),
    }
}

#[test]
fn replication_mask_try_build_multiple_unknown_columns_error() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> =
        ["id", "foo", "bar"].into_iter().map(String::from).collect();

    let result = ReplicationMask::try_build(&schema, &replicated_columns);

    assert!(result.is_err());
    let err = result.unwrap_err();
    match err {
        SchemaError::UnknownReplicatedColumns(mut columns) => {
            columns.sort();
            assert_eq!(columns, vec!["bar".to_owned(), "foo".to_owned()]);
        }
        _ => panic!("expected UnknownReplicatedColumns error"),
    }
}

#[test]
fn replication_mask_build_or_all_success() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> = ["id", "age"].into_iter().map(String::from).collect();

    let mask = ReplicationMask::build_or_all(&schema, &replicated_columns);

    assert_eq!(mask.as_slice(), &[1, 0, 1]);
}

#[test]
fn replication_mask_build_or_all_falls_back_to_all() {
    let schema = create_test_table_schema();
    let replicated_columns: HashSet<String> =
        ["id", "unknown_column"].into_iter().map(String::from).collect();

    let mask = ReplicationMask::build_or_all(&schema, &replicated_columns);

    // Falls back to all columns being replicated.
    assert_eq!(mask.as_slice(), &[1, 1, 1]);
}

#[test]
fn replication_mask_all() {
    let schema = create_test_table_schema();
    let mask = ReplicationMask::all(&schema);

    assert_eq!(mask.as_slice(), &[1, 1, 1]);
}

fn create_replicated_schema(columns: Vec<ColumnSchema>) -> ReplicatedTableSchema {
    let column_names: HashSet<String> = columns.iter().map(|c| c.name.clone()).collect();
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(123),
        TableName::new("public".to_owned(), "test_table".to_owned()),
        columns,
    ));
    let mask = ReplicationMask::build(&table_schema, &column_names);
    ReplicatedTableSchema::from_mask(table_schema, mask)
}

fn text_column(name: &str, ordinal_position: i32) -> ColumnSchema {
    ColumnSchema::new(name.to_owned(), Type::TEXT, -1, ordinal_position, true)
}

fn plan_schema_change(
    before_schema: &ReplicatedTableSchema,
    after_schema: &ReplicatedTableSchema,
    column_name_mapping: ColumnNameMapping,
) -> SchemaPlan {
    before_schema.plan_schema_change(after_schema, column_name_mapping).unwrap()
}

fn operation_names(plan: &SchemaPlan) -> Vec<String> {
    plan.ordered_operations()
        .iter()
        .map(|operation| match operation {
            SchemaOperation::DropColumn { before_column_schema, .. } => {
                format!("drop:{}", before_column_schema.name)
            }
            SchemaOperation::AddColumn { after_column_schema, .. } => {
                format!("add:{}", after_column_schema.name)
            }
            SchemaOperation::AlterColumn { alteration } => {
                let before = alteration.before_column_schema();
                let after = alteration.after_column_schema();
                match alteration.kind() {
                    ColumnAlterationKind::Rename => {
                        format!("rename:{}->{}", before.name, after.name)
                    }
                    ColumnAlterationKind::Type => {
                        format!("modify-type:{}", before.name)
                    }
                    ColumnAlterationKind::Nullability => {
                        format!("modify-nullability:{}", before.name)
                    }
                    ColumnAlterationKind::Default => {
                        format!("modify-default:{}", before.name)
                    }
                }
            }
        })
        .collect()
}

fn assert_operations_converge(
    before_schema: &ReplicatedTableSchema,
    after_schema: &ReplicatedTableSchema,
) {
    assert_operations_converge_with_mapping(
        before_schema,
        after_schema,
        ColumnNameMapping::Identity,
    );
}

fn assert_operations_converge_with_mapping(
    before_schema: &ReplicatedTableSchema,
    after_schema: &ReplicatedTableSchema,
    column_name_mapping: ColumnNameMapping,
) {
    let plan = plan_schema_change(before_schema, after_schema, column_name_mapping);
    let mut columns_by_ordinal: BTreeMap<i32, ColumnSchema> = before_schema
        .destination_column_schemas(column_name_mapping)
        .map(|column| (column.ordinal_position, column))
        .collect();
    let mut occupied_names: HashMap<String, i32> = before_schema
        .destination_column_schemas(column_name_mapping)
        .map(|column| (column.name, column.ordinal_position))
        .collect();

    for operation in plan.ordered_operations() {
        match operation {
            SchemaOperation::DropColumn { before_column_schema, .. } => {
                assert_eq!(
                    columns_by_ordinal.remove(&before_column_schema.ordinal_position),
                    Some(before_column_schema.clone())
                );
                assert_eq!(
                    occupied_names.remove(&before_column_schema.name),
                    Some(before_column_schema.ordinal_position)
                );
            }
            SchemaOperation::AddColumn { after_column_schema, .. } => {
                assert_eq!(
                    columns_by_ordinal
                        .insert(after_column_schema.ordinal_position, after_column_schema.clone()),
                    None
                );
                assert_eq!(
                    occupied_names.insert(
                        after_column_schema.name.clone(),
                        after_column_schema.ordinal_position,
                    ),
                    None
                );
            }
            SchemaOperation::AlterColumn { alteration } => {
                let before = alteration.before_column_schema();
                let after = alteration.after_column_schema();
                assert_eq!(columns_by_ordinal.get(&before.ordinal_position), Some(before));

                if alteration.kind() == ColumnAlterationKind::Rename {
                    assert_eq!(occupied_names.remove(&before.name), Some(before.ordinal_position));
                    assert_eq!(
                        occupied_names.insert(after.name.clone(), after.ordinal_position),
                        None
                    );
                }
                columns_by_ordinal.insert(after.ordinal_position, after.clone());
            }
        }
    }

    let expected: BTreeMap<i32, ColumnSchema> = after_schema
        .destination_column_schemas(column_name_mapping)
        .map(|column| (column.ordinal_position, column))
        .collect();
    assert_eq!(columns_by_ordinal, expected);
}

fn permutations(values: &mut [String], start: usize, output: &mut Vec<Vec<String>>) {
    if start == values.len() {
        output.push(values.to_vec());
        return;
    }

    for index in start..values.len() {
        values.swap(start, index);
        permutations(values, start + 1, output);
        values.swap(start, index);
    }
}

fn partial_permutations(
    values: &mut [String],
    start: usize,
    length: usize,
    output: &mut Vec<Vec<String>>,
) {
    if start == length {
        output.push(values[..length].to_vec());
        return;
    }

    for index in start..values.len() {
        values.swap(start, index);
        partial_permutations(values, start + 1, length, output);
        values.swap(start, index);
    }
}

#[test]
fn identity_type_primary_key() {
    let schema = Arc::new(create_test_table_schema());
    let replication_mask = ReplicationMask::all(&schema);
    let replicated_table_schema = ReplicatedTableSchema::from_mask(schema, replication_mask);

    assert_eq!(replicated_table_schema.identity_type(), IdentityType::PrimaryKey);
}

#[test]
fn identity_type_alternative_key() {
    let schema = Arc::new(create_test_table_schema());
    let replication_mask = ReplicationMask::all(&schema);
    let identity_mask = IdentityMask::from_bytes(vec![0, 1, 1]);
    let replicated_table_schema =
        ReplicatedTableSchema::from_masks(schema, replication_mask, identity_mask);

    assert_eq!(replicated_table_schema.identity_type(), IdentityType::AlternativeKey);
}

#[test]
fn identity_type_full() {
    let schema = Arc::new(create_test_table_schema());
    let replication_mask = ReplicationMask::all(&schema);
    let identity_mask = IdentityMask::from_bytes(vec![1, 1, 1]);
    let replicated_table_schema =
        ReplicatedTableSchema::from_masks(schema, replication_mask, identity_mask);

    assert_eq!(replicated_table_schema.identity_type(), IdentityType::Full);
}

#[test]
fn identity_type_missing() {
    let schema = Arc::new(create_test_table_schema());
    let replication_mask = ReplicationMask::all(&schema);
    let identity_mask = IdentityMask::from_bytes(vec![0, 0, 0]);
    let replicated_table_schema =
        ReplicatedTableSchema::from_masks(schema, replication_mask, identity_mask);

    assert_eq!(replicated_table_schema.identity_type(), IdentityType::Missing);
}

#[test]
fn partial_update_columns_are_replicated_toastable_non_identity_columns() {
    let schema = Arc::new(create_test_table_schema());
    let column_names = |replicated_table_schema: &ReplicatedTableSchema| {
        replicated_table_schema
            .partial_update_column_schemas()
            .map(|column_schema| column_schema.name.clone())
            .collect::<Vec<_>>()
    };

    // The primary key is the identity, so only the TOASTable `name`
    // column can be omitted; fixed-width `age` never can.
    let primary_key =
        ReplicatedTableSchema::from_mask(Arc::clone(&schema), ReplicationMask::all(&schema));
    assert_eq!(column_names(&primary_key), ["name"]);

    let full = ReplicatedTableSchema::from_masks(
        Arc::clone(&schema),
        ReplicationMask::all(&schema),
        IdentityMask::from_bytes(vec![1, 1, 1]),
    );
    assert!(column_names(&full).is_empty());

    let without_name = ReplicatedTableSchema::from_mask(
        Arc::clone(&schema),
        ReplicationMask::from_bytes(vec![1, 0, 1]),
    );
    assert!(column_names(&without_name).is_empty());
}

#[test]
fn all_primary_key_columns_replicated_returns_true_for_complete_primary_key() {
    let schema = Arc::new(create_test_table_schema());
    let replication_mask = ReplicationMask::all(&schema);
    let replicated_table_schema = ReplicatedTableSchema::from_mask(schema, replication_mask);

    assert!(replicated_table_schema.all_primary_key_columns_replicated());
    assert_eq!(replicated_table_schema.unreplicated_primary_key_column_schemas().count(), 0);
}

#[test]
fn all_primary_key_columns_replicated_returns_false_for_partial_primary_key() {
    let schema = Arc::new(TableSchema::new(
        TableId::new(123),
        TableName::new("public".to_owned(), "test_table".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 2, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 3, true),
        ],
    ));
    let replication_mask = ReplicationMask::from_bytes(vec![0, 1, 1]);
    let identity_mask = IdentityMask::from_bytes(vec![0, 1, 0]);
    let replicated_table_schema =
        ReplicatedTableSchema::from_masks(schema, replication_mask, identity_mask);

    let omitted_columns = replicated_table_schema
        .unreplicated_primary_key_column_schemas()
        .map(|column_schema| column_schema.name.as_str())
        .collect::<Vec<_>>();

    assert!(!replicated_table_schema.all_primary_key_columns_replicated());
    assert_eq!(omitted_columns, ["tenant_id"]);
}

#[test]
fn schema_diff_no_changes() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(diff.is_empty());
    assert!(diff.added_columns.is_empty());
    assert!(diff.dropped_columns.is_empty());
    assert!(diff.altered_columns.is_empty());
}

#[test]
fn schema_diff_column_added() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());
    assert_eq!(diff.added_columns.len(), 1);
    assert_eq!(diff.added_columns[0].after_column_schema.name, "email");
    assert_eq!(diff.added_columns[0].after_column_schema.ordinal_position, 3);
    assert_eq!(diff.added_columns[0].reason, ColumnPresenceChangeReason::TableSchema);
    assert!(diff.dropped_columns.is_empty());
    assert!(diff.altered_columns.is_empty());
}

#[test]
fn schema_diff_column_dropped() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ColumnSchema::new("age".to_owned(), Type::INT4, -1, 3, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());
    assert!(diff.added_columns.is_empty());
    assert_eq!(diff.dropped_columns.len(), 1);
    assert_eq!(diff.dropped_columns[0].before_column_schema.name, "age");
    assert_eq!(diff.dropped_columns[0].before_column_schema.ordinal_position, 3);
    assert_eq!(diff.dropped_columns[0].reason, ColumnPresenceChangeReason::TableSchema);
    assert!(diff.altered_columns.is_empty());
}

#[test]
fn schema_diff_classifies_publication_mask_addition_and_drop() {
    let table_schema = Arc::new(create_test_table_schema());
    let without_age = ReplicatedTableSchema::from_mask(
        Arc::clone(&table_schema),
        ReplicationMask::from_bytes(vec![1, 1, 0]),
    );
    let with_age =
        ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(vec![1, 1, 1]));

    let addition = without_age.diff(&with_age);
    assert_eq!(addition.added_columns.len(), 1);
    assert_eq!(addition.added_columns[0].after_column_schema.name, "age");
    assert_eq!(addition.added_columns[0].reason, ColumnPresenceChangeReason::ReplicationMask);
    assert!(addition.dropped_columns.is_empty());
    assert_eq!(
        without_age
            .plan_schema_change(&with_age, ColumnNameMapping::Identity)
            .unwrap()
            .ordered_operations(),
        &[SchemaOperation::AddColumn {
            after_column_schema: create_test_table_schema().column_schemas[2].clone(),
            reason: ColumnPresenceChangeReason::ReplicationMask,
        }]
    );

    let removal = with_age.diff(&without_age);
    assert_eq!(removal.dropped_columns.len(), 1);
    assert_eq!(removal.dropped_columns[0].before_column_schema.name, "age");
    assert_eq!(removal.dropped_columns[0].reason, ColumnPresenceChangeReason::ReplicationMask);
    assert!(removal.added_columns.is_empty());
    assert_eq!(
        with_age
            .plan_schema_change(&without_age, ColumnNameMapping::Identity)
            .unwrap()
            .ordered_operations(),
        &[SchemaOperation::DropColumn {
            before_column_schema: create_test_table_schema().column_schemas[2].clone(),
            reason: ColumnPresenceChangeReason::ReplicationMask,
        }]
    );
}

#[test]
fn schema_diff_column_renamed() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("full_name".to_owned(), Type::TEXT, -1, 2, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());
    assert!(diff.added_columns.is_empty());
    assert!(diff.dropped_columns.is_empty());
    assert_eq!(diff.altered_columns.len(), 1);
    let change = &diff.altered_columns[0];
    assert_eq!(change.before_column_schema().ordinal_position, 2);
    assert_eq!(change.before_column_schema().name, "name");
    assert_eq!(change.after_column_schema().name, "full_name");
    assert!(change.name_changed());
    assert!(!change.data_type_changed());
    assert!(!change.nullability_changed());
    assert!(!change.default_changed());
}

#[test]
fn schema_diff_column_default_changed() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, true)
            .with_default_expression("'pending'::text".to_owned()),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());
    assert!(diff.added_columns.is_empty());
    assert!(diff.dropped_columns.is_empty());
    assert_eq!(diff.altered_columns.len(), 1);
    let change = &diff.altered_columns[0];
    assert_eq!(change.after_column_schema().name, "status");
    assert!(change.default_changed());
    assert_eq!(change.before_column_schema().default_expression, None);
    assert_eq!(change.after_column_schema().default_expression.as_deref(), Some("'pending'::text"));
}

#[test]
fn schema_plan_emits_one_default_alteration() {
    for (before_default, after_default) in [
        (None, Some("'pending'::text")),
        (Some("'pending'::text"), None),
        (Some("'pending'::text"), Some("'queued'::text")),
    ] {
        let before_schema = create_replicated_schema(vec![
            text_column("status", 1)
                .with_default_expression_option(before_default.map(ToOwned::to_owned)),
        ]);
        let after_schema = create_replicated_schema(vec![
            text_column("status", 1)
                .with_default_expression_option(after_default.map(ToOwned::to_owned)),
        ]);

        let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

        assert_eq!(operation_names(&plan), ["modify-default:status"]);
        let [SchemaOperation::AlterColumn { alteration }] = plan.ordered_operations() else {
            panic!("expected one default alteration");
        };
        assert_eq!(alteration.kind(), ColumnAlterationKind::Default);
        assert_eq!(alteration.before_column_schema().default_expression.as_deref(), before_default);
        assert_eq!(alteration.after_column_schema().default_expression.as_deref(), after_default);
        assert_operations_converge(&before_schema, &after_schema);
    }
}

#[test]
fn schema_diff_ignores_unchanged_column_default() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, true)
            .with_default_expression("'pending'::text".to_owned()),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, true)
            .with_default_expression("'pending'::text".to_owned()),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(diff.is_empty());
}

#[test]
fn schema_diff_column_nullability_changed() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, false),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());
    assert!(diff.added_columns.is_empty());
    assert!(diff.dropped_columns.is_empty());
    assert_eq!(diff.altered_columns.len(), 1);
    let change = &diff.altered_columns[0];
    assert_eq!(change.after_column_schema().name, "email");
    assert!(change.nullability_changed());
    assert!(!change.before_column_schema().nullable);
    assert!(change.after_column_schema().nullable);
}

#[test]
fn schema_diff_records_primary_key_metadata_change() {
    let before_schema = create_replicated_schema(vec![ColumnSchema::new(
        "id".to_owned(),
        Type::INT4,
        -1,
        1,
        false,
    )]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert_eq!(diff.altered_columns.len(), 1);
    let change = &diff.altered_columns[0];
    assert!(change.primary_key_changed());
    assert!(!change.name_changed());
    assert!(!change.data_type_changed());
    assert!(!change.nullability_changed());
    assert!(!change.default_changed());
}

#[test]
fn schema_plan_emits_column_type_changes() {
    for (before_column, after_column, expected_operation_names) in [
        (
            ColumnSchema::new("value".to_owned(), Type::INT4, -1, 1, true),
            ColumnSchema::new("value".to_owned(), Type::INT8, -1, 1, true),
            vec!["modify-type:value"],
        ),
        (
            ColumnSchema::new("value".to_owned(), Type::VARCHAR, 14, 1, true),
            ColumnSchema::new("value".to_owned(), Type::VARCHAR, 24, 1, true),
            vec!["modify-type:value"],
        ),
        (
            ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 1, false)
                .with_default_expression("'pending'::text".to_owned()),
            ColumnSchema::new("state".to_owned(), Type::VARCHAR, 24, 1, true)
                .with_default_expression("'queued'::text".to_owned()),
            vec![
                "rename:status->state",
                "modify-type:state",
                "modify-nullability:state",
                "modify-default:state",
            ],
        ),
    ] {
        let before_schema = create_replicated_schema(vec![before_column.clone()]);
        let after_schema = create_replicated_schema(vec![after_column.clone()]);

        let plan =
            before_schema.plan_schema_change(&after_schema, ColumnNameMapping::Identity).unwrap();

        assert_eq!(plan.diff().altered_columns.len(), 1);
        assert!(plan.diff().altered_columns[0].data_type_changed());
        assert_eq!(operation_names(&plan), expected_operation_names);
        assert_operations_converge(&before_schema, &after_schema);
    }
}

#[test]
fn schema_plan_chains_operation_local_column_states() {
    let before_column = ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 1, false)
        .with_default_expression("'pending'::text".to_owned());
    let after_column = ColumnSchema::new("state".to_owned(), Type::VARCHAR, 24, 1, true)
        .with_default_expression("'queued'::text".to_owned());
    let before_schema = create_replicated_schema(vec![before_column.clone()]);
    let after_schema = create_replicated_schema(vec![after_column.clone()]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);
    let alterations: Vec<_> = plan
        .ordered_operations()
        .iter()
        .map(|operation| {
            let SchemaOperation::AlterColumn { alteration } = operation else {
                panic!("expected only column alterations");
            };
            alteration
        })
        .collect();

    assert_eq!(
        alterations.iter().map(|alteration| alteration.kind()).collect::<Vec<_>>(),
        [
            ColumnAlterationKind::Rename,
            ColumnAlterationKind::Type,
            ColumnAlterationKind::Nullability,
            ColumnAlterationKind::Default,
        ]
    );

    let mut renamed_column = before_column.clone();
    renamed_column.name = "state".to_owned();
    let mut retyped_column = renamed_column.clone();
    retyped_column.typ = Type::VARCHAR;
    retyped_column.modifier = 24;
    let mut nullable_column = retyped_column.clone();
    nullable_column.nullable = true;

    assert_eq!(alterations[0].before_column_schema(), &before_column);
    assert_eq!(alterations[0].after_column_schema(), &renamed_column);
    assert_eq!(alterations[1].before_column_schema(), &renamed_column);
    assert_eq!(alterations[1].after_column_schema(), &retyped_column);
    assert_eq!(alterations[2].before_column_schema(), &retyped_column);
    assert_eq!(alterations[2].after_column_schema(), &nullable_column);
    assert_eq!(alterations[3].before_column_schema(), &nullable_column);
    assert_eq!(alterations[3].after_column_schema(), &after_column);
    for operations in alterations.windows(2) {
        assert_eq!(operations[0].after_column_schema(), operations[1].before_column_schema());
    }
}

#[test]
fn schema_diff_groups_multiple_changes_for_same_column() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, false)
            .with_default_expression("'pending'::text".to_owned()),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("state".to_owned(), Type::TEXT, -1, 2, true)
            .with_default_expression("'queued'::text".to_owned()),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());
    assert!(diff.added_columns.is_empty());
    assert!(diff.dropped_columns.is_empty());
    assert_eq!(diff.altered_columns.len(), 1);
    let change = &diff.altered_columns[0];
    assert_eq!(change.before_column_schema().name, "status");
    assert_eq!(change.after_column_schema().name, "state");
    assert!(change.name_changed());
    assert!(!change.data_type_changed());
    assert!(change.nullability_changed());
    assert!(change.default_changed());

    let plan =
        before_schema.plan_schema_change(&after_schema, ColumnNameMapping::Identity).unwrap();
    assert_eq!(
        operation_names(&plan),
        ["rename:status->state", "modify-nullability:state", "modify-default:state",]
    );
}

#[test]
fn schema_diff_mixed_operations() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ColumnSchema::new("age".to_owned(), Type::INT4, -1, 3, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("full_name".to_owned(), Type::TEXT, -1, 2, true),
        ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 4, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(!diff.is_empty());

    assert_eq!(diff.added_columns.len(), 1);
    assert_eq!(diff.added_columns[0].after_column_schema.name, "email");

    assert_eq!(diff.dropped_columns.len(), 1);
    assert_eq!(diff.dropped_columns[0].before_column_schema.name, "age");

    assert_eq!(diff.altered_columns.len(), 1);
    assert_eq!(diff.altered_columns[0].before_column_schema().name, "name");
    assert_eq!(diff.altered_columns[0].after_column_schema().name, "full_name");
    assert!(diff.altered_columns[0].name_changed());
}

#[test]
fn schema_diff_multiple_additions() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert_eq!(diff.added_columns.len(), 2);
    let added_names: HashSet<&str> =
        diff.added_columns.iter().map(|change| change.after_column_schema.name.as_str()).collect();
    assert!(added_names.contains("name"));
    assert!(added_names.contains("email"));
    assert!(diff.dropped_columns.is_empty());
    assert!(diff.altered_columns.is_empty());
}

/// Logical additions retain both source values without synthesizing a
/// destination-specific default change in the shared plan.
#[test]
fn schema_plan_retains_missing_values_and_future_defaults() {
    for (future_default, missing_value, initial_default) in [
        (Some("2"), Some("1"), Some("1")),
        (Some("2"), None, Some("2")),
        (None, Some("1"), Some("1")),
    ] {
        // GIVEN: a schema diff adding a column with separate future and
        // add-time defaults.
        let id = ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false);
        let before = create_replicated_schema(vec![id.clone()]);
        let column = ColumnSchema::new("score".to_owned(), Type::INT4, -1, 2, true)
            .with_default_expression_option(future_default.map(ToOwned::to_owned))
            .with_missing_value_expression(missing_value.map(ToOwned::to_owned));
        let after = create_replicated_schema(vec![id, column]);

        // WHEN: the shared schema change plan is computed.
        let plan = plan_schema_change(&before, &after, ColumnNameMapping::Identity);

        // THEN: one AddColumn operation preserves both defaults and
        // converges to the target.
        let [SchemaOperation::AddColumn { after_column_schema, reason }] =
            plan.ordered_operations()
        else {
            panic!("a logical addition must retain its metadata in one operation");
        };
        assert_eq!(*reason, ColumnPresenceChangeReason::TableSchema);
        assert_eq!(after_column_schema.default_expression.as_deref(), future_default);
        assert_eq!(after_column_schema.initial_default_expression(), initial_default);
        assert_operations_converge(&before, &after);
    }
}

#[test]
fn schema_diff_multiple_drops() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
    ]);
    let after_schema = create_replicated_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
    ]);

    let diff = before_schema.diff(&after_schema);

    assert!(diff.added_columns.is_empty());
    assert_eq!(diff.dropped_columns.len(), 2);
    let dropped_names: HashSet<&str> = diff
        .dropped_columns
        .iter()
        .map(|change| change.before_column_schema.name.as_str())
        .collect();
    assert!(dropped_names.contains("name"));
    assert!(dropped_names.contains("email"));
    assert!(diff.altered_columns.is_empty());
}

#[test]
fn schema_plan_orders_name_reuse_transitions() {
    for (before_columns, after_columns, expected_operations) in [
        (
            vec![text_column("value", 1)],
            vec![text_column("value", 2)],
            vec!["drop:value", "add:value"],
        ),
        (
            vec![text_column("a", 1), text_column("b", 2)],
            vec![text_column("b", 1), text_column("c", 2)],
            vec!["rename:b->c", "rename:a->b"],
        ),
        (
            vec![text_column("a", 1)],
            vec![text_column("b", 1), text_column("a", 2)],
            vec!["rename:a->b", "add:a"],
        ),
        (
            vec![text_column("a", 1), text_column("b", 2)],
            vec![text_column("b", 1)],
            vec!["drop:b", "rename:a->b"],
        ),
    ] {
        let before_schema = create_replicated_schema(before_columns);
        let after_schema = create_replicated_schema(after_columns);
        let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

        assert_eq!(operation_names(&plan), expected_operations);
        assert_operations_converge(&before_schema, &after_schema);
    }
}

#[test]
fn schema_plan_plans_only_final_state_after_ddl_compression() {
    // The source may have renamed `a` through one or more transient names,
    // and may have dropped and recreated `value` repeatedly. With no DML
    // between those states, DDL snapshotting exposes only these endpoints.
    let before_schema =
        create_replicated_schema(vec![text_column("a", 1), text_column("value", 2)]);
    let after_schema =
        create_replicated_schema(vec![text_column("final_a", 1), text_column("value", 3)]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

    assert_eq!(operation_names(&plan), ["drop:value", "rename:a->final_a", "add:value"]);
    assert_operations_converge(&before_schema, &after_schema);
}

#[test]
fn schema_plan_uses_one_temporary_name_for_rename_cycle() {
    // PostgreSQL can produce this endpoint transition through staged
    // renames such as `a -> swap`, `b -> a`, and `swap -> b`. Without DML
    // between those statements, pgoutput exposes only the final relation
    // schema to the destination.
    let before_schema = create_replicated_schema(vec![text_column("a", 1), text_column("b", 2)]);
    let after_schema = create_replicated_schema(vec![text_column("b", 1), text_column("a", 2)]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

    assert!(plan.has_rename_cycles());
    assert_eq!(
        operation_names(&plan),
        [
            "rename:a->supabase_etl_ddl_tmp_column_1_0",
            "rename:b->a",
            "rename:supabase_etl_ddl_tmp_column_1_0->b",
        ]
    );
    assert_operations_converge(&before_schema, &after_schema);
}

#[test]
fn schema_plan_deterministically_breaks_each_disjoint_rename_cycle_once() {
    let before_schema = create_replicated_schema(vec![
        text_column("a", 1),
        text_column("b", 2),
        text_column("c", 3),
        text_column("d", 4),
    ]);
    let after_schema = create_replicated_schema(vec![
        text_column("b", 1),
        text_column("a", 2),
        text_column("d", 3),
        text_column("c", 4),
    ]);
    let expected = [
        "rename:a->supabase_etl_ddl_tmp_column_1_0",
        "rename:b->a",
        "rename:supabase_etl_ddl_tmp_column_1_0->b",
        "rename:c->supabase_etl_ddl_tmp_column_3_1",
        "rename:d->c",
        "rename:supabase_etl_ddl_tmp_column_3_1->d",
    ];

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

    assert!(plan.has_rename_cycles());
    assert_eq!(operation_names(&plan), expected);
    assert_operations_converge(&before_schema, &after_schema);
}

#[test]
fn schema_plan_temporary_name_avoids_endpoint_columns() {
    let before_schema = create_replicated_schema(vec![
        text_column("a", 1),
        text_column("b", 2),
        text_column("SUPABASE_ETL_DDL_TMP_COLUMN_1_0", 3),
    ]);
    let after_schema = create_replicated_schema(vec![
        text_column("b", 1),
        text_column("a", 2),
        text_column("SUPABASE_ETL_DDL_TMP_COLUMN_1_0", 3),
    ]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::AsciiLowercase);

    assert_eq!(
        operation_names(&plan),
        [
            "rename:a->supabase_etl_ddl_tmp_column_1_1",
            "rename:b->a",
            "rename:supabase_etl_ddl_tmp_column_1_1->b",
        ]
    );
}

#[test]
fn schema_plan_respects_destination_column_name_mapping() {
    let before_schema = create_replicated_schema(vec![text_column("A", 1), text_column("b", 2)]);
    let after_schema = create_replicated_schema(vec![text_column("B", 1), text_column("A", 2)]);

    let identity_plan =
        plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);
    assert_eq!(operation_names(&identity_plan), ["rename:A->B", "rename:b->A"]);
    assert_operations_converge_with_mapping(
        &before_schema,
        &after_schema,
        ColumnNameMapping::Identity,
    );

    let lowercase_plan =
        plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::AsciiLowercase);
    assert_eq!(
        operation_names(&lowercase_plan),
        [
            "rename:a->supabase_etl_ddl_tmp_column_1_0",
            "rename:b->a",
            "rename:supabase_etl_ddl_tmp_column_1_0->b",
        ]
    );
    assert_operations_converge_with_mapping(
        &before_schema,
        &after_schema,
        ColumnNameMapping::AsciiLowercase,
    );

    let before_schema = create_replicated_schema(vec![text_column("Ä", 1), text_column("b", 2)]);
    let after_schema = create_replicated_schema(vec![text_column("B", 1), text_column("ä", 2)]);
    let unicode_lowercase_plan =
        plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::UnicodeLowercase);
    assert_eq!(
        operation_names(&unicode_lowercase_plan),
        [
            "rename:ä->supabase_etl_ddl_tmp_column_1_0",
            "rename:b->ä",
            "rename:supabase_etl_ddl_tmp_column_1_0->b",
        ]
    );
    assert_operations_converge_with_mapping(
        &before_schema,
        &after_schema,
        ColumnNameMapping::UnicodeLowercase,
    );
}

#[test]
fn destination_column_schemas_map_owned_copies_without_changing_source_schema() {
    let schema = create_replicated_schema(vec![text_column("Display_Name", 1)]);

    let destination_columns =
        schema.destination_column_schemas(ColumnNameMapping::AsciiLowercase).collect::<Vec<_>>();

    assert_eq!(destination_columns[0].name, "display_name");
    assert_eq!(schema.column_schemas().next().unwrap().name, "Display_Name");
}

#[test]
fn schema_plan_rejects_destination_equivalent_after_columns() {
    let before_schema = create_replicated_schema(vec![text_column("a", 1), text_column("c", 2)]);
    let after_schema = create_replicated_schema(vec![text_column("a", 1), text_column("A", 2)]);

    // Diffing records the exact PostgreSQL rename independently of the
    // destination namespace in which it will eventually be planned.
    let diff = before_schema.diff(&after_schema);
    assert_eq!(diff.altered_columns.len(), 1);
    assert_eq!(diff.altered_columns[0].before_column_schema().name, "c");
    assert_eq!(diff.altered_columns[0].after_column_schema().name, "A");

    for column_name_mapping in
        [ColumnNameMapping::AsciiLowercase, ColumnNameMapping::UnicodeLowercase]
    {
        let error =
            before_schema.plan_schema_change(&after_schema, column_name_mapping).unwrap_err();

        assert_eq!(
            error,
            SchemaPlanError::DestinationColumnNameCollision {
                endpoint: SchemaEndpoint::After,
                column_name_mapping,
                first_column_name: "a".to_owned(),
                second_column_name: "A".to_owned(),
            }
        );
    }

    let identity_plan =
        before_schema.plan_schema_change(&after_schema, ColumnNameMapping::Identity).unwrap();
    assert_eq!(operation_names(&identity_plan), ["rename:c->A"]);
}

#[test]
fn schema_plan_rejects_destination_equivalent_before_columns() {
    let before_schema = create_replicated_schema(vec![text_column("a", 1), text_column("A", 2)]);
    let after_schema = before_schema.clone();

    before_schema.validate_destination_column_names(ColumnNameMapping::Identity).unwrap();

    let error = before_schema
        .plan_schema_change(&after_schema, ColumnNameMapping::AsciiLowercase)
        .unwrap_err();

    assert_eq!(
        error,
        SchemaPlanError::DestinationColumnNameCollision {
            endpoint: SchemaEndpoint::Before,
            column_name_mapping: ColumnNameMapping::AsciiLowercase,
            first_column_name: "a".to_owned(),
            second_column_name: "A".to_owned(),
        }
    );
}

#[test]
fn schema_plan_distinguishes_ascii_and_unicode_lowercase_mappings() {
    let before_schema = create_replicated_schema(vec![text_column("x", 1)]);
    let after_schema = create_replicated_schema(vec![
        text_column("x", 1),
        text_column("Ä", 2),
        text_column("ä", 3),
    ]);

    before_schema.plan_schema_change(&after_schema, ColumnNameMapping::AsciiLowercase).unwrap();
    let error = before_schema
        .plan_schema_change(&after_schema, ColumnNameMapping::UnicodeLowercase)
        .unwrap_err();

    assert_eq!(
        error,
        SchemaPlanError::DestinationColumnNameCollision {
            endpoint: SchemaEndpoint::After,
            column_name_mapping: ColumnNameMapping::UnicodeLowercase,
            first_column_name: "Ä".to_owned(),
            second_column_name: "ä".to_owned(),
        }
    );
}

#[test]
fn schema_plan_skips_equivalent_renames() {
    for (before_column_name, after_column_name) in [("a", "A"), ("A", "a")] {
        let before_schema = create_replicated_schema(vec![text_column(before_column_name, 1)]);
        let after_schema = create_replicated_schema(vec![text_column(after_column_name, 1)]);
        let plan = before_schema
            .plan_schema_change(&after_schema, ColumnNameMapping::AsciiLowercase)
            .unwrap();
        assert!(plan.diff().altered_columns[0].name_changed());
        assert!(plan.is_empty());
        assert!(plan.ordered_operations().is_empty());
        assert_operations_converge_with_mapping(
            &before_schema,
            &after_schema,
            ColumnNameMapping::AsciiLowercase,
        );
    }
}

#[test]
fn schema_plan_applies_metadata_changes_after_skipping_an_equivalent_rename() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("A".to_owned(), Type::TEXT, -1, 1, false)
            .with_default_expression("'old'::text".to_owned()),
    ]);
    let after_schema = create_replicated_schema(vec![
        text_column("a", 1).with_default_expression("'new'::text".to_owned()),
    ]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::AsciiLowercase);

    let change = &plan.diff().altered_columns[0];
    assert!(change.name_changed());
    assert!(change.nullability_changed());
    assert!(change.default_changed());
    let [
        SchemaOperation::AlterColumn { alteration: nullability },
        SchemaOperation::AlterColumn { alteration: default },
    ] = plan.ordered_operations()
    else {
        panic!("expected nullability and default alterations");
    };
    assert_eq!(nullability.kind(), ColumnAlterationKind::Nullability);
    assert_eq!(default.kind(), ColumnAlterationKind::Default);
    assert_eq!(nullability.before_column_schema().name, "a");
    assert_eq!(nullability.after_column_schema(), default.before_column_schema());
    assert_eq!(default.after_column_schema().name, "a");
    assert_operations_converge_with_mapping(
        &before_schema,
        &after_schema,
        ColumnNameMapping::AsciiLowercase,
    );
}

#[test]
fn schema_plan_exhaustively_validates_case_insensitive_endpoint_transitions() {
    let before_schema = create_replicated_schema(vec![
        text_column("a", 1),
        text_column("b", 2),
        text_column("Ä", 3),
    ]);

    for column_name_mapping in
        [ColumnNameMapping::AsciiLowercase, ColumnNameMapping::UnicodeLowercase]
    {
        // Every subset of the three before and two possible after ordinals,
        // combined with every exact-name assignment, covers drops, adds,
        // chains, cycles, case-only renames, name reuse, and collisions.
        for ordinal_mask in 0_u8..(1 << 5) {
            let retained_ordinals: Vec<i32> = (1..=5)
                .filter(|ordinal_position| ordinal_mask & (1 << (ordinal_position - 1)) != 0)
                .collect();
            let mut available_names = vec![
                "a".to_owned(),
                "A".to_owned(),
                "b".to_owned(),
                "B".to_owned(),
                "Ä".to_owned(),
                "ä".to_owned(),
            ];
            let mut name_assignments = Vec::new();
            partial_permutations(
                &mut available_names,
                0,
                retained_ordinals.len(),
                &mut name_assignments,
            );

            for names in name_assignments {
                let after_schema = create_replicated_schema(
                    retained_ordinals
                        .iter()
                        .zip(&names)
                        .map(|(&ordinal_position, name)| text_column(name, ordinal_position))
                        .collect(),
                );
                let unique_destination_name_count = names
                    .iter()
                    .map(|name| column_name_mapping.map_name(name))
                    .collect::<HashSet<_>>()
                    .len();
                let result = before_schema.plan_schema_change(&after_schema, column_name_mapping);

                if unique_destination_name_count != names.len() {
                    assert!(matches!(
                        result,
                        Err(SchemaPlanError::DestinationColumnNameCollision {
                            endpoint: SchemaEndpoint::After,
                            column_name_mapping: error_mapping,
                            ..
                        }) if error_mapping == column_name_mapping
                    ));
                } else {
                    let plan = result.unwrap();
                    assert_eq!(
                        plan,
                        plan_schema_change(&before_schema, &after_schema, column_name_mapping,)
                    );
                    assert_operations_converge_with_mapping(
                        &before_schema,
                        &after_schema,
                        column_name_mapping,
                    );
                }
            }
        }
    }
}

#[test]
fn schema_plan_deterministically_converges_for_mixed_endpoint_schemas() {
    let before_schema = create_replicated_schema(vec![
        text_column("a", 1),
        text_column("b", 2),
        text_column("c", 3),
    ]);
    let mut names =
        vec!["a".to_owned(), "b".to_owned(), "c".to_owned(), "d".to_owned(), "e".to_owned()];
    let mut name_permutations = Vec::new();
    permutations(&mut names, 0, &mut name_permutations);

    // Retaining or removing ordinals 1-3 and adding ordinals 4-5 covers
    // mixed rename, drop, add, name reuse, chain, and cycle transitions.
    for ordinal_mask in 0_u8..(1 << 5) {
        let retained_ordinals: Vec<i32> = (1..=5)
            .filter(|ordinal_position| ordinal_mask & (1 << (ordinal_position - 1)) != 0)
            .collect();

        for names in &name_permutations {
            let after_schema = create_replicated_schema(
                retained_ordinals
                    .iter()
                    .zip(names)
                    .map(|(&ordinal_position, name)| text_column(name, ordinal_position))
                    .collect(),
            );
            let plan =
                plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

            assert_eq!(
                plan,
                plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity)
            );
            assert_operations_converge(&before_schema, &after_schema);
        }
    }
}

#[test]
fn schema_plan_applies_structural_operations_before_modifying_a_renamed_column() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("a".to_owned(), Type::TEXT, -1, 1, false)
            .with_default_expression("'old'::text".to_owned()),
        text_column("b", 2),
        text_column("unused", 3),
    ]);
    let after_schema = create_replicated_schema(vec![
        text_column("b", 1).with_default_expression("'new'::text".to_owned()),
        text_column("a", 4),
    ]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

    let [
        SchemaOperation::DropColumn {
            before_column_schema: blocking_drop,
            reason: ColumnPresenceChangeReason::TableSchema,
        },
        SchemaOperation::DropColumn {
            before_column_schema: unrelated_drop,
            reason: ColumnPresenceChangeReason::TableSchema,
        },
        SchemaOperation::AlterColumn { alteration: rename },
        SchemaOperation::AddColumn {
            after_column_schema: addition,
            reason: ColumnPresenceChangeReason::TableSchema,
        },
        SchemaOperation::AlterColumn { alteration: nullability },
        SchemaOperation::AlterColumn { alteration: default },
    ] = plan.ordered_operations()
    else {
        panic!("expected the ordered structural and metadata operations");
    };
    assert_eq!(blocking_drop.name, "b");
    assert_eq!(unrelated_drop.name, "unused");
    assert_eq!(rename.kind(), ColumnAlterationKind::Rename);
    assert_eq!(rename.before_column_schema().name, "a");
    assert_eq!(rename.after_column_schema().name, "b");
    assert_eq!(addition.name, "a");
    assert_eq!(nullability.kind(), ColumnAlterationKind::Nullability);
    assert_eq!(rename.after_column_schema(), nullability.before_column_schema());
    assert_eq!(nullability.after_column_schema(), default.before_column_schema());
    assert_eq!(default.kind(), ColumnAlterationKind::Default);
    assert_operations_converge(&before_schema, &after_schema);
}

#[test]
fn schema_plan_modifies_cycle_member_after_its_after_rename() {
    let before_schema = create_replicated_schema(vec![
        ColumnSchema::new("a".to_owned(), Type::TEXT, -1, 1, false)
            .with_default_expression("'old'::text".to_owned()),
        text_column("b", 2),
    ]);
    let after_schema = create_replicated_schema(vec![
        text_column("b", 1).with_default_expression("'new'::text".to_owned()),
        text_column("a", 2),
    ]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

    let [
        SchemaOperation::AlterColumn { alteration: temporary_rename },
        SchemaOperation::AlterColumn { alteration: second_rename },
        SchemaOperation::AlterColumn { alteration: after_rename },
        SchemaOperation::AlterColumn { alteration: nullability },
        SchemaOperation::AlterColumn { alteration: default },
    ] = plan.ordered_operations()
    else {
        panic!("expected the rename cycle followed by metadata alterations");
    };
    assert_eq!(temporary_rename.kind(), ColumnAlterationKind::Rename);
    assert_eq!(temporary_rename.before_column_schema().name, "a");
    assert!(temporary_rename.after_column_schema().name.starts_with(DDL_TEMPORARY_COLUMN_PREFIX));
    assert_eq!(second_rename.kind(), ColumnAlterationKind::Rename);
    assert_eq!(second_rename.before_column_schema().name, "b");
    assert_eq!(second_rename.after_column_schema().name, "a");
    assert_eq!(after_rename.kind(), ColumnAlterationKind::Rename);
    assert_eq!(temporary_rename.after_column_schema(), after_rename.before_column_schema());
    assert_eq!(after_rename.after_column_schema().name, "b");
    assert_eq!(nullability.kind(), ColumnAlterationKind::Nullability);
    assert_eq!(after_rename.after_column_schema(), nullability.before_column_schema());
    assert_eq!(nullability.after_column_schema(), default.before_column_schema());
    assert_eq!(default.kind(), ColumnAlterationKind::Default);
    assert_operations_converge(&before_schema, &after_schema);
}

#[test]
fn schema_plan_handles_columns_constructed_out_of_ordinal_order() {
    let before_schema = create_replicated_schema(vec![text_column("b", 2), text_column("a", 1)]);
    let after_schema = create_replicated_schema(vec![text_column("c", 3), text_column("b", 2)]);

    let plan = plan_schema_change(&before_schema, &after_schema, ColumnNameMapping::Identity);

    assert_eq!(operation_names(&plan), ["drop:a", "add:c"]);
    assert_operations_converge(&before_schema, &after_schema);
}

/// Generative checks that every schema plan replays as legal destination
/// DDL and converges on the after endpoint.
#[cfg(feature = "test-utils")]
mod plan_replay_properties {
    use std::{
        collections::{BTreeMap, HashMap, HashSet, VecDeque},
        sync::Arc,
    };

    use proptest::{
        bool::weighted,
        collection::vec,
        prop_assert, prop_assert_eq,
        strategy::{Just, Strategy},
        test_runner::TestCaseError,
    };

    use crate::{
        schema::{
            ColumnAlterationKind, ColumnNameMapping, ColumnSchema, DDL_TEMPORARY_COLUMN_PREFIX,
            ReplicatedTableSchema, ReplicationMask, SchemaEndpoint, SchemaOperation,
            SchemaPlanError, TableId, TableName, TableSchema, Type,
        },
        test_utils::property::run_property,
    };

    /// Upper bound on the number of before-endpoint columns.
    const MAX_BEFORE_COLUMNS: usize = 12;

    /// Exact source names the generator draws from.
    ///
    /// The pool mixes ASCII case pairs, `İ` (whose Unicode lowercase is the
    /// two-character `i̇`, so it collides with `i̇` only under Unicode
    /// lowercase), the German sharp s pair (`ẞ` lowercases to `ß` only
    /// under Unicode rules), and user columns spelled like planner
    /// temporary names, which the planner must never reuse for a
    /// cycle break.
    const NAME_POOL: [&str; 16] = [
        "a",
        "A",
        "b",
        "B",
        "c",
        "C",
        "i",
        "I",
        "İ",
        "i\u{307}",
        "x",
        "X",
        "ß",
        "ẞ",
        "supabase_etl_ddl_tmp_column_1_0",
        "supabase_etl_ddl_tmp_column_2_0",
    ];

    /// Column types with the type modifiers the generator assigns.
    const COLUMN_TYPES: [(Type, i32); 5] = [
        (Type::INT4, -1),
        (Type::INT8, -1),
        (Type::TEXT, -1),
        (Type::VARCHAR, 14),
        (Type::NUMERIC, ((10 << 16) | 2) + 4),
    ];

    /// Default expressions the generator assigns.
    const DEFAULT_EXPRESSIONS: [Option<&str>; 4] =
        [None, Some("0"), Some("'x'::text"), Some("now()")];

    /// Every destination name mapping a plan can target.
    const COLUMN_NAME_MAPPINGS: [ColumnNameMapping; 3] = [
        ColumnNameMapping::Identity,
        ColumnNameMapping::AsciiLowercase,
        ColumnNameMapping::UnicodeLowercase,
    ];

    /// Indexes into the fact tables plus primary-key membership.
    type ColumnFacts = (usize, bool, usize, bool);

    /// Raw randomness from which [`build_endpoints`] derives one
    /// transition.
    #[derive(Debug, Clone)]
    struct RawTransition {
        /// Number of before-endpoint columns.
        column_count: usize,
        /// Gaps between consecutive attnums, so dropped attnums leave
        /// holes.
        attnum_gaps: Vec<i32>,
        /// Shuffled name pool; the first `column_count` names are the
        /// before names and the rest are fresh names.
        names: Vec<&'static str>,
        /// Before-endpoint replication mask.
        before_mask: Vec<bool>,
        /// Before-endpoint column facts.
        before_facts: Vec<ColumnFacts>,
        /// Whether each before column survives into the after table.
        survives: Vec<bool>,
        /// Swaps applied to the survivor names, composing into cycles.
        name_swaps: Vec<(usize, usize)>,
        /// Whether each survivor takes a currently free name.
        fresh_rename: Vec<bool>,
        /// Whether each survivor flips its replication bit.
        mask_flips: Vec<bool>,
        /// Replacement facts for each survivor.
        fact_tweaks: Vec<Option<ColumnFacts>>,
        /// Added columns as attnum gap, replication bit, and facts.
        additions: Vec<(i32, bool, ColumnFacts)>,
    }

    /// Generates facts for one column.
    fn column_facts() -> impl Strategy<Value = ColumnFacts> {
        (0..COLUMN_TYPES.len(), proptest::bool::ANY, 0..DEFAULT_EXPRESSIONS.len(), weighted(0.2))
    }

    /// Generates one raw endpoint transition.
    fn raw_transition() -> impl Strategy<Value = RawTransition> {
        let per_column = MAX_BEFORE_COLUMNS;
        (
            (
                0..=MAX_BEFORE_COLUMNS,
                vec(1i32..=3, per_column),
                Just(NAME_POOL.to_vec()).prop_shuffle(),
                vec(weighted(0.8), per_column),
                vec(column_facts(), per_column),
                vec(weighted(0.75), per_column),
            ),
            (
                vec((0..per_column, 0..per_column), 0..=4),
                vec(weighted(0.15), per_column),
                vec(weighted(0.2), per_column),
                vec(proptest::option::weighted(0.25, column_facts()), per_column),
                vec((1i32..=3, weighted(0.8), column_facts()), 0..=3),
            ),
        )
            .prop_map(
                |(
                    (column_count, attnum_gaps, names, before_mask, before_facts, survives),
                    (name_swaps, fresh_rename, mask_flips, fact_tweaks, additions),
                )| RawTransition {
                    column_count,
                    attnum_gaps,
                    names,
                    before_mask,
                    before_facts,
                    survives,
                    name_swaps,
                    fresh_rename,
                    mask_flips,
                    fact_tweaks,
                    additions,
                },
            )
    }

    /// Builds one column from its generated facts.
    fn column(name: &str, ordinal_position: i32, facts: ColumnFacts) -> ColumnSchema {
        let (type_index, nullable, default_index, primary_key) = facts;
        let (typ, modifier) = COLUMN_TYPES[type_index].clone();
        ColumnSchema::new(name.to_owned(), typ, modifier, ordinal_position, nullable)
            .with_default_expression_option(DEFAULT_EXPRESSIONS[default_index].map(str::to_owned))
            .with_primary_key_ordinal_position(primary_key.then_some(1))
    }

    /// Builds a replicated schema from columns and their replication bits.
    fn replicated_schema(columns: Vec<(ColumnSchema, bool)>) -> ReplicatedTableSchema {
        let mask = columns.iter().map(|(_, replicated)| u8::from(*replicated)).collect();
        let table_schema = Arc::new(TableSchema::new(
            TableId::new(123),
            TableName::new("public".to_owned(), "t".to_owned()),
            columns.into_iter().map(|(column, _)| column).collect(),
        ));
        ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(mask))
    }

    /// Derives the before and after endpoints of one transition.
    ///
    /// Exact names stay unique within each table because PostgreSQL
    /// requires that, while mapped names may collide. Survivors keep their
    /// attnum, additions take attnums above every before attnum because
    /// PostgreSQL never reuses one, and additions prefer just-freed names
    /// to model `drop column x; add column x`.
    fn build_endpoints(raw: &RawTransition) -> (ReplicatedTableSchema, ReplicatedTableSchema) {
        let mut attnum = 0;
        let mut before_columns = Vec::with_capacity(raw.column_count);
        for index in 0..raw.column_count {
            attnum += raw.attnum_gaps[index];
            before_columns.push((
                column(raw.names[index], attnum, raw.before_facts[index]),
                raw.before_mask[index],
            ));
        }

        let survivors: Vec<usize> =
            (0..raw.column_count).filter(|&index| raw.survives[index]).collect();
        let mut free_names: VecDeque<&str> = (0..raw.column_count)
            .filter(|&index| !raw.survives[index])
            .map(|index| raw.names[index])
            .chain(raw.names[raw.column_count..].iter().copied())
            .collect();

        let mut survivor_names: Vec<&str> =
            survivors.iter().map(|&index| raw.names[index]).collect();
        if !survivor_names.is_empty() {
            for &(left, right) in &raw.name_swaps {
                let len = survivor_names.len();
                survivor_names.swap(left % len, right % len);
            }
        }
        for (position, name) in survivor_names.iter_mut().enumerate() {
            if raw.fresh_rename[position]
                && let Some(fresh_name) = free_names.pop_front()
            {
                free_names.push_back(std::mem::replace(name, fresh_name));
            }
        }

        let mut after_columns = Vec::with_capacity(survivors.len() + raw.additions.len());
        for (position, &index) in survivors.iter().enumerate() {
            let (before_column, _) = &before_columns[index];
            let facts = raw.fact_tweaks[position].unwrap_or(raw.before_facts[index]);
            after_columns.push((
                column(survivor_names[position], before_column.ordinal_position, facts),
                raw.before_mask[index] ^ raw.mask_flips[position],
            ));
        }
        for &(gap, replicated, facts) in &raw.additions {
            let Some(name) = free_names.pop_front() else {
                break;
            };
            attnum += gap;
            after_columns.push((column(name, attnum, facts), replicated));
        }

        (replicated_schema(before_columns), replicated_schema(after_columns))
    }

    /// Returns the first pair of distinct replicated names that share a
    /// destination name, if any.
    fn endpoint_collision(
        schema: &ReplicatedTableSchema,
        column_name_mapping: ColumnNameMapping,
    ) -> Option<(String, String)> {
        let mut seen: HashMap<String, &str> = HashMap::new();
        for column in schema.column_schemas() {
            if let Some(first) =
                seen.insert(column_name_mapping.map_name(&column.name), &column.name)
            {
                return Some((first.to_owned(), column.name.clone()));
            }
        }
        None
    }

    /// Projects a column onto the facts a destination materializes.
    ///
    /// Primary-key membership is excluded because schema plans do not
    /// alter destination keys; a key-only change plans no operation.
    fn destination_facts(column: &ColumnSchema) -> (String, Type, i32, bool, Option<String>) {
        (
            column.name.clone(),
            column.typ.clone(),
            column.modifier,
            column.nullable,
            column.default_expression.clone(),
        )
    }

    /// Counts rename cycles among the endpoint renames of a transition.
    ///
    /// A cycle is a set of mapped renames whose after names are exactly
    /// their own before names, so no rename in it can run first without a
    /// temporary name.
    fn rename_cycles(renames: &HashMap<String, String>) -> usize {
        let mut visited: HashSet<&str> = HashSet::new();
        let mut cycles = 0;
        for start in renames.keys() {
            if visited.contains(start.as_str()) {
                continue;
            }
            let mut path = Vec::new();
            let mut current = start.as_str();
            while let Some(next) = renames.get(current) {
                if !visited.insert(current) {
                    break;
                }
                path.push(current);
                current = next;
            }
            if current == start.as_str() && !path.is_empty() {
                cycles += 1;
            }
        }
        cycles
    }

    /// Replays one plan on a destination model and checks it converges.
    fn check_plan_replay(
        before_schema: &ReplicatedTableSchema,
        after_schema: &ReplicatedTableSchema,
        column_name_mapping: ColumnNameMapping,
    ) -> Result<(), TestCaseError> {
        let before_collision = endpoint_collision(before_schema, column_name_mapping);
        let after_collision = endpoint_collision(after_schema, column_name_mapping);
        let plan = match before_schema.plan_schema_change(after_schema, column_name_mapping) {
            Ok(plan) => {
                prop_assert_eq!(before_collision, None);
                prop_assert_eq!(after_collision, None);
                plan
            }
            Err(SchemaPlanError::DestinationColumnNameCollision {
                endpoint,
                column_name_mapping: error_mapping,
                first_column_name,
                second_column_name,
            }) => {
                prop_assert_eq!(error_mapping, column_name_mapping);
                prop_assert!(first_column_name != second_column_name);
                prop_assert!(
                    column_name_mapping.equivalent(&first_column_name, &second_column_name)
                );
                let endpoint_schema = match endpoint {
                    SchemaEndpoint::Before => before_schema,
                    SchemaEndpoint::After => after_schema,
                };
                for name in [&first_column_name, &second_column_name] {
                    prop_assert!(
                        endpoint_schema.column_schemas().any(|column| &column.name == name)
                    );
                }
                return Ok(());
            }
            Err(error) => {
                return Err(TestCaseError::fail(format!("unexpected plan error: {error}")));
            }
        };

        // The model is the destination table keyed by physical name. Each
        // operation must find exactly the state it claims to expect.
        let mut model: BTreeMap<String, ColumnSchema> = before_schema
            .destination_column_schemas(column_name_mapping)
            .map(|column| (column.name.clone(), column))
            .collect();
        let mut planned_renames = 0;
        for operation in plan.ordered_operations() {
            match operation {
                SchemaOperation::DropColumn { before_column_schema, .. } => {
                    let removed = model.remove(&before_column_schema.name);
                    prop_assert_eq!(removed.as_ref(), Some(before_column_schema));
                }
                SchemaOperation::AddColumn { after_column_schema, .. } => {
                    prop_assert!(!model.contains_key(&after_column_schema.name));
                    let attnum_free = model.values().all(|column| {
                        column.ordinal_position != after_column_schema.ordinal_position
                    });
                    prop_assert!(attnum_free);
                    model.insert(after_column_schema.name.clone(), after_column_schema.clone());
                }
                SchemaOperation::AlterColumn { alteration } => {
                    let before = alteration.before_column_schema();
                    let after = alteration.after_column_schema();
                    let removed = model.remove(&before.name);
                    prop_assert_eq!(removed.as_ref(), Some(before));
                    if alteration.kind() == ColumnAlterationKind::Rename {
                        planned_renames += 1;
                        prop_assert!(before.name != after.name);
                        prop_assert!(!model.contains_key(&after.name));
                    } else {
                        prop_assert_eq!(&before.name, &after.name);
                    }
                    model.insert(after.name.clone(), after.clone());
                }
            }
        }

        // Equality on attnum-keyed destination facts already implies that
        // no planner temporary name survives; the explicit check below
        // names that failure directly.
        let replayed: BTreeMap<i32, _> = model
            .iter()
            .map(|(name, column)| {
                prop_assert_eq!(name, &column.name);
                Ok((column.ordinal_position, destination_facts(column)))
            })
            .collect::<Result<_, TestCaseError>>()?;
        let expected: BTreeMap<i32, _> = after_schema
            .destination_column_schemas(column_name_mapping)
            .map(|column| (column.ordinal_position, destination_facts(&column)))
            .collect();
        prop_assert_eq!(&replayed, &expected);
        let after_names: Vec<String> = after_schema
            .destination_column_schemas(column_name_mapping)
            .map(|column| column.name)
            .collect();
        let temporary_name_survives = model.keys().any(|name| {
            name.starts_with(DDL_TEMPORARY_COLUMN_PREFIX) && !after_names.contains(name)
        });
        prop_assert!(!temporary_name_survives);

        // Each cycle needs exactly one temporary rename beyond its
        // endpoint renames; chains need none.
        let endpoint_renames: HashMap<String, String> = plan
            .diff()
            .altered_columns
            .iter()
            .filter(|change| {
                !column_name_mapping.equivalent(
                    &change.before_column_schema().name,
                    &change.after_column_schema().name,
                )
            })
            .map(|change| {
                (
                    column_name_mapping.map_name(&change.before_column_schema().name),
                    column_name_mapping.map_name(&change.after_column_schema().name),
                )
            })
            .collect();
        prop_assert_eq!(planned_renames, endpoint_renames.len() + rename_cycles(&endpoint_renames));

        Ok(())
    }

    #[test]
    fn schema_plans_replay_legally_onto_the_after_endpoint() {
        run_property("schema plan replay", &raw_transition(), |raw| {
            let (before_schema, after_schema) = build_endpoints(raw);
            for column_name_mapping in COLUMN_NAME_MAPPINGS {
                check_plan_replay(&before_schema, &after_schema, column_name_mapping)?;
            }
            Ok(())
        });
    }
}
