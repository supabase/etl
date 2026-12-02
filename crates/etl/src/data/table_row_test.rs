use std::str::FromStr;

use super::*;

#[test]
fn table_row_size_hint_uses_container_and_nested_capacities() {
    let mut text = String::with_capacity(127);
    text.push_str("text");
    let text_capacity = text.capacity();

    let mut bytes = Vec::with_capacity(257);
    bytes.extend_from_slice(&[1, 2, 3]);
    let bytes_capacity = bytes.capacity();

    let numeric = PgNumeric::from_str("123456789012345678901234567890.1234").unwrap();
    let numeric_bytes = match &numeric {
        PgNumeric::Value { digits, .. } => digits.capacity() * size_of::<i16>(),
        _ => unreachable!(),
    };

    let mut strings = Vec::with_capacity(5);
    let mut nested_text = String::with_capacity(63);
    nested_text.push('x');
    let nested_text_capacity = nested_text.capacity();
    strings.push(Some(nested_text));
    strings.push(None);
    let strings_bytes = strings.capacity() * size_of::<Option<String>>() + nested_text_capacity;

    let mut values = Vec::with_capacity(8);
    values.push(Cell::String(text));
    values.push(Cell::Bytes(bytes));
    values.push(Cell::Numeric(numeric));
    values.push(Cell::Array(ArrayCell::String(strings)));
    let values_capacity = values.capacity();

    let row = TableRow::new(values);
    let expected = size_of::<TableRow>()
        + values_capacity * size_of::<Cell>()
        + text_capacity
        + bytes_capacity
        + numeric_bytes
        + strings_bytes;

    assert_eq!(row.size_hint(), expected);
    assert_eq!(row.size_hint(), expected);
}

#[test]
fn mutable_row_access_invalidates_the_cached_size_hint() {
    let mut row = TableRow::new(vec![Cell::I64(1)]);
    let initial_size_hint = row.size_hint();

    let mut text = String::with_capacity(1_024);
    text.push_str("new value");
    row.values_mut().push(Cell::String(text));

    assert_eq!(row.size_hint_bytes, 0);
    assert_eq!(
        row.size_hint(),
        estimate_table_row_allocated_bytes(row.values(), row.values.capacity())
    );
    assert!(row.size_hint() > initial_size_hint);
}

#[test]
fn cloned_rows_rebuild_size_hint_caches_for_cloned_capacities() {
    let mut text = String::with_capacity(1_024);
    text.push_str("payload");
    let mut row = TableRow::new(Vec::with_capacity(8));
    row.values_mut().push(Cell::String(text));

    let cloned_row = row.clone();
    assert_ne!(cloned_row.size_hint_bytes, 0);
    assert_eq!(
        cloned_row.size_hint(),
        estimate_table_row_allocated_bytes(cloned_row.values(), cloned_row.values.capacity(),)
    );

    let mut missing_column_indexes = Vec::with_capacity(8);
    missing_column_indexes.push(1);
    let partial = PartialTableRow::new(2, cloned_row, missing_column_indexes);
    let cloned_partial = partial.clone();
    assert_eq!(partial.total_columns(), 2);
    assert_eq!(
        cloned_partial.size_hint(),
        estimate_partial_table_row_allocated_bytes(
            cloned_partial.table_row(),
            cloned_partial.missing_column_indexes.capacity(),
        )
    );
}

#[test]
fn json_size_hint_covers_owned_numbers_arrays_and_objects() {
    let number: serde_json::Value = serde_json::from_str("123456789012345678901234567890").unwrap();
    assert_eq!(estimate_json_allocated_bytes(&number), 30);

    let array: serde_json::Value =
        serde_json::from_str(r#"[1,2,3,4,5,"a string payload that owns heap memory"]"#).unwrap();
    let serde_json::Value::Array(array_values) = &array else {
        unreachable!();
    };
    let expected_array_bytes = array_values.capacity() * size_of::<serde_json::Value>()
        + array_values.iter().map(estimate_json_allocated_bytes).sum::<usize>();
    assert_eq!(estimate_json_allocated_bytes(&array), expected_array_bytes);

    let object: serde_json::Value =
        serde_json::from_str(r#"{"key":"nested string payload"}"#).unwrap();
    let serde_json::Value::Object(object_values) = &object else {
        unreachable!();
    };
    let (key, value) = object_values.iter().next().unwrap();
    let expected_object_bytes = size_of::<String>()
        + size_of::<serde_json::Value>()
        + key.capacity()
        + estimate_json_allocated_bytes(value);
    assert_eq!(estimate_json_allocated_bytes(&object), expected_object_bytes);
}

#[test]
fn array_size_hints_cover_scalar_and_nested_allocations() {
    let mut integers = Vec::with_capacity(7);
    integers.push(Some(1));
    assert_eq!(
        estimate_array_allocated_bytes(&ArrayCell::I64(integers)),
        7 * size_of::<Option<i64>>()
    );

    let numeric = PgNumeric::from_str("123456789012345678901234567890.1234").unwrap();
    let numeric_heap_bytes = estimated_pg_numeric_allocated_bytes(&numeric);
    let mut numerics = Vec::with_capacity(5);
    numerics.push(Some(numeric));
    assert_eq!(
        estimate_array_allocated_bytes(&ArrayCell::Numeric(numerics)),
        5 * size_of::<Option<PgNumeric>>() + numeric_heap_bytes
    );

    let mut bytes = Vec::with_capacity(257);
    bytes.push(1);
    let mut byte_arrays = Vec::with_capacity(3);
    byte_arrays.push(Some(bytes));
    assert_eq!(
        estimate_array_allocated_bytes(&ArrayCell::Bytes(byte_arrays)),
        3 * size_of::<Option<Vec<u8>>>() + 257
    );

    let json: serde_json::Value =
        serde_json::from_str(r#"{"object":[1,2,3],"text":"payload"}"#).unwrap();
    let json_heap_bytes = estimate_json_allocated_bytes(&json);
    let mut json_values = Vec::with_capacity(4);
    json_values.push(Some(json));
    assert_eq!(
        estimate_array_allocated_bytes(&ArrayCell::Json(json_values)),
        4 * size_of::<Option<serde_json::Value>>() + json_heap_bytes
    );
}

#[test]
fn row_wrapper_hints_do_not_double_count_inline_rows() {
    let mut text = String::with_capacity(211);
    text.push('x');
    let table_row = TableRow::new(vec![Cell::String(text)]);
    let table_row_heap_bytes = owned_heap_size_hint(&table_row);

    let mut missing_column_indexes = Vec::with_capacity(4);
    missing_column_indexes.push(1);
    let missing_column_indexes_capacity = missing_column_indexes.capacity();
    let partial = PartialTableRow::new(2, table_row, missing_column_indexes);

    assert_eq!(
        partial.size_hint(),
        size_of::<PartialTableRow>()
            + table_row_heap_bytes
            + missing_column_indexes_capacity * size_of::<usize>()
    );
    let cloned_partial = partial.clone();
    assert_eq!(partial.total_columns(), 2);
    let cloned_partial_heap_bytes = owned_heap_size_hint(&cloned_partial);
    assert_eq!(
        UpdatedTableRow::Partial(cloned_partial).size_hint(),
        size_of::<UpdatedTableRow>() + cloned_partial_heap_bytes
    );
    assert_eq!(
        OldTableRow::Key(TableRow::new(vec![Cell::I64(1)])).size_hint(),
        size_of::<OldTableRow>() + size_of::<Cell>()
    );
}
