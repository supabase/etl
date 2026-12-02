use etl::schema::ReplicatedTableSchema;

use crate::snowflake::{
    Error, Result, SNOWFLAKE_COLUMN_NAME_MAPPING,
    schema::{
        CDC_MISSING_COLUMNS_COLUMN, CDC_OPERATION_COLUMN, CDC_SEQUENCE_COLUMN, type_name,
        validate_primary_key_identity,
    },
    sql::{quote_identifier, quote_string_literal},
};

/// Generates a Snowflake `SELECT` query for materializing current table state
/// from one CDC table generation.
///
/// Returns SQL as a [`String`]. The caller executes it; this function does not
/// execute SQL or create, refresh, or manage views or tables.
///
/// Supply unquoted database, namespace, and physical table names. The query
/// quotes each identifier independently and returns source columns plus
/// `_cdc_anchored`, `_cdc_unresolved_columns`, and `_cdc_last_sequence`.
/// Consumers must treat an unanchored row or a nonempty unresolved list as
/// incomplete history, not discard it. These indicators cannot detect arbitrary
/// publication gaps or pruned events.
///
/// The table must retain all ETL-owned history from a fresh snapshot under the
/// documented stable-key and uninterrupted-publication contract. Supply the
/// schema snapshot ETL has applied to the destination after column renames or
/// drops. A live source catalog can be ahead of the destination. Omission
/// metadata uses stable PostgreSQL attribute numbers, not names or current
/// positions. Added columns follow the destination's existing default-value
/// limitations. The query does not supply cross-table transaction atomicity. It
/// scans retained history for lifetime boundaries, but resolves values only
/// from each key's latest complete insert/update and later partial updates.
/// This does not permit pruning stored history.
pub fn materialization_query(
    database: &str,
    namespace: &str,
    table: &str,
    schema: &ReplicatedTableSchema,
) -> Result<String> {
    query(
        &format!(
            "{}.{}.{}",
            quote_identifier(database),
            quote_identifier(namespace),
            quote_identifier(table)
        ),
        schema,
    )
}

/// Uses the view's own schema so database clones do not read the original
/// table.
pub(super) fn view_query(table: &str, schema: &ReplicatedTableSchema) -> Result<String> {
    query(&quote_identifier(table), schema)
}

/// Builds the shared query over an already quoted table reference.
fn query(table: &str, schema: &ReplicatedTableSchema) -> Result<String> {
    validate_primary_key_identity(schema)?;
    if schema.column_schemas().any(|column| column.name.starts_with("_cdc_")) {
        return Err(Error::Config(
            "Source column names beginning with _cdc_ are reserved by the materialization query"
                .to_owned(),
        ));
    }
    let columns =
        schema.destination_column_schemas(SNOWFLAKE_COLUMN_NAME_MAPPING).collect::<Vec<_>>();
    let keys = columns
        .iter()
        .enumerate()
        .filter_map(|(i, col)| col.primary_key().then_some(format!("c{i}")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut projection = Vec::with_capacity(columns.len() + 3);
    let mut group_keys = vec![keys.clone()];
    let mut resolved = vec![keys.clone()];
    let mut output = Vec::with_capacity(columns.len() + 3);
    let mut unresolved = Vec::new();
    for (i, column) in columns.iter().enumerate() {
        let name = quote_identifier(&column.name);
        let value = if column.primary_key() && type_name(&column.typ) == "VARCHAR" {
            format!("collate({name}, 'utf8')")
        } else {
            name.clone()
        };
        projection.push(format!("{value} as c{i}"));
        if column.primary_key() {
            // Keep UTF-8 key equality without changing the output collation.
            projection.push(format!("{name} as o{i}"));
            group_keys.push(format!("o{i}"));
            resolved.push(format!("o{i}"));
            output.push(format!("o{i} as {name}"));
        } else {
            let supplied =
                format!("iff(array_contains({}::variant, missing), 0, 1)", column.ordinal_position);
            // NULL ordering keys exclude omitted values, while a supplied SQL
            // NULL can still win. Aggregation avoids a distinct window ordering
            // per column, which makes wide queries expensive to compile.
            resolved.push(format!("max_by(c{i}, iff({supplied} = 1, seq, null)) as r{i}"));
            resolved.push(format!("max({supplied}) as k{i}"));
            output.push(format!("r{i} as {name}"));
            unresolved.push(format!("iff(k{i} = 0, {}, null)", quote_string_literal(&column.name)));
        }
    }
    projection.push(format!("{} as op", quote_identifier(CDC_OPERATION_COLUMN)));
    projection.push(format!("collate({}, 'utf8') as seq", quote_identifier(CDC_SEQUENCE_COLUMN)));
    projection.push(format!(
        "ifnull({}, array_construct()) as missing",
        quote_identifier(CDC_MISSING_COLUMNS_COLUMN)
    ));
    // Groups are nonempty and the physical sequence is NOT NULL. The fallback
    // is unreachable; it preserves the result's non-nullability metadata.
    resolved.push("coalesce(max(seq), collate('', 'utf8')) as seq".to_owned());
    resolved.push(
        "max(latest_insert) is not null and (max(latest_delete) is null or max(latest_insert) > \
         max(latest_delete)) as anchored"
            .to_owned(),
    );
    output.push("anchored as \"_cdc_anchored\"".to_owned());
    let unresolved = if unresolved.is_empty() {
        "array_construct()".to_owned()
    } else {
        format!("array_construct_compact({})", unresolved.join(", "))
    };
    output.push(format!("{unresolved} as \"_cdc_unresolved_columns\""));
    output.push("seq as \"_cdc_last_sequence\"".to_owned());
    // A complete record supplies every value, including explicit NULLs, so
    // earlier suppliers cannot affect the query result. Compute lifetime
    // boundaries first so filtering out an older insert does not lose the
    // anchor diagnostic.
    Ok(format!(
        r#"with input as (
  select {projection} from {table}
), boundaries as (
  select *,
    max(iff(op = 'insert', seq, null)) over (partition by {keys}) as latest_insert,
    max(iff(op = 'delete', seq, null)) over (partition by {keys}) as latest_delete,
    max(iff(op in ('insert', 'update') and array_size(missing) = 0, seq, null))
      over (partition by {keys}) as latest_complete
  from input
), eligible as (
  select * from boundaries
  where op in ('insert', 'update')
    and (latest_delete is null or seq > latest_delete)
    and (latest_insert is null or seq >= latest_insert)
    and (latest_complete is null or seq >= latest_complete)
), resolved as (
  select {resolved}
  from eligible
  group by {group_keys}
)
select {output} from resolved"#,
        projection = projection.join(", "),
        resolved = resolved.join(",\n    "),
        group_keys = group_keys.join(", "),
        output = output.join(", ")
    ))
}

#[cfg(test)]
#[path = "materialization_test.rs"]
mod tests;
