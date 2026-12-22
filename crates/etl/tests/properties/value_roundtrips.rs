//! PostgreSQL-backed roundtrip properties for the text and COPY codecs.
//!
//! PostgreSQL renders generated typed values in the formats used by
//! replication and COPY. The decoded cells must match the source values.
//!
//! See [`run_property`](etl::test_utils::property::run_property) for the
//! `PROPERTY_TEST_BUDGET_SECS` and `PROPERTY_TEST_SEED` controls.
//!
//! Temporal generators stay within chrono's supported finite range. The
//! replication-stream boundary tests cover special temporal values.

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, Utc};
use etl::{
    data::{ArrayCell, Cell, Date, Json, PgTime, Timestamp},
    error::ErrorKind,
    schema::ColumnSchema,
    test_utils::{
        database::spawn_source_database,
        property::{
            any_f32, any_f64, block_on, f32_matches, f64_matches, opt_f64_matches, pg_text,
            pg_time, run_property,
        },
        replication_stream::{parse_copy_row, parse_text_cell},
    },
};
use etl_json::MAX_JSON_NESTING_DEPTH;
use etl_postgres::time::PgTimeTz;
use etl_telemetry::tracing::init_test_tracing;
use futures::StreamExt;
use proptest::{option, prelude::*};
use serde_json::Value as JsonValue;
use tokio_postgres::{
    Client, Statement,
    types::{Kind, ToSql, Type},
};
use uuid::Uuid;

use crate::pg_literals::{
    JSON_TREE_MAX_DEPTH, JsonNode, date_literal, inet_literal, interval_literal, json_document,
    json_literal, money_literal, numeric_literal, timetz_literal, timetz_text_literal,
    uuid_literal, varchar_literal,
};

/// Fetches all text columns of the single row the statement returns.
fn query_texts(
    client: &Client,
    statement: &Statement,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Vec<String>, TestCaseError> {
    block_on(client.query_one(statement, params))
        .map(|row| (0..row.len()).map(|index| row.get(index)).collect())
        .map_err(|err| TestCaseError::fail(format!("postgres query failed: {err}")))
}

/// Fetches the single text column the statement returns.
fn query_text(
    client: &Client,
    statement: &Statement,
    params: &[&(dyn ToSql + Sync)],
) -> Result<String, TestCaseError> {
    query_texts(client, statement, params).map(|mut texts| texts.remove(0))
}

/// Parses one rendered text value and asserts it equals the expected cell.
fn assert_parses_to(typ: &Type, rendered: &str, expected: &Cell) -> Result<(), TestCaseError> {
    let cell = parse_text_cell(typ, rendered)
        .map_err(|err| TestCaseError::fail(format!("codec rejected {rendered:?}: {err}")))?;

    prop_assert_eq!(&cell, expected);
    Ok(())
}

/// Nullable-element arrays of Postgres `text` values.
fn pg_text_array() -> impl Strategy<Value = Vec<Option<String>>> {
    proptest::collection::vec(option::of(pg_text()), 0..=8)
}

/// Formats an int8 array literal with an explicit lower bound, e.g.
/// `[0:1]={7,8}`.
fn shifted_bounds_literal(lower: i16, values: &[Option<i64>]) -> String {
    let upper = i32::from(lower) + values.len() as i32 - 1;
    let elements =
        values.iter().map(|v| v.map_or("NULL".to_owned(), |v| v.to_string())).collect::<Vec<_>>();

    format!("[{lower}:{upper}]={{{}}}", elements.join(","))
}

/// Ordinary finite dates over the four-digit ISO year range.
fn pg_date() -> impl Strategy<Value = NaiveDate> {
    let min = NaiveDate::from_ymd_opt(1, 1, 1).unwrap().num_days_from_ce();
    let max = NaiveDate::from_ymd_opt(9999, 12, 31).unwrap().num_days_from_ce();

    (min..=max).prop_map(|days| NaiveDate::from_num_days_from_ce_opt(days).unwrap())
}

/// JSON documents whose text form is stable through jsonb normalization: no
/// floats (jsonb canonicalizes numeric text) and no NUL escapes (jsonb rejects
/// them).
fn jsonb_value() -> impl Strategy<Value = JsonValue> {
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::from),
        any::<i64>().prop_map(JsonValue::from),
        pg_text().prop_map(JsonValue::from),
    ];

    leaf.prop_recursive(3, 24, 6, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..=6).prop_map(JsonValue::from),
            proptest::collection::btree_map(pg_text(), inner, 0..=6)
                .prop_map(|map| JsonValue::Object(map.into_iter().collect())),
        ]
    })
}

/// Enum labels valid for `create type ... as enum`: 1 to 63 bytes, no NUL.
fn enum_label() -> impl Strategy<Value = String> {
    any::<String>().prop_filter("enum labels are 1-63 bytes without NUL", |s| {
        !s.is_empty() && s.len() <= 63 && !s.contains('\0')
    })
}

/// Builds the enum and enum-array [`Type`]s the replication path would
/// construct from the catalog for a custom enum.
fn enum_types(labels: Vec<String>, oid: u32, array_oid: u32) -> (Type, Type) {
    let element = Type::new("prop_enum".to_owned(), oid, Kind::Enum(labels), "test".to_owned());
    let array = Type::new(
        "_prop_enum".to_owned(),
        array_oid,
        Kind::Array(element.clone()),
        "test".to_owned(),
    );

    (element, array)
}

/// Reads the single COPY text row the table currently holds.
async fn copy_single_row(client: &Client, query: &str) -> Result<Vec<u8>, tokio_postgres::Error> {
    let stream = client.copy_out(query).await?;
    let mut bytes = Vec::new();
    futures::pin_mut!(stream);
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk?);
    }

    Ok(bytes)
}

/// Statements that render one `text` parameter as `json` and as `jsonb`.
struct JsonRenderStatements {
    /// Renders the parameter through `json`, which keeps the input text.
    json: Statement,
    /// Renders the parameter through `jsonb`, which normalizes it.
    jsonb: Statement,
}

impl JsonRenderStatements {
    /// Prepares both statements on `client`.
    async fn prepare(client: &Client) -> Self {
        Self {
            json: client.prepare("select ($1::text::json)::text").await.unwrap(),
            jsonb: client.prepare("select ($1::text::jsonb)::text").await.unwrap(),
        }
    }
}

/// Asserts that Postgres's `typ` rendering of a document decodes to a
/// [`Cell::Json`] with the document's `jsonb` meaning.
fn assert_json_decodes(
    typ: &Type,
    rendered: &str,
    document: &JsonNode,
) -> Result<(), TestCaseError> {
    let cell = parse_text_cell(typ, rendered)
        .map_err(|err| TestCaseError::fail(format!("codec rejected {typ} {rendered:?}: {err}")))?;
    let Cell::Json(value) = &cell else {
        return Err(TestCaseError::fail(format!("expected json cell, got {cell:?}")));
    };

    let reference = rendered.parse::<JsonValue>().unwrap();
    let encoded = value.to_string();
    let decoded = encoded.parse::<JsonValue>().unwrap();

    prop_assert_eq!(encoded, reference.to_string());
    prop_assert!(document.matches(&decoded), "{typ} {rendered:?} decoded to {value}");

    Ok(())
}

/// Checks that `document`, rendered with `whitespace`, decodes from its `json`
/// output and (when `jsonb` accepts it) from its `jsonb` output to the same
/// `jsonb` meaning.
///
/// `json` output is the input text verbatim, so it carries duplicate keys,
/// escapes, whitespace, and number spellings that `jsonb` output normalizes
/// away. Documents with NUL are checked through `json` only because `jsonb`
/// rejects `\u0000`.
fn check_json_document(
    client: &Client,
    statements: &JsonRenderStatements,
    document: &JsonNode,
    whitespace: &str,
) -> Result<(), TestCaseError> {
    let text = document.to_text(whitespace);

    let json = query_text(client, &statements.json, &[&text])?;
    assert_json_decodes(&Type::JSON, &json, document)?;

    if !document.contains_nul() {
        let jsonb = query_text(client, &statements.jsonb, &[&text])?;
        assert_json_decodes(&Type::JSONB, &jsonb, document)?;
    }

    Ok(())
}

/// Converts an array cell into one optional [`Cell`] per element, so arrays
/// of every element type compare uniformly against element-wise parses.
fn array_cell_elements(array: ArrayCell) -> Vec<Option<Cell>> {
    /// Wraps each present element with its scalar [`Cell`] constructor.
    fn wrap<T>(values: Vec<Option<T>>, cell: fn(T) -> Cell) -> Vec<Option<Cell>> {
        values.into_iter().map(|value| value.map(cell)).collect()
    }

    match array {
        ArrayCell::Bool(values) => wrap(values, Cell::Bool),
        ArrayCell::String(values) => wrap(values, Cell::String),
        ArrayCell::I16(values) => wrap(values, Cell::I16),
        ArrayCell::I32(values) => wrap(values, Cell::I32),
        ArrayCell::U32(values) => wrap(values, Cell::U32),
        ArrayCell::I64(values) => wrap(values, Cell::I64),
        ArrayCell::F32(values) => wrap(values, Cell::F32),
        ArrayCell::F64(values) => wrap(values, Cell::F64),
        ArrayCell::Numeric(values) => wrap(values, Cell::Numeric),
        ArrayCell::Date(values) => wrap(values, Cell::Date),
        ArrayCell::Time(values) => wrap(values, Cell::Time),
        ArrayCell::TimeTz(values) => wrap(values, Cell::TimeTz),
        ArrayCell::Timestamp(values) => wrap(values, Cell::Timestamp),
        ArrayCell::TimestampTz(values) => wrap(values, Cell::TimestampTz),
        ArrayCell::Uuid(values) => wrap(values, Cell::Uuid),
        ArrayCell::Json(values) => wrap(values, Cell::Json),
        ArrayCell::Bytes(values) => wrap(values, Cell::Bytes),
    }
}

/// Checks the array element law for `sql_type`: parsing a `T[]` value's text
/// with `array_type` equals parsing each element's own output text with
/// `element_type`, NULL elements mapping to `None`.
///
/// Postgres supplies both the array text and the element texts, so no
/// hand-written expected values are involved. Elements are rendered with
/// `format('%s', e)`, which calls the type's output function exactly as
/// `array_out` does per element; `e::text` is not equivalent because types
/// such as `inet` and `bool` have dedicated text casts that render
/// differently.
async fn check_array_element_law(
    sql_type: &str,
    element_type: Type,
    array_type: Type,
    element: impl Strategy<Value = String>,
) {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client
        .prepare(&format!(
            "select a::text, array(select case when u.e is null then null else format('%s', u.e) \
             end from unnest(a) with ordinality as u(e, n) order by u.n) from (select \
             $1::text[]::{sql_type}[] as a) as input"
        ))
        .await
        .unwrap();

    let strategy = proptest::collection::vec(option::of(element), 0..=6);
    run_property(&format!("{sql_type}[] element law"), &strategy, |elements| {
        let row = block_on(client.query_one(&render, &[elements]))
            .map_err(|err| TestCaseError::fail(format!("postgres query failed: {err}")))?;
        let array_text: String = row.get(0);
        let element_texts: Vec<Option<String>> = row.get(1);

        let cell = parse_text_cell(&array_type, &array_text)
            .map_err(|err| TestCaseError::fail(format!("codec rejected {array_text:?}: {err}")))?;
        let Cell::Array(array) = cell else {
            return Err(TestCaseError::fail(format!("expected array cell, got {cell:?}")));
        };

        let mut expected = Vec::with_capacity(element_texts.len());
        for text in &element_texts {
            let element = match text {
                Some(text) => Some(parse_text_cell(&element_type, text).map_err(|err| {
                    TestCaseError::fail(format!("codec rejected element {text:?}: {err}"))
                })?),
                None => None,
            };
            expected.push(element);
        }

        prop_assert_eq!(array_cell_elements(array), expected, "array text {:?}", array_text);
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn text_array_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::text[])::text").await.unwrap();

    run_property("text[] text roundtrip", &pg_text_array(), |values| {
        let rendered = query_text(client, &render, &[values])?;
        assert_parses_to(
            &Type::TEXT_ARRAY,
            &rendered,
            &Cell::Array(ArrayCell::String(values.clone())),
        )
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn int8_array_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::int8[])::text").await.unwrap();

    let strategy = proptest::collection::vec(option::of(any::<i64>()), 0..=8);
    run_property("int8[] text roundtrip", &strategy, |values| {
        let rendered = query_text(client, &render, &[values])?;
        assert_parses_to(&Type::INT8_ARRAY, &rendered, &Cell::Array(ArrayCell::I64(values.clone())))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn shifted_lower_bound_arrays_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select (($1::text)::int8[])::text").await.unwrap();

    // Postgres renders arrays whose lower bound is not 1 with an explicit
    // dimensions prefix, e.g. `[0:1]={7,8}`. `ArrayCell` represents these
    // arrays as ordered elements without subscript bounds, so the codec
    // intentionally discards the prefix while preserving the elements.
    let strategy = (-8i16..=8, proptest::collection::vec(option::of(any::<i64>()), 1..=8));
    run_property("shifted lower bound int8[] text roundtrip", &strategy, |(lower, values)| {
        let literal = shifted_bounds_literal(*lower, values);
        let rendered = query_text(client, &render, &[&literal])?;
        assert_parses_to(&Type::INT8_ARRAY, &rendered, &Cell::Array(ArrayCell::I64(values.clone())))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn multidimensional_arrays_are_rejected_by_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select (array[$1::text[], $2::text[]])::text").await.unwrap();

    // `ArrayCell` can only represent a single dimension.
    let strategy = (1usize..=4).prop_flat_map(|cols| {
        (
            proptest::collection::vec(option::of(pg_text()), cols..=cols),
            proptest::collection::vec(option::of(pg_text()), cols..=cols),
        )
    });
    run_property("multidimensional text[] rejection", &strategy, |(first, second)| {
        let rendered = query_text(client, &render, &[first, second])?;
        let result = parse_text_cell(&Type::TEXT_ARRAY, &rendered);
        prop_assert!(
            result.is_err(),
            "codec accepted multidimensional array {:?} as {:?}",
            rendered,
            result
        );
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client
        .prepare("select ($1::int2)::text, ($2::int4)::text, ($3::oid)::text, ($4::uuid)::text")
        .await
        .unwrap();

    // `bool` is deliberately absent: the `bool::text` cast renders
    // `true`/`false` through a dedicated cast function, while replication and
    // COPY carry the `boolout` output function's `t`/`f`. The COPY property
    // covers booleans on the representative path.
    let strategy =
        (any::<i16>(), any::<i32>(), any::<u32>(), any::<u128>().prop_map(Uuid::from_u128));
    run_property("scalar text roundtrip", &strategy, |(i16v, i32v, oid, uuid)| {
        let rendered = query_texts(client, &render, &[i16v, i32v, oid, uuid])?;
        assert_parses_to(&Type::INT2, &rendered[0], &Cell::I16(*i16v))?;
        assert_parses_to(&Type::INT4, &rendered[1], &Cell::I32(*i32v))?;
        assert_parses_to(&Type::OID, &rendered[2], &Cell::U32(*oid))?;
        assert_parses_to(&Type::UUID, &rendered[3], &Cell::Uuid(*uuid))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn float_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::float8)::text, ($2::float4)::text").await.unwrap();

    let strategy = (any_f64(), any_f32());
    run_property("float text roundtrip", &strategy, |(f64v, f32v)| {
        let rendered = query_texts(client, &render, &[f64v, f32v])?;

        let Cell::F64(parsed64) = parse_text_cell(&Type::FLOAT8, &rendered[0]).map_err(|err| {
            TestCaseError::fail(format!("codec rejected {:?}: {err}", rendered[0]))
        })?
        else {
            return Err(TestCaseError::fail("expected f64 cell"));
        };
        prop_assert!(f64_matches(*f64v, parsed64), "float8 {f64v:?} parsed as {parsed64:?}");

        let Cell::F32(parsed32) = parse_text_cell(&Type::FLOAT4, &rendered[1]).map_err(|err| {
            TestCaseError::fail(format!("codec rejected {:?}: {err}", rendered[1]))
        })?
        else {
            return Err(TestCaseError::fail("expected f32 cell"));
        };
        prop_assert!(f32_matches(*f32v, parsed32), "float4 {f32v:?} parsed as {parsed32:?}");
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn float8_array_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::float8[])::text").await.unwrap();

    let strategy = proptest::collection::vec(option::of(any_f64()), 0..=8);
    run_property("float8[] text roundtrip", &strategy, |values| {
        let rendered = query_text(client, &render, &[values])?;
        let Cell::Array(ArrayCell::F64(parsed)) = parse_text_cell(&Type::FLOAT8_ARRAY, &rendered)
            .map_err(|err| {
            TestCaseError::fail(format!("codec rejected {rendered:?}: {err}"))
        })?
        else {
            return Err(TestCaseError::fail("expected f64 array cell"));
        };

        prop_assert_eq!(parsed.len(), values.len());
        for (expected, parsed) in values.iter().zip(&parsed) {
            prop_assert!(
                opt_f64_matches(*expected, *parsed),
                "float8[] {expected:?} parsed as {parsed:?}"
            );
        }
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::text::numeric)::text").await.unwrap();

    run_property("numeric text roundtrip", &numeric_literal(), |literal| {
        let rendered = query_text(client, &render, &[literal])?;
        let cell = parse_text_cell(&Type::NUMERIC, &rendered)
            .map_err(|err| TestCaseError::fail(format!("codec rejected {rendered:?}: {err}")))?;
        let Cell::Numeric(numeric) = &cell else {
            return Err(TestCaseError::fail(format!("expected numeric cell, got {cell:?}")));
        };

        // The parsed value must serialize back to exactly the canonical text
        // Postgres produced, and re-parsing that text must be stable.
        prop_assert_eq!(&numeric.to_string(), &rendered);
        let reparsed = parse_text_cell(&Type::NUMERIC, &numeric.to_string()).map_err(|err| {
            TestCaseError::fail(format!("codec rejected its own output {numeric}: {err}"))
        })?;
        prop_assert_eq!(&reparsed, &cell);
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn date_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::date)::text").await.unwrap();

    run_property("date text roundtrip", &pg_date(), |date| {
        let rendered = query_text(client, &render, &[date])?;
        assert_parses_to(&Type::DATE, &rendered, &Cell::Date(Date::Value(*date)))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn time_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::time)::text").await.unwrap();

    run_property("time text roundtrip", &pg_time(), |time| {
        let rendered = query_text(client, &render, &[time])?;
        assert_parses_to(&Type::TIME, &rendered, &Cell::Time(PgTime::Value(*time)))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamp_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::timestamp)::text").await.unwrap();

    let strategy = (pg_date(), pg_time()).prop_map(|(date, time)| NaiveDateTime::new(date, time));
    run_property("timestamp text roundtrip", &strategy, |timestamp| {
        let rendered = query_text(client, &render, &[timestamp])?;
        assert_parses_to(
            &Type::TIMESTAMP,
            &rendered,
            &Cell::Timestamp(Timestamp::Value(*timestamp)),
        )
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamptz_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::timestamptz)::text").await.unwrap();

    let strategy = (pg_date(), pg_time()).prop_map(|(date, time)| {
        DateTime::<Utc>::from_naive_utc_and_offset(NaiveDateTime::new(date, time), Utc)
    });
    run_property("timestamptz text roundtrip", &strategy, |timestamp| {
        let rendered = query_text(client, &render, &[timestamp])?;
        assert_parses_to(
            &Type::TIMESTAMPTZ,
            &rendered,
            &Cell::TimestampTz(Timestamp::Value(*timestamp)),
        )
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamptz_array_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::timestamptz[])::text").await.unwrap();

    // Rendered timestamptz array elements contain spaces, so they exercise the
    // quoted-element path of the array parser.
    let element = (pg_date(), pg_time()).prop_map(|(date, time)| {
        DateTime::<Utc>::from_naive_utc_and_offset(NaiveDateTime::new(date, time), Utc)
    });
    let strategy = proptest::collection::vec(option::of(element), 0..=8);
    run_property("timestamptz[] text roundtrip", &strategy, |values| {
        let rendered = query_text(client, &render, &[values])?;
        assert_parses_to(
            &Type::TIMESTAMPTZ_ARRAY,
            &rendered,
            &Cell::Array(ArrayCell::TimestampTz(
                values.iter().map(|value| value.map(Timestamp::Value)).collect(),
            )),
        )
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn timetz_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::text::timetz)::text").await.unwrap();

    let strategy = (pg_time(), -57_599i32..=57_599);
    run_property("timetz text roundtrip", &strategy, |(time, offset_seconds)| {
        let literal = timetz_literal(time, *offset_seconds);
        let rendered = query_text(client, &render, &[&literal])?;
        let expected = PgTimeTz::new(*time, FixedOffset::east_opt(*offset_seconds).unwrap());
        assert_parses_to(&Type::TIMETZ, &rendered, &Cell::TimeTz(expected))
    });
}

#[test]
fn parsed_json_preserves_destination_bytes() {
    let strategy = json_document(true, 0..=MAX_JSON_NESTING_DEPTH - JSON_TREE_MAX_DEPTH);

    run_property("parsed JSON wire compatibility", &strategy, |(document, whitespace)| {
        let text = document.to_text(whitespace);
        let reference: JsonValue = text.parse().unwrap();
        let parsed: Json = text.parse().unwrap();
        let expected = serde_json::to_vec(&reference).unwrap();

        let mut compact = Vec::new();
        parsed.write_compact(&mut compact).unwrap();

        prop_assert_eq!(&compact, &expected);
        prop_assert_eq!(parsed.to_string().into_bytes(), compact);
        prop_assert_eq!(serde_json::to_vec(&parsed).unwrap(), expected);
        prop_assert_eq!(parsed, Json::from(reference));

        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn jsonb_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::jsonb)::text").await.unwrap();

    run_property("jsonb text roundtrip", &jsonb_value(), |value| {
        let rendered = query_text(client, &render, &[value])?;
        assert_parses_to(&Type::JSONB, &rendered, &Cell::Json(value.clone().into()))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn bytea_array_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let render = client.prepare("select ($1::bytea[])::text").await.unwrap();

    // Rendered bytea array elements are quoted hex strings with doubled
    // backslashes, so they exercise the escape path of the array parser feeding
    // into the hex parser.
    let strategy = proptest::collection::vec(
        option::of(proptest::collection::vec(any::<u8>(), 0..=16)),
        0..=8,
    );
    run_property("bytea[] text roundtrip", &strategy, |values| {
        let rendered = query_text(client, &render, &[values])?;
        assert_parses_to(
            &Type::BYTEA_ARRAY,
            &rendered,
            &Cell::Array(ArrayCell::Bytes(values.clone())),
        )
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn enum_values_roundtrip_through_text_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();

    // Labels index into the set; the scalar pick and the array picks choose
    // labels by index so they always name existing enum values.
    let strategy = (
        proptest::collection::btree_set(enum_label(), 1..=6),
        any::<prop::sample::Index>(),
        proptest::collection::vec(option::of(any::<prop::sample::Index>()), 0..=6),
    );
    run_property("enum text roundtrip", &strategy, |(labels, pick, array_picks)| {
        let labels: Vec<String> = labels.iter().cloned().collect();
        let scalar = labels[pick.index(labels.len())].clone();
        let array: Vec<Option<String>> = array_picks
            .iter()
            .map(|pick| pick.as_ref().map(|pick| labels[pick.index(labels.len())].clone()))
            .collect();

        let quoted_labels =
            labels.iter().map(|label| pg_escape::quote_literal(label)).collect::<Vec<_>>();
        let (oid, array_oid, rendered_scalar, rendered_array) = block_on(async {
            client.execute("drop type if exists test.prop_enum cascade", &[]).await?;
            client
                .execute(
                    &format!("create type test.prop_enum as enum ({})", quoted_labels.join(", ")),
                    &[],
                )
                .await?;

            let row = client
                .query_one(
                    "select t.oid, t.typarray from pg_type t join pg_namespace n on n.oid = \
                     t.typnamespace where t.typname = 'prop_enum' and n.nspname = 'test'",
                    &[],
                )
                .await?;
            let oid: u32 = row.get(0);
            let array_oid: u32 = row.get(1);

            let row = client
                .query_one(
                    "select ($1::text)::test.prop_enum::text, ($2::text[])::test.prop_enum[]::text",
                    &[&scalar, &array],
                )
                .await?;

            Ok::<_, tokio_postgres::Error>((
                oid,
                array_oid,
                row.get::<_, String>(0),
                row.get::<_, String>(1),
            ))
        })
        .map_err(|err| TestCaseError::fail(format!("postgres enum setup failed: {err}")))?;

        let (enum_type, enum_array_type) = enum_types(labels, oid, array_oid);
        assert_parses_to(&enum_type, &rendered_scalar, &Cell::String(scalar))?;
        assert_parses_to(&enum_array_type, &rendered_array, &Cell::Array(ArrayCell::String(array)))
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_copy_chunks_are_exact_text_row_payloads() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    client
        .execute("create table test.copy_payload (id int8, value text, optional text)", &[])
        .await
        .unwrap();
    client
        .execute(
            "insert into test.copy_payload values (1, 'plain', null), (2, \
             E'tab\\tline\\nslash\\\\é', 'x')",
            &[],
        )
        .await
        .unwrap();

    let stream = client
        .copy_out("copy (select * from test.copy_payload order by id) to stdout with (format text)")
        .await
        .unwrap();
    futures::pin_mut!(stream);
    let mut rows = Vec::new();
    while let Some(row) = stream.next().await {
        rows.push(row.unwrap().to_vec());
    }

    assert_eq!(
        rows,
        vec![b"1\tplain\t\\N\n".to_vec(), "2\ttab\\tline\\nslash\\\\é\tx\n".as_bytes().to_vec(),]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_rows_roundtrip_through_copy_codec() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    client
        .execute(
            "create table test.copy_roundtrip (a text, b text[], c int8, d float8, e timestamptz, \
             f bytea, g bool)",
            &[],
        )
        .await
        .unwrap();
    let insert = client
        .prepare("insert into test.copy_roundtrip values ($1, $2, $3, $4, $5, $6, $7)")
        .await
        .unwrap();

    let column_schemas = vec![
        ColumnSchema::new("a".to_owned(), Type::TEXT, -1, 1, true),
        ColumnSchema::new("b".to_owned(), Type::TEXT_ARRAY, -1, 2, true),
        ColumnSchema::new("c".to_owned(), Type::INT8, -1, 3, true),
        ColumnSchema::new("d".to_owned(), Type::FLOAT8, -1, 4, true),
        ColumnSchema::new("e".to_owned(), Type::TIMESTAMPTZ, -1, 5, true),
        ColumnSchema::new("f".to_owned(), Type::BYTEA, -1, 6, true),
        ColumnSchema::new("g".to_owned(), Type::BOOL, -1, 7, true),
    ];

    // NaN is excluded because expected-value comparison uses Cell equality;
    // the float property covers NaN with bit-level comparison.
    let float = any_f64().prop_filter("NaN breaks Cell equality", |f| !f.is_nan());
    let timestamptz = (pg_date(), pg_time()).prop_map(|(date, time)| {
        DateTime::<Utc>::from_naive_utc_and_offset(NaiveDateTime::new(date, time), Utc)
    });
    let strategy = (
        option::of(pg_text()),
        option::of(pg_text_array()),
        option::of(any::<i64>()),
        option::of(float),
        option::of(timestamptz),
        option::of(proptest::collection::vec(any::<u8>(), 0..=16)),
        option::of(any::<bool>()),
    );
    run_property("copy row roundtrip", &strategy, |(text, array, int, float, tstz, bytes, b)| {
        let row_bytes = block_on(async {
            client.execute("delete from test.copy_roundtrip", &[]).await?;
            client.execute(&insert, &[text, array, int, float, tstz, bytes, b]).await?;
            copy_single_row(client, "copy test.copy_roundtrip to stdout").await
        })
        .map_err(|err| TestCaseError::fail(format!("postgres copy failed: {err}")))?;

        let row = parse_copy_row(&row_bytes, &column_schemas).map_err(|err| {
            TestCaseError::fail(format!("codec rejected copy row {row_bytes:?}: {err}"))
        })?;

        let expected = vec![
            text.clone().map_or(Cell::Null, Cell::String),
            array.clone().map_or(Cell::Null, |values| Cell::Array(ArrayCell::String(values))),
            int.map_or(Cell::Null, Cell::I64),
            float.map_or(Cell::Null, Cell::F64),
            tstz.map_or(Cell::Null, |value| Cell::TimestampTz(Timestamp::Value(value))),
            bytes.clone().map_or(Cell::Null, Cell::Bytes),
            b.map_or(Cell::Null, Cell::Bool),
        ];
        prop_assert_eq!(row.values(), expected.as_slice());
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn json_and_jsonb_values_decode_to_their_jsonb_meaning() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let statements = JsonRenderStatements::prepare(client).await;

    // Nesting stops at serde_json's recursion limit. Deeper documents, which
    // Postgres accepts, fail with a typed error covered by
    // `json_nested_past_serde_recursion_limit_is_an_unsupported_source_value`.
    // Decoding them is covered by
    // `deep_json_values_decode_to_their_jsonb_meaning`.
    let strategy = json_document(true, 0..=MAX_JSON_NESTING_DEPTH - JSON_TREE_MAX_DEPTH);
    run_property("json/jsonb decode", &strategy, |(document, whitespace)| {
        check_json_document(client, &statements, document, whitespace)
    });
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "known limitation: json nested deeper than 127 levels fails with UnsupportedSourceValue \
            instead of decoding"]
async fn deep_json_values_decode_to_their_jsonb_meaning() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let statements = JsonRenderStatements::prepare(client).await;

    let strategy = json_document(true, MAX_JSON_NESTING_DEPTH + 1..=300);
    run_property("deep json/jsonb decode", &strategy, |(document, whitespace)| {
        check_json_document(client, &statements, document, whitespace)
    });
}

/// Postgres accepts this document as both json and jsonb, so the codec must
/// name the limit instead of failing as if the value were malformed.
#[tokio::test(flavor = "multi_thread")]
async fn json_nested_past_serde_recursion_limit_is_an_unsupported_source_value() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();

    let depth = MAX_JSON_NESTING_DEPTH + 1;
    let document = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
    for typ in [Type::JSON, Type::JSONB] {
        let rendered: String = client
            .query_one(&format!("select ($1::text::{typ})::text"), &[&document])
            .await
            .unwrap()
            .get(0);

        let error = parse_text_cell(&typ, &rendered).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedSourceValue, "{typ}");
    }
}

/// Postgres accepts dates up to 5874897 AD and timestamps up to 294276 AD, past
/// chrono's last year, so the codec must name the limit instead of failing as
/// if the value were malformed.
#[tokio::test(flavor = "multi_thread")]
async fn calendar_value_past_chrono_range_is_an_unsupported_source_value() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();

    for (typ, last, first_past) in [
        (Type::DATE, "262142-12-31", "262143-01-01"),
        (Type::TIMESTAMP, "262142-12-31 23:59:59.999999", "262143-01-01 00:00:00"),
        (Type::TIMESTAMPTZ, "262142-12-31 00:00:00+00", "262143-01-01 00:00:00+00"),
    ] {
        let render = |literal: &'static str| {
            let typ = typ.clone();
            async move {
                client
                    .query_one(&format!("select ($1::text::{typ})::text"), &[&literal])
                    .await
                    .unwrap()
                    .get::<_, String>(0)
            }
        };

        let rendered = render(last).await;
        parse_text_cell(&typ, &rendered).unwrap();

        let rendered = render(first_past).await;
        let error = parse_text_cell(&typ, &rendered).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedSourceValue, "{typ} {rendered}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn json_array_elements_match_element_wise_parse() {
    check_array_element_law("json", Type::JSON, Type::JSON_ARRAY, json_literal(true)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn jsonb_array_elements_match_element_wise_parse() {
    check_array_element_law("jsonb", Type::JSONB, Type::JSONB_ARRAY, json_literal(false)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn timetz_array_elements_match_element_wise_parse() {
    check_array_element_law("timetz", Type::TIMETZ, Type::TIMETZ_ARRAY, timetz_text_literal())
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn date_array_elements_match_element_wise_parse() {
    check_array_element_law("date", Type::DATE, Type::DATE_ARRAY, date_literal()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_array_elements_match_element_wise_parse() {
    check_array_element_law("numeric", Type::NUMERIC, Type::NUMERIC_ARRAY, numeric_literal()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uuid_array_elements_match_element_wise_parse() {
    check_array_element_law("uuid", Type::UUID, Type::UUID_ARRAY, uuid_literal()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn interval_array_elements_match_element_wise_parse() {
    check_array_element_law("interval", Type::INTERVAL, Type::INTERVAL_ARRAY, interval_literal())
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn inet_array_elements_match_element_wise_parse() {
    check_array_element_law("inet", Type::INET, Type::INET_ARRAY, inet_literal()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn money_array_elements_match_element_wise_parse() {
    check_array_element_law("money", Type::MONEY, Type::MONEY_ARRAY, money_literal()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn varchar_array_elements_match_element_wise_parse() {
    check_array_element_law("varchar", Type::VARCHAR, Type::VARCHAR_ARRAY, varchar_literal()).await;
}
