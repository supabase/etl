//! Traverse the same borrowed children for embedded JSON, compact text and
//! checked conversion to [`serde_json::Value`].

use std::{cell::RefCell, collections::TryReserveError, fmt};

use jiter::JsonWriter;
use serde_core::{
    Serialize, Serializer,
    ser::{Error, SerializeMap, SerializeSeq},
};
use serde_json::{Number, Value, value::RawValue};
use simdutf8::basic::from_utf8;

use crate::{Json, MAX_SCRATCH_BYTES, NodeRef, RootValue, Storage, node::Node};

/// Emits a validated number as a JSON token without rounding or quoting it.
fn serialize_number<S: Serializer>(text: &str, serializer: S) -> Result<S::Ok, S::Error> {
    let number: &RawValue = serde_json::from_str(text).map_err(S::Error::custom)?;
    number.serialize(serializer)
}

/// Visits the borrowed children of one node using the caller’s serializer.
impl Serialize for NodeRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let doc = self.document;

        match self.node {
            Node::Bound(_) | Node::ShortKey(..) => unreachable!("metadata is never a value"),
            Node::Null => serializer.serialize_unit(),
            Node::Bool(v) => serializer.serialize_bool(v),
            Node::Integer(i) => serializer.serialize_i32(i),
            Node::String(span) => serializer.serialize_str(doc.text(span)),
            Node::Number(span) => serialize_number(doc.text(span), serializer),
            Node::Array(span) => serializer.collect_seq(doc.children(span)),
            Node::Object(span) => {
                let pairs = doc.pairs(span);
                let mut map = serializer.serialize_map(Some(pairs.len()))?;

                for (key, value) in pairs {
                    map.serialize_entry(key, &value)?;
                }

                map.end()
            }
        }
    }
}

/// Embeds a document in a JSON payload, preserving native JSON types.
/// Exact numeric tokens require a serializer that supports
/// [`serde_json::value::RawValue`].
impl Serialize for Json {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.0 {
            Storage::Flat(doc) => doc.root().serialize(serializer),
            Storage::Single(RootValue::Null) => serializer.serialize_unit(),
            Storage::Single(RootValue::Bool(b)) => serializer.serialize_bool(*b),
            Storage::Single(RootValue::Integer(i)) => serializer.serialize_i32(*i),
            Storage::Single(RootValue::String(s)) => serializer.serialize_str(s),
            Storage::Single(RootValue::Number(n)) => serialize_number(n, serializer),
            Storage::Single(RootValue::EmptyArray) => serializer.serialize_seq(Some(0))?.end(),
            Storage::Single(RootValue::EmptyObject) => serializer.serialize_map(Some(0))?.end(),
            Storage::Single(RootValue::Oversized(v)) => v.serialize(serializer),
        }
    }
}

impl NodeRef<'_> {
    /// Writes one subtree directly to the compact text writer.
    fn write_json(self, writer: &mut JsonWriter<'_>) -> Result<(), TryReserveError> {
        let doc = self.document;

        match self.node {
            Node::Bound(_) | Node::ShortKey(..) => unreachable!("metadata is never a value"),
            Node::Null => writer.write_null(),
            Node::Bool(value) => writer.write_bool(value),
            Node::Integer(value) => writer.write_i64(i64::from(value)),
            // Only validated, normalized JSON number tokens reach this variant.
            Node::Number(span) => writer.write_raw(doc.text(span)),
            Node::String(span) => writer.write_str(doc.text(span)),
            Node::Array(span) => {
                writer.start_array()?;

                for child in doc.children(span) {
                    child.write_json(writer)?;
                }

                writer.end_array()
            }
            Node::Object(span) => {
                writer.start_object()?;

                for (key, value) in doc.pairs(span) {
                    writer.write_key(key)?;
                    value.write_json(writer)?;
                }

                writer.end_object()
            }
        }
    }
}

thread_local! {
    /// Scratch storage for a single formatting call on this thread.
    static OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writes compact text using a reusable byte buffer.
///
/// Takes ownership of the buffer before calling the external formatter.
/// This permits the formatter to recursively format another document.
fn format_compact(
    f: &mut fmt::Formatter<'_>,
    write: impl FnOnce(&mut JsonWriter<'_>) -> Result<(), TryReserveError>,
) -> fmt::Result {
    let mut bytes = OUTPUT.take();
    bytes.clear();

    let mut writer = JsonWriter::new(&mut bytes);
    write(&mut writer).map_err(|_| fmt::Error)?;
    writer.finish();

    let result = f.write_str(from_utf8(&bytes).map_err(|_| fmt::Error)?);

    if bytes.capacity() <= MAX_SCRATCH_BYTES {
        OUTPUT.set(bytes);
    }

    result
}

/// Formats compact JSON by default and indents it with the alternate `{:#}`
/// format.
impl fmt::Display for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            return f.write_str(&serde_json::to_string_pretty(self).map_err(|_| fmt::Error)?);
        }

        match &self.0 {
            Storage::Flat(doc) => format_compact(f, |writer| doc.root().write_json(writer)),
            Storage::Single(RootValue::String(s)) => {
                format_compact(f, |writer| writer.write_str(s))
            }
            Storage::Single(RootValue::Null) => f.write_str("null"),
            Storage::Single(RootValue::Bool(v)) => write!(f, "{v}"),
            Storage::Single(RootValue::Integer(i)) => write!(f, "{i}"),
            Storage::Single(RootValue::Number(n)) => f.write_str(n),
            Storage::Single(RootValue::EmptyArray) => f.write_str("[]"),
            Storage::Single(RootValue::EmptyObject) => f.write_str("{}"),
            Storage::Single(RootValue::Oversized(v)) => fmt::Display::fmt(v, f),
        }
    }
}

/// Rejects a conversion to [`serde_json::Number`] that changes the token.
fn exact_number(text: &str) -> serde_json::Result<Value> {
    let number: Number = text.parse()?;

    if number.to_string() != text {
        return Err(serde_json::Error::custom(
            "Number cannot be represented losslessly by serde_json::Value",
        ));
    }

    Ok(Value::Number(number))
}

impl NodeRef<'_> {
    /// Materializes one subtree only when the caller requests an editable
    /// value.
    fn into_value(self) -> serde_json::Result<Value> {
        let doc = self.document;

        Ok(match self.node {
            Node::Null => Value::Null,
            Node::Bool(v) => Value::Bool(v),
            Node::Integer(i) => Value::from(i),
            Node::String(span) => Value::String(doc.text(span).to_owned()),
            Node::Number(span) => exact_number(doc.text(span))?,
            Node::Array(span) => {
                Value::Array(doc.children(span).map(NodeRef::into_value).collect::<Result<_, _>>()?)
            }
            Node::Object(span) => Value::Object(
                doc.pairs(span)
                    .map(|(key, value)| Ok((key.to_owned(), value.into_value()?)))
                    .collect::<serde_json::Result<_>>()?,
            ),
            Node::Bound(_) | Node::ShortKey(..) => unreachable!("metadata is never a value"),
        })
    }
}

/// Converts an owned document to an editable JSON tree.
impl TryFrom<Json> for Value {
    type Error = serde_json::Error;

    /// Reuses standalone strings and reconstructs nested containers.
    ///
    /// # Errors
    ///
    /// Returns an error if [`serde_json::Value`] would change a numeric token.
    fn try_from(value: Json) -> Result<Self, Self::Error> {
        Ok(match value.0 {
            Storage::Flat(doc) => return doc.root().into_value(),
            Storage::Single(RootValue::Null) => Value::Null,
            Storage::Single(RootValue::Bool(v)) => Value::Bool(v),
            Storage::Single(RootValue::Integer(i)) => Value::from(i),
            Storage::Single(RootValue::String(s)) => Value::String(s.into_string()),
            Storage::Single(RootValue::Number(n)) => exact_number(&n)?,
            Storage::Single(RootValue::EmptyArray) => Value::Array(Vec::new()),
            Storage::Single(RootValue::EmptyObject) => Value::Object(Default::default()),
            Storage::Single(RootValue::Oversized(v)) => *v,
        })
    }
}
