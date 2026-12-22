//! Write a document as compact UTF-8 bytes, formatted text or embedded JSON.

use std::{
    cell::RefCell,
    collections::TryReserveError,
    fmt,
    io::{self, Write},
};

use jiter::{JsonBuffer, JsonWriter};
use serde_core::{
    Serialize, Serializer,
    ser::{Error, SerializeMap, SerializeSeq},
};
use serde_json::value::RawValue;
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

/// Writes escaped strings and containers directly into the caller's buffer.
fn write_buffered(
    output: &mut Vec<u8>,
    text_len: usize,
    node_bytes: usize,
    write: impl FnOnce(&mut JsonWriter<'_>) -> Result<(), TryReserveError>,
) -> io::Result<()> {
    // For large strings, leave one writer step for the surrounding structure.
    // Dense containers can expand far beyond the stored text, so let the
    // writer grow those buffers as it goes.
    let step = Vec::<u8>::MAX_STEP.get();
    if text_len > MAX_SCRATCH_BYTES && node_bytes <= step && output.is_empty() {
        output.try_reserve_exact(text_len + step)?;
    }

    let mut writer = JsonWriter::new(output);
    write(&mut writer)?;
    writer.finish();

    Ok(())
}

impl Json {
    /// Appends one compact UTF-8 JSON value to `output` without a separator.
    ///
    /// Call [`Vec::clear`] before writing each field to reuse the allocation
    /// when the destination needs the encoded length before the payload.
    ///
    /// # Errors
    ///
    /// Returns an error if the buffer cannot grow or serialization fails.
    /// The buffer may contain a partial value on error.
    pub fn write_compact(&self, output: &mut Vec<u8>) -> io::Result<()> {
        match &self.0 {
            Storage::Flat(doc) => {
                write_buffered(output, doc.text.len(), size_of_val(doc.nodes.as_ref()), |writer| {
                    doc.root().write_json(writer)
                })
            }
            Storage::Single(RootValue::String(s)) => {
                write_buffered(output, s.len(), 0, |writer| writer.write_str(s))
            }
            Storage::Single(RootValue::Null) => output.write_all(b"null"),
            Storage::Single(RootValue::Bool(true)) => output.write_all(b"true"),
            Storage::Single(RootValue::Bool(false)) => output.write_all(b"false"),
            Storage::Single(RootValue::Integer(i)) => write!(output, "{i}"),
            Storage::Single(RootValue::Number(n)) => output.write_all(n.as_bytes()),
            Storage::Single(RootValue::EmptyArray) => output.write_all(b"[]"),
            Storage::Single(RootValue::EmptyObject) => output.write_all(b"{}"),
            Storage::Single(RootValue::Oversized(v)) => {
                serde_json::to_writer(output, v).map_err(Into::into)
            }
        }
    }
}

thread_local! {
    /// Scratch storage for formatters that cannot supply a byte buffer.
    static OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Formats compact JSON by default and indents it with the alternate `{:#}`
/// format.
impl fmt::Display for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            return f.write_str(&serde_json::to_string_pretty(self).map_err(|_| fmt::Error)?);
        }

        // Only strings and containers need an escaping buffer.
        match &self.0 {
            Storage::Flat(_) | Storage::Single(RootValue::String(_)) => {}
            Storage::Single(RootValue::Null) => return f.write_str("null"),
            Storage::Single(RootValue::Bool(v)) => return write!(f, "{v}"),
            Storage::Single(RootValue::Integer(i)) => return write!(f, "{i}"),
            Storage::Single(RootValue::Number(n)) => return f.write_str(n),
            Storage::Single(RootValue::EmptyArray) => return f.write_str("[]"),
            Storage::Single(RootValue::EmptyObject) => return f.write_str("{}"),
            Storage::Single(RootValue::Oversized(v)) => return fmt::Display::fmt(v, f),
        }

        // A formatter may recursively format another document on this thread.
        let mut bytes = OUTPUT.take();
        bytes.clear();
        self.write_compact(&mut bytes).map_err(|_| fmt::Error)?;

        let result = f.write_str(from_utf8(&bytes).map_err(|_| fmt::Error)?);

        if bytes.capacity() <= MAX_SCRATCH_BYTES {
            OUTPUT.set(bytes);
        }

        result
    }
}
