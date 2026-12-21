//! Exceptional inputs need a temporary tree. A map releases overwritten
//! subtrees immediately, and number tokens retain their original precision.

use std::collections::BTreeMap;

use jiter::{Jiter, Peek};
use serde_core::de::Error;
use serde_json::{Value, value::RawValue};

use crate::{Json, MAX_JSON_NESTING_DEPTH, decode::DocumentBuilder, node::Node};

/// Temporary representation for repeated keys and numbers beyond jiter's
/// digit limit. Number strings keep all digits until the document is built.
enum FallbackValue {
    Number(Box<str>),
    Array(Vec<Self>),
    Object(BTreeMap<String, Self>),
    String(String),
    Bool(bool),
    Null,
}

impl FallbackValue {
    /// Reads exactly one value, checking for trailing input after the root.
    fn parse(mut input: &str, depth_left: usize) -> Option<Self> {
        let mut parser = Jiter::new(input.as_bytes());
        let peek = parser.peek().ok()?;
        let value = Self::read(&mut parser, &mut input, peek, depth_left)?;
        parser.finish().ok()?;

        Some(value)
    }

    /// Reads a subtree while replacing duplicate keys in source order.
    ///
    /// `input` is the slice backing the current parser. After an oversized
    /// number, both advance to the remaining suffix so later offsets stay
    /// valid.
    fn read<'a>(
        parser: &mut Jiter<'a>,
        input: &mut &'a str,
        peek: Peek,
        depth_left: usize,
    ) -> Option<Self> {
        match peek {
            Peek::Array => {
                let depth_left = depth_left.checked_sub(1)?;
                let mut values = Vec::new();
                let mut next = parser.known_array().ok()?;

                while let Some(peek) = next {
                    values.push(Self::read(parser, input, peek, depth_left)?);
                    next = parser.array_step().ok()?;
                }

                Some(Self::Array(values))
            }
            Peek::Object => {
                let depth_left = depth_left.checked_sub(1)?;
                let mut fields = BTreeMap::new();
                let mut next = parser.known_object().ok()?;

                while let Some(key) = next {
                    let key = key.to_owned();
                    let peek = parser.peek().ok()?;
                    fields.insert(key, Self::read(parser, input, peek, depth_left)?);
                    next = parser.next_key().ok()?;
                }

                Some(Self::Object(fields))
            }
            _ if peek.is_num() => {
                let start = parser.current_index();
                if let Ok(bytes) = parser.known_number_bytes(peek) {
                    return Some(Self::Number(str::from_utf8(bytes).ok()?.into()));
                }

                // Validate an arbitrarily long number without passing through
                // a float, then resume jiter immediately after this token.
                let suffix = input.get(start..)?;
                let mut stream =
                    serde_json::Deserializer::from_str(suffix).into_iter::<&RawValue>();
                let token = stream.next()?.ok()?.get();

                *input = suffix.get(stream.byte_offset()..)?;
                *parser = Jiter::new(input.as_bytes());

                Some(Self::Number(token.into()))
            }
            Peek::String => Some(Self::String(parser.known_str().ok()?.to_owned())),
            Peek::True | Peek::False => Some(Self::Bool(parser.known_bool(peek).ok()?)),
            Peek::Null => {
                parser.known_null().ok()?;
                Some(Self::Null)
            }
            _ => None,
        }
    }
}

impl DocumentBuilder {
    /// Flattens only the entries that survived duplicate replacement.
    fn import_fallback(&mut self, value: &FallbackValue) -> Option<Node> {
        match value {
            FallbackValue::Number(number) => self.number(number),
            FallbackValue::Null => Some(Node::Null),
            FallbackValue::Bool(v) => Some(Node::Bool(*v)),
            FallbackValue::String(v) => self.text(v).map(Node::String),
            FallbackValue::Array(values) => self.import_array(values, Self::import_fallback),
            FallbackValue::Object(entries) => self.import_object(entries, Self::import_fallback),
        }
    }
}

/// Retries inputs that could not be decoded directly into flat storage.
///
/// # Errors
///
/// Returns the parser error for invalid input or an error if the resulting
/// document exceeds the offset range.
pub(super) fn parse(input: &str) -> serde_json::Result<Json> {
    let Some(value) = FallbackValue::parse(input, MAX_JSON_NESTING_DEPTH) else {
        // Keep serde_json's error classification and position when available.
        // Its accepted inputs depend on the features selected by the
        // application.
        return Err(serde_json::from_str::<Value>(input)
            .err()
            .unwrap_or_else(|| serde_json::Error::custom("Invalid JSON value")));
    };

    let mut builder = DocumentBuilder::default();
    let root = builder
        .import_fallback(&value)
        .ok_or_else(|| serde_json::Error::custom("JSON document exceeds the offset range"))?;

    Ok(builder.finish(root))
}
