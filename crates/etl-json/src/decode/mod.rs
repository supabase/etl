//! Decode directly into flat storage. Only exceptional inputs need the
//! temporary tree in [`fallback`].
//!
//! Each open container remembers its starting index in a work stack. For
//! `{"a":[1,true]}`, the builder stores the two array elements first, then the
//! key and array reference, then the root object. The completed document
//! retains only the final slots and any text they reference.

mod fallback;

use std::{cell::RefCell, mem, str::FromStr};

use jiter::{Jiter, Peek};
use serde_core::{Deserialize, Deserializer, de::Error};
use serde_json::{Value, value::RawValue};

use crate::{
    Document, Json, MAX_JSON_NESTING_DEPTH, MAX_SCRATCH_BYTES, RootValue, Storage,
    node::{Node, Span},
};

thread_local! {
    /// Worker-local storage reused between fields. Completed documents own their buffers.
    static SCRATCH: RefCell<DocumentBuilder> = RefCell::default();
}

/// Buffer lengths before writing the last object entry, including its key.
struct EntryStart {
    nodes: usize,
    text: usize,
    key: Node,
}

/// Completed children go into `nodes` and `text`. While a container is open,
/// its immediate children wait on a stack. Closing it copies those children
/// into one contiguous range, even when they have nested children of their own.
#[derive(Default)]
struct DocumentBuilder {
    nodes: Vec<Node>,
    text: String,
    array_items: Vec<Node>,
    object_entries: Vec<(Node, Node)>,
    /// Reusable jiter buffer for unescaping strings.
    string_tape: Vec<u8>,
}

impl DocumentBuilder {
    /// Appends decoded UTF-8 and returns its range in the document text.
    fn text(&mut self, value: &str) -> Option<Span> {
        let span = Span::new(&mut self.nodes, self.text.len(), value.len())?;
        self.text.push_str(value);

        Some(span)
    }

    /// Stores short keys inline and longer keys alongside string values.
    fn key(&mut self, key: &str) -> Option<Node> {
        Node::inline_key(key).or_else(|| self.text(key).map(Node::String))
    }

    /// Stores a validated number as an inline integer or an exact decimal
    /// token.
    fn number(&mut self, text: &str) -> Option<Node> {
        // Parsing -0 as an integer would lose the sign.
        if text != "-0"
            && let Ok(i) = text.parse()
        {
            return Some(Node::Integer(i));
        }

        // Match serde_json's exponent spelling without rounding through f64.
        if let Some((mantissa, exponent)) = text.split_once(['e', 'E']) {
            let start = self.text.len();

            self.text.push_str(mantissa);
            self.text.push('e');
            if !exponent.starts_with(['+', '-']) {
                self.text.push('+');
            }
            self.text.push_str(exponent);

            return Span::new(&mut self.nodes, start, self.text.len() - start).map(Node::Number);
        }

        self.text(text).map(Node::Number)
    }

    /// Moves the current array’s direct children from the stack into the
    /// document.
    fn finish_array(&mut self, start: usize) -> Option<Node> {
        let items = &self.array_items[start..];
        let offset = self.nodes.len();

        self.nodes.extend_from_slice(items);

        let span = Span::new(&mut self.nodes, offset, items.len())?;
        self.array_items.truncate(start);

        Some(Node::Array(span))
    }

    /// Match the key order of serde_json's default map. Once sorted, a
    /// duplicate requires reparsing in source order to keep its last value.
    fn sort_unique_keys(&mut self, start: usize) -> Option<()> {
        let entries = &mut self.object_entries[start..];
        let text = &self.text;
        let nodes = &self.nodes;

        entries.sort_unstable_by(|(a, _), (b, _)| {
            a.key_bytes(text, nodes).cmp(b.key_bytes(text, nodes))
        });

        let duplicate = entries.array_windows().any(|[(left, _), (right, _)]| {
            left.key_bytes(text, nodes) == right.key_bytes(text, nodes)
        });
        if duplicate {
            return None;
        }

        Some(())
    }

    /// Writes sorted key and value pairs into consecutive slots.
    fn finish_object(&mut self, start: usize) -> Option<Node> {
        self.sort_unique_keys(start)?;

        let entries = &self.object_entries[start..];
        let offset = self.nodes.len();

        self.nodes.reserve(entries.len() * 2);
        for &(key, child) in entries {
            self.nodes.extend([key, child]);
        }

        let span = Span::new(&mut self.nodes, offset, entries.len() * 2)?;
        self.object_entries.truncate(start);

        Some(Node::Object(span))
    }

    /// Recheck large objects as they double in size. This bounds the space
    /// used by alternating duplicate keys without a hash table on every row.
    fn should_check_duplicates(&self, count: usize) -> bool {
        // With two entries any duplicate is adjacent and already handled.
        count > 2
            && count.is_power_of_two()
            && count * size_of::<(Node, Node)>()
                + self.nodes.len() * size_of::<Node>()
                + self.text.len()
                >= MAX_SCRATCH_BYTES
    }

    /// Reads an array in source order without allocating a vector per level.
    fn read_array(&mut self, parser: &mut Jiter<'_>, depth_left: usize) -> Option<Node> {
        let start = self.array_items.len();
        let mut next = parser.known_array().ok()?;

        while let Some(peek) = next {
            let child = self.read_value(parser, peek, depth_left)?;
            self.array_items.push(child);
            next = parser.array_step().ok()?;
        }

        self.finish_array(start)
    }

    /// Reads one object, reclaiming overwritten adjacent entries immediately.
    fn read_object(&mut self, parser: &mut Jiter<'_>, depth_left: usize) -> Option<Node> {
        let start = self.object_entries.len();
        let mut next = parser.known_object().ok()?;
        let mut previous = None;
        while let Some(key) = next {
            // The previous entry still owns the tail of both buffers. Rewind
            // them before reading a replacement, including any descendants.
            if let Some(EntryStart { nodes, text, key: previous_key }) = previous
                && previous_key.key_bytes(&self.text, &self.nodes) == key.as_bytes()
            {
                self.object_entries.pop();
                self.nodes.truncate(nodes);
                self.text.truncate(text);
            }

            if self.should_check_duplicates(self.object_entries.len() - start) {
                self.sort_unique_keys(start)?;
            }

            let nodes = self.nodes.len();
            let text = self.text.len();

            let key = self.key(key)?;
            let peek = parser.peek().ok()?;
            let child = self.read_value(parser, peek, depth_left)?;

            self.object_entries.push((key, child));
            previous = Some(EntryStart { nodes, text, key });
            next = parser.next_key().ok()?;
        }

        self.finish_object(start)
    }

    /// Decodes one token or container. Only arrays and objects spend a level of
    /// `depth_left`.
    fn read_value(
        &mut self,
        parser: &mut Jiter<'_>,
        peek: Peek,
        depth_left: usize,
    ) -> Option<Node> {
        match peek {
            Peek::Null => {
                parser.known_null().ok()?;
                Some(Node::Null)
            }
            Peek::True | Peek::False => Some(Node::Bool(parser.known_bool(peek).ok()?)),
            Peek::String => self.text(parser.known_str().ok()?).map(Node::String),
            Peek::Array => self.read_array(parser, depth_left.checked_sub(1)?),
            Peek::Object => self.read_object(parser, depth_left.checked_sub(1)?),
            _ if peek.is_num() => {
                let bytes = parser.known_number_bytes(peek).ok()?;
                self.number(str::from_utf8(bytes).ok()?)
            }
            _ => None,
        }
    }

    /// Flattens an existing array using the element decoder for its source
    /// tree.
    fn import_array<T>(
        &mut self,
        values: &[T],
        import: impl Fn(&mut Self, &T) -> Option<Node>,
    ) -> Option<Node> {
        let start = self.array_items.len();

        for value in values {
            let child = import(self, value)?;
            self.array_items.push(child);
        }

        self.finish_array(start)
    }

    /// Flattens existing key-value pairs using the same ordering as parsed
    /// objects.
    fn import_object<'a, T: 'a>(
        &mut self,
        entries: impl IntoIterator<Item = (&'a String, &'a T)>,
        import: impl Fn(&mut Self, &T) -> Option<Node>,
    ) -> Option<Node> {
        let start = self.object_entries.len();

        for (key, value) in entries {
            let key = self.key(key)?;
            let child = import(self, value)?;
            self.object_entries.push((key, child));
        }

        self.finish_object(start)
    }

    /// Imports a [`serde_json::Value`] without serializing the entire tree.
    fn import_value(&mut self, value: &Value) -> Option<Node> {
        match value {
            Value::Null => Some(Node::Null),
            Value::Bool(v) => Some(Node::Bool(*v)),
            Value::Number(n) => self.number(&n.to_string()),
            Value::String(s) => self.text(s).map(Node::String),
            Value::Array(values) => self.import_array(values, Self::import_value),
            Value::Object(entries) => self.import_object(entries, Self::import_value),
        }
    }

    /// Freezes the node buffer, retaining small allocations for the next field.
    fn finish_nodes(&mut self) -> Box<[Node]> {
        if self.nodes.capacity() * size_of::<Node>() > MAX_SCRATCH_BYTES {
            mem::take(&mut self.nodes).into_boxed_slice()
        } else {
            self.nodes.as_slice().into()
        }
    }

    /// Transfers large strings directly and keeps small scratch buffers
    /// reusable.
    fn finish_text(&mut self) -> Box<str> {
        if self.text.capacity() > MAX_SCRATCH_BYTES {
            mem::take(&mut self.text).into_boxed_str()
        } else {
            self.text.as_str().into()
        }
    }

    /// Builds an owned [`crate::Json`], omitting the node buffer for standalone
    /// roots.
    fn finish(&mut self, root: Node) -> Json {
        let value = match root {
            Node::Null => RootValue::Null,
            Node::Bool(v) => RootValue::Bool(v),
            Node::Integer(i) => RootValue::Integer(i),
            Node::String(_) => RootValue::String(self.finish_text()),
            Node::Number(_) => RootValue::Number(self.finish_text()),
            Node::Array(span) if span.is_empty() => RootValue::EmptyArray,
            Node::Object(span) if span.is_empty() => RootValue::EmptyObject,
            _ => {
                self.nodes.push(root);
                return Json(Storage::Flat(Document {
                    nodes: self.finish_nodes(),
                    text: self.finish_text(),
                }));
            }
        };

        Json(Storage::Single(value))
    }

    /// Attempts direct decoding and resets the builder on either outcome.
    /// A missing result asks [`fallback::parse`] to retry or report a syntax
    /// error.
    fn parse(&mut self, input: &str) -> Option<Json> {
        let mut parser = Jiter::with_tape(input.as_bytes(), mem::take(&mut self.string_tape));

        let root = parser
            .peek()
            .ok()
            .and_then(|peek| self.read_value(&mut parser, peek, MAX_JSON_NESTING_DEPTH))
            .filter(|_| parser.finish().is_ok());
        self.string_tape = parser.into_tape();

        let result = root.map(|root| self.finish(root));

        self.reset();

        result
    }

    /// Clears completed or partial work and releases oversized scratch buffers.
    fn reset(&mut self) {
        let capacity = self.text.capacity()
            + self.string_tape.capacity()
            + (self.nodes.capacity() + self.array_items.capacity()) * size_of::<Node>()
            + self.object_entries.capacity() * size_of::<(Node, Node)>();

        if capacity > MAX_SCRATCH_BYTES {
            *self = Self::default();
        } else {
            self.nodes.clear();
            self.text.clear();
            self.object_entries.clear();
            self.array_items.clear();
        }
    }
}

/// Parses one complete JSON document from Postgres text.
impl FromStr for Json {
    type Err = serde_json::Error;

    /// Accepts surrounding whitespace and rejects trailing tokens.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed JSON, excessive nesting or an
    /// unrepresentable range.
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        // Common complete literals need no scratch space. Whitespace and
        // all other input still go through the normal parser.
        match input {
            "null" => return Ok(Self::default()),
            "true" => return Ok(Self(Storage::Single(RootValue::Bool(true)))),
            "false" => return Ok(Self(Storage::Single(RootValue::Bool(false)))),
            "[]" => return Ok(Self(Storage::Single(RootValue::EmptyArray))),
            "{}" => return Ok(Self(Storage::Single(RootValue::EmptyObject))),
            _ => {}
        }

        if let Some(document) = SCRATCH.with_borrow_mut(|builder| builder.parse(input)) {
            return Ok(document);
        }

        fallback::parse(input)
    }
}

/// Captures a raw JSON token before decoding so no intermediate float can round
/// it. For Postgres text, use [`str::parse`] directly to avoid this temporary
/// copy.
impl<'de> Deserialize<'de> for Json {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        raw.get().parse().map_err(D::Error::custom)
    }
}

/// Imports an existing tree directly into document storage.
impl From<Value> for Json {
    fn from(value: Value) -> Self {
        let mut builder = DocumentBuilder::default();

        match builder.import_value(&value) {
            Some(root) => builder.finish(root),
            None => Self(Storage::Single(RootValue::Oversized(Box::new(value)))),
        }
    }
}
