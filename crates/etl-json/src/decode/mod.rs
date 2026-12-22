//! Decode a document in source order, including fields that a later key
//! replaces. Sorting keeps the last value for each key. Compaction copies
//! surviving slots directly, without parsing their input again.
//!
//! Each open container remembers its starting index in a work stack. For
//! `{"a":[1,true]}`, the builder stores the two array elements first, then the
//! key and array reference, then the root object. The completed document
//! retains only the final slots and any text they reference.

mod compact;

use std::{cell::RefCell, mem, str::FromStr};

use jiter::{Jiter, JiterError, JiterErrorType, JiterResult, JsonError, JsonErrorType, Peek};
use memchr::memchr2;
use serde_json::Value;

use crate::{
    Document, Json, MAX_JSON_NESTING_DEPTH, MAX_SCRATCH_BYTES, RootValue, Storage,
    node::{Node, Span},
};

/// The lookup table holds 8 KiB of offsets on a 64-bit worker. A collision
/// only loses an opportunity to share a string.
const RECENT_STRING_SLOTS: usize = 1024;

thread_local! {
    /// Worker-local storage reused between fields. Completed documents own their buffers.
    static SCRATCH: RefCell<DocumentBuilder> = RefCell::default();
}

/// The token reader and its source slice always start at the same byte.
struct Cursor<'a> {
    /// Original input or the suffix where the token reader restarted.
    input: &'a str,
    /// Token reader whose byte offsets are relative to `input`.
    tokens: Jiter<'a>,
}

impl<'a> Cursor<'a> {
    /// Reports a limit or unexpected token at the current byte.
    fn error(&self, error_type: JsonErrorType) -> JiterError {
        JsonError { error_type, index: self.tokens.current_index() }.into()
    }

    /// The compact format uses 32-bit offsets for both buffers.
    fn too_large(&self) -> JiterError {
        self.error(JsonErrorType::InternalError("JSON document exceeds the offset range".into()))
    }

    /// Borrows a validated number without converting it to a float.
    fn read_number(&mut self, peek: Peek) -> JiterResult<&'a str> {
        let start = self.tokens.current_index();
        match self.tokens.known_number_bytes(peek) {
            Ok(_) => self
                .input
                .get(start..self.tokens.current_index())
                .ok_or_else(|| self.error(JsonErrorType::InvalidNumber)),
            Err(error)
                if error.error_type
                    == JiterErrorType::JsonError(JsonErrorType::NumberOutOfRange) =>
            {
                self.read_long_number(start, error)
            }
            Err(error) => Err(error),
        }
    }

    /// Jiter limits the integer part of a number. It already checked the sign
    /// and leading digit. Resume on the last integer digit so jiter validates
    /// the fraction and exponent and reports errors at the offending byte.
    #[cold]
    fn read_long_number(&mut self, start: usize, error: JiterError) -> JiterResult<&'a str> {
        let Some(number) = self.input.get(start..) else {
            return Err(error);
        };
        let sign = usize::from(number.starts_with('-'));
        let digits = number.bytes().skip(sign).take_while(u8::is_ascii_digit).count();
        let last = sign + digits.checked_sub(1).ok_or(error)?;

        self.input = &number[last..];
        self.tokens = Jiter::new(self.input.as_bytes());
        self.tokens.next_number_bytes()?;

        Ok(&number[..last + self.tokens.current_index()])
    }
}

/// Builds the document using a shared stack for each kind of container.
/// Closing a container places its direct children in one contiguous range,
/// even when they have nested children of their own.
#[derive(Default)]
struct DocumentBuilder {
    /// Completed child ranges and bounds for spans that need wider lengths.
    nodes: Vec<Node>,
    /// Decoded strings, long keys and numeric tokens referenced by byte offset.
    text: String,
    /// Pending elements of open arrays, in source order within each array.
    array_items: Vec<Node>,
    /// Pending key and value pairs of open objects, grouped by object.
    object_entries: Vec<[Node; 2]>,
    /// Reusable buffer lent to the token reader for unescaping strings.
    string_tape: Vec<u8>,
    /// Candidate offsets into `text`, verified before sharing a string.
    recent: Vec<usize>,
    /// Total text bytes saved by reusing spans across this document.
    /// Rewinding an overwritten field leaves its savings charged. This can
    /// only reduce further sharing until the builder is reset or rebuilt.
    shared_bytes: usize,
    /// Whether overwritten entries may have left unreachable slots or text.
    needs_compaction: bool,
}

impl DocumentBuilder {
    /// Appends decoded UTF-8 and returns its range in the document text.
    fn text(&mut self, value: &str) -> Option<Span> {
        let span = Span::new(&mut self.nodes, self.text.len(), value.len())?;
        self.text.push_str(value);

        Some(span)
    }

    /// Stores a decoded string value or a key too long to fit inline.
    ///
    /// Batches are sized by retained memory, but a destination may encode
    /// every occurrence at once. With unlimited sharing, thousands of long
    /// strings could count as one copy of the text plus small references.
    ///
    /// Limit the total bytes saved across the document to the bytes already
    /// stored in text and nodes. For example, with 64 KiB left we can reuse
    /// a 64 KiB string once or a 1 KiB string 64 times. There is no fixed
    /// reuse count per string. Escaping and destination encoding can still
    /// expand the output.
    fn string(&mut self, value: &str) -> Option<Node> {
        // Avoid allocating the lookup table for small text buffers.
        if self.text.len() < MAX_SCRATCH_BYTES {
            return self.text(value).map(Node::String);
        }

        if self.recent.is_empty() {
            self.recent.resize(RECENT_STRING_SLOTS, 0);
        }

        // Length and first byte pick a candidate without hashing the entire
        // string. A rewind can invalidate any offset, so check the full text.
        let first = value.as_bytes().first().copied().unwrap_or_default();
        let slot = (value.len() + usize::from(first)) % RECENT_STRING_SLOTS;
        let offset = self.recent[slot];

        // Array elements keep their slots. Pending object entries may lose
        // theirs to duplicate keys, so count them only once finalized.
        let slots = self.nodes.len() + self.array_items.len();
        let stored_bytes = self.text.len() + slots * size_of::<Node>();

        // A rewind can leave more bytes charged than we currently store.
        // In that case, store another copy until the budget grows again.
        if value.len() <= stored_bytes.saturating_sub(self.shared_bytes)
            && self.text.get(offset..).is_some_and(|s| s.starts_with(value))
        {
            self.shared_bytes += value.len();
            return Span::new(&mut self.nodes, offset, value.len()).map(Node::String);
        }

        self.recent[slot] = self.text.len();
        self.text(value).map(Node::String)
    }

    /// Stores short keys inline and longer keys alongside string values.
    fn key(&mut self, key: &str) -> Option<Node> {
        Node::inline_key(key).or_else(|| self.string(key))
    }

    /// Stores a validated number as an inline integer or exact decimal token.
    fn number(&mut self, text: &str) -> Option<Node> {
        // Parsing -0 as an integer would lose the sign.
        if text != "-0"
            && let Ok(i) = text.parse()
        {
            return Some(Node::Integer(i));
        }

        // Search the validated ASCII token directly. Only exponents need
        // normalization to match serde_json's spelling.
        if let Some(index) = memchr2(b'e', b'E', text.as_bytes()) {
            let mantissa = &text[..index];
            let exponent = &text[index + 1..];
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

    /// Moves the current array’s direct children into the document.
    fn finish_array(&mut self, start: usize) -> Option<Node> {
        let len = self.array_items.len() - start;
        let offset = self.nodes.len();

        // When the array owns the whole stack and no descendants have
        // been written, the stack itself can become the document buffer.
        if start == 0 && offset == 0 {
            mem::swap(&mut self.nodes, &mut self.array_items);
        } else {
            self.nodes.extend_from_slice(&self.array_items[start..]);
            self.array_items.truncate(start);
        }

        Span::new(&mut self.nodes, offset, len).map(Node::Array)
    }

    /// Sorts decoded keys and retains the last entry in each group.
    /// Returns whether discarded entries left storage to reclaim.
    fn sort_keys(&mut self, start: usize) -> bool {
        let entries = &mut self.object_entries[start..];
        if entries.len() < 2 {
            return false;
        }

        // Stable sorting preserves source order for equivalent keys,
        // including keys with different escape sequences.
        let text = &self.text;
        let nodes = &self.nodes;
        entries.sort_by(|[a, _], [b, _]| a.key_bytes(text, nodes).cmp(b.key_bytes(text, nodes)));

        let mut compact = false;
        let mut last = 0;
        for i in 1..entries.len() {
            let [key, value] = entries[last];
            if key.key_bytes(text, nodes) == entries[i][0].key_bytes(text, nodes) {
                compact |= key.has_span() || value.has_span();
            } else {
                last += 1;
            }
            entries[last] = entries[i];
        }

        self.object_entries.truncate(start + last + 1);
        compact
    }

    /// Writes sorted key and value pairs into consecutive slots.
    fn finish_object(&mut self, start: usize) -> Option<Node> {
        self.needs_compaction |= self.sort_keys(start);

        let entries = self.object_entries[start..].as_flattened();
        let offset = self.nodes.len();
        let len = entries.len();

        // A wide, flat object already has the final layout. Transfer its
        // allocation and keep smaller stacks available for the next field.
        if start == 0 && offset == 0 && size_of_val(entries) > MAX_SCRATCH_BYTES {
            self.nodes = mem::take(&mut self.object_entries).into_flattened();
        } else {
            self.nodes.extend_from_slice(entries);
            self.object_entries.truncate(start);
        }

        Span::new(&mut self.nodes, offset, len).map(Node::Object)
    }

    /// Reads an array in source order without allocating a vector per level.
    fn read_array(&mut self, parser: &mut Cursor<'_>, depth_left: usize) -> JiterResult<Node> {
        let start = self.array_items.len();
        let mut next = parser.tokens.known_array()?;

        while let Some(peek) = next {
            let child = self.read_value(parser, peek, depth_left)?;
            self.array_items.push(child);
            next = parser.tokens.array_step()?;
        }

        self.finish_array(start).ok_or_else(|| parser.too_large())
    }

    /// Counts storage that early duplicate removal can reclaim.
    fn storage_bytes(&self) -> usize {
        self.nodes.len() * size_of::<Node>()
            + self.text.len()
            + self.object_entries.len() * size_of::<[Node; 2]>()
    }

    /// Validates each field in source order. Adjacent replacements can
    /// discard the previous field before it enters the object stack.
    fn read_object(&mut self, parser: &mut Cursor<'_>, depth_left: usize) -> JiterResult<Node> {
        let start = self.object_entries.len();
        let node_start = self.nodes.len();
        let text_start = self.text.len();

        // A child must not postpone its parent's duplicate check. Otherwise
        // alternating keys with nested values can retain every overwritten
        // subtree until the outer object closes.
        let base_bytes = self.storage_bytes();
        let mut next_check = MAX_SCRATCH_BYTES;
        let mut next = parser.tokens.known_object()?;

        while let Some(key) = next {
            let previous_bytes = self.storage_bytes() - base_bytes;
            let nodes = self.nodes.len();
            let text = self.text.len();
            let needs_compaction = self.needs_compaction;

            let key = self.key(key).ok_or_else(|| parser.too_large())?;
            let peek = parser.tokens.peek()?;
            let child = self.read_value(parser, peek, depth_left)?;

            // Rewind the whole field, including any request to compact
            // duplicates inside its discarded subtree.
            next = parser.tokens.next_key()?;
            if next.is_some_and(|k| k.as_bytes() == key.key_bytes(&self.text, &self.nodes)) {
                self.nodes.truncate(nodes);
                self.text.truncate(text);
                self.needs_compaction = needs_compaction;
                continue;
            }

            self.object_entries.push([key, child]);

            let bytes = self.storage_bytes() - base_bytes;
            if bytes >= next_check && next.is_some() {
                // A separated duplicate needs three fields. If one field more
                // than doubled the object, wait for further growth so ancestors
                // don't each copy the same large child.
                let field_bytes = bytes - previous_bytes;
                if self.object_entries.len() - start >= 3
                    && field_bytes <= previous_bytes
                    && self.check_object(start, node_start, text_start).is_none()
                {
                    return Err(parser.too_large());
                }

                let retained = self.storage_bytes() - base_bytes;
                next_check = MAX_SCRATCH_BYTES.max(retained.saturating_mul(2));
            }
        }

        self.finish_object(start).ok_or_else(|| parser.too_large())
    }

    /// Decodes one token or container. Only arrays and objects spend a level of
    /// `depth_left`.
    fn read_value(
        &mut self,
        parser: &mut Cursor<'_>,
        peek: Peek,
        depth_left: usize,
    ) -> JiterResult<Node> {
        match peek {
            Peek::Null => {
                parser.tokens.known_null()?;
                Some(Node::Null)
            }
            Peek::True | Peek::False => Some(Node::Bool(parser.tokens.known_bool(peek)?)),
            Peek::String => self.string(parser.tokens.known_str()?),
            Peek::Array | Peek::Object if depth_left == 0 => {
                return Err(parser.error(JsonErrorType::RecursionLimitExceeded));
            }
            Peek::Array => return self.read_array(parser, depth_left - 1),
            Peek::Object => return self.read_object(parser, depth_left - 1),
            _ if peek.is_num() => self.number(parser.read_number(peek)?),
            _ => return Err(parser.error(JsonErrorType::ExpectedSomeValue)),
        }
        .ok_or_else(|| parser.too_large())
    }

    /// Imports a [`serde_json::Value`] without serializing the entire tree.
    fn import_value(&mut self, value: &Value) -> Option<Node> {
        match value {
            Value::Null => Some(Node::Null),
            Value::Bool(v) => Some(Node::Bool(*v)),
            Value::Number(n) => self.number(&n.to_string()),
            Value::String(s) => self.string(s),
            Value::Array(values) => {
                let start = self.array_items.len();

                for value in values {
                    let child = self.import_value(value)?;
                    self.array_items.push(child);
                }

                self.finish_array(start)
            }
            Value::Object(entries) => {
                let start = self.object_entries.len();

                for (key, value) in entries {
                    let key = self.key(key)?;
                    let child = self.import_value(value)?;
                    self.object_entries.push([key, child]);
                }

                self.finish_object(start)
            }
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

    /// Reads exactly one value and removes storage left by overwritten keys.
    fn read_document(&mut self, parser: &mut Cursor<'_>) -> JiterResult<Json> {
        let peek = parser.tokens.peek()?;
        let mut root = self.read_value(parser, peek, MAX_JSON_NESTING_DEPTH)?;
        parser.tokens.finish()?;

        if self.needs_compaction {
            let old = mem::take(self);
            root = self.copy_node(&old, root).ok_or_else(|| parser.too_large())?;
        }

        Ok(self.finish(root))
    }

    /// Decodes one complete document and resets scratch on either outcome.
    fn parse(&mut self, input: &str) -> JiterResult<Json> {
        let tokens = Jiter::with_tape(input.as_bytes(), mem::take(&mut self.string_tape));
        let mut parser = Cursor { input, tokens };
        let result = self.read_document(&mut parser).map_err(|mut error| {
            // A long number restarts jiter on a suffix of the original input.
            error.index += input.len() - parser.input.len();
            error
        });

        self.string_tape = parser.tokens.into_tape();
        self.reset();

        result
    }

    /// Clears completed or partial work and releases oversized scratch buffers.
    fn reset(&mut self) {
        let capacity = self.recent.capacity() * size_of::<usize>()
            + self.text.capacity()
            + self.string_tape.capacity()
            + (self.nodes.capacity() + self.array_items.capacity()) * size_of::<Node>()
            + self.object_entries.capacity() * size_of::<[Node; 2]>();

        if capacity > MAX_SCRATCH_BYTES {
            *self = Self::default();
        } else {
            self.needs_compaction = false;
            self.shared_bytes = 0;
            self.recent.clear();
            self.nodes.clear();
            self.text.clear();
            self.object_entries.clear();
            self.array_items.clear();
        }
    }
}

/// Parses one complete JSON document from Postgres text.
impl FromStr for Json {
    type Err = JiterError;

    /// Accepts surrounding whitespace and rejects trailing tokens.
    ///
    /// # Errors
    ///
    /// Returns a [`jiter::JiterError`] with a byte index into the input for
    /// malformed JSON, excessive nesting or an unrepresentable range.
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

        SCRATCH.with_borrow_mut(|builder| builder.parse(input))
    }
}

/// Imports a [`serde_json::Value`] directly, without serializing it first.
///
/// Import walks the existing tree recursively and assumes its depth is safe
/// for the current thread. Use [`str::parse`] for untrusted text to enforce
/// [`crate::MAX_JSON_NESTING_DEPTH`].
impl From<Value> for Json {
    fn from(value: Value) -> Self {
        let mut builder = DocumentBuilder::default();

        match builder.import_value(&value) {
            Some(root) => builder.finish(root),
            None => Self(Storage::Single(RootValue::Oversized(Box::new(value)))),
        }
    }
}
