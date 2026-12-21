//! Owned, parsed JSON for batched Postgres replication.
//!
//! Use [`Json`] directly or import it alongside row types from `etl::data`.
//! A document owns its contents, so it can outlive the input and move between
//! workers. Destinations can write it as text or embed it in a JSON payload.
//!
//! # Document lifecycle
//!
//! 1. Parse a Postgres field with [`str::parse`]. The parser validates the
//!    document and decodes strings once. Large documents can share storage for
//!    repeated keys and string values within the same document. Sharing is
//!    bounded because destinations expand each occurrence when encoding a
//!    batch.
//! 2. Keep the owned document in a batch. [`Json::heap_bytes`] estimates its
//!    retained storage without walking the children.
//! 3. Append compact UTF-8 bytes with [`Json::write_compact`], format text with
//!    [`std::fmt::Display`] or embed the document with
//!    [`serde_json::to_writer`].

mod decode;
mod encode;
mod node;

use std::fmt;

use serde_json::Value;

use crate::node::{Node, Span};

/// Maximum number of nested arrays and objects when parsing [`Json`] from text.
///
/// Retains the existing replication limit. Scalar values consume no levels.
pub const MAX_JSON_NESTING_DEPTH: usize = 127;

/// The parser and display formatter each retain at most this many bytes per
/// idle thread. Callers of [`Json::write_compact`] manage their own buffers.
const MAX_SCRATCH_BYTES: usize = 64 * 1024;

/// A parsed Postgres JSON or JSONB document.
///
/// Parse a field with [`str::parse`]. Objects use sorted keys and keep the last
/// value for each decoded key. Parsing accepts up to [`MAX_JSON_NESTING_DEPTH`]
/// nested containers. [`Json::default`] represents JSON null, distinct from SQL
/// NULL.
///
/// Use [`Json::write_compact`] to reuse a destination buffer,
/// [`std::fmt::Display`] for text or [`serde_json::to_writer`] to embed the
/// document in a JSON payload. All three preserve numeric values. Converting
/// to an intermediate [`serde_json::Value`] can round numbers or reject them
/// if they exceed its range. Debug output omits the contents.
///
/// Import an existing [`serde_json::Value`] with [`From`]. Cloning a document
/// copies its owned buffers. Borrow the document to serialize it repeatedly.
#[derive(Clone, Default)]
pub struct Json(Storage);

/// Groups standalone variants so the enum fits in the space of the two
/// buffer handles. A separate discriminant would enlarge every row cell.
#[derive(Clone)]
enum Storage {
    /// A nonempty array or object whose children share two buffers.
    Flat(Document),
    /// A standalone value stored without a node buffer.
    Single(RootValue),
}

impl Default for Storage {
    fn default() -> Self {
        Self::Single(RootValue::Null)
    }
}

/// A root stored independently of the compact node buffer. Strings and
/// numeric tokens own their text directly. Common literals need no allocation.
#[derive(Clone, PartialEq)]
enum RootValue {
    /// JSON null, also the default document.
    Null,
    /// A boolean stored inline.
    Bool(bool),
    /// An integer whose decimal spelling can be recovered from an `i32`.
    Integer(i32),
    /// Decoded UTF-8 without surrounding quotes.
    String(Box<str>),
    /// A numeric token whose digits, scale or sign require text storage.
    Number(Box<str>),
    /// An array with no elements or backing allocation.
    EmptyArray,
    /// An object with no entries or backing allocation.
    EmptyObject,
    /// An imported tree whose offsets or lengths exceed the compact format.
    Oversized(Box<Value>),
}

impl Json {
    /// Returns whether this document represents JSON null.
    pub fn is_null(&self) -> bool {
        matches!(self.0, Storage::Single(RootValue::Null))
    }

    /// Estimates the heap bytes owned by this document in constant time.
    ///
    /// Each occurrence of a repeated string has its own node. When nodes
    /// share text, the estimate counts those text bytes once. The row
    /// accounts for the inline [`Json`] separately.
    ///
    /// This estimate excludes allocator rounding, parser scratch space and
    /// serialized output. For an imported tree that exceeds the compact
    /// format's offset range, the estimate is capped at [`u32::MAX`] bytes.
    pub fn heap_bytes(&self) -> usize {
        match &self.0 {
            Storage::Flat(doc) => size_of_val(doc.nodes.as_ref()) + doc.text.len(),
            Storage::Single(RootValue::String(s) | RootValue::Number(s)) => s.len(),

            // A Postgres datum always fits. For larger programmatic imports,
            // report the offset limit as a lower bound without walking the tree.
            Storage::Single(RootValue::Oversized(_)) => u32::MAX as usize,
            Storage::Single(_) => 0,
        }
    }
}

/// Reports size only, so row diagnostics cannot reveal JSON contents.
impl fmt::Debug for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Json").field("heap_bytes", &self.heap_bytes()).finish_non_exhaustive()
    }
}

/// Each container has a contiguous range of direct children. Object ranges
/// alternate keys and values. The final slot holds the root regardless
/// of how deeply the document is nested.
#[derive(Clone)]
struct Document {
    /// Child ranges, indirect bounds and the root slot, which comes last.
    nodes: Box<[Node]>,
    /// UTF-8 storage shared by decoded strings, long keys and numeric tokens.
    text: Box<str>,
}

/// A node paired with the document that owns its offsets.
struct NodeRef<'a> {
    /// Owns the buffers used to resolve the slot's ranges.
    document: &'a Document,
    /// A copy of the slot being visited, without copying its children.
    node: Node,
}

impl Document {
    /// Borrows the UTF-8 bytes addressed by a string or number node.
    fn text(&self, span: Span) -> &str {
        &self.text[span.range(&self.nodes)]
    }

    /// Associates a copied slot with the buffers needed to interpret it.
    fn resolve(&self, node: Node) -> NodeRef<'_> {
        NodeRef { document: self, node }
    }

    /// Iterates direct child slots in storage order, including object keys.
    fn children(&self, span: Span) -> impl ExactSizeIterator<Item = NodeRef<'_>> {
        self.nodes[span.range(&self.nodes)].iter().map(|&node| self.resolve(node))
    }

    /// Yields the sorted entries of an object without allocating a map.
    fn pairs(&self, span: Span) -> impl ExactSizeIterator<Item = (&str, NodeRef<'_>)> {
        self.nodes[span.range(&self.nodes)]
            .chunks_exact(2)
            .map(|pair| (pair[0].key(self), self.resolve(pair[1])))
    }

    /// Starts traversal at the last slot of a completed document.
    fn root(&self) -> NodeRef<'_> {
        self.resolve(*self.nodes.last().expect("a completed JSON document has a root"))
    }
}

/// Compares resolved values even when their storage offsets differ.
impl PartialEq for NodeRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self.node, other.node) {
            (Node::String(x), Node::String(y)) | (Node::Number(x), Node::Number(y)) => {
                self.document.text(x) == other.document.text(y)
            }
            (Node::Array(x), Node::Array(y)) | (Node::Object(x), Node::Object(y)) => {
                self.document.children(x).eq(other.document.children(y))
            }
            (x, y) => x == y,
        }
    }
}

/// Compares parsed values in array order and sorted object key order.
/// Numbers compare by their stored spelling, so `1` and `1.0` are distinct.
impl PartialEq for Json {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Storage::Flat(a), Storage::Flat(b)) => a.root() == b.root(),
            (Storage::Single(a), Storage::Single(b)) => a == b,
            _ => false,
        }
    }
}
