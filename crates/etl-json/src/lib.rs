//! Owned, parsed JSON for batched Postgres replication.
//!
//! Use [`Json`] directly or import it alongside row types from `etl::data`.
//! A document owns its contents, so it can outlive the input and move between
//! workers. Destinations can write it as text or embed it in a JSON payload.
//!
//! # Document lifecycle
//!
//! 1. Parse a Postgres field with [`str::parse`]. The parser validates the
//!    document and decodes strings once.
//! 2. Keep the owned document in a batch. [`Json::heap_bytes`] estimates its
//!    retained storage without walking the children.
//! 3. Use [`std::fmt::Display`] for a text column or [`serde_json::to_writer`]
//!    for a native JSON field. Both walk the same parsed values.

mod decode;
mod encode;
mod node;

use std::fmt;

use serde_json::Value;

use crate::node::{Node, Span};

/// Maximum number of nested arrays and objects accepted by [`Json`].
///
/// Retains the existing replication limit. Scalar values consume no levels.
pub const MAX_JSON_NESTING_DEPTH: usize = 127;

/// Bound idle memory after a large row. The parser and writer each keep at
/// most this much scratch space per thread. Document size is independent.
const MAX_SCRATCH_BYTES: usize = 64 * 1024;

/// A parsed Postgres JSON or JSONB document.
///
/// Parse a field with [`str::parse`]. Objects use sorted keys and keep the last
/// value for each key. Parsing accepts up to [`MAX_JSON_NESTING_DEPTH`] nested
/// containers. [`Json::default`] represents JSON null, distinct from SQL NULL.
///
/// Use [`std::fmt::Display`] for compact text or [`serde_json::to_writer`] to
/// embed a document in a JSON payload. Both preserve numeric values. Debug
/// output reports the heap estimate and omits the contents.
///
/// Import a [`serde_json::Value`] with [`From`]. Use [`TryFrom`] to recover an
/// editable tree. The default `serde-json-arbitrary-precision` feature lets
/// that tree preserve numeric tokens such as `19.90`. If disabled, conversion
/// fails when the tree would change a token. Direct serialization preserves
/// the same numbers with either setting.
#[derive(Clone, Default)]
pub struct Json(Storage);

/// Group standalone variants so the enum fits in the space of the two
/// buffer handles. A separate discriminant would enlarge every row cell.
#[derive(Clone)]
enum Storage {
    Flat(Document),
    Single(RootValue),
}

impl Default for Storage {
    fn default() -> Self {
        Self::Single(RootValue::Null)
    }
}

/// A single value needs no child offsets. Strings and large numbers own
/// their text directly, and common literals require no heap allocation.
#[derive(Clone, PartialEq)]
enum RootValue {
    Null,
    Bool(bool),
    Integer(i32),
    String(Box<str>),
    Number(Box<str>),
    EmptyArray,
    EmptyObject,

    /// Preserve infallible imports of values larger than our offset domain.
    Oversized(Box<Value>),
}

impl Json {
    /// Returns whether this document represents JSON null.
    pub fn is_null(&self) -> bool {
        matches!(self.0, Storage::Single(RootValue::Null))
    }

    /// Estimates the heap bytes owned by this document in constant time.
    ///
    /// Counts the node and text buffers. The row accounts for the inline
    /// [`Json`] separately. Allocator rounding, scratch space and serialized
    /// output are excluded.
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
/// alternate keys and values. Descendants precede parents, so the final slot
/// holds the root regardless of how deeply the document is nested.
#[derive(Clone)]
struct Document {
    nodes: Box<[Node]>,
    text: Box<str>,
}

/// A node paired with the document that owns its offsets.
struct NodeRef<'a> {
    document: &'a Document,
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

impl PartialEq for NodeRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        // Equal documents can store their string bytes in different orders.
        // Compare resolved children to ignore offsets into those buffers.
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

impl PartialEq for Json {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Storage::Flat(a), Storage::Flat(b)) => a.root() == b.root(),
            (Storage::Single(a), Storage::Single(b)) => a == b,
            _ => false,
        }
    }
}
