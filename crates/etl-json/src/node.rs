//! Compact slots for the node buffer. Only this module needs to know how
//! short keys and indirect ranges fit in a slot.

use std::ops::Range;

use crate::Document;

/// Inline a short key without making its node larger than a string reference.
const INLINE_KEY_BYTES: usize = size_of::<Span>();

/// Short ranges fit next to the discriminant in an eight-byte node. For
/// longer strings or containers, the start indexes a pair of full-width bounds.
#[derive(Clone, Copy, PartialEq)]
#[repr(C, packed(2))]
pub(super) struct Span {
    /// Byte or slot offset, or the index of the first indirect bound.
    start: u32,
    /// Byte or slot count, or [`Self::INDIRECT`] for a full-width range.
    len: u16,
}

impl Span {
    /// Marks a range whose start and length occupy two extra node slots.
    const INDIRECT: u16 = u16::MAX;

    /// Encodes a range, appending full-width bounds for long spans.
    ///
    /// Returns `None` if an offset or length exceeds the document format.
    pub(super) fn new(nodes: &mut Vec<Node>, start: usize, len: usize) -> Option<Self> {
        let start = start.try_into().ok()?;

        if let Ok(len) = u16::try_from(len)
            && len != Self::INDIRECT
        {
            return Some(Self { start, len });
        }

        let offset = nodes.len().try_into().ok()?;
        nodes.extend([Node::Bound(start), Node::Bound(len.try_into().ok()?)]);

        Some(Self { start: offset, len: Self::INDIRECT })
    }

    /// Returns whether the range has no entries. Indirect ranges are always
    /// nonempty.
    pub(super) fn is_empty(self) -> bool {
        self.len == 0
    }

    /// Resolves this span to a range in the appropriate buffer.
    ///
    /// # Panics
    ///
    /// Panics if an indirect span is used with a different or incomplete node
    /// buffer.
    pub(super) fn range(self, nodes: &[Node]) -> Range<usize> {
        let start = self.start as usize;
        if self.len != Self::INDIRECT {
            return start..start + self.len as usize;
        }

        let [Node::Bound(offset), Node::Bound(len)] = nodes[start..start + 2] else {
            unreachable!("long ranges always point at their bounds")
        };

        offset as usize..offset as usize + len as usize
    }
}

/// Eight-byte slot in the document. Spans index UTF-8 bytes for strings and
/// numbers, or child slots for arrays and objects.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Node {
    /// JSON null inside an array or object.
    Null,
    /// A boolean stored inline.
    Bool(bool),
    /// An integer whose decimal spelling can be recovered from an `i32`.
    Integer(i32),
    /// Decoded UTF-8 bytes of a string value or a key too long to inline.
    String(Span),
    /// Bytes of a numeric token whose digits, scale or sign require text
    /// storage.
    Number(Span),
    /// A contiguous range of element slots in source order.
    Array(Span),
    /// Alternating key and value slots sorted by decoded key.
    Object(Span),
    /// A zero-padded UTF-8 key and its byte length, including any embedded NUL.
    ShortKey([u8; INLINE_KEY_BYTES], u8),
    /// Start or length of an indirect range, stored outside child slots.
    Bound(u32),
}

impl Node {
    /// Returns whether this slot contains an offset into a document buffer.
    /// Even an empty range must be rebased when its buffer moves.
    pub(super) fn has_span(self) -> bool {
        matches!(self, Self::String(_) | Self::Number(_) | Self::Object(_) | Self::Array(_))
    }

    /// Packs a complete UTF-8 key into a slot when it fits.
    pub(super) fn inline_key(key: &str) -> Option<Self> {
        if key.len() > INLINE_KEY_BYTES {
            return None;
        }

        let mut bytes = [0; INLINE_KEY_BYTES];
        bytes[..key.len()].copy_from_slice(key.as_bytes());

        Some(Self::ShortKey(bytes, key.len().try_into().ok()?))
    }

    /// Borrows a key for sorting and duplicate detection while building the
    /// document.
    ///
    /// # Panics
    ///
    /// Panics if the node is not a key in the supplied buffers.
    pub(super) fn key_bytes<'a>(&'a self, text: &'a str, nodes: &[Node]) -> &'a [u8] {
        match self {
            Self::ShortKey(bytes, len) => &bytes[..*len as usize],
            Self::String(span) => text[span.range(nodes)].as_bytes(),
            _ => unreachable!("object keys are always strings"),
        }
    }

    /// Borrows an object key from the completed document.
    ///
    /// # Panics
    ///
    /// Panics if the slot is not a key or contains invalid UTF-8.
    pub(super) fn key<'a>(&'a self, doc: &'a Document) -> &'a str {
        if let Self::String(span) = self {
            return doc.text(*span);
        }

        str::from_utf8(self.key_bytes(&doc.text, &doc.nodes)).expect("keys are decoded UTF-8")
    }
}
