//! Reclaim storage left by overwritten keys. Only surviving entries are
//! copied, and all offsets are rebuilt against the destination buffers.

use std::mem;

use crate::{
    MAX_SCRATCH_BYTES,
    decode::DocumentBuilder,
    node::{Node, Span},
};

impl DocumentBuilder {
    /// Copies a reachable subtree, reserving each container’s contiguous
    /// child range before fixing the offsets of its descendants.
    pub(super) fn copy_node(&mut self, source: &Self, node: Node) -> Option<Node> {
        match node {
            Node::String(span) => self.string(&source.text[span.range(&source.nodes)]),
            Node::Number(span) => {
                self.text(&source.text[span.range(&source.nodes)]).map(Node::Number)
            }
            Node::Array(span) | Node::Object(span) => {
                let children = &source.nodes[span.range(&source.nodes)];
                let start = self.nodes.len();
                self.nodes.extend_from_slice(children);

                for (i, &child) in children.iter().enumerate() {
                    if child.has_span() {
                        self.nodes[start + i] = self.copy_node(source, child)?;
                    }
                }

                let span = Span::new(&mut self.nodes, start, children.len())?;
                Some(if matches!(node, Node::Array(_)) {
                    Node::Array(span)
                } else {
                    Node::Object(span)
                })
            }
            _ => Some(node),
        }
    }

    /// Rewrites the live entries of an open object to point into this builder.
    fn copy_entries(&mut self, source: &Self, entries: &mut [[Node; 2]]) -> Option<()> {
        for [key, value] in entries {
            *key = self.copy_node(source, *key)?;
            *value = self.copy_node(source, *value)?;
        }

        Some(())
    }

    /// Drops overwritten fields before a large object closes. The next
    /// check requires the live storage to double, so nested objects cannot
    /// repeatedly copy the same large child as they close.
    #[cold]
    pub(super) fn check_object(&mut self, start: usize, nodes: usize, text: usize) -> Option<()> {
        if self.sort_keys(start) {
            let mut entries = mem::take(&mut self.object_entries);
            let mut saved = Self::default();
            saved.copy_entries(self, &mut entries[start..])?;

            if nodes == 0 && text == 0 {
                self.nodes = saved.nodes;
                self.text = saved.text;
                self.shared_bytes = saved.shared_bytes;
            } else {
                // Earlier slots belong to enclosing containers. Keep their
                // offsets intact and rebase only the current object's fields.
                self.nodes.truncate(nodes);
                self.text.truncate(text);
                self.copy_entries(&saved, &mut entries[start..])?;
            }

            self.object_entries = entries;
        }

        self.next_check = MAX_SCRATCH_BYTES.max(self.storage_bytes().saturating_mul(2));
        Some(())
    }
}
