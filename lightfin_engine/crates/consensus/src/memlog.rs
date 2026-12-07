//! The in-memory image of the raft log suffix that [`crate::WalStorage`]
//! serves reads from.
//!
//! Entries live in fixed-capacity blocks rather than one allocation each:
//! an append is a copy into the newest block, growth never reallocates (and
//! so never copies) the whole image, and compacting a checkpointed prefix
//! frees a few hundred blocks instead of one payload per entry. Freeing
//! millions of small payloads at every checkpoint contended with the
//! consensus thread's own allocations for tens of milliseconds.

use std::collections::VecDeque;

use wal::EntryKind;

/// Entries per block. Large enough that per-block allocations are rare,
/// small enough that a partially compacted block pins little memory.
const BLOCK_ENTRIES: usize = 4096;

/// Payload capacity of the first block; later blocks size from their
/// predecessor so a steady payload size never reallocates mid-block.
const INITIAL_BLOCK_BYTES: usize = 64 * 1024;

pub(crate) struct Block {
    terms: Vec<u64>,
    kinds: Vec<EntryKind>,
    /// `ends[i]` is one past entry `i`'s payload in `bytes`.
    ends: Vec<usize>,
    bytes: Vec<u8>,
}

impl Block {
    fn with_capacity(bytes: usize) -> Self {
        Self {
            terms: Vec::with_capacity(BLOCK_ENTRIES),
            kinds: Vec::with_capacity(BLOCK_ENTRIES),
            ends: Vec::with_capacity(BLOCK_ENTRIES),
            bytes: Vec::with_capacity(bytes),
        }
    }

    fn payload(&self, slot: usize) -> &[u8] {
        let start = if slot == 0 { 0 } else { self.ends[slot - 1] };
        &self.bytes[start..self.ends[slot]]
    }

    fn truncate(&mut self, slots: usize) {
        self.terms.truncate(slots);
        self.kinds.truncate(slots);
        self.ends.truncate(slots);
        let end = self.ends.last().copied().unwrap_or(0);
        self.bytes.truncate(end);
    }
}

/// An index-contiguous log `[first_index, last_index]`.
///
/// Block `k` holds slots `[base + k * BLOCK_ENTRIES, base + (k + 1) *
/// BLOCK_ENTRIES)`; every block but the last is full. Slots in the first
/// block below `first` are compacted but not yet freed.
pub(crate) struct MemLog {
    base: u64,
    first: u64,
    next: u64,
    blocks: VecDeque<Block>,
}

impl MemLog {
    /// An empty log whose next entry is `first`.
    pub(crate) fn new(first: u64) -> Self {
        Self {
            base: first,
            first,
            next: first,
            blocks: VecDeque::new(),
        }
    }

    pub(crate) fn last_index(&self) -> u64 {
        self.next - 1
    }

    #[cfg(test)]
    fn len(&self) -> u64 {
        self.next - self.first
    }

    fn locate(&self, index: u64) -> (usize, usize) {
        debug_assert!(index >= self.first && index < self.next);
        let slot = (index - self.base) as usize;
        (slot / BLOCK_ENTRIES, slot % BLOCK_ENTRIES)
    }

    /// The term of `index`, which must be within `[first_index, last_index]`.
    pub(crate) fn term(&self, index: u64) -> u64 {
        let (block, slot) = self.locate(index);
        self.blocks[block].terms[slot]
    }

    pub(crate) fn kind(&self, index: u64) -> EntryKind {
        let (block, slot) = self.locate(index);
        self.blocks[block].kinds[slot]
    }

    /// The payload of `index`, which must be within `[first_index, last_index]`.
    pub(crate) fn payload(&self, index: u64) -> &[u8] {
        let (block, slot) = self.locate(index);
        self.blocks[block].payload(slot)
    }

    /// Appends the entry numbered `last_index + 1`.
    pub(crate) fn push(&mut self, term: u64, kind: EntryKind, payload: &[u8]) {
        if self
            .blocks
            .back()
            .is_none_or(|block| block.terms.len() == BLOCK_ENTRIES)
        {
            let bytes = self.blocks.back().map_or(INITIAL_BLOCK_BYTES, |block| {
                block.bytes.len() + block.bytes.len() / 8
            });
            self.blocks.push_back(Block::with_capacity(bytes));
        }
        let block = self.blocks.back_mut().expect("a block was just ensured");
        block.terms.push(term);
        block.kinds.push(kind);
        block.bytes.extend_from_slice(payload);
        block.ends.push(block.bytes.len());
        self.next += 1;
    }

    /// Drops every entry at or above `from`, which must be within
    /// `[first_index, last_index + 1]`.
    pub(crate) fn truncate(&mut self, from: u64) {
        assert!(
            from >= self.first && from <= self.next,
            "truncation point {from} outside [{}, {}]",
            self.first,
            self.next
        );
        let slot = (from - self.base) as usize;
        let (whole, partial) = (slot / BLOCK_ENTRIES, slot % BLOCK_ENTRIES);
        if partial == 0 {
            self.blocks.truncate(whole);
        } else {
            self.blocks.truncate(whole + 1);
            self.blocks[whole].truncate(partial);
        }
        self.next = from;
    }

    /// Drops every entry at or below `index`, which must be within
    /// `[first_index - 1, last_index]`, and returns the blocks that no longer
    /// hold a live entry so the caller can choose where to free them.
    pub(crate) fn compact_through(&mut self, index: u64) -> Vec<Block> {
        assert!(
            index + 1 >= self.first && index < self.next,
            "compaction point {index} outside [{}, {}]",
            self.first - 1,
            self.next - 1
        );
        self.first = index + 1;
        let dead = (self.first - self.base) as usize / BLOCK_ENTRIES;
        self.base += (dead * BLOCK_ENTRIES) as u64;
        self.blocks.drain(..dead).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(index: u64) -> Vec<u8> {
        vec![index as u8; (index % 7) as usize]
    }

    fn filled(first: u64, count: u64) -> MemLog {
        let mut log = MemLog::new(first);
        for index in first..first + count {
            log.push(index / 1000, EntryKind::Normal, &payload(index));
        }
        log
    }

    fn assert_entries(log: &MemLog, first: u64, last: u64) {
        assert_eq!(log.last_index(), last);
        assert_eq!(log.len(), last + 1 - first);
        for index in first..=last {
            assert_eq!(log.term(index), index / 1000, "term of {index}");
            assert_eq!(log.payload(index), payload(index), "payload of {index}");
        }
    }

    #[test]
    fn entries_read_back_across_block_boundaries() {
        let count = 3 * BLOCK_ENTRIES as u64 + 17;
        let log = filled(5, count);
        assert_entries(&log, 5, 4 + count);
        assert_eq!(log.blocks.len(), 4);
    }

    #[test]
    fn compaction_frees_only_whole_dead_blocks() {
        let n = BLOCK_ENTRIES as u64;
        let mut log = filled(1, 3 * n);
        assert!(log.compact_through(0).is_empty());
        assert!(log.compact_through(n - 1).is_empty());
        assert_eq!(log.compact_through(n).len(), 1);
        assert_entries(&log, n + 1, 3 * n);
        assert_eq!(log.compact_through(2 * n + 5).len(), 1);
        assert_entries(&log, 2 * n + 6, 3 * n);

        // Compacting everything leaves an empty log that keeps numbering.
        assert_eq!(log.compact_through(3 * n).len(), 1);
        assert_eq!(log.len(), 0);
        assert_eq!(log.last_index(), 3 * n);
        log.push((3 * n + 1) / 1000, EntryKind::Normal, &payload(3 * n + 1));
        assert_entries(&log, 3 * n + 1, 3 * n + 1);
    }

    #[test]
    fn truncation_cuts_inside_and_at_block_boundaries() {
        let n = BLOCK_ENTRIES as u64;
        let mut log = filled(1, 3 * n);
        log.truncate(2 * n + 1);
        assert_eq!(log.blocks.len(), 2);
        assert_entries(&log, 1, 2 * n);
        log.truncate(n + 10);
        assert_eq!(log.blocks.len(), 2);
        assert_entries(&log, 1, n + 9);

        // Rewritten entries replace the cut suffix in place.
        for index in n + 10..=2 * n + 3 {
            log.push(index / 1000, EntryKind::Normal, &payload(index));
        }
        assert_entries(&log, 1, 2 * n + 3);
    }

    #[test]
    fn truncation_after_compaction_respects_the_new_first_index() {
        let n = BLOCK_ENTRIES as u64;
        let mut log = filled(1, 2 * n);
        log.compact_through(n + 3);
        log.truncate(n + 4);
        assert_eq!(log.len(), 0);
        assert_eq!(log.last_index(), n + 3);
        for index in n + 4..n + 8 {
            log.push(index / 1000, EntryKind::Normal, &payload(index));
        }
        assert_entries(&log, n + 4, n + 7);
    }
}
