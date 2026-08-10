//! On-disk framing for WAL entries and segment file bookkeeping.
//!
//! Every segment file starts with an 8-byte magic (`LFWAL002`) so a format
//! change fails loudly instead of misreading old bytes. Each entry is
//! `[len: u32 LE][index: u64 LE][term: u64 LE][kind: u8][crc32: u32 LE][payload]`,
//! where the CRC covers `index`, `term`, `kind`, and `payload` so a corrupted
//! header is also caught. `index` is the gap-free log position and `term` the
//! consensus term under which the entry was appended; single-instance logs
//! carry term `0` throughout. Segments are named `{start_index:020}.wal`; the
//! fixed-width, zero-padded name means lexicographic and numeric ordering
//! agree.

use std::fs;
use std::io::{self, BufReader, Read, Seek};
use std::path::{Path, PathBuf};

use crate::error::WalError;

pub(crate) const SEGMENT_MAGIC: [u8; 8] = *b"LFWAL002";
const LEN_BYTES: usize = 4;
const INDEX_BYTES: usize = 8;
const TERM_BYTES: usize = 8;
const KIND_BYTES: usize = 1;
const CRC_BYTES: usize = 4;
pub(crate) const ENTRY_HEADER_BYTES: u64 =
    (LEN_BYTES + INDEX_BYTES + TERM_BYTES + KIND_BYTES + CRC_BYTES) as u64;
pub(crate) const MAX_ENTRY_BYTES: usize = 64 * 1024 * 1024;

/// What a log entry's payload means to the state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum EntryKind {
    /// A complete engine transition record.
    Normal = 0,
    /// A consensus membership change; carries no engine transition. The
    /// engine advances past it without applying anything.
    ConfChange = 1,
}

impl EntryKind {
    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Normal),
            1 => Some(Self::ConfChange),
            _ => None,
        }
    }
}

/// One durable log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalEntry {
    pub index: u64,
    pub term: u64,
    pub kind: EntryKind,
    pub payload: Vec<u8>,
}

pub(crate) enum ReadOutcome {
    Entry(WalEntry),
    /// Clean end of this segment: no partial entry was started.
    Eof,
    /// The segment ends mid-entry - the writer crashed (or was killed)
    /// after writing some but not all of an entry's bytes. This is
    /// expected at the tail of the last segment after an unclean shutdown
    /// and is not corruption: everything up to here is still valid.
    Truncated,
}

pub(crate) enum HeaderOutcome {
    Valid,
    /// The file ends before a complete magic - a crash between segment
    /// creation and the header write. The file holds no entries.
    Truncated,
    /// Empty file: created but never written. Equivalent to `Truncated`
    /// for readers, distinguished only for clearer diagnostics.
    Empty,
}

/// Reads and verifies the segment magic. A wrong magic is corruption (or a
/// foreign/old-format file) and fails loudly.
pub(crate) fn read_segment_header<R: Read>(r: &mut R) -> io::Result<HeaderOutcome> {
    let mut magic = [0u8; SEGMENT_MAGIC.len()];
    let read = read_up_to(r, &mut magic)?;
    if read == 0 {
        return Ok(HeaderOutcome::Empty);
    }
    if read < magic.len() {
        return Ok(HeaderOutcome::Truncated);
    }
    if magic != SEGMENT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "bad segment magic {:02x?}; expected {:02x?} - not a {} segment",
                magic,
                SEGMENT_MAGIC,
                std::str::from_utf8(&SEGMENT_MAGIC).expect("magic is ascii"),
            ),
        ));
    }
    Ok(HeaderOutcome::Valid)
}

pub(crate) fn read_entry<R: Read>(r: &mut R) -> io::Result<ReadOutcome> {
    let mut len_buf = [0u8; LEN_BYTES];
    let len_bytes_read = read_up_to(r, &mut len_buf)?;
    if len_bytes_read == 0 {
        return Ok(ReadOutcome::Eof);
    }
    if len_bytes_read < LEN_BYTES {
        return Ok(ReadOutcome::Truncated);
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_ENTRY_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("wal entry length {len} exceeds limit {MAX_ENTRY_BYTES}"),
        ));
    }

    let mut index_buf = [0u8; INDEX_BYTES];
    if read_up_to(r, &mut index_buf)? < INDEX_BYTES {
        return Ok(ReadOutcome::Truncated);
    }
    let mut term_buf = [0u8; TERM_BYTES];
    if read_up_to(r, &mut term_buf)? < TERM_BYTES {
        return Ok(ReadOutcome::Truncated);
    }
    let mut kind_buf = [0u8; KIND_BYTES];
    if read_up_to(r, &mut kind_buf)? < KIND_BYTES {
        return Ok(ReadOutcome::Truncated);
    }
    let mut crc_buf = [0u8; CRC_BYTES];
    if read_up_to(r, &mut crc_buf)? < CRC_BYTES {
        return Ok(ReadOutcome::Truncated);
    }

    let mut payload = vec![0u8; len];
    if read_up_to(r, &mut payload)? < len {
        return Ok(ReadOutcome::Truncated);
    }

    let expected_crc = u32::from_le_bytes(crc_buf);
    if entry_crc(&index_buf, &term_buf, kind_buf[0], &payload) != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "wal entry crc mismatch (mid-file corruption, not a clean truncation)",
        ));
    }
    let Some(kind) = EntryKind::from_byte(kind_buf[0]) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown wal entry kind {}", kind_buf[0]),
        ));
    };

    Ok(ReadOutcome::Entry(WalEntry {
        index: u64::from_le_bytes(index_buf),
        term: u64::from_le_bytes(term_buf),
        kind,
        payload,
    }))
}

pub(crate) fn entry_crc(index: &[u8; 8], term: &[u8; 8], kind: u8, payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(index);
    hasher.update(term);
    hasher.update(&[kind]);
    hasher.update(payload);
    hasher.finalize()
}

/// Reads until `buf` is full or EOF and returns the number of bytes read.
fn read_up_to<R: Read>(r: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match r.read(&mut buf[total..]) {
            Ok(0) => return Ok(total),
            Ok(n) => total += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

pub(crate) fn segment_path(dir: &Path, start_seq: u64) -> PathBuf {
    dir.join(format!("{start_seq:020}.wal"))
}

/// Lists segment files in `dir`, sorted by their starting sequence number.
pub(crate) fn list_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>, WalError> {
    let mut segments = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if path.extension().and_then(|e| e.to_str()) != Some("wal") {
            continue;
        }
        if let Ok(start_seq) = name.parse::<u64>() {
            segments.push((start_seq, path));
        }
    }
    segments.sort_by_key(|(seq, _)| *seq);
    Ok(segments)
}

/// Scans every segment, repairs incomplete entry (or header) tails left by a
/// crash, validates sequence continuity, and returns the highest entry.
///
/// Older versions could create a later segment after reopening a truncated
/// one, so repair continues across segment boundaries instead of assuming a
/// partial entry can only occur in the numerically last file.
pub(crate) fn repair_tail_and_max_seq(dir: &Path) -> Result<Option<(u64, u64)>, WalError> {
    let mut max: Option<(u64, u64)> = None;
    for (_, path) in list_segments(dir)? {
        let file = fs::OpenOptions::new().read(true).write(true).open(&path)?;
        let mut reader = BufReader::new(file);
        match read_segment_header(&mut reader).map_err(|error| entry_error(&path, error))? {
            HeaderOutcome::Valid => {}
            HeaderOutcome::Empty => continue,
            HeaderOutcome::Truncated => {
                tracing::warn!(
                    path = %path.display(),
                    "repairing segment with an incomplete header (crash during creation)"
                );
                reader.get_ref().set_len(0)?;
                reader.get_ref().sync_data()?;
                continue;
            }
        }
        let mut valid_len = reader.stream_position()?;
        loop {
            match read_entry(&mut reader).map_err(|error| entry_error(&path, error))? {
                ReadOutcome::Entry(entry) => {
                    if let Some((previous, _)) = max {
                        let expected =
                            previous.checked_add(1).ok_or(WalError::SequenceExhausted)?;
                        if entry.index != expected {
                            return Err(WalError::Corrupt {
                                path: path.clone(),
                                reason: format!(
                                    "non-contiguous sequence: expected {expected}, found {}",
                                    entry.index
                                ),
                            });
                        }
                    }
                    max = Some((entry.index, entry.term));
                    valid_len = reader.stream_position()?;
                }
                ReadOutcome::Eof => break,
                ReadOutcome::Truncated => {
                    tracing::warn!(
                        path = %path.display(),
                        valid_len,
                        "repairing truncated wal entry tail"
                    );
                    reader.get_ref().set_len(valid_len)?;
                    reader.get_ref().sync_data()?;
                    break;
                }
            }
        }
    }
    Ok(max)
}

/// Removes every entry with `index >= from_index` from the durable log: later
/// segments are deleted whole, and the segment containing `from_index` is cut
/// at the boundary. This is the consensus conflict path - a follower
/// discarding an uncommitted suffix that a new leader's log supersedes. The
/// caller (the writer thread) must have flushed and must reopen its active
/// segment afterwards.
pub(crate) fn truncate_entries_from(dir: &Path, from_index: u64) -> Result<(), WalError> {
    let mut removed_any = false;
    let mut cut = false;
    for (start_seq, path) in list_segments(dir)? {
        if cut || start_seq >= from_index {
            fs::remove_file(&path)?;
            removed_any = true;
            continue;
        }
        // This segment starts below the truncation point but may reach it.
        let file = fs::OpenOptions::new().read(true).write(true).open(&path)?;
        let mut reader = BufReader::new(file);
        match read_segment_header(&mut reader).map_err(|error| entry_error(&path, error))? {
            HeaderOutcome::Valid => {}
            HeaderOutcome::Empty | HeaderOutcome::Truncated => continue,
        }
        let mut keep_len = reader.stream_position()?;
        loop {
            match read_entry(&mut reader).map_err(|error| entry_error(&path, error))? {
                ReadOutcome::Entry(entry) if entry.index < from_index => {
                    keep_len = reader.stream_position()?;
                }
                ReadOutcome::Entry(_) => {
                    reader.get_ref().set_len(keep_len)?;
                    reader.get_ref().sync_data()?;
                    cut = true;
                    break;
                }
                ReadOutcome::Eof | ReadOutcome::Truncated => break,
            }
        }
    }
    if removed_any {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Removes every segment file in `dir`. This is the consensus
/// snapshot-transfer path: an installed snapshot supersedes the entire local
/// log, so no existing entry survives. The caller (the writer thread) reopens
/// a fresh active segment starting after the snapshot boundary afterwards.
pub(crate) fn discard_all_segments(dir: &Path) -> Result<(), WalError> {
    let mut removed_any = false;
    for (_, path) in list_segments(dir)? {
        fs::remove_file(&path)?;
        removed_any = true;
    }
    if removed_any {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Reclaims complete, closed segments covered by `snapshot_seq`. The last
/// segment is retained because it may be the writer's active file. Callers
/// use a writer checkpoint before this function, so that last segment starts
/// strictly after the snapshot boundary.
pub(crate) fn prune_segments_through(dir: &Path, snapshot_seq: u64) -> Result<usize, WalError> {
    let segments = list_segments(dir)?;
    let mut removed = 0;
    // The last segment is always the writer's (possibly active) file; it
    // starts strictly after the snapshot boundary once the caller has
    // checkpointed, so it is never a compaction candidate.
    let candidate_count = segments.len().saturating_sub(1);
    for (_, path) in segments.iter().take(candidate_count) {
        if max_seq_in_segment(path)?.is_none_or(|max_seq| max_seq <= snapshot_seq) {
            fs::remove_file(path)?;
            removed += 1;
        }
    }
    if removed > 0 {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(removed)
}

fn max_seq_in_segment(path: &Path) -> Result<Option<u64>, WalError> {
    let file = fs::File::open(path)?;
    let mut reader = BufReader::new(file);
    match read_segment_header(&mut reader).map_err(|error| entry_error(path, error))? {
        HeaderOutcome::Valid => {}
        HeaderOutcome::Empty | HeaderOutcome::Truncated => return Ok(None),
    }
    let mut max = None;
    loop {
        match read_entry(&mut reader).map_err(|error| entry_error(path, error))? {
            ReadOutcome::Entry(entry) => max = Some(entry.index),
            ReadOutcome::Eof => return Ok(max),
            ReadOutcome::Truncated => {
                return Err(WalError::Corrupt {
                    path: path.to_path_buf(),
                    reason: "cannot compact a segment with a truncated entry".to_string(),
                });
            }
        }
    }
}

pub(crate) fn entry_error(path: &Path, error: io::Error) -> WalError {
    if error.kind() == io::ErrorKind::InvalidData {
        WalError::Corrupt {
            path: path.to_path_buf(),
            reason: error.to_string(),
        }
    } else {
        WalError::Io(error)
    }
}
