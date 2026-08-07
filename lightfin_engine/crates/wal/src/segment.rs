//! On-disk framing for WAL entries and segment file bookkeeping.
//!
//! Each entry is `[len: u32 LE][seq: u64 LE][crc32: u32 LE][payload]`, where
//! the CRC covers `seq` and `payload` so a corrupted header is also caught.
//! Segments are named `{start_seq:020}.wal`; the fixed-width, zero-padded
//! name means lexicographic and numeric ordering agree.

use std::fs;
use std::io::{self, BufReader, Read, Seek};
use std::path::{Path, PathBuf};

use crate::error::WalError;

const LEN_BYTES: usize = 4;
const SEQ_BYTES: usize = 8;
const CRC_BYTES: usize = 4;
pub(crate) const MAX_ENTRY_BYTES: usize = 64 * 1024 * 1024;

pub(crate) enum ReadOutcome {
    Entry(u64, Vec<u8>),
    /// Clean end of this segment: no partial entry was started.
    Eof,
    /// The segment ends mid-entry - the writer crashed (or was killed)
    /// after writing some but not all of an entry's bytes. This is
    /// expected at the tail of the last segment after an unclean shutdown
    /// and is not corruption: everything up to here is still valid.
    Truncated,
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

    let mut seq_buf = [0u8; SEQ_BYTES];
    if read_up_to(r, &mut seq_buf)? < SEQ_BYTES {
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
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&seq_buf);
    hasher.update(&payload);
    if hasher.finalize() != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "wal entry crc mismatch (mid-file corruption, not a clean truncation)",
        ));
    }

    Ok(ReadOutcome::Entry(u64::from_le_bytes(seq_buf), payload))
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

/// Scans every segment, repairs incomplete entry tails left by a crash,
/// validates sequence continuity, and returns the highest sequence number.
///
/// Older versions could create a later segment after reopening a truncated
/// one, so repair continues across segment boundaries instead of assuming a
/// partial entry can only occur in the numerically last file.
pub(crate) fn repair_tail_and_max_seq(dir: &Path) -> Result<Option<u64>, WalError> {
    let mut max: Option<u64> = None;
    for (_, path) in list_segments(dir)? {
        let file = fs::OpenOptions::new().read(true).write(true).open(&path)?;
        let mut reader = BufReader::new(file);
        let mut valid_len = 0;
        loop {
            match read_entry(&mut reader).map_err(|error| entry_error(&path, error))? {
                ReadOutcome::Entry(seq, _) => {
                    if let Some(previous) = max {
                        let expected =
                            previous.checked_add(1).ok_or(WalError::SequenceExhausted)?;
                        if seq != expected {
                            return Err(WalError::Corrupt {
                                path: path.clone(),
                                reason: format!(
                                    "non-contiguous sequence: expected {expected}, found {seq}"
                                ),
                            });
                        }
                    }
                    max = Some(seq);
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

/// Reclaims complete, closed segments covered by `snapshot_seq`. The last
/// segment is retained because it may be the writer's active file. Callers
/// use a writer checkpoint before this function, so that last segment starts
/// strictly after the snapshot boundary.
pub(crate) fn prune_segments_through(dir: &Path, snapshot_seq: u64) -> Result<usize, WalError> {
    prune_segments(dir, snapshot_seq, true)
}

/// Removes every segment fully covered by a newly installed snapshot. This is
/// only safe when no writer has the directory open (the replication receiver
/// uses it before lazily opening its local WAL).
pub(crate) fn discard_segments_through(dir: &Path, snapshot_seq: u64) -> Result<usize, WalError> {
    prune_segments(dir, snapshot_seq, false)
}

fn prune_segments(dir: &Path, snapshot_seq: u64, retain_last: bool) -> Result<usize, WalError> {
    let segments = list_segments(dir)?;
    let mut removed = 0;
    let candidate_count = if retain_last {
        segments.len().saturating_sub(1)
    } else {
        segments.len()
    };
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
    let mut max = None;
    loop {
        match read_entry(&mut reader).map_err(|error| entry_error(path, error))? {
            ReadOutcome::Entry(seq, _) => max = Some(seq),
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
