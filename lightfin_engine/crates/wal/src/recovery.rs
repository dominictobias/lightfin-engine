//! Replay (crash recovery), snapshot, and hard-state helpers. All are plain
//! functions over a WAL directory so they can be used both by
//! [`crate::Wal::open`] (to find the next sequence number) and by callers
//! rebuilding their own state machine on startup.

use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::segment::{
    HeaderOutcome, ReadOutcome, WalEntry, entry_error, list_segments, read_entry,
    read_segment_header,
};

/// Replays every durable entry in `dir`, in sequence order, across all
/// segments. Ignores incomplete entry tails, since they are the expected
/// shape of an unclean shutdown rather than committed data.
pub fn replay(dir: &Path) -> Result<Vec<WalEntry>, WalError> {
    replay_after(dir, None)
}

/// Like [`replay`], but skips entries with `index <= after_seq` - typically
/// used to resume from the sequence number embedded in the latest
/// snapshot.
pub fn replay_after(dir: &Path, after_seq: Option<u64>) -> Result<Vec<WalEntry>, WalError> {
    replay_range(dir, after_seq, None)
}

/// Reads the complete range `(after, through]`. Stops at `through` without
/// examining any bytes in the suffix, which may still be written or replaced.
pub fn replay_through(dir: &Path, after: u64, through: u64) -> Result<Vec<WalEntry>, WalError> {
    if after >= through {
        return Ok(Vec::new());
    }
    let entries = replay_range(dir, Some(after), Some(through))?;
    if entries.last().is_none_or(|entry| entry.index != through) {
        return Err(WalError::Corrupt {
            path: dir.to_path_buf(),
            reason: format!("missing entries in replay range ({after}, {through}]"),
        });
    }
    Ok(entries)
}

fn replay_range(
    dir: &Path,
    after_seq: Option<u64>,
    through: Option<u64>,
) -> Result<Vec<WalEntry>, WalError> {
    let mut out: Vec<WalEntry> = Vec::new();
    let mut previous_seq = after_seq;
    let segments = list_segments(dir)?;
    let first = if let (Some(after), Some(_)) = (after_seq, through) {
        segments
            .partition_point(|(start, _)| *start <= after.saturating_add(1))
            .saturating_sub(1)
    } else {
        0
    };
    for (start, path) in &segments[first..] {
        if through.is_some_and(|through| *start > through) {
            break;
        }
        let file = File::open(path)?;
        let mut reader = BufReader::new(file);
        match read_segment_header(&mut reader).map_err(|error| entry_error(path, error))? {
            HeaderOutcome::Valid => {}
            HeaderOutcome::Empty | HeaderOutcome::Truncated => continue,
        }
        loop {
            match read_entry(&mut reader).map_err(|error| entry_error(path, error))? {
                ReadOutcome::Entry(entry) => {
                    if after_seq.is_some_and(|after| entry.index <= after) {
                        continue;
                    }
                    if let Some(previous) = previous_seq {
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
                    previous_seq = Some(entry.index);
                    out.push(entry);
                    if previous_seq == through {
                        return Ok(out);
                    }
                }
                ReadOutcome::Eof => break,
                ReadOutcome::Truncated => {
                    tracing::warn!(
                        path = %path.display(),
                        "wal segment ends with a truncated entry (unflushed write before a \
                         crash) - ignoring the incomplete tail"
                    );
                    // Ignore the incomplete bytes in this file. Continue
                    // with later segments so logs produced by an older
                    // reopen-after-truncation bug remain recoverable.
                    break;
                }
            }
        }
    }
    Ok(out)
}

fn snapshot_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("snapshot-{seq:020}.bin"))
}

/// Snapshot file layout: `[magic: 4][crc32 of term+payload: u32 LE]
/// [term: u64 LE][payload]`. WAL entries are CRC-guarded individually;
/// without this, a torn or bit-rotted snapshot could deserialize into
/// plausible-but-wrong state instead of failing loudly. The magic keeps an
/// old-format snapshot from being reinterpreted, and `term` is the consensus
/// term of the last included entry so a restored replica can answer for the
/// snapshot boundary (`0` for single-instance logs). Membership is not
/// recorded: voters are static configuration until learner-based membership
/// change lands (see `docs/replication.md`).
const SNAPSHOT_MAGIC: [u8; 4] = *b"LFS2";
const SNAPSHOT_HEADER_LEN: usize = SNAPSHOT_MAGIC.len() + 4 + 8;

/// A loaded snapshot: caller-owned state as of entry `index`, which was
/// appended under `term`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSnapshot {
    pub index: u64,
    pub term: u64,
    pub payload: Vec<u8>,
}

/// Durably writes a snapshot of caller-owned state as of `seq` (the last
/// WAL sequence number reflected in `bytes`, appended under `term`), then
/// prunes older snapshots so `dir` only ever holds the latest one.
///
/// The write is atomic from the point of view of a reader: content lands
/// in a temp file, which is fsynced and then renamed into place.
pub fn write_snapshot(dir: &Path, seq: u64, term: u64, bytes: &[u8]) -> Result<(), WalError> {
    fs::create_dir_all(dir)?;
    let final_path = snapshot_path(dir, seq);
    let tmp_path = dir.join(format!("snapshot-{seq:020}.bin.tmp"));

    {
        let mut file = File::create(&tmp_path)?;
        let term_bytes = term.to_le_bytes();
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&term_bytes);
        hasher.update(bytes);
        file.write_all(&SNAPSHOT_MAGIC)?;
        file.write_all(&hasher.finalize().to_le_bytes())?;
        file.write_all(&term_bytes)?;
        file.write_all(bytes)?;
        file.sync_data()?;
    }
    fs::rename(&tmp_path, &final_path)?;
    File::open(dir)?.sync_all()?;

    // Best-effort pruning of older snapshots; failing to delete one isn't
    // fatal to durability, just housekeeping.
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path == final_path {
            continue;
        }
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("snapshot-") && n.ends_with(".bin"))
        {
            let _ = fs::remove_file(&path);
        }
    }
    Ok(())
}

/// Loads the most recent snapshot in `dir`, if any, verifying its checksum.
/// A corrupt snapshot is an error, never silently treated as absent: the WAL
/// segments it superseded have been compacted, so recovering without it
/// would silently lose state.
pub fn load_latest_snapshot(dir: &Path) -> Result<Option<WalSnapshot>, WalError> {
    let Some((seq, path)) = latest_snapshot(dir)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    File::open(&path)?.read_to_end(&mut bytes)?;
    if bytes.len() < SNAPSHOT_HEADER_LEN {
        return Err(WalError::Corrupt {
            path,
            reason: "snapshot shorter than its header".to_string(),
        });
    }
    let (magic, rest) = bytes.split_at(SNAPSHOT_MAGIC.len());
    if magic != SNAPSHOT_MAGIC {
        return Err(WalError::Corrupt {
            path,
            reason: format!("bad snapshot magic {magic:02x?}; expected {SNAPSHOT_MAGIC:02x?}"),
        });
    }
    let (crc_bytes, covered) = rest.split_at(4);
    let expected = u32::from_le_bytes(crc_bytes.try_into().expect("split length checked"));
    if crc32fast::hash(covered) != expected {
        return Err(WalError::Corrupt {
            path,
            reason: "snapshot checksum mismatch".to_string(),
        });
    }
    let (term_bytes, payload) = covered.split_at(8);
    Ok(Some(WalSnapshot {
        index: seq,
        term: u64::from_le_bytes(term_bytes.try_into().expect("split length checked")),
        payload: payload.to_vec(),
    }))
}

fn hard_state_path(dir: &Path) -> PathBuf {
    dir.join("hard-state.bin")
}

/// The consensus state that must survive a crash for Raft's safety argument:
/// the highest term this directory has ever seen, the candidate voted for in
/// that term (`0` = none), and the highest known committed index (a recovery
/// hint; commitment is re-derived, never trusted beyond the durable log).
///
/// This generalizes the earlier single-purpose leader-term file: recording a
/// term durably *before* acting under it is what lets any replica reject a
/// deposed leader that reconnects after a promotion, without the two ever
/// talking to each other directly. Single-instance directories simply keep
/// the zero value forever.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardState {
    pub term: u64,
    pub vote: u64,
    pub commit: u64,
}

/// Reads the durable hard state, or the zero state if none was ever written.
pub fn read_hard_state(dir: &Path) -> Result<HardState, WalError> {
    let path = hard_state_path(dir);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(HardState::default());
        }
        Err(error) => return Err(error.into()),
    };
    let array: [u8; 24] = bytes.as_slice().try_into().map_err(|_| WalError::Corrupt {
        path,
        reason: format!("hard state file is {} bytes, expected 24", bytes.len()),
    })?;
    Ok(HardState {
        term: u64::from_le_bytes(array[0..8].try_into().expect("sliced 8 bytes")),
        vote: u64::from_le_bytes(array[8..16].try_into().expect("sliced 8 bytes")),
        commit: u64::from_le_bytes(array[16..24].try_into().expect("sliced 8 bytes")),
    })
}

/// Atomically and durably records `state`, written the same
/// temp-file-then-fsync-then-rename way as a snapshot. Consensus rules,
/// not this primitive, enforce monotonicity: callers persist a new term or
/// vote *before* sending any message that depends on it.
pub fn write_hard_state(dir: &Path, state: HardState) -> Result<(), WalError> {
    fs::create_dir_all(dir)?;
    let final_path = hard_state_path(dir);
    let tmp_path = dir.join("hard-state.bin.tmp");
    {
        let mut file = File::create(&tmp_path)?;
        let mut bytes = [0u8; 24];
        bytes[0..8].copy_from_slice(&state.term.to_le_bytes());
        bytes[8..16].copy_from_slice(&state.vote.to_le_bytes());
        bytes[16..24].copy_from_slice(&state.commit.to_le_bytes());
        file.write_all(&bytes)?;
        file.sync_data()?;
    }
    fs::rename(&tmp_path, &final_path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Reads the term currently recorded in `dir`'s hard state and durably
/// claims the next one, returning it. A process starting in the primary
/// role calls this once, before shipping or accepting any replicated
/// traffic, so every primary run against `dir` - an ordinary restart or a
/// former standby being promoted after failover - acts under a term
/// strictly greater than any this directory has ever recorded. The vote is
/// cleared: a claimed term is this node's own leadership term, not a vote
/// granted to a peer.
pub fn claim_next_leader_term(dir: &Path) -> Result<u64, WalError> {
    let state = read_hard_state(dir)?;
    let next = state.term.saturating_add(1);
    write_hard_state(
        dir,
        HardState {
            term: next,
            vote: 0,
            commit: state.commit,
        },
    )?;
    Ok(next)
}

/// Returns the newest published snapshot's index without reading its payload.
pub fn latest_snapshot_seq(dir: &Path) -> Result<Option<u64>, WalError> {
    Ok(latest_snapshot(dir)?.map(|(seq, _)| seq))
}

fn latest_snapshot(dir: &Path) -> Result<Option<(u64, PathBuf)>, WalError> {
    if !dir.exists() {
        return Ok(None);
    }
    let mut latest: Option<(u64, PathBuf)> = None;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(rest) = name
            .strip_prefix("snapshot-")
            .and_then(|s| s.strip_suffix(".bin"))
        else {
            continue;
        };
        if let Ok(seq) = rest.parse::<u64>()
            && latest.as_ref().is_none_or(|(best, _)| seq > *best)
        {
            latest = Some((seq, path));
        }
    }
    Ok(latest)
}
