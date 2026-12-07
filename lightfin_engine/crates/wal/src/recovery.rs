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
use crate::writer::{SegmentWriter, SyncLevel};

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
    replay_range(dir, Some(after), Some(through))
}

fn replay_range(
    dir: &Path,
    after_seq: Option<u64>,
    through: Option<u64>,
) -> Result<Vec<WalEntry>, WalError> {
    let mut out = Vec::new();
    visit_entries(dir, after_seq, through, |entry| {
        out.push(entry);
        Ok(())
    })?;
    Ok(out)
}

fn visit_entries(
    dir: &Path,
    after_seq: Option<u64>,
    through: Option<u64>,
    mut visit: impl FnMut(WalEntry) -> Result<(), WalError>,
) -> Result<(), WalError> {
    if matches!((after_seq, through), (Some(after), Some(through)) if after >= through) {
        return Ok(());
    }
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
                    visit(entry)?;
                    if previous_seq == through {
                        return Ok(());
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
    if let Some(through) = through {
        return Err(WalError::Corrupt {
            path: dir.to_path_buf(),
            reason: format!("missing entries after {previous_seq:?} through {through}"),
        });
    }
    Ok(())
}

/// Copies a stopped voter's committed checkpoint and suffix to a new WAL
/// directory on the destination filesystem. The source can also be a stable
/// storage image or a previously exported archive. The persisted commit hint
/// can lag a live voter, so the returned (checkpoint, commit) is the exact
/// recovery point and must be reconciled with the venue before using the seed.
/// The resulting directory may seed only an isolated replacement cluster.
pub fn copy_committed_checkpoint(
    source: &Path,
    destination: &Path,
) -> Result<(u64, u64), WalError> {
    let corrupt = |reason: &str| WalError::Corrupt {
        path: source.to_path_buf(),
        reason: reason.to_string(),
    };
    let snapshot = load_latest_snapshot(source)?
        .ok_or_else(|| corrupt("a committed Raft checkpoint is required"))?;
    let hard_state = read_hard_state(source)?;
    if snapshot.index == 0 || snapshot.term == 0 || hard_state.term < snapshot.term {
        return Err(corrupt(
            "checkpoint and hard state do not describe a Raft voter",
        ));
    }
    let commit = hard_state.commit.max(snapshot.index);
    commit.checked_add(1).ok_or(WalError::SequenceExhausted)?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let stage = tempfile::tempdir_in(parent)?;
    write_consensus_snapshot(
        stage.path(),
        snapshot.index,
        snapshot.term,
        &snapshot.membership,
        &snapshot.payload,
    )?;

    if snapshot.index < commit {
        let mut last_term = snapshot.term;
        let mut writer = SegmentWriter::open_new(
            stage.path(),
            snapshot.index + 1,
            64 * 1024 * 1024,
            SyncLevel::Data,
        )?;
        visit_entries(source, Some(snapshot.index), Some(commit), |entry| {
            if entry.term < last_term || entry.term > hard_state.term {
                return Err(corrupt("invalid entry term in committed Raft suffix"));
            }
            last_term = entry.term;
            writer.write_entry(entry.index, entry.term, entry.kind, &entry.payload)
        })?;
        writer.force()?;
    }
    write_hard_state(
        stage.path(),
        HardState {
            term: hard_state.term,
            vote: 0,
            commit,
        },
    )?;

    // Reserve the name exclusively before replacing the empty directory with
    // the completed archive. A failed or interrupted read leaves no seed.
    fs::create_dir(destination)?;
    if let Err(error) = fs::rename(stage.path(), destination) {
        let _ = fs::remove_dir(destination);
        return Err(error.into());
    }
    File::open(parent)?.sync_all()?;
    Ok((snapshot.index, commit))
}

fn snapshot_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("snapshot-{seq:020}.bin"))
}

/// Snapshot layout: magic, CRC32 of the remaining bytes, term (u64 LE),
/// membership length (u32 LE), membership bytes, and engine payload.
const SNAPSHOT_MAGIC: [u8; 4] = *b"LFS3";
const SNAPSHOT_HEADER_LEN: usize = SNAPSHOT_MAGIC.len() + 4 + 8 + 4;

/// A loaded snapshot: caller-owned state as of entry `index`, which was
/// appended under `term`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSnapshot {
    pub index: u64,
    pub term: u64,
    pub membership: Vec<u8>,
    pub payload: Vec<u8>,
}

/// Durably writes a snapshot of caller-owned state as of `seq` (the last
/// WAL sequence number reflected in `bytes`, appended under `term`), then
/// prunes older snapshots so `dir` only ever holds the latest one.
///
/// The write is atomic from the point of view of a reader: content lands
/// in a temp file, which is fsynced and then renamed into place.
pub fn write_snapshot(dir: &Path, seq: u64, term: u64, bytes: &[u8]) -> Result<(), WalError> {
    write_consensus_snapshot(dir, seq, term, &[], bytes)
}

/// Atomically publishes the engine snapshot and the Raft configuration at
/// the same log index. Membership is opaque to the WAL.
pub fn write_consensus_snapshot(
    dir: &Path,
    seq: u64,
    term: u64,
    membership: &[u8],
    bytes: &[u8],
) -> Result<(), WalError> {
    fs::create_dir_all(dir)?;
    let final_path = snapshot_path(dir, seq);
    let tmp_path = dir.join(format!("snapshot-{seq:020}.bin.tmp"));

    {
        let mut file = File::create(&tmp_path)?;
        let term_bytes = term.to_le_bytes();
        let membership_len = u32::try_from(membership.len())
            .map_err(|_| WalError::EntryTooLarge {
                size: membership.len(),
                max: u32::MAX as usize,
            })?
            .to_le_bytes();
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&term_bytes);
        hasher.update(&membership_len);
        hasher.update(membership);
        hasher.update(bytes);
        file.write_all(&SNAPSHOT_MAGIC)?;
        file.write_all(&hasher.finalize().to_le_bytes())?;
        file.write_all(&term_bytes)?;
        file.write_all(&membership_len)?;
        file.write_all(membership)?;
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
    let (term_bytes, rest) = covered.split_at(8);
    let (membership_len, rest) = rest.split_at(4);
    let membership_len =
        u32::from_le_bytes(membership_len.try_into().expect("split length checked")) as usize;
    let (membership, payload) =
        rest.split_at_checked(membership_len)
            .ok_or_else(|| WalError::Corrupt {
                path,
                reason: "snapshot membership extends past the end of the file".to_string(),
            })?;
    Ok(Some(WalSnapshot {
        index: seq,
        term: u64::from_le_bytes(term_bytes.try_into().expect("split length checked")),
        membership: membership.to_vec(),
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
