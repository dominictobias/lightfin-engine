//! Replay (crash recovery) and snapshot helpers. Both are plain functions
//! over a WAL directory so they can be used both by [`crate::Wal::open`]
//! (to find the next sequence number) and by callers rebuilding their own
//! state machine on startup.

use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::segment::{
    ReadOutcome, discard_segments_through, entry_error, list_segments, read_entry,
};

/// Replays every durable entry in `dir`, in sequence order, across all
/// segments. Ignores incomplete entry tails, since they are the expected
/// shape of an unclean shutdown rather than committed data.
pub fn replay(dir: &Path) -> Result<Vec<(u64, Vec<u8>)>, WalError> {
    replay_after(dir, None)
}

/// Like [`replay`], but skips entries with `seq <= after_seq` - typically
/// used to resume from the sequence number embedded in the latest
/// snapshot.
pub fn replay_after(dir: &Path, after_seq: Option<u64>) -> Result<Vec<(u64, Vec<u8>)>, WalError> {
    let mut out = Vec::new();
    let mut previous_seq = after_seq;
    for (_, path) in list_segments(dir)? {
        let file = File::open(&path)?;
        let mut reader = BufReader::new(file);
        loop {
            match read_entry(&mut reader).map_err(|error| entry_error(&path, error))? {
                ReadOutcome::Entry(seq, payload) => {
                    if after_seq.is_some_and(|after| seq <= after) {
                        continue;
                    }
                    if let Some(previous) = previous_seq {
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
                    previous_seq = Some(seq);
                    out.push((seq, payload));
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

/// Every snapshot file is `[crc32 of payload: u32 LE][payload]`. WAL entries
/// are CRC-guarded individually; without this, a torn or bit-rotted snapshot
/// could deserialize into plausible-but-wrong state instead of failing loudly.
const SNAPSHOT_CRC_LEN: usize = 4;

/// Durably writes a snapshot of caller-owned state as of `seq` (the last
/// WAL sequence number reflected in `bytes`), then prunes older snapshots
/// so `dir` only ever holds the latest one.
///
/// The write is atomic from the point of view of a reader: content lands
/// in a temp file, which is fsynced and then renamed into place.
pub fn write_snapshot(dir: &Path, seq: u64, bytes: &[u8]) -> Result<(), WalError> {
    fs::create_dir_all(dir)?;
    let final_path = snapshot_path(dir, seq);
    let tmp_path = dir.join(format!("snapshot-{seq:020}.bin.tmp"));

    {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&crc32fast::hash(bytes).to_le_bytes())?;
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

/// Installs a snapshot into an offline WAL directory and discards every old
/// segment it supersedes. This is used to fast-forward a lagging replication
/// standby before its writer is opened. The snapshot is written and fsynced
/// first, so a crash during segment deletion still leaves a recoverable state.
pub fn install_snapshot(dir: &Path, seq: u64, bytes: &[u8]) -> Result<(), WalError> {
    write_snapshot(dir, seq, bytes)?;
    discard_segments_through(dir, seq)?;
    Ok(())
}

/// Loads the most recent snapshot in `dir`, if any, as `(seq, bytes)`,
/// verifying its checksum. A corrupt snapshot is an error, never silently
/// treated as absent: the WAL segments it superseded have been compacted,
/// so recovering without it would silently lose state.
pub fn load_latest_snapshot(dir: &Path) -> Result<Option<(u64, Vec<u8>)>, WalError> {
    let Some((seq, path)) = latest_snapshot(dir)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    File::open(&path)?.read_to_end(&mut bytes)?;
    if bytes.len() < SNAPSHOT_CRC_LEN {
        return Err(WalError::Corrupt {
            path,
            reason: "snapshot shorter than its checksum header".to_string(),
        });
    }
    let (crc_bytes, payload) = bytes.split_at(SNAPSHOT_CRC_LEN);
    let expected = u32::from_le_bytes(crc_bytes.try_into().expect("split length checked"));
    if crc32fast::hash(payload) != expected {
        return Err(WalError::Corrupt {
            path,
            reason: "snapshot checksum mismatch".to_string(),
        });
    }
    Ok(Some((seq, payload.to_vec())))
}

fn leader_term_path(dir: &Path) -> PathBuf {
    dir.join("leader-term.bin")
}

/// Durable leader term recorded in `dir`, or `0` if none has ever been
/// claimed there (a fresh WAL directory, or one replication has never
/// touched). Stored as 8 little-endian bytes, written the same
/// temp-file-then-fsync-then-rename way as a snapshot - see
/// [`claim_next_leader_term`] for why this exists.
pub fn read_leader_term(dir: &Path) -> Result<u64, WalError> {
    let path = leader_term_path(dir);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let array: [u8; 8] = bytes.as_slice().try_into().map_err(|_| WalError::Corrupt {
        path,
        reason: format!("leader term file is {} bytes, expected 8", bytes.len()),
    })?;
    Ok(u64::from_le_bytes(array))
}

/// Atomically records `term` as the durable leader term for `dir`.
pub fn write_leader_term(dir: &Path, term: u64) -> Result<(), WalError> {
    fs::create_dir_all(dir)?;
    let final_path = leader_term_path(dir);
    let tmp_path = dir.join("leader-term.bin.tmp");
    {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&term.to_le_bytes())?;
        file.sync_data()?;
    }
    fs::rename(&tmp_path, &final_path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Reads the leader term currently recorded in `dir` and durably claims
/// the next one, returning it. A process starting in the primary role
/// calls this once, before shipping or accepting any replicated traffic,
/// so every primary run against `dir` - whether an ordinary restart or a
/// former standby being promoted after failover, since promotion reuses
/// the standby's own `wal_dir` verbatim - is assigned a term strictly
/// greater than any this directory has ever recorded. That includes
/// terms recorded purely by receiving replication traffic (see
/// `replication::serve`'s standby-side handshake, which durably records
/// the connecting primary's term here too), not just terms this
/// directory's own primary role has claimed - which is what lets a
/// standby's recorded term reject a stale primary reconnecting after a
/// promotion, without the two sides ever talking to each other directly.
pub fn claim_next_leader_term(dir: &Path) -> Result<u64, WalError> {
    let next = read_leader_term(dir)?.saturating_add(1);
    write_leader_term(dir, next)?;
    Ok(next)
}

pub(crate) fn latest_snapshot_seq(dir: &Path) -> Result<Option<u64>, WalError> {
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
