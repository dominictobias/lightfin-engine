//! Raft integration for the Lightfin engine (see `docs/replication.md`).
//!
//! The consensus core is `raft-rs`: a pure, I/O-free state machine driven by
//! `tick()` / `step()` / `ready()` / `advance()` from the deployment's own
//! polling loop. This crate supplies the piece raft-rs deliberately does not:
//! durable storage, implemented over the Lightfin WAL so the Raft log *is*
//! the engine's write-ahead log - one file format, one fsync path, one
//! recovery routine.
//!
//! [`WalStorage`] keeps an in-memory image of the log suffix (everything
//! after the latest snapshot) for the read-side [`Storage`] trait, and writes
//! through to the WAL on [`WalStorage::append`]. Terms ride the WAL's entry
//! framing, hard state uses the WAL directory's `hard-state.bin`, and leader
//! conflicts map to [`wal::Wal::truncate_from`].
//!
//! [`ReplicaDriver`] wraps the whole node: it owns the `RawNode`, drains
//! engine proposals, exchanges raft messages over the TCP peer plane, and
//! maintains the quorum commit watermark the engine's visibility gates read.

mod driver;
mod idle;
mod memlog;
mod peer;
mod service;

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use prost::Message;
use raft::prelude::{ConfChangeV2, ConfState, Entry, EntryType, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use thiserror::Error;
use wal::{EntryKind, Wal, WalConfig};

use crate::memlog::MemLog;

pub use driver::{
    CommittedEntry, DriverConfig, DriverCounters, DriverError, Peer, ReplicaDriver,
    VoterReplacement,
};
pub use idle::Idle;
pub use service::{DriverService, DriverShared};

#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error("wal error: {0}")]
    Wal(#[from] wal::WalError),

    #[error(
        "raft assigned index {expected} but the wal assigned {assigned}; the log and consensus \
         state have diverged"
    )]
    IndexMismatch { expected: u64, assigned: u64 },

    #[error(
        "append starting at {first_new} is outside the log's writable range \
         [{first_index}, {next_index}]"
    )]
    NonContiguous {
        first_new: u64,
        first_index: u64,
        next_index: u64,
    },

    #[error("unsupported Raft log entry type")]
    UnsupportedEntryKind,

    #[error("invalid Raft membership encoding: {0}")]
    MembershipEncoding(#[from] prost::DecodeError),

    #[error("could not restore Raft membership: {0}")]
    MembershipRestore(#[from] raft::Error),

    #[error("could not access Raft bootstrap membership: {0}")]
    BootstrapIo(#[from] std::io::Error),
}

/// Longest a commit-only hard-state change waits before it is persisted.
/// Term and vote are never deferred.
const COMMIT_HINT_INTERVAL: Duration = Duration::from_secs(1);

/// The raft-rs [`Storage`] implementation backed by the Lightfin WAL.
///
/// Cheaply cloneable; every clone shares the same underlying log. One clone
/// is moved into `RawNode`, the consensus driver keeps another for the
/// write side ([`Self::append`], [`Self::set_hard_state`]).
#[derive(Clone)]
pub struct WalStorage {
    wal: Arc<Wal>,
    dir: PathBuf,
    /// Entries [`Self::append`] may queue on the WAL writer before waiting
    /// for them to drain.
    queue_capacity: usize,
    core: Arc<RwLock<Core>>,
}

struct Core {
    /// In-memory image of every entry after the snapshot, index-contiguous.
    /// This is the read side raft consults; the WAL underneath is the
    /// durability. Bounded by WAL compaction: a checkpoint snapshot moves
    /// `snapshot_index` forward and drops the covered prefix.
    log: MemLog,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot_payload: Vec<u8>,
    /// The latest hard state raft handed over.
    hard_state: wal::HardState,
    /// What `hard-state.bin` holds: equal to `hard_state` in term and vote,
    /// possibly behind it in commit.
    durable_hard_state: wal::HardState,
    durable_at: Instant,
    snapshot_membership: ConfState,
    membership: ConfState,
    membership_index: u64,
}

impl Core {
    fn first_index(&self) -> u64 {
        self.snapshot_index + 1
    }

    fn last_index(&self) -> u64 {
        self.log.last_index()
    }
}

impl WalStorage {
    /// Opens (or creates) the log in `config.dir`, recovering the durable
    /// snapshot boundary, log suffix, and hard state.
    pub fn open(config: WalConfig, voters: Vec<u64>) -> Result<Self, ConsensusError> {
        let dir = config.dir.clone();
        let queue_capacity = config.queue_capacity.max(1);
        // `Wal::open` repairs torn tails first, so the replay below only
        // sees complete entries.
        let wal = Wal::open(config)?;
        let (snapshot_index, snapshot_term, snapshot_payload, snapshot_membership) =
            match wal::load_latest_snapshot(&dir)? {
                Some(snapshot) => (
                    snapshot.index,
                    snapshot.term,
                    snapshot.payload,
                    ConfState::decode(snapshot.membership.as_slice())?,
                ),
                None => (0, 0, Vec::new(), bootstrap_membership(&dir, voters)?),
            };
        let durable_hard_state = wal::read_hard_state(&dir)?;
        // Snapshot publication can precede publication of the hard state
        // from the same Ready when a replica crashes during installation.
        let mut hard_state = durable_hard_state;
        hard_state.commit = hard_state.commit.max(snapshot_index);
        if hard_state.term < snapshot_term {
            hard_state.term = snapshot_term;
            hard_state.vote = 0;
        }
        let mut log = MemLog::new(snapshot_index + 1);
        let mut membership = snapshot_membership.clone();
        let mut membership_index = snapshot_index;
        let mut recovery_node = None;
        for entry in wal::replay_after(&dir, (snapshot_index > 0).then_some(snapshot_index))? {
            if entry.index != log.last_index() + 1 {
                return Err(ConsensusError::IndexMismatch {
                    expected: log.last_index() + 1,
                    assigned: entry.index,
                });
            }
            if entry.kind == EntryKind::ConfChange && entry.index <= hard_state.commit {
                // Use the same transition rules as the live driver, including
                // joint configurations. No dummy node is needed on ordinary
                // restarts without membership changes after the checkpoint.
                if recovery_node.is_none() {
                    let storage =
                        raft::storage::MemStorage::new_with_conf_state(membership.clone());
                    let logger = slog::Logger::root(slog::Discard, slog::o!());
                    recovery_node =
                        Some(raft::RawNode::new(&raft::Config::new(1), storage, &logger)?);
                }
                let change = ConfChangeV2::decode(entry.payload.as_slice())?;
                membership = recovery_node.as_mut().unwrap().apply_conf_change(&change)?;
                membership_index = entry.index;
            }
            log.push(entry.term, entry.kind, &entry.payload);
        }
        Ok(Self {
            wal: Arc::new(wal),
            dir,
            queue_capacity,
            core: Arc::new(RwLock::new(Core {
                log,
                snapshot_index,
                snapshot_term,
                snapshot_payload,
                hard_state,
                durable_hard_state,
                durable_at: Instant::now(),
                snapshot_membership,
                membership,
                membership_index,
            })),
        })
    }

    fn read(&self) -> RwLockReadGuard<'_, Core> {
        self.core.read().expect("wal storage lock poisoned")
    }

    fn write(&self) -> RwLockWriteGuard<'_, Core> {
        self.core.write().expect("wal storage lock poisoned")
    }

    /// The WAL underneath, for driver-side concerns (durable watermark,
    /// checkpointing) that are not raft's business.
    pub fn wal(&self) -> &Wal {
        &self.wal
    }

    /// A cloneable handle to the WAL for embedding alongside the engine's
    /// replicated journal (metrics and the local durable watermark).
    pub fn shared_wal(&self) -> Arc<Wal> {
        self.wal.clone()
    }

    /// The durable consensus state recovered at open (term, vote, and the
    /// commit hint that bounds startup replay).
    pub fn recovered_hard_state(&self) -> wal::HardState {
        self.read().hard_state
    }

    /// The log's last index, without going through the raft [`Storage`]
    /// trait - for embedders sizing the engine's replay bound and next
    /// sequence.
    pub fn last_log_index(&self) -> u64 {
        self.read().last_index()
    }

    pub(crate) fn record_membership(&self, index: u64, membership: ConfState) {
        let mut core = self.write();
        core.membership = membership;
        core.membership_index = index;
    }

    /// Establishes a committed snapshot boundary at `index`: fsyncs and
    /// rotates the WAL, durably writes the state snapshot, and drops the
    /// covered in-memory prefix. Covered segments are reclaimed in the
    /// background. The caller (the driver) guarantees `index` is committed
    /// and the state bytes describe exactly the state at `index`.
    pub(crate) async fn install_checkpoint(
        &self,
        index: u64,
        term: u64,
        state_bytes: &[u8],
    ) -> Result<(), ConsensusError> {
        let membership = {
            let core = self.read();
            if index < core.membership_index {
                // The engine serialized before the latest membership entry
                // reached it. The next checkpoint can cover the change.
                return Ok(());
            }
            core.membership.clone()
        };
        // Barrier first: everything queued locally becomes durable and the
        // active segment rotates, so compaction never touches a live file.
        let started = Instant::now();
        self.wal.checkpoint().await?;
        let barrier = started.elapsed();
        wal::write_consensus_snapshot(
            &self.dir,
            index,
            term,
            &membership.encode_to_vec(),
            state_bytes,
        )?;
        let snapshot_elapsed = started.elapsed() - barrier;
        let freed = {
            let mut core = self.write();
            let freed = core.log.compact_through(index);
            core.snapshot_index = index;
            core.snapshot_term = term;
            core.snapshot_membership = membership;
            core.snapshot_payload = state_bytes.to_vec();
            freed
        };
        tracing::info!(
            index,
            barrier_micros = barrier.as_micros() as u64,
            snapshot_micros = snapshot_elapsed.as_micros() as u64,
            "committed checkpoint published"
        );
        // Unlinking covered segments costs milliseconds per checkpoint; keep
        // it (and the freed blocks) off the consensus thread. The snapshot is
        // durable, so a segment that outlives a crash is only skipped by
        // replay.
        let wal = Arc::clone(&self.wal);
        tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            drop(freed);
            if let Err(error) = wal.compact_through(index) {
                tracing::warn!(%error, index, "reclaiming checkpointed WAL segments failed");
            }
            tracing::debug!(
                index,
                micros = started.elapsed().as_micros() as u64,
                "checkpoint reclaimed"
            );
        });
        Ok(())
    }

    /// Installs a raft snapshot that fast-forwards a lagging replica: resets
    /// the WAL to the snapshot boundary, discarding every superseded segment,
    /// and replaces the in-memory log image with the snapshot metadata. The
    /// suffix raft streams afterwards appends through [`Self::append`] as
    /// usual (its first entry is `index + 1`).
    ///
    /// The caller (the driver) then rebuilds engine state from the snapshot
    /// payload, which is exactly the committed state at `index`.
    pub(crate) async fn install_snapshot(&self, snapshot: &Snapshot) -> Result<(), ConsensusError> {
        let metadata = snapshot.get_metadata();
        let index = metadata.index;
        let term = metadata.term;
        let membership = metadata.get_conf_state();
        self.wal
            .install_snapshot(index, term, &membership.encode_to_vec(), &snapshot.data)
            .await?;
        let mut core = self.write();
        core.log = MemLog::new(index + 1);
        core.snapshot_index = index;
        core.snapshot_term = term;
        core.snapshot_payload = snapshot.data.to_vec();
        core.snapshot_membership = membership.clone();
        core.membership = membership.clone();
        core.membership_index = index;
        Ok(())
    }

    /// Durably appends `ready.entries()`, truncating a conflicting suffix
    /// first - raft only ever hands a batch whose first index lies within
    /// `[first_index, last_index + 1]`. Returns once every entry is fsynced:
    /// raft-rs requires entries persisted before the ready is advanced.
    ///
    /// This blocks on the group-commit fsync, which is correct but serial;
    /// the replication phase moves acknowledgement onto the async-ready path
    /// so leader appends pipeline (see `docs/replication.md`).
    ///
    /// Payloads move into the WAL rather than being copied, and come back
    /// once durable to be copied into the in-memory image.
    pub async fn append(&self, mut new: Vec<Entry>) -> Result<(), ConsensusError> {
        if new.is_empty() {
            return Ok(());
        }
        let first_new = new[0].index;
        let (first_index, next_index) = {
            let core = self.read();
            (core.first_index(), core.last_index() + 1)
        };
        if first_new < first_index || first_new > next_index {
            return Err(ConsensusError::NonContiguous {
                first_new,
                first_index,
                next_index,
            });
        }
        if first_new < next_index {
            self.wal.truncate_from(first_new).await?;
        }

        let mut pending = Vec::with_capacity(new.len().min(self.queue_capacity));
        let mut durable = Vec::with_capacity(new.len());
        for (position, entry) in new.iter_mut().enumerate() {
            // A ready (a follower catching up, or a batch after a stall) can
            // carry more entries than the writer queue holds. The queue is
            // FIFO and this is its only producer, so once every queued entry
            // is durable the queue is empty again.
            if position > 0 && position % self.queue_capacity == 0 {
                await_durable(&mut pending, &mut durable).await?;
            }
            let kind = match entry.entry_type() {
                EntryType::EntryNormal => EntryKind::Normal,
                EntryType::EntryConfChangeV2 => EntryKind::ConfChange,
                EntryType::EntryConfChange => return Err(ConsensusError::UnsupportedEntryKind),
            };
            let (assigned, landed) =
                self.wal
                    .append_recyclable(entry.term, kind, std::mem::take(&mut entry.data))?;
            if assigned != entry.index {
                return Err(ConsensusError::IndexMismatch {
                    expected: entry.index,
                    assigned,
                });
            }
            pending.push((entry.term, kind, landed));
        }
        await_durable(&mut pending, &mut durable).await?;

        let mut core = self.write();
        if first_new <= core.last_index() {
            core.log.truncate(first_new);
        }
        for (term, kind, payload) in &durable {
            core.log.push(*term, *kind, payload);
        }
        Ok(())
    }

    /// Records the hard state raft handed back in a ready. A new term or vote
    /// is durable before this returns, and it must complete before the ready
    /// is advanced: a term or vote acted on before it is durable can elect two
    /// leaders in one term after a crash.
    ///
    /// The commit index is not safety state - a restarted replica relearns it
    /// from the leader - only the bound on startup replay. A commit-only
    /// change is persisted at most once per [`COMMIT_HINT_INTERVAL`] rather
    /// than costing two fsyncs and a rename on every advance.
    pub fn set_hard_state(&self, state: &raft::prelude::HardState) -> Result<(), ConsensusError> {
        let next = wal::HardState {
            term: state.term,
            vote: state.vote,
            commit: state.commit,
        };
        let persist = {
            let mut core = self.write();
            core.hard_state = next;
            let durable = core.durable_hard_state;
            next.term != durable.term
                || next.vote != durable.vote
                || (next.commit != durable.commit
                    && core.durable_at.elapsed() >= COMMIT_HINT_INTERVAL)
        };
        if persist {
            wal::write_hard_state(&self.dir, next)?;
            let mut core = self.write();
            core.durable_hard_state = next;
            core.durable_at = Instant::now();
        }
        self.wal.set_term(state.term);
        Ok(())
    }

    /// Persists a commit hint [`Self::set_hard_state`] deferred, so a clean
    /// restart replays everything committed.
    pub fn flush_hard_state(&self) -> Result<(), ConsensusError> {
        let (latest, durable) = {
            let core = self.read();
            (core.hard_state, core.durable_hard_state)
        };
        if latest != durable {
            wal::write_hard_state(&self.dir, latest)?;
            let mut core = self.write();
            core.durable_hard_state = latest;
            core.durable_at = Instant::now();
        }
        Ok(())
    }
}

fn bootstrap_membership(dir: &Path, voters: Vec<u64>) -> Result<ConfState, ConsensusError> {
    let path = dir.join("raft-bootstrap.bin");
    match fs::read(&path) {
        Ok(bytes) => return Ok(ConfState::decode(bytes.as_slice())?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let membership = ConfState::from((voters, Vec::new()));
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&membership.encode_to_vec())?;
    file.sync_data()?;
    fs::rename(tmp, path)?;
    File::open(dir)?.sync_all()?;
    Ok(membership)
}

/// Awaits queued appends in order, collecting each entry's term and payload.
async fn await_durable(
    pending: &mut Vec<(u64, EntryKind, wal::RecyclableDurabilityFuture)>,
    durable: &mut Vec<(u64, EntryKind, Vec<u8>)>,
) -> Result<(), ConsensusError> {
    for (term, kind, landed) in pending.drain(..) {
        let payload = landed.await.map_err(|_| wal::WalError::Closed)?;
        durable.push((term, kind, payload));
    }
    Ok(())
}

impl Storage for WalStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let core = self.read();
        let hard_state = raft::prelude::HardState {
            term: core.hard_state.term,
            vote: core.hard_state.vote,
            commit: core.hard_state.commit,
        };
        let conf_state = core.membership.clone();
        Ok(RaftState {
            hard_state,
            conf_state,
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let core = self.read();
        if low <= core.snapshot_index {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if high > core.last_index() + 1 {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let mut out: Vec<Entry> = (low..high)
            .map(|index| {
                let mut entry = Entry::default();
                if core.log.kind(index) == EntryKind::ConfChange {
                    entry.set_entry_type(EntryType::EntryConfChangeV2);
                }
                entry.index = index;
                entry.term = core.log.term(index);
                entry.data = core.log.payload(index).to_vec();
                entry
            })
            .collect();
        raft::util::limit_size(&mut out, max_size.into());
        Ok(out)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        let core = self.read();
        if idx == core.snapshot_index {
            return Ok(core.snapshot_term);
        }
        if idx < core.snapshot_index {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if idx > core.last_index() {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        Ok(core.log.term(idx))
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.read().first_index())
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.read().last_index())
    }

    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        let core = self.read();
        let membership = &core.snapshot_membership;
        if core.snapshot_index < request_index
            || !membership.voters.contains(&to)
                && !membership.voters_outgoing.contains(&to)
                && !membership.learners.contains(&to)
        {
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        let mut snapshot = Snapshot {
            data: core.snapshot_payload.clone(),
            ..Default::default()
        };
        let metadata = snapshot.mut_metadata();
        metadata.index = core.snapshot_index;
        metadata.term = core.snapshot_term;
        metadata.set_conf_state(membership.clone());
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use raft::prelude::{Config, RawNode};
    use tempfile::tempdir;

    use super::*;

    fn wal_config(dir: &std::path::Path) -> WalConfig {
        WalConfig {
            dir: dir.to_path_buf(),
            segment_max_bytes: 4096,
            flush_interval: Duration::from_millis(1),
            max_batch: 64,
            queue_capacity: wal::DEFAULT_QUEUE_CAPACITY,
            sync: wal::SyncLevel::Data,
        }
    }

    fn normal_entry(index: u64, term: u64, payload: &[u8]) -> Entry {
        let mut entry = Entry::default();
        entry.set_entry_type(EntryType::EntryNormal);
        entry.index = index;
        entry.term = term;
        entry.data = payload.to_vec();
        entry
    }

    /// The phase-2 decision gate: a real RawNode drives WalStorage from a
    /// synchronous loop, commits a proposal through the durable WAL, and a
    /// reopened storage recovers exactly the state raft needs.
    #[tokio::test]
    async fn single_voter_commits_through_the_wal_and_recovers() {
        let dir = tempdir().unwrap();
        let storage = WalStorage::open(wal_config(dir.path()), vec![1]).unwrap();
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let config = Config {
            id: 1,
            election_tick: 10,
            heartbeat_tick: 3,
            ..Default::default()
        };
        let mut node = RawNode::new(&config, storage.clone(), &logger).unwrap();
        node.campaign().unwrap();

        let mut committed: Vec<Vec<u8>> = Vec::new();
        let mut proposed = false;
        for _ in 0..50 {
            node.tick();
            if node.raft.state == raft::StateRole::Leader && !proposed {
                node.propose(vec![], b"record-1".to_vec()).unwrap();
                proposed = true;
            }
            if !node.has_ready() {
                continue;
            }
            let mut ready = node.ready();
            // Persistence obligations, in raft's required order: entries
            // and hard state become durable before the ready is advanced.
            storage.append(ready.take_entries()).await.unwrap();
            if let Some(hard_state) = ready.hs() {
                storage.set_hard_state(hard_state).unwrap();
            }
            for entry in ready.take_committed_entries() {
                if !entry.data.is_empty() {
                    committed.push(entry.data.to_vec());
                }
            }
            let mut light = node.advance(ready);
            if let Some(commit) = light.commit_index() {
                let hard_state = raft::prelude::HardState {
                    term: node.raft.term,
                    vote: node.raft.vote,
                    commit,
                };
                storage.set_hard_state(&hard_state).unwrap();
            }
            for entry in light.take_committed_entries() {
                if !entry.data.is_empty() {
                    committed.push(entry.data.to_vec());
                }
            }
            node.advance_apply();
            if !committed.is_empty() {
                break;
            }
        }
        assert_eq!(committed, vec![b"record-1".to_vec()]);
        let term = node.raft.term;
        let last = node.raft.raft_log.last_index();
        drop(node);
        drop(storage);

        // A reopened storage answers for everything raft persisted: the
        // term/vote hard state, the log bounds, and the entries. The commit
        // is a lazily persisted replay hint, never ahead of the log.
        let reopened = WalStorage::open(wal_config(dir.path()), vec![1]).unwrap();
        let state = reopened.initial_state().unwrap();
        assert_eq!(state.hard_state.term, term);
        assert!(state.hard_state.commit <= last);
        assert_eq!(reopened.last_index().unwrap(), last);
        assert_eq!(reopened.term(last).unwrap(), term);
        let entries = reopened
            .entries(1, last + 1, None, GetEntriesContext::empty(false))
            .unwrap();
        assert_eq!(
            entries.last().unwrap().data.as_slice(),
            b"record-1",
            "the leader no-op barrier precedes the proposal"
        );
    }

    #[tokio::test]
    async fn an_append_larger_than_the_writer_queue_waits_instead_of_failing() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            queue_capacity: 4,
            ..wal_config(dir.path())
        };
        let storage = WalStorage::open(config, vec![1, 2, 3]).unwrap();
        let entries: Vec<Entry> = (1..=19).map(|index| normal_entry(index, 1, b"x")).collect();
        storage.append(entries).await.unwrap();
        assert_eq!(storage.last_index().unwrap(), 19);
        assert_eq!(storage.wal.queue_rejections(), 0);
    }

    /// The conflict path: a new leader's entries replace an uncommitted
    /// suffix, durably, and recovery sees the replacement log.
    #[tokio::test]
    async fn conflicting_suffix_is_truncated_durably() {
        let dir = tempdir().unwrap();
        let storage = WalStorage::open(wal_config(dir.path()), vec![1, 2, 3]).unwrap();
        storage
            .append(vec![
                normal_entry(1, 1, b"one"),
                normal_entry(2, 1, b"two"),
                normal_entry(3, 1, b"three"),
            ])
            .await
            .unwrap();
        assert_eq!(storage.last_index().unwrap(), 3);

        // A new leader in term 2 overwrites indexes 2..: entry 2 is
        // replaced and entry 3 must not survive.
        storage
            .append(vec![normal_entry(2, 2, b"two-prime")])
            .await
            .unwrap();
        assert_eq!(storage.last_index().unwrap(), 2);
        assert_eq!(storage.term(2).unwrap(), 2);

        let reopened = WalStorage::open(wal_config(dir.path()), vec![1, 2, 3]).unwrap();
        assert_eq!(reopened.last_index().unwrap(), 2);
        assert_eq!(reopened.term(1).unwrap(), 1);
        assert_eq!(reopened.term(2).unwrap(), 2);
        let entries = reopened
            .entries(1, 3, None, GetEntriesContext::empty(false))
            .unwrap();
        assert_eq!(entries[1].data.as_slice(), b"two-prime");

        // Reads outside the retained range fail the way raft expects.
        assert!(matches!(
            reopened.entries(1, 4, None, GetEntriesContext::empty(false)),
            Err(raft::Error::Store(StorageError::Unavailable))
        ));
        assert!(matches!(
            reopened.term(0),
            Ok(0), // index 0 is the empty snapshot boundary
        ));
    }
}
