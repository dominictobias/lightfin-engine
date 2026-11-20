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
//! Membership is static (see the plan): only `EntryNormal` entries are
//! accepted until learner-based membership change lands.
//!
//! [`ReplicaDriver`] wraps the whole node: it owns the `RawNode`, drains
//! engine proposals, exchanges raft messages over the TCP peer plane, and
//! maintains the quorum commit watermark the engine's visibility gates read.

mod driver;
mod peer;
mod service;

use std::path::PathBuf;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use raft::prelude::{ConfState, Entry, EntryType, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use thiserror::Error;
use wal::{EntryKind, Wal, WalConfig, WalEntry};

pub use driver::{
    CommittedEntry, DriverConfig, DriverCounters, DriverError, Peer, ReplicaDriver,
};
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

    #[error("membership-change entries are not supported while membership is static")]
    UnsupportedEntryKind,
}

/// The raft-rs [`Storage`] implementation backed by the Lightfin WAL.
///
/// Cheaply cloneable; every clone shares the same underlying log. One clone
/// is moved into `RawNode`, the consensus driver keeps another for the
/// write side ([`Self::append`], [`Self::set_hard_state`]).
#[derive(Clone)]
pub struct WalStorage {
    wal: Arc<Wal>,
    dir: PathBuf,
    core: Arc<RwLock<Core>>,
}

struct Core {
    /// In-memory image of every entry after the snapshot, index-contiguous.
    /// This is the read side raft consults; the WAL underneath is the
    /// durability. Bounded by WAL compaction: a checkpoint snapshot moves
    /// `snapshot_index` forward and drops the covered prefix.
    entries: Vec<WalEntry>,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot_payload: Vec<u8>,
    hard_state: wal::HardState,
    voters: Vec<u64>,
}

impl Core {
    fn first_index(&self) -> u64 {
        self.snapshot_index + 1
    }

    fn last_index(&self) -> u64 {
        self.snapshot_index + self.entries.len() as u64
    }
}

impl WalStorage {
    /// Opens (or creates) the log in `config.dir`, recovering the durable
    /// snapshot boundary, log suffix, and hard state.
    pub fn open(config: WalConfig, voters: Vec<u64>) -> Result<Self, ConsensusError> {
        let dir = config.dir.clone();
        // `Wal::open` repairs torn tails first, so the replay below only
        // sees complete entries.
        let wal = Wal::open(config)?;
        let (snapshot_index, snapshot_term, snapshot_payload) =
            match wal::load_latest_snapshot(&dir)? {
                Some(snapshot) => (snapshot.index, snapshot.term, snapshot.payload),
                None => (0, 0, Vec::new()),
            };
        let entries = wal::replay_after(&dir, (snapshot_index > 0).then_some(snapshot_index))?;
        let hard_state = wal::read_hard_state(&dir)?;
        Ok(Self {
            wal: Arc::new(wal),
            dir,
            core: Arc::new(RwLock::new(Core {
                entries,
                snapshot_index,
                snapshot_term,
                snapshot_payload,
                hard_state,
                voters,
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

    /// Establishes a committed snapshot boundary at `index`: fsyncs and
    /// rotates the WAL, durably writes the state snapshot, reclaims covered
    /// segments, and drops the covered in-memory suffix. The caller (the
    /// driver) guarantees `index` is committed and the state bytes describe
    /// exactly the state at `index`.
    pub(crate) async fn install_checkpoint(
        &self,
        index: u64,
        term: u64,
        state_bytes: &[u8],
    ) -> Result<(), ConsensusError> {
        // Barrier first: everything queued locally becomes durable and the
        // active segment rotates, so compaction never touches a live file.
        self.wal.checkpoint().await?;
        wal::write_snapshot(&self.dir, index, term, state_bytes)?;
        self.wal.compact_through(index)?;
        let mut core = self.write();
        let covered = (index - core.snapshot_index) as usize;
        core.entries.drain(..covered);
        core.snapshot_index = index;
        core.snapshot_term = term;
        core.snapshot_payload = state_bytes.to_vec();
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
        self.wal
            .install_snapshot(index, term, &snapshot.data)
            .await?;
        let mut core = self.write();
        core.entries.clear();
        core.snapshot_index = index;
        core.snapshot_term = term;
        core.snapshot_payload = snapshot.data.to_vec();
        // Membership rides the snapshot; it is static today but tracking it
        // keeps a learner-promotion future honest (see `docs/replication.md`).
        let voters = &metadata.get_conf_state().voters;
        if !voters.is_empty() {
            core.voters = voters.clone();
        }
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
    pub async fn append(&self, new: &[Entry]) -> Result<(), ConsensusError> {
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

        let mut last_durable = None;
        for entry in new {
            if entry.entry_type() != EntryType::EntryNormal {
                return Err(ConsensusError::UnsupportedEntryKind);
            }
            // A term is durably recorded in hard state before any entry
            // carries it (raft persists hard state and entries in the same
            // ready), so stamping here never runs ahead of `hard-state.bin`
            // by more than the crash-atomic ready boundary.
            self.wal.set_term(entry.term);
            let (assigned, durable) = self.wal.append(entry.data.to_vec())?;
            if assigned != entry.index {
                return Err(ConsensusError::IndexMismatch {
                    expected: entry.index,
                    assigned,
                });
            }
            last_durable = Some(durable);
        }
        if let Some(durable) = last_durable {
            // Durability is ordered: the last entry fsynced means the whole
            // batch is.
            durable.await.map_err(|_| wal::WalError::Closed)?;
        }

        let mut core = self.write();
        if first_new <= core.last_index() {
            let keep = (first_new - core.snapshot_index - 1) as usize;
            core.entries.truncate(keep);
        }
        core.entries.extend(new.iter().map(|entry| WalEntry {
            index: entry.index,
            term: entry.term,
            kind: EntryKind::Normal,
            payload: entry.data.to_vec(),
        }));
        Ok(())
    }

    /// Durably records the hard state raft handed back in a ready. Must
    /// complete before the ready is advanced: a term or vote acted on
    /// before it is durable can elect two leaders in one term after a
    /// crash.
    pub fn set_hard_state(&self, state: &raft::prelude::HardState) -> Result<(), ConsensusError> {
        let durable = wal::HardState {
            term: state.term,
            vote: state.vote,
            commit: state.commit,
        };
        wal::write_hard_state(&self.dir, durable)?;
        self.wal.set_term(state.term);
        self.write().hard_state = durable;
        Ok(())
    }
}

fn to_raft_entry(entry: &WalEntry) -> Entry {
    let mut out = Entry::default();
    out.set_entry_type(match entry.kind {
        EntryKind::Normal => EntryType::EntryNormal,
        EntryKind::ConfChange => EntryType::EntryConfChange,
    });
    out.index = entry.index;
    out.term = entry.term;
    out.data = entry.payload.clone();
    out
}

impl Storage for WalStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let core = self.read();
        let hard_state = raft::prelude::HardState {
            term: core.hard_state.term,
            vote: core.hard_state.vote,
            commit: core.hard_state.commit,
        };
        let conf_state = ConfState::from((core.voters.clone(), Vec::new()));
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
        let offset = core.first_index();
        let mut out: Vec<Entry> = core.entries[(low - offset) as usize..(high - offset) as usize]
            .iter()
            .map(to_raft_entry)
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
        Ok(core.entries[(idx - core.first_index()) as usize].term)
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.read().first_index())
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.read().last_index())
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        let core = self.read();
        if core.snapshot_index < request_index {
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
        metadata.mut_conf_state().voters = core.voters.clone();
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
            storage.append(ready.entries()).await.unwrap();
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
        // term/vote/commit hard state, the log bounds, and the entries.
        let reopened = WalStorage::open(wal_config(dir.path()), vec![1]).unwrap();
        let state = reopened.initial_state().unwrap();
        assert_eq!(state.hard_state.term, term);
        assert!(state.hard_state.commit >= 2, "no-op barrier + proposal");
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

    /// The conflict path: a new leader's entries replace an uncommitted
    /// suffix, durably, and recovery sees the replacement log.
    #[tokio::test]
    async fn conflicting_suffix_is_truncated_durably() {
        let dir = tempdir().unwrap();
        let storage = WalStorage::open(wal_config(dir.path()), vec![1, 2, 3]).unwrap();
        storage
            .append(&[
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
            .append(&[normal_entry(2, 2, b"two-prime")])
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
