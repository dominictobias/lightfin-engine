//! The group-commit writer: [`Wal::append`] never fsyncs inline. A single
//! background thread drains whatever has queued up since its last pass,
//! writes the whole batch, and issues one `fsync` for it - so N appends in
//! a flush window cost one `fsync`, not N. Callers await the returned
//! [`DurabilityFuture`] to know when their entry is actually durable;
//! that's the point at which it's safe to ack anything gated on it (e.g.
//! an order command "finishing").
//!
//! What that boundary forces is configurable per [`SyncLevel`]: from
//! `fsync` semantics (the default) down to Aeron-style "page cache only",
//! which trades power-loss durability of the acknowledged tail for
//! throughput no longer bounded by `max_batch / fsync_latency`. Every
//! guarantee below that mentions durability is relative to the configured
//! level; the structural guarantees (ordering, batching, barriers) do not
//! change with it.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use crate::error::WalError;
use crate::recovery::{latest_snapshot_seq, read_hard_state, write_consensus_snapshot};
use crate::segment::{
    ENTRY_HEADER_BYTES, EntryKind, MAX_ENTRY_BYTES, SEGMENT_MAGIC, discard_all_segments, entry_crc,
    prune_segments_through, repair_tail_and_max_seq, segment_path, truncate_entries_from,
};

/// Resolves once the entry it was returned alongside has crossed the
/// group-commit boundary (fsynced to disk at the default [`SyncLevel`]).
/// Resolves to `Err` only if the writer shut down before flushing (e.g. it
/// hit an unrecoverable IO error).
pub type DurabilityFuture = oneshot::Receiver<()>;
/// Resolves with the original payload once it has crossed the group-commit
/// boundary. Hot-path owners can clear and reuse the allocation without
/// racing the WAL writer.
pub type RecyclableDurabilityFuture = oneshot::Receiver<Vec<u8>>;

/// What the group-commit flusher forces to storage at each batch boundary
/// before acknowledging durability - Aeron Archive's `sync.level`, plus a
/// macOS-specific middle ground.
///
/// Everything else is unaffected by the level: segment rotation, checkpoint,
/// truncation, snapshot install, hard state, and clean shutdown always force
/// fully. Those are rare (per segment or per checkpoint, not per batch), and
/// keeping them forced bounds the window a weaker level can lose and keeps
/// compaction from ever deleting the only durable copy of an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncLevel {
    /// Aeron `sync.level=0`: write the batch into the OS page cache and
    /// acknowledge; the kernel flushes to storage on its own schedule.
    /// Survives any process crash (the page cache is kernel-owned) but an
    /// OS crash or power loss can lose the acknowledged tail back to the
    /// last forced boundary.
    PageCache,
    /// macOS only: `F_BARRIERFSYNC` - order everything written so far ahead
    /// of later writes at the device without forcing the device cache
    /// (~410us vs ~5.5ms for `F_FULLFSYNC` on Apple SSDs). Power loss can
    /// lose the device cache's tail, but never reorders it: recovery sees a
    /// clean prefix. On other platforms this is [`SyncLevel::Data`].
    Barrier,
    /// Aeron `sync.level=1`: force dirty data pages to storage
    /// (`fdatasync`; `F_FULLFSYNC` on macOS). Acknowledged means
    /// power-loss durable.
    #[default]
    Data,
    /// Aeron `sync.level=2`: force data and file metadata (`fsync`).
    All,
}

#[derive(Debug, Clone)]
pub struct WalConfig {
    pub dir: PathBuf,
    /// Rotate to a new segment file once the current one would exceed
    /// this size.
    pub segment_max_bytes: u64,
    /// Maximum time the flusher waits for the *first* entry of a batch
    /// before giving up and going back to sleep. Once a batch has
    /// started, it is flushed as soon as `max_batch` is reached or the
    /// queue drains, whichever comes first - this value does not add
    /// latency to entries that are already queued.
    pub flush_interval: Duration,
    /// Upper bound on how many entries a single fsync covers.
    pub max_batch: usize,
    /// Cap on entries handed to `append`/`append_recyclable` but not yet
    /// picked up by the flusher thread. Bounds memory if `fsync` (or the
    /// disk underneath it) stalls; once full, a new append is rejected
    /// immediately with `WalError::QueueFull` instead of the backlog
    /// growing without limit. This never blocks a caller - the queue
    /// either has room or the append fails fast.
    pub queue_capacity: usize,
    /// What each group-commit boundary forces to storage. See
    /// [`SyncLevel`]; the default, [`SyncLevel::Data`], is the classical
    /// "acknowledged means power-loss durable" WAL.
    pub sync: SyncLevel,
}

/// Default for [`WalConfig::queue_capacity`].
pub const DEFAULT_QUEUE_CAPACITY: usize = 8192;

/// Deterministic disk-fault controller used by the replication torture suite.
///
/// The controller acts at the durability boundary, after a batch has reached
/// the process page cache but before its `fsync`. A stall therefore behaves
/// like a blocked device, while `fail_no_space` terminates the writer with the
/// same `ENOSPC` an exhausted filesystem would return. Production callers
/// never need to obtain this handle; its normal-state cost is one predictable
/// branch per flush batch, not per append.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct WalFaultInjector {
    inner: Arc<(Mutex<WalFault>, Condvar)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalFault {
    Healthy,
    Stalled,
    NoSpace,
}

impl Default for WalFaultInjector {
    fn default() -> Self {
        Self {
            inner: Arc::new((Mutex::new(WalFault::Healthy), Condvar::new())),
        }
    }
}

impl WalFaultInjector {
    /// Blocks subsequent flushes until [`Self::resume`] is called.
    pub fn stall(&self) {
        *self.inner.0.lock().expect("wal fault mutex poisoned") = WalFault::Stalled;
    }

    /// Releases a stalled flush.
    pub fn resume(&self) {
        let mut fault = self.inner.0.lock().expect("wal fault mutex poisoned");
        if *fault == WalFault::Stalled {
            *fault = WalFault::Healthy;
            self.inner.1.notify_all();
        }
    }

    /// Makes the next durability boundary fail permanently with `ENOSPC`.
    pub fn fail_no_space(&self) {
        *self.inner.0.lock().expect("wal fault mutex poisoned") = WalFault::NoSpace;
        self.inner.1.notify_all();
    }

    fn before_fsync(&self) -> Result<(), WalError> {
        let (state, changed) = &*self.inner;
        let mut fault = state.lock().expect("wal fault mutex poisoned");
        while *fault == WalFault::Stalled {
            fault = changed.wait(fault).expect("wal fault mutex poisoned");
        }
        if *fault == WalFault::NoSpace {
            return Err(std::io::Error::from_raw_os_error(libc::ENOSPC).into());
        }
        Ok(())
    }
}

/// Read-only handle to the writer's durable watermark.
///
/// This exists for callers that need to wait on the durability of an entry
/// whose [`DurabilityFuture`] they no longer hold - a deduplicated command
/// retry replaying a recorded outcome must still not be acknowledged before
/// the original record's fsync completes.
#[derive(Debug, Clone)]
pub struct DurableWatermark {
    durable_sequence: Arc<AtomicU64>,
    write_failures: Arc<AtomicU64>,
}

impl DurableWatermark {
    pub fn sequence(&self) -> u64 {
        self.durable_sequence.load(Ordering::Acquire)
    }

    /// True once every entry up to and including `sequence` has been fsynced.
    pub fn reached(&self, sequence: u64) -> bool {
        self.sequence() >= sequence
    }

    /// True once the background writer has failed: entries that were not yet
    /// durable will never become durable.
    pub fn failed(&self) -> bool {
        self.write_failures.load(Ordering::Relaxed) != 0
    }
}

/// Upper bounds for the fixed WAL fsync-latency histogram, in
/// microseconds. The writer records one non-cumulative bucket per flush;
/// monitoring surfaces turn these into cumulative Prometheus buckets.
pub const FSYNC_LATENCY_BUCKETS_MICROS: [u64; 12] = [
    50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 25_000, 50_000, 100_000, 500_000,
];

/// Lock-free snapshot of the WAL writer's fixed fsync-latency histogram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsyncLatencySnapshot {
    /// Non-cumulative counts for [`FSYNC_LATENCY_BUCKETS_MICROS`], plus
    /// an implicit `+Inf` bucket at the final index.
    pub bucket_counts: [u64; FSYNC_LATENCY_BUCKETS_MICROS.len() + 1],
    pub count: u64,
    pub sum_nanos: u64,
}

struct FsyncLatencyHistogram {
    bucket_counts: [AtomicU64; FSYNC_LATENCY_BUCKETS_MICROS.len() + 1],
    sum_nanos: AtomicU64,
}

impl Default for FsyncLatencyHistogram {
    fn default() -> Self {
        Self {
            bucket_counts: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
        }
    }
}

impl FsyncLatencyHistogram {
    fn observe(&self, elapsed: Duration) {
        let elapsed_nanos = elapsed.as_nanos();
        let bucket = FSYNC_LATENCY_BUCKETS_MICROS
            .iter()
            .position(|upper| elapsed_nanos <= u128::from(*upper) * 1_000)
            .unwrap_or(FSYNC_LATENCY_BUCKETS_MICROS.len());
        self.bucket_counts[bucket].fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(
            elapsed_nanos.min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
    }

    fn snapshot(&self) -> FsyncLatencySnapshot {
        let bucket_counts =
            std::array::from_fn(|index| self.bucket_counts[index].load(Ordering::Relaxed));
        FsyncLatencySnapshot {
            count: bucket_counts.iter().sum(),
            bucket_counts,
            sum_nanos: self.sum_nanos.load(Ordering::Relaxed),
        }
    }
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("wal"),
            segment_max_bytes: 64 * 1024 * 1024,
            flush_interval: Duration::from_micros(200),
            max_batch: 4096,
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
            sync: SyncLevel::default(),
        }
    }
}

struct Envelope {
    seq: u64,
    term: u64,
    kind: EntryKind,
    payload: Payload,
    ack: AppendAck,
}

enum Payload {
    Shared(Arc<[u8]>),
    Recyclable(Vec<u8>),
}

impl Payload {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Shared(bytes) => bytes,
            Self::Recyclable(bytes) => bytes,
        }
    }
}

enum AppendAck {
    Durable(oneshot::Sender<()>),
    Recycle(oneshot::Sender<Vec<u8>>),
}

enum WriterMessage {
    Append(Envelope),
    /// A FIFO barrier. Once the writer handles this message, every append
    /// queued before it has been fsynced and the next append will land in a
    /// fresh segment.
    Checkpoint {
        next_start_seq: u64,
        ack: oneshot::Sender<()>,
    },
    /// A FIFO barrier that discards every durable entry with
    /// `index >= from_seq` - the consensus conflict path. Everything queued
    /// before it is fsynced first (and, above the cut, immediately
    /// discarded); the next append lands in a fresh segment starting at
    /// `from_seq`.
    Truncate {
        from_seq: u64,
        ack: oneshot::Sender<()>,
    },
    /// A FIFO barrier that discards the entire local log - the consensus
    /// snapshot-transfer path, where an installed snapshot supersedes every
    /// existing entry. Everything queued before it is fsynced first (and
    /// immediately discarded); the next append lands in a fresh segment
    /// starting at `next_start_seq`.
    InstallSnapshot {
        next_start_seq: u64,
        ack: oneshot::Sender<()>,
    },
}

/// A single-writer append-only log with batched (group-commit) durability.
pub struct Wal {
    tx: mpsc::SyncSender<WriterMessage>,
    queue_capacity: usize,
    next_seq: Mutex<u64>,
    /// Consensus term stamped on every subsequent append. `0` for the whole
    /// life of a single-instance log; the consensus layer raises it (after
    /// durably persisting the new hard state) when leadership changes.
    term: AtomicU64,
    /// Highest sequence confirmed durable by the background writer. Unlike
    /// `entries_written`, this preserves the recovered sequence base, so it
    /// can be compared directly with a replica's durable sequence.
    durable_sequence: Arc<AtomicU64>,
    dir: PathBuf,
    flush_count: Arc<AtomicU64>,
    entries_written: Arc<AtomicU64>,
    queue_rejections: Arc<AtomicU64>,
    write_failures: Arc<AtomicU64>,
    fsync_latency: Arc<FsyncLatencyHistogram>,
    fault_injector: WalFaultInjector,
    handle: Option<thread::JoinHandle<Result<(), WalError>>>,
}

impl Wal {
    /// Opens (creating if needed) the WAL directory, replaying existing
    /// segments only far enough to determine the next sequence number,
    /// and starts the background flusher thread.
    pub fn open(config: WalConfig) -> Result<Self, WalError> {
        std::fs::create_dir_all(&config.dir)?;
        // Sequence zero is reserved as the "no entries yet" snapshot
        // position. This removes the otherwise ambiguous case where an
        // empty-state snapshot tagged zero would cause recovery to skip
        // the first real entry, which also used to be numbered zero.
        let wal_max = repair_tail_and_max_seq(&config.dir)?;
        let wal_next = wal_max.map(|(index, _)| next_sequence(index)).transpose()?;
        let snapshot_next = latest_snapshot_seq(&config.dir)?
            .map(next_sequence)
            .transpose()?;
        let starting_seq = wal_next.into_iter().chain(snapshot_next).max().unwrap_or(1);
        // Every term this directory has ever seen is recorded in its hard
        // state before any entry carries it, so the recovered hard-state term
        // is an upper bound on (and the successor of) every entry term.
        let starting_term = read_hard_state(&config.dir)?.term;

        let queue_capacity = config.queue_capacity.max(1);
        let (tx, rx) = mpsc::sync_channel::<WriterMessage>(queue_capacity);
        let flush_count = Arc::new(AtomicU64::new(0));
        let entries_written = Arc::new(AtomicU64::new(0));
        let durable_sequence = Arc::new(AtomicU64::new(starting_seq - 1));
        let queue_rejections = Arc::new(AtomicU64::new(0));
        let write_failures = Arc::new(AtomicU64::new(0));
        let fsync_latency = Arc::new(FsyncLatencyHistogram::default());
        let fault_injector = WalFaultInjector::default();

        let dir = config.dir.clone();
        let segment_max_bytes = config.segment_max_bytes;
        let flush_interval = config.flush_interval;
        let max_batch = config.max_batch.max(1);
        let sync = config.sync;
        let flush_count_bg = flush_count.clone();
        let entries_written_bg = entries_written.clone();
        let durable_sequence_bg = durable_sequence.clone();
        let write_failures_bg = write_failures.clone();
        let fsync_latency_bg = fsync_latency.clone();
        let fault_injector_bg = fault_injector.clone();

        let handle = thread::Builder::new()
            .name("wal-flusher".to_string())
            .spawn(move || {
                let result = run_flush_loop(
                    &dir,
                    segment_max_bytes,
                    flush_interval,
                    max_batch,
                    sync,
                    starting_seq,
                    rx,
                    flush_count_bg,
                    entries_written_bg,
                    durable_sequence_bg,
                    fsync_latency_bg,
                    fault_injector_bg,
                );
                if result.is_err() {
                    write_failures_bg.fetch_add(1, Ordering::Relaxed);
                }
                result
            })?;

        Ok(Self {
            tx,
            queue_capacity,
            next_seq: Mutex::new(starting_seq),
            term: AtomicU64::new(starting_term),
            durable_sequence,
            dir: config.dir,
            flush_count,
            entries_written,
            queue_rejections,
            write_failures,
            fsync_latency,
            fault_injector,
            handle: Some(handle),
        })
    }

    /// Hands `message` to the flusher thread's queue, or fails immediately
    /// (never blocks) if it's already at `queue_capacity`.
    fn enqueue(&self, message: WriterMessage) -> Result<(), WalError> {
        self.tx.try_send(message).map_err(|err| match err {
            TrySendError::Full(_) => {
                self.queue_rejections.fetch_add(1, Ordering::Relaxed);
                WalError::QueueFull {
                    capacity: self.queue_capacity,
                }
            }
            TrySendError::Disconnected(_) => WalError::Closed,
        })
    }

    /// Queues `payload` for durable append and returns the sequence
    /// number assigned to it plus a future that resolves once it's
    /// fsynced. Assignment and enqueueing happen under one lock so that
    /// concurrent callers' entries land in the file in the same order as
    /// their sequence numbers.
    pub fn append(
        &self,
        payload: impl Into<Arc<[u8]>>,
    ) -> Result<(u64, DurabilityFuture), WalError> {
        let payload = payload.into();
        if payload.len() > MAX_ENTRY_BYTES {
            return Err(WalError::EntryTooLarge {
                size: payload.len(),
                max: MAX_ENTRY_BYTES,
            });
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        let mut next_seq = self.next_seq.lock().expect("wal next_seq mutex poisoned");
        let seq = *next_seq;
        let following_seq = next_sequence(seq)?;
        self.enqueue(WriterMessage::Append(Envelope {
            seq,
            term: self.term.load(Ordering::Relaxed),
            kind: EntryKind::Normal,
            payload: Payload::Shared(payload),
            ack: AppendAck::Durable(ack_tx),
        }))?;
        *next_seq = following_seq;
        Ok((seq, ack_rx))
    }

    /// Queues a Raft entry with its original term and kind and returns the
    /// same allocation after fsync. A suffix can contain terms older than
    /// the node's current election term.
    pub fn append_recyclable(
        &self,
        term: u64,
        kind: EntryKind,
        payload: Vec<u8>,
    ) -> Result<(u64, RecyclableDurabilityFuture), WalError> {
        if payload.len() > MAX_ENTRY_BYTES {
            return Err(WalError::EntryTooLarge {
                size: payload.len(),
                max: MAX_ENTRY_BYTES,
            });
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        let mut next_seq = self.next_seq.lock().expect("wal next_seq mutex poisoned");
        let seq = *next_seq;
        let following_seq = next_sequence(seq)?;
        self.enqueue(WriterMessage::Append(Envelope {
            seq,
            term,
            kind,
            payload: Payload::Recyclable(payload),
            ack: AppendAck::Recycle(ack_tx),
        }))?;
        *next_seq = following_seq;
        Ok((seq, ack_rx))
    }

    /// Convenience wrapper that awaits durability inline.
    pub async fn append_durable(&self, payload: impl Into<Arc<[u8]>>) -> Result<u64, WalError> {
        let (seq, durable) = self.append(payload)?;
        durable.await.map_err(|_| WalError::Closed)?;
        Ok(seq)
    }

    /// Establishes a durable snapshot boundary.
    ///
    /// The returned sequence is the highest sequence assigned before this
    /// barrier. Every entry through it is durable at the configured
    /// [`SyncLevel`], and later entries are written to a fresh segment. A state-machine owner can therefore pause
    /// mutation, call this method, durably write a snapshot tagged with the
    /// returned sequence, and then call [`Self::compact_through`] without
    /// racing the writer or deleting an active segment.
    pub async fn checkpoint(&self) -> Result<u64, WalError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        let durable_through = {
            let next_seq = self.next_seq.lock().expect("wal next_seq mutex poisoned");
            let durable_through = *next_seq - 1;
            self.enqueue(WriterMessage::Checkpoint {
                next_start_seq: *next_seq,
                ack: ack_tx,
            })?;
            durable_through
        };
        ack_rx.await.map_err(|_| WalError::Closed)?;
        Ok(durable_through)
    }

    /// The consensus term stamped on new appends.
    pub fn term(&self) -> u64 {
        self.term.load(Ordering::Relaxed)
    }

    /// Raises the term stamped on subsequent appends. The caller must have
    /// durably recorded `term` in the directory's hard state first (see
    /// [`crate::write_hard_state`]); terms in a log are non-decreasing, so
    /// lowering the term is refused.
    pub fn set_term(&self, term: u64) {
        // Fetch-max keeps the invariant even if a stale caller races.
        self.term.fetch_max(term, Ordering::Relaxed);
    }

    /// Discards every entry with `index >= from_seq` from memory and disk -
    /// the consensus conflict path, where a new leader's log supersedes this
    /// node's uncommitted suffix. Returns once the cut is durable; the next
    /// append is assigned `from_seq` and [`Self::durable_sequence`] regresses
    /// to at most `from_seq - 1`.
    ///
    /// The caller must not be awaiting durability of any entry at or above
    /// `from_seq`: a consensus driver only truncates entries it has never
    /// acknowledged upward, and commitment never reaches a truncated index.
    pub async fn truncate_from(&self, from_seq: u64) -> Result<(), WalError> {
        if from_seq == 0 {
            return Err(WalError::Corrupt {
                path: self.dir.clone(),
                reason: "cannot truncate from sequence 0; sequences start at 1".to_string(),
            });
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let mut next_seq = self.next_seq.lock().expect("wal next_seq mutex poisoned");
            if from_seq >= *next_seq {
                return Ok(());
            }
            self.enqueue(WriterMessage::Truncate {
                from_seq,
                ack: ack_tx,
            })?;
            *next_seq = from_seq;
        }
        ack_rx.await.map_err(|_| WalError::Closed)?;
        Ok(())
    }

    /// Fast-forwards this log to a consensus snapshot: durably records the
    /// caller-owned `payload` as the state at (`index`, `term`), discards
    /// every existing segment - the snapshot supersedes the whole local log -
    /// and restarts appends at `index + 1`.
    ///
    /// This is the replication snapshot-transfer path: a follower so far
    /// behind that the leader has already compacted the entries it needs
    /// receives the leader's snapshot instead of a log suffix. Returns once
    /// the reset is durable, so the next append (the streamed suffix) lands in
    /// a fresh segment. The snapshot file is written and fsynced before any
    /// segment is removed, so a crash mid-discard still recovers the snapshot
    /// and replay skips the superseded prefix.
    pub async fn install_snapshot(
        &self,
        index: u64,
        term: u64,
        membership: &[u8],
        payload: &[u8],
    ) -> Result<(), WalError> {
        let next_start_seq = next_sequence(index)?;
        // A crash after publishing the snapshot must never replay a
        // superseded local suffix. Those entries are still uncommitted.
        self.truncate_from(next_start_seq).await?;
        write_consensus_snapshot(&self.dir, index, term, membership, payload)?;
        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let mut next_seq = self.next_seq.lock().expect("wal next_seq mutex poisoned");
            // Later suffix entries carry their own raft term; keep the stamp
            // monotone so a term is never lowered underneath them.
            self.set_term(term);
            self.enqueue(WriterMessage::InstallSnapshot {
                next_start_seq,
                ack: ack_tx,
            })?;
            *next_seq = next_start_seq;
        }
        ack_rx.await.map_err(|_| WalError::Closed)?;
        // Everything through the snapshot index is durable via the snapshot
        // file. The driver polls single-threaded, so no append races this
        // store; the next flush publishes a strictly higher sequence.
        self.durable_sequence.store(index, Ordering::Release);
        Ok(())
    }

    /// Deletes closed segments whose last entry is represented by a durable
    /// snapshot at `snapshot_seq`. The writer's current (last) segment is
    /// always retained, even when empty. Safe to run on another thread while
    /// the writer appends, truncates, or installs a snapshot.
    pub fn compact_through(&self, snapshot_seq: u64) -> Result<usize, WalError> {
        prune_segments_through(&self.dir, snapshot_seq)
    }

    /// Number of group-commit boundaries completed so far (one per flushed
    /// batch, whatever the [`SyncLevel`] forces at each) - the metric that
    /// proves group commit is working (it should grow far slower than the
    /// number of appended entries under load).
    pub fn flush_count(&self) -> u64 {
        self.flush_count.load(Ordering::Relaxed)
    }

    /// Number of entries durably written so far.
    pub fn entries_written(&self) -> u64 {
        self.entries_written.load(Ordering::Relaxed)
    }

    /// Highest WAL sequence confirmed durable, including the sequence base
    /// recovered from an existing snapshot/WAL at process start.
    ///
    /// This is a lock-free cold-path observation used to compare a primary's
    /// durable head with its standby's latest durable acknowledgement.
    pub fn durable_sequence(&self) -> u64 {
        self.durable_sequence.load(Ordering::Acquire)
    }

    /// A cloneable, read-only view of the durable watermark that outlives any
    /// single append's [`DurabilityFuture`].
    pub fn watermark(&self) -> DurableWatermark {
        DurableWatermark {
            durable_sequence: self.durable_sequence.clone(),
            write_failures: self.write_failures.clone(),
        }
    }

    /// Number of appends rejected so far because the flusher's queue was
    /// at `queue_capacity` (fsync or the disk underneath it falling
    /// behind). Exposed for saturation monitoring.
    pub fn queue_rejections(&self) -> u64 {
        self.queue_rejections.load(Ordering::Relaxed)
    }

    /// Number of unrecoverable background writer failures. A failure
    /// terminates the flusher, closes outstanding durability futures, and
    /// makes subsequent appends fail with [`WalError::Closed`].
    pub fn write_failures(&self) -> u64 {
        self.write_failures.load(Ordering::Relaxed)
    }

    /// Returns the deterministic disk-fault controller used by torture tests.
    #[doc(hidden)]
    pub fn fault_injector(&self) -> WalFaultInjector {
        self.fault_injector.clone()
    }

    /// Fixed-bucket latency distribution for completed group-commit fsyncs.
    pub fn fsync_latency(&self) -> FsyncLatencySnapshot {
        self.fsync_latency.snapshot()
    }

    /// Stops accepting new appends, waits for the flusher to drain and
    /// fsync everything already queued, and joins its thread.
    pub fn close(mut self) -> Result<(), WalError> {
        self.shutdown()
    }

    fn shutdown(&mut self) -> Result<(), WalError> {
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };

        // A test that unwinds while a stall is active must not deadlock in
        // Drop. This only releases `Stalled`; an injected `NoSpace` remains a
        // real writer failure.
        self.fault_injector.resume();

        // Closing the final sender makes the flusher drain everything already
        // queued and then leave its receive loop. Replace rather than adding
        // an Option to the append hot path; the disconnected placeholder is
        // never observable while `shutdown` holds exclusive access to `self`.
        let (disconnected_tx, disconnected_rx) = mpsc::sync_channel(0);
        drop(disconnected_rx);
        drop(std::mem::replace(&mut self.tx, disconnected_tx));

        handle.join().unwrap_or(Err(WalError::Closed))
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        // A WAL owns an active file and its background writer. Relinquishing
        // the directory before that writer has stopped permits a replacement
        // owner (notably a reconnecting replication standby) to scan or open
        // the same segment while queued writes are still landing. `close`
        // remains available to surface I/O failure; Drop must still preserve
        // exclusive ownership and best-effort durability when callers cannot
        // explicitly close (for example, when an async task is cancelled).
        let _ = self.shutdown();
    }
}

pub(crate) struct SegmentWriter {
    dir: PathBuf,
    file: BufWriter<File>,
    size: u64,
    /// Offset through which writeback has already been started.
    written_back: u64,
    max_size: u64,
    sync: SyncLevel,
}

impl SegmentWriter {
    pub(crate) fn open_new(
        dir: &Path,
        start_seq: u64,
        max_size: u64,
        sync: SyncLevel,
    ) -> Result<Self, WalError> {
        let path = segment_path(dir, start_seq);
        let created = !path.exists();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        if created {
            File::open(dir)?.sync_all()?;
        }
        let mut size = file.metadata()?.len();
        let mut file = BufWriter::new(file);
        if size < SEGMENT_MAGIC.len() as u64 {
            // Empty (fresh) segment, or one whose header write was cut short
            // by a crash. Either way it holds no entries; (re)write the
            // header. Recovery repaired mid-list truncated headers already;
            // this handles the writer's own active file.
            file.get_ref().set_len(0)?;
            file.write_all(&SEGMENT_MAGIC)?;
            size = SEGMENT_MAGIC.len() as u64;
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            file,
            size,
            written_back: 0,
            max_size,
            sync,
        })
    }

    fn rotate_if_needed(
        &mut self,
        next_entry_len: u64,
        next_start_seq: u64,
    ) -> Result<(), WalError> {
        if self.size > SEGMENT_MAGIC.len() as u64 && self.size + next_entry_len > self.max_size {
            // A closing segment is always fully forced, whatever the sync
            // level: closed segments are what compaction deletes, and this
            // bounds a weaker level's power-loss window to the active
            // segment.
            self.force()?;
            *self = Self::open_new(&self.dir, next_start_seq, self.max_size, self.sync)?;
        }
        Ok(())
    }

    pub(crate) fn write_entry(
        &mut self,
        seq: u64,
        term: u64,
        kind: EntryKind,
        payload: &[u8],
    ) -> Result<(), WalError> {
        if payload.len() > MAX_ENTRY_BYTES {
            return Err(WalError::EntryTooLarge {
                size: payload.len(),
                max: MAX_ENTRY_BYTES,
            });
        }
        let entry_len = ENTRY_HEADER_BYTES + payload.len() as u64;
        self.rotate_if_needed(entry_len, seq)?;
        let index_bytes = seq.to_le_bytes();
        let term_bytes = term.to_le_bytes();
        let crc = entry_crc(&index_bytes, &term_bytes, kind as u8, payload);
        self.file.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.file.write_all(&index_bytes)?;
        self.file.write_all(&term_bytes)?;
        self.file.write_all(&[kind as u8])?;
        self.file.write_all(&crc.to_le_bytes())?;
        self.file.write_all(payload)?;
        self.size += entry_len;
        Ok(())
    }

    /// The per-batch group-commit boundary: forces whatever the configured
    /// [`SyncLevel`] promises.
    fn sync_batch(&mut self) -> Result<(), WalError> {
        self.file.flush()?;
        match self.sync {
            SyncLevel::PageCache => self.start_writeback()?,
            SyncLevel::Barrier => barrier_fsync(self.file.get_ref())?,
            SyncLevel::Data => self.file.get_ref().sync_data()?,
            SyncLevel::All => self.file.get_ref().sync_all()?,
        }
        Ok(())
    }

    /// Starts asynchronous writeback of each completed
    /// [`WRITEBACK_CHUNK_BYTES`] of flushed data. Without it a page-cache
    /// segment reaches its forced close with up to a whole segment dirty,
    /// and that `fdatasync` stalls the writer (and every append awaiting
    /// it) for tens of milliseconds; with it the close waits on one chunk.
    fn start_writeback(&mut self) -> std::io::Result<()> {
        let pending = self.size - self.written_back;
        if pending < WRITEBACK_CHUNK_BYTES {
            return Ok(());
        }
        start_writeback(self.file.get_ref(), self.written_back, pending)?;
        self.written_back = self.size;
        Ok(())
    }

    /// Forces data pages to storage unconditionally. Segment boundaries and
    /// control barriers use this so their guarantees do not weaken with the
    /// configured level.
    pub(crate) fn force(&mut self) -> Result<(), WalError> {
        self.file.flush()?;
        self.file.get_ref().sync_data()?;
        Ok(())
    }

    fn checkpoint(&mut self, next_start_seq: u64) -> Result<(), WalError> {
        self.sync_batch()?;
        if self.size > SEGMENT_MAGIC.len() as u64 {
            *self = Self::open_new(&self.dir, next_start_seq, self.max_size, self.sync)?;
        }
        Ok(())
    }
}

/// `F_BARRIERFSYNC`: everything written before the barrier reaches the
/// device before anything written after it, without waiting for the device
/// to drain its cache the way `F_FULLFSYNC` does.
#[cfg(target_os = "macos")]
fn barrier_fsync(file: &File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn barrier_fsync(file: &File) -> std::io::Result<()> {
    file.sync_data()
}

/// Page-cache data a segment may accumulate before the writer starts its
/// writeback; bounds the work left for the forced close at rotation.
const WRITEBACK_CHUNK_BYTES: u64 = 4 << 20;

/// Queues `len` bytes at `offset` for writeback without waiting for it.
#[cfg(target_os = "linux")]
fn start_writeback(file: &File, offset: u64, len: u64) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let result = unsafe {
        libc::sync_file_range(
            file.as_raw_fd(),
            offset as libc::off64_t,
            len as libc::off64_t,
            libc::SYNC_FILE_RANGE_WRITE,
        )
    };
    if result == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn start_writeback(_file: &File, _offset: u64, _len: u64) -> std::io::Result<()> {
    Ok(())
}

fn next_sequence(seq: u64) -> Result<u64, WalError> {
    seq.checked_add(1).ok_or(WalError::SequenceExhausted)
}

#[allow(clippy::too_many_arguments)]
fn run_flush_loop(
    dir: &Path,
    segment_max_bytes: u64,
    flush_interval: Duration,
    max_batch: usize,
    sync: SyncLevel,
    starting_seq: u64,
    rx: mpsc::Receiver<WriterMessage>,
    flush_count: Arc<AtomicU64>,
    entries_written: Arc<AtomicU64>,
    durable_sequence: Arc<AtomicU64>,
    fsync_latency: Arc<FsyncLatencyHistogram>,
    fault_injector: WalFaultInjector,
) -> Result<(), WalError> {
    let mut segment = SegmentWriter::open_new(dir, starting_seq, segment_max_bytes, sync)?;

    loop {
        let first = match rx.recv_timeout(flush_interval) {
            Ok(message) => message,
            Err(RecvTimeoutError::Timeout) => continue,
            // A clean shutdown forces everything regardless of the sync
            // level, so a stopped process never owes its acknowledged tail
            // to the page cache.
            Err(RecvTimeoutError::Disconnected) => return segment.force(),
        };

        let first = match first {
            WriterMessage::Append(first) => first,
            control => {
                handle_control(
                    dir,
                    segment_max_bytes,
                    &mut segment,
                    &durable_sequence,
                    control,
                )?;
                continue;
            }
        };

        let mut disconnected = false;
        let mut control = None;
        let mut batch = Vec::with_capacity(max_batch);
        batch.push(first);
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(WriterMessage::Append(envelope)) => batch.push(envelope),
                Ok(message) => {
                    control = Some(message);
                    break;
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    disconnected = true;
                    break;
                }
            }
        }

        for envelope in &batch {
            segment.write_entry(
                envelope.seq,
                envelope.term,
                envelope.kind,
                envelope.payload.as_slice(),
            )?;
        }
        fault_injector.before_fsync()?;
        let fsync_started = Instant::now();
        segment.sync_batch()?;
        fsync_latency.observe(fsync_started.elapsed());
        flush_count.fetch_add(1, Ordering::Relaxed);
        entries_written.fetch_add(batch.len() as u64, Ordering::Relaxed);
        // The batch is sequence-ordered and has just been fsynced. Publish
        // the last entry with Release ordering so monitoring never reports a
        // durable head before the durability boundary above completed.
        let durable_through = batch.last().expect("a flush batch is non-empty").seq;
        durable_sequence.store(durable_through, Ordering::Release);

        for envelope in batch {
            // Ignore send errors: the caller dropped the receiver (e.g.
            // it timed out and moved on), which doesn't affect durability.
            match (envelope.ack, envelope.payload) {
                (AppendAck::Durable(ack), Payload::Shared(_)) => {
                    let _ = ack.send(());
                }
                (AppendAck::Recycle(ack), Payload::Recyclable(bytes)) => {
                    let _ = ack.send(bytes);
                }
                _ => unreachable!("append acknowledgement must match its payload ownership"),
            }
        }

        if let Some(control) = control {
            handle_control(
                dir,
                segment_max_bytes,
                &mut segment,
                &durable_sequence,
                control,
            )?;
        }

        if disconnected {
            return segment.force();
        }
    }
}

/// Handles a non-append writer message. The caller has already written and
/// fsynced every append queued before it (FIFO), so barrier semantics hold.
fn handle_control(
    dir: &Path,
    segment_max_bytes: u64,
    segment: &mut SegmentWriter,
    durable_sequence: &AtomicU64,
    control: WriterMessage,
) -> Result<(), WalError> {
    match control {
        WriterMessage::Checkpoint {
            next_start_seq,
            ack,
        } => {
            segment.checkpoint(next_start_seq)?;
            let _ = ack.send(());
        }
        WriterMessage::Truncate { from_seq, ack } => {
            // Flush so the on-disk view (including any just-written entries
            // above the cut) is exactly what `truncate_entries_from` scans.
            segment.force()?;
            truncate_entries_from(dir, from_seq)?;
            // The active file may have been cut or removed; open a fresh
            // segment starting at the truncation point.
            *segment = SegmentWriter::open_new(dir, from_seq, segment_max_bytes, segment.sync)?;
            // The durable head regresses: entries at and above `from_seq`
            // are gone. Release-ordered like an ordinary flush publication.
            let durable = durable_sequence.load(Ordering::Acquire);
            durable_sequence.store(durable.min(from_seq - 1), Ordering::Release);
            let _ = ack.send(());
        }
        WriterMessage::InstallSnapshot {
            next_start_seq,
            ack,
        } => {
            // Flush the active segment before it is unlinked, then drop every
            // segment: the installed snapshot (already durable) supersedes the
            // whole log. The next append starts a fresh segment after it.
            segment.force()?;
            discard_all_segments(dir)?;
            *segment =
                SegmentWriter::open_new(dir, next_start_seq, segment_max_bytes, segment.sync)?;
            let _ = ack.send(());
        }
        WriterMessage::Append(_) => unreachable!("appends are batched by the caller"),
    }
    Ok(())
}
