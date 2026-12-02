//! `DriverService`: a [`ReplicaDriver`] driven on its own dedicated OS thread,
//! decoupled from the embedder's matching loop.
//!
//! The matching thread must never block on consensus. It submits commands
//! (which the engine turns into proposals over the existing bounded channel),
//! applies committed records, and reads the commit watermark — nothing else.
//! Everything consensus does (ticking, stepping peer messages, proposing,
//! group-fsyncing the WAL, exchanging raft messages over the peer plane,
//! advancing the quorum commit index) runs on the service thread.
//!
//! This is the "move the driver off the matching thread" step of
//! `docs/replication-throughput.md` (A1). The two threads communicate only
//! through:
//!
//! - the existing proposal channel + `committed`/`failed` atomics (engine ->
//!   driver and the watermark back);
//! - [`DriverShared`], a small bag of atomics the driver republishes every
//!   poll (role, term, leader, commit/last index, installed-snapshot marker);
//! - a committed-entry channel (driver -> matching thread, for a follower or a
//!   freshly rebuilt engine to apply);
//! - read-index request/confirmation channels;
//! - a checkpoint-request channel (the engine owns the state bytes, so it
//!   serializes them and hands them to the driver to compact under).
//!
//! `ReplicaDriver` itself keeps its synchronous `poll()` API so the
//! deterministic torture/cluster suites can still drive it step by step; the
//! service is a thin production wrapper around that same loop.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel, sync_channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use engine::Proposal;

use crate::{CommittedEntry, DriverConfig, DriverError, Idle, ReplicaDriver, WalStorage};

/// How often the service logs its counters (at debug level).
const STATS_INTERVAL: Duration = Duration::from_secs(5);

/// Consensus state the driver republishes each poll for the matching thread to
/// read without touching the driver.
///
/// The role flags (`is_leader`, `leader_ready`) are the publication fence:
/// they are stored with `Release` after the index fields, so a matching thread
/// that observes a flag with `Acquire` also observes the index fields that
/// were current when the flag was set. That ordering is what makes
/// "`leader_ready` is true, therefore `last_index` is the barrier head to
/// number a leader engine from" safe across the thread boundary.
#[derive(Debug, Default)]
pub struct DriverShared {
    term: AtomicU64,
    leader_id: AtomicU64,
    commit_index: AtomicU64,
    last_index: AtomicU64,
    is_leader: AtomicBool,
    leader_ready: AtomicBool,
    installed_snapshot_index: AtomicU64,
    installed_snapshot_gen: AtomicU64,
}

impl DriverShared {
    /// Republish the driver's current view. Called only on the service thread.
    fn publish(&self, driver: &ReplicaDriver) {
        self.term.store(driver.term(), Ordering::Relaxed);
        self.leader_id.store(driver.leader_id(), Ordering::Relaxed);
        self.commit_index
            .store(driver.commit_index(), Ordering::Relaxed);
        self.last_index
            .store(driver.last_index(), Ordering::Relaxed);
        // Flags last, with Release, to fence the index fields above.
        self.is_leader.store(driver.is_leader(), Ordering::Release);
        self.leader_ready
            .store(driver.leader_ready(), Ordering::Release);
    }

    /// Record that the driver installed a snapshot at `index`. The matching
    /// thread notices the generation change and rebuilds its engine from the
    /// freshly installed snapshot on disk.
    fn record_installed_snapshot(&self, index: u64) {
        self.installed_snapshot_index
            .store(index, Ordering::Relaxed);
        self.installed_snapshot_gen.fetch_add(1, Ordering::Release);
    }

    pub fn term(&self) -> u64 {
        self.term.load(Ordering::Relaxed)
    }

    pub fn leader_id(&self) -> u64 {
        self.leader_id.load(Ordering::Relaxed)
    }

    /// True while this node leads. `Acquire` so the index fields read after it
    /// are at least as fresh as when leadership was last published.
    pub fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::Acquire)
    }

    /// True once this node leads and its current-term barrier is committed, so
    /// an engine opened now starts from a complete prefix. `Acquire` fences
    /// [`Self::last_index`] / [`Self::commit_index`].
    pub fn leader_ready(&self) -> bool {
        self.leader_ready.load(Ordering::Acquire)
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index.load(Ordering::Relaxed)
    }

    pub fn last_index(&self) -> u64 {
        self.last_index.load(Ordering::Relaxed)
    }

    /// The installed-snapshot generation. The matching thread keeps its own
    /// last-seen value; when this differs, a snapshot landed and it should
    /// rebuild its engine from [`Self::installed_snapshot_index`].
    pub fn installed_snapshot_generation(&self) -> u64 {
        self.installed_snapshot_gen.load(Ordering::Acquire)
    }

    pub fn installed_snapshot_index(&self) -> u64 {
        self.installed_snapshot_index.load(Ordering::Relaxed)
    }
}

/// A checkpoint the matching thread asks the driver to install. The engine
/// (on the matching thread) owns the state, so it serializes `state` at
/// `applied` and hands it over; the driver compacts its log under it once it
/// is quiesced.
struct CheckpointRequest {
    applied: u64,
    state: Vec<u8>,
}

/// Handle to a [`ReplicaDriver`] running on its own thread. Drop (or
/// [`Self::shutdown`]) stops the thread and joins it.
pub struct DriverService {
    shared: Arc<DriverShared>,
    committed_rx: Receiver<CommittedEntry>,
    read_tx: Sender<u64>,
    confirmed_rx: Receiver<(u64, u64)>,
    checkpoint_tx: Sender<CheckpointRequest>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl DriverService {
    /// Spawn the service. Returns once the driver has started and published its
    /// initial state, so the caller can open its first engine from a consistent
    /// [`DriverShared`]. `applied`, `proposals`, `committed`, and `failed` are
    /// the same values and channels that would be passed to
    /// [`ReplicaDriver::start`].
    pub fn spawn(
        config: DriverConfig,
        storage: WalStorage,
        applied: u64,
        proposals: Receiver<Proposal>,
        committed: Arc<AtomicU64>,
        failed: Arc<AtomicU64>,
    ) -> Result<Self, DriverError> {
        Self::spawn_with_idle(
            config,
            storage,
            applied,
            proposals,
            committed,
            failed,
            Idle::default(),
        )
    }

    pub fn spawn_with_idle(
        config: DriverConfig,
        storage: WalStorage,
        applied: u64,
        proposals: Receiver<Proposal>,
        committed: Arc<AtomicU64>,
        failed: Arc<AtomicU64>,
        idle: Idle,
    ) -> Result<Self, DriverError> {
        let shared = Arc::new(DriverShared::default());
        let (committed_tx, committed_rx) = channel();
        let (read_tx, read_rx) = channel();
        let (confirmed_tx, confirmed_rx) = channel();
        let (checkpoint_tx, checkpoint_rx) = channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        // One-shot start handshake so spawn can surface a bind/start failure.
        let (start_tx, start_rx) = sync_channel::<Result<(), DriverError>>(1);

        let thread_shared = shared.clone();
        let thread_shutdown = shutdown.clone();
        let handle = std::thread::Builder::new()
            .name("lightfin-consensus".into())
            .spawn(move || {
                // A dedicated multi-thread runtime for the replication plane,
                // off the matching thread's back. A couple of workers let the
                // peer I/O tasks (acceptor + dialers) run while the poll loop is
                // mid-poll, which a single cooperative thread cannot — worth a
                // few × on committed throughput under load.
                let runtime = match tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = start_tx.send(Err(DriverError::StartFailed(error.to_string())));
                        return;
                    }
                };
                runtime.block_on(async move {
                    let driver = match ReplicaDriver::start(
                        config, storage, applied, proposals, committed, failed,
                    )
                    .await
                    {
                        Ok(driver) => driver,
                        Err(error) => {
                            let _ = start_tx.send(Err(error));
                            return;
                        }
                    };
                    thread_shared.publish(&driver);
                    if start_tx.send(Ok(())).is_err() {
                        return; // The caller gave up; nothing to run.
                    }
                    run_loop(
                        driver,
                        thread_shared,
                        committed_tx,
                        read_rx,
                        confirmed_tx,
                        checkpoint_rx,
                        thread_shutdown,
                        idle,
                    )
                    .await;
                });
            })
            .map_err(|error| DriverError::StartFailed(error.to_string()))?;

        match start_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                shared,
                committed_rx,
                read_tx,
                confirmed_rx,
                checkpoint_tx,
                shutdown,
                handle: Some(handle),
            }),
            Ok(Err(error)) => {
                let _ = handle.join();
                Err(error)
            }
            Err(_) => {
                let _ = handle.join();
                Err(DriverError::StartFailed(
                    "service thread exited before start".into(),
                ))
            }
        }
    }

    /// The published consensus view. Cheap atomic reads; call freely from the
    /// matching loop.
    pub fn shared(&self) -> &DriverShared {
        &self.shared
    }

    /// Drain the committed entries the driver has handed back since the last
    /// call into `out` (preserving order). A follower (or a just-rebuilt
    /// engine) applies them; on a live leader they were already applied
    /// speculatively and `apply_committed` skips them.
    pub fn drain_committed(&self, out: &mut Vec<CommittedEntry>) {
        while let Ok(entry) = self.committed_rx.try_recv() {
            out.push(entry);
        }
    }

    /// Queue a linearizable-read confirmation request tagged with `token`. The
    /// confirmation surfaces from [`Self::drain_confirmed_reads`] later.
    pub fn request_read(&self, token: u64) {
        let _ = self.read_tx.send(token);
    }

    /// Drain read confirmations `(token, read_index)` produced since the last
    /// call.
    pub fn drain_confirmed_reads(&self, out: &mut Vec<(u64, u64)>) {
        while let Ok(confirmation) = self.confirmed_rx.try_recv() {
            out.push(confirmation);
        }
    }

    /// Ask the driver to checkpoint at `applied` with the engine's serialized
    /// committed `state`. The caller must have confirmed `applied` is
    /// committed (`applied <= commit_index`); the driver re-checks and skips
    /// otherwise.
    pub fn request_checkpoint(&self, applied: u64, state: Vec<u8>) {
        let _ = self
            .checkpoint_tx
            .send(CheckpointRequest { applied, state });
    }

    /// False once the service thread has exited: the driver failed or
    /// panicked, so this node no longer participates in consensus.
    pub fn is_running(&self) -> bool {
        self.handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }

    /// Stop the service thread and join it.
    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for DriverService {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The service thread's loop: service cross-thread requests, poll consensus,
/// fan committed entries / confirmations / snapshot markers back, and republish
/// the shared view. Mirrors what the old inline `run_replicated` loop did
/// around `driver.poll()`, minus the matching work.
#[allow(clippy::too_many_arguments)]
async fn run_loop(
    mut driver: ReplicaDriver,
    shared: Arc<DriverShared>,
    committed_tx: Sender<CommittedEntry>,
    read_rx: Receiver<u64>,
    confirmed_tx: Sender<(u64, u64)>,
    checkpoint_rx: Receiver<CheckpointRequest>,
    shutdown: Arc<AtomicBool>,
    mut idle: Idle,
) {
    let counters = driver.counters();
    let mut next_stats = Instant::now() + STATS_INTERVAL;
    let mut max_pass = Duration::ZERO;
    while !shutdown.load(Ordering::Acquire) {
        let pass_started = Instant::now();
        if pass_started >= next_stats {
            next_stats += STATS_INTERVAL;
            tracing::debug!(
                max_pass_micros = std::mem::take(&mut max_pass).as_micros() as u64,
                polls = counters.polls.load(Ordering::Relaxed),
                readies = counters.readies.load(Ordering::Relaxed),
                proposals = counters.proposals.load(Ordering::Relaxed),
                committed = counters.committed.load(Ordering::Relaxed),
                msgs_stepped = counters.msgs_stepped.load(Ordering::Relaxed),
                msgs_sent = counters.msgs_sent.load(Ordering::Relaxed),
                msgs_shed = driver.shed_messages(),
                commit_index = driver.commit_index(),
                "consensus stats",
            );
        }
        // Read-index requests and checkpoints both mutate the driver, so they
        // run here on the service thread before the poll.
        while let Ok(token) = read_rx.try_recv() {
            driver.request_read_index(token);
        }
        while let Ok(request) = checkpoint_rx.try_recv() {
            let started = Instant::now();
            match driver.checkpoint(request.applied, &request.state).await {
                Ok(index) => tracing::info!(
                    index,
                    micros = started.elapsed().as_micros() as u64,
                    "consensus checkpoint installed"
                ),
                Err(error) => tracing::warn!(%error, "consensus service checkpoint skipped"),
            }
        }

        let entries = match driver.poll().await {
            Ok(entries) => entries,
            Err(error) => {
                tracing::error!(%error, "consensus driver failed; stopping service");
                break;
            }
        };
        let committed_any = !entries.is_empty();
        for entry in entries {
            if committed_tx.send(entry).is_err() {
                return; // The matching thread is gone.
            }
        }
        for confirmation in driver.take_confirmed_reads() {
            let _ = confirmed_tx.send(confirmation);
        }
        if let Some(index) = driver.take_installed_snapshot() {
            shared.record_installed_snapshot(index);
        }
        shared.publish(&driver);
        max_pass = max_pass.max(pass_started.elapsed());

        // Blocking here is fine: this thread only drives the poll loop, and
        // the peer I/O tasks run on the runtime's worker threads.
        idle.after_pass(committed_any || driver.was_active());
    }
    driver.shutdown().await;
}
