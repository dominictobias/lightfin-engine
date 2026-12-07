//! The consensus driver: one raft node polled from the deployment's loop.
//!
//! [`ReplicaDriver::poll`] is the whole replication plane in one place:
//! logical ticks, forced-leader campaigning, stepping peer messages,
//! draining engine proposals into raft, and processing a ready - install a
//! snapshot if one arrived, persist entries (group fsync), persist hard
//! state, send messages, hand back committed entries for the engine to apply,
//! and advance the shared quorum commit watermark that gates every externally
//! visible effect.
//!
//! Phase 5 (see `docs/replication.md`): a replica that fell behind the
//! leader's compacted log is caught up by the leader's snapshot rather than a
//! log suffix. The driver installs it (resetting the WAL to the snapshot
//! boundary) and reports the index via [`ReplicaDriver::take_installed_snapshot`]
//! so the embedder rebuilds its engine from the snapshot before applying the
//! streamed suffix that follows.
//!
//! Phase 4 semantics (see `docs/replication.md`): elections are on. Every
//! node runs a real, randomized election timeout driven by `tick()` from the
//! poll loop, and pre-vote suppresses disruptive candidacies. Failover is
//! automatic: when the leader disappears a surviving replica whose log is at
//! least as fresh wins the next election. `bootstrap_campaign` is a one-shot
//! accelerator that lets a designated node campaign immediately on a fresh
//! cluster rather than waiting out a timeout; it has no bearing on failover.
//!
//! `check_quorum` deposes a *live* leader that has been partitioned into a
//! minority - it steps down instead of serving stale state, and the server
//! loop then rebuilds its engine from the committed prefix.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use engine::Proposal;
use prost::Message as _;
use raft::prelude::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, Config as RaftConfig,
    Entry, EntryType, Message, MessageType, RawNode,
};
use raft::{StateRole, Storage as _};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::{ConsensusError, WalStorage, peer};

/// Ticks between heartbeats; with the default 100ms tick interval a leader
/// heartbeats every 300ms.
const HEARTBEAT_TICKS: usize = 3;
/// Election timeout in ticks. raft-rs randomizes each node's actual timeout
/// in `[ELECTION_TICKS, 2*ELECTION_TICKS)`, so with a 100ms tick a leaderless
/// cluster elects in roughly 1-2s and split votes resolve quickly. It must
/// stay comfortably above `HEARTBEAT_TICKS` so a healthy leader's heartbeats
/// always reset a follower's clock before it times out.
const ELECTION_TICKS: usize = 10;

/// Maximum bytes of log entries per `MsgAppend`. **Critically non-zero:**
/// raft-rs's default is `0`, and its `limit_size` treats a `0` limit as
/// "exactly one entry per message", so a leader ships one entry per round
/// trip and the in-flight window (`MAX_INFLIGHT_MSGS`) caps committed
/// throughput at ~one wave of single entries per LAN round trip. With a real
/// limit each `MsgAppend` batches thousands of ~100-byte records, so one round
/// trip commits a whole batch. 1 MiB stays well under the peer frame cap
/// (64 MiB) and the WAL entry bound.
const MAX_SIZE_PER_MSG: u64 = 1024 * 1024;

/// In-flight `MsgAppend` messages a leader may have unacked per follower before
/// it must wait. With `MAX_SIZE_PER_MSG` batching entries, even a modest window
/// pipelines far more than the old one-entry-per-message default did; the
/// larger window just keeps the pipe full under bursty ingress.
const MAX_INFLIGHT_MSGS: usize = 1024;

#[derive(Debug, Clone)]
pub struct Peer {
    pub id: u64,
    pub address: std::net::SocketAddr,
}

#[derive(Debug, Clone, Copy)]
pub struct VoterReplacement {
    pub retiring: u64,
    pub joining: u64,
}

#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub node_id: u64,
    /// Address this node's replication listener binds.
    pub listen: std::net::SocketAddr,
    pub peers: Vec<Peer>,
    /// Run a voter replacement before opening the matching engine for writes.
    pub replacement: Option<VoterReplacement>,
    /// One-shot bootstrap accelerator: while this node is a leaderless
    /// follower it campaigns immediately instead of waiting out an election
    /// timeout. It stops the moment any leader exists and never overrides an
    /// ordinary election, so it only speeds a fresh cluster's first election.
    pub bootstrap_campaign: bool,
    /// Whether a leader that stops hearing from a quorum steps down on its own
    /// (raft `check_quorum`). Production wants this: a partitioned or
    /// superseded leader must stop serving. Tests that pin a fixed leader and
    /// drive the cluster in bursts disable it, since bursty polling can
    /// fast-forward ticks and depose a perfectly healthy leader.
    pub check_quorum: bool,
    /// Wall-clock length of one raft tick.
    pub tick_interval: Duration,
    /// How often a bootstrapping node retries its campaign while the cluster
    /// is still leaderless.
    pub campaign_interval: Duration,
    /// Bound on queued outbound messages per peer; overflow is shed.
    pub outbound_queue: usize,
}

impl DriverConfig {
    pub fn new(node_id: u64, listen: std::net::SocketAddr, peers: Vec<Peer>) -> Self {
        Self {
            node_id,
            listen,
            peers,
            replacement: None,
            bootstrap_campaign: false,
            check_quorum: true,
            tick_interval: Duration::from_millis(100),
            campaign_interval: Duration::from_secs(3),
            outbound_queue: 4096,
        }
    }
}

/// A committed log entry ready for `Engine::apply_committed`. An empty
/// payload is a consensus no-op (the leader's term barrier).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedEntry {
    pub index: u64,
    pub payload: Vec<u8>,
}

/// Per-poll diagnostic counters. Cheap relaxed atomics so a driver on its own
/// thread can expose them without locking. Used to localize the replicated-path
/// throughput stall (see `docs/replication-throughput.md`).
#[derive(Debug, Default)]
pub struct DriverCounters {
    /// Total `poll()` calls.
    pub polls: AtomicU64,
    /// Polls where `has_ready()` was true (real work happened).
    pub readies: AtomicU64,
    /// Proposals drained from the engine and proposed into raft.
    pub proposals: AtomicU64,
    /// Committed entries handed back to the caller.
    pub committed: AtomicU64,
    /// Inbound peer messages stepped.
    pub msgs_stepped: AtomicU64,
    /// Outbound peer messages dispatched (not shed).
    pub msgs_sent: AtomicU64,
    /// Entries appended to the local WAL across all ready cycles.
    pub append_entries: AtomicU64,
    /// Nanoseconds spent awaiting `storage.append` (the group-commit boundary).
    pub append_nanos: AtomicU64,
    /// Nanoseconds spent inside `poll()` in total (wall, including awaits).
    pub poll_nanos: AtomicU64,
}

#[derive(Debug, Error)]
pub enum DriverError {
    #[error(transparent)]
    Consensus(#[from] ConsensusError),

    #[error("raft error: {0}")]
    Raft(#[from] raft::Error),

    #[error("replication io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("engine proposal for sequence {expected} landed at raft index {assigned}")]
    ProposalDiverged { expected: u64, assigned: u64 },

    #[error("a checkpoint requires applied <= commit; applied {applied}, commit {commit}")]
    NotQuiesced { applied: u64, commit: u64 },

    #[error("consensus service failed to start: {0}")]
    StartFailed(String),

    #[error("voter replacement does not match this node's persisted Raft membership")]
    InvalidReplacement,

    #[error("only a joining learner can start with empty Raft membership")]
    EmptyMembership,
}

pub struct ReplicaDriver {
    node: RawNode<WalStorage>,
    storage: WalStorage,
    replacement: Option<VoterReplacement>,
    waiting_for_snapshot: bool,
    joint_membership: bool,
    bootstrap_campaign: bool,
    tick_interval: Duration,
    campaign_interval: Duration,
    inbox: mpsc::Receiver<Message>,
    peers: HashMap<u64, mpsc::Sender<Message>>,
    /// Peers currently cut off by the deterministic partition controller.
    /// Both ingress and egress are dropped, matching a bidirectional link
    /// failure while leaving the replica itself alive and ticking.
    blocked_peers: HashSet<u64>,
    proposals: Receiver<Proposal>,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    last_tick: Instant,
    last_campaign: Option<Instant>,
    shed_messages: u64,
    /// Read indices confirmed since the last drain: `(token, read_index)`.
    /// A confirmation means a quorum acknowledged this node's leadership at or
    /// beyond `read_index`; the caller serves the linearizable read once its
    /// applied index reaches it.
    confirmed_reads: Vec<(u64, u64)>,
    /// Index of a snapshot installed during the last poll, if any. A lagging
    /// replica the leader fast-forwarded past its compacted log; the caller
    /// rebuilds its engine from the freshly installed snapshot on disk.
    installed_snapshot: Option<u64>,
    /// Whether the last poll had raft work (a ready to process).
    active: bool,
    counters: Arc<DriverCounters>,
    /// Diagnostic: when `LIGHTFIN_TRACE_COMMIT` is set, log the wall-clock gap
    /// between consecutive commit-index advances to localize the per-batch
    /// stall. Off by default (one env read at construction).
    commit_trace: bool,
    last_commit_index: u64,
    last_commit_at: Instant,
    tasks: Vec<JoinHandle<()>>,
}

impl ReplicaDriver {
    /// Starts the node: binds the replication listener, spawns the peer
    /// tasks, and initializes raft with `applied` (the engine's recovered
    /// `applied_through`). `proposals`, `committed`, and `failed` are the
    /// channel and atomics shared with the engine's [`engine::ReplicatedLog`].
    pub async fn start(
        config: DriverConfig,
        storage: WalStorage,
        applied: u64,
        proposals: Receiver<Proposal>,
        committed: Arc<AtomicU64>,
        failed: Arc<AtomicU64>,
    ) -> Result<Self, DriverError> {
        let raft_config = RaftConfig {
            id: config.node_id,
            election_tick: ELECTION_TICKS,
            heartbeat_tick: HEARTBEAT_TICKS,
            applied,
            pre_vote: true,
            // Batch many entries per append and keep a deep in-flight window;
            // the raft-rs defaults (0 / 256) ship one entry per round trip.
            max_size_per_msg: MAX_SIZE_PER_MSG,
            max_inflight_msgs: MAX_INFLIGHT_MSGS,
            // Appends raft queues to the same follower within one ready (a
            // proposal batch, then more after each ack) merge into one.
            batch_append: true,
            // A leader that stops hearing from a quorum steps down on its own
            // election timeout, so a partitioned or superseded leader stops
            // acting as one. The server loop then rebuilds the deposed node's
            // engine from the committed prefix - the safety backstop behind
            // honest leadership and the reason a live minority never serves.
            check_quorum: config.check_quorum,
            ..Default::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let node = RawNode::new(&raft_config, storage.clone(), &logger)?;
        let membership = node.raft.prs().conf().to_conf_state();
        let waiting_for_snapshot = config
            .replacement
            .is_some_and(|plan| plan.joining == config.node_id)
            && storage.first_index()? == 1;
        if membership.voters.is_empty() && !waiting_for_snapshot {
            return Err(DriverError::EmptyMembership);
        }
        if let Some(plan) = config.replacement {
            let unfinished = membership.voters.contains(&plan.retiring)
                && !membership.voters.contains(&plan.joining);
            let promoted = membership.voters.contains(&plan.joining)
                && !membership.voters.contains(&plan.retiring);
            let storage_matches = if waiting_for_snapshot {
                membership.voters.is_empty() && storage.last_log_index() == 0
            } else {
                (unfinished || promoted) && storage.last_log_index() > 0
            };
            if plan.retiring == 0
                || plan.joining == 0
                || plan.retiring == plan.joining
                || plan.retiring == config.node_id
                || (plan.joining != config.node_id
                    && !config.peers.iter().any(|p| p.id == plan.joining))
                || !storage_matches
            {
                return Err(DriverError::InvalidReplacement);
            }
        }
        committed.store(node.raft.raft_log.committed, Ordering::Release);

        let listener = TcpListener::bind(config.listen).await?;
        let (inbox_tx, inbox_rx) = mpsc::channel(4096);
        let mut tasks = vec![peer::spawn_acceptor(listener, inbox_tx)];
        let mut peers = HashMap::new();
        for peer in &config.peers {
            let (outbound_tx, outbound_rx) = mpsc::channel(config.outbound_queue.max(1));
            tasks.push(peer::spawn_dialer(
                config.node_id,
                peer.id,
                peer.address,
                outbound_rx,
            ));
            peers.insert(peer.id, outbound_tx);
        }

        Ok(Self {
            node,
            storage,
            replacement: config.replacement,
            waiting_for_snapshot,
            joint_membership: !membership.voters_outgoing.is_empty(),
            bootstrap_campaign: config.bootstrap_campaign,
            tick_interval: config.tick_interval,
            campaign_interval: config.campaign_interval,
            inbox: inbox_rx,
            peers,
            blocked_peers: HashSet::new(),
            proposals,
            committed,
            failed,
            last_tick: Instant::now(),
            last_campaign: None,
            shed_messages: 0,
            confirmed_reads: Vec::new(),
            installed_snapshot: None,
            active: false,
            counters: Arc::new(DriverCounters::default()),
            commit_trace: std::env::var_os("LIGHTFIN_TRACE_COMMIT").is_some(),
            last_commit_index: 0,
            last_commit_at: Instant::now(),
            tasks,
        })
    }

    /// Shared diagnostic counters. Clone-able so a caller that moves the driver
    /// onto its own thread can still read them.
    pub fn counters(&self) -> Arc<DriverCounters> {
        self.counters.clone()
    }

    /// One turn of the replication plane. Returns the newly committed
    /// entries, which the caller applies to its engine (followers and a
    /// catching-up leader; a live leader already applied them at propose
    /// time and `apply_committed` skips them).
    pub async fn poll(&mut self) -> Result<Vec<CommittedEntry>, DriverError> {
        let poll_start = Instant::now();
        self.counters.polls.fetch_add(1, Ordering::Relaxed);
        while self.last_tick.elapsed() >= self.tick_interval {
            self.node.tick();
            self.last_tick += self.tick_interval;
        }

        // Bootstrap accelerator only: campaign while the cluster is still
        // leaderless (no self- or peer-leadership yet). Once any leader
        // exists this stops, so it never competes with an ordinary election
        // or a failover - those run entirely off the randomized timeout.
        if self.bootstrap_campaign
            && self.node.raft.state == StateRole::Follower
            && self.node.raft.promotable()
            && self.node.raft.leader_id == 0
            && self
                .last_campaign
                .is_none_or(|at| at.elapsed() >= self.campaign_interval)
        {
            // Best-effort: a rejected campaign (already voted this term, say)
            // just falls back to the election timeout.
            let _ = self.node.campaign();
            self.last_campaign = Some(Instant::now());
        }

        while let Ok(message) = self.inbox.try_recv() {
            if self.blocked_peers.contains(&message.from) {
                continue;
            }
            let kind = message.get_msg_type();
            if self.waiting_for_snapshot
                && kind == MessageType::MsgSnapshot
                && !message
                    .get_snapshot()
                    .get_metadata()
                    .get_conf_state()
                    .learners
                    .contains(&self.node.raft.id)
            {
                // Empty storage can join only as a learner. A snapshot for
                // an existing voter cannot bootstrap that voter's identity.
                continue;
            }
            if kind == MessageType::MsgPropose
                || (!self.node.raft.promotable()
                    && matches!(
                        kind,
                        MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
                    ))
                || (self.waiting_for_snapshot
                    && kind == MessageType::MsgAppend
                    && message.index == 0)
            {
                // A fresh learner has no genesis membership. It rejects log
                // probes above index zero normally, but needs a checkpoint
                // with membership before accepting any actual suffix.
                continue;
            }
            self.counters.msgs_stepped.fetch_add(1, Ordering::Relaxed);
            // Step errors (stale terms, unknown conf) are protocol noise,
            // not process faults.
            if let Err(error) = self.node.step(message) {
                tracing::debug!(%error, "raft rejected a peer message");
            }
        }

        // Proposals drain only under an established leadership: earlier, the
        // engine does not exist yet (the embedder awaits `leader_ready`
        // before opening it), and proposing as a non-leader would drop
        // records the engine already applied speculatively.
        if self.node.raft.state == StateRole::Leader {
            // Everything queued is proposed as one multi-entry `MsgPropose`
            // (exactly what `RawNode::propose` steps, one entry at a time):
            // raft broadcasts one append per follower per batch instead of
            // one per entry. Raft assigns the batch dense indexes from
            // `last_index + 1`, so each proposal's sequence is checked first.
            let mut next_index = self.node.raft.raft_log.last_index() + 1;
            let mut entries = Vec::new();
            while let Ok(proposal) = self.proposals.try_recv() {
                if proposal.sequence != next_index {
                    self.fail();
                    return Err(DriverError::ProposalDiverged {
                        expected: proposal.sequence,
                        assigned: next_index,
                    });
                }
                entries.push(Entry {
                    data: proposal.payload.to_vec(),
                    ..Default::default()
                });
                next_index += 1;
            }
            if !entries.is_empty() {
                let proposed = entries.len() as u64;
                let mut message = Message {
                    from: self.node.raft.id,
                    ..Default::default()
                };
                message.set_msg_type(MessageType::MsgPropose);
                message.set_entries(entries);
                if let Err(error) = self.node.step(message) {
                    self.fail();
                    return Err(error.into());
                }
                let assigned = self.node.raft.raft_log.last_index();
                if assigned != next_index - 1 {
                    self.fail();
                    return Err(DriverError::ProposalDiverged {
                        expected: next_index - 1,
                        assigned,
                    });
                }
                self.counters
                    .proposals
                    .fetch_add(proposed, Ordering::Relaxed);
            }
        } else {
            // A deposed leader may have proposals queued by an engine that has
            // not yet been torn down. They were numbered against a log suffix
            // this node no longer owns, so discard them: the next leadership
            // term rebuilds its engine and starts numbering from a clean
            // channel.
            while self.proposals.try_recv().is_ok() {}
        }

        if self.replacement.is_some() || self.joint_membership {
            self.propose_membership_change()?;
        }

        let mut committed_entries = Vec::new();
        self.active = self.node.has_ready();
        if !self.active {
            self.counters
                .poll_nanos
                .fetch_add(poll_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
            return Ok(committed_entries);
        }
        self.counters.readies.fetch_add(1, Ordering::Relaxed);
        let mut ready = self.node.ready();

        // Linearizable-read confirmations: a quorum has acknowledged this
        // node's leadership at each read index. The 8-byte context is the
        // caller's token.
        for read_state in ready.take_read_states() {
            if let Ok(token) = read_state.request_ctx.as_slice().try_into() {
                self.confirmed_reads
                    .push((u64::from_le_bytes(token), read_state.index));
            }
        }

        // Leader appends and probes may go out immediately; commitment
        // still requires quorum fsyncs, so this never widens visibility.
        self.dispatch(ready.take_messages());

        // A snapshot arrives when this node fell behind the leader's
        // compacted log: install it (resetting the WAL to its boundary)
        // before the streamed suffix appends on top. Persist it ahead of the
        // entries and hard state, exactly the order raft requires.
        if !ready.snapshot().is_empty() {
            let snapshot = ready.snapshot().clone();
            if let Err(error) = self.storage.install_snapshot(&snapshot).await {
                self.fail();
                return Err(error.into());
            }
            self.installed_snapshot = Some(snapshot.get_metadata().index);
            self.waiting_for_snapshot = false;
            self.joint_membership = !snapshot
                .get_metadata()
                .get_conf_state()
                .voters_outgoing
                .is_empty();
        }

        // Persistence obligations, in raft's required order: entries reach
        // the group-fsynced WAL and the hard state its file before any
        // message that acknowledges them is sent.
        let append_start = Instant::now();
        // raft marks entries stable from its own record of the ready, so the
        // payloads can move into the WAL.
        let entries = ready.take_entries();
        let appended = entries.len() as u64;
        if let Err(error) = self.storage.append(entries).await {
            self.fail();
            return Err(error.into());
        }
        if appended > 0 {
            self.counters
                .append_entries
                .fetch_add(appended, Ordering::Relaxed);
            self.counters
                .append_nanos
                .fetch_add(append_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        if let Some(hard_state) = ready.hs() {
            let hard_state = hard_state.clone();
            if let Err(error) = self.storage.set_hard_state(&hard_state) {
                self.fail();
                return Err(error.into());
            }
        }
        self.apply_committed(ready.take_committed_entries(), &mut committed_entries)?;
        self.dispatch(ready.take_persisted_messages());

        let mut light = self.node.advance(ready);
        if let Some(commit) = light.commit_index() {
            // Record the advanced commit as the restart replay hint (persisted
            // lazily); entries below it are already durable (their append
            // completed before this advance).
            let hard_state = raft::prelude::HardState {
                term: self.node.raft.term,
                vote: self.node.raft.vote,
                commit,
            };
            if let Err(error) = self.storage.set_hard_state(&hard_state) {
                self.fail();
                return Err(error.into());
            }
        }
        self.apply_committed(light.take_committed_entries(), &mut committed_entries)?;
        self.dispatch(light.take_messages());
        self.node.advance_apply();
        if self.node.raft.state == StateRole::Leader && !self.node.raft.promotable() {
            // raft-rs leaves role changes to the application when a leader
            // loses its vote in a committed configuration.
            self.node.raft.become_follower(self.node.raft.term, 0);
        }

        let commit_now = self.node.raft.raft_log.committed;
        self.committed.fetch_max(commit_now, Ordering::Release);
        if self.commit_trace && commit_now > self.last_commit_index {
            let now = Instant::now();
            let gap = now.duration_since(self.last_commit_at);
            eprintln!(
                "COMMITGAP node={} gap_us={} advanced={} to={} leader={}",
                self.node.raft.id,
                gap.as_micros(),
                commit_now - self.last_commit_index,
                commit_now,
                self.node.raft.state == StateRole::Leader,
            );
            self.last_commit_index = commit_now;
            self.last_commit_at = now;
        }
        self.counters
            .committed
            .fetch_add(committed_entries.len() as u64, Ordering::Relaxed);
        self.counters
            .poll_nanos
            .fetch_add(poll_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        Ok(committed_entries)
    }

    /// True once this node leads and its current-term no-op barrier is
    /// committed: every earlier-term entry is committed, so an engine
    /// opened now (replaying through the commit index) starts from a
    /// complete prefix and may assign the next log index itself.
    pub fn leader_ready(&self) -> bool {
        self.node.raft.state == StateRole::Leader
            && self.node.raft.raft_log.committed == self.node.raft.raft_log.last_index()
            && !self.joint_membership
            && self
                .replacement
                .is_none_or(|plan| self.node.raft.prs().conf().voters().contains(plan.joining))
    }

    pub fn is_leader(&self) -> bool {
        self.node.raft.state == StateRole::Leader
    }

    /// Whether the last [`Self::poll`] had raft work, for the caller's idle
    /// strategy.
    pub fn was_active(&self) -> bool {
        self.active
    }

    pub fn term(&self) -> u64 {
        self.node.raft.term
    }

    pub fn leader_id(&self) -> u64 {
        self.node.raft.leader_id
    }

    pub fn commit_index(&self) -> u64 {
        self.node.raft.raft_log.committed
    }

    /// Requests a linearizable-read confirmation, tagged with `token`. A
    /// confirmation is a quorum round trip proving this node still leads, so a
    /// partitioned or deposed leader can never confirm one and thus never
    /// serves a stale committed read. A no-op off the leader; the caller
    /// redirects instead. The confirmation surfaces from
    /// [`Self::take_confirmed_reads`] in a later poll.
    pub fn request_read_index(&mut self, token: u64) {
        if self.node.raft.state == StateRole::Leader {
            self.node.read_index(token.to_le_bytes().to_vec());
        }
    }

    /// Drains the read indices confirmed since the last call as
    /// `(token, read_index)`. The caller serves each read once its applied
    /// index reaches `read_index` and it still leads.
    pub fn take_confirmed_reads(&mut self) -> Vec<(u64, u64)> {
        std::mem::take(&mut self.confirmed_reads)
    }

    /// The index of a snapshot installed during the last poll, if one arrived.
    /// A lagging replica was fast-forwarded past its compacted log; the caller
    /// rebuilds its engine from the freshly installed snapshot on disk, then
    /// resumes applying the streamed suffix.
    pub fn take_installed_snapshot(&mut self) -> Option<u64> {
        self.installed_snapshot.take()
    }

    pub fn last_index(&self) -> u64 {
        self.node.raft.raft_log.last_index()
    }

    /// Outbound raft messages dropped because a peer's bounded queue was
    /// full (or its task gone). Raft retransmits; this is a saturation
    /// metric, not an error count.
    pub fn shed_messages(&self) -> u64 {
        self.shed_messages
    }

    /// Enables or cuts this node's link to `peer_id` in both directions.
    ///
    /// Raft treats the dropped messages exactly like a real network
    /// partition and retransmits after the link heals. This is primarily a
    /// deterministic torture-test control, but deliberately lives at the
    /// driver boundary so tests exercise the real TCP queues and poll loop.
    #[doc(hidden)]
    pub fn set_peer_reachable(&mut self, peer_id: u64, reachable: bool) {
        if reachable {
            self.blocked_peers.remove(&peer_id);
        } else {
            self.blocked_peers.insert(peer_id);
        }
    }

    /// Snapshots committed engine state at `applied` and compacts the log
    /// through it. `applied` must not exceed the commit index, so no
    /// speculative or uncommitted state can be covered; the commit index may
    /// have moved past it since the caller serialized.
    pub async fn checkpoint(
        &mut self,
        applied: u64,
        state_bytes: &[u8],
    ) -> Result<u64, DriverError> {
        let commit = self.node.raft.raft_log.committed;
        if applied > commit {
            return Err(DriverError::NotQuiesced { applied, commit });
        }
        if applied == 0 || applied <= self.storage.first_index()?.saturating_sub(1) {
            return Ok(applied);
        }
        let term = self.storage.term(applied)?;
        self.storage
            .install_checkpoint(applied, term, state_bytes)
            .await?;
        Ok(applied)
    }

    /// Stops the peer tasks. Every safety obligation was persisted inside
    /// `poll`; only the deferred commit hint is flushed here.
    pub async fn shutdown(mut self) {
        if let Err(error) = self.storage.flush_hard_state() {
            tracing::warn!(%error, "flushing the commit hint at shutdown failed");
        }
        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
    }

    fn fail(&mut self) {
        self.failed.store(1, Ordering::Release);
    }

    fn propose_membership_change(&mut self) -> Result<(), DriverError> {
        let raft = &self.node.raft;
        if raft.state != StateRole::Leader
            || raft.has_pending_conf()
            || raft.raft_log.committed != raft.raft_log.last_index()
        {
            return Ok(());
        }
        let tracker = raft.prs();
        let voters = tracker.conf().voters();
        let change = if self.joint_membership {
            // Leaving joint consensus is an explicit proposal so any new
            // leader can resume the transition after a restart or election.
            ConfChangeV2::default()
        } else if let Some(plan) = self.replacement {
            if voters.contains(plan.joining) {
                return Ok(());
            }
            match tracker.get(plan.joining) {
                None => ConfChangeV2 {
                    changes: vec![membership_change(
                        plan.joining,
                        ConfChangeType::AddLearnerNode,
                    )],
                    ..Default::default()
                },
                Some(progress) if progress.matched == raft.raft_log.last_index() => ConfChangeV2 {
                    transition: ConfChangeTransition::Explicit.into(),
                    changes: vec![
                        membership_change(plan.joining, ConfChangeType::AddNode),
                        membership_change(plan.retiring, ConfChangeType::RemoveNode),
                    ],
                    ..Default::default()
                },
                Some(_) => return Ok(()),
            }
        } else {
            return Ok(());
        };
        self.node.propose_conf_change(Vec::new(), change)?;
        Ok(())
    }

    fn apply_committed(
        &mut self,
        entries: Vec<Entry>,
        out: &mut Vec<CommittedEntry>,
    ) -> Result<(), DriverError> {
        for entry in entries {
            let index = entry.index;
            let payload = if entry.entry_type() == EntryType::EntryConfChangeV2 {
                let change =
                    ConfChangeV2::decode(entry.data.as_slice()).map_err(ConsensusError::from)?;
                // The restart path reconstructs membership from the WAL's
                // committed prefix, so make this index durable before it can
                // change who votes, sends messages, or forms a quorum.
                self.storage.flush_hard_state()?;
                let membership = self.node.apply_conf_change(&change)?;
                tracing::info!(index, ?membership, "committed Raft membership");
                self.joint_membership = !membership.voters_outgoing.is_empty();
                self.storage.record_membership(index, membership);
                Vec::new()
            } else {
                entry.data
            };
            out.push(CommittedEntry { index, payload });
        }
        Ok(())
    }

    fn dispatch(&mut self, messages: Vec<Message>) {
        for message in messages {
            if self.blocked_peers.contains(&message.to) {
                self.shed_messages += 1;
                continue;
            }
            let Some(outbound) = self.peers.get(&message.to) else {
                self.shed_messages += 1;
                continue;
            };
            if outbound.try_send(message).is_err() {
                self.shed_messages += 1;
            } else {
                self.counters.msgs_sent.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

fn membership_change(node_id: u64, change_type: ConfChangeType) -> ConfChangeSingle {
    ConfChangeSingle {
        node_id,
        change_type: change_type.into(),
    }
}
