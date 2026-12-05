//! Trusted UDP ingress for the Lightfin engine.
//!
//! The server is deliberately a polling component instead of an async task:
//! a deployment owns its thread, CPU affinity, idle strategy, and shutdown
//! policy. [`UdpServer::poll`] drains a bounded receive batch, submits each
//! in-order command to the single engine writer, and emits responses whose
//! WAL sequence is committed. All per-command storage is preallocated.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};

use engine::{
    AccountId, AssetId, CancelOrder, ClearingMode, Command, CommandId, CommittedBalance,
    Disposition, Engine, EngineError, Funding, Market, MarketChange, MarketId, MarketStatus,
    OrderId, OrderType, Outcome, PlaceOrder, ReadError, Rejection, Side, TimeInForce, VenueId,
};
use lightfin_protocol as wire;
use thiserror::Error;

mod feed_batch;
mod gateway_access;
mod market_data;
mod private_data;
mod replay;
pub mod udp;

pub use market_data::{
    MarketDataCounters, MarketDataPublisher, PublishError, PublishResult, visit_public_events,
};
pub use private_data::{
    PrivateDataCounters, PrivateDataPublisher, PrivatePublishError, PrivatePublishResult,
    visit_private_events,
};
pub use replay::{
    PrivateRecoveryEvent, RecoveryCursor, RecoveryEvent, ReplayBatch, ReplayError, ReplayResult,
    replay_private_batch, replay_private_events, replay_public_batch, replay_public_events,
};

use gateway_access::GatewayAccess;

const RECEIVE_BUFFER_LEN: usize = wire::MAX_PACKED_DATAGRAM_LEN + 1;

#[derive(Debug, Clone, Copy)]
pub struct UdpServerConfig {
    /// Maximum responses retained while their records await commitment.
    pub pending_capacity: usize,
    /// Maximum datagrams accepted in one poll before commitment is checked.
    pub receive_batch: usize,
    /// Minimum kernel send and receive buffer for the command socket. Acks
    /// release in bursts as the commit watermark advances (up to
    /// `pending_capacity` at once); a send buffer that cannot hold a burst
    /// drops acks and costs venues a retransmit timeout. Larger system
    /// defaults are kept; the kernel caps requests at `wmem_max`/`rmem_max`.
    pub socket_buffer_bytes: usize,
}

impl Default for UdpServerConfig {
    fn default() -> Self {
        Self {
            pending_capacity: 16_384,
            receive_batch: 256,
            socket_buffer_bytes: 32 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportCounters {
    pub datagrams_received: u64,
    pub malformed_datagrams: u64,
    pub oversized_datagrams: u64,
    pub unauthorized_requests: u64,
    pub commands_submitted: u64,
    pub duplicate_commands: u64,
    pub gaps_rejected: u64,
    pub responses_sent: u64,
    pub responses_dropped: u64,
    pub pending_full: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollResult {
    pub received: usize,
    pub sent: usize,
    pub pending: usize,
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("UDP I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("pending capacity must be non-zero")]
    ZeroPendingCapacity,
    #[error("receive batch must be non-zero")]
    ZeroReceiveBatch,
}

struct PendingResponse {
    wal_sequence: u64,
    destination: SocketAddr,
    len: usize,
    bytes: [u8; wire::MAX_RESPONSE_FRAME_LEN],
    record: Option<engine::record::Record>,
}

/// An outgoing datagram packing acknowledgements for one destination.
#[derive(Clone)]
struct PackedDatagram {
    destination: SocketAddr,
    frames: usize,
    len: usize,
    bytes: [u8; wire::MAX_PACKED_DATAGRAM_LEN],
}

/// A committed read awaiting linearizable confirmation. Under replication a
/// balance read is not answered from local state alone: the server loop hands
/// its `token` to the consensus driver, which confirms via a quorum round trip
/// that this node still leads, and only then is the read served - so a deposed
/// or partitioned leader cannot answer with stale state.
struct PendingRead {
    token: u64,
    /// Set once the driver returns to `false` after submitting to raft.
    submitted: bool,
    /// Set once the driver confirms the read index for this token.
    confirmed: bool,
    destination: SocketAddr,
    venue_id: u32,
    sequence: u64,
    account: AccountId,
    asset: AssetId,
}

/// One trusted UDP endpoint driving one single-writer engine.
pub struct UdpServer {
    socket: UdpSocket,
    engine: Engine,
    gateway_access: GatewayAccess,
    config: UdpServerConfig,
    pending: Vec<PendingResponse>,
    receive: udp::RecvBatch,
    acks: udp::SendBatch,
    packed: Box<[PackedDatagram]>,
    send_buffer: [u8; wire::MAX_RESPONSE_FRAME_LEN],
    counters: TransportCounters,
    market_data: Option<MarketDataPublisher>,
    private_data: Option<PrivateDataPublisher>,
    /// Whether this node may serve commands. Single-instance is always true;
    /// under replication only the leader serves, and the value tracks the
    /// consensus role so a deposed leader stops accepting order entry the
    /// instant it loses leadership.
    is_leader: bool,
    /// Consensus term of this node (zero single-instance). Reported in health
    /// and `NotLeader` so a venue can tell a stale redirect from a fresh one.
    term: u64,
    /// Node id of the current leader, or zero if unknown. Reported in health
    /// for leader discovery.
    leader_id: u64,
    /// Command-plane address of the current leader, if known, for `NotLeader`
    /// redirection.
    leader_addr: Option<SocketAddr>,
    /// Whether committed reads must be confirmed by a consensus ReadIndex
    /// before being served. Off single-instance (a local durable read is
    /// already linearizable); on under replication.
    confirm_reads: bool,
    next_read_token: u64,
    pending_reads: Vec<PendingRead>,
    /// While set, a leader's poll only flushes; new datagrams wait in the
    /// socket buffer.
    intake_paused: bool,
}

impl UdpServer {
    pub fn bind(
        address: impl ToSocketAddrs,
        engine: Engine,
        config: UdpServerConfig,
    ) -> Result<Self, TransportError> {
        Self::from_socket(UdpSocket::bind(address)?, engine, config)
    }

    pub fn from_socket(
        socket: UdpSocket,
        engine: Engine,
        config: UdpServerConfig,
    ) -> Result<Self, TransportError> {
        if config.pending_capacity == 0 {
            return Err(TransportError::ZeroPendingCapacity);
        }
        if config.receive_batch == 0 {
            return Err(TransportError::ZeroReceiveBatch);
        }
        socket.set_nonblocking(true)?;
        // Best effort: some kernels (macOS) refuse rather than cap oversized
        // requests, and a smaller buffer only costs retransmits.
        let buffers = socket2::SockRef::from(&socket);
        if buffers.send_buffer_size()? < config.socket_buffer_bytes {
            let _ = buffers.set_send_buffer_size(config.socket_buffer_bytes);
        }
        if buffers.recv_buffer_size()? < config.socket_buffer_bytes {
            let _ = buffers.set_recv_buffer_size(config.socket_buffer_bytes);
        }
        Ok(Self {
            socket,
            gateway_access: GatewayAccess::new(&engine.venue().gateways),
            engine,
            config,
            pending: Vec::with_capacity(config.pending_capacity),
            receive: udp::RecvBatch::new(RECEIVE_BUFFER_LEN),
            acks: udp::SendBatch::new(),
            packed: vec![
                PackedDatagram {
                    destination: udp::UNSPECIFIED,
                    frames: 0,
                    len: 0,
                    bytes: [0; wire::MAX_PACKED_DATAGRAM_LEN],
                };
                udp::BATCH
            ]
            .into_boxed_slice(),
            send_buffer: [0; wire::MAX_RESPONSE_FRAME_LEN],
            counters: TransportCounters::default(),
            market_data: None,
            private_data: None,
            is_leader: true,
            term: 0,
            leader_id: 0,
            leader_addr: None,
            confirm_reads: false,
            next_read_token: 1,
            pending_reads: Vec::new(),
            intake_paused: false,
        })
    }

    pub fn with_market_data(mut self, publisher: MarketDataPublisher) -> Self {
        self.market_data = Some(publisher);
        self
    }

    pub fn with_private_data(mut self, publisher: PrivateDataPublisher) -> Self {
        self.private_data = Some(publisher);
        self
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    pub fn engine_mut(&mut self) -> &mut Engine {
        &mut self.engine
    }

    pub fn is_leader(&self) -> bool {
        self.is_leader
    }

    /// Sets whether this node serves commands, without changing the redirect
    /// hints. Losing leadership drops any acknowledgements still queued against
    /// the old term's commit watermark: a deposed leader cannot honor them, and
    /// the venue's retry replays the durable outcome on the new leader (or is
    /// processed fresh if it never committed). Feed publication follows the
    /// same watermark, so nothing is emitted for records the old leader never
    /// committed.
    pub fn set_leader(&mut self, is_leader: bool) {
        self.set_leadership(is_leader, self.term, self.leader_id, self.leader_addr);
    }

    /// Publishes the full consensus view the command plane needs: whether this
    /// node leads, its term, and where the current leader is - so a non-leader
    /// can answer health and redirect commands with `NotLeader`.
    pub fn set_leadership(
        &mut self,
        is_leader: bool,
        term: u64,
        leader_id: u64,
        leader_addr: Option<SocketAddr>,
    ) {
        let lost_leadership = !is_leader && self.is_leader;
        self.is_leader = is_leader;
        self.term = term;
        self.leader_id = leader_id;
        self.leader_addr = leader_addr;
        if lost_leadership {
            self.pending.clear();
            // Redirect in-flight reads to wherever leadership went (using the
            // freshly set term/leader) instead of leaving venues to time out.
            self.redirect_pending_reads();
        }
    }

    /// Stops (or resumes) taking new commands while acknowledgements keep
    /// flushing, so a replicated leader's speculative state can drain to the
    /// commit index for a checkpoint. Followers keep redirecting regardless.
    pub fn set_intake_paused(&mut self, paused: bool) {
        self.intake_paused = paused;
    }

    /// Turns on ReadIndex confirmation for committed reads (replicated mode).
    pub fn set_confirm_reads(&mut self, confirm_reads: bool) {
        self.confirm_reads = confirm_reads;
    }

    /// Tokens for reads that still need a ReadIndex submitted to the consensus
    /// driver. The server loop hands each to `ReplicaDriver::request_read_index`.
    pub fn take_unsubmitted_read_tokens(&mut self) -> Vec<u64> {
        let mut tokens = Vec::new();
        for read in &mut self.pending_reads {
            if !read.submitted {
                read.submitted = true;
                tokens.push(read.token);
            }
        }
        tokens
    }

    /// Records a driver ReadIndex confirmation for `token`. The read is served
    /// by a later poll, once the engine is quiesced at or beyond the read
    /// index (`committed_balance` succeeds).
    pub fn confirm_read(&mut self, token: u64, _read_index: u64) {
        if let Some(read) = self
            .pending_reads
            .iter_mut()
            .find(|read| read.token == token)
        {
            read.confirmed = true;
        }
    }

    /// Answers every in-flight read with `NotLeader`; used when leadership is
    /// lost so a venue retries at the new leader instead of timing out.
    fn redirect_pending_reads(&mut self) {
        let reads = std::mem::take(&mut self.pending_reads);
        for read in reads {
            let _ = self.send_immediate(
                read.destination,
                wire::Frame {
                    venue_id: read.venue_id,
                    sequence: read.sequence,
                    message: wire::Response::NotLeader {
                        term: self.term,
                        leader: self.leader_addr,
                    },
                },
            );
        }
    }

    /// Retunes both feeds to `stream_epoch`, restarting their packet
    /// sequences so consumers recover from their cursors. Under replication the
    /// epoch is the raft term, set when this node becomes leader. A no-op when unchanged.
    pub fn set_stream_epoch(&mut self, stream_epoch: u64) {
        if let Some(publisher) = &mut self.market_data {
            publisher.set_stream_epoch(stream_epoch);
        }
        if let Some(publisher) = &mut self.private_data {
            publisher.set_stream_epoch(stream_epoch);
        }
    }

    /// Replaces the engine on a role change - a promoted follower installs a
    /// fresh leader engine numbering the next log index; a deposed leader
    /// installs a follower engine rebuilt from the committed prefix. Any
    /// pending acknowledgements belong to the old engine and are dropped.
    /// Gateway grants are fixed for the lifetime of the command socket.
    pub fn swap_engine(&mut self, engine: Engine) {
        self.pending.clear();
        self.engine = engine;
    }

    /// Applies a committed record fed by the consensus driver (see
    /// `docs/replication.md`). A replicated leader embeds its engine in
    /// this server, so the driver's committed stream lands here; entries
    /// the leader already applied speculatively are skipped inside.
    pub fn apply_committed(&mut self, sequence: u64, payload: &[u8]) -> Result<(), EngineError> {
        self.engine.apply_committed(sequence, payload)
    }

    /// Waits for all submitted commands to become durable, snapshots the
    /// engine at that boundary, and reclaims covered WAL segments.
    ///
    /// Pending acknowledgements and feed events remain queued and are sent
    /// by the next [`Self::poll`]. Keeping mutation behind this method avoids
    /// letting an embedding process submit commands around the transport's
    /// durability and publication ordering.
    pub async fn checkpoint(&mut self) -> Result<u64, EngineError> {
        self.engine.checkpoint().await
    }

    pub fn counters(&self) -> TransportCounters {
        self.counters
    }

    /// Drains one bounded batch and flushes every newly committed response.
    ///
    /// `now_millis` is read once by the embedding process and used for every
    /// place command in this batch. It becomes the durable execution time.
    pub fn poll(&mut self, now_millis: u64) -> Result<PollResult, TransportError> {
        let sent_before = self.counters.responses_sent;
        if self.is_leader {
            self.flush_committed()?;
            self.flush_confirmed_reads()?;
        }
        let mut received = 0;
        let accepting = !self.is_leader || !self.intake_paused;
        while accepting && received < self.config.receive_batch {
            let batch = self
                .receive
                .recv(&self.socket, self.config.receive_batch - received)?;
            if batch == 0 {
                break;
            }
            for index in 0..batch {
                received += 1;
                self.counters.datagrams_received += 1;
                let mut offset = 0;
                while let Some((frame, source)) = self.next_frame(index, &mut offset) {
                    match frame {
                        Ok(frame) => self.handle_frame(frame, source, now_millis)?,
                        // Without a valid frame there is no trustworthy
                        // destination identity or request sequence to
                        // echo. The venue times out and retransmits;
                        // malformed input never reaches the engine.
                        Err(_) => self.counters.malformed_datagrams += 1,
                    }
                }
            }
        }
        if self.is_leader {
            self.flush_committed()?;
        }
        Ok(PollResult {
            received,
            sent: (self.counters.responses_sent - sent_before) as usize,
            pending: self.pending.len(),
        })
    }

    /// Builds the operational health snapshot, merging engine health with the
    /// consensus view (role, term, leader) the command plane holds.
    fn engine_health(&self) -> wire::EngineHealth {
        let health = self.engine.health();
        wire::EngineHealth {
            ready: health.ready,
            poisoned: health.poisoned_sequence.is_some(),
            is_leader: self.is_leader,
            poisoned_sequence: health.poisoned_sequence.unwrap_or(0),
            applied_through: health.applied_through,
            committed_through: health.committed_through,
            durable_through: health.durable_through,
            wal_write_failures: health.wal_write_failures,
            wal_queue_rejections: health.wal_queue_rejections,
            wal_flushes: health.wal_flushes,
            term: self.term,
            leader_id: self.leader_id,
        }
    }

    /// Decodes the next request frame packed in received datagram `index`,
    /// advancing `offset` past it. Decoding to an owned frame ends the
    /// receive buffer's borrow, so dispatch needs no datagram copy. Returns
    /// `None` once the datagram is exhausted. An oversized datagram is
    /// counted and skipped whole; a frame that cannot be delimited yields one
    /// error and ends the datagram.
    fn next_frame(
        &mut self,
        index: usize,
        offset: &mut usize,
    ) -> Option<(
        Result<wire::Frame<wire::Request>, wire::CodecError>,
        SocketAddr,
    )> {
        let (datagram, source) = self.receive.get(index);
        if *offset >= datagram.len() {
            return None;
        }
        if datagram.len() > wire::MAX_PACKED_DATAGRAM_LEN {
            self.counters.oversized_datagrams += 1;
            *offset = datagram.len();
            return None;
        }
        let rest = &datagram[*offset..];
        let frame = match wire::frame_len(rest) {
            Ok(len) => {
                *offset += len;
                wire::decode_request(&rest[..len])
            }
            Err(error) => {
                *offset = datagram.len();
                Err(error)
            }
        };
        Some((frame, source))
    }

    fn handle_frame(
        &mut self,
        frame: wire::Frame<wire::Request>,
        source: SocketAddr,
        now_millis: u64,
    ) -> Result<(), TransportError> {
        if matches!(frame.message, wire::Request::Health) {
            let health = self.engine_health();
            return self.send_immediate(
                source,
                wire::Frame {
                    venue_id: frame.venue_id,
                    sequence: frame.sequence,
                    message: wire::Response::Health(health),
                },
            );
        }

        if !matches!(frame.message, wire::Request::Balance(_))
            && (frame.venue_id == 0 || frame.sequence == 0)
        {
            return self.protocol_error(source, &frame, wire::ProtocolErrorCode::InvalidField);
        }
        if !self.gateway_access.allows(&frame, source.ip()) {
            self.counters.unauthorized_requests += 1;
            return self.protocol_error(source, &frame, wire::ProtocolErrorCode::Unauthorized);
        }
        if !self.is_leader {
            return self.send_immediate(
                source,
                wire::Frame {
                    venue_id: frame.venue_id,
                    sequence: frame.sequence,
                    message: wire::Response::NotLeader {
                        term: self.term,
                        leader: self.leader_addr,
                    },
                },
            );
        }

        if let wire::Request::Balance(query) = frame.message {
            let account = AccountId(query.account_id);
            let asset = AssetId(query.asset_id);
            if self.confirm_reads {
                // Under replication a committed read is served only after a
                // ReadIndex confirms this node still leads. Queue it; the
                // server loop submits the token and a later poll answers.
                if self.pending_reads.len() >= self.config.pending_capacity {
                    return self.protocol_error(
                        source,
                        &frame,
                        wire::ProtocolErrorCode::EngineUnavailable,
                    );
                }
                let token = self.next_read_token;
                self.next_read_token = self.next_read_token.wrapping_add(1);
                self.pending_reads.push(PendingRead {
                    token,
                    submitted: false,
                    confirmed: false,
                    destination: source,
                    venue_id: frame.venue_id,
                    sequence: frame.sequence,
                    account,
                    asset,
                });
                return Ok(());
            }
            return match self.engine.committed_balance(account, asset) {
                Ok(balance) => self.send_immediate(
                    source,
                    balance_frame(frame.venue_id, frame.sequence, balance),
                ),
                Err(_) => {
                    self.protocol_error(source, &frame, wire::ProtocolErrorCode::EngineUnavailable)
                }
            };
        }

        let venue = VenueId(frame.venue_id);
        let expected = self.engine.next_sequence(venue);
        if frame.sequence > expected {
            self.counters.gaps_rejected += 1;
            return self.send_immediate(
                source,
                wire::Frame {
                    venue_id: frame.venue_id,
                    sequence: frame.sequence,
                    message: wire::Response::NotApplied {
                        expected_sequence: expected,
                    },
                },
            );
        }

        if frame.sequence < expected {
            return self.replay_duplicate(source, frame, venue);
        }

        if self.pending.len() == self.config.pending_capacity {
            self.counters.pending_full += 1;
            return self.protocol_error(source, &frame, wire::ProtocolErrorCode::EngineUnavailable);
        }

        let command = match to_engine_command(&frame) {
            Ok(command) => command,
            Err(error) => return self.protocol_error(source, &frame, error),
        };
        match self.engine.submit(command, now_millis) {
            Ok(mut commit) => {
                self.counters.commands_submitted += 1;
                let record = commit.take_record();
                let response = committed_response(
                    frame.venue_id,
                    frame.sequence,
                    commit.sequence,
                    commit.outcome,
                );
                self.queue_or_send(source, response, record)
            }
            Err(EngineError::CommandExpired(_)) => {
                self.protocol_error(source, &frame, wire::ProtocolErrorCode::OutcomeExpired)
            }
            Err(_) => {
                self.protocol_error(source, &frame, wire::ProtocolErrorCode::EngineUnavailable)
            }
        }
    }

    fn replay_duplicate(
        &mut self,
        source: SocketAddr,
        frame: wire::Frame<wire::Request>,
        venue: VenueId,
    ) -> Result<(), TransportError> {
        match self
            .engine
            .state()
            .lookup(CommandId::new(venue, frame.sequence))
        {
            engine::Lookup::Known {
                outcome,
                wal_sequence,
            } => {
                self.counters.duplicate_commands += 1;
                self.queue_or_send(
                    source,
                    committed_response(frame.venue_id, frame.sequence, wal_sequence, outcome),
                    None,
                )
            }
            engine::Lookup::Expired => {
                self.protocol_error(source, &frame, wire::ProtocolErrorCode::OutcomeExpired)
            }
            engine::Lookup::Fresh => self.send_immediate(
                source,
                wire::Frame {
                    venue_id: frame.venue_id,
                    sequence: frame.sequence,
                    message: wire::Response::NotApplied {
                        expected_sequence: self.engine.next_sequence(venue),
                    },
                },
            ),
        }
    }

    fn queue_or_send(
        &mut self,
        destination: SocketAddr,
        frame: wire::Frame<wire::Response>,
        record: Option<engine::record::Record>,
    ) -> Result<(), TransportError> {
        let wire::Response::Committed { wal_sequence, .. } = frame.message else {
            return self.send_immediate(destination, frame);
        };
        // The immediate path also requires an empty pending queue: a
        // non-empty queue holds earlier records that have not been published
        // yet, and publishing this one first would put the market and private
        // feeds out of WAL order with no packet gap for consumers to detect.
        if self.pending.is_empty() && wal_sequence <= self.engine.commit_sequence() {
            self.publish_record(wal_sequence, record.as_ref());
            return self.send_immediate(destination, frame);
        }
        if self.pending.len() == self.config.pending_capacity {
            self.counters.pending_full += 1;
            // The durable outcome remains recoverable through an identical
            // venue retry, so dropping this acknowledgement is safe.
            self.counters.responses_dropped += 1;
            return Ok(());
        }
        let mut pending = PendingResponse {
            wal_sequence,
            destination,
            len: 0,
            bytes: [0; wire::MAX_RESPONSE_FRAME_LEN],
            record,
        };
        pending.len = wire::encode_response(&frame, &mut pending.bytes)
            .expect("a typed response always fits the protocol maximum");
        let index = self
            .pending
            .partition_point(|queued| queued.wal_sequence <= wal_sequence);
        self.pending.insert(index, pending);
        Ok(())
    }

    fn flush_committed(&mut self) -> Result<(), TransportError> {
        let committed = self.engine.commit_sequence();
        let ready = self
            .pending
            .partition_point(|pending| pending.wal_sequence <= committed);
        // Entries are removed only after being processed. Returning mid-drain
        // would silently discard the rest of the drained range, and with it
        // the feed publication of records that would then never be published.
        let mut result = Ok(());
        let mut processed = 0;
        while processed < ready {
            // Pack acks into at most one send batch of datagrams. Each
            // destination's acks stay in WAL order: they only ever append to
            // that destination's newest datagram, opening another when full.
            let mut open = 0;
            let mut end = processed;
            while end < ready {
                let pending = &self.pending[end];
                let frame = &pending.bytes[..pending.len];
                let newest = self.packed[..open]
                    .iter()
                    .rposition(|packed| packed.destination == pending.destination);
                let slot = match newest {
                    Some(slot)
                        if self.packed[slot].len + frame.len() <= wire::MAX_PACKED_DATAGRAM_LEN =>
                    {
                        slot
                    }
                    _ if open < self.packed.len() => {
                        let packed = &mut self.packed[open];
                        packed.destination = pending.destination;
                        packed.frames = 0;
                        packed.len = 0;
                        open += 1;
                        open - 1
                    }
                    _ => break,
                };
                let packed = &mut self.packed[slot];
                packed.bytes[packed.len..packed.len + frame.len()].copy_from_slice(frame);
                packed.len += frame.len();
                packed.frames += 1;
                end += 1;
            }
            // Feed events go out before the acknowledgements, so no venue
            // learns of a committed outcome ahead of the market.
            for pending in &self.pending[processed..end] {
                if let Some(record) = pending.record.as_ref() {
                    if let Some(publisher) = &mut self.market_data {
                        let _ = publisher.queue_record(pending.wal_sequence, record);
                    }
                    if let Some(publisher) = &mut self.private_data {
                        let _ = publisher.queue_record(pending.wal_sequence, record);
                    }
                }
            }
            if let Some(publisher) = &mut self.market_data {
                publisher.flush();
            }
            if let Some(publisher) = &mut self.private_data {
                publisher.flush();
            }
            processed = end;
            // A datagram that failed to send is dropped, not retried; its
            // outcomes stay recoverable through a venue retry.
            let mut datagrams: [(&[u8], SocketAddr); udp::BATCH] =
                [(&[], udp::UNSPECIFIED); udp::BATCH];
            let mut sent_through = 0;
            while sent_through < open {
                let batch = &self.packed[sent_through..open];
                for (slot, packed) in datagrams.iter_mut().zip(batch) {
                    *slot = (&packed.bytes[..packed.len], packed.destination);
                }
                match self.acks.send(&self.socket, &datagrams[..batch.len()]) {
                    Ok(sent) if sent > 0 => {
                        for packed in &batch[..sent] {
                            self.counters.responses_sent += packed.frames as u64;
                        }
                        sent_through += sent;
                    }
                    Err(error) if error.kind() != io::ErrorKind::WouldBlock => {
                        // This batch's events are published; drop the rest
                        // of its acks rather than republish them later.
                        for packed in batch {
                            self.counters.responses_dropped += packed.frames as u64;
                        }
                        sent_through = open;
                        result = Err(error.into());
                    }
                    _ => {
                        self.counters.responses_dropped += batch[0].frames as u64;
                        sent_through += 1;
                    }
                }
            }
            if result.is_err() {
                break;
            }
        }
        self.pending.drain(..processed);
        result
    }

    /// Answers reads whose ReadIndex the driver has confirmed. Leadership is
    /// proven; the read is served once the engine is quiesced at or beyond the
    /// read index (`committed_balance` succeeds - on a leader that holds
    /// exactly when there is no speculative gap, so the state is committed and
    /// includes the confirmed index). A confirmed read on a still-speculative
    /// leader is retained and retried on a later poll.
    fn flush_confirmed_reads(&mut self) -> Result<(), TransportError> {
        let mut index = 0;
        while index < self.pending_reads.len() {
            if !self.pending_reads[index].confirmed {
                index += 1;
                continue;
            }
            let read = &self.pending_reads[index];
            match self.engine.committed_balance(read.account, read.asset) {
                Ok(balance) => {
                    let frame = balance_frame(read.venue_id, read.sequence, balance);
                    let destination = read.destination;
                    self.pending_reads.remove(index);
                    self.send_immediate(destination, frame)?;
                }
                Err(ReadError::NotCommitted { .. }) => {
                    // Leadership is confirmed but a speculative suffix is still
                    // uncommitted; serve once the leader quiesces.
                    index += 1;
                }
                Err(_) => {
                    let read = self.pending_reads.remove(index);
                    self.send_immediate(
                        read.destination,
                        wire::Frame {
                            venue_id: read.venue_id,
                            sequence: read.sequence,
                            message: wire::Response::ProtocolError(
                                wire::ProtocolErrorCode::EngineUnavailable,
                            ),
                        },
                    )?;
                }
            }
        }
        Ok(())
    }

    fn publish_record(&mut self, wal_sequence: u64, record: Option<&engine::record::Record>) {
        if let Some(record) = record {
            if let Some(publisher) = &mut self.market_data {
                let _ = publisher.publish_record(wal_sequence, record);
            }
            if let Some(publisher) = &mut self.private_data {
                let _ = publisher.publish_record(wal_sequence, record);
            }
        }
    }

    fn protocol_error(
        &mut self,
        destination: SocketAddr,
        request: &wire::Frame<wire::Request>,
        error: wire::ProtocolErrorCode,
    ) -> Result<(), TransportError> {
        self.send_immediate(
            destination,
            wire::Frame {
                venue_id: request.venue_id,
                sequence: request.sequence,
                message: wire::Response::ProtocolError(error),
            },
        )
    }

    fn send_immediate(
        &mut self,
        destination: SocketAddr,
        frame: wire::Frame<wire::Response>,
    ) -> Result<(), TransportError> {
        let len = wire::encode_response(&frame, &mut self.send_buffer)
            .expect("a typed response always fits the protocol maximum");
        match self.socket.send_to(&self.send_buffer[..len], destination) {
            Ok(_) => self.counters.responses_sent += 1,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                self.counters.responses_dropped += 1;
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
}

fn to_engine_command(
    frame: &wire::Frame<wire::Request>,
) -> Result<Command, wire::ProtocolErrorCode> {
    let venue = VenueId(frame.venue_id);
    let cmd_id = CommandId::new(venue, frame.sequence);
    match frame.message {
        wire::Request::Place(order) => Ok(Command::Place(PlaceOrder {
            cmd_id,
            order_id: OrderId::new(venue, order.order_sequence),
            account: AccountId(order.account_id),
            market_id: MarketId(order.market_id),
            side: match order.side {
                wire::Side::Buy => Side::Buy,
                wire::Side::Sell => Side::Sell,
            },
            order_type: match order.order_type {
                wire::OrderType::Market => OrderType::Market,
                wire::OrderType::Limit => OrderType::Limit,
            },
            time_in_force: match order.time_in_force {
                wire::TimeInForce::GoodTilCancelled => TimeInForce::GoodTilCancelled,
                wire::TimeInForce::ImmediateOrCancel => TimeInForce::ImmediateOrCancel,
                wire::TimeInForce::FillOrKill => TimeInForce::FillOrKill,
            },
            price: order.price,
            quantity: order.quantity,
            post_only: order.post_only,
            self_trade_prevention: order.self_trade_prevention,
        })),
        wire::Request::Cancel(cancel) => Ok(Command::Cancel(CancelOrder {
            cmd_id,
            order_id: OrderId::new(venue, cancel.order_sequence),
            account: AccountId(cancel.account_id),
        })),
        wire::Request::Deposit(funding) | wire::Request::Withdraw(funding) => {
            let funding = Funding {
                cmd_id,
                account: AccountId(funding.account_id),
                asset: AssetId(funding.asset_id),
                amount: funding.amount,
            };
            Ok(if matches!(frame.message, wire::Request::Deposit(_)) {
                Command::Deposit(funding)
            } else {
                Command::Withdraw(funding)
            })
        }
        wire::Request::ListMarket(v) => {
            let name = |bytes: &[u8]| {
                wire::market_name(bytes)
                    .map(str::to_owned)
                    .map_err(|_| wire::ProtocolErrorCode::InvalidField)
            };
            Ok(Command::Market {
                cmd_id,
                change: MarketChange::List(Market {
                    id: MarketId(v.market_id),
                    symbol: name(&v.symbol[..])?,
                    clearing: match v.clearing {
                        wire::ClearingMode::Spot => ClearingMode::Spot,
                        wire::ClearingMode::VenueCleared => ClearingMode::VenueCleared,
                    },
                    base_asset_id: AssetId(v.base_asset_id),
                    base_asset: name(&v.base_asset[..])?,
                    quote_asset_id: AssetId(v.quote_asset_id),
                    quote_asset: name(&v.quote_asset[..])?,
                    tick_size: v.tick_size,
                    lot_size: v.lot_size,
                    min_order_size: v.min_order_size,
                    max_order_quantity: v.max_order_quantity,
                    min_price: v.min_price,
                    max_price: v.max_price,
                    max_orders: v.max_orders,
                    max_price_levels: v.max_price_levels,
                }),
            })
        }
        wire::Request::SetMarketStatus { market_id, status } => Ok(Command::Market {
            cmd_id,
            change: MarketChange::SetStatus {
                market_id: MarketId(market_id),
                status: match status {
                    wire::MarketStatus::Active => MarketStatus::Active,
                    wire::MarketStatus::Paused => MarketStatus::Paused,
                    wire::MarketStatus::Retired => MarketStatus::Retired,
                },
            },
        }),
        wire::Request::Health | wire::Request::Balance(_) => {
            Err(wire::ProtocolErrorCode::InvalidField)
        }
    }
}

fn balance_frame(
    venue_id: u32,
    sequence: u64,
    balance: CommittedBalance,
) -> wire::Frame<wire::Response> {
    wire::Frame {
        venue_id,
        sequence,
        message: wire::Response::Balance(wire::BalanceSnapshot {
            wal_sequence: balance.wal_sequence,
            account_id: balance.account.0,
            asset_id: balance.asset.0,
            available: balance.balance.available,
            reserved: balance.balance.reserved,
        }),
    }
}

fn wire_market_status(status: MarketStatus) -> wire::MarketStatus {
    match status {
        MarketStatus::Active => wire::MarketStatus::Active,
        MarketStatus::Paused => wire::MarketStatus::Paused,
        MarketStatus::Retired => wire::MarketStatus::Retired,
    }
}

fn committed_response(
    venue_id: u32,
    sequence: u64,
    wal_sequence: u64,
    outcome: Outcome,
) -> wire::Frame<wire::Response> {
    wire::Frame {
        venue_id,
        sequence,
        message: wire::Response::Committed {
            wal_sequence,
            outcome: match outcome {
                Outcome::Placed {
                    order_id,
                    filled_quantity,
                    resting_quantity,
                    disposition,
                } => wire::Outcome::Placed {
                    order_sequence: order_id.sequence,
                    filled_quantity,
                    resting_quantity,
                    disposition: wire_disposition(disposition),
                },
                Outcome::Cancelled {
                    order_id,
                    released_amount,
                } => wire::Outcome::Cancelled {
                    order_sequence: order_id.sequence,
                    released_amount,
                },
                Outcome::VenueCancelled {
                    order_id,
                    cancelled_quantity,
                } => wire::Outcome::VenueCancelled {
                    order_sequence: order_id.sequence,
                    cancelled_quantity,
                },
                Outcome::Funded { available_after } => wire::Outcome::Funded { available_after },
                Outcome::MarketChanged { market_id, status } => wire::Outcome::MarketChanged {
                    market_id: market_id.0,
                    status: wire_market_status(status),
                },
                Outcome::Rejected(rejection) => {
                    let (reason, detail) = wire_rejection(rejection);
                    wire::Outcome::Rejected { reason, detail }
                }
            },
        },
    }
}

fn wire_disposition(disposition: Disposition) -> wire::Disposition {
    match disposition {
        Disposition::Filled => wire::Disposition::Filled,
        Disposition::Resting => wire::Disposition::Resting,
        Disposition::PartiallyFilledResting => wire::Disposition::PartiallyFilledResting,
        Disposition::Cancelled => wire::Disposition::Cancelled,
        Disposition::PartiallyFilledCancelled => wire::Disposition::PartiallyFilledCancelled,
    }
}

fn wire_rejection(rejection: Rejection) -> (wire::RejectionCode, u16) {
    let detail = match rejection {
        Rejection::UnknownMarket(market)
        | Rejection::MarketUnavailable(market)
        | Rejection::DuplicateMarket(market)
        | Rejection::InvalidMarketDefinition(market)
        | Rejection::InvalidMarketTransition(market)
        | Rejection::MarketHasOpenOrders(market) => market.0,
        _ => 0,
    };
    (rejection_code(rejection), detail)
}

fn rejection_code(rejection: Rejection) -> wire::RejectionCode {
    match rejection {
        Rejection::UnknownMarket(_) => wire::RejectionCode::UnknownMarket,
        Rejection::InvalidPrice => wire::RejectionCode::InvalidPrice,
        Rejection::InvalidQuantity => wire::RejectionCode::InvalidQuantity,
        Rejection::BelowMinimumSize => wire::RejectionCode::BelowMinimumSize,
        Rejection::AboveMaximumQuantity => wire::RejectionCode::AboveMaximumQuantity,
        Rejection::OutsidePriceCollar => wire::RejectionCode::OutsidePriceCollar,
        Rejection::InsufficientFunds => wire::RejectionCode::InsufficientFunds,
        Rejection::DuplicateOrder => wire::RejectionCode::DuplicateOrder,
        Rejection::OrderNotFound => wire::RejectionCode::OrderNotFound,
        Rejection::NotOrderOwner => wire::RejectionCode::NotOrderOwner,
        Rejection::OrderCapacity => wire::RejectionCode::OrderCapacity,
        Rejection::PriceLevelCapacity => wire::RejectionCode::PriceLevelCapacity,
        Rejection::WouldTakeLiquidity => wire::RejectionCode::WouldTakeLiquidity,
        Rejection::NotFillable => wire::RejectionCode::NotFillable,
        Rejection::InvalidOrderOptions => wire::RejectionCode::InvalidOrderOptions,
        Rejection::InvalidAmount => wire::RejectionCode::InvalidAmount,
        Rejection::BalanceOverflow => wire::RejectionCode::BalanceOverflow,
        Rejection::OrderWorkLimit => wire::RejectionCode::OrderWorkLimit,
        Rejection::MarketUnavailable(_) => wire::RejectionCode::MarketUnavailable,
        Rejection::DuplicateMarket(_) => wire::RejectionCode::DuplicateMarket,
        Rejection::InvalidMarketDefinition(_) => wire::RejectionCode::InvalidMarketDefinition,
        Rejection::InvalidMarketTransition(_) => wire::RejectionCode::InvalidMarketTransition,
        Rejection::MarketHasOpenOrders(_) => wire::RejectionCode::MarketHasOpenOrders,
    }
}
