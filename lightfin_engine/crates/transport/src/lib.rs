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
    AccountId, AssetId, CancelOrder, ClientId, Command, CommandId, CommittedBalance, Disposition,
    Engine, EngineError, Funding, MarketId, OrderId, OrderType, Outcome, PlaceOrder, ReadError,
    Rejection, Side, TimeInForce,
};
use lightfin_protocol as wire;
use thiserror::Error;

mod market_data;
mod private_data;
mod replay;

pub use market_data::{
    MarketDataCounters, MarketDataPublisher, PublishError, PublishResult, visit_public_events,
};
pub use private_data::{
    PrivateDataCounters, PrivateDataPublisher, PrivatePublishError, PrivatePublishResult,
    visit_private_events,
};
pub use replay::{
    PrivateRecoveryEvent, RecoveryCursor, RecoveryEvent, ReplayError, ReplayResult,
    replay_private_events, replay_public_events,
};

const RECEIVE_BUFFER_LEN: usize = wire::MAX_COMMAND_DATAGRAM_LEN + 1;

#[derive(Debug, Clone, Copy)]
pub struct UdpServerConfig {
    /// Maximum responses retained while their records await commitment.
    pub pending_capacity: usize,
    /// Maximum datagrams accepted in one poll before commitment is checked.
    pub receive_batch: usize,
}

impl Default for UdpServerConfig {
    fn default() -> Self {
        Self {
            pending_capacity: 16_384,
            receive_batch: 256,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportCounters {
    pub datagrams_received: u64,
    pub malformed_datagrams: u64,
    pub oversized_datagrams: u64,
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
    bytes: [u8; wire::MAX_COMMAND_DATAGRAM_LEN],
    record: Option<engine::record::Record>,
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
    client_id: u32,
    sequence: u64,
    account: AccountId,
    asset: AssetId,
}

/// One trusted UDP endpoint driving one single-writer engine.
pub struct UdpServer {
    socket: UdpSocket,
    engine: Engine,
    config: UdpServerConfig,
    pending: Vec<PendingResponse>,
    receive_buffer: [u8; RECEIVE_BUFFER_LEN],
    send_buffer: [u8; wire::MAX_COMMAND_DATAGRAM_LEN],
    counters: TransportCounters,
    market_data: Option<MarketDataPublisher>,
    private_data: Option<PrivateDataPublisher>,
    /// Whether this node may serve commands. Single-instance is always true;
    /// under replication only the leader serves, and the value tracks the
    /// consensus role so a deposed leader stops accepting order entry the
    /// instant it loses leadership.
    is_leader: bool,
    /// Consensus term of this node (zero single-instance). Reported in health
    /// and `NotLeader` so a client can tell a stale redirect from a fresh one.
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
        Ok(Self {
            socket,
            engine,
            config,
            pending: Vec::with_capacity(config.pending_capacity),
            receive_buffer: [0; RECEIVE_BUFFER_LEN],
            send_buffer: [0; wire::MAX_COMMAND_DATAGRAM_LEN],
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
    /// the client's retry replays the durable outcome on the new leader (or is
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
            // freshly set term/leader) instead of leaving clients to time out.
            self.redirect_pending_reads();
        }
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
        if let Some(read) = self.pending_reads.iter_mut().find(|read| read.token == token) {
            read.confirmed = true;
        }
    }

    /// Answers every in-flight read with `NotLeader`; used when leadership is
    /// lost so a client retries at the new leader instead of timing out.
    fn redirect_pending_reads(&mut self) {
        let reads = std::mem::take(&mut self.pending_reads);
        for read in reads {
            let _ = self.send_immediate(
                read.destination,
                wire::Frame {
                    client_id: read.client_id,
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
    /// sequences so consumers resnapshot. Under replication the epoch is the
    /// raft term, set when this node becomes leader. A no-op when unchanged.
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
        if !self.is_leader {
            return self.serve_as_non_leader(now_millis);
        }
        let sent_before = self.counters.responses_sent;
        self.flush_committed()?;
        self.flush_confirmed_reads()?;
        let mut received = 0;
        while received < self.config.receive_batch {
            match self.socket.recv_from(&mut self.receive_buffer) {
                Ok((len, source)) => {
                    received += 1;
                    self.counters.datagrams_received += 1;
                    if len > wire::MAX_COMMAND_DATAGRAM_LEN {
                        self.counters.oversized_datagrams += 1;
                        continue;
                    }
                    // Decoding to an owned frame here ends the receive
                    // buffer's borrow, so dispatch needs no datagram copy.
                    let frame = match wire::decode_request(&self.receive_buffer[..len]) {
                        Ok(frame) => frame,
                        Err(_) => {
                            // Without a valid header there is no trustworthy
                            // destination identity or request sequence to
                            // echo. The client times out and retransmits;
                            // malformed input never reaches the engine.
                            self.counters.malformed_datagrams += 1;
                            continue;
                        }
                    };
                    self.handle_frame(frame, source, now_millis)?;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            }
        }
        self.flush_committed()?;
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

    /// Serves one receive batch while this node is not the leader. Health is
    /// answered from any node (it aids leader discovery); every command is
    /// redirected with `NotLeader { term, leader }` so the client retries the
    /// same `(client_id, sequence)` against the leader, where dedupe makes the
    /// retry safe. Malformed datagrams are dropped, as on the leader.
    fn serve_as_non_leader(&mut self, now_millis: u64) -> Result<PollResult, TransportError> {
        let _ = now_millis;
        let sent_before = self.counters.responses_sent;
        let mut received = 0;
        while received < self.config.receive_batch {
            match self.socket.recv_from(&mut self.receive_buffer) {
                Ok((len, source)) => {
                    received += 1;
                    self.counters.datagrams_received += 1;
                    if len > wire::MAX_COMMAND_DATAGRAM_LEN {
                        self.counters.oversized_datagrams += 1;
                        continue;
                    }
                    let frame = match wire::decode_request(&self.receive_buffer[..len]) {
                        Ok(frame) => frame,
                        Err(_) => {
                            self.counters.malformed_datagrams += 1;
                            continue;
                        }
                    };
                    let message = if matches!(frame.message, wire::Request::Health) {
                        wire::Response::Health(self.engine_health())
                    } else {
                        wire::Response::NotLeader {
                            term: self.term,
                            leader: self.leader_addr,
                        }
                    };
                    self.send_immediate(
                        source,
                        wire::Frame {
                            client_id: frame.client_id,
                            sequence: frame.sequence,
                            message,
                        },
                    )?;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(PollResult {
            received,
            sent: (self.counters.responses_sent - sent_before) as usize,
            pending: 0,
        })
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
                    client_id: frame.client_id,
                    sequence: frame.sequence,
                    message: wire::Response::Health(health),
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
                    client_id: frame.client_id,
                    sequence: frame.sequence,
                    account,
                    asset,
                });
                return Ok(());
            }
            return match self.engine.committed_balance(account, asset) {
                Ok(balance) => self.send_immediate(
                    source,
                    balance_frame(frame.client_id, frame.sequence, balance),
                ),
                Err(_) => {
                    self.protocol_error(source, &frame, wire::ProtocolErrorCode::EngineUnavailable)
                }
            };
        }

        if frame.client_id == 0 || frame.sequence == 0 {
            return self.protocol_error(source, &frame, wire::ProtocolErrorCode::InvalidField);
        }

        let client = ClientId(frame.client_id);
        let expected = self.engine.next_sequence(client);
        if frame.sequence > expected {
            self.counters.gaps_rejected += 1;
            return self.send_immediate(
                source,
                wire::Frame {
                    client_id: frame.client_id,
                    sequence: frame.sequence,
                    message: wire::Response::NotApplied {
                        expected_sequence: expected,
                    },
                },
            );
        }

        if frame.sequence < expected {
            return self.replay_duplicate(source, frame, client);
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
                    frame.client_id,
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
        client: ClientId,
    ) -> Result<(), TransportError> {
        match self
            .engine
            .state()
            .lookup(CommandId::new(client, frame.sequence))
        {
            engine::Lookup::Known {
                outcome,
                wal_sequence,
            } => {
                self.counters.duplicate_commands += 1;
                self.queue_or_send(
                    source,
                    committed_response(frame.client_id, frame.sequence, wal_sequence, outcome),
                    None,
                )
            }
            engine::Lookup::Expired => {
                self.protocol_error(source, &frame, wire::ProtocolErrorCode::OutcomeExpired)
            }
            engine::Lookup::Fresh => self.send_immediate(
                source,
                wire::Frame {
                    client_id: frame.client_id,
                    sequence: frame.sequence,
                    message: wire::Response::NotApplied {
                        expected_sequence: self.engine.next_sequence(client),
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
            // client retry, so dropping this acknowledgement is safe.
            self.counters.responses_dropped += 1;
            return Ok(());
        }
        let mut pending = PendingResponse {
            wal_sequence,
            destination,
            len: 0,
            bytes: [0; wire::MAX_COMMAND_DATAGRAM_LEN],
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
            let pending = &self.pending[processed];
            if let Some(record) = pending.record.as_ref() {
                if let Some(publisher) = &mut self.market_data {
                    let _ = publisher.publish_record(pending.wal_sequence, record);
                }
                if let Some(publisher) = &mut self.private_data {
                    let _ = publisher.publish_record(pending.wal_sequence, record);
                }
            }
            let sent = self
                .socket
                .send_to(&pending.bytes[..pending.len], pending.destination);
            processed += 1;
            match sent {
                Ok(_) => self.counters.responses_sent += 1,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.counters.responses_dropped += 1;
                }
                Err(error) => {
                    // The outcome stays recoverable through a client retry.
                    self.counters.responses_dropped += 1;
                    result = Err(error.into());
                    break;
                }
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
                    let frame = balance_frame(read.client_id, read.sequence, balance);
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
                            client_id: read.client_id,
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
                client_id: request.client_id,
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
    let client = ClientId(frame.client_id);
    let cmd_id = CommandId::new(client, frame.sequence);
    match frame.message {
        wire::Request::Place(order) => Ok(Command::Place(PlaceOrder {
            cmd_id,
            order_id: OrderId::new(client, order.order_sequence),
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
            order_id: OrderId::new(client, cancel.order_sequence),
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
        wire::Request::Health | wire::Request::Balance(_) => {
            Err(wire::ProtocolErrorCode::InvalidField)
        }
    }
}

fn balance_frame(
    client_id: u32,
    sequence: u64,
    balance: CommittedBalance,
) -> wire::Frame<wire::Response> {
    wire::Frame {
        client_id,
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

fn committed_response(
    client_id: u32,
    sequence: u64,
    wal_sequence: u64,
    outcome: Outcome,
) -> wire::Frame<wire::Response> {
    wire::Frame {
        client_id,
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
                    disposition: match disposition {
                        Disposition::Filled => wire::Disposition::Filled,
                        Disposition::Resting => wire::Disposition::Resting,
                        Disposition::PartiallyFilledResting => {
                            wire::Disposition::PartiallyFilledResting
                        }
                        Disposition::Cancelled => wire::Disposition::Cancelled,
                        Disposition::PartiallyFilledCancelled => {
                            wire::Disposition::PartiallyFilledCancelled
                        }
                    },
                },
                Outcome::Cancelled {
                    order_id,
                    released_amount,
                } => wire::Outcome::Cancelled {
                    order_sequence: order_id.sequence,
                    released_amount,
                },
                Outcome::Funded { available_after } => wire::Outcome::Funded { available_after },
                Outcome::Rejected(rejection) => wire::Outcome::Rejected {
                    reason: rejection_code(rejection),
                    detail: match rejection {
                        Rejection::UnknownMarket(market) => market.0,
                        _ => 0,
                    },
                },
            },
        },
    }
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
    }
}
