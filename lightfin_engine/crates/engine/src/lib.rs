//! A single-instance trading engine: every market's book and every account's
//! balance, behind one write-ahead log and one writer.
//!
//! # The durability boundary
//!
//! One command produces exactly one durable record, and that record describes
//! the entire transition - the hold taken, every fill with each maker's exact
//! remainder, the collateral returned, and where the taker ended up. The
//! engine plans against in-memory state, journals the plan, and only then
//! applies it via [`state::EngineState::apply`], which is the same function
//! recovery uses. So there are exactly two possible states after a crash: the
//! record reached the log and the whole transition is present, or it did not
//! and none of it is.
//!
//! Reservation, matching, settlement, collateral release, and any resting
//! remainder share this one durable boundary. There is no partially settled
//! state and no compensating mutation path.
//!
//! # Record lifecycle
//!
//! A record moves through distinct stages, and only one of them permits
//! external effects (see `docs/replication.md`):
//!
//! - **proposed** - accepted by the WAL queue and applied to in-memory state
//!   so the next command plans against it;
//! - **durable** - forced to storage by the local WAL writer, per the
//!   configured [`SyncLevel`] (default: fsynced);
//! - **committed** - safe to expose externally. Acknowledgements, feed
//!   events, and point-in-time reads all gate on [`Engine::commit_sequence`],
//!   never on applied or merely-durable state;
//! - **published** - acknowledged to the venue and emitted to the feeds, in
//!   WAL order.
//!
//! In the single-instance configuration a record is committed exactly when it
//! is locally durable, so `commit_sequence() == durable_sequence()`. Under
//! replication, commitment additionally requires quorum durability and the
//! two watermarks diverge; every visibility gate below already reads the
//! commit watermark so that change lands in one place.
//!
//! # What is not supported
//!
//! Stop-limit, stop-market, and good-til-date orders are deliberately absent.
//! Stops cost a dormant-order slab, trigger indexes, and a cascade planner in
//! the coordinator; GTD costs a durable deadline heap and a distinct
//! sequenced-expiry transition with its own replay rule. A venue that wants
//! day orders can have its venues cancel at the close, and a venue that
//! wants stops can trigger them from a gateway watching the trade feed.

mod accounting;
mod config;
pub mod error;
pub mod matching;
pub mod record;
pub mod state;

use std::cmp::Reverse;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::time::Duration;

use matching::{Fill, IncomingOrder, MatchError, OrderKind, OrderSide};
pub use wal::SyncLevel;
use wal::{DurabilityFuture, DurableWatermark, Wal, WalConfig};

pub use accounting::{
    AccountId, Amount, AssetId, AssetSummary, AssetTotals, Balance, CommandId, CoreError,
    FundingTotals, Ledger, LevelQuantity, MarketId, OrderId, Price, Quantity, Reservation,
    ReservationId, SCALE, VenueId,
};
pub use config::{
    ClearingMode, ConfigError, GatewayConfig, GatewayPermission, Market, VenueConfig, parse_scaled,
};
pub use error::{EngineError, ReadError, Rejection};
pub use matching::OrderSide as Side;
pub use record::{Disposition, MarketChange, MarketStatus, OrderType, Record, TimeInForce};
pub use state::{EngineState, Lookup, OpenOrder, Outcome};

use record::{
    CancelledRecord, FundingRecord, PlacedRecord, RecordedFill, SpotCancellation, SpotPlacement,
};
use state::{Books, MarketMeta, quote_amount, reservation_amount, reservation_asset};

/// Schema identity mixed into the venue fingerprint. Bump it whenever the
/// meaning of durable state changes in a way old logs must not be read under.
const STATE_SCHEMA: &str = "lightfin.single-instance.state.v5";

/// Maximum crossing makers a placement may inspect, including a maker that
/// halts matching through self-trade prevention.
pub const MAX_MAKER_VISITS_PER_ORDER: usize = 256;

/// Maximum encoded WAL payload of a newly planned placement.
pub const MAX_PLACED_RECORD_BYTES: usize = 8 * 1024;

/// A sequenced venue command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Place(PlaceOrder),
    Cancel(CancelOrder),
    Deposit(Funding),
    Withdraw(Funding),
    Market {
        cmd_id: CommandId,
        change: MarketChange,
    },
}

impl Command {
    pub fn cmd_id(&self) -> CommandId {
        match self {
            Command::Place(place) => place.cmd_id,
            Command::Cancel(cancel) => cancel.cmd_id,
            Command::Deposit(funding) | Command::Withdraw(funding) => funding.cmd_id,
            Command::Market { cmd_id, .. } => *cmd_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaceOrder {
    pub cmd_id: CommandId,
    pub order_id: OrderId,
    pub account: AccountId,
    pub market_id: MarketId,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    /// Limit price, or a market order's mandatory protection price.
    pub price: Price,
    pub quantity: Quantity,
    pub post_only: bool,
    pub self_trade_prevention: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelOrder {
    pub cmd_id: CommandId,
    pub order_id: OrderId,
    pub account: AccountId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Funding {
    pub cmd_id: CommandId,
    pub account: AccountId,
    pub asset: AssetId,
    pub amount: Amount,
}

/// A journaled command, with the commitment its acknowledgement owes.
///
/// The engine's in-memory state is updated before the record commits, so
/// that the next command plans against it. **A venue must not be told the
/// command succeeded until commitment resolves** - use [`Commit::confirm`] or
/// [`Engine::submit_committed`] unless you are deliberately batching
/// acknowledgements against [`Engine::commit_sequence`].
#[derive(Debug)]
pub struct Commit {
    pub sequence: u64,
    pub outcome: Outcome,
    progress: CommitProgress,
    record: Option<Record>,
}

/// Read-only view of the engine's commit watermark: the boundary below which
/// records may become externally visible.
///
/// Single-instance, this wraps the local WAL writer's durable watermark.
/// Replicated, it reads the consensus driver's quorum commit index; the
/// surface is identical either way, which is what keeps every visibility
/// gate mode-agnostic.
#[derive(Debug, Clone)]
pub struct CommitWatermark(WatermarkSource);

#[derive(Debug, Clone)]
enum WatermarkSource {
    Local(DurableWatermark),
    Shared {
        committed: Arc<AtomicU64>,
        failed: Arc<AtomicU64>,
    },
}

impl CommitWatermark {
    fn sequence(&self) -> u64 {
        match &self.0 {
            WatermarkSource::Local(durable) => durable.sequence(),
            WatermarkSource::Shared { committed, .. } => committed.load(Ordering::Acquire),
        }
    }

    /// True once every record up to and including `sequence` is committed.
    pub fn reached(&self, sequence: u64) -> bool {
        self.sequence() >= sequence
    }

    /// True once records that are not yet committed can never commit.
    pub fn failed(&self) -> bool {
        match &self.0 {
            WatermarkSource::Local(durable) => durable.failed(),
            WatermarkSource::Shared { failed, .. } => failed.load(Ordering::Relaxed) != 0,
        }
    }
}

/// Read-only handle for replay off the matching thread. The watermark is
/// bound to this engine's WAL directory and its local or quorum journal.
#[derive(Debug, Clone)]
pub struct CommittedLog {
    dir: PathBuf,
    watermark: CommitWatermark,
}

impl CommittedLog {
    pub fn directory(&self) -> &Path {
        &self.dir
    }

    pub fn commit_sequence(&self) -> u64 {
        self.watermark.sequence()
    }
}

/// A record handed to the consensus driver for replication.
///
/// The engine assigns `sequence` itself, mirroring the log positions raft
/// hands out: the leader is the only proposer, and raft assigns proposal
/// indexes densely in submission order. The driver verifies its assignment
/// matches and fail-stops the shared log on any divergence.
#[derive(Debug, Clone)]
pub struct Proposal {
    pub sequence: u64,
    pub payload: Arc<[u8]>,
}

/// The engine's write side of a consensus-replicated log.
///
/// Appends become proposals on a bounded channel drained by the consensus
/// driver; commitment is the driver's quorum commit index, not any local
/// fsync. Constructed by the embedding process, which wires the same
/// atomics and channel into the driver.
pub struct ReplicatedLog {
    wal: Arc<Wal>,
    next_sequence: u64,
    proposals: SyncSender<Proposal>,
    proposal_capacity: usize,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
}

impl ReplicatedLog {
    /// `next_sequence` must be the replicated log's next index (its last
    /// index + 1); `committed` and `failed` must be the same atomics the
    /// consensus driver maintains.
    pub fn new(
        wal: Arc<Wal>,
        next_sequence: u64,
        proposals: SyncSender<Proposal>,
        proposal_capacity: usize,
        committed: Arc<AtomicU64>,
        failed: Arc<AtomicU64>,
    ) -> Self {
        Self {
            wal,
            next_sequence,
            proposals,
            proposal_capacity,
            committed,
            failed,
        }
    }

    fn append(&mut self, payload: Arc<[u8]>) -> Result<u64, EngineError> {
        if self.failed.load(Ordering::Relaxed) != 0 {
            return Err(wal::WalError::Closed.into());
        }
        let sequence = self.next_sequence;
        self.proposals
            .try_send(Proposal { sequence, payload })
            .map_err(|error| match error {
                TrySendError::Full(_) => wal::WalError::QueueFull {
                    capacity: self.proposal_capacity,
                },
                TrySendError::Disconnected(_) => wal::WalError::Closed,
            })?;
        self.next_sequence = sequence + 1;
        Ok(sequence)
    }
}

/// Where journaled records go and what "committed" means for them.
enum Journal {
    /// Single-instance: the engine owns the WAL; committed == locally
    /// fsynced.
    Local(Wal),
    /// Replicated: appends are proposals to the consensus driver, which
    /// owns the WAL through its raft storage; committed == quorum commit.
    Replicated(ReplicatedLog),
}

impl Journal {
    fn wal(&self) -> &Wal {
        match self {
            Journal::Local(wal) => wal,
            Journal::Replicated(log) => &log.wal,
        }
    }

    fn commit_sequence(&self) -> u64 {
        match self {
            Journal::Local(wal) => wal.durable_sequence(),
            Journal::Replicated(log) => log.committed.load(Ordering::Acquire),
        }
    }

    fn commit_watermark(&self) -> CommitWatermark {
        match self {
            Journal::Local(wal) => CommitWatermark(WatermarkSource::Local(wal.watermark())),
            Journal::Replicated(log) => CommitWatermark(WatermarkSource::Shared {
                committed: log.committed.clone(),
                failed: log.failed.clone(),
            }),
        }
    }

    fn failed(&self) -> bool {
        match self {
            Journal::Local(wal) => wal.write_failures() != 0,
            Journal::Replicated(log) => {
                log.failed.load(Ordering::Relaxed) != 0 || log.wal.write_failures() != 0
            }
        }
    }
}

/// How a commit's progress toward commitment is observed. A fresh append
/// owns its own [`DurabilityFuture`]; a deduplicated retry replays a record
/// whose future is gone, so it watches the commit watermark instead - its
/// outcome is exactly as committed as the original record it replays.
#[derive(Debug)]
enum CommitProgress {
    /// Already committed when the commit handle was created.
    Reached,
    /// A fresh append awaiting its group commit. Single-instance, local
    /// fsync *is* commitment; the replication phases resolve this only at
    /// quorum commit.
    AwaitingLocalFsync(DurabilityFuture),
    /// A deduplicated retry of a record that has not yet committed.
    Watermark(CommitWatermark, u64),
}

impl Commit {
    /// Takes the newly written durable record for downstream event
    /// publication. A deduplicated command returns no record because its
    /// public effects were already emitted by the original submission.
    pub fn take_record(&mut self) -> Option<Record> {
        self.record.take()
    }

    /// Waits for this command's record to commit.
    pub async fn confirm(self) -> Result<Outcome, EngineError> {
        match self.progress {
            CommitProgress::Reached => {}
            CommitProgress::AwaitingLocalFsync(durable) => {
                durable.await.map_err(|_| wal::WalError::Closed)?;
            }
            CommitProgress::Watermark(watermark, sequence) => {
                while !watermark.reached(sequence) {
                    if watermark.failed() {
                        return Err(wal::WalError::Closed.into());
                    }
                    tokio::time::sleep(Duration::from_micros(200)).await;
                }
            }
        }
        Ok(self.outcome)
    }
}

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub dir: PathBuf,
    pub venue: VenueConfig,
    /// How many recent commands to retain per venue for retry dedupe.
    pub command_window: usize,
    pub wal: WalTuning,
}

#[derive(Debug, Clone, Copy)]
pub struct WalTuning {
    pub segment_max_bytes: u64,
    pub flush_interval: Duration,
    pub max_batch: usize,
    pub queue_capacity: usize,
    /// What each group-commit boundary forces to storage. The default,
    /// [`SyncLevel::Data`], makes an acknowledged command power-loss
    /// durable; weaker levels trade that for throughput no longer bounded
    /// by `max_batch / fsync_latency`. See `docs/engine.md`.
    pub sync: SyncLevel,
}

impl Default for WalTuning {
    fn default() -> Self {
        Self {
            segment_max_bytes: 64 * 1024 * 1024,
            flush_interval: Duration::from_micros(200),
            max_batch: 1024,
            queue_capacity: wal::DEFAULT_QUEUE_CAPACITY,
            sync: SyncLevel::default(),
        }
    }
}

impl EngineConfig {
    pub fn new(dir: impl Into<PathBuf>, venue: VenueConfig) -> Self {
        Self {
            dir: dir.into(),
            venue,
            command_window: 65_536,
            wal: WalTuning::default(),
        }
    }
}

/// The engine. Single writer, single process, every market and account.
pub struct Engine {
    venue: VenueConfig,
    state: EngineState,
    books: Books,
    journal: Journal,
    fingerprint: [u8; 32],
    dir: PathBuf,
    /// Reusable fill-planning scratch space sized to the maker visit limit.
    fills: Box<[Fill]>,
    /// Set when a durable append failed after in-memory state advanced. The
    /// engine refuses further work rather than serving state the log does not
    /// back.
    poisoned: Option<u64>,
}

/// Allocation-free operational snapshot for an embedding gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineHealth {
    pub ready: bool,
    pub poisoned_sequence: Option<u64>,
    pub applied_through: u64,
    /// Highest sequence that may be externally visible. Single-instance this
    /// equals `durable_through`; under replication it is the quorum commit
    /// index and may trail local durability.
    pub committed_through: u64,
    pub durable_through: u64,
    pub wal_write_failures: u64,
    pub wal_queue_rejections: u64,
    pub wal_flushes: u64,
}

/// One balance at an exact committed WAL position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedBalance {
    pub wal_sequence: u64,
    pub account: AccountId,
    pub asset: AssetId,
    pub balance: Balance,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountBalance {
    pub asset: AssetId,
    pub balance: Balance,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountOpenOrder {
    pub order: OpenOrder,
    pub hold: Option<OpenOrderHold>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOrderHold {
    pub reserved_asset: AssetId,
    pub reserved_amount: Amount,
}

/// All non-zero balances for one account at an exact committed WAL position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSnapshot {
    pub wal_sequence: u64,
    pub account: AccountId,
    pub balances: Vec<AccountBalance>,
    pub open_orders: Vec<AccountOpenOrder>,
}

/// Sorted state for offline reconciliation at one committed WAL position.
/// Absent balances and gateway watermarks have value zero.
#[derive(Debug, PartialEq, Eq)]
pub struct Reconciliation {
    pub wal_sequence: u64,
    pub balances: Vec<(AccountId, AssetId, Balance)>,
    pub open_holds: Vec<(ReservationId, Reservation)>,
    pub gateway_high_watermarks: Vec<(VenueId, u64)>,
}

/// One public resting order in a durable market snapshot.
///
/// Account and reservation data are deliberately absent. Position in the
/// containing side array carries the order's price/time priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketSnapshotOrder {
    pub order_id: OrderId,
    pub price: Price,
    pub quantity: Quantity,
}

/// A complete public L3 book at an exact committed WAL position.
///
/// Bids are ordered highest price first and asks lowest price first. Orders
/// at the same price retain FIFO priority. Replay public events strictly
/// after `wal_sequence` to advance this snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketSnapshot {
    pub wal_sequence: u64,
    pub market_id: MarketId,
    pub status: MarketStatus,
    pub bids: Vec<MarketSnapshotOrder>,
    pub asks: Vec<MarketSnapshotOrder>,
}

impl Engine {
    /// Opens (or creates) an engine over `config.dir`, recovering any durable
    /// state it finds.
    pub fn open(config: EngineConfig) -> Result<Self, EngineError> {
        let wal = Wal::open(WalConfig {
            dir: config.dir.clone(),
            segment_max_bytes: config.wal.segment_max_bytes,
            flush_interval: config.wal.flush_interval,
            max_batch: config.wal.max_batch,
            queue_capacity: config.wal.queue_capacity,
            sync: config.wal.sync,
        })?;
        // Single-instance, every durable entry is committed, so replay is
        // unbounded and a fresh directory writes its own binding.
        Self::boot(config, Journal::Local(wal), None, true)
    }

    /// Opens an engine over a consensus-replicated log (see
    /// `docs/replication.md`).
    ///
    /// The WAL is owned by the consensus driver's storage; `log` carries a
    /// metrics handle plus the proposal channel and commit watermark shared
    /// with that driver. Replay stops at `replay_through` - the recovered
    /// quorum commit index bounded by the local log head - because entries
    /// beyond it are not yet committed: the driver re-feeds them through
    /// [`Self::apply_committed`] as raft commits them, and until then they
    /// must not shape any externally visible state.
    ///
    /// Only the node configured to lead proposes the venue binding on a
    /// fresh log (`propose_binding`); followers receive it by replication -
    /// two nodes self-appending bindings would fork the log at index one.
    pub fn open_replicated(
        config: EngineConfig,
        log: ReplicatedLog,
        replay_through: u64,
        propose_binding: bool,
    ) -> Result<Self, EngineError> {
        Self::boot(
            config,
            Journal::Replicated(log),
            Some(replay_through),
            propose_binding,
        )
    }

    fn boot(
        config: EngineConfig,
        journal: Journal,
        replay_through: Option<u64>,
        propose_binding: bool,
    ) -> Result<Self, EngineError> {
        config
            .venue
            .validate()
            .map_err(|error| EngineError::Config(error.to_string()))?;
        let fingerprint = fingerprint(&config.venue);

        // Load the latest snapshot, then replay everything after it (up to
        // the committed bound in replicated mode). A snapshot is only ever
        // written at a committed checkpoint boundary, so this reproduces
        // exactly the state the process had when it stopped.
        let mut state = match wal::load_latest_snapshot(&config.dir)? {
            Some(snapshot) => {
                let sequence = snapshot.index;
                let mut state: EngineState = EngineState::decode_snapshot(&snapshot.payload)
                    .map_err(|source| EngineError::Decode { sequence, source })?;
                state.applied_through = sequence;
                state
            }
            None => EngineState::new(fingerprint, config.command_window),
        };
        if state.fingerprint != fingerprint {
            return Err(EngineError::FingerprintMismatch {
                recorded: hex(&state.fingerprint),
                configured: hex(&fingerprint),
            });
        }

        let snapshot_seq = (state.applied_through > 0).then_some(state.applied_through);
        let mut books =
            state
                .rebuild_books(&config.venue)
                .map_err(|reason| EngineError::Replay {
                    sequence: state.applied_through,
                    reason,
                })?;

        let entries = wal::replay_after(&config.dir, snapshot_seq)?;
        let mut saw_binding = snapshot_seq.is_some();
        for entry in entries {
            let sequence = entry.index;
            if entry.kind != wal::EntryKind::Normal {
                // Consensus-only entries (membership changes) occupy a log
                // index but carry no engine transition.
                if replay_through.is_none_or(|through| sequence <= through) {
                    state.applied_through = sequence;
                }
                continue;
            }
            if entry.payload.is_empty() {
                // A consensus no-op (the leader's term barrier).
                if replay_through.is_none_or(|through| sequence <= through) {
                    state.applied_through = sequence;
                }
                continue;
            }
            let record = record::decode(sequence, &entry.payload)?;
            // The binding is checked here rather than left to `apply` so a
            // venue/market-configuration change is reported as exactly that,
            // instead of as a generic replay failure. It is checked even in
            // the uncommitted suffix: a wrong-venue log should fail closed
            // immediately, not after quorum recommits it.
            if let Record::Binding {
                fingerprint: recorded,
            } = record
            {
                if recorded != fingerprint {
                    return Err(EngineError::FingerprintMismatch {
                        recorded: hex(&recorded),
                        configured: hex(&fingerprint),
                    });
                }
                saw_binding = true;
            }
            if replay_through.is_some_and(|through| sequence > through) {
                // Durable but not committed: raft may still truncate it.
                // The driver re-feeds it via `apply_committed` if and when
                // it commits.
                continue;
            }
            state
                .apply(&mut books, &record, sequence)
                .map_err(|reason| EngineError::Replay { sequence, reason })?;
        }

        let mut engine = Self {
            venue: config.venue,
            state,
            books,
            journal,
            fingerprint,
            dir: config.dir,
            fills: vec![
                Fill {
                    maker_order_id: OrderId::default(),
                    taker_order_id: OrderId::default(),
                    price: 0,
                    quantity: 0,
                };
                MAX_MAKER_VISITS_PER_ORDER
            ]
            .into_boxed_slice(),
            poisoned: None,
        };

        // A fresh directory gets its binding written before it can serve
        // anything, so a later start under a different venue or market
        // configuration fails closed instead of reinterpreting the log.
        if !saw_binding && propose_binding {
            engine.append_and_apply(Record::Binding { fingerprint })?;
        }
        Ok(engine)
    }

    /// Applies a committed record fed by the consensus driver.
    ///
    /// This is the follower's (and a catching-up leader's) live path into
    /// the same `EngineState::apply` recovery and the leader's speculative
    /// path use. Entries at or below `applied_through` are skipped: on the
    /// leader they were applied speculatively at propose time, and raft may
    /// legitimately re-feed a batch after a restart.
    pub fn apply_committed(&mut self, sequence: u64, payload: &[u8]) -> Result<(), EngineError> {
        if let Some(poisoned) = self.poisoned {
            return Err(EngineError::Poisoned { sequence: poisoned });
        }
        if sequence <= self.state.applied_through {
            return Ok(());
        }
        if payload.is_empty() {
            // A consensus no-op (term barrier) advances past its index.
            self.state.applied_through = sequence;
            return Ok(());
        }
        let record = record::decode(sequence, payload)?;
        if let Record::Binding {
            fingerprint: recorded,
        } = record
            && recorded != self.fingerprint
        {
            return Err(EngineError::FingerprintMismatch {
                recorded: hex(&recorded),
                configured: hex(&self.fingerprint),
            });
        }
        if let Err(reason) = self.state.apply(&mut self.books, &record, sequence) {
            self.poisoned = Some(sequence);
            return Err(EngineError::Replay { sequence, reason });
        }
        Ok(())
    }

    pub fn venue(&self) -> &VenueConfig {
        &self.venue
    }

    pub fn state(&self) -> &EngineState {
        &self.state
    }

    pub fn balance(&self, account: AccountId, asset: AssetId) -> Balance {
        self.state.ledger.balance(&account, &asset)
    }

    /// Reads one balance only when every applied transition is committed.
    pub fn committed_balance(
        &self,
        account: AccountId,
        asset: AssetId,
    ) -> Result<CommittedBalance, ReadError> {
        let wal_sequence = self.committed_read_sequence()?;
        Ok(CommittedBalance {
            wal_sequence,
            account,
            asset,
            balance: self.state.ledger.balance(&account, &asset),
        })
    }

    /// Builds a deterministic, asset-sorted account snapshot. This is a cold
    /// bootstrap/reconciliation path and deliberately allocates.
    pub fn account_snapshot(&self, account: AccountId) -> Result<AccountSnapshot, ReadError> {
        let wal_sequence = self.committed_read_sequence()?;
        let mut balances: Vec<AccountBalance> = self
            .state
            .ledger
            .account_balances(account)
            .map(|(asset, balance)| AccountBalance { asset, balance })
            .collect();
        balances.sort_unstable_by_key(|entry| entry.asset);
        let mut open_orders: Vec<AccountOpenOrder> = self
            .state
            .open_orders()
            .filter(|order| order.account == account)
            .map(|order| {
                let hold = order.reservation_id.map(|id| {
                    let reservation = self
                        .state
                        .ledger
                        .reservation(&id)
                        .expect("every spot open order has a reservation");
                    OpenOrderHold {
                        reserved_asset: reservation.asset,
                        reserved_amount: reservation.remaining,
                    }
                });
                AccountOpenOrder {
                    order: *order,
                    hold,
                }
            })
            .collect();
        open_orders
            .sort_unstable_by_key(|entry| (entry.order.priority_sequence, entry.order.order_id));
        Ok(AccountSnapshot {
            wal_sequence,
            account,
            balances,
            open_orders,
        })
    }

    /// Enumerates the complete committed ledger and gateway sequence streams.
    pub fn reconciliation(&self) -> Result<Reconciliation, ReadError> {
        let wal_sequence = self.committed_read_sequence()?;
        let mut balances: Vec<_> = self.state.ledger.nonzero_balances().collect();
        balances.sort_unstable_by_key(|&(account, asset, _)| (account, asset));
        let mut open_holds: Vec<_> = self.state.ledger.reservations().collect();
        open_holds.sort_unstable_by_key(|&(id, _)| id);
        let mut gateway_high_watermarks: Vec<_> = self.state.commands().high_watermarks().collect();
        gateway_high_watermarks.sort_unstable_by_key(|&(venue, _)| venue);
        Ok(Reconciliation {
            wal_sequence,
            balances,
            open_holds,
            gateway_high_watermarks,
        })
    }

    /// Returns market definitions and statuses at one committed WAL position.
    pub fn market_catalog(&self) -> Result<(u64, Vec<(Market, MarketStatus)>), ReadError> {
        let sequence = self.committed_read_sequence()?;
        let mut markets: Vec<_> = self
            .books
            .markets()
            .map(|market| (market.definition.clone(), market.status))
            .collect();
        markets.sort_unstable_by_key(|(definition, _)| definition.id);
        Ok((sequence, markets))
    }

    /// Builds a deterministic public order-book snapshot without exposing
    /// account ownership or collateral. This is a cold bootstrap/gap-repair
    /// path and deliberately allocates.
    pub fn market_snapshot(&self, market_id: MarketId) -> Result<MarketSnapshot, ReadError> {
        let wal_sequence = self.committed_read_sequence()?;
        let status = self
            .books
            .market(market_id)
            .ok_or(ReadError::UnknownMarket(market_id))?
            .status;
        let mut bids: Vec<&OpenOrder> = Vec::new();
        let mut asks: Vec<&OpenOrder> = Vec::new();
        for order in self
            .state
            .open_orders()
            .filter(|order| order.market_id == market_id)
        {
            match order.side {
                OrderSide::Buy => bids.push(order),
                OrderSide::Sell => asks.push(order),
            }
        }
        bids.sort_unstable_by_key(|order| {
            (
                Reverse(order.price),
                order.priority_sequence,
                order.order_id,
            )
        });
        asks.sort_unstable_by_key(|order| (order.price, order.priority_sequence, order.order_id));

        let public_order = |order: &OpenOrder| MarketSnapshotOrder {
            order_id: order.order_id,
            price: order.price,
            quantity: order.quantity,
        };
        Ok(MarketSnapshot {
            wal_sequence,
            market_id,
            status,
            bids: bids.into_iter().map(public_order).collect(),
            asks: asks.into_iter().map(public_order).collect(),
        })
    }

    /// The applied sequence, but only when every applied transition is
    /// committed - a point-in-time read must never observe the speculative
    /// suffix between `commit_sequence` and `applied_through`.
    fn committed_read_sequence(&self) -> Result<u64, ReadError> {
        if let Some(sequence) = self.poisoned {
            return Err(ReadError::Poisoned { sequence });
        }
        if self.journal.failed() {
            return Err(ReadError::WalFailed);
        }
        let committed_through = self.commit_sequence();
        if committed_through < self.state.applied_through {
            return Err(ReadError::NotCommitted {
                applied_through: self.state.applied_through,
                committed_through,
            });
        }
        Ok(self.state.applied_through)
    }

    pub fn open_order(&self, order_id: OrderId) -> Option<&OpenOrder> {
        self.state.open_order(&order_id)
    }

    pub fn best_bid(&self, market_id: MarketId) -> Option<(Price, u128)> {
        self.books.get(market_id).and_then(|book| book.best_bid())
    }

    pub fn best_ask(&self, market_id: MarketId) -> Option<(Price, u128)> {
        self.books.get(market_id).and_then(|book| book.best_ask())
    }

    /// Highest sequence that may be externally visible: the gate for every
    /// acknowledgement, feed event, and point-in-time read. Single-instance
    /// this is the local durable watermark; under replication it becomes the
    /// quorum commit index.
    pub fn commit_sequence(&self) -> u64 {
        self.journal.commit_sequence()
    }

    /// Cloneable view of the commit watermark for callers that outlive a
    /// single [`Commit`].
    pub fn commit_watermark(&self) -> CommitWatermark {
        self.journal.commit_watermark()
    }

    /// Capture a handle to the committed WAL for cold-path feed replay.
    pub fn committed_log(&self) -> CommittedLog {
        CommittedLog {
            dir: self.dir.clone(),
            watermark: self.commit_watermark(),
        }
    }

    /// Highest locally fsynced sequence. An operational metric; visibility
    /// decisions belong to [`Self::commit_sequence`].
    pub fn durable_sequence(&self) -> u64 {
        self.journal.wal().durable_sequence()
    }

    pub fn applied_through(&self) -> u64 {
        self.state.applied_through
    }

    pub fn next_sequence(&self, venue: VenueId) -> u64 {
        self.state.next_sequence(venue)
    }

    pub fn health(&self) -> EngineHealth {
        let wal = self.journal.wal();
        let wal_write_failures = wal.write_failures();
        let committed_through = self.commit_sequence();
        // Single-instance, ready means the durable head has caught applied
        // state. On a replicated leader a speculative gap between commit and
        // applied is the normal working condition, so only journal health
        // gates readiness; the failover phase adds role/quorum/barrier
        // conditions here.
        let caught_up = match &self.journal {
            Journal::Local(_) => committed_through >= self.state.applied_through,
            Journal::Replicated(_) => true,
        };
        EngineHealth {
            ready: self.poisoned.is_none() && !self.journal.failed() && caught_up,
            poisoned_sequence: self.poisoned,
            applied_through: self.state.applied_through,
            committed_through,
            durable_through: wal.durable_sequence(),
            wal_write_failures,
            wal_queue_rejections: wal.queue_rejections(),
            wal_flushes: wal.flush_count(),
        }
    }

    /// Submits a command and returns once its record is committed.
    pub async fn submit_committed(&mut self, command: Command) -> Result<Outcome, EngineError> {
        self.submit(command, 0)?.confirm().await
    }

    /// Submits a command, journaling and applying it.
    ///
    /// `now_millis` is the acceptance timestamp journalled with a trade; it is
    /// supplied rather than read from a clock so replay reproduces exactly
    /// what a venue was told.
    pub fn submit(&mut self, command: Command, now_millis: u64) -> Result<Commit, EngineError> {
        if let Some(sequence) = self.poisoned {
            return Err(EngineError::Poisoned { sequence });
        }

        // A retry replays its recorded outcome without matching again. This
        // is the only dedupe in the system, and it sits at the only place a
        // duplicate can enter it.
        let cmd_id = command.cmd_id();
        match self.state.lookup(cmd_id) {
            Lookup::Known {
                outcome,
                wal_sequence,
            } => {
                // The original record may still be short of commitment; a
                // retry must not confirm before it commits.
                let progress = if self.commit_sequence() >= wal_sequence {
                    CommitProgress::Reached
                } else {
                    CommitProgress::Watermark(self.commit_watermark(), wal_sequence)
                };
                return Ok(Commit {
                    sequence: wal_sequence,
                    outcome,
                    progress,
                    record: None,
                });
            }
            Lookup::Expired => return Err(EngineError::CommandExpired(cmd_id)),
            Lookup::Fresh => {}
        }

        let record = match command {
            Command::Place(place) => self.plan_place(place, now_millis),
            Command::Cancel(cancel) => self.plan_cancel(cancel),
            Command::Deposit(funding) => self.plan_funding(funding, true),
            Command::Withdraw(funding) => self.plan_funding(funding, false),
            Command::Market { cmd_id, change } => self
                .books
                .validate_change(&change)
                .map(|()| Record::MarketChanged { cmd_id, change }),
        };
        let record = match record {
            Ok(record) => record,
            Err(rejection) => Record::Rejected { cmd_id, rejection },
        };
        self.append_and_apply(record)
    }

    /// Journals a record, then applies it through the shared apply path.
    fn append_and_apply(&mut self, record: Record) -> Result<Commit, EngineError> {
        let bytes = record::encode(&record)?;
        // Postcard uses variable-width fields, so a plan within the maker
        // limit can still exceed the payload budget.
        let (record, bytes) = match record {
            Record::Placed(placed) if bytes.len() > MAX_PLACED_RECORD_BYTES => {
                let rejected = Record::Rejected {
                    cmd_id: placed.cmd_id,
                    rejection: Rejection::OrderWorkLimit,
                };
                let bytes = record::encode(&rejected)?;
                (rejected, bytes)
            }
            _ => (record, bytes),
        };
        let bytes: Arc<[u8]> = bytes.into();
        let (sequence, progress) = match &mut self.journal {
            Journal::Local(wal) => {
                let (sequence, durable) = wal.append(bytes)?;
                (sequence, CommitProgress::AwaitingLocalFsync(durable))
            }
            Journal::Replicated(log) => {
                let sequence = log.append(bytes)?;
                let watermark = CommitWatermark(WatermarkSource::Shared {
                    committed: log.committed.clone(),
                    failed: log.failed.clone(),
                });
                (sequence, CommitProgress::Watermark(watermark, sequence))
            }
        };

        // State advances before the record commits so the next command plans
        // against it; the caller owes the venue a `confirm()` before acking.
        // If applying our own record fails, the log and this process disagree
        // about what the record means - refuse to serve rather than continue.
        if let Err(reason) = self.state.apply(&mut self.books, &record, sequence) {
            self.poisoned = Some(sequence);
            return Err(EngineError::Replay { sequence, reason });
        }

        let outcome = record
            .cmd_id()
            .map(|cmd_id| match self.state.lookup(cmd_id) {
                Lookup::Known { outcome, .. } => outcome,
                _ => unreachable!("an applied record records its own outcome"),
            })
            .unwrap_or(Outcome::Funded { available_after: 0 });

        Ok(Commit {
            sequence,
            outcome,
            progress,
            record: Some(record),
        })
    }

    fn plan_funding(&self, funding: Funding, deposit: bool) -> Result<Record, Rejection> {
        self.state
            .ledger
            .funding_after(funding.account, funding.asset, funding.amount, deposit)
            .map_err(|error| match error {
                CoreError::InvalidAmount(_) => Rejection::InvalidAmount,
                CoreError::InsufficientFunds { .. } => Rejection::InsufficientFunds,
                CoreError::BalanceOverflow { .. } | CoreError::FundingOverflow(_) => {
                    Rejection::BalanceOverflow
                }
                _ => unreachable!("funding cannot fail a reservation or audit check"),
            })?;
        let record = FundingRecord {
            cmd_id: funding.cmd_id,
            account: funding.account,
            asset: funding.asset,
            amount: funding.amount,
        };
        if deposit {
            Ok(Record::Deposited(record))
        } else {
            Ok(Record::Withdrawn(record))
        }
    }

    fn plan_cancel(&self, cancel: CancelOrder) -> Result<Record, Rejection> {
        let open = self
            .state
            .open_order(&cancel.order_id)
            .ok_or(Rejection::OrderNotFound)?;
        if open.account != cancel.account {
            return Err(Rejection::NotOrderOwner);
        }
        let settlement = open.reservation_id.map(|id| {
            let reservation = self
                .state
                .ledger
                .reservation(&id)
                .expect("every spot open order has a reservation");
            SpotCancellation {
                reservation_id: id,
                reserved_asset: reservation.asset,
                released_amount: reservation.remaining,
            }
        });
        Ok(Record::Cancelled(CancelledRecord {
            cmd_id: cancel.cmd_id,
            order_id: open.order_id,
            account: open.account,
            market_id: open.market_id,
            settlement,
            cancelled_quantity: open.quantity,
        }))
    }

    /// Validates an order, sizes its hold, and computes its complete match
    /// plan - all without mutating anything.
    fn plan_place(&mut self, place: PlaceOrder, now_millis: u64) -> Result<Record, Rejection> {
        let market = self
            .books
            .market(place.market_id)
            .ok_or(Rejection::UnknownMarket(place.market_id))?;
        if market.status != MarketStatus::Active {
            return Err(Rejection::MarketUnavailable(place.market_id));
        }
        let meta = MarketMeta::from(&market.definition);
        validate_order(&place, &market.definition)?;

        // An order id that is still open anywhere on the venue cannot be
        // reused. The book below only detects a duplicate within its own
        // market; a second open order under the same id in another market
        // would overwrite the first's open-order state and orphan its hold.
        if self.state.open_order(&place.order_id).is_some() {
            return Err(Rejection::DuplicateOrder);
        }

        let mut settlement = if market.definition.clearing == ClearingMode::Spot {
            let reserved_amount = reservation_amount(place.side, place.price, place.quantity);
            let reserved_asset = reservation_asset(place.side, meta);
            let balance = self.state.ledger.balance(&place.account, &reserved_asset);
            if balance.available < reserved_amount {
                return Err(Rejection::InsufficientFunds);
            }
            Some(SpotPlacement {
                reservation_id: self.state.peek_next_reservation(),
                base_asset: meta.base_asset,
                quote_asset: meta.quote_asset,
                reserved_asset,
                reserved_amount,
                taker_release: None,
            })
        } else {
            None
        };

        let incoming = IncomingOrder {
            order_id: place.order_id,
            account: place.account,
            side: place.side,
            quantity: place.quantity,
            kind: match place.order_type {
                // A market order is handed to the book as a limit at its
                // protection price: the collar is what bounds both the walk
                // and the reservation, while the durable record keeps the
                // order's market identity.
                OrderType::Market => OrderKind::Limit { price: place.price },
                OrderType::Limit => OrderKind::Limit { price: place.price },
            },
            time_in_force: match place.time_in_force {
                TimeInForce::GoodTilCancelled => matching::TimeInForce::GoodTilCancelled,
                TimeInForce::ImmediateOrCancel => matching::TimeInForce::ImmediateOrCancel,
                TimeInForce::FillOrKill => matching::TimeInForce::FillOrKill,
            },
            post_only: place.post_only,
            self_trade_prevention: place.self_trade_prevention,
        };

        let book = market.book.as_ref().expect("active market has a book");

        let report = book
            .preview_fills_with_limit(incoming, &mut self.fills, MAX_MAKER_VISITS_PER_ORDER)
            .map_err(map_match_error)?;

        let mut fills = Vec::with_capacity(report.fill_count);
        let mut captured: Amount = 0;
        for fill in &self.fills[..report.fill_count] {
            let maker = self
                .state
                .open_order(&fill.maker_order_id)
                .expect("a resting maker has durable open-order state");
            let maker_remaining = maker.quantity - fill.quantity;
            // Bounded by the order's own reservation: every fill executes at
            // a price no worse than the reserved (limit/protection) price, so
            // this sum cannot exceed `reserved_amount`.
            if settlement.is_some() {
                captured += match place.side {
                    OrderSide::Sell => Amount::from(fill.quantity),
                    OrderSide::Buy => quote_amount(fill.price, fill.quantity),
                };
            }
            fills.push(RecordedFill {
                maker_order_id: fill.maker_order_id,
                maker_account: maker.account,
                price: fill.price,
                quantity: fill.quantity,
                maker_remaining_quantity: maker_remaining,
            });
        }

        if let Some(spot) = &mut settlement {
            // Return price improvement and the hold on any cancelled remainder.
            let retained = reservation_amount(place.side, place.price, report.resting_quantity);
            let release = spot
                .reserved_amount
                .checked_sub(captured)
                .and_then(|left| left.checked_sub(retained))
                .expect("a plan cannot consume more than its reservation");
            spot.taker_release = (release != 0).then_some(release);
        }

        let placed = PlacedRecord {
            cmd_id: place.cmd_id,
            order_id: place.order_id,
            account: place.account,
            market_id: place.market_id,
            side: place.side,
            order_type: place.order_type,
            time_in_force: place.time_in_force,
            post_only: place.post_only,
            self_trade_prevention: place.self_trade_prevention,
            price: place.price,
            quantity: place.quantity,
            settlement,
            fills,
            resting_quantity: report.resting_quantity,
            disposition: match report.status {
                matching::ExecutionStatus::Filled => Disposition::Filled,
                matching::ExecutionStatus::Resting => Disposition::Resting,
                matching::ExecutionStatus::PartiallyFilledResting => {
                    Disposition::PartiallyFilledResting
                }
                matching::ExecutionStatus::Cancelled => Disposition::Cancelled,
                matching::ExecutionStatus::PartiallyFilledCancelled => {
                    Disposition::PartiallyFilledCancelled
                }
            },
            executed_at_millis: now_millis,
        };
        if settlement.is_some() {
            self.state.preflight_settlement(&placed, meta)?;
        }
        Ok(Record::Placed(placed))
    }

    /// Establishes a durable checkpoint, writes a snapshot of engine state at
    /// that boundary, and reclaims the segments it covers.
    ///
    /// Books are not serialized: they are rebuilt from open orders in
    /// priority order on the way back in.
    ///
    /// Single-instance only: a replicated engine's snapshot boundary must be
    /// the quorum commit index, and the consensus driver's storage owns the
    /// covered segments - use the driver's checkpoint, fed by
    /// [`Self::committed_state_bytes`].
    pub async fn checkpoint(&mut self) -> Result<u64, EngineError> {
        if let Some(sequence) = self.poisoned {
            return Err(EngineError::Poisoned { sequence });
        }
        let Journal::Local(wal) = &self.journal else {
            return Err(EngineError::ReplicatedCheckpoint);
        };
        let sequence = wal.checkpoint().await?;
        if sequence == 0 {
            return Ok(0);
        }
        let bytes = self.state.encode_snapshot().map_err(EngineError::Encode)?;
        wal::write_snapshot(&self.dir, sequence, wal.term(), &bytes)?;
        wal.compact_through(sequence)?;
        Ok(sequence)
    }

    /// Serialized engine state at exactly `applied_through`, for the
    /// consensus driver's checkpoint. Only meaningful when every applied
    /// transition is committed - the caller (the replication loop) quiesces
    /// on `applied_through == commit_sequence` first, so no speculative
    /// state can leak into a snapshot.
    pub fn committed_state_bytes(&self) -> Result<(u64, Vec<u8>), EngineError> {
        if let Some(sequence) = self.poisoned {
            return Err(EngineError::Poisoned { sequence });
        }
        let bytes = self.state.encode_snapshot().map_err(EngineError::Encode)?;
        Ok((self.state.applied_through, bytes))
    }

    /// Number of `fsync` calls the WAL has issued - the metric that shows
    /// group commit is batching.
    pub fn flush_count(&self) -> u64 {
        self.journal.wal().flush_count()
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.is_some()
    }
}

fn validate_order(place: &PlaceOrder, market: &Market) -> Result<(), Rejection> {
    if place.quantity == 0 || !place.quantity.is_multiple_of(market.lot_size) {
        return Err(Rejection::InvalidQuantity);
    }
    if place.quantity < market.min_order_size {
        return Err(Rejection::BelowMinimumSize);
    }
    if market.max_order_quantity != 0 && place.quantity > market.max_order_quantity {
        return Err(Rejection::AboveMaximumQuantity);
    }
    // A market order's protection price is mandatory: reserving an unbounded
    // market notional is impossible, so there is always a price here.
    if place.price == 0 || !place.price.is_multiple_of(market.tick_size) {
        return Err(Rejection::InvalidPrice);
    }
    if market.min_price != 0 && place.price < market.min_price {
        return Err(Rejection::OutsidePriceCollar);
    }
    if market.max_price != 0 && place.price > market.max_price {
        return Err(Rejection::OutsidePriceCollar);
    }
    if place.post_only
        && (place.order_type != OrderType::Limit
            || place.time_in_force != TimeInForce::GoodTilCancelled)
    {
        return Err(Rejection::InvalidOrderOptions);
    }
    if place.order_type == OrderType::Market && place.time_in_force == TimeInForce::GoodTilCancelled
    {
        return Err(Rejection::InvalidOrderOptions);
    }
    Ok(())
}

fn map_match_error(error: MatchError) -> Rejection {
    match error {
        MatchError::InvalidQuantity => Rejection::InvalidQuantity,
        MatchError::InvalidPrice => Rejection::InvalidPrice,
        MatchError::InvalidOrderOptions => Rejection::InvalidOrderOptions,
        MatchError::DuplicateOrder => Rejection::DuplicateOrder,
        MatchError::OrderNotFound => Rejection::OrderNotFound,
        MatchError::OrderCapacity => Rejection::OrderCapacity,
        MatchError::PriceLevelCapacity => Rejection::PriceLevelCapacity,
        MatchError::WouldTakeLiquidity => Rejection::WouldTakeLiquidity,
        MatchError::NotFillable => Rejection::NotFillable,
        MatchError::MakerVisitLimit => Rejection::OrderWorkLimit,
        MatchError::FillBufferTooSmall { .. } | MatchError::InvalidConfiguration => {
            unreachable!("the fill buffer covers the maker limit and the book is configured")
        }
    }
}

/// Binds a WAL directory to a venue and its exact market definitions.
///
/// Startup compares this before serving. A mismatch fails closed rather than
/// replaying orders under different asset ids, ticks, lots, or capacities.
fn fingerprint(venue: &VenueConfig) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(STATE_SCHEMA.as_bytes());
    hasher.update(venue.venue_id.as_bytes());
    let mut markets: Vec<&Market> = venue.markets.iter().collect();
    markets.sort_unstable_by_key(|market| market.id);
    for market in markets {
        hasher.update(&market.id.0.to_le_bytes());
        hasher.update(&[market.clearing as u8]);
        hasher.update(market.symbol.as_bytes());
        hasher.update(&market.base_asset_id.0.to_le_bytes());
        hasher.update(&market.quote_asset_id.0.to_le_bytes());
        hasher.update(&market.tick_size.to_le_bytes());
        hasher.update(&market.lot_size.to_le_bytes());
        hasher.update(&market.min_order_size.to_le_bytes());
        hasher.update(&market.max_order_quantity.to_le_bytes());
        hasher.update(&market.min_price.to_le_bytes());
        hasher.update(&market.max_price.to_le_bytes());
        hasher.update(&market.max_orders.to_le_bytes());
        hasher.update(&market.max_price_levels.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

fn hex(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A stable identifier for a balance hold.
pub type Hold = ReservationId;
