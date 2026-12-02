//! A1 (`docs/replication-throughput.md`): the same three-node replication the
//! cluster suite proves, but driven through [`DriverService`] — each node's
//! `ReplicaDriver` runs on its own thread while this test only submits records,
//! drains committed entries, and reads the commit watermark, exactly as the
//! server's matching loop does once the driver is off it. Asserts quorum
//! commit, follower convergence, and that the decoupled path sustains
//! throughput end-to-end without deadlocking (the rate is printed, not
//! asserted, so it stays meaningful in both debug and release).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::{Duration, Instant};

use consensus::{DriverConfig, DriverService, Peer, WalStorage};
use engine::{
    AccountId, Amount, AssetId, Command, CommandId, Engine, EngineConfig, Funding, MarketId,
    OrderId, OrderType, PlaceOrder, Proposal, ReplicatedLog, SCALE, Side, TimeInForce, VenueConfig,
    VenueId, WalTuning,
};

const BTC: AssetId = AssetId(1);
const USD: AssetId = AssetId(2);
const MARKET: MarketId = MarketId(1);
const SELLER: AccountId = AccountId(10);
const BUYER: AccountId = AccountId(20);

const PROPOSAL_QUEUE: usize = 8192;
const DRIVE_TIMEOUT: Duration = Duration::from_secs(20);
const TS: u64 = 1_700_000_000_000;

const VENUE_TOML: &str = r#"
venue_id = "service-venue"

[[market]]
id = 1
symbol = "BTC-USD"
base_asset_id = 1
base_asset = "BTC"
quote_asset_id = 2
quote_asset = "USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 64
max_price_levels = 16
"#;

fn venue() -> VenueConfig {
    VenueConfig::parse(VENUE_TOML).unwrap()
}

fn engine_config(dir: &Path) -> EngineConfig {
    let mut config = EngineConfig::new(dir, venue());
    config.wal = WalTuning {
        segment_max_bytes: 256 * 1024 * 1024,
        flush_interval: Duration::from_micros(200),
        max_batch: 4096,
        queue_capacity: 1 << 16,
        sync: wal::SyncLevel::PageCache,
    };
    config
}

fn wal_config(dir: &Path) -> wal::WalConfig {
    let tuning = engine_config(dir).wal;
    wal::WalConfig {
        dir: dir.to_path_buf(),
        segment_max_bytes: tuning.segment_max_bytes,
        flush_interval: tuning.flush_interval,
        max_batch: tuning.max_batch,
        queue_capacity: tuning.queue_capacity,
        sync: tuning.sync,
    }
}

fn price(units: u64) -> u64 {
    units * SCALE
}

fn qty_millis(thousandths: u64) -> u64 {
    thousandths * SCALE / 1000
}

fn amt(units: u64) -> Amount {
    Amount::from(units * SCALE)
}

fn cmd(venue: u32, sequence: u64) -> CommandId {
    CommandId::new(VenueId(venue), sequence)
}

fn deposit(cmd_id: CommandId, account: AccountId, asset: AssetId, amount: u64) -> Command {
    Command::Deposit(Funding {
        cmd_id,
        account,
        asset,
        amount: amt(amount),
    })
}

fn limit(
    cmd_id: CommandId,
    order_sequence: u64,
    account: AccountId,
    side: Side,
    limit_price: u64,
    quantity: u64,
) -> Command {
    Command::Place(PlaceOrder {
        cmd_id,
        order_id: OrderId::new(VenueId(cmd_id.venue.0), order_sequence),
        account,
        market_id: MARKET,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price: limit_price,
        quantity,
        post_only: false,
        self_trade_prevention: false,
    })
}

fn free_addresses(count: usize) -> Vec<SocketAddr> {
    (0..count)
        .map(|_| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        })
        .collect()
}

/// A node whose consensus runs on a `DriverService` thread. The test side holds
/// only the engine, the proposal sender, the committed watermark, and the
/// published `DriverShared` — the matching-thread surface, nothing more.
struct ServiceNode {
    dir: PathBuf,
    service: DriverService,
    storage: WalStorage,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    proposal_tx: SyncSender<Proposal>,
    engine: Option<Engine>,
    snapshot_gen: u64,
}

impl ServiceNode {
    fn start(id: u64, dir: PathBuf, addresses: &[(u64, SocketAddr)], bootstrap: bool) -> Self {
        let mut voters: Vec<u64> = addresses.iter().map(|(peer_id, _)| *peer_id).collect();
        voters.sort_unstable();
        let storage = WalStorage::open(wal_config(&dir), voters).unwrap();
        let replay_through = storage
            .recovered_hard_state()
            .commit
            .min(storage.last_log_index());
        let committed = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let (proposal_tx, proposal_rx) = sync_channel(PROPOSAL_QUEUE);

        let listen = addresses
            .iter()
            .find(|(peer_id, _)| *peer_id == id)
            .expect("own address present")
            .1;
        let peers = addresses
            .iter()
            .filter(|(peer_id, _)| *peer_id != id)
            .map(|(peer_id, address)| Peer {
                id: *peer_id,
                address: *address,
            })
            .collect();
        let mut config = DriverConfig::new(id, listen, peers);
        config.bootstrap_campaign = bootstrap;
        config.tick_interval = Duration::from_millis(20);
        config.campaign_interval = Duration::from_millis(100);

        let service = DriverService::spawn(
            config,
            storage.clone(),
            replay_through,
            proposal_rx,
            committed.clone(),
            failed.clone(),
        )
        .unwrap();

        Self {
            dir,
            service,
            storage,
            committed,
            failed,
            proposal_tx,
            engine: None,
            snapshot_gen: 0,
        }
    }

    fn replicated_log(&self, next_sequence: u64) -> ReplicatedLog {
        ReplicatedLog::new(
            self.storage.shared_wal(),
            next_sequence,
            self.proposal_tx.clone(),
            PROPOSAL_QUEUE,
            self.committed.clone(),
            self.failed.clone(),
        )
    }

    fn open_leader_engine(&mut self) {
        let shared = self.service.shared();
        assert!(shared.leader_ready(), "leader engine needs leadership");
        let log = self.replicated_log(shared.last_index() + 1);
        self.engine = Some(
            Engine::open_replicated(engine_config(&self.dir), log, shared.commit_index(), true)
                .unwrap(),
        );
    }

    fn open_follower_engine(&mut self) {
        let replay_through = self
            .storage
            .recovered_hard_state()
            .commit
            .min(self.storage.last_log_index());
        let log = self.replicated_log(self.storage.last_log_index() + 1);
        self.engine = Some(
            Engine::open_replicated(engine_config(&self.dir), log, replay_through, false).unwrap(),
        );
    }

    /// Drain and apply whatever the service has committed since the last call.
    /// A snapshot install (not exercised here) would rebuild the follower
    /// engine first, mirroring the server loop.
    fn pump_apply(&mut self) {
        let generation = self.service.shared().installed_snapshot_generation();
        if generation != self.snapshot_gen {
            self.snapshot_gen = generation;
            self.open_follower_engine();
        }
        let mut entries = Vec::new();
        self.service.drain_committed(&mut entries);
        if let Some(engine) = self.engine.as_mut() {
            for entry in entries {
                engine.apply_committed(entry.index, &entry.payload).unwrap();
            }
        }
    }

    fn engine(&self) -> &Engine {
        self.engine.as_ref().expect("engine opened")
    }

    fn engine_mut(&mut self) -> &mut Engine {
        self.engine.as_mut().expect("engine opened")
    }
}

/// Boots three service-backed nodes and returns them with node 1 leading and
/// every engine open.
fn boot(root: &Path) -> Vec<ServiceNode> {
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut nodes = vec![
        ServiceNode::start(1, root.join("node-1"), &addresses, true),
        ServiceNode::start(2, root.join("node-2"), &addresses, false),
        ServiceNode::start(3, root.join("node-3"), &addresses, false),
    ];

    let deadline = Instant::now() + DRIVE_TIMEOUT;
    while !nodes[0].service.shared().leader_ready() {
        assert!(
            Instant::now() < deadline,
            "timed out electing the bootstrap leader"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    nodes[0].open_leader_engine();
    nodes[1].open_follower_engine();
    nodes[2].open_follower_engine();
    nodes
}

/// Drives every node's apply side until the quorum watermark and all follower
/// engines have reached `sequence`.
fn drive_until_committed(nodes: &mut [ServiceNode], sequence: u64) {
    let deadline = Instant::now() + DRIVE_TIMEOUT;
    loop {
        for node in nodes.iter_mut() {
            node.pump_apply();
        }
        let committed = nodes[0].committed.load(Ordering::Acquire) >= sequence;
        let applied = nodes
            .iter()
            .all(|n| n.engine().applied_through() >= sequence);
        if committed && applied {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out driving commit to sequence {sequence}"
        );
        std::thread::yield_now();
    }
}

fn commit_on_leader(nodes: &mut [ServiceNode], command: Command) -> u64 {
    let sequence = nodes[0].engine_mut().submit(command, TS).unwrap().sequence;
    drive_until_committed(nodes, sequence);
    sequence
}

fn assert_converged(a: &Engine, b: &Engine) {
    assert_eq!(a.applied_through(), b.applied_through());
    for account in [SELLER, BUYER] {
        for asset in [BTC, USD] {
            assert_eq!(
                a.balance(account, asset),
                b.balance(account, asset),
                "balance diverged for account {account:?} asset {asset:?}"
            );
        }
    }
    assert_eq!(a.best_bid(MARKET), b.best_bid(MARKET));
    assert_eq!(a.best_ask(MARKET), b.best_ask(MARKET));
}

#[test]
fn services_commit_and_followers_converge() {
    let root = tempfile::tempdir().unwrap();
    let mut nodes = boot(root.path());

    commit_on_leader(&mut nodes, deposit(cmd(1, 1), SELLER, BTC, 10));
    commit_on_leader(&mut nodes, deposit(cmd(1, 2), BUYER, USD, 10_000));
    commit_on_leader(
        &mut nodes,
        limit(
            cmd(2, 1),
            1,
            SELLER,
            Side::Sell,
            price(100),
            qty_millis(4000),
        ),
    );
    commit_on_leader(
        &mut nodes,
        limit(cmd(3, 1), 1, BUYER, Side::Buy, price(100), qty_millis(3000)),
    );

    // The buyer paid 300 USD for 3 BTC; the seller's remaining 1 BTC rests.
    let leader = nodes[0].engine();
    assert_eq!(leader.balance(BUYER, BTC).available, amt(3));
    assert_eq!(leader.balance(SELLER, USD).available, amt(300));
    assert_eq!(
        leader.best_ask(MARKET),
        Some((price(100), u128::from(qty_millis(1000))))
    );

    assert_converged(nodes[0].engine(), nodes[1].engine());
    assert_converged(nodes[0].engine(), nodes[2].engine());

    for node in nodes {
        node.service.shutdown();
    }
}

#[test]
fn services_sustain_decoupled_throughput() {
    let root = tempfile::tempdir().unwrap();
    let mut nodes = boot(root.path());
    commit_on_leader(&mut nodes, deposit(cmd(1, 1), SELLER, BTC, 10_000_000));

    const COMMANDS: u64 = 10_000;
    // Bound how far submission may race ahead of the committed watermark so the
    // bounded proposal channel never overflows — the same backpressure a venue
    // gateway applies in production.
    const IN_FLIGHT_WINDOW: u64 = (PROPOSAL_QUEUE as u64) / 2;

    let started = Instant::now();
    let mut last_sequence = nodes[0].engine().applied_through();
    for i in 0..COMMANDS {
        last_sequence = nodes[0]
            .engine_mut()
            .submit(deposit(cmd(1, 100 + i), SELLER, BTC, 1), TS)
            .unwrap()
            .sequence;
        if i % 256 == 0 {
            let deadline = Instant::now() + DRIVE_TIMEOUT;
            while last_sequence.saturating_sub(nodes[0].committed.load(Ordering::Acquire))
                > IN_FLIGHT_WINDOW
            {
                for node in nodes.iter_mut() {
                    node.pump_apply();
                }
                assert!(Instant::now() < deadline, "backpressure stalled");
                std::thread::yield_now();
            }
        }
    }
    drive_until_committed(&mut nodes, last_sequence);
    let elapsed = started.elapsed();

    eprintln!(
        "DriverService committed {COMMANDS} commands in {elapsed:?} = {:.0}/s",
        COMMANDS as f64 / elapsed.as_secs_f64(),
    );

    // Followers converged on the full stream.
    assert!(nodes[1].engine().applied_through() >= last_sequence);
    assert!(nodes[2].engine().applied_through() >= last_sequence);

    for node in nodes {
        node.service.shutdown();
    }
}
