//! Sustained committed throughput with and without Raft.
//!
//! Both cases use the same engine workload and 256-command ingress batches,
//! and neither stalls ingress on an earlier batch's durability - production
//! acks each venue when its own record commits while new commands keep
//! flowing. The single-node case keeps a bounded window of batches in
//! flight and completes only after every record's local fsync. The Raft
//! case uses
//! a real three-node cluster: every replica has its own WAL directory, Raft
//! messages cross persistent localhost TCP connections, entries are
//! group-fsynced on each node, and the leader is considered done only when
//! its quorum commit watermark reaches the last submitted command. Election,
//! initial venue/funding records, and shutdown are outside the timed interval.
//!
//! Loopback removes production LAN latency, while three WALs sharing one disk
//! add contention that separate hosts would not have. Treat the result as a
//! local comparison/regression number, not a deployment capacity claim.
//!
//! Each case also runs at weaker WAL sync levels (see `wal::SyncLevel` and
//! `docs/engine.md`), which is how Aeron-style deployments trade the
//! group-commit fsync for throughput: on quorum commit the guarantee falls
//! back to "in the page cache on a majority" rather than "forced to storage
//! on a majority".

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::{Duration, Instant};

use consensus::{DriverConfig, Peer, ReplicaDriver, WalStorage};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use engine::{
    AccountId, AssetId, Command, CommandId, Engine, EngineConfig, Funding, MarketId, OrderId,
    OrderType, PlaceOrder, Proposal, ReplicatedLog, SCALE, Side, SyncLevel, TimeInForce,
    VenueConfig, VenueId, WalTuning,
};
use tempfile::TempDir;
use tokio::task::JoinHandle;

const BTC: AssetId = AssetId(1);
const USD: AssetId = AssetId(2);
const MARKET: MarketId = MarketId(1);
const MAKER: AccountId = AccountId(1);
const TAKER: AccountId = AccountId(2);

// Match the production command-plane receive batch. Each server turn drains
// at most this many requests before giving Raft another turn.
const INGRESS_BATCH: u64 = 256;
// Ingress batches whose group commit may still be pending while later
// batches are submitted. Production acks each venue when its own record
// commits without stalling ingress, so the single-node case must not
// serialize every batch against its fsync. The window (64 * 256 = 16384
// queued entries) stays well under the WAL queue capacity, so a slow fsync
// applies backpressure here instead of failing appends with QueueFull.
const IN_FLIGHT_BATCHES: usize = 64;
// Criterion calibrates in logical iterations. One command per iteration made
// its early samples smaller than INGRESS_BATCH, turning this into a latency
// test with almost no group-commit amortization. Keep every logical iteration
// large enough to reach steady-state replication.
const COMMANDS_PER_ITERATION: u64 = 4096;
const PROPOSAL_QUEUE: usize = 8192;
const START_TIMEOUT: Duration = Duration::from_secs(10);

const VENUE: &str = r#"
venue_id = "raft-bench"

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
max_orders = 4096
max_price_levels = 16
"#;

fn command(sequence: u64) -> Command {
    let maker = sequence % 2 == 1;
    let venue = if maker { 1 } else { 2 };
    Command::Place(PlaceOrder {
        cmd_id: CommandId::new(VenueId(venue), sequence.div_ceil(2)),
        order_id: OrderId::new(VenueId(venue), sequence.div_ceil(2)),
        account: if maker { MAKER } else { TAKER },
        market_id: MARKET,
        side: if maker { Side::Sell } else { Side::Buy },
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price: 100 * SCALE,
        quantity: SCALE / 100,
        post_only: false,
        self_trade_prevention: false,
    })
}

fn venue() -> VenueConfig {
    VenueConfig::parse(VENUE).unwrap()
}

fn engine_config(dir: &Path, sync: SyncLevel) -> EngineConfig {
    let mut config = EngineConfig::new(dir, venue());
    config.wal = WalTuning {
        segment_max_bytes: 256 * 1024 * 1024,
        flush_interval: Duration::from_micros(200),
        max_batch: 4096,
        queue_capacity: 1 << 16,
        sync,
    };
    config
}

fn wal_config(dir: &Path, sync: SyncLevel) -> wal::WalConfig {
    let tuning = engine_config(dir, sync).wal;
    wal::WalConfig {
        dir: dir.to_path_buf(),
        segment_max_bytes: tuning.segment_max_bytes,
        flush_interval: tuning.flush_interval,
        max_batch: tuning.max_batch,
        queue_capacity: tuning.queue_capacity,
        sync: tuning.sync,
    }
}

fn free_addresses() -> [(u64, SocketAddr); 3] {
    // Keep every reservation open until all addresses are known so the OS
    // cannot hand the same just-released ephemeral port to another node.
    let listeners: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addresses = listeners
        .iter()
        .enumerate()
        .map(|(index, listener)| ((index + 1) as u64, listener.local_addr().unwrap()))
        .collect::<Vec<_>>();
    drop(listeners);
    addresses.try_into().unwrap()
}

struct Node {
    dir: PathBuf,
    sync: SyncLevel,
    driver: ReplicaDriver,
    storage: WalStorage,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    proposal_tx: SyncSender<Proposal>,
    engine: Option<Engine>,
}

struct LocalEngine {
    engine: Engine,
    // Retaining the root keeps the real WAL directory alive.
    _root: TempDir,
}

impl LocalEngine {
    async fn boot(sync: SyncLevel) -> Self {
        let root = tempfile::tempdir().unwrap();
        let mut engine = Engine::open(engine_config(root.path(), sync)).unwrap();
        engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(VenueId(0), 1),
                    account: MAKER,
                    asset: BTC,
                    amount: u128::MAX / 4,
                }),
                0,
            )
            .unwrap();
        engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(VenueId(0), 2),
                    account: TAKER,
                    asset: USD,
                    amount: u128::MAX / 4,
                }),
                0,
            )
            .unwrap()
            .confirm()
            .await
            .unwrap();
        Self {
            engine,
            _root: root,
        }
    }

    async fn run(&mut self, commands: u64) {
        let mut submitted = 0;
        let mut tails = VecDeque::with_capacity(IN_FLIGHT_BATCHES + 1);
        while submitted < commands {
            let batch_end = (submitted + INGRESS_BATCH).min(commands);
            let mut last_commit = None;
            while submitted < batch_end {
                submitted += 1;
                last_commit = Some(self.engine.submit(command(submitted), 0).unwrap());
            }
            // WAL durability is sequence ordered: commitment of a batch's
            // last record proves the whole ingress batch was locally fsynced.
            tails.push_back(last_commit.unwrap());
            if tails.len() > IN_FLIGHT_BATCHES {
                tails.pop_front().unwrap().confirm().await.unwrap();
            }
        }
        while let Some(tail) = tails.pop_front() {
            tail.confirm().await.unwrap();
        }
    }
}

impl Node {
    async fn start(
        id: u64,
        dir: PathBuf,
        addresses: &[(u64, SocketAddr); 3],
        sync: SyncLevel,
    ) -> Self {
        let voters = vec![1, 2, 3];
        let storage = WalStorage::open(wal_config(&dir, sync), voters).unwrap();
        let committed = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let (proposal_tx, proposal_rx) = sync_channel(PROPOSAL_QUEUE);
        let listen = addresses[(id - 1) as usize].1;
        let peers = addresses
            .iter()
            .filter(|(peer_id, _)| *peer_id != id)
            .map(|(peer_id, address)| Peer {
                id: *peer_id,
                address: *address,
            })
            .collect();
        let mut config = DriverConfig::new(id, listen, peers);
        config.bootstrap_campaign = id == 1;

        let driver = ReplicaDriver::start(
            config,
            storage.clone(),
            0,
            proposal_rx,
            committed.clone(),
            failed.clone(),
        )
        .await
        .unwrap();

        Self {
            dir,
            sync,
            driver,
            storage,
            committed,
            failed,
            proposal_tx,
            engine: None,
        }
    }

    fn open_engine(&mut self, leader: bool) {
        let replay_through = self
            .storage
            .recovered_hard_state()
            .commit
            .min(self.storage.last_log_index());
        let log = ReplicatedLog::new(
            self.storage.shared_wal(),
            self.storage.last_log_index() + 1,
            self.proposal_tx.clone(),
            PROPOSAL_QUEUE,
            self.committed.clone(),
            self.failed.clone(),
        );
        self.engine = Some(
            Engine::open_replicated(
                engine_config(&self.dir, self.sync),
                log,
                replay_through,
                leader,
            )
            .unwrap(),
        );
    }

    async fn pump(&mut self) {
        let entries = self.driver.poll().await.unwrap();
        if let Some(engine) = self.engine.as_mut() {
            for entry in entries {
                engine.apply_committed(entry.index, &entry.payload).unwrap();
            }
        }
    }
}

struct Follower {
    stop: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl Follower {
    fn spawn(mut node: Node) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_task = stop.clone();
        let task = tokio::spawn(async move {
            while !stop_task.load(Ordering::Acquire) {
                node.pump().await;
                // DIAGNOSTIC: a short idle sleep instead of a busy yield, to
                // test whether spin-polling starves the TCP peer I/O tasks.
                tokio::time::sleep(Duration::from_micros(50)).await;
            }
            node.driver.shutdown().await;
        });
        Self { stop, task }
    }

    async fn shutdown(self) {
        self.stop.store(true, Ordering::Release);
        self.task.await.unwrap();
    }
}

struct Cluster {
    // Retaining the root keeps all three real WAL directories alive.
    _root: TempDir,
    leader: Node,
    followers: [Follower; 2],
}

impl Cluster {
    async fn boot(sync: SyncLevel) -> Self {
        let root = tempfile::tempdir().unwrap();
        let addresses = free_addresses();
        let mut nodes = [
            Node::start(1, root.path().join("node-1"), &addresses, sync).await,
            Node::start(2, root.path().join("node-2"), &addresses, sync).await,
            Node::start(3, root.path().join("node-3"), &addresses, sync).await,
        ];

        let started = Instant::now();
        loop {
            let [first, second, third] = &mut nodes;
            tokio::join!(first.pump(), second.pump(), third.pump());
            if nodes[0].driver.leader_ready() {
                break;
            }
            assert!(
                started.elapsed() < START_TIMEOUT,
                "timed out electing the benchmark leader"
            );
            tokio::task::yield_now().await;
        }

        for (index, node) in nodes.iter_mut().enumerate() {
            node.open_engine(index == 0);
        }
        let [leader, follower_1, follower_2] = nodes;
        let followers = [Follower::spawn(follower_1), Follower::spawn(follower_2)];
        let mut cluster = Self {
            _root: root,
            leader,
            followers,
        };

        // Commit the venue binding proposed while the leader engine opened.
        let binding = cluster.leader.engine.as_ref().unwrap().applied_through();
        cluster.drive_until(binding).await;
        cluster.fund().await;
        cluster
    }

    async fn drive_until(&mut self, sequence: u64) {
        while self.leader.committed.load(Ordering::Acquire) < sequence {
            self.leader.pump().await;
            tokio::task::yield_now().await;
        }
    }

    async fn fund(&mut self) {
        let engine = self.leader.engine.as_mut().unwrap();
        let maker = engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(VenueId(0), 1),
                    account: MAKER,
                    asset: BTC,
                    amount: u128::MAX / 4,
                }),
                0,
            )
            .unwrap();
        let taker = engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(VenueId(0), 2),
                    account: TAKER,
                    asset: USD,
                    amount: u128::MAX / 4,
                }),
                0,
            )
            .unwrap();
        debug_assert!(maker.sequence < taker.sequence);
        self.drive_until(taker.sequence).await;
    }

    async fn run(&mut self, commands: u64) {
        let mut submitted = 0;
        let mut last_sequence = self.leader.engine.as_ref().unwrap().applied_through();
        while submitted < commands {
            let batch_end = (submitted + INGRESS_BATCH).min(commands);
            let engine = self.leader.engine.as_mut().unwrap();
            while submitted < batch_end {
                submitted += 1;
                last_sequence = engine.submit(command(submitted), 0).unwrap().sequence;
            }
            self.leader.pump().await;
            tokio::task::yield_now().await;
        }
        self.drive_until(last_sequence).await;
    }

    async fn shutdown(self) {
        let Self {
            leader,
            followers,
            _root,
        } = self;
        leader.driver.shutdown().await;
        let [first, second] = followers;
        tokio::join!(first.shutdown(), second.shutdown());
        drop(_root);
    }
}

/// A1 validation: the leader's driver pumps in its own task, decoupled from
/// the submit loop. `submit` only queues proposals; the driver advances the
/// commit watermark independently and continuously, instead of being pumped
/// once per 256-command ingress batch. This models the production target where
/// the consensus driver owns its own thread and the matching thread never
/// blocks on it. Everything else (three real WALs, TCP peer plane, follower
/// fsync + apply) is identical to `Cluster`.
struct DecoupledCluster {
    _root: TempDir,
    engine: Engine,
    committed: Arc<AtomicU64>,
    leader_stop: Arc<AtomicBool>,
    leader_task: JoinHandle<()>,
    followers: [Follower; 2],
    leader_counters: Arc<consensus::DriverCounters>,
    follower_counters: Arc<consensus::DriverCounters>,
    run_started: Option<Instant>,
    run_commands: u64,
}

impl DecoupledCluster {
    async fn boot(sync: SyncLevel) -> Self {
        let root = tempfile::tempdir().unwrap();
        let addresses = free_addresses();
        let mut nodes = [
            Node::start(1, root.path().join("node-1"), &addresses, sync).await,
            Node::start(2, root.path().join("node-2"), &addresses, sync).await,
            Node::start(3, root.path().join("node-3"), &addresses, sync).await,
        ];

        let started = Instant::now();
        loop {
            let [first, second, third] = &mut nodes;
            tokio::join!(first.pump(), second.pump(), third.pump());
            if nodes[0].driver.leader_ready() {
                break;
            }
            assert!(
                started.elapsed() < START_TIMEOUT,
                "timed out electing the benchmark leader"
            );
            tokio::task::yield_now().await;
        }

        for (index, node) in nodes.iter_mut().enumerate() {
            node.open_engine(index == 0);
        }
        let [leader, follower_1, follower_2] = nodes;
        let follower_counters = follower_1.driver.counters();
        let followers = [Follower::spawn(follower_1), Follower::spawn(follower_2)];

        // Split the leader: its engine stays on this task to receive `submit`s,
        // while its driver self-pumps in its own task, advancing `committed`.
        let Node {
            mut driver,
            engine,
            committed,
            ..
        } = leader;
        let leader_counters = driver.counters();
        let engine = engine.expect("leader engine opened above");
        let leader_stop = Arc::new(AtomicBool::new(false));
        let stop = leader_stop.clone();
        let leader_task = tokio::spawn(async move {
            while !stop.load(Ordering::Acquire) {
                // The leader already applied these speculatively at submit time;
                // dropping them here matches `apply_committed` skipping them.
                let _ = driver.poll().await.unwrap();
                // DIAGNOSTIC: short idle sleep instead of a busy yield.
                tokio::time::sleep(Duration::from_micros(50)).await;
            }
            driver.shutdown().await;
        });

        let mut cluster = Self {
            _root: root,
            engine,
            committed,
            leader_stop,
            leader_task,
            followers,
            leader_counters,
            follower_counters,
            run_started: None,
            run_commands: 0,
        };

        // Commit the venue binding proposed while the leader engine opened, and
        // the two funding deposits, by waiting on the self-pumping watermark.
        let binding = cluster.engine.applied_through();
        cluster.wait_committed(binding).await;
        cluster.fund().await;
        cluster
    }

    async fn wait_committed(&self, sequence: u64) {
        let started = Instant::now();
        while self.committed.load(Ordering::Acquire) < sequence {
            tokio::task::yield_now().await;
            assert!(
                started.elapsed() < START_TIMEOUT,
                "timed out waiting for commit watermark"
            );
        }
    }

    async fn fund(&mut self) {
        let maker = self
            .engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(VenueId(0), 1),
                    account: MAKER,
                    asset: BTC,
                    amount: u128::MAX / 4,
                }),
                0,
            )
            .unwrap();
        let taker = self
            .engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(VenueId(0), 2),
                    account: TAKER,
                    asset: USD,
                    amount: u128::MAX / 4,
                }),
                0,
            )
            .unwrap();
        debug_assert!(maker.sequence < taker.sequence);
        self.wait_committed(taker.sequence).await;
    }

    async fn run(&mut self, commands: u64) {
        // Bound how far submission may race ahead of the self-pumping driver so
        // the bounded proposal channel (PROPOSAL_QUEUE) never overflows. This
        // is backpressure, exactly as production applies it per venue; it keeps
        // a deep pipeline without unbounded queueing.
        const IN_FLIGHT_WINDOW: u64 = (PROPOSAL_QUEUE as u64) / 2;
        let mut submitted = 0;
        let mut last_sequence = self.engine.applied_through();
        self.run_started = Some(Instant::now());
        self.run_commands = commands;
        while submitted < commands {
            submitted += 1;
            last_sequence = self.engine.submit(command(submitted), 0).unwrap().sequence;
            if submitted % INGRESS_BATCH == 0 {
                while last_sequence.saturating_sub(self.committed.load(Ordering::Acquire))
                    > IN_FLIGHT_WINDOW
                {
                    tokio::task::yield_now().await;
                }
            }
        }
        self.wait_committed(last_sequence).await;
    }

    async fn shutdown(self) {
        self.report_counters();
        self.leader_stop.store(true, Ordering::Release);
        self.leader_task.await.unwrap();
        let [first, second] = self.followers;
        tokio::join!(first.shutdown(), second.shutdown());
        drop(self._root);
    }

    fn report_counters(&self) {
        let elapsed = self
            .run_started
            .map(|at| at.elapsed().as_secs_f64())
            .unwrap_or(0.0);
        let dump = |label: &str, c: &consensus::DriverCounters| {
            let polls = c.polls.load(Ordering::Relaxed).max(1);
            let readies = c.readies.load(Ordering::Relaxed);
            let committed = c.committed.load(Ordering::Relaxed);
            let proposals = c.proposals.load(Ordering::Relaxed);
            let stepped = c.msgs_stepped.load(Ordering::Relaxed);
            let sent = c.msgs_sent.load(Ordering::Relaxed);
            let append_entries = c.append_entries.load(Ordering::Relaxed).max(1);
            let append_nanos = c.append_nanos.load(Ordering::Relaxed);
            let poll_nanos = c.poll_nanos.load(Ordering::Relaxed);
            eprintln!(
                "  [{label:>8}] polls={polls} readies={readies} ({:.1}%) \
                 committed={committed} proposals={proposals} \
                 stepped={stepped} sent={sent} \
                 committed/poll={:.2} entries/ready={:.1} \
                 append={:.1}us/batch poll_avg={:.1}us",
                100.0 * readies as f64 / polls as f64,
                committed as f64 / polls as f64,
                append_entries as f64 / readies.max(1) as f64,
                append_nanos as f64 / 1000.0 / readies.max(1) as f64,
                poll_nanos as f64 / 1000.0 / polls as f64,
            );
        };
        eprintln!(
            "=== decoupled counters (run {:.3}s, {} cmds, {:.0}/s) ===",
            elapsed,
            self.run_commands,
            self.run_commands as f64 / elapsed.max(1e-9),
        );
        dump("leader", &self.leader_counters);
        dump("follower", &self.follower_counters);
    }
}

fn committed_throughput(criterion: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let mut group = criterion.benchmark_group("commit");
    group.throughput(Throughput::Elements(COMMANDS_PER_ITERATION));
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(20));
    // The sync-level spread quantifies what the group-commit boundary costs:
    // `data` is the classical power-loss-durable WAL, `barrier` is the macOS
    // ordered-write middle ground, and `page_cache` is Aeron's sync.level=0,
    // where the boundary is free and commitment rests on the OS (and, in the
    // Raft case, on the quorum) rather than on storage.
    for (name, sync) in [
        ("single_node_local_fsync", SyncLevel::Data),
        ("single_node_barrier_fsync", SyncLevel::Barrier),
        ("single_node_page_cache", SyncLevel::PageCache),
    ] {
        group.bench_function(name, |bencher| {
            bencher.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut engine = LocalEngine::boot(sync).await;
                    let started = Instant::now();
                    engine
                        .run(
                            iterations
                                .checked_mul(COMMANDS_PER_ITERATION)
                                .expect("benchmark command count overflow"),
                        )
                        .await;
                    started.elapsed()
                })
            });
        });
    }
    for (name, sync) in [
        ("three_node_raft_quorum", SyncLevel::Data),
        ("three_node_raft_page_cache", SyncLevel::PageCache),
    ] {
        group.bench_function(name, |bencher| {
            bencher.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut cluster = Cluster::boot(sync).await;
                    let started = Instant::now();
                    cluster
                        .run(
                            iterations
                                .checked_mul(COMMANDS_PER_ITERATION)
                                .expect("benchmark command count overflow"),
                        )
                        .await;
                    let elapsed = started.elapsed();
                    cluster.shutdown().await;
                    elapsed
                })
            });
        });
    }
    for (name, sync) in [
        ("three_node_raft_quorum_decoupled", SyncLevel::Data),
        ("three_node_raft_page_cache_decoupled", SyncLevel::PageCache),
    ] {
        group.bench_function(name, |bencher| {
            bencher.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut cluster = DecoupledCluster::boot(sync).await;
                    let started = Instant::now();
                    cluster
                        .run(
                            iterations
                                .checked_mul(COMMANDS_PER_ITERATION)
                                .expect("benchmark command count overflow"),
                        )
                        .await;
                    let elapsed = started.elapsed();
                    cluster.shutdown().await;
                    elapsed
                })
            });
        });
    }
    group.finish();
}

criterion_group!(benches, committed_throughput);
criterion_main!(benches);
