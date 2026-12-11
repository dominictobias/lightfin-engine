//! Three-node replication tests over localhost TCP (phase 4 of
//! `docs/replication.md`): automatic elections, quorum commit gating every
//! acknowledgement, follower convergence through the shared apply path,
//! stalls without quorum, and automatic failover after a leader is lost.
//!
//! Elections are real: one node carries `bootstrap_campaign` so a fresh
//! cluster elects promptly, but leadership after that (including failover)
//! is won purely on the randomized election timeout and log freshness. Tests
//! discover the current leader through `leader_ready` rather than assuming a
//! fixed node.
//!
//! Convergence is always asserted through observable queries (open orders,
//! book tops, applied sequence), never raw state bytes.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::{Duration, Instant};

use consensus::{DriverConfig, Peer, ReplicaDriver, VoterReplacement, WalStorage};
use engine::{
    AccountId, Command, CommandId, Commit, Engine, EngineConfig, MarketChange, MarketId,
    MarketStatus, OrderId, OrderType, Outcome, PlaceOrder, Proposal, Rejection, ReplicatedLog,
    SCALE, Side, TimeInForce, VenueConfig, VenueId, WalTuning,
};
use lightfin_protocol::{AccountEvent, MarketEvent};
use lightfin_transport::{RecoveryCursor, replay_private_events, replay_public_events};
use raft::Storage;

const MARKET: MarketId = MarketId(1);
const SELLER: AccountId = AccountId(10);
const BUYER: AccountId = AccountId(20);

const PROPOSAL_QUEUE: usize = 1024;
const DRIVE_TIMEOUT: Duration = Duration::from_secs(10);

const VENUE_TOML: &str = r#"
venue_id = "cluster-venue"

[[market]]
id = 1
symbol = "BTC-USD"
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
        segment_max_bytes: 4096,
        flush_interval: Duration::from_millis(1),
        max_batch: 64,
        queue_capacity: wal::DEFAULT_QUEUE_CAPACITY,
        sync: wal::SyncLevel::Data,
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

fn cmd(venue: u32, sequence: u64) -> CommandId {
    CommandId::new(VenueId(venue), sequence)
}

fn resting_bid(cmd_id: CommandId, account: AccountId, units: u64) -> Command {
    limit(
        cmd_id,
        cmd_id.sequence + 100,
        account,
        Side::Buy,
        price(1),
        price(units),
    )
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

/// Reserves distinct localhost ports by binding to :0 and releasing them.
/// A racing process could steal one before the node binds it, but tests
/// bind immediately after.
fn free_addresses(count: usize) -> Vec<SocketAddr> {
    (0..count)
        .map(|_| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        })
        .collect()
}

struct Node {
    id: u64,
    dir: PathBuf,
    driver: ReplicaDriver,
    storage: WalStorage,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    proposal_tx: SyncSender<Proposal>,
    engine: Option<Engine>,
    confirmed_reads: Vec<(u64, u64)>,
    snapshot_installs: u64,
}

impl Node {
    /// Starts (or restarts) a node's replication stack over `dir`. The
    /// engine is opened separately: leaders must wait for leadership first.
    async fn start(
        id: u64,
        dir: PathBuf,
        addresses: &[(u64, SocketAddr)],
        bootstrap_campaign: bool,
    ) -> Self {
        Self::start_with_replacement(id, dir, addresses, bootstrap_campaign, None).await
    }

    async fn start_with_replacement(
        id: u64,
        dir: PathBuf,
        addresses: &[(u64, SocketAddr)],
        bootstrap_campaign: bool,
        replacement: Option<VoterReplacement>,
    ) -> Self {
        let mut voters: Vec<u64> = addresses.iter().map(|(id, _)| *id).collect();
        if let Some(plan) = replacement {
            if id == plan.joining {
                voters.clear();
            } else {
                voters.retain(|id| *id != plan.joining);
            }
        }
        voters.sort_unstable();
        let storage = WalStorage::open(wal_config(&dir), voters).unwrap();
        let replay_through = storage
            .recovered_hard_state()
            .commit
            .min(storage.last_log_index());
        let committed = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let (proposal_tx, proposal_rx) = std::sync::mpsc::sync_channel(PROPOSAL_QUEUE);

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
        config.bootstrap_campaign = bootstrap_campaign;
        config.replacement = replacement;
        // These tests pin a fixed leader and drive the cluster in bursts;
        // check_quorum plus fast bursty ticks would depose a healthy leader.
        // The deposed-live-leader path is exercised by the server-level loop.
        config.check_quorum = false;
        config.tick_interval = Duration::from_millis(10);
        config.campaign_interval = Duration::from_millis(200);

        let driver = ReplicaDriver::start(
            config,
            storage.clone(),
            replay_through,
            proposal_rx,
            committed.clone(),
            failed.clone(),
        )
        .await
        .unwrap();

        Self {
            id,
            dir,
            driver,
            storage,
            committed,
            failed,
            proposal_tx,
            engine: None,
            confirmed_reads: Vec::new(),
            snapshot_installs: 0,
        }
    }

    fn confirmed_read(&self, token: u64) -> Option<u64> {
        self.confirmed_reads
            .iter()
            .find(|(t, _)| *t == token)
            .map(|(_, index)| *index)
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
        assert!(self.driver.leader_ready(), "leader engine needs leadership");
        let log = self.replicated_log(self.driver.last_index() + 1);
        let engine = Engine::open_replicated(
            engine_config(&self.dir),
            log,
            self.driver.commit_index(),
            true,
        )
        .unwrap();
        self.engine = Some(engine);
    }

    fn open_follower_engine(&mut self) {
        let replay_through = self
            .storage
            .recovered_hard_state()
            .commit
            .min(self.storage.last_log_index());
        let log = self.replicated_log(self.storage.last_log_index() + 1);
        let engine =
            Engine::open_replicated(engine_config(&self.dir), log, replay_through, false).unwrap();
        self.engine = Some(engine);
    }

    fn engine(&self) -> &Engine {
        self.engine.as_ref().expect("engine opened")
    }

    fn engine_mut(&mut self) -> &mut Engine {
        self.engine.as_mut().expect("engine opened")
    }

    /// One replication turn: poll the driver and apply whatever committed. A
    /// snapshot installed this turn fast-forwarded a lagging replica past its
    /// compacted log, so its engine is rebuilt from the snapshot before the
    /// streamed suffix is applied (mirroring the server loop).
    async fn pump(&mut self) {
        let entries = self.driver.poll().await.unwrap();
        if self.driver.take_installed_snapshot().is_some() {
            self.snapshot_installs += 1;
            self.open_follower_engine();
        }
        if let Some(engine) = self.engine.as_mut() {
            for entry in entries {
                engine.apply_committed(entry.index, &entry.payload).unwrap();
            }
        }
        self.confirmed_reads
            .extend(self.driver.take_confirmed_reads());
    }

    async fn stop(self) -> PathBuf {
        self.driver.shutdown().await;
        // Engine and storage drop here; the WAL drains before releasing
        // the directory, so a restart can safely reopen it.
        self.dir
    }
}

struct Cluster {
    nodes: Vec<Node>,
}

impl Cluster {
    async fn pump_all(&mut self) {
        for node in &mut self.nodes {
            node.pump().await;
        }
    }

    async fn drive_until(&mut self, what: &str, predicate: impl Fn(&Cluster) -> bool) {
        let started = Instant::now();
        loop {
            self.pump_all().await;
            if predicate(self) {
                return;
            }
            assert!(
                started.elapsed() < DRIVE_TIMEOUT,
                "timed out driving cluster until: {what}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// The id of a present node that leads and has committed its term
    /// barrier, if any. `leader_ready` (not just `is_leader`) so callers can
    /// safely open a leader engine and assign the next log index.
    fn ready_leader(&self) -> Option<u64> {
        self.nodes
            .iter()
            .find(|node| node.driver.leader_ready())
            .map(|node| node.id)
    }

    /// Drives the cluster until some present node is a ready leader, then
    /// opens its leader engine and returns its id.
    async fn drive_until_leader(&mut self) -> u64 {
        self.drive_until("a leader is elected and its barrier committed", |cluster| {
            cluster.ready_leader().is_some()
        })
        .await;
        let leader = self.ready_leader().expect("just asserted a ready leader");
        self.node_mut(leader).open_leader_engine();
        leader
    }

    fn node(&self, id: u64) -> &Node {
        self.nodes.iter().find(|node| node.id == id).unwrap()
    }

    fn node_mut(&mut self, id: u64) -> &mut Node {
        self.nodes.iter_mut().find(|node| node.id == id).unwrap()
    }

    async fn remove(&mut self, id: u64) -> PathBuf {
        let position = self.nodes.iter().position(|node| node.id == id).unwrap();
        self.nodes.remove(position).stop().await
    }

    /// Submits on the leader and drives the cluster until every present
    /// node has committed and applied it.
    async fn commit_on_leader(&mut self, leader: u64, command: Command) -> Commit {
        let commit = self
            .node_mut(leader)
            .engine_mut()
            .submit(command, 1_700_000_000_000)
            .unwrap();
        let sequence = commit.sequence;
        self.drive_until("command committed everywhere", |cluster| {
            cluster.nodes.iter().all(|node| {
                node.committed.load(Ordering::Acquire) >= sequence
                    && node
                        .engine
                        .as_ref()
                        .is_none_or(|engine| engine.applied_through() >= sequence)
            })
        })
        .await;
        commit
    }
}

/// Boots a fresh three-node cluster. Node 1 carries `bootstrap_campaign` so
/// it wins the first election promptly and deterministically; it opens a
/// leader engine serving commands, nodes 2 and 3 open follower engines with
/// warm state. Elections are nonetheless real - later failover is automatic.
async fn boot_cluster(root: &Path, addresses: &[(u64, SocketAddr)]) -> Cluster {
    let mut nodes = Vec::new();
    for (id, _) in addresses {
        nodes.push(Node::start(*id, root.join(format!("node-{id}")), addresses, *id == 1).await);
    }
    let mut cluster = Cluster { nodes };
    let leader = cluster.drive_until_leader().await;
    assert_eq!(
        leader, 1,
        "the bootstrap node should win the first election"
    );
    cluster.node_mut(2).open_follower_engine();
    cluster.node_mut(3).open_follower_engine();
    cluster
}

fn assert_converged(a: &Engine, b: &Engine) {
    assert_eq!(a.reconciliation().unwrap(), b.reconciliation().unwrap());
    assert_eq!(a.best_bid(MARKET), b.best_bid(MARKET));
    assert_eq!(a.best_ask(MARKET), b.best_ask(MARKET));
}

#[tokio::test]
async fn quorum_commits_flow_and_followers_converge() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;

    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 1), SELLER, 10))
        .await;
    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 2), BUYER, 10_000))
        .await;
    cluster
        .commit_on_leader(
            1,
            limit(
                cmd(2, 1),
                1,
                SELLER,
                Side::Sell,
                price(100),
                qty_millis(4000),
            ),
        )
        .await;
    let taker = cluster
        .commit_on_leader(
            1,
            limit(cmd(3, 1), 1, BUYER, Side::Buy, price(100), qty_millis(3000)),
        )
        .await;
    let outcome = taker.confirm().await.unwrap();
    match outcome {
        engine::Outcome::Placed {
            filled_quantity, ..
        } => assert_eq!(filled_quantity, qty_millis(3000)),
        other => panic!("unexpected outcome: {other:?}"),
    }

    // The seller's remaining 1 BTC rests.
    let leader = cluster.node(1).engine();
    assert_eq!(
        leader.best_ask(MARKET),
        Some((price(100), u128::from(qty_millis(1000))))
    );

    let follower_2 = cluster.node(2).engine();
    let follower_3 = cluster.node(3).engine();
    assert_converged(leader, follower_2);
    assert_converged(leader, follower_3);

    // A duplicate of a committed command replays its outcome without
    // consuming a new log index.
    let head_before = cluster.node(1).driver.last_index();
    let duplicate = cluster
        .node_mut(1)
        .engine_mut()
        .submit(resting_bid(cmd(1, 2), BUYER, 10_000), 1_700_000_000_000)
        .unwrap();
    assert_eq!(cluster.node(1).driver.last_index(), head_before);
    duplicate.confirm().await.unwrap();
}

#[tokio::test]
async fn commits_stall_without_quorum_and_resume_when_a_follower_returns() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;
    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 1), SELLER, 10))
        .await;

    // Lose both followers: the leader keeps running but nothing may commit.
    // (Without check_quorum a live leader retains leadership; a partitioned
    // leader stepping down arrives with the deposed-leader rebuild.)
    let dir_2 = cluster.remove(2).await;
    cluster.remove(3).await;

    let stalled = cluster
        .node_mut(1)
        .engine_mut()
        .submit(resting_bid(cmd(1, 2), SELLER, 5), 1_700_000_000_000)
        .unwrap();
    let sequence = stalled.sequence;
    for _ in 0..50 {
        cluster.pump_all().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        cluster.node(1).committed.load(Ordering::Acquire) < sequence,
        "a minority leader must not commit"
    );

    // One follower returning restores quorum; the stalled command commits
    // without being resubmitted.
    let mut follower = Node::start(2, dir_2, &addresses, false).await;
    follower.open_follower_engine();
    cluster.nodes.push(follower);
    cluster
        .drive_until("stalled command commits after quorum returns", |cluster| {
            cluster
                .nodes
                .iter()
                .all(|node| node.committed.load(Ordering::Acquire) >= sequence)
        })
        .await;
    stalled.confirm().await.unwrap();

    cluster
        .drive_until("returned follower catches up", |cluster| {
            cluster.node(2).engine().applied_through() >= sequence
        })
        .await;
    assert_converged(cluster.node(1).engine(), cluster.node(2).engine());
    assert_eq!(
        cluster.node(2).engine().best_bid(MARKET),
        Some((price(1), u128::from(price(15))))
    );
}

#[tokio::test]
async fn restore_drill_reconciles_an_isolated_cluster_after_total_loss() {
    let source = tempfile::tempdir().unwrap();
    let addresses: Vec<_> = [1, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(source.path(), &addresses).await;
    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 1), SELLER, 10))
        .await;
    cluster
        .commit_on_leader(1, resting_bid(cmd(2, 1), BUYER, 2000))
        .await;
    cluster
        .commit_on_leader(
            1,
            limit(
                cmd(1, 2),
                1,
                SELLER,
                Side::Sell,
                price(100),
                qty_millis(4000),
            ),
        )
        .await;
    let checkpoint = {
        let leader = cluster.node_mut(1);
        let (applied, bytes) = leader.engine().committed_state_bytes().unwrap();
        leader.driver.checkpoint(applied, &bytes).await.unwrap()
    };

    let cross = limit(cmd(2, 2), 1, BUYER, Side::Buy, price(100), qty_millis(1500));
    let fill = cluster.commit_on_leader(1, cross.clone()).await;
    let receipt = fill.confirm().await.unwrap();
    let expected = cluster.node(1).engine().reconciliation().unwrap();
    assert_eq!(expected.wal_sequence, checkpoint + 1);
    assert_eq!(
        expected.gateway_high_watermarks,
        [(VenueId(1), 2), (VenueId(2), 2)]
    );
    assert_eq!(expected.open_orders.len(), 3);
    assert_eq!(
        expected
            .open_orders
            .iter()
            .find(|order| order.order_id == OrderId::new(VenueId(1), 1))
            .unwrap()
            .quantity,
        qty_millis(2500)
    );

    let isolated_addresses: Vec<_> = [1, 2, 3].into_iter().zip(free_addresses(3)).collect();
    cluster.remove(2).await;
    cluster.remove(3).await;
    let minority = cluster
        .node_mut(1)
        .engine_mut()
        .submit(resting_bid(cmd(2, 3), BUYER, 999), 1_700_000_000_000)
        .unwrap();
    cluster
        .drive_until("the minority tail is written locally", |cluster| {
            cluster.node(1).engine().durable_sequence() >= minority.sequence
        })
        .await;
    assert_eq!(
        cluster.node(1).engine().commit_sequence(),
        expected.wal_sequence
    );
    assert!(cluster.node(1).engine().reconciliation().is_err());
    let source_voter = cluster.remove(1).await;

    let vault = tempfile::tempdir().unwrap();
    let archive = vault.path().join("archive");
    assert_eq!(
        wal::copy_committed_checkpoint(&source_voter, &archive).unwrap(),
        (checkpoint, expected.wal_sequence)
    );
    source.close().unwrap();
    assert_eq!(
        wal::replay_after(&archive, Some(checkpoint))
            .unwrap()
            .into_iter()
            .map(|entry| entry.index)
            .collect::<Vec<_>>(),
        [expected.wal_sequence]
    );

    let isolated = tempfile::tempdir().unwrap();
    for (id, _) in &isolated_addresses {
        wal::copy_committed_checkpoint(&archive, &isolated.path().join(format!("node-{id}")))
            .unwrap();
    }
    let mut restored = boot_cluster(isolated.path(), &isolated_addresses).await;
    let barrier = restored.node(1).driver.commit_index();
    assert_eq!(barrier, expected.wal_sequence + 1);
    restored
        .drive_until(
            "the restored cluster applies its elected leader's barrier",
            |cluster| {
                cluster
                    .nodes
                    .iter()
                    .all(|node| node.engine().applied_through() == barrier)
            },
        )
        .await;
    for node in &restored.nodes {
        let actual = node.engine().reconciliation().unwrap();
        assert_eq!(actual.wal_sequence, barrier);
        assert_eq!(
            actual.open_orders, expected.open_orders,
            "node {} orders",
            node.id
        );
        assert_eq!(
            actual.gateway_high_watermarks, expected.gateway_high_watermarks,
            "node {} gateway sequences",
            node.id
        );
    }

    let retry = restored.commit_on_leader(1, cross).await;
    assert_eq!(retry.sequence, expected.wal_sequence);
    assert_eq!(retry.confirm().await.unwrap(), receipt);
    let next = restored
        .commit_on_leader(1, resting_bid(cmd(2, 3), BUYER, 7))
        .await;
    assert_eq!(next.sequence, barrier + 1);
    next.confirm().await.unwrap();
    assert_eq!(
        restored
            .node(1)
            .engine()
            .open_order(OrderId::new(VenueId(2), 103))
            .unwrap()
            .quantity,
        price(7)
    );
}

#[tokio::test]
async fn a_follower_checkpoints_at_the_commit_index_and_restarts_from_it() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;

    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 1), SELLER, 10))
        .await;
    cluster
        .commit_on_leader(
            1,
            limit(
                cmd(2, 1),
                1,
                SELLER,
                Side::Sell,
                price(100),
                qty_millis(4000),
            ),
        )
        .await;

    // A follower is quiesced (applied == commit) between polls, so its
    // checkpoint lands exactly at the commit index.
    {
        let node = cluster.node_mut(2);
        let (applied, bytes) = node.engine().committed_state_bytes().unwrap();
        let boundary = node.driver.checkpoint(applied, &bytes).await.unwrap();
        assert_eq!(boundary, applied);
    }

    // Restarting that follower recovers from the snapshot plus the log
    // suffix and keeps converging on new traffic.
    let dir_2 = cluster.remove(2).await;
    let mut follower = Node::start(2, dir_2, &addresses, false).await;
    follower.open_follower_engine();
    cluster.nodes.push(follower);

    let commit = cluster
        .commit_on_leader(1, resting_bid(cmd(1, 2), BUYER, 10_000))
        .await;
    commit.confirm().await.unwrap();
    assert_converged(cluster.node(1).engine(), cluster.node(2).engine());
    assert_eq!(
        cluster.node(2).engine().best_ask(MARKET),
        Some((price(100), u128::from(qty_millis(4000))))
    );
}

#[tokio::test]
async fn a_lagging_replica_is_caught_up_by_a_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;

    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 1), SELLER, 10))
        .await;

    // A follower goes away. The remaining quorum {1, 3} keeps committing, and
    // then the leader checkpoints - compacting its log past everything the
    // absent follower has, so its needed entries no longer exist as a suffix.
    let dir_2 = cluster.remove(2).await;
    cluster
        .commit_on_leader(1, resting_bid(cmd(1, 2), BUYER, 10_000))
        .await;
    let resting = cluster
        .commit_on_leader(
            1,
            limit(
                cmd(2, 1),
                1,
                SELLER,
                Side::Sell,
                price(100),
                qty_millis(4000),
            ),
        )
        .await;
    {
        let node = cluster.node_mut(1);
        let (applied, bytes) = node.engine().committed_state_bytes().unwrap();
        let boundary = node.driver.checkpoint(applied, &bytes).await.unwrap();
        assert_eq!(boundary, applied, "the leader compacts through its commit");
    }
    // The compacted prefix is gone: the leader can no longer serve those
    // entries as a log suffix, so a rejoining follower must be snapshotted.
    assert!(
        cluster.node(1).storage.last_log_index() >= resting.sequence,
        "leader retains its head",
    );

    // The follower rejoins from its stale log. It is far enough behind that
    // the leader fast-forwards it with a snapshot rather than a log replay,
    // and the next command streams on top as an ordinary suffix.
    let mut follower = Node::start(2, dir_2, &addresses, false).await;
    follower.open_follower_engine();
    cluster.nodes.push(follower);

    let commit = cluster
        .commit_on_leader(1, resting_bid(cmd(1, 3), BUYER, 5_000))
        .await;
    commit.confirm().await.unwrap();

    assert!(
        cluster.node(2).snapshot_installs >= 1,
        "the lagging follower caught up via a snapshot, not a log replay",
    );
    assert_converged(cluster.node(1).engine(), cluster.node(2).engine());
    assert_eq!(
        cluster.node(2).engine().best_ask(MARKET),
        Some((price(100), u128::from(qty_millis(4000)))),
        "the resting order from the compacted prefix survived the snapshot",
    );
    assert_eq!(
        cluster.node(2).engine().best_bid(MARKET),
        Some((price(1), u128::from(price(15_010)))),
        "snapshotted and streamed orders are reflected",
    );
}

#[tokio::test]
async fn fresh_learner_catches_up_and_replaces_an_offline_voter() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<_> = [1u64, 2, 3, 4].into_iter().zip(free_addresses(4)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses[..3]).await;
    cluster.remove(3).await;
    let first_command = resting_bid(cmd(1, 1), BUYER, 5000);
    let first = cluster.commit_on_leader(1, first_command.clone()).await;
    {
        let leader = cluster.node_mut(1);
        let (applied, bytes) = leader.engine().committed_state_bytes().unwrap();
        leader.driver.checkpoint(applied, &bytes).await.unwrap();
    }

    // The initial checkpoint has the old three voters. Adding a learner
    // commits against that quorum even when the learner is still offline.
    let plan = VoterReplacement {
        retiring: 3,
        joining: 4,
    };
    for id in [1, 2] {
        let dir = cluster.remove(id).await;
        let mut node = Node::start_with_replacement(id, dir, &addresses, id == 1, Some(plan)).await;
        node.open_follower_engine();
        cluster.nodes.push(node);
    }
    cluster
        .drive_until(
            "learner addition committed on both surviving voters",
            |cluster| {
                cluster.nodes.iter().all(|node| {
                    let membership = node.storage.initial_state().unwrap().conf_state;
                    membership.learners == [4]
                        && membership.voters.len() == 3
                        && membership.voters.contains(&3)
                })
            },
        )
        .await;
    assert_eq!(
        cluster.ready_leader(),
        None,
        "an offline learner cannot be promoted"
    );

    // Restart from a checkpoint that predates the membership change. The
    // committed WAL suffix must restore the learner before Raft starts.
    let dir = cluster.remove(1).await;
    let mut restarted = Node::start_with_replacement(1, dir, &addresses, true, Some(plan)).await;
    assert_eq!(
        restarted
            .storage
            .initial_state()
            .unwrap()
            .conf_state
            .learners,
        [4]
    );
    restarted.open_follower_engine();
    cluster.nodes.push(restarted);

    let mut learner = Node::start_with_replacement(
        4,
        root.path().join("new-node"),
        &addresses,
        true,
        Some(plan),
    )
    .await;
    assert!(
        learner
            .storage
            .initial_state()
            .unwrap()
            .conf_state
            .voters
            .is_empty()
    );
    learner.open_follower_engine();
    cluster.nodes.push(learner);

    cluster
        .drive_until("old quorum elects a leader after restart", |cluster| {
            cluster.nodes.iter().any(|node| node.driver.is_leader())
        })
        .await;
    assert_eq!(
        cluster.ready_leader(),
        None,
        "the old checkpoint excludes the learner"
    );
    for id in [1, 2] {
        let node = cluster.node_mut(id);
        let (applied, bytes) = node.engine().committed_state_bytes().unwrap();
        node.driver.checkpoint(applied, &bytes).await.unwrap();
    }

    cluster
        .drive_until(
            "learner installs a checkpoint and all nodes finalize replacement",
            |cluster| {
                cluster.ready_leader().is_some()
                    && cluster.nodes.iter().all(|node| {
                        let mut membership = node.storage.initial_state().unwrap().conf_state;
                        membership.voters.sort_unstable();
                        membership.voters == [1, 2, 4]
                            && membership.learners.is_empty()
                            && membership.voters_outgoing.is_empty()
                    })
            },
        )
        .await;
    assert_eq!(cluster.node(4).snapshot_installs, 1);
    assert_converged(cluster.node(1).engine(), cluster.node(4).engine());

    // A post-replacement checkpoint retains membership through archive
    // copying and restart. The new replica can form quorum with either
    // surviving original voter, including when the current leader is lost.
    let replacement = cluster.node_mut(4);
    let (applied, bytes) = replacement.engine().committed_state_bytes().unwrap();
    replacement
        .driver
        .checkpoint(applied, &bytes)
        .await
        .unwrap();
    let archive = root.path().join("archive");
    let dir = cluster.remove(4).await;
    wal::copy_committed_checkpoint(&dir, &archive).unwrap();
    assert_eq!(
        wal::load_latest_snapshot(&archive).unwrap(),
        wal::load_latest_snapshot(&dir).unwrap()
    );
    let active_addresses = [addresses[0], addresses[1], addresses[3]];
    let mut replacement = Node::start(4, dir, &active_addresses, false).await;
    replacement.open_follower_engine();
    let mut voters = replacement
        .storage
        .initial_state()
        .unwrap()
        .conf_state
        .voters;
    voters.sort_unstable();
    assert_eq!(voters, [1, 2, 4]);
    cluster.nodes.push(replacement);
    let former_leader = cluster.ready_leader().unwrap();
    cluster.remove(former_leader).await;
    let leader = cluster.drive_until_leader().await;
    let retry = cluster.commit_on_leader(leader, first_command).await;
    assert_eq!(
        retry.sequence, first.sequence,
        "the committed receipt survives failover"
    );
    let second = cluster
        .commit_on_leader(leader, resting_bid(cmd(1, 2), BUYER, 6000))
        .await;
    second.confirm().await.unwrap();
}

#[tokio::test]
async fn a_new_leader_enforces_and_replays_committed_market_controls() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<_> = [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;
    let market_id = MarketId(2);
    let mut market = venue().markets.remove(0);
    market.id = market_id;
    market.symbol = "BTC-EUR".into();
    let list = cluster
        .commit_on_leader(
            1,
            Command::Market {
                cmd_id: cmd(7, 1),
                change: MarketChange::List(market),
            },
        )
        .await;
    let cursor = Some(RecoveryCursor::after_record(list.sequence - 1));
    let market_order = |id, account, side| {
        let Command::Place(mut order) =
            limit(id, id.sequence, account, side, price(100), qty_millis(1000))
        else {
            unreachable!()
        };
        order.market_id = market_id;
        Command::Place(order)
    };
    cluster
        .commit_on_leader(1, market_order(cmd(2, 1), SELLER, Side::Sell))
        .await;
    let control = |sequence, market_id, status| Command::Market {
        cmd_id: cmd(7, sequence),
        change: MarketChange::SetStatus { market_id, status },
    };
    cluster
        .commit_on_leader(1, control(2, MARKET, MarketStatus::Paused))
        .await;
    cluster
        .commit_on_leader(1, control(3, MARKET, MarketStatus::Retired))
        .await;
    let pause = control(4, market_id, MarketStatus::Paused);
    let receipt = cluster.commit_on_leader(1, pause.clone()).await;
    let replay = |node: &Node| {
        let mut events = Vec::new();
        replay_public_events(&node.engine().committed_log(), cursor, |event| {
            events.push(event)
        })
        .unwrap();
        events
    };
    let before = replay(cluster.node(1));
    assert!(
        matches!(before.first().unwrap().event, MarketEvent::MarketListed(definition) if definition.market_id == market_id.0)
    );
    assert_eq!(
        before.last().unwrap().event,
        MarketEvent::MarketStatusChanged {
            market_id: market_id.0,
            status: lightfin_protocol::MarketStatus::Paused,
        }
    );

    cluster.remove(1).await;
    let leader = cluster.drive_until_leader().await;
    assert_eq!(replay(cluster.node(leader)), before);
    assert_eq!(
        cluster
            .node(leader)
            .engine()
            .market_snapshot(MARKET)
            .unwrap()
            .status,
        MarketStatus::Retired
    );
    let mut duplicate = cluster
        .node_mut(leader)
        .engine_mut()
        .submit(pause, 0)
        .unwrap();
    assert_eq!(duplicate.sequence, receipt.sequence);
    assert!(duplicate.take_record().is_none());
    assert_eq!(duplicate.outcome, receipt.outcome);
    assert_eq!(
        cluster
            .commit_on_leader(leader, market_order(cmd(3, 1), BUYER, Side::Buy))
            .await
            .outcome,
        Outcome::Rejected(Rejection::MarketUnavailable(market_id)),
    );
    cluster
        .commit_on_leader(leader, control(5, market_id, MarketStatus::Active))
        .await;
    assert!(matches!(
        cluster.commit_on_leader(leader, market_order(cmd(3, 2), BUYER, Side::Buy)).await.outcome,
        Outcome::Placed { filled_quantity, .. } if filled_quantity == qty_millis(1000)
    ));
}

#[tokio::test]
async fn automatic_failover_preserves_committed_state_and_execution_ids() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;

    let mut market = venue().markets.remove(0);
    market.id = MarketId(2);
    market.symbol = "BTC-USD-INVERSE".into();
    market.lot_size = SCALE;
    market.min_order_size = SCALE;
    let market_id = market.id;
    let receipt = cluster
        .commit_on_leader(
            1,
            Command::Market {
                cmd_id: cmd(1, 1),
                change: MarketChange::List(market),
            },
        )
        .await;
    assert_eq!(
        receipt.confirm().await.unwrap(),
        Outcome::MarketChanged {
            market_id,
            status: MarketStatus::Active
        }
    );

    let order = |cmd_id, sequence, account, side, price, quantity| {
        let Command::Place(mut place) = limit(cmd_id, sequence, account, side, price, quantity)
        else {
            unreachable!()
        };
        place.market_id = market_id;
        Command::Place(place)
    };
    let protection = price(25_000);
    let resting = cluster
        .commit_on_leader(
            1,
            order(
                cmd(2, 1),
                1,
                SELLER,
                Side::Sell,
                protection,
                qty_millis(2000),
            ),
        )
        .await;
    resting.confirm().await.unwrap();
    let resting = cluster
        .commit_on_leader(
            1,
            order(
                cmd(2, 2),
                2,
                SELLER,
                Side::Sell,
                protection,
                qty_millis(2000),
            ),
        )
        .await;
    let after = Some(RecoveryCursor::after_record(resting.sequence));
    resting.confirm().await.unwrap();

    let Command::Place(mut sweep) = order(cmd(3, 1), 1, BUYER, Side::Buy, protection, 3 * SCALE)
    else {
        unreachable!()
    };
    sweep.order_type = OrderType::Market;
    sweep.time_in_force = TimeInForce::FillOrKill;
    let sweep = Command::Place(sweep);
    let commit = cluster.commit_on_leader(1, sweep.clone()).await;
    let sweep_sequence = commit.sequence;
    let sweep_outcome = commit.confirm().await.unwrap();
    let replay = |node: &Node| {
        let log = node.engine().committed_log();
        let mut public = Vec::new();
        let mut private = Vec::new();
        replay_public_events(&log, after, |event| public.push(event)).unwrap();
        replay_private_events(&log, after, |event| private.push(event)).unwrap();
        (public, private)
    };
    let before = replay(cluster.node(1));
    let (public, private) = &before;
    assert_eq!(public.len(), 2);
    assert_eq!(private.len(), 3);
    for (index, (trade, (maker_order, quantity, remaining))) in public
        .iter()
        .zip([(1, 2000, 0), (2, 1000, 1000)])
        .enumerate()
    {
        assert_eq!(trade.wal_sequence, sweep_sequence);
        assert_eq!(trade.event_index as usize, index);
        assert!(matches!(
            trade.event,
            MarketEvent::Trade {
                maker_venue_id: 2,
                maker_order_sequence,
                taker_venue_id: 3,
                taker_order_sequence: 1,
                quantity: filled,
                maker_remaining_quantity,
                ..
            } if maker_order_sequence == maker_order
                && filled == qty_millis(quantity)
                && maker_remaining_quantity == qty_millis(remaining)
        ));
    }
    for (index, event) in private.iter().enumerate() {
        assert_eq!(event.wal_sequence, sweep_sequence);
        assert_eq!(event.event_index as usize, index);
        assert_eq!(event.event_count as usize, private.len());
    }
    for (idx, event) in private[..2].iter().enumerate() {
        assert!(matches!(event.event, AccountEvent::VenueExecution {
            maker_venue_id: 2, maker_order_sequence, taker_venue_id: 3,
            taker_order_sequence: 1, fill_index, ..
        } if maker_order_sequence == idx as u64 + 1 && fill_index == public[idx].event_index));
    }
    assert!(matches!(
        private[2].event,
        AccountEvent::VenueOrderPlaced {
            venue_id: 3,
            command_sequence: 1,
            order_sequence: 1,
            resting_quantity: 0,
            ..
        }
    ));
    let old_term = cluster.node(1).driver.term();

    // The leader dies. No operator action and no flag: the two survivors
    // automatically elect a new leader on their randomized election timeout,
    // and only a node whose log is at least as fresh can win.
    cluster.remove(1).await;
    let leader = cluster.drive_until_leader().await;
    assert!(leader == 2 || leader == 3, "a survivor must take over");
    let follower = if leader == 2 { 3 } else { 2 };
    assert!(cluster.node(leader).driver.term() > old_term);

    // The partially filled maker and both committed trades survive the election.
    assert_eq!(
        cluster.node(leader).engine().best_ask(market_id),
        Some((protection, u128::from(SCALE)))
    );
    assert_eq!(replay(cluster.node(leader)), before);

    // The gateway lost the sweep's acknowledgement and retries it verbatim.
    let head_before = cluster.node(leader).driver.last_index();
    let mut duplicate = cluster
        .node_mut(leader)
        .engine_mut()
        .submit(sweep, 1_700_000_001_000)
        .unwrap();
    assert_eq!(duplicate.sequence, sweep_sequence);
    assert!(duplicate.take_record().is_none());
    assert_eq!(duplicate.confirm().await.unwrap(), sweep_outcome);
    assert_eq!(cluster.node(leader).driver.last_index(), head_before);
    assert_eq!(replay(cluster.node(leader)), before);

    // New traffic commits under the new leader with the remaining quorum.
    let fill = cluster
        .commit_on_leader(
            leader,
            order(cmd(3, 2), 2, BUYER, Side::Buy, protection, SCALE),
        )
        .await;
    let fill_sequence = fill.sequence;
    let outcome = fill.confirm().await.unwrap();
    match outcome {
        engine::Outcome::Placed {
            filled_quantity, ..
        } => assert_eq!(filled_quantity, SCALE),
        other => panic!("unexpected outcome: {other:?}"),
    }

    assert_converged(
        cluster.node(leader).engine(),
        cluster.node(follower).engine(),
    );
    let (public, private) = replay(cluster.node(leader));
    assert_eq!(&public[..2], &before.0);
    assert_eq!(&private[..3], &before.1);
    assert_eq!(public.len(), 3);
    assert_eq!(private.len(), 5);
    assert!(fill_sequence > sweep_sequence);
    assert_eq!(
        (public[2].wal_sequence, public[2].event_index),
        (fill_sequence, 0)
    );
    assert_eq!(
        (
            private[3].wal_sequence,
            private[3].event_index,
            private[3].event_count
        ),
        (fill_sequence, 0, 2)
    );
    assert!(matches!(private[3].event, AccountEvent::VenueExecution {
        market_id: 2, fill_index: 0, maker_order_sequence: 2, taker_order_sequence: 2,
        price, quantity: SCALE, maker_remaining_quantity: 0, ..
    } if price == protection));
}

#[tokio::test]
async fn a_read_index_confirms_under_quorum_and_stalls_without_it() {
    let root = tempfile::tempdir().unwrap();
    let addresses: Vec<(u64, SocketAddr)> =
        [1u64, 2, 3].into_iter().zip(free_addresses(3)).collect();
    let mut cluster = boot_cluster(root.path(), &addresses).await;

    let commit = cluster
        .commit_on_leader(1, resting_bid(cmd(1, 1), SELLER, 10))
        .await;
    let committed_sequence = commit.sequence;

    // A read index confirms via a quorum round trip; it lands at or beyond
    // the committed sequence, which is exactly the linearizable-read barrier.
    cluster.node_mut(1).driver.request_read_index(1);
    cluster
        .drive_until("read index confirmed under quorum", |cluster| {
            cluster.node(1).confirmed_read(1).is_some()
        })
        .await;
    assert!(cluster.node(1).confirmed_read(1).unwrap() >= committed_sequence);

    // Lose the quorum: a read index can no longer be confirmed, so a minority
    // leader cannot serve a linearizable read even though it still thinks it
    // leads (check_quorum is off in these pinned-leader tests).
    cluster.remove(2).await;
    cluster.remove(3).await;
    cluster.node_mut(1).driver.request_read_index(2);
    for _ in 0..50 {
        cluster.pump_all().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        cluster.node(1).confirmed_read(2).is_none(),
        "a minority leader must not confirm a read index"
    );
}
