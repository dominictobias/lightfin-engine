//! Deterministic phase-6 fault matrix over the real TCP replication plane.
//!
//! These tests deliberately control links, polling (the process-pause
//! analogue), and the WAL durability boundary. Assertions are made through
//! engine visibility and commit watermarks, never raft's internal state.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::{Duration, Instant};

use consensus::{DriverConfig, DriverError, Peer, ReplicaDriver, WalStorage};
use engine::{
    AccountId, Command, CommandId, Commit, Engine, EngineConfig, MarketId, OrderId, OrderType,
    PlaceOrder, Proposal, ReadError, ReplicatedLog, SCALE, Side, TimeInForce, VenueConfig, VenueId,
    WalTuning,
};

const ACCOUNT: AccountId = AccountId(10);
const PROPOSAL_QUEUE: usize = 128;
const DRIVE_TIMEOUT: Duration = Duration::from_secs(10);

const VENUE_TOML: &str = r#"
venue_id = "torture-venue"

[[market]]
id = 1
symbol = "BTC-USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 64
max_price_levels = 16
"#;

fn engine_config(dir: &Path) -> EngineConfig {
    let mut config = EngineConfig::new(dir, VenueConfig::parse(VENUE_TOML).unwrap());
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

fn free_addresses() -> Vec<(u64, SocketAddr)> {
    [1u64, 2, 3]
        .into_iter()
        .map(|id| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            (id, listener.local_addr().unwrap())
        })
        .collect()
}

const MARKET: MarketId = MarketId(1);

fn resting_bid(sequence: u64, units: u64) -> Command {
    let venue = VenueId(1);
    Command::Place(PlaceOrder {
        cmd_id: CommandId::new(venue, sequence),
        order_id: OrderId::new(venue, sequence),
        market_id: MARKET,
        account: ACCOUNT,
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price: 100 * SCALE,
        quantity: units * SCALE,
        post_only: false,
        self_trade_prevention: false,
    })
}

fn resting_quantity(engine: &Engine) -> u128 {
    engine.best_bid(MARKET).map_or(0, |(_, quantity)| quantity)
}

struct Node {
    id: u64,
    dir: PathBuf,
    driver: ReplicaDriver,
    storage: WalStorage,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    proposals: SyncSender<Proposal>,
    engine: Engine,
    leader_engine: bool,
}

impl Node {
    async fn start(id: u64, dir: PathBuf, addresses: &[(u64, SocketAddr)]) -> Self {
        let voters = addresses.iter().map(|(peer, _)| *peer).collect();
        let storage = WalStorage::open(wal_config(&dir), voters).unwrap();
        let replay_through = storage
            .recovered_hard_state()
            .commit
            .min(storage.last_log_index());
        let committed = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let (proposals, proposal_rx) = std::sync::mpsc::sync_channel(PROPOSAL_QUEUE);
        let listen = addresses.iter().find(|(peer, _)| *peer == id).unwrap().1;
        let peers = addresses
            .iter()
            .filter(|(peer, _)| *peer != id)
            .map(|(peer, address)| Peer {
                id: *peer,
                address: *address,
            })
            .collect();
        let mut config = DriverConfig::new(id, listen, peers);
        config.bootstrap_campaign = id == 1;
        config.check_quorum = true;
        config.tick_interval = Duration::from_millis(10);
        config.campaign_interval = Duration::from_millis(30);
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
        let log = ReplicatedLog::new(
            storage.shared_wal(),
            storage.last_log_index() + 1,
            proposals.clone(),
            PROPOSAL_QUEUE,
            committed.clone(),
            failed.clone(),
        );
        let engine =
            Engine::open_replicated(engine_config(&dir), log, replay_through, false).unwrap();
        Self {
            id,
            dir,
            driver,
            storage,
            committed,
            failed,
            proposals,
            engine,
            leader_engine: false,
        }
    }

    fn rebuild(&mut self, leader: bool) {
        let replay_through = self
            .driver
            .commit_index()
            .min(self.storage.last_log_index());
        let log = ReplicatedLog::new(
            self.storage.shared_wal(),
            self.storage.last_log_index() + 1,
            self.proposals.clone(),
            PROPOSAL_QUEUE,
            self.committed.clone(),
            self.failed.clone(),
        );
        self.engine =
            Engine::open_replicated(engine_config(&self.dir), log, replay_through, leader).unwrap();
        self.leader_engine = leader;
    }

    async fn pump(&mut self) -> Result<(), DriverError> {
        let entries = self.driver.poll().await?;
        if self.driver.take_installed_snapshot().is_some() {
            self.rebuild(false);
        }
        if self.leader_engine && !self.driver.is_leader() {
            // Exactly the server's deposed-leader path: discard speculative
            // memory and replay only the committed prefix.
            self.rebuild(false);
        } else if !self.leader_engine && self.driver.leader_ready() {
            self.rebuild(true);
        }
        for entry in entries {
            self.engine
                .apply_committed(entry.index, &entry.payload)
                .unwrap();
        }
        Ok(())
    }

    async fn stop(self) -> PathBuf {
        self.driver.shutdown().await;
        self.dir
    }
}

struct Cluster {
    nodes: Vec<Node>,
}

impl Cluster {
    async fn boot(root: &Path, addresses: &[(u64, SocketAddr)]) -> Self {
        let mut nodes = Vec::new();
        for (id, _) in addresses {
            nodes.push(Node::start(*id, root.join(format!("node-{id}")), addresses).await);
        }
        let mut cluster = Self { nodes };
        cluster
            .drive_until("initial ready leader", |cluster| {
                cluster.ready_leader() == Some(1)
            })
            .await;
        cluster
    }

    fn node(&self, id: u64) -> &Node {
        self.nodes.iter().find(|node| node.id == id).unwrap()
    }

    fn node_mut(&mut self, id: u64) -> &mut Node {
        self.nodes.iter_mut().find(|node| node.id == id).unwrap()
    }

    fn ready_leader(&self) -> Option<u64> {
        self.nodes
            .iter()
            .find(|node| node.driver.leader_ready() && node.leader_engine)
            .map(|node| node.id)
    }

    async fn pump_all(&mut self) -> Result<(), DriverError> {
        for node in &mut self.nodes {
            node.pump().await?;
        }
        Ok(())
    }

    async fn pump_except(&mut self, excluded: u64) -> Result<(), DriverError> {
        for node in &mut self.nodes {
            if node.id != excluded {
                node.pump().await?;
            }
        }
        Ok(())
    }

    async fn drive_until(&mut self, what: &str, predicate: impl Fn(&Self) -> bool) {
        let started = Instant::now();
        loop {
            self.pump_all().await.unwrap();
            if predicate(self) {
                return;
            }
            assert!(started.elapsed() < DRIVE_TIMEOUT, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn drive_except_until(
        &mut self,
        excluded: u64,
        what: &str,
        predicate: impl Fn(&Self) -> bool,
    ) {
        let started = Instant::now();
        loop {
            self.pump_except(excluded).await.unwrap();
            if predicate(self) {
                return;
            }
            assert!(started.elapsed() < DRIVE_TIMEOUT, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    fn partition(&mut self, left: u64, right: u64, partitioned: bool) {
        self.node_mut(left)
            .driver
            .set_peer_reachable(right, !partitioned);
        self.node_mut(right)
            .driver
            .set_peer_reachable(left, !partitioned);
    }

    fn isolate(&mut self, id: u64, isolated: bool) {
        for peer in [1, 2, 3] {
            if peer != id {
                self.partition(id, peer, isolated);
            }
        }
    }

    fn full_mesh_loss(&mut self, lost: bool) {
        for (left, right) in [(1, 2), (1, 3), (2, 3)] {
            self.partition(left, right, lost);
        }
    }

    fn submit(&mut self, leader: u64, command: Command) -> Commit {
        self.node_mut(leader)
            .engine
            .submit(command, 1_700_000_000_000)
            .unwrap()
    }

    async fn commit(&mut self, leader: u64, command: Command, participants: &[u64]) -> Commit {
        let commit = self.submit(leader, command);
        let sequence = commit.sequence;
        self.drive_until("command committed and applied", |cluster| {
            participants.iter().all(|id| {
                let node = cluster.node(*id);
                node.committed.load(Ordering::Acquire) >= sequence
                    && node.engine.applied_through() >= sequence
            })
        })
        .await;
        commit
    }

    async fn remove(&mut self, id: u64) -> PathBuf {
        let position = self.nodes.iter().position(|node| node.id == id).unwrap();
        self.nodes.remove(position).stop().await
    }

    async fn restart(&mut self, id: u64, dir: PathBuf, addresses: &[(u64, SocketAddr)]) {
        self.nodes.push(Node::start(id, dir, addresses).await);
    }

    fn assert_resting_quantity(&self, ids: &[u64], amount: u64) {
        for id in ids {
            assert_eq!(
                resting_quantity(&self.node(*id).engine),
                u128::from(amount * SCALE),
                "node {id} has divergent externally observable state"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_matrix_preserves_quorum_and_visibility() {
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    cluster
        .commit(1, resting_bid(1, 10), &[1, 2, 3])
        .await
        .confirm()
        .await
        .unwrap();

    // Follower isolated: the connected leader/follower pair remains
    // visible, and the isolated replica sees nothing until healing.
    cluster.isolate(3, true);
    cluster
        .commit(1, resting_bid(2, 5), &[1, 2])
        .await
        .confirm()
        .await
        .unwrap();
    cluster.assert_resting_quantity(&[1, 2], 15);
    cluster.assert_resting_quantity(&[3], 10);
    cluster.isolate(3, false);
    cluster
        .drive_until("isolated follower catches up", |cluster| {
            cluster.node(3).engine.applied_through() >= cluster.node(1).engine.applied_through()
        })
        .await;
    cluster.assert_resting_quantity(&[1, 2, 3], 15);

    // Leader isolated: the majority elects a replacement, while check-quorum
    // deposes and rebuilds the old leader.
    cluster.isolate(1, true);
    cluster
        .drive_until("majority replaces isolated leader", |cluster| {
            matches!(cluster.ready_leader(), Some(2 | 3)) && !cluster.node(1).driver.is_leader()
        })
        .await;
    let leader = cluster.ready_leader().unwrap();
    let majority = if leader == 2 { [2, 3] } else { [3, 2] };
    cluster
        .commit(leader, resting_bid(3, 7), &majority)
        .await
        .confirm()
        .await
        .unwrap();
    cluster.assert_resting_quantity(&majority, 22);
    cluster.assert_resting_quantity(&[1], 15);
    cluster.isolate(1, false);
    cluster
        .drive_until("old leader rejoins as follower", |cluster| {
            resting_quantity(&cluster.node(1).engine) == u128::from(22 * SCALE)
        })
        .await;
    cluster.assert_resting_quantity(&[1, 2, 3], 22);

    // Full mesh loss: no pair can form a quorum, so speculative apply cannot
    // pass any committed-read or acknowledgement gate.
    let leader = cluster.ready_leader().unwrap();
    cluster.full_mesh_loss(true);
    let speculative = cluster.submit(leader, resting_bid(4, 11));
    let speculative_sequence = speculative.sequence;
    let started = Instant::now();
    while started.elapsed() < Duration::from_millis(300) {
        cluster.pump_all().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        cluster
            .nodes
            .iter()
            .all(|node| node.committed.load(Ordering::Acquire) < speculative_sequence)
    );
    match cluster.node(leader).engine.market_snapshot(MARKET) {
        Err(ReadError::NotCommitted { .. }) => {}
        Ok(book) => assert_eq!(
            book.bids
                .iter()
                .map(|order| u128::from(order.quantity))
                .sum::<u128>(),
            u128::from(22 * SCALE),
            "a rebuilt minority may expose only the old committed prefix"
        ),
        other => panic!("unexpected full-mesh read result: {other:?}"),
    }
    drop(speculative);

    cluster.full_mesh_loss(false);
    cluster
        .drive_until("mesh heals and one leader becomes ready", |cluster| {
            cluster.ready_leader().is_some()
        })
        .await;
    let leader = cluster.ready_leader().unwrap();
    cluster
        .commit(leader, resting_bid(4, 11), &[1, 2, 3])
        .await
        .confirm()
        .await
        .unwrap();
    cluster.assert_resting_quantity(&[1, 2, 3], 33);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paused_leader_resumes_deposed_and_discards_speculation() {
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    cluster
        .commit(1, resting_bid(1, 10), &[1, 2, 3])
        .await
        .confirm()
        .await
        .unwrap();

    // SIGSTOP analogue: the process stops polling before its queued proposal
    // reaches raft, while the other two live processes keep ticking.
    let speculative = cluster.submit(1, resting_bid(2, 5));
    assert!(matches!(
        cluster.node(1).engine.market_snapshot(MARKET),
        Err(ReadError::NotCommitted { .. })
    ));
    cluster
        .drive_except_until(1, "survivors elect while leader is paused", |cluster| {
            cluster
                .nodes
                .iter()
                .any(|node| node.id != 1 && node.driver.leader_ready() && node.leader_engine)
        })
        .await;
    let leader = cluster
        .nodes
        .iter()
        .find(|node| node.id != 1 && node.driver.leader_ready())
        .unwrap()
        .id;
    cluster.assert_resting_quantity(&[leader], 10);
    drop(speculative);

    // SIGCONT: queued higher-term traffic is processed before proposals, so
    // the old leader steps down, drains its stale proposal, and rebuilds.
    cluster
        .drive_until("resumed old leader is deposed and rebuilt", |cluster| {
            !cluster.node(1).driver.is_leader()
                && resting_quantity(&cluster.node(1).engine) == u128::from(10 * SCALE)
        })
        .await;
    cluster
        .commit(leader, resting_bid(2, 5), &[1, 2, 3])
        .await
        .confirm()
        .await
        .unwrap();
    cluster.assert_resting_quantity(&[1, 2, 3], 15);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disk_stall_and_disk_full_fail_closed_on_each_role() {
    // Leader stall: neither the commit watermark nor its acknowledgement can
    // move while the leader's fsync is blocked.
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    let stalled = cluster.submit(1, resting_bid(1, 10));
    let sequence = stalled.sequence;
    let faults = cluster.node(1).storage.wal().fault_injector();
    let committed = cluster.node(1).committed.clone();
    faults.stall();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(committed.load(Ordering::Acquire) < sequence);
        faults.resume();
    });
    let started = Instant::now();
    cluster.node_mut(1).pump().await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(80));
    release.await.unwrap();
    cluster
        .drive_until("leader resumes and commits", |cluster| {
            cluster.nodes.iter().all(|node| {
                node.committed.load(Ordering::Acquire) >= sequence
                    && node.engine.applied_through() >= sequence
            })
        })
        .await;
    stalled.confirm().await.unwrap();

    // Follower stall: the other follower still forms a quorum. The stalled
    // role catches up after its device resumes.
    let follower_faults = cluster.node(3).storage.wal().fault_injector();
    follower_faults.stall();
    let commit = cluster.submit(1, resting_bid(2, 5));
    let sequence = commit.sequence;
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        follower_faults.resume();
    });
    let started = Instant::now();
    while started.elapsed() < Duration::from_millis(20) {
        cluster.node_mut(1).pump().await.unwrap();
        cluster.node_mut(2).pump().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    cluster.node_mut(3).pump().await.unwrap();
    release.await.unwrap();
    cluster
        .drive_until("healthy pair commits through follower stall", |cluster| {
            cluster.nodes.iter().all(|node| {
                node.committed.load(Ordering::Acquire) >= sequence
                    && node.engine.applied_through() >= sequence
            })
        })
        .await;
    commit.confirm().await.unwrap();

    // Follower ENOSPC: that replica fail-stops, but the healthy pair commits.
    cluster
        .node(3)
        .storage
        .wal()
        .fault_injector()
        .fail_no_space();
    let commit = cluster.submit(1, resting_bid(3, 7));
    let sequence = commit.sequence;
    cluster.node_mut(1).pump().await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    // The follower only has to *eventually* attempt the append and hit the
    // injected ENOSPC; a wall-clock bound just guards against a hang. Keep it
    // generous so a slow/contended run (debug builds under parallel test load)
    // does not fail a correctness test on scheduling latency. Matches the
    // DRIVE_TIMEOUT philosophy used elsewhere in this suite.
    let deadline = Instant::now() + DRIVE_TIMEOUT;
    loop {
        match cluster.node_mut(3).pump().await {
            Ok(()) => {
                cluster.node_mut(1).pump().await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Err(_) => break,
        }
        assert!(
            Instant::now() < deadline,
            "follower never encountered ENOSPC"
        );
    }
    assert_eq!(cluster.node(3).failed.load(Ordering::Acquire), 1);
    while cluster.node(1).committed.load(Ordering::Acquire) < sequence
        || cluster.node(2).engine.applied_through() < sequence
    {
        cluster.node_mut(1).pump().await.unwrap();
        cluster.node_mut(2).pump().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    commit.confirm().await.unwrap();
    cluster.assert_resting_quantity(&[1, 2], 22);

    // Leader ENOSPC: the shared failure watermark rejects the would-be
    // acknowledgement and committed reads remain closed.
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    cluster
        .node(1)
        .storage
        .wal()
        .fault_injector()
        .fail_no_space();
    let failed = cluster.submit(1, resting_bid(1, 10));
    let sequence = failed.sequence;
    assert!(cluster.node_mut(1).pump().await.is_err());
    assert_eq!(cluster.node(1).failed.load(Ordering::Acquire), 1);
    assert!(failed.confirm().await.is_err());
    assert!(cluster.node(1).committed.load(Ordering::Acquire) < sequence);
    assert!(matches!(
        cluster.node(1).engine.market_snapshot(MARKET),
        Err(ReadError::WalFailed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_boundaries_and_rolling_restarts_preserve_the_ack_invariant() {
    // Proposed but never driven into raft: crash erases speculative memory,
    // and retry applies it exactly once on the replacement leader.
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    let proposed = cluster.submit(1, resting_bid(1, 5));
    assert!(matches!(
        cluster.node(1).engine.market_snapshot(MARKET),
        Err(ReadError::NotCommitted { .. })
    ));
    drop(proposed);
    cluster.remove(1).await;
    cluster
        .drive_until("survivors elect after proposed-stage crash", |cluster| {
            cluster.ready_leader().is_some()
        })
        .await;
    let leader = cluster.ready_leader().unwrap();
    cluster.assert_resting_quantity(&[2, 3], 0);
    cluster
        .commit(leader, resting_bid(1, 5), &[2, 3])
        .await
        .confirm()
        .await
        .unwrap();
    cluster.assert_resting_quantity(&[2, 3], 5);

    // Locally durable but partitioned from quorum: its suffix is not visible
    // after the crash and the same venue command is safe to retry.
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    cluster.isolate(1, true);
    let durable = cluster.submit(1, resting_bid(1, 7));
    let sequence = durable.sequence;
    cluster.node_mut(1).pump().await.unwrap();
    assert!(cluster.node(1).storage.last_log_index() >= sequence);
    assert!(cluster.node(1).committed.load(Ordering::Acquire) < sequence);
    assert!(matches!(
        cluster.node(1).engine.market_snapshot(MARKET),
        Err(ReadError::NotCommitted { .. })
    ));
    drop(durable);
    cluster.remove(1).await;
    cluster
        .drive_until("survivors elect after durable-stage crash", |cluster| {
            cluster.ready_leader().is_some()
        })
        .await;
    let leader = cluster.ready_leader().unwrap();
    cluster.assert_resting_quantity(&[2, 3], 0);
    cluster
        .commit(leader, resting_bid(1, 7), &[2, 3])
        .await
        .confirm()
        .await
        .unwrap();
    cluster.assert_resting_quantity(&[2, 3], 7);

    // Once acknowledged, the effect survives every permitted single-node
    // failure, including a rolling crash/restart of all three roles.
    let root = tempfile::tempdir().unwrap();
    let addresses = free_addresses();
    let mut cluster = Cluster::boot(root.path(), &addresses).await;
    cluster
        .commit(1, resting_bid(1, 13), &[1, 2, 3])
        .await
        .confirm()
        .await
        .unwrap();
    for id in [1, 2, 3] {
        let dir = cluster.remove(id).await;
        cluster
            .drive_until("remaining quorum is ready", |cluster| {
                cluster.ready_leader().is_some()
            })
            .await;
        let survivors: Vec<u64> = cluster.nodes.iter().map(|node| node.id).collect();
        cluster.assert_resting_quantity(&survivors, 13);
        cluster.restart(id, dir, &addresses).await;
        cluster
            .drive_until("restarted node reapplies acknowledged prefix", |cluster| {
                resting_quantity(&cluster.node(id).engine) == u128::from(13 * SCALE)
            })
            .await;
        cluster.assert_resting_quantity(&[1, 2, 3], 13);
    }
}
