//! The Lightfin engine server.
//!
//! One process owns one engine: every market's book and every account's
//! balance behind a single write-ahead log and a single writer. This binary
//! wires that engine to its three UDP planes and drives the poll loop:
//!
//! - a trusted **command** plane (order entry, funding, health, balance);
//! - a best-effort **public market-data** feed (trades, rests, cancels);
//! - a best-effort **private account** feed (reservations, fills, funding).
//!
//! The command plane is request/response and only acknowledges a command once
//! its engine record is committed. The two feeds carry the committed effects
//! of those records in WAL order. A venue gateway consumes all three; see
//! `venue_go_example` for a worked example.
//!
//! # Replicated mode
//!
//! With `--node-id`, `--repl-bind`, and one `--peer id=addr` per peer, the
//! process joins a three-node consensus group (see `docs/replication.md`).
//! The node started with `--force-leader` campaigns, serves the UDP planes,
//! and acknowledges a command only once its record is durable on a quorum;
//! the others replicate, fsync, and apply committed records into a warm
//! engine. Manual failover is restarting a follower with `--force-leader`
//! (its log-freshness still has to win the vote).
//!
//! The loop is deliberately a single polling thread so the deployment owns its
//! CPU, its idle strategy, and its checkpoint cadence. It is not a throughput
//! showcase - it is the smallest correct way to run the engine.

use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use consensus::{DriverConfig, Peer, ReplicaDriver, WalStorage};
use engine::{Engine, EngineConfig, ReplicatedLog, VenueConfig};
use lightfin_transport::{MarketDataPublisher, PrivateDataPublisher, UdpServer, UdpServerConfig};

/// Mirrors the WAL queue bound: proposals waiting for the consensus driver.
const PROPOSAL_QUEUE_CAPACITY: usize = 8192;

/// Run a Lightfin engine instance over UDP.
#[derive(Debug, Parser)]
#[command(name = "lightfin", version, about)]
struct Args {
    /// Venue topology (markets, ticks, lots, asset ids).
    #[arg(long, default_value = "config/venue.example.toml")]
    config: PathBuf,

    /// Directory holding the write-ahead log and snapshots. Created if absent.
    #[arg(long, default_value = "data")]
    data_dir: PathBuf,

    /// Address the command plane listens on.
    #[arg(long, default_value = "127.0.0.1:9000")]
    bind: SocketAddr,

    /// Destination for the public market-data feed. Omit to disable it.
    #[arg(long)]
    market_data: Option<SocketAddr>,

    /// Local address the market-data publisher sends from.
    #[arg(long, default_value = "127.0.0.1:0")]
    market_data_bind: SocketAddr,

    /// Destination for the private account feed. Omit to disable it.
    #[arg(long)]
    private_data: Option<SocketAddr>,

    /// Local address the private-data publisher sends from.
    #[arg(long, default_value = "127.0.0.1:0")]
    private_data_bind: SocketAddr,

    /// Feed stream epoch. Consumers must re-snapshot when it changes, so it
    /// must differ across restarts; the default is the start time in seconds.
    #[arg(long)]
    stream_epoch: Option<u64>,

    /// How often to checkpoint: snapshot committed state and reclaim covered
    /// WAL segments. Zero disables periodic checkpoints.
    #[arg(long, default_value = "30")]
    checkpoint_secs: u64,

    /// Sleep between polls when no datagrams arrive. Lower trades CPU for
    /// latency; higher trades latency for CPU.
    #[arg(long, default_value = "100")]
    idle_micros: u64,

    /// What each WAL group-commit boundary forces to storage (Aeron-style
    /// sync level): `page-cache` (0) acknowledges from the OS page cache,
    /// `barrier` orders writes to the device without forcing its cache
    /// (macOS), `data` (1) forces data pages, `all` (2) forces data and
    /// metadata. Levels below `data` can lose acknowledged commands on
    /// power loss; see docs/engine.md.
    #[arg(long, default_value = "data", value_parser = parse_sync_level)]
    sync_level: wal::SyncLevel,

    /// This node's consensus id. Enables replicated mode together with
    /// `--repl-bind` and `--peer`.
    #[arg(long, requires = "repl_bind")]
    node_id: Option<u64>,

    /// Address this node's replication plane listens on.
    #[arg(long, requires = "node_id")]
    repl_bind: Option<SocketAddr>,

    /// A consensus peer as `id=replication_addr@command_addr`. The command
    /// address is where that peer serves order entry when it leads, sent to
    /// venues in `NotLeader` redirects. Repeat once per peer.
    #[arg(long = "peer", value_parser = parse_peer, requires = "node_id")]
    peers: Vec<PeerSpec>,

    /// Campaign for leadership and serve the UDP command plane. Exactly one
    /// node per cluster runs with this flag; failover is restarting another
    /// node with it.
    #[arg(long, requires = "node_id")]
    force_leader: bool,
}

/// A peer's consensus id, its replication-plane address, and the command-plane
/// address it serves order entry on when it leads.
#[derive(Debug, Clone)]
struct PeerSpec {
    id: u64,
    replication: SocketAddr,
    command: SocketAddr,
}

fn parse_sync_level(value: &str) -> Result<wal::SyncLevel, String> {
    match value {
        "page-cache" | "0" => Ok(wal::SyncLevel::PageCache),
        "barrier" => Ok(wal::SyncLevel::Barrier),
        "data" | "1" => Ok(wal::SyncLevel::Data),
        "all" | "2" => Ok(wal::SyncLevel::All),
        other => Err(format!(
            "unknown sync level {other:?}; expected page-cache, barrier, data, or all"
        )),
    }
}

fn parse_peer(value: &str) -> Result<PeerSpec, String> {
    let (id, addresses) = value
        .split_once('=')
        .ok_or_else(|| format!("expected id=replication_addr@command_addr, got {value}"))?;
    let (replication, command) = addresses
        .split_once('@')
        .ok_or_else(|| format!("expected replication_addr@command_addr, got {addresses}"))?;
    Ok(PeerSpec {
        id: id.parse().map_err(|_| format!("bad peer id in {value}"))?,
        replication: replication
            .parse()
            .map_err(|_| format!("bad replication address in {value}"))?,
        command: command
            .parse()
            .map_err(|_| format!("bad command address in {value}"))?,
    })
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();

    let venue = VenueConfig::load(&args.config)
        .with_context(|| format!("loading venue config {}", args.config.display()))?;
    let venue_id = venue.venue_id.clone();
    let markets: Vec<_> = venue.markets.iter().map(|m| m.symbol.clone()).collect();

    std::fs::create_dir_all(&args.data_dir)
        .with_context(|| format!("creating data dir {}", args.data_dir.display()))?;

    tracing::info!(
        venue = %venue_id,
        data_dir = %args.data_dir.display(),
        markets = ?markets,
        replicated = args.node_id.is_some(),
        "starting",
    );

    // Shutdown, checkpoint timers, and the replication plane all need an
    // async context; the hot polls themselves are synchronous.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building runtime")?;
    if args.sync_level != wal::SyncLevel::Data && args.sync_level != wal::SyncLevel::All {
        tracing::warn!(
            sync_level = ?args.sync_level,
            "WAL sync level below `data`: acknowledged commands can be lost on OS crash or \
             power failure (process crashes remain safe)",
        );
    }

    if args.node_id.is_some() {
        runtime.block_on(run_replicated(venue, &args))
    } else {
        let mut engine_config = EngineConfig::new(&args.data_dir, venue);
        engine_config.wal.sync = args.sync_level;
        let engine = Engine::open(engine_config).context("opening engine")?;
        let server = build_server(engine, &args)?;
        runtime.block_on(run_local(server, &args))
    }
}

fn build_server(engine: Engine, args: &Args) -> anyhow::Result<UdpServer> {
    let mut server = UdpServer::bind(args.bind, engine, UdpServerConfig::default())
        .context("binding command socket")?;
    let bound = server.local_addr()?;

    let epoch = args.stream_epoch.unwrap_or_else(start_epoch);
    if let Some(destination) = args.market_data {
        let socket =
            UdpSocket::bind(args.market_data_bind).context("binding market-data socket")?;
        server = server.with_market_data(MarketDataPublisher::new(socket, destination, epoch)?);
        tracing::info!(%destination, epoch, "public market-data feed enabled");
    }
    if let Some(destination) = args.private_data {
        let socket =
            UdpSocket::bind(args.private_data_bind).context("binding private-data socket")?;
        server = server.with_private_data(PrivateDataPublisher::new(socket, destination, epoch)?);
        tracing::info!(%destination, epoch, "private account feed enabled");
    }
    tracing::info!(%bound, "command plane ready");
    Ok(server)
}

async fn run_local(mut server: UdpServer, args: &Args) -> anyhow::Result<()> {
    let idle = Duration::from_micros(args.idle_micros);
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    let mut checkpoint = checkpoint_interval(args.checkpoint_secs);

    loop {
        let received = server.poll(now_millis())?.received;
        // When datagrams are flowing, keep draining with no sleep but still
        // give the reactor a chance to fire the checkpoint timer and Ctrl-C.
        let wait = if received == 0 { idle } else { Duration::ZERO };
        tokio::select! {
            biased;
            _ = &mut ctrl_c => break,
            _ = checkpoint.tick() => {
                let sequence = server.checkpoint().await.context("checkpoint")?;
                let counters = server.counters();
                tracing::info!(
                    committed_through = sequence,
                    received = counters.datagrams_received,
                    submitted = counters.commands_submitted,
                    duplicates = counters.duplicate_commands,
                    gaps = counters.gaps_rejected,
                    malformed = counters.malformed_datagrams,
                    "checkpoint",
                );
            }
            _ = tokio::time::sleep(wait) => {}
        }
    }

    let sequence = server.checkpoint().await.context("final checkpoint")?;
    tracing::info!(committed_through = sequence, "shutdown complete");
    Ok(())
}

async fn run_replicated(venue: VenueConfig, args: &Args) -> anyhow::Result<()> {
    let node_id = args.node_id.expect("checked by caller");
    let repl_bind = args.repl_bind.expect("clap enforces repl_bind");
    let mut engine_config = EngineConfig::new(&args.data_dir, venue);
    engine_config.wal.sync = args.sync_level;

    let consensus_peers: Vec<Peer> = args
        .peers
        .iter()
        .map(|peer| Peer {
            id: peer.id,
            address: peer.replication,
        })
        .collect();

    // Node id -> command-plane address, for turning the raft leader id into a
    // `NotLeader` redirect target. Includes this node's own bind address.
    let mut leader_addresses: HashMap<u64, SocketAddr> = args
        .peers
        .iter()
        .map(|peer| (peer.id, peer.command))
        .collect();
    leader_addresses.insert(node_id, args.bind);

    let mut voters: Vec<u64> = consensus_peers.iter().map(|peer| peer.id).collect();
    voters.push(node_id);
    voters.sort_unstable();
    let storage = WalStorage::open(
        wal::WalConfig {
            dir: engine_config.dir.clone(),
            segment_max_bytes: engine_config.wal.segment_max_bytes,
            flush_interval: engine_config.wal.flush_interval,
            max_batch: engine_config.wal.max_batch,
            queue_capacity: engine_config.wal.queue_capacity,
            sync: engine_config.wal.sync,
        },
        voters,
    )
    .context("opening consensus storage")?;

    // Only entries at or below the recovered quorum commit may shape engine
    // state at startup; the driver re-feeds the rest as raft commits them.
    let replay_through = storage
        .recovered_hard_state()
        .commit
        .min(storage.last_log_index());

    let committed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let (proposal_tx, proposal_rx) = std::sync::mpsc::sync_channel(PROPOSAL_QUEUE_CAPACITY);

    let mut driver_config = DriverConfig::new(node_id, repl_bind, consensus_peers);
    driver_config.bootstrap_campaign = args.force_leader;
    let mut driver = ReplicaDriver::start(
        driver_config,
        storage.clone(),
        replay_through,
        proposal_rx,
        committed.clone(),
        failed.clone(),
    )
    .await
    .context("starting consensus driver")?;
    tracing::info!(node_id, %repl_bind, bootstrap_campaign = args.force_leader, "replication plane ready");

    // The command plane binds once for the process's whole life. The engine
    // inside it is swapped on every role change and only served while this
    // node leads; a follower drains its socket and drops (active `NotLeader`
    // redirection replaces the drop in a later step). We start as a follower
    // rebuilt from the committed prefix and let the loop promote us if and
    // when we win leadership.
    let follower = open_follower_engine(
        &driver,
        &storage,
        &engine_config,
        &proposal_tx,
        &committed,
        &failed,
    )?;
    let mut server = build_server(follower, args)?;
    server.set_leader(false);
    // Committed reads must be confirmed by a consensus ReadIndex before they
    // are served, so a deposed or partitioned leader cannot answer stale.
    server.set_confirm_reads(true);
    let mut serving = false;

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let idle = Duration::from_micros(args.idle_micros);
    let mut checkpoint = checkpoint_interval(args.checkpoint_secs);

    loop {
        let received = server.poll(now_millis())?.received;
        let entries = driver.poll().await.context("replication")?;

        // Snapshot transfer: a replica that fell behind the leader's compacted
        // log is fast-forwarded by the leader's snapshot. Its local engine is
        // now stale, so rebuild it from the freshly installed snapshot on disk
        // before applying the streamed suffix. A snapshot only ever lands on a
        // follower, so this also drops any serving state.
        if let Some(index) = driver.take_installed_snapshot() {
            let follower = open_follower_engine(
                &driver,
                &storage,
                &engine_config,
                &proposal_tx,
                &committed,
                &failed,
            )?;
            server.swap_engine(follower);
            serving = false;
            tracing::warn!(
                snapshot_index = index,
                "installed a consensus snapshot; rebuilt engine from it"
            );
        }

        // Role transitions. A node promoted to leader opens a fresh leader
        // engine numbering the next log index and begins serving once its
        // term barrier is committed (`leader_ready`). A deposed leader
        // rebuilds a follower engine from the committed prefix - discarding
        // the speculative suffix it can no longer commit - and stops serving.
        if serving && !driver.is_leader() {
            let follower = open_follower_engine(
                &driver,
                &storage,
                &engine_config,
                &proposal_tx,
                &committed,
                &failed,
            )?;
            server.swap_engine(follower);
            serving = false;
            tracing::warn!(
                term = driver.term(),
                "stepped down; rebuilt engine from the committed prefix"
            );
        } else if !serving && driver.leader_ready() {
            let leader = open_leader_engine(
                &driver,
                &storage,
                &engine_config,
                &proposal_tx,
                &committed,
                &failed,
            )?;
            server.swap_engine(leader);
            // The feed stream epoch is the raft term: a new leader is a new
            // epoch, so consumers resnapshot and resume rather than trusting
            // packet sequences across the leadership change.
            server.set_stream_epoch(driver.term());
            serving = true;
            tracing::info!(
                term = driver.term(),
                "leadership established; serving command plane"
            );
        }

        // Publish the current consensus view so the command plane serves as
        // leader or redirects with `NotLeader` to wherever leadership now is.
        let leader_id = driver.leader_id();
        server.set_leadership(
            serving,
            driver.term(),
            leader_id,
            leader_addresses.get(&leader_id).copied(),
        );

        // Linearizable committed reads: hand each queued read a ReadIndex, and
        // feed back confirmations for the transport to serve on a later poll.
        for token in server.take_unsubmitted_read_tokens() {
            driver.request_read_index(token);
        }
        for (token, read_index) in driver.take_confirmed_reads() {
            server.confirm_read(token, read_index);
        }

        let applied_any = !entries.is_empty();
        for entry in entries {
            // A live leader applied these speculatively at propose time; a
            // follower (or a just-rebuilt engine) applies them here.
            // `apply_committed` skips anything at or below `applied_through`.
            server
                .apply_committed(entry.index, &entry.payload)
                .context("applying committed record")?;
        }

        let wait = if received == 0 && !applied_any {
            idle
        } else {
            Duration::ZERO
        };
        tokio::select! {
            biased;
            _ = &mut ctrl_c => break,
            _ = checkpoint.tick() => {
                checkpoint_replicated(&mut driver, server.engine()).await;
            }
            _ = tokio::time::sleep(wait) => {}
        }
    }

    driver.shutdown().await;
    tracing::info!("shutdown complete");
    Ok(())
}

/// Opens a leader engine numbering the next log index from the current head,
/// replaying through the commit index. `propose_binding` is true so a fresh
/// cluster's first leader writes the venue binding; a re-elected leader finds
/// it already committed and does not re-propose.
fn open_leader_engine(
    driver: &ReplicaDriver,
    storage: &WalStorage,
    config: &EngineConfig,
    proposals: &std::sync::mpsc::SyncSender<engine::Proposal>,
    committed: &Arc<AtomicU64>,
    failed: &Arc<AtomicU64>,
) -> anyhow::Result<engine::Engine> {
    let log = ReplicatedLog::new(
        storage.shared_wal(),
        driver.last_index() + 1,
        proposals.clone(),
        PROPOSAL_QUEUE_CAPACITY,
        committed.clone(),
        failed.clone(),
    );
    engine::Engine::open_replicated(config.clone(), log, driver.commit_index(), true)
        .context("opening leader engine")
}

/// Opens a follower engine that only applies committed records. Replay stops
/// at the commit index (bounded by the local head), so a deposed leader's
/// uncommitted speculative suffix never shapes visible state; the driver
/// re-feeds those records if and when raft commits them.
fn open_follower_engine(
    driver: &ReplicaDriver,
    storage: &WalStorage,
    config: &EngineConfig,
    proposals: &std::sync::mpsc::SyncSender<engine::Proposal>,
    committed: &Arc<AtomicU64>,
    failed: &Arc<AtomicU64>,
) -> anyhow::Result<engine::Engine> {
    let replay_through = driver.commit_index().min(storage.last_log_index());
    let log = ReplicatedLog::new(
        storage.shared_wal(),
        storage.last_log_index() + 1,
        proposals.clone(),
        PROPOSAL_QUEUE_CAPACITY,
        committed.clone(),
        failed.clone(),
    );
    engine::Engine::open_replicated(config.clone(), log, replay_through, false)
        .context("opening follower engine")
}

/// Checkpoints committed state when the engine is quiesced (applied ==
/// commit). Under sustained ingress on a leader the speculative gap rarely
/// closes at the timer tick; skipping is safe - only segment reclamation is
/// deferred, never correctness.
async fn checkpoint_replicated(driver: &mut ReplicaDriver, engine: &Engine) {
    if engine.applied_through() != driver.commit_index() {
        tracing::debug!(
            applied = engine.applied_through(),
            commit = driver.commit_index(),
            "skipping checkpoint: not quiesced"
        );
        return;
    }
    match engine.committed_state_bytes() {
        Ok((applied, bytes)) => match driver.checkpoint(applied, &bytes).await {
            Ok(sequence) => tracing::info!(committed_through = sequence, "checkpoint"),
            Err(error) => tracing::warn!(%error, "checkpoint failed"),
        },
        Err(error) => tracing::warn!(%error, "checkpoint state serialization failed"),
    }
}

fn checkpoint_interval(secs: u64) -> tokio::time::Interval {
    // A far-future interval stands in for "disabled" so the select arms stay
    // uniform; it simply never fires.
    let period = if secs == 0 {
        Duration::from_secs(u64::MAX)
    } else {
        Duration::from_secs(secs)
    };
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.reset(); // The first tick resolves immediately; skip it.
    interval
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

fn start_epoch() -> u64 {
    // Non-zero, and monotonic enough across restarts to signal consumers that
    // the feed's packet sequence space has reset.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs().max(1))
        .unwrap_or(1)
}
