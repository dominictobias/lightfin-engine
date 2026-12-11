//! The Lightfin engine server.
//!
//! One process owns one engine: every market's book and every account's
//! balance behind a single write-ahead log and a single writer. This binary
//! wires that engine to its three UDP planes and drives the poll loop:
//!
//! - a trusted **command** plane (order entry, market lifecycle, health);
//! - a best-effort **public market-data** feed (trades, rests, cancels);
//! - a best-effort **private account** feed (executions and order outcomes).
//!
//! The command plane is request/response and only acknowledges a command once
//! its engine record is committed. The two feeds carry the committed effects
//! of those records in WAL order. A venue gateway consumes all three; see
//! `venue_rust_example` for a worked example.
//!
//! # Replicated mode
//!
//! With `--node-id`, `--repl-bind`, and one `--peer id=repl_addr@command_addr`
//! per peer, the process joins a three-node group (see `docs/replication.md`).
//! Raft elects the leader. It serves commands after committing its term
//! barrier, while followers replicate and apply committed records into a
//! warm engine.
//!
//! The loop is deliberately a single polling thread so the deployment owns its
//! CPU, its idle strategy, and its checkpoint cadence. It is not a throughput
//! showcase - it is the smallest correct way to run the engine.

mod catalog;

use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use consensus::{
    CommittedEntry, DriverConfig, DriverService, DriverShared, Idle, Peer, VoterReplacement,
    WalStorage,
};
use engine::{Engine, EngineConfig, ReplicatedLog, VenueConfig};
use lightfin_transport::{MarketDataPublisher, PrivateDataPublisher, UdpServer, UdpServerConfig};

/// Mirrors the WAL queue bound: proposals waiting for the consensus driver.
const PROPOSAL_QUEUE_CAPACITY: usize = 8192;
/// How long a leader pauses intake waiting for its speculative state to
/// commit before giving up on this checkpoint (e.g. it lost its quorum).
const QUIESCE_TIMEOUT: Duration = Duration::from_millis(100);
/// Interval between replicated-mode transport stats lines.
const STATS_SECS: u64 = 5;

/// Run a Lightfin engine instance over UDP.
#[derive(Debug, Parser)]
#[command(name = "lightfin", version, about)]
struct Args {
    /// Venue topology and command-plane gateway grants.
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

    /// Feed stream epoch. Consumers recover from their cursor when it changes.
    /// Use a distinct epoch on restart. The default is the start time in seconds.
    #[arg(long)]
    stream_epoch: Option<u64>,

    /// How often to checkpoint: snapshot committed state and reclaim covered
    /// WAL segments. Zero disables periodic checkpoints.
    #[arg(long, default_value = "30")]
    checkpoint_secs: u64,

    /// Atomically publish a committed market catalog report to this file.
    #[arg(long)]
    market_catalog_report: Option<PathBuf>,

    /// Busy-poll for this long after the last command, ack, or applied record
    /// before falling back to `--idle-micros` sleeps. It should cover a
    /// quorum round trip; a very large value dedicates the core to the loop.
    #[arg(long, default_value = "1000")]
    spin_micros: u64,

    /// Sleep between polls once the spin window has passed with no work.
    /// Lower trades CPU for latency; higher trades latency for CPU.
    #[arg(long, default_value = "50")]
    idle_micros: u64,

    /// What each WAL group-commit boundary forces to storage (Aeron-style
    /// sync level): `page-cache` (0) acknowledges from the OS page cache,
    /// `barrier` orders writes to the device without forcing its cache
    /// (macOS), `data` (1) forces data pages, `all` (2) forces data and
    /// metadata. Levels below `data` can lose acknowledged commands on
    /// power loss; see docs/engine.md.
    #[arg(long, default_value = "data", value_parser = parse_sync_level)]
    sync_level: wal::SyncLevel,

    /// WAL group-commit flush interval, microseconds. The group-commit thread
    /// forces a batch at least this often; a smaller value lowers commit
    /// latency at the cost of more flushes. Omit to use the WAL default.
    #[arg(long)]
    flush_micros: Option<u64>,

    /// Maximum records per WAL group-commit batch. A larger batch amortizes the
    /// flush over more records under load. Omit to use the WAL default.
    #[arg(long)]
    max_batch: Option<usize>,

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

    /// Campaign early to bootstrap a leaderless cluster.
    #[arg(long, requires = "node_id")]
    force_leader: bool,

    /// Replace an offline voter with a fresh Raft ID as RETIRING:JOINING.
    /// Set on both surviving voters and the replacement during maintenance.
    #[arg(long, value_parser = parse_replacement, requires = "node_id")]
    replace_voter: Option<VoterReplacement>,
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

fn parse_replacement(value: &str) -> Result<VoterReplacement, String> {
    let (retiring, joining) = value.split_once(':').ok_or("expected RETIRING:JOINING")?;
    let retiring = retiring.parse().map_err(|_| "invalid retiring voter ID")?;
    let joining = joining.parse().map_err(|_| "invalid joining voter ID")?;
    if retiring == 0 || joining == 0 || retiring == joining {
        return Err("replacement requires two distinct, nonzero IDs".to_string());
    }
    Ok(VoterReplacement { retiring, joining })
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

    let shutdown = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(signal, shutdown.clone())
            .context("installing signal handler")?;
    }
    if args.sync_level != wal::SyncLevel::Data && args.sync_level != wal::SyncLevel::All {
        tracing::warn!(
            sync_level = ?args.sync_level,
            "WAL sync level below `data`: acknowledged commands can be lost on OS crash or \
             power failure (process crashes remain safe)",
        );
    }

    if args.node_id.is_some() {
        run_replicated(venue, &args, &shutdown)
    } else {
        let mut engine_config = EngineConfig::new(&args.data_dir, venue);
        engine_config.wal.sync = args.sync_level;
        if let Some(micros) = args.flush_micros {
            engine_config.wal.flush_interval = Duration::from_micros(micros);
        }
        if let Some(batch) = args.max_batch {
            engine_config.wal.max_batch = batch;
        }
        let engine = Engine::open(engine_config).context("opening engine")?;
        let server = build_server(engine, &args)?;
        run_local(server, &args, &shutdown)
    }
}

fn idle(args: &Args) -> Idle {
    Idle::new(
        Duration::from_micros(args.spin_micros),
        Duration::from_micros(args.idle_micros),
    )
}

/// A periodic deadline checked from the poll loop; `None` when disabled.
struct Every(Option<(Duration, Instant)>);

impl Every {
    fn secs(secs: u64) -> Self {
        let period = Duration::from_secs(secs);
        Self((secs > 0).then(|| (period, Instant::now() + period)))
    }

    fn due(&mut self) -> bool {
        match &mut self.0 {
            Some((period, next)) if Instant::now() >= *next => {
                *next = Instant::now() + *period;
                true
            }
            _ => false,
        }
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

fn run_local(mut server: UdpServer, args: &Args, shutdown: &AtomicBool) -> anyhow::Result<()> {
    // The checkpoint awaits the WAL's durability barrier; nothing else in the
    // loop is async.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .context("building runtime")?;
    let mut idle = idle(args);
    let mut checkpoint = Every::secs(args.checkpoint_secs);
    let mut catalog = catalog::Publisher::new(args.market_catalog_report.clone())?;

    while !shutdown.load(Ordering::Relaxed) {
        let polled = server.poll(now_millis())?;
        catalog.poll(server.engine());
        if checkpoint.due() {
            let sequence = runtime
                .block_on(server.checkpoint())
                .context("checkpoint")?;
            let counters = server.counters();
            tracing::info!(
                committed_through = sequence,
                received = counters.datagrams_received,
                submitted = counters.commands_submitted,
                duplicates = counters.duplicate_commands,
                gaps = counters.gaps_rejected,
                malformed = counters.malformed_datagrams,
                unauthorized = counters.unauthorized_requests,
                "checkpoint",
            );
        }
        idle.after_pass(polled.received > 0 || polled.sent > 0 || polled.pending > 0);
    }

    let sequence = runtime
        .block_on(server.checkpoint())
        .context("final checkpoint")?;
    tracing::info!(committed_through = sequence, "shutdown complete");
    Ok(())
}

fn run_replicated(venue: VenueConfig, args: &Args, shutdown: &AtomicBool) -> anyhow::Result<()> {
    let node_id = args.node_id.expect("checked by caller");
    let repl_bind = args.repl_bind.expect("clap enforces repl_bind");
    let mut engine_config = EngineConfig::new(&args.data_dir, venue);
    engine_config.wal.sync = args.sync_level;
    if let Some(micros) = args.flush_micros {
        engine_config.wal.flush_interval = Duration::from_micros(micros);
    }
    if let Some(batch) = args.max_batch {
        engine_config.wal.max_batch = batch;
    }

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
    anyhow::ensure!(
        voters[0] != 0 && !voters.windows(2).any(|ids| ids[0] == ids[1]),
        "node and peer IDs must be distinct and nonzero"
    );
    if let Some(plan) = args.replace_voter {
        anyhow::ensure!(
            voters.len() == 4
                && voters.contains(&plan.retiring)
                && voters.contains(&plan.joining)
                && node_id != plan.retiring
                && args.checkpoint_secs > 0,
            "replacement requires addresses for all three original voters and the joining ID, \
             a surviving or joining local ID, and periodic checkpoints"
        );
        if node_id == plan.joining {
            // A joining node discovers membership from the leader's first
            // checkpoint. Until then it is ineligible for elections.
            voters.clear();
        } else {
            voters.retain(|id| *id != plan.joining);
        }
    }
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
    driver_config.replacement = args.replace_voter;
    // The consensus driver runs on its own thread (see
    // `docs/replication-throughput.md`, A1). The matching loop below never
    // blocks on it: it submits commands, reads the published `DriverShared`
    // view, drains committed records, and reads the commit watermark.
    let service = DriverService::spawn_with_idle(
        driver_config,
        storage.clone(),
        replay_through,
        proposal_rx,
        committed.clone(),
        failed.clone(),
        idle(args),
    )
    .context("starting consensus service")?;
    tracing::info!(node_id, %repl_bind, bootstrap_campaign = args.force_leader, "replication plane ready");

    // The command plane binds once. A follower answers health and redirects
    // commands. We start with the committed prefix and open a leader engine
    // after winning the election and committing the term barrier.
    let follower = open_follower_engine(
        service.shared(),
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
    let mut serving = false;
    let mut snapshot_gen = service.shared().installed_snapshot_generation();
    let mut committed_buf: Vec<CommittedEntry> = Vec::new();

    let mut idle = idle(args);
    let mut checkpoint = Every::secs(args.checkpoint_secs);
    let mut quiesce_since: Option<Instant> = None;
    let mut stats = Every::secs(STATS_SECS);
    let mut max_pass = Duration::ZERO;
    let mut catalog = catalog::Publisher::new(args.market_catalog_report.clone())?;

    while !shutdown.load(Ordering::Relaxed) {
        // Fail stop: without its consensus thread this node can neither
        // commit nor follow, and must not linger looking healthy.
        if !service.is_running() {
            anyhow::bail!("consensus service stopped");
        }
        let pass_started = Instant::now();
        let polled = server.poll(now_millis())?;
        let shared = service.shared();

        // Snapshot transfer: a replica that fell behind the leader's compacted
        // log is fast-forwarded by the leader's snapshot. The service installs
        // it and bumps the generation; our engine is now stale, so rebuild it
        // from the freshly installed snapshot on disk before applying the
        // streamed suffix. A snapshot only ever lands on a follower, so this
        // also drops any serving state.
        let current_gen = shared.installed_snapshot_generation();
        if current_gen != snapshot_gen {
            snapshot_gen = current_gen;
            let follower = open_follower_engine(
                shared,
                &storage,
                &engine_config,
                &proposal_tx,
                &committed,
                &failed,
            )?;
            server.swap_engine(follower);
            serving = false;
            tracing::warn!(
                snapshot_index = shared.installed_snapshot_index(),
                "installed a consensus snapshot; rebuilt engine from it"
            );
        }

        // Role transitions. A node promoted to leader opens a fresh leader
        // engine numbering the next log index and begins serving once its
        // term barrier is committed (`leader_ready`). A deposed leader
        // rebuilds a follower engine from the committed prefix - discarding
        // the speculative suffix it can no longer commit - and stops serving.
        if serving && !shared.is_leader() {
            let follower = open_follower_engine(
                shared,
                &storage,
                &engine_config,
                &proposal_tx,
                &committed,
                &failed,
            )?;
            server.swap_engine(follower);
            serving = false;
            tracing::warn!(
                term = shared.term(),
                "stepped down; rebuilt engine from the committed prefix"
            );
        } else if !serving && shared.leader_ready() {
            let leader = open_leader_engine(
                shared,
                &storage,
                &engine_config,
                &proposal_tx,
                &committed,
                &failed,
            )?;
            server.swap_engine(leader);
            // The feed stream epoch is the raft term: a new leader is a new
            // epoch, so consumers resume from their applied WAL cursor.
            server.set_stream_epoch(shared.term());
            serving = true;
            tracing::info!(
                term = shared.term(),
                "leadership established; serving command plane"
            );
        }

        // Publish the current consensus view so the command plane serves as
        // leader or redirects with `NotLeader` to wherever leadership now is.
        let leader_id = shared.leader_id();
        server.set_leadership(
            serving,
            shared.term(),
            leader_id,
            leader_addresses.get(&leader_id).copied(),
        );

        // Apply committed records handed back by the service. A live leader
        // applied these speculatively at propose time; a follower (or a
        // just-rebuilt engine) applies them here. `apply_committed` skips
        // anything at or below `applied_through`.
        committed_buf.clear();
        service.drain_committed(&mut committed_buf);
        let applied_any = !committed_buf.is_empty();
        for entry in committed_buf.drain(..) {
            server
                .apply_committed(entry.index, &entry.payload)
                .context("applying committed record")?;
        }
        // Followers already apply only committed records. Capture the catalog
        // there so allocating a copy stays off the matching leader's thread.
        if !serving || args.peers.is_empty() {
            catalog.poll(server.engine());
        }

        // A leader's engine runs speculatively ahead of the commit index, so
        // it checkpoints by pausing intake until commit catches up - about
        // one replication round trip - while acks keep flushing.
        if let Some(since) = quiesce_since {
            let caught_up = server.engine().applied_through() <= shared.commit_index();
            if !serving || caught_up || since.elapsed() >= QUIESCE_TIMEOUT {
                if caught_up {
                    checkpoint_replicated(&service, server.engine(), since);
                } else {
                    tracing::warn!(
                        applied = server.engine().applied_through(),
                        commit = shared.commit_index(),
                        "checkpoint skipped: leader did not quiesce"
                    );
                }
                server.set_intake_paused(false);
                quiesce_since = None;
            }
        }
        if checkpoint.due() {
            if serving {
                server.set_intake_paused(true);
                quiesce_since = Some(Instant::now());
            } else {
                checkpoint_replicated(&service, server.engine(), Instant::now());
            }
        }
        max_pass = max_pass.max(pass_started.elapsed());
        if stats.due() {
            let counters = server.counters();
            tracing::info!(
                commit = shared.commit_index(),
                received = counters.datagrams_received,
                submitted = counters.commands_submitted,
                duplicates = counters.duplicate_commands,
                gaps = counters.gaps_rejected,
                unauthorized = counters.unauthorized_requests,
                sent = counters.responses_sent,
                dropped = counters.responses_dropped,
                pending_full = counters.pending_full,
                max_pass_micros = std::mem::take(&mut max_pass).as_micros() as u64,
                "transport stats",
            );
        }
        // Pending acks keep the loop hot: they release the moment the commit
        // watermark passes them.
        idle.after_pass(
            polled.received > 0 || polled.sent > 0 || polled.pending > 0 || applied_any,
        );
    }

    service.shutdown();
    tracing::info!("shutdown complete");
    Ok(())
}

/// Opens a leader engine numbering the next log index from the current head,
/// replaying through the commit index. `propose_binding` is true so a fresh
/// cluster's first leader writes the venue binding; a re-elected leader finds
/// it already committed and does not re-propose. The head and commit index come
/// from the service's published view - safe to read here because leadership is
/// only opened at `leader_ready`, when nothing is in flight to move them.
fn open_leader_engine(
    shared: &DriverShared,
    storage: &WalStorage,
    config: &EngineConfig,
    proposals: &std::sync::mpsc::SyncSender<engine::Proposal>,
    committed: &Arc<AtomicU64>,
    failed: &Arc<AtomicU64>,
) -> anyhow::Result<engine::Engine> {
    let log = ReplicatedLog::new(
        storage.shared_wal(),
        shared.last_index() + 1,
        proposals.clone(),
        PROPOSAL_QUEUE_CAPACITY,
        committed.clone(),
        failed.clone(),
    );
    engine::Engine::open_replicated(config.clone(), log, shared.commit_index(), true)
        .context("opening leader engine")
}

/// Opens a follower engine that only applies committed records. Replay stops
/// at the commit index (bounded by the local head), so a deposed leader's
/// uncommitted speculative suffix never shapes visible state; the service
/// re-feeds those records if and when raft commits them.
fn open_follower_engine(
    shared: &DriverShared,
    storage: &WalStorage,
    config: &EngineConfig,
    proposals: &std::sync::mpsc::SyncSender<engine::Proposal>,
    committed: &Arc<AtomicU64>,
    failed: &Arc<AtomicU64>,
) -> anyhow::Result<engine::Engine> {
    let replay_through = shared.commit_index().min(storage.last_log_index());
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

/// Checkpoints engine state when it holds only committed records (applied <=
/// commit). The engine owns the state, so it serializes it here and hands the
/// bytes to the service thread to compact under. Skipping is safe - only log
/// and segment reclamation is deferred, never correctness. `since` is when
/// the checkpoint started, including any leader quiesce.
fn checkpoint_replicated(service: &DriverService, engine: &Engine, since: Instant) {
    let commit = service.shared().commit_index();
    if engine.applied_through() > commit {
        tracing::debug!(
            applied = engine.applied_through(),
            commit,
            "skipping checkpoint: speculative state not committed"
        );
        return;
    }
    let quiesce = since.elapsed();
    match engine.committed_state_bytes() {
        Ok((applied, bytes)) => {
            tracing::info!(
                applied,
                bytes = bytes.len(),
                quiesce_micros = quiesce.as_micros() as u64,
                serialize_micros = (since.elapsed() - quiesce).as_micros() as u64,
                "checkpoint requested"
            );
            service.request_checkpoint(applied, bytes);
        }
        Err(error) => tracing::warn!(%error, "checkpoint state serialization failed"),
    }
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
