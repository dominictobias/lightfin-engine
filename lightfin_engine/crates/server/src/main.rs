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
//! its engine record is durable. The two feeds carry the durable effects of
//! those records in WAL order. A venue gateway consumes all three; see
//! `venue_go_example` for a worked client.
//!
//! The loop is deliberately a single polling thread so the deployment owns its
//! CPU, its idle strategy, and its checkpoint cadence. It is not a throughput
//! showcase - it is the smallest correct way to run the engine.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use engine::{Engine, EngineConfig, VenueConfig};
use lightfin_transport::{
    MarketDataPublisher, PrivateDataPublisher, UdpServer, UdpServerConfig,
};

/// Run a single Lightfin engine instance over UDP.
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

    /// How often to checkpoint: make submitted commands durable, snapshot, and
    /// reclaim covered WAL segments. Zero disables periodic checkpoints.
    #[arg(long, default_value = "30")]
    checkpoint_secs: u64,

    /// Sleep between polls when no datagrams arrive. Lower trades CPU for
    /// latency; higher trades latency for CPU.
    #[arg(long, default_value = "100")]
    idle_micros: u64,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();

    let venue = VenueConfig::load(&args.config)
        .with_context(|| format!("loading venue config {}", args.config.display()))?;
    let venue_id = venue.venue_id.clone();
    let markets: Vec<_> = venue.markets.iter().map(|m| m.symbol.clone()).collect();

    std::fs::create_dir_all(&args.data_dir)
        .with_context(|| format!("creating data dir {}", args.data_dir.display()))?;

    let engine = Engine::open(EngineConfig::new(&args.data_dir, venue))
        .context("opening engine")?;

    let mut server = UdpServer::bind(args.bind, engine, UdpServerConfig::default())
        .context("binding command socket")?;
    let bound = server.local_addr()?;

    let epoch = args.stream_epoch.unwrap_or_else(start_epoch);
    if let Some(destination) = args.market_data {
        let socket = UdpSocket::bind(args.market_data_bind).context("binding market-data socket")?;
        server = server
            .with_market_data(MarketDataPublisher::new(socket, destination, epoch)?);
        tracing::info!(%destination, epoch, "public market-data feed enabled");
    }
    if let Some(destination) = args.private_data {
        let socket = UdpSocket::bind(args.private_data_bind).context("binding private-data socket")?;
        server = server
            .with_private_data(PrivateDataPublisher::new(socket, destination, epoch)?);
        tracing::info!(%destination, epoch, "private account feed enabled");
    }

    tracing::info!(
        venue = %venue_id,
        %bound,
        data_dir = %args.data_dir.display(),
        markets = ?markets,
        "engine ready",
    );

    // Periodic durability + segment reclamation, and shutdown, both need an
    // async context; the hot poll itself is synchronous and non-blocking.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building runtime")?;
    runtime.block_on(run(server, &args))
}

async fn run(mut server: UdpServer, args: &Args) -> anyhow::Result<()> {
    let idle = Duration::from_micros(args.idle_micros);
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    // A far-future interval stands in for "disabled" so the select arm below
    // stays uniform; it simply never fires.
    let period = if args.checkpoint_secs == 0 {
        Duration::from_secs(u64::MAX)
    } else {
        Duration::from_secs(args.checkpoint_secs)
    };
    let mut checkpoint = tokio::time::interval(period);
    checkpoint.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    checkpoint.tick().await; // The first tick resolves immediately; skip it.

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
                    durable_through = sequence,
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
    tracing::info!(durable_through = sequence, "shutdown complete");
    Ok(())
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
