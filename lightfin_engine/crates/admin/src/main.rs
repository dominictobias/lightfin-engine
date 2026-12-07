mod auth;
mod backup;
mod database;
mod markets;
mod operator;
mod recovery;
mod sources;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::{Json, Router, routing::get};
use clap::{Parser, Subcommand};
use lightfin_protocol::EngineHealth;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tower_http::services::ServeDir;

use database::Database;
use sources::{Checkpoint, ProjectionReport, VoterReading};

#[derive(Parser)]
#[command(about = "Serve Lightfin cluster status and operator controls")]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long, default_value = "127.0.0.1:8080")]
    bind: SocketAddr,
    #[arg(long)]
    ui_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=300))]
    poll_seconds: u64,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Create the first invitation administrator.
    Bootstrap { account: String },
    /// Revoke the account's keys and active session.
    Revoke { account: String },
    /// Create an audit database for an unused market administration gateway.
    InitMarketAudit,
    /// Back up the configured admin databases while the service is running.
    Backup {
        /// Existing directory in which to publish a new backup.
        #[arg(long)]
        output_dir: PathBuf,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    voters: Vec<Voter>,
    #[serde(default)]
    projections: Vec<Projection>,
    state_dir: Option<PathBuf>,
    market_administration: Option<markets::Config>,
    recovery: Option<recovery::Config>,
    local_accounts: Option<auth::Config>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Voter {
    id: u64,
    command_address: SocketAddr,
    checkpoint_log: PathBuf,
    market_catalog_report: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
    name: String,
    report_file: PathBuf,
}

impl Config {
    fn state_directory(&self) -> Result<&Path> {
        self.state_dir
            .as_deref()
            .context("configure state_dir to use local accounts or recovery")
    }

    fn open_database(&self, ui_dir: Option<&Path>) -> Result<Database> {
        Database::open(self.state_directory()?, ui_dir)
    }

    fn open_account_database(&self) -> Result<Database> {
        ensure!(
            self.local_accounts.is_some(),
            "configure local_accounts before provisioning users"
        );
        self.open_database(None)
    }

    fn needs_database(&self) -> bool {
        self.local_accounts.is_some() || self.recovery.is_some()
    }

    fn validate(&self) -> Result<()> {
        ensure!(!self.voters.is_empty(), "configure all Raft voters");
        let mut ids = HashSet::new();
        let mut addresses = HashSet::new();
        for voter in &self.voters {
            ensure!(
                voter.id != 0 && ids.insert(voter.id),
                "voter IDs must be unique and nonzero"
            );
            let address = voter.command_address;
            ensure!(
                address.port() != 0 && !address.ip().is_unspecified() && addresses.insert(address),
                "voter command addresses must be distinct and routable"
            );
        }
        let mut names = HashSet::new();
        for projection in &self.projections {
            ensure!(
                !projection.name.trim().is_empty() && names.insert(&projection.name),
                "projection names must be unique and nonempty"
            );
        }
        Ok(())
    }
}

// WAL indexes, Raft terms, and node IDs can exceed JavaScript's exact integer range.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(into = "String", try_from = "String")]
struct Counter(u64);

impl From<Counter> for String {
    fn from(counter: Counter) -> Self {
        counter.0.to_string()
    }
}

impl TryFrom<String> for Counter {
    type Error = std::num::ParseIntError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse().map(Self)
    }
}

#[derive(Serialize)]
struct VoterStatus {
    id: Counter,
    health: &'static str,
    term: Option<Counter>,
    committed_through: Option<Counter>,
}

#[derive(Serialize)]
struct ProjectionStatus {
    name: String,
    cursor: Option<Counter>,
    lag: Option<Counter>,
    replay_floor: Option<Counter>,
    expiry: &'static str,
    reported_at_ms: Option<u64>,
}

#[derive(Serialize)]
struct Sample {
    sampled_at_ms: u64,
    term: Option<Counter>,
    leader_id: Option<Counter>,
    committed_through: Option<Counter>,
    checkpoint: Option<Checkpoint>,
    voters: Vec<VoterStatus>,
    projections: Vec<ProjectionStatus>,
    #[serde(skip)]
    catalog: Option<Arc<markets::Catalog>>,
}

#[derive(Clone)]
struct Cache {
    current: Arc<RwLock<Option<Arc<Sample>>>>,
    stale_after_ms: u64,
}

#[derive(Serialize)]
struct StatusView {
    sample: Option<Arc<Sample>>,
    sample_age_ms: Option<u64>,
    stale_after_ms: u64,
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut config: Config = serde_json::from_slice(&std::fs::read(&args.config)?)
        .with_context(|| format!("reading {}", args.config.display()))?;
    config.validate()?;
    if let Some(command) = args.command {
        match command {
            Command::Bootstrap { account } => {
                println!(
                    "{}",
                    auth::bootstrap(config.open_account_database()?, &account)?
                );
            }
            Command::Revoke { account } => auth::revoke(config.open_account_database()?, &account)?,
            Command::InitMarketAudit => config
                .market_administration
                .context("configure market_administration before provisioning its audit")?
                .provision_audit()?,
            Command::Backup { output_dir } => {
                println!("{}", backup::save(&config, &output_dir)?.display());
            }
        }
        return Ok(());
    }
    let ui_dir = args
        .ui_dir
        .context("pass the built dashboard as --ui-dir")?;
    ensure!(
        ui_dir.join("index.html").is_file(),
        "build the UI and pass its dist directory as --ui-dir"
    );
    let needs_database = config.needs_database();
    ensure!(
        !needs_database || args.bind.ip().is_loopback(),
        "local accounts and recovery require a loopback bind behind a trusted proxy"
    );
    let listener = TcpListener::bind(args.bind)
        .await
        .context("binding dashboard")?;
    let (auth, recovery) = if needs_database {
        let database = config.open_database(Some(&ui_dir))?;
        let auth = config
            .local_accounts
            .take()
            .map(|config| auth::Auth::open(config, database.clone()))
            .transpose()?;
        let recovery = config
            .recovery
            .take()
            .map(|config| recovery::Operations::open(config, &ui_dir, &database))
            .transpose()?;
        (auth, recovery)
    } else {
        (None, None)
    };

    let cache = Cache {
        current: Arc::default(),
        stale_after_ms: args.poll_seconds * 3_000,
    };
    let catalog_configured = config
        .voters
        .iter()
        .any(|voter| voter.market_catalog_report.is_some());
    let operations = config
        .market_administration
        .take()
        .map(|administration| {
            ensure!(
                args.bind.ip().is_loopback(),
                "market administration requires a loopback bind behind a trusted proxy"
            );
            markets::Operations::open(administration, &config.voters)
        })
        .transpose()?;
    let worker = operations
        .clone()
        .map(|operations| tokio::spawn(operations.run()));
    let recovery_worker = recovery
        .clone()
        .map(|operations| tokio::spawn(operations.run()));
    let mut api = Router::new()
        .route("/api/status", get(status))
        .with_state(cache.clone())
        .merge(markets::routes(
            cache.clone(),
            operations,
            catalog_configured,
        ))
        .merge(recovery::routes(recovery));
    if let Some(auth) = auth.clone() {
        api = api.route_layer(axum::middleware::from_fn_with_state(
            auth,
            auth::require_session,
        ));
    }
    let local_accounts = auth.is_some();
    let mut app = api
        .merge(auth::routes(auth))
        .fallback_service(ServeDir::new(ui_dir));
    if local_accounts {
        app = app.layer(axum::middleware::from_fn(auth::security_headers));
    }
    let interval = Duration::from_secs(args.poll_seconds);
    let collector = tokio::spawn(collect(config, cache, interval));
    eprintln!(
        "Lightfin admin listening on http://{}",
        listener.local_addr()?
    );
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await;
    collector.abort();
    if let Some(worker) = worker {
        worker.abort();
    }
    if let Some(worker) = recovery_worker {
        worker.abort();
        let _ = worker.await;
    }
    result.context("serving dashboard")
}

async fn shutdown() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = term.recv() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn status(State(cache): State<Cache>) -> impl IntoResponse {
    let sample = cache.current.read().expect("sample cache").clone();
    let sample_age_ms = sample
        .as_ref()
        .map(|sample| unix_ms().saturating_sub(sample.sampled_at_ms));
    let status = if sample.is_some() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let body = StatusView {
        sample,
        sample_age_ms,
        stale_after_ms: cache.stale_after_ms,
    };
    (status, [(header::CACHE_CONTROL, "no-store")], Json(body))
}

async fn collect(config: Config, cache: Cache, interval: Duration) {
    let mut sequence = unix_ms();
    let mut catalog: Option<Arc<markets::Catalog>> = None;
    loop {
        sequence = sequence.wrapping_add(1);
        let mut probes = JoinSet::new();
        for (index, voter) in config.voters.iter().enumerate() {
            let address = voter.command_address;
            let log = voter.checkpoint_log.clone();
            let catalog_path = voter.market_catalog_report.clone();
            probes.spawn(async move {
                let (reading, report) = tokio::join!(
                    sources::read_voter(address, sequence, &log),
                    sources::read_catalog(catalog_path.as_deref()),
                );
                (index, reading, report)
            });
        }
        let mut readings = vec![VoterReading::default(); config.voters.len()];
        while let Some(result) = probes.join_next().await {
            if let Ok((index, reading, report)) = result {
                readings[index] = reading;
                if let Some(report) = report
                    && catalog
                        .as_ref()
                        .is_none_or(|current| current.position() < report.position())
                {
                    catalog = Some(Arc::new(report));
                }
            }
        }
        let health: Vec<_> = config
            .voters
            .iter()
            .zip(&readings)
            .filter_map(|(voter, reading)| reading.health.map(|health| (voter.id, health)))
            .collect();
        let term = health.iter().map(|(_, health)| health.term).max();
        let commit = health
            .iter()
            .map(|(_, health)| health.committed_through)
            .max();
        let checkpoint = readings
            .iter()
            .filter_map(|reading| reading.checkpoint)
            .max_by_key(|checkpoint| (checkpoint.sequence.0, checkpoint.published_at_ms));
        let voters = config
            .voters
            .iter()
            .zip(readings)
            .map(|(voter, reading)| VoterStatus {
                id: Counter(voter.id),
                health: match reading.health {
                    Some(health) if health.poisoned => "poisoned",
                    Some(health) if health.ready => "ready",
                    Some(_) => "starting",
                    None => "unreachable",
                },
                term: reading.health.map(|health| Counter(health.term)),
                committed_through: reading
                    .health
                    .map(|health| Counter(health.committed_through)),
            })
            .collect();

        let mut projections = Vec::with_capacity(config.projections.len());
        for projection in &config.projections {
            let report = sources::read_projection(&projection.report_file).await;
            projections.push(projection_status(projection.name.clone(), report, commit));
        }
        let sample = Sample {
            sampled_at_ms: unix_ms(),
            term: term.map(Counter),
            leader_id: term
                .and_then(|term| leader(&health, term, config.voters.len()))
                .map(Counter),
            committed_through: commit.map(Counter),
            checkpoint,
            voters,
            projections,
            catalog: catalog.clone(),
        };
        *cache.current.write().expect("sample cache") = Some(Arc::new(sample));
        tokio::time::sleep(interval).await;
    }
}

fn leader(health: &[(u64, EngineHealth)], term: u64, voter_count: usize) -> Option<u64> {
    let candidate = health
        .iter()
        .find(|(id, h)| {
            h.term == term && h.leader_id == *id && h.is_leader && h.ready && !h.poisoned
        })?
        .0;
    let agreeing = health
        .iter()
        .filter(|(_, h)| h.term == term && h.leader_id == candidate)
        .count();
    (agreeing > voter_count / 2).then_some(candidate)
}

fn projection_status(
    name: String,
    report: Option<ProjectionReport>,
    commit: Option<u64>,
) -> ProjectionStatus {
    let cursor = report.map(|report| report.cursor);
    let expiry = match report {
        Some(report) => match report.replay_floor {
            Some(floor) if report.cursor < floor => "expired",
            Some(_) => "retained",
            None => "unknown",
        },
        None => "unavailable",
    };
    ProjectionStatus {
        name,
        cursor: cursor.map(Counter),
        lag: commit
            .zip(cursor)
            .and_then(|(commit, cursor)| commit.checked_sub(cursor))
            .map(Counter),
        replay_floor: report.and_then(|report| report.replay_floor).map(Counter),
        expiry,
        reported_at_ms: report.map(|report| report.reported_at_ms),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(term: u64, leader_id: u64, is_leader: bool) -> EngineHealth {
        EngineHealth {
            ready: true,
            poisoned: false,
            is_leader,
            poisoned_sequence: 0,
            applied_through: 100,
            committed_through: 100,
            durable_through: 100,
            wal_write_failures: 0,
            wal_queue_rejections: 0,
            wal_flushes: 0,
            term,
            leader_id,
        }
    }

    #[test]
    fn leader_requires_quorum_agreement_in_the_highest_sampled_term() {
        let isolated = (1, health(7, 1, true));
        let promoted = (2, health(8, 2, true));
        let follower = (3, health(8, 2, false));
        assert_eq!(leader(&[isolated, promoted, follower], 8, 3), Some(2));
        assert_eq!(leader(&[isolated, promoted], 8, 3), None);
        assert_eq!(leader(&[isolated], 7, 3), None);
        assert_eq!(leader(&[isolated, follower], 8, 3), None);
    }

    #[test]
    fn record_complete_cursor_at_the_replay_floor_is_retained() {
        let report = ProjectionReport {
            cursor: 90,
            replay_floor: Some(90),
            reported_at_ms: 1,
        };
        let boundary = projection_status("venue".into(), Some(report), Some(100));
        assert_eq!(boundary.expiry, "retained");
        assert_eq!(boundary.lag.unwrap().0, 10);
        let expired = ProjectionReport {
            cursor: 89,
            ..report
        };
        assert_eq!(
            projection_status("venue".into(), Some(expired), Some(100)).expiry,
            "expired"
        );
        assert!(
            projection_status("venue".into(), Some(report), Some(89))
                .lag
                .is_none()
        );
    }

    #[test]
    fn counters_preserve_full_wal_index_precision_in_json() {
        assert_eq!(
            serde_json::to_value(Counter(u64::MAX)).unwrap(),
            "18446744073709551615"
        );
    }
}
