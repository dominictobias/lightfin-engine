use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::{Parser, Subcommand};
use engine::{Engine, EngineConfig, VenueConfig};
use serde::{Deserialize, Serialize};

const ARCHIVE_WAL: &str = "wal";
const ARCHIVE_MANIFEST: &str = "manifest.json";

#[derive(Deserialize, Serialize)]
struct ArchiveManifest {
    checkpoint_index: String,
    recovery_index: String,
    release_id: String,
}

#[derive(Parser)]
#[command(about = "Archive and reconcile a committed Lightfin Raft checkpoint offline")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Save an archive or seed one fresh voter from a retained archive.
    Copy {
        /// Stopped voter, stable storage image, or retained archive directory.
        #[arg(long)]
        source: PathBuf,
        /// New directory on off-cluster storage or an isolated voter.
        #[arg(long)]
        output: PathBuf,
    },
    /// Publish a committed WAL archive and its restore inputs on a retention vault.
    Retain {
        /// Stopped voter or immutable point-in-time image of its WAL directory.
        #[arg(long)]
        source: PathBuf,
        /// Existing off-cluster directory on durable storage.
        #[arg(long)]
        vault: PathBuf,
        /// The matching venue and market configuration.
        #[arg(long)]
        config: PathBuf,
        /// Deployment record of the voter IDs and any replacement in progress.
        #[arg(long)]
        topology: PathBuf,
        /// Immutable release identifier for the retained engine and recovery binaries.
        #[arg(long, value_parser = clap::builder::NonEmptyStringValueParser::new())]
        release_id: String,
    },
    /// Replay a committed copy and print its reconciliation rows as TSV.
    Report {
        /// Stopped voter, stable storage image, or retained archive directory.
        #[arg(long)]
        source: PathBuf,
        /// The matching venue and market configuration.
        #[arg(long)]
        config: PathBuf,
    },
}

fn main() -> anyhow::Result<()> {
    match Args::parse().command {
        Command::Copy { source, output } => {
            let source = source_wal(source)?;
            let (checkpoint, commit) = wal::copy_committed_checkpoint(&source, &output)
                .context("copying committed WAL")?;
            println!("checkpoint {checkpoint}, committed through {commit}");
        }
        Command::Retain {
            source,
            vault,
            config,
            topology,
            release_id,
        } => {
            let archive = retain(&source, &vault, &config, &topology, &release_id)
                .context("retaining committed WAL archive")?;
            println!("{}", archive.display());
        }
        Command::Report { source, config } => {
            let source = source_wal(source)?;
            let venue = VenueConfig::load(&config).context("loading venue configuration")?;
            let work = tempfile::tempdir().context("creating replay workspace")?;
            let seed = work.path().join("seed");
            let (_, commit) =
                wal::copy_committed_checkpoint(&source, &seed).context("copying WAL for replay")?;
            // This copy contains exactly the committed prefix, so the normal
            // standalone replay can apply it without starting a Raft member.
            let engine = Engine::open(EngineConfig::new(seed, venue)).context("replaying WAL")?;
            let report = engine.reconciliation()?;
            anyhow::ensure!(
                report.wal_sequence == commit,
                "replay stopped at {}, expected {commit}",
                report.wal_sequence
            );
            let mut out = BufWriter::new(io::stdout().lock());
            writeln!(out, "wal_sequence\t{}", report.wal_sequence)?;
            for order in report.open_orders {
                let side = match order.side {
                    engine::Side::Buy => "buy",
                    engine::Side::Sell => "sell",
                };
                writeln!(
                    out,
                    "order\t{}\t{}\t{}\t{side}\t{}\t{}\t{}",
                    order.order_id,
                    order.account,
                    order.market_id,
                    order.price,
                    order.quantity,
                    order.priority_sequence
                )?;
            }
            for (venue, sequence) in report.gateway_high_watermarks {
                writeln!(out, "gateway\t{venue}\t{sequence}")?;
            }
            out.flush()?;
        }
    }
    Ok(())
}

fn source_wal(source: PathBuf) -> anyhow::Result<PathBuf> {
    let manifest_path = source.join(ARCHIVE_MANIFEST);
    let bytes = match fs::read(&manifest_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(source),
        Err(error) => {
            return Err(error).with_context(|| format!("reading {}", manifest_path.display()));
        }
    };
    let manifest: ArchiveManifest = serde_json::from_slice(&bytes)
        .with_context(|| format!("parsing {}", manifest_path.display()))?;
    let checkpoint = manifest
        .checkpoint_index
        .parse::<u64>()
        .context("invalid archive checkpoint index")?;
    let recovery = manifest
        .recovery_index
        .parse::<u64>()
        .context("invalid archive recovery index")?;
    anyhow::ensure!(
        checkpoint > 0 && recovery >= checkpoint,
        "invalid archive index range {checkpoint}..={recovery}"
    );
    anyhow::ensure!(
        !manifest.release_id.is_empty(),
        "archive release ID is empty"
    );

    let wal_dir = source.join(ARCHIVE_WAL);
    let actual_checkpoint =
        wal::latest_snapshot_seq(&wal_dir).context("reading archive checkpoint index")?;
    let actual_recovery = wal::read_hard_state(&wal_dir)
        .context("reading archive hard state")?
        .commit;
    anyhow::ensure!(
        actual_checkpoint == Some(checkpoint) && actual_recovery == recovery,
        "archive manifest does not match WAL: expected checkpoint {checkpoint} and recovery index {recovery}, found checkpoint {actual_checkpoint:?} and recovery index {actual_recovery}",
    );
    Ok(wal_dir)
}

fn retain(
    source: &Path,
    vault: &Path,
    config: &Path,
    topology: &Path,
    release_id: &str,
) -> anyhow::Result<PathBuf> {
    let started_at_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let stage = tempfile::Builder::new()
        .prefix(&format!(".archive-{started_at_ms}-"))
        .tempdir_in(vault)
        .with_context(|| format!("creating staging directory in {}", vault.display()))?;
    let venue_path = stage.path().join("venue.toml");
    let topology_path = stage.path().join("voters.txt");
    fs::copy(config, &venue_path).context("copying venue configuration")?;
    VenueConfig::load(&venue_path).context("loading copied venue configuration")?;
    anyhow::ensure!(
        fs::copy(topology, &topology_path).context("copying voter topology")? > 0,
        "voter topology is empty"
    );

    let (checkpoint, commit) =
        wal::copy_committed_checkpoint(source, &stage.path().join(ARCHIVE_WAL))
            .context("copying committed WAL")?;
    let mut manifest = File::create(stage.path().join(ARCHIVE_MANIFEST))?;
    serde_json::to_writer_pretty(
        &mut manifest,
        &ArchiveManifest {
            checkpoint_index: checkpoint.to_string(),
            recovery_index: commit.to_string(),
            release_id: release_id.to_owned(),
        },
    )?;
    writeln!(manifest)?;
    manifest.sync_all()?;
    File::open(venue_path)?.sync_all()?;
    File::open(topology_path)?.sync_all()?;
    File::open(stage.path())?.sync_all()?;

    // The completed archive has a nonempty directory, which cannot be replaced
    // by another capture. Readers can ignore staging directories beginning with '.'.
    let archive_name = stage
        .path()
        .file_name()
        .and_then(|name| name.to_str()?.strip_prefix('.'))
        .context("invalid retention staging directory name")?;
    let output = vault.join(archive_name);
    fs::rename(stage.path(), &output)
        .with_context(|| format!("publishing {}", output.display()))?;
    File::open(vault)?.sync_all()?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retain_publishes_only_a_complete_archive() {
        let source = tempfile::tempdir().unwrap();
        let vault = tempfile::tempdir().unwrap();
        let inputs = tempfile::tempdir().unwrap();
        let config = inputs.path().join("venue.toml");
        let topology = inputs.path().join("voters.txt");
        let config_bytes = include_bytes!("../../../../config/venue.example.toml");
        fs::write(&config, config_bytes).unwrap();
        fs::write(&topology, "1 2 3\n").unwrap();
        wal::write_consensus_snapshot(source.path(), 41, 7, b"voters", b"checkpoint").unwrap();

        let mut hard_state = wal::HardState {
            term: 7,
            vote: 2,
            commit: 42,
        };
        wal::write_hard_state(source.path(), hard_state).unwrap();
        assert!(retain(source.path(), vault.path(), &config, &topology, "r1").is_err());
        assert!(fs::read_dir(vault.path()).unwrap().next().is_none());

        hard_state.commit = 41;
        wal::write_hard_state(source.path(), hard_state).unwrap();
        let archive = retain(source.path(), vault.path(), &config, &topology, "r1").unwrap();
        assert_eq!(fs::read_dir(vault.path()).unwrap().count(), 1);
        assert_eq!(fs::read(archive.join("venue.toml")).unwrap(), config_bytes);
        assert_eq!(
            fs::read_to_string(archive.join("voters.txt")).unwrap(),
            "1 2 3\n"
        );
        let manifest: serde_json::Value =
            serde_json::from_reader(File::open(archive.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(
            manifest,
            serde_json::json!({"checkpoint_index": "41", "recovery_index": "41", "release_id": "r1"})
        );
        assert_eq!(
            wal::load_latest_snapshot(&archive.join("wal")).unwrap(),
            wal::load_latest_snapshot(source.path()).unwrap()
        );
    }
}
