use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand};
use engine::{Engine, EngineConfig, VenueConfig};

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
            let (checkpoint, commit) = wal::copy_committed_checkpoint(&source, &output)
                .context("copying committed WAL")?;
            println!("checkpoint {checkpoint}, committed through {commit}");
        }
        Command::Report { source, config } => {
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
