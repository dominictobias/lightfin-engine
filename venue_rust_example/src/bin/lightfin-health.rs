use std::{net::SocketAddr, time::Duration};

use clap::Parser;
use lightfin_venue_sdk::Client;

#[derive(Parser)]
struct Args {
    endpoint: SocketAddr,
}

fn main() -> anyhow::Result<()> {
    let Args { endpoint } = Args::parse();
    let health = Client::connect(&[endpoint])?.health(Duration::from_secs(2))?;
    println!(
        "{endpoint} ready={} poisoned={} is_leader={} term={} leader_id={} applied_through={} committed_through={}",
        health.ready,
        health.poisoned,
        health.is_leader,
        health.term,
        health.leader_id,
        health.applied_through,
        health.committed_through,
    );
    Ok(())
}
