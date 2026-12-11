use std::{io::ErrorKind, net::SocketAddr, path::PathBuf};

use anyhow::{Result, ensure};
use clap::Parser;
use lightfin_venue_sdk::{
    Error, MarketFeed, PrivateFeed,
    outbox::Outbox,
    wire::{MarketEvent, Request},
};
use venue_rust_example::{ORDERS, TIMEOUT, connect, print_placement};

#[derive(Parser)]
struct Args {
    #[arg(long, value_delimiter = ',', default_value = "127.0.0.1:9000")]
    engine: Vec<SocketAddr>,
    #[arg(long, default_value = "127.0.0.1:9101")]
    market_data_listen: SocketAddr,
    #[arg(long, default_value = "127.0.0.1:9102")]
    private_data_listen: SocketAddr,
    #[arg(long, default_value = "venue.wal")]
    command_log: PathBuf,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let mut market = MarketFeed::bind(args.market_data_listen)?;
    let mut private = PrivateFeed::bind(args.private_data_listen)?;
    market.set_read_timeout(Some(TIMEOUT))?;
    private.set_read_timeout(Some(TIMEOUT))?;
    let mut client = connect(&args.engine)?;
    let log = Outbox::open(args.command_log)?;

    let mut trade_record = 0;
    for (venue, order) in ORDERS {
        let replies = log.submit(
            &mut client,
            venue,
            "example-place",
            &[Request::Place(order)],
            TIMEOUT,
        )?;
        trade_record = print_placement(replies[0], order)?;
    }

    // A rerun can return durable receipts for a trade whose live UDP packets
    // have already gone by. The ledger example shows how to replay that trade.
    loop {
        match market.read() {
            Ok((event, gap)) => {
                ensure!(gap.is_none(), "public feed discontinuity: {gap:?}");
                if event.wal_sequence == trade_record
                    && matches!(event.event, MarketEvent::Trade { .. })
                {
                    println!("Public  {:?}", event.event);
                    break;
                }
            }
            Err(error) if timed_out(&error) => {
                println!(
                    "Live trade packet timed out. Use the ledger example to replay committed events."
                );
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
    }
    loop {
        let (event, gap) = private.read()?;
        ensure!(gap.is_none(), "private feed discontinuity: {gap:?}");
        if event.wal_sequence == trade_record {
            println!("Private {:?}", event.event);
            if event.event_index + 1 == event.event_count {
                break;
            }
        }
    }
    Ok(())
}

fn timed_out(error: &Error) -> bool {
    matches!(error, Error::Io(error) if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock))
}
