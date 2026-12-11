#[cfg(unix)]
mod projection;
#[cfg(unix)]
mod recovery;

#[cfg(unix)]
fn main() -> anyhow::Result<()> {
    use std::{net::SocketAddr, path::PathBuf, time::Duration};

    use clap::Parser;
    use lightfin_venue_sdk::{PrivateFeed, outbox::Outbox, wire::Request};
    use venue_rust_example::{ORDERS, SCALE, TIMEOUT, connect, print_placement};

    #[derive(Parser)]
    struct Args {
        #[arg(long, value_delimiter = ',', default_value = "127.0.0.1:9000")]
        engine: Vec<SocketAddr>,
        #[arg(long, default_value = "127.0.0.1:9102")]
        private_data_listen: SocketAddr,
        #[arg(long)]
        recovery_socket: PathBuf,
        #[arg(long, default_value = "ledger.redb")]
        projection: PathBuf,
        #[arg(long, default_value = "venue.wal")]
        command_log: PathBuf,
    }

    let args = Args::parse();
    let mut feed = PrivateFeed::bind(args.private_data_listen)?;
    feed.set_read_timeout(Some(Duration::from_millis(250)))?;
    let ledger = projection::Ledger::open(&args.projection)?;
    let mut recovery = recovery::Recovery::new(&ledger, &args.recovery_socket)?;
    recovery.catch_up(0)?;

    let mut client = connect(&args.engine)?;
    let log = Outbox::open(args.command_log)?;
    let mut target = 0;
    for (venue, order) in ORDERS {
        let replies = log.submit(
            &mut client,
            venue,
            "example-place",
            &[Request::Place(order)],
            TIMEOUT,
        )?;
        target = target.max(print_placement(replies[0], order)?);
    }
    recovery.follow_until(&mut feed, target)?;

    fn decimal(value: u128) -> String {
        let scale = u128::from(SCALE);
        format!("{}.{:08}", value / scale, value % scale)
    }
    for (_, order) in ORDERS {
        for (asset, symbol) in [(projection::BASE, "BTC"), (projection::QUOTE, "USD")] {
            let (available, reserved) = ledger.balance(order.account_id, asset)?;
            println!(
                "Account {} {symbol} available {} reserved {}",
                order.account_id,
                decimal(available),
                decimal(reserved)
            );
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("this ledger example uses a Unix recovery socket");
}
