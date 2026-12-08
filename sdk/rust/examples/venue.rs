use std::error::Error;
use std::time::Duration;

use lightfin_venue_sdk::outbox::Outbox;
use lightfin_venue_sdk::wire::{
    MarketEvent, OrderType, Outcome, PlaceOrder, Request, Response, Side, TimeInForce,
};
use lightfin_venue_sdk::{Client, MarketFeed, PrivateFeed};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [engine, database, market_feed, private_feed] = args.as_slice() else {
        return Err(
            "usage: venue <engine-addr> <command-log-path> <market-addr> <private-addr>".into(),
        );
    };
    let timeout = Duration::from_secs(3);
    let mut market = MarketFeed::bind(market_feed.parse()?)?;
    let mut private = PrivateFeed::bind(private_feed.parse()?)?;
    market.set_read_timeout(Some(timeout))?;
    private.set_read_timeout(Some(timeout))?;
    let mut client = Client::connect(&[engine.parse()?])?;
    let mut command_log = Outbox::open(database)?;

    let sell = PlaceOrder {
        order_sequence: 1,
        account_id: 101,
        market_id: 1,
        side: Side::Sell,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        post_only: false,
        self_trade_prevention: true,
        price: 30_000 * 100_000_000,
        quantity: 100_000,
    };
    let buy = PlaceOrder {
        order_sequence: 2,
        account_id: 102,
        side: Side::Buy,
        time_in_force: TimeInForce::ImmediateOrCancel,
        ..sell
    };
    let healthy = client.health(timeout)?;
    if !healthy.ready || healthy.poisoned {
        return Err("engine is unavailable".into());
    }
    let replies = command_log.submit(
        &mut client,
        7,
        "example-cross",
        &[Request::Place(sell), Request::Place(buy)],
        timeout,
    )?;
    for reply in &replies {
        println!("Command {} {:?}", reply.sequence, reply.message);
    }
    let Response::Committed {
        wal_sequence,
        outcome: Outcome::Placed {
            filled_quantity, ..
        },
    } = replies[1].message
    else {
        return Err("expected a committed buy order".into());
    };
    if filled_quantity != buy.quantity {
        return Err("expected the buy order to fill".into());
    }

    loop {
        let (event, discontinuity) = market.read()?;
        if let Some(discontinuity) = discontinuity {
            return Err(format!("public feed discontinuity {discontinuity:?}").into());
        }
        if event.wal_sequence == wal_sequence && matches!(event.event, MarketEvent::Trade { .. }) {
            println!("Public  {:?}", event.event);
            break;
        }
    }
    loop {
        let (event, discontinuity) = private.read()?;
        if let Some(discontinuity) = discontinuity {
            return Err(format!("private feed discontinuity {discontinuity:?}").into());
        }
        if event.wal_sequence == wal_sequence {
            println!("Private {:?}", event.event);
            if event.event_index + 1 == event.event_count {
                break;
            }
        }
    }
    Ok(())
}
