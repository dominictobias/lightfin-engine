//! Shared two-order scenario for the venue examples.

use std::{net::SocketAddr, time::Duration};

use anyhow::{Result, ensure};
use lightfin_venue_sdk::{
    Client, Reply,
    wire::{OrderType, Outcome, PlaceOrder, Response, Side, TimeInForce},
};

pub const TIMEOUT: Duration = Duration::from_secs(3);
pub const SCALE: u64 = 100_000_000;
pub const SELL: PlaceOrder = PlaceOrder {
    order_sequence: 10,
    account_id: 44,
    market_id: 1,
    side: Side::Sell,
    order_type: OrderType::Limit,
    time_in_force: TimeInForce::GoodTilCancelled,
    post_only: false,
    self_trade_prevention: true,
    price: 30_000 * SCALE,
    quantity: SCALE / 1_000,
};
pub const BUY: PlaceOrder = PlaceOrder {
    order_sequence: 20,
    account_id: 55,
    side: Side::Buy,
    time_in_force: TimeInForce::ImmediateOrCancel,
    ..SELL
};
pub const ORDERS: [(u32, PlaceOrder); 2] = [(7, SELL), (8, BUY)];

pub fn connect(nodes: &[SocketAddr]) -> Result<Client> {
    let mut client = Client::connect(nodes)?;
    let health = client.health(TIMEOUT)?;
    ensure!(health.ready && !health.poisoned, "engine is unavailable");
    Ok(client)
}

pub fn print_placement(reply: Reply, order: PlaceOrder) -> Result<u64> {
    println!(
        "Venue {} command {} {:?}",
        reply.venue_id, reply.sequence, reply.message
    );
    let Response::Committed {
        wal_sequence,
        outcome: Outcome::Placed {
            filled_quantity, ..
        },
    } = reply.message
    else {
        anyhow::bail!(
            "expected a committed placement for order {}",
            order.order_sequence
        );
    };
    if order.side == Side::Buy {
        ensure!(
            filled_quantity == order.quantity,
            "expected the example buy to fill"
        );
    }
    Ok(wal_sequence)
}
