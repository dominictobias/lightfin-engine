//! Shared fixtures for the engine's integration tests.
//!
//! Each test binary uses a different subset, so unused helpers are expected.
#![allow(dead_code)]

use std::path::Path;
use std::time::Duration;

use engine::{
    AccountId, Command, CommandId, Engine, EngineConfig, MarketId, OrderId, OrderType, PlaceOrder,
    SCALE, Side, TimeInForce, VenueConfig, VenueId, WalTuning,
};

pub const MARKET: MarketId = MarketId(1);
pub const SELLER: AccountId = AccountId(10);
pub const BUYER: AccountId = AccountId(20);

pub const VENUE_TOML: &str = r#"
venue_id = "test-venue"

[[market]]
id = 1
symbol = "BTC-USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 64
max_price_levels = 16
"#;

pub fn venue() -> VenueConfig {
    VenueConfig::parse(VENUE_TOML).unwrap()
}

/// A tuning that fsyncs promptly so tests do not wait on a flush timer.
pub fn config(dir: &Path) -> EngineConfig {
    let mut config = EngineConfig::new(dir, venue());
    config.wal = WalTuning {
        segment_max_bytes: 4096,
        flush_interval: Duration::from_millis(1),
        max_batch: 64,
        queue_capacity: wal::DEFAULT_QUEUE_CAPACITY,
        sync: wal::SyncLevel::Data,
    };
    config
}

pub fn open(dir: &Path) -> Engine {
    Engine::open(config(dir)).expect("engine opens")
}

/// Scaled price: `whole.fraction` in the venue's 1e8 fixed point.
pub fn price(units: u64) -> u64 {
    units * SCALE
}

pub fn qty(units: u64) -> u64 {
    units * SCALE
}

pub fn cmd(venue: u32, sequence: u64) -> CommandId {
    CommandId::new(VenueId(venue), sequence)
}

pub fn order(venue: u32, sequence: u64) -> OrderId {
    OrderId::new(VenueId(venue), sequence)
}

/// A GTC limit order.
pub fn limit(
    cmd_id: CommandId,
    order_id: OrderId,
    account: AccountId,
    side: Side,
    price: u64,
    quantity: u64,
) -> Command {
    Command::Place(PlaceOrder {
        cmd_id,
        order_id,
        account,
        market_id: MARKET,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price,
        quantity,
        post_only: false,
        self_trade_prevention: false,
    })
}

pub fn with_tif(command: Command, time_in_force: TimeInForce) -> Command {
    match command {
        Command::Place(place) => Command::Place(PlaceOrder {
            time_in_force,
            ..place
        }),
        other => other,
    }
}
