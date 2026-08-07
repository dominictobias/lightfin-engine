//! Serial cost of the single-writer command path.
//!
//! This is the number that decides the engine's throughput ceiling.
//! Determinism requires one writer, and group commit already keeps `fsync`
//! off the critical path, so sustainable TPS is bounded by how long one
//! command occupies this thread: validate, plan against the book, encode a
//! record, enqueue it, and apply the transition to books and balances.
//!
//! `submit` deliberately does not await durability here - that is the
//! caller's job before acking a client, and it happens off this thread. What
//! this measures is therefore sustained ingest: the writer thread's own work
//! plus whatever backpressure the group-commit flusher applies when the disk
//! cannot drain as fast as the engine can plan. On a machine whose `fsync` is
//! slow, the second term dominates and this becomes a disk benchmark - which
//! is itself the useful signal.

use std::time::Duration;

use accounting_core::{AccountId, AssetId, ClientId, CommandId, MarketId, OrderId, SCALE};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use engine::{
    Command, Engine, EngineConfig, Funding, OrderType, PlaceOrder, Side, TimeInForce, WalTuning,
};
use venue_config::VenueConfig;

const BTC: AssetId = AssetId(1);
const USD: AssetId = AssetId(2);
const MARKET: MarketId = MarketId(1);
const MAKER: AccountId = AccountId(1);
const TAKER: AccountId = AccountId(2);

const VENUE: &str = r#"
venue_id = "bench"

[[market]]
id = 1
symbol = "BTC-USD"
base_asset_id = 1
base_asset = "BTC"
quote_asset_id = 2
quote_asset = "USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 200000
max_price_levels = 4096
"#;

fn engine(dir: &std::path::Path) -> Engine {
    let mut config = EngineConfig::new(dir, VenueConfig::parse(VENUE).unwrap());
    config.command_window = 1 << 20;
    config.wal = WalTuning {
        segment_max_bytes: 256 * 1024 * 1024,
        flush_interval: Duration::from_micros(200),
        max_batch: 4096,
        queue_capacity: 1 << 16,
    };
    Engine::open(config).unwrap()
}

fn fund(engine: &mut Engine) {
    for (sequence, (account, asset, amount)) in [
        (MAKER, BTC, 1_000_000 * SCALE),
        (TAKER, USD, 1_000_000_000 * SCALE),
    ]
    .into_iter()
    .enumerate()
    {
        engine
            .submit(
                Command::Deposit(Funding {
                    cmd_id: CommandId::new(ClientId(0), sequence as u64 + 1),
                    account,
                    asset,
                    amount: amount.into(),
                }),
                0,
            )
            .unwrap();
    }
}

/// Submits, treating a full WAL queue as backpressure rather than an error.
///
/// A rejected append leaves engine state untouched, so retrying the identical
/// command is safe - this is exactly what a server would do when the disk
/// falls behind.
fn submit(engine: &mut Engine, command: Command) {
    loop {
        match engine.submit(command, 0) {
            Ok(_) => return,
            Err(engine::EngineError::Wal(wal::WalError::QueueFull { .. })) => {
                std::thread::yield_now()
            }
            Err(error) => panic!("submit failed: {error}"),
        }
    }
}

fn place(client: u32, sequence: u64, account: AccountId, side: Side, price: u64) -> Command {
    Command::Place(PlaceOrder {
        cmd_id: CommandId::new(ClientId(client), sequence),
        order_id: OrderId::new(ClientId(client), sequence),
        account,
        market_id: MARKET,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price,
        quantity: SCALE / 100,
        post_only: false,
        self_trade_prevention: false,
    })
}

/// Resting a non-crossing limit: the add-to-book path.
fn rest(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("ingest");
    group.throughput(Throughput::Elements(1));
    group.bench_function("place_resting_limit", |bencher| {
        let dir = tempfile::tempdir().unwrap();
        let mut engine = engine(dir.path());
        fund(&mut engine);
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 1;
            // Spread across price levels so the level index is exercised.
            let price = (100 + sequence % 1000) * SCALE;
            submit(&mut engine, place(1, sequence, MAKER, Side::Sell, price));
        });
    });
    group.finish();
}

/// A taker that fully consumes one resting maker: plan, settle both sides,
/// and unlink the maker - the complete trade path.
fn trade(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("ingest");
    // One iteration is two commands: the maker that rests and the taker that
    // consumes it.
    group.throughput(Throughput::Elements(2));
    group.bench_function("rest_then_fully_fill", |bencher| {
        let dir = tempfile::tempdir().unwrap();
        let mut engine = engine(dir.path());
        fund(&mut engine);
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 1;
            let price = 100 * SCALE;
            submit(&mut engine, place(1, sequence, MAKER, Side::Sell, price));
            submit(&mut engine, place(2, sequence, TAKER, Side::Buy, price));
        });
    });
    group.finish();
}

criterion_group!(benches, rest, trade);
criterion_main!(benches);
