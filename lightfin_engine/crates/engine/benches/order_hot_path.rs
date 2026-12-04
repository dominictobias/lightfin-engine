//! Serial cost of the single-writer command path.
//!
//! This is the number that decides the engine's throughput ceiling.
//! Determinism requires one writer, and group commit already keeps `fsync`
//! off the critical path, so sustainable TPS is bounded by how long one
//! command occupies this thread: validate, plan against the book, encode a
//! record, enqueue it, and apply the transition to books and balances.
//!
//! `submit` deliberately does not await durability here - that is the
//! caller's job before acking a venue, and it happens off this thread. What
//! this measures is therefore sustained ingest: the writer thread's own work
//! plus whatever backpressure the group-commit flusher applies when the disk
//! cannot drain as fast as the engine can plan. On a machine whose `fsync` is
//! slow, the second term dominates and this becomes a disk benchmark - which
//! is itself the useful signal.

use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use engine::{
    AccountId, AssetId, Command, CommandId, Engine, EngineConfig, Funding, MarketId, OrderId,
    OrderType, PlaceOrder, SCALE, Side, TimeInForce, VenueConfig, VenueId, WalTuning,
};

const BTC: AssetId = AssetId(1);
const USD: AssetId = AssetId(2);
const MARKET: MarketId = MarketId(1);
const PROBE_MARKET: MarketId = MarketId(2);
const MAKER: AccountId = AccountId(1);
const TAKER: AccountId = AccountId(2);
const ORDER_QUANTITY: u64 = SCALE / 100;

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

const EXTRA_MARKET: &str = r#"
[[market]]
id = 2
symbol = "ETH-USD"
base_asset_id = 3
base_asset = "ETH"
quote_asset_id = 2
quote_asset = "USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 64
max_price_levels = 16
"#;

fn engine(dir: &std::path::Path, venue: &str) -> Engine {
    let mut config = EngineConfig::new(dir, VenueConfig::parse(venue).unwrap());
    config.command_window = 1 << 20;
    config.wal = WalTuning {
        segment_max_bytes: 256 * 1024 * 1024,
        flush_interval: Duration::from_micros(200),
        max_batch: 4096,
        queue_capacity: 1 << 16,
        sync: wal::SyncLevel::Data,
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
                    cmd_id: CommandId::new(VenueId(0), sequence as u64 + 1),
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
        match engine.submit(command.clone(), 0) {
            Ok(_) => return,
            Err(engine::EngineError::Wal(wal::WalError::QueueFull { .. })) => {
                std::thread::yield_now()
            }
            Err(error) => panic!("submit failed: {error}"),
        }
    }
}

fn place(venue: u32, sequence: u64, account: AccountId, side: Side, price: u64) -> PlaceOrder {
    PlaceOrder {
        cmd_id: CommandId::new(VenueId(venue), sequence),
        order_id: OrderId::new(VenueId(venue), sequence),
        account,
        market_id: MARKET,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price,
        quantity: ORDER_QUANTITY,
        post_only: false,
        self_trade_prevention: false,
    }
}

/// Resting a non-crossing limit: the add-to-book path.
fn rest(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("ingest");
    group.throughput(Throughput::Elements(1));
    group.bench_function("place_resting_limit", |bencher| {
        let dir = tempfile::tempdir().unwrap();
        let mut engine = engine(dir.path(), VENUE);
        fund(&mut engine);
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 1;
            // Spread across price levels so the level index is exercised.
            let price = (100 + sequence % 1000) * SCALE;
            submit(
                &mut engine,
                Command::Place(place(1, sequence, MAKER, Side::Sell, price)),
            );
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
        let mut engine = engine(dir.path(), VENUE);
        fund(&mut engine);
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 1;
            let price = 100 * SCALE;
            submit(
                &mut engine,
                Command::Place(place(1, sequence, MAKER, Side::Sell, price)),
            );
            submit(
                &mut engine,
                Command::Place(place(2, sequence, TAKER, Side::Buy, price)),
            );
        });
    });
    group.finish();
}

/// Wait imposed on a second market's IOC when a sweep is immediately ahead
/// of it on the shared writer. Refill the successful sweep outside the timer.
fn sweep_then_probe(criterion: &mut Criterion) {
    const DEPTH: u64 = 4096;
    const PRICE: u64 = 100 * SCALE;

    let mut group = criterion.benchmark_group("intermarket");
    for (name, sweep_quantity, refill) in [
        ("probe_only", 0, 0),
        ("after_256_maker_fill", 256, 256),
        ("after_oversized_fok", DEPTH + 1, 0),
    ] {
        group.bench_function(name, |bencher| {
            let dir = tempfile::tempdir().unwrap();
            let mut engine = engine(dir.path(), &format!("{VENUE}{EXTRA_MARKET}"));
            fund(&mut engine);
            for sequence in 1..=DEPTH {
                submit(
                    &mut engine,
                    Command::Place(place(1, sequence, MAKER, Side::Sell, PRICE)),
                );
            }

            let mut maker_sequence = DEPTH;
            let mut taker_sequence = 0;
            bencher.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    taker_sequence += 1;
                    let sweep = Command::Place(PlaceOrder {
                        time_in_force: TimeInForce::FillOrKill,
                        quantity: sweep_quantity * ORDER_QUANTITY,
                        ..place(2, taker_sequence, TAKER, Side::Buy, PRICE)
                    });
                    let probe = Command::Place(PlaceOrder {
                        market_id: PROBE_MARKET,
                        time_in_force: TimeInForce::ImmediateOrCancel,
                        ..place(3, taker_sequence, TAKER, Side::Buy, PRICE)
                    });
                    let start = Instant::now();
                    if sweep_quantity != 0 {
                        submit(&mut engine, sweep);
                    }
                    submit(&mut engine, probe);
                    elapsed += start.elapsed();

                    for _ in 0..refill {
                        maker_sequence += 1;
                        submit(
                            &mut engine,
                            Command::Place(place(1, maker_sequence, MAKER, Side::Sell, PRICE)),
                        );
                    }
                }
                elapsed
            });
        });
    }
    group.finish();
}

criterion_group!(benches, rest, trade, sweep_then_probe);
criterion_main!(benches);
