//! Pure matching cost, with no WAL, no ledger, and no I/O.
//!
//! This isolates the CPU term in the engine's throughput budget: whatever
//! this costs is the floor a single-writer design can ever reach, because
//! determinism means exactly one thread does it.

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use engine::matching::{
    Fill, IncomingOrder, MatchingConfig, OrderBook, OrderKind, OrderSide, TimeInForce,
};
use engine::{AccountId, OrderId, SCALE};

fn book() -> OrderBook {
    OrderBook::new(MatchingConfig {
        max_orders: 200_000,
        max_price_levels: 4_096,
    })
    .unwrap()
}

fn order(sequence: u64, side: OrderSide, price: u64) -> IncomingOrder {
    IncomingOrder {
        order_id: OrderId::from_u64(sequence),
        account: AccountId(sequence % 64),
        side,
        quantity: SCALE / 100,
        kind: OrderKind::Limit { price },
        time_in_force: TimeInForce::GoodTilCancelled,
        post_only: false,
        self_trade_prevention: false,
    }
}

fn empty_fills() -> Vec<Fill> {
    vec![
        Fill {
            maker_order_id: OrderId::from_u64(0),
            taker_order_id: OrderId::from_u64(0),
            price: 0,
            quantity: 0,
        };
        64
    ]
}

fn add(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("book");
    group.throughput(Throughput::Elements(1));
    group.bench_function("add_resting", |bencher| {
        let mut book = book();
        let mut fills = empty_fills();
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 1;
            if sequence.is_multiple_of(150_000) {
                book = self::book();
            }
            let price = (100 + sequence % 1_000) * SCALE;
            book.execute(order(sequence, OrderSide::Sell, price), &mut fills)
                .unwrap();
        });
    });
    group.finish();
}

fn cross(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("book");
    group.throughput(Throughput::Elements(2));
    group.bench_function("add_then_take", |bencher| {
        let mut book = book();
        let mut fills = empty_fills();
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 2;
            let price = 100 * SCALE;
            book.execute(order(sequence, OrderSide::Sell, price), &mut fills)
                .unwrap();
            book.execute(order(sequence + 1, OrderSide::Buy, price), &mut fills)
                .unwrap();
        });
    });
    group.finish();
}

fn cancel(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("book");
    group.throughput(Throughput::Elements(2));
    group.bench_function("add_then_cancel", |bencher| {
        let mut book = book();
        let mut fills = empty_fills();
        let mut sequence = 0_u64;
        bencher.iter(|| {
            sequence += 1;
            let price = (100 + sequence % 1_000) * SCALE;
            book.execute(order(sequence, OrderSide::Sell, price), &mut fills)
                .unwrap();
            book.cancel(OrderId::from_u64(sequence)).unwrap();
        });
    });
    group.finish();
}

criterion_group!(benches, add, cross, cancel);
criterion_main!(benches);
