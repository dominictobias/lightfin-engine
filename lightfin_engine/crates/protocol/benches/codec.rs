use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use lightfin_protocol::{
    Frame, MAX_DATAGRAM_LEN, OrderType, PlaceOrder, Request, Side, TimeInForce, decode_request,
    encode_request,
};

// Benchmarks Lightfin's fixed binary codec. Its layout follows the same
// low-latency principles as FIX SBE:
// https://fixprotocol.io/fix-simple-binary-encoding/

fn place() -> Frame<Request> {
    Frame {
        client_id: 7,
        sequence: 42,
        message: Request::Place(PlaceOrder {
            order_sequence: 99,
            account_id: 123,
            market_id: 1,
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            post_only: false,
            self_trade_prevention: true,
            price: 10_000_000_000,
            quantity: 100_000_000,
        }),
    }
}

fn codec(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("protocol");
    group.throughput(Throughput::Elements(1));
    group.bench_function("encode_place", |bencher| {
        let frame = place();
        let mut output = [0; MAX_DATAGRAM_LEN];
        bencher.iter(|| encode_request(std::hint::black_box(&frame), &mut output).unwrap());
    });

    let mut input = [0; MAX_DATAGRAM_LEN];
    let len = encode_request(&place(), &mut input).unwrap();
    group.bench_function("decode_place", |bencher| {
        bencher.iter(|| decode_request(std::hint::black_box(&input[..len])).unwrap());
    });
    group.finish();
}

criterion_group!(benches, codec);
criterion_main!(benches);
