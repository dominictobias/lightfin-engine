use std::collections::BTreeMap;
use std::net::UdpSocket;
use std::num::NonZeroU64;
use std::time::Duration;

use engine::{
    AccountId, CommittedLog, Engine, EngineConfig, MarketId, OrderId, VenueConfig, VenueId,
};
use lightfin_protocol::{
    AccountEvent, CancelOrder, Disposition, MarketDefinition, MarketStatus, OrderType, Outcome,
    PlaceOrder, RejectionCode, Request, Response, Side, TimeInForce, decode_private_event, frames,
};
use lightfin_transport::{
    PrivateDataPublisher, PrivateRecoveryEvent, RecoveryCursor, ReplayError, UdpServer,
    UdpServerConfig, replay_private_batch,
};
use lightfin_venue_sdk::{Batch, Client, Discontinuity, PrivateFeed};

const LOOPBACK: &str = "127.0.0.1:0";
const TIMEOUT: Duration = Duration::from_secs(3);
const ADMIN: u32 = 9;
const MAKER: u32 = 7;
const TAKER: u32 = 8;
const MAKER_ACCOUNT: u64 = 44;
const TAKER_ACCOUNT: u64 = 55;
const UNIT: u64 = 100_000_000;
const PAGE_RECORDS: NonZeroU64 = NonZeroU64::new(1).unwrap();

#[derive(Clone, Copy)]
struct Instrument {
    id: u16,
    symbol: &'static str,
    tick: u64,
    lot: u64,
    price: u64,
    close_side: Option<Side>,
}

const FUTURE: Instrument = Instrument {
    id: 70,
    symbol: "COM-2027-03",
    tick: UNIT / 20,
    lot: UNIT,
    price: 85 * UNIT,
    close_side: None,
};
const OPTION: Instrument = Instrument {
    id: 71,
    symbol: "IDX-2027-03-C4000",
    tick: UNIT / 4,
    lot: UNIT,
    price: 15 * UNIT,
    close_side: None,
};
const LINEAR: Instrument = Instrument {
    id: 72,
    symbol: "BTC-USD-LINEAR",
    tick: UNIT / 20,
    lot: UNIT,
    price: 24_950 * UNIT,
    close_side: Some(Side::Sell),
};
const INVERSE: Instrument = Instrument {
    id: 73,
    symbol: "BTC-USD-INVERSE",
    tick: UNIT / 2,
    lot: 2 * UNIT,
    price: 25_000 * UNIT,
    close_side: Some(Side::Buy),
};

impl Instrument {
    fn listing(self) -> Request {
        let mut symbol = [0; 24];
        symbol[..self.symbol.len()].copy_from_slice(self.symbol.as_bytes());
        Request::ListMarket(MarketDefinition {
            market_id: self.id,
            symbol,
            tick_size: self.tick,
            lot_size: self.lot,
            min_order_size: self.lot,
            max_order_quantity: 10 * self.lot,
            min_price: self.price - 10 * self.tick,
            max_price: self.price + 10 * self.tick,
            max_orders: 64,
            max_price_levels: 16,
        })
    }

    fn order(self, venue: u32, side: Side, order_sequence: u64, lots: u64) -> PlaceOrder {
        PlaceOrder {
            order_sequence,
            account_id: if venue == MAKER {
                MAKER_ACCOUNT
            } else {
                TAKER_ACCOUNT
            },
            market_id: self.id,
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::GoodTilCancelled,
            post_only: false,
            self_trade_prevention: true,
            price: self.price,
            quantity: lots * self.lot,
        }
    }

    fn at(self, order: u64, filled: u64, resting: u64, disposition: Disposition) -> Outcome {
        Outcome::Placed {
            order_sequence: order,
            filled_quantity: filled * self.lot,
            resting_quantity: resting * self.lot,
            disposition,
        }
    }
}

struct Venue {
    server: UdpServer,
    client: Client,
    next: BTreeMap<u32, u64>,
}

struct Receipt {
    bytes: Vec<u8>,
    reply: lightfin_venue_sdk::Reply,
    wal: u64,
}

impl Venue {
    fn exchange(&mut self, bytes: &[u8]) -> lightfin_venue_sdk::Reply {
        std::thread::scope(|scope| {
            let client = &mut self.client;
            let request = scope.spawn(move || client.exchange(bytes, TIMEOUT).unwrap());
            while !request.is_finished() {
                self.server.poll(1_800_000_000_000).unwrap();
                std::thread::sleep(Duration::from_micros(50));
            }
            let replies = request.join().unwrap();
            assert_eq!(replies.len(), 1);
            replies[0]
        })
    }

    fn send(&mut self, venue: u32, request: Request, outcome: Outcome) -> Receipt {
        let sequence = self.next.entry(venue).or_insert(1);
        let mut batch = Batch::new(venue, *sequence);
        *sequence += 1;
        batch.push(request).unwrap();
        let bytes = batch.into_bytes();
        let wal = self.server.engine().applied_through() + 1;
        let reply = self.exchange(&bytes);
        assert_eq!(
            reply.message,
            Response::Committed {
                wal_sequence: wal,
                outcome
            },
            "{request:?}"
        );
        Receipt { bytes, reply, wal }
    }

    fn reject(&mut self, venue: u32, request: Request, reason: RejectionCode, detail: u16) {
        self.send(venue, request, Outcome::Rejected { reason, detail });
    }

    fn status(&mut self, instrument: Instrument, status: MarketStatus) -> u64 {
        self.send(
            ADMIN,
            status_request(instrument, status),
            Outcome::MarketChanged {
                market_id: instrument.id,
                status,
            },
        )
        .wal
    }

    fn retry(&mut self, receipt: &Receipt) {
        let head = self.server.engine().applied_through();
        assert_eq!(self.exchange(&receipt.bytes), receipt.reply);
        assert_eq!(self.server.engine().applied_through(), head);
    }
}

fn status_request(instrument: Instrument, status: MarketStatus) -> Request {
    Request::SetMarketStatus {
        market_id: instrument.id,
        status,
    }
}

fn assert_execution(
    venue: &Venue,
    receipt: &Receipt,
    order: PlaceOrder,
    maker: PlaceOrder,
    quantity: u64,
    maker_remaining: u64,
) {
    let events = replay_range(
        &venue.server.engine().committed_log(),
        receipt.wal - 1,
        receipt.wal,
    );
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0].event,
        AccountEvent::VenueExecution {
            fill_index: 0,
            market_id: order.market_id,
            maker_venue_id: MAKER,
            maker_order_sequence: maker.order_sequence,
            maker_account_id: maker.account_id,
            taker_venue_id: TAKER,
            taker_order_sequence: order.order_sequence,
            taker_account_id: order.account_id,
            aggressor_side: order.side,
            price: maker.price,
            quantity,
            maker_remaining_quantity: maker_remaining,
            executed_at_millis: 1_800_000_000_000,
        }
    );
    let Response::Committed {
        outcome:
            Outcome::Placed {
                filled_quantity,
                resting_quantity,
                disposition,
                ..
            },
        ..
    } = receipt.reply.message
    else {
        unreachable!()
    };
    assert_eq!(
        events[1].event,
        AccountEvent::VenueOrderPlaced {
            venue_id: TAKER,
            command_sequence: receipt.reply.sequence,
            order_sequence: order.order_sequence,
            account_id: order.account_id,
            market_id: order.market_id,
            side: order.side,
            price: order.price,
            filled_quantity,
            resting_quantity,
            disposition,
            order_venue_id: TAKER,
        }
    );
}

fn trade_listed_series(venue: &mut Venue, instrument: Instrument) -> (Receipt, PlaceOrder) {
    let base = u64::from(instrument.id) * 10;
    let maker = instrument.order(MAKER, Side::Sell, base, 3);
    venue.send(
        MAKER,
        Request::Place(maker),
        instrument.at(base, 0, 3, Disposition::Resting),
    );

    let take = instrument.order(TAKER, Side::Buy, base + 1, 2);
    let fill = venue.send(
        TAKER,
        Request::Place(take),
        instrument.at(base + 1, 2, 0, Disposition::Filled),
    );
    assert_execution(
        venue,
        &fill,
        take,
        maker,
        2 * instrument.lot,
        instrument.lot,
    );

    let rest = instrument.order(TAKER, Side::Buy, base + 2, 2);
    let fill = venue.send(
        TAKER,
        Request::Place(rest),
        instrument.at(base + 2, 1, 1, Disposition::PartiallyFilledResting),
    );
    assert_execution(venue, &fill, rest, maker, instrument.lot, 0);
    (fill, rest)
}

fn close_perpetual(
    venue: &mut Venue,
    instrument: Instrument,
    close_side: Side,
) -> (Receipt, PlaceOrder) {
    let base = u64::from(instrument.id) * 10;
    let maker_side = match close_side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    };
    let best = instrument.order(MAKER, maker_side, base, 2);
    let outside = PlaceOrder {
        price: match close_side {
            Side::Buy => best.price + instrument.tick,
            Side::Sell => best.price - instrument.tick,
        },
        ..instrument.order(MAKER, maker_side, base + 1, 4)
    };
    for (order, lots) in [(best, 2), (outside, 4)] {
        venue.send(
            MAKER,
            Request::Place(order),
            instrument.at(order.order_sequence, 0, lots, Disposition::Resting),
        );
    }

    let fok = PlaceOrder {
        order_type: OrderType::Market,
        time_in_force: TimeInForce::FillOrKill,
        ..instrument.order(TAKER, close_side, base + 2, 3)
    };
    venue.reject(TAKER, Request::Place(fok), RejectionCode::NotFillable, 0);
    let ioc = PlaceOrder {
        time_in_force: TimeInForce::ImmediateOrCancel,
        order_sequence: base + 3,
        ..fok
    };
    let partial = venue.send(
        TAKER,
        Request::Place(ioc),
        instrument.at(base + 3, 2, 0, Disposition::PartiallyFilledCancelled),
    );
    assert_execution(venue, &partial, ioc, best, 2 * instrument.lot, 0);
    venue.retry(&partial);

    let wider = PlaceOrder {
        order_sequence: base + 4,
        price: outside.price,
        quantity: 2 * instrument.lot,
        ..fok
    };
    let fill = venue.send(
        TAKER,
        Request::Place(wider),
        instrument.at(base + 4, 2, 0, Disposition::Filled),
    );
    assert_execution(
        venue,
        &fill,
        wider,
        outside,
        2 * instrument.lot,
        2 * instrument.lot,
    );
    (fill, outside)
}

// Read in bounded pages so empty records, including the pause, contribute to the
// archived range. Every retained event belongs to a complete private record.
fn replay_range(log: &CommittedLog, after: u64, through: u64) -> Vec<PrivateRecoveryEvent> {
    let mut events = Vec::new();
    for cursor in after..through {
        let first = events.len();
        let page = replay_private_batch(
            log,
            RecoveryCursor::after_record(cursor),
            PAGE_RECORDS,
            |event| {
                events.push(event);
            },
        )
        .unwrap();
        assert_eq!(page.through, cursor + 1);
        assert!(page.committed_through >= through);
        assert_eq!(page.result.records_read, 1);
        let record = &events[first..];
        for (index, event) in record.iter().enumerate() {
            assert_eq!(
                (event.wal_sequence, event.event_index, event.event_count),
                (page.through, index as u32, record.len() as u32)
            );
        }
    }
    events
}

#[tokio::test]
async fn derivative_flows_preserve_receipts_and_recover_complete_records() {
    let dir = tempfile::tempdir().unwrap();
    let config = EngineConfig::new(
        dir.path(),
        VenueConfig::parse(include_str!("derivatives.toml")).unwrap(),
    );
    let capture = UdpSocket::bind(LOOPBACK).unwrap();
    capture.set_read_timeout(Some(TIMEOUT)).unwrap();
    let private = PrivateDataPublisher::new(
        UdpSocket::bind(LOOPBACK).unwrap(),
        capture.local_addr().unwrap(),
        1,
    )
    .unwrap();
    let server = UdpServer::bind(
        LOOPBACK,
        Engine::open(config).unwrap(),
        UdpServerConfig::default(),
    )
    .unwrap()
    .with_private_data(private);
    let client = Client::connect(&[server.local_addr().unwrap()]).unwrap();
    let log = server.engine().committed_log();
    let start = server.engine().applied_through();
    let mut venue = Venue {
        server,
        client,
        next: BTreeMap::new(),
    };
    let mut archive = None;

    for instrument in [FUTURE, OPTION, LINEAR, INVERSE] {
        venue.send(
            ADMIN,
            instrument.listing(),
            Outcome::MarketChanged {
                market_id: instrument.id,
                status: MarketStatus::Active,
            },
        );
        let invalid = instrument.order(MAKER, Side::Buy, u64::from(instrument.id) * 10, 1);
        venue.reject(
            MAKER,
            Request::Place(PlaceOrder {
                price: invalid.price + 1,
                ..invalid
            }),
            RejectionCode::InvalidPrice,
            0,
        );
        venue.reject(
            MAKER,
            Request::Place(PlaceOrder {
                quantity: invalid.quantity + 1,
                ..invalid
            }),
            RejectionCode::InvalidQuantity,
            0,
        );
        let (pre_cutoff, owner, remaining, lots) = match instrument.close_side {
            Some(side) => {
                let (receipt, order) = close_perpetual(&mut venue, instrument, side);
                (receipt, MAKER, order, 2)
            }
            None => {
                let (receipt, order) = trade_listed_series(&mut venue, instrument);
                (receipt, TAKER, order, 1)
            }
        };
        let pause = venue.status(instrument, MarketStatus::Paused);
        assert_eq!(pause, pre_cutoff.wal + 1);
        assert!(replay_range(&log, pre_cutoff.wal, pause).is_empty());
        venue.retry(&pre_cutoff);
        let other = if owner == MAKER { TAKER } else { MAKER };
        let side = match remaining.side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let cross = PlaceOrder {
            price: remaining.price,
            ..instrument.order(other, side, remaining.order_sequence + 8, 1)
        };
        venue.reject(
            other,
            Request::Place(cross),
            RejectionCode::MarketUnavailable,
            instrument.id,
        );
        venue.reject(
            ADMIN,
            status_request(instrument, MarketStatus::Retired),
            RejectionCode::MarketHasOpenOrders,
            instrument.id,
        );

        let snapshot = venue
            .server
            .engine()
            .market_snapshot(MarketId(instrument.id))
            .unwrap();
        assert_eq!(snapshot.status, engine::MarketStatus::Paused);
        let mut working = snapshot.bids.iter().chain(&snapshot.asks);
        let order = working.next().unwrap();
        assert_eq!(
            (
                order.order_id.venue,
                order.order_id.sequence,
                order.price,
                order.quantity
            ),
            (
                VenueId(owner),
                remaining.order_sequence,
                remaining.price,
                lots * instrument.lot
            )
        );
        assert!(working.next().is_none());

        if instrument.id == INVERSE.id {
            let saved = pre_cutoff.wal - 1;
            let archived = replay_range(&log, start, snapshot.wal_sequence);
            let live = recover_live_gap(
                &capture,
                &log,
                &archived,
                saved,
                pre_cutoff.wal,
                snapshot.wal_sequence,
            );
            let boundary = venue.server.checkpoint().await.unwrap();
            assert_eq!(boundary, snapshot.wal_sequence);
            let Err(ReplayError::CursorUnavailable {
                requested,
                first_available,
            }) = replay_private_batch(
                &log,
                RecoveryCursor::after_record(saved),
                PAGE_RECORDS,
                |_| panic!("expired cursor emitted events"),
            )
            else {
                panic!("saved cursor should have expired")
            };
            assert_eq!((requested, first_available), (saved, boundary + 1));
            let split = archived.partition_point(|event| event.wal_sequence <= saved);
            let mut projected = Projection::default();
            projected.apply(&archived[..split]);
            projected.apply(&archived[split..]);
            assert_eq!(projected, live);
            projected.assert_at(venue.server.engine(), first_available - 1);
            archive = Some((projected, first_available - 1));
        }

        venue.send(
            owner,
            Request::Cancel(CancelOrder {
                order_sequence: remaining.order_sequence,
                account_id: remaining.account_id,
            }),
            Outcome::Cancelled {
                order_sequence: remaining.order_sequence,
                cancelled_quantity: lots * instrument.lot,
            },
        );
        let drained = venue
            .server
            .engine()
            .market_snapshot(MarketId(instrument.id))
            .unwrap();
        assert!(drained.asks.is_empty() && drained.bids.is_empty());
        let retired = venue.status(instrument, MarketStatus::Retired);
        assert_eq!(retired, drained.wal_sequence + 1);
        let (through, catalog) = venue.server.engine().market_catalog().unwrap();
        assert_eq!(through, retired);
        assert!(
            catalog
                .iter()
                .any(|(market, status)| market.id == MarketId(instrument.id)
                    && *status == engine::MarketStatus::Retired)
        );
    }

    let (mut recovered, through) = archive.unwrap();
    let head = venue.server.engine().applied_through();
    recovered.apply(&replay_range(&log, through, head));
    recovered.assert_at(venue.server.engine(), head);
    assert!(recovered.open.is_empty());
    assert_eq!(recovered.executions.len(), 8);
}

#[derive(Debug, PartialEq, Eq)]
struct WorkingOrder {
    account: AccountId,
    market: MarketId,
    price: u64,
    quantity: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Projection {
    open: BTreeMap<OrderId, WorkingOrder>,
    executions: BTreeMap<(u64, u32), AccountEvent>,
}

impl Projection {
    fn apply(&mut self, events: &[PrivateRecoveryEvent]) {
        for event in events {
            match event.event {
                AccountEvent::VenueOrderPlaced {
                    order_venue_id,
                    order_sequence,
                    account_id,
                    market_id,
                    price,
                    resting_quantity,
                    ..
                } if resting_quantity > 0 => {
                    assert!(
                        self.open
                            .insert(
                                OrderId::new(VenueId(order_venue_id), order_sequence),
                                WorkingOrder {
                                    account: AccountId(account_id),
                                    market: MarketId(market_id),
                                    price,
                                    quantity: resting_quantity,
                                }
                            )
                            .is_none()
                    );
                }
                AccountEvent::VenueExecution {
                    fill_index,
                    maker_venue_id,
                    maker_order_sequence,
                    quantity,
                    maker_remaining_quantity,
                    ..
                } => {
                    assert!(
                        self.executions
                            .insert((event.wal_sequence, fill_index), event.event)
                            .is_none()
                    );
                    let id = OrderId::new(VenueId(maker_venue_id), maker_order_sequence);
                    let order = self.open.get_mut(&id).unwrap();
                    order.quantity -= quantity;
                    assert_eq!(order.quantity, maker_remaining_quantity);
                    if maker_remaining_quantity == 0 {
                        self.open.remove(&id);
                    }
                }
                AccountEvent::VenueOrderCancelled {
                    order_venue_id,
                    order_sequence,
                    cancelled_quantity,
                    ..
                } => {
                    assert_eq!(
                        self.open
                            .remove(&OrderId::new(VenueId(order_venue_id), order_sequence))
                            .unwrap()
                            .quantity,
                        cancelled_quantity
                    );
                }
                _ => {}
            }
        }
    }

    fn assert_at(&self, engine: &Engine, through: u64) {
        let mut open = BTreeMap::new();
        for account in [MAKER_ACCOUNT, TAKER_ACCOUNT].map(AccountId) {
            let snapshot = engine.account_snapshot(account).unwrap();
            assert_eq!(snapshot.wal_sequence, through);
            for order in snapshot.open_orders {
                open.insert(
                    order.order_id,
                    WorkingOrder {
                        account,
                        market: order.market_id,
                        price: order.price,
                        quantity: order.quantity,
                    },
                );
            }
        }
        assert_eq!(self.open, open);
    }
}

fn recover_live_gap(
    capture: &UdpSocket,
    log: &CommittedLog,
    archive: &[PrivateRecoveryEvent],
    saved: u64,
    lost_record: u64,
    through: u64,
) -> Projection {
    let mut feed = PrivateFeed::bind(LOOPBACK.parse().unwrap()).unwrap();
    feed.set_read_timeout(Some(TIMEOUT)).unwrap();
    let forwarder = UdpSocket::bind(LOOPBACK).unwrap();
    let mut bytes = [0; lightfin_protocol::MAX_PACKED_DATAGRAM_LEN];
    let mut expected = archive.iter();
    let mut cursor = 0;
    let mut recovered = false;
    let mut projection = Projection::default();
    let mut pending = Vec::new();
    while expected.len() > 0 {
        let size = capture.recv(&mut bytes).unwrap();
        for frame in frames(&bytes[..size]) {
            let frame = frame.unwrap();
            let wire = decode_private_event(frame).unwrap();
            let event = expected.next().unwrap();
            assert_eq!(
                (
                    wire.wal_sequence,
                    wire.event_index,
                    wire.event_count,
                    wire.event
                ),
                (
                    event.wal_sequence,
                    event.event_index,
                    event.event_count,
                    event.event
                )
            );
            if wire.wal_sequence == lost_record && wire.event_index == 1 {
                continue;
            }
            forwarder
                .send_to(frame, feed.local_addr().unwrap())
                .unwrap();
            let (live, gap) = feed.read().unwrap();
            assert_eq!(live, wire);
            if recovered {
                assert!(gap.is_none());
                assert!(live.wal_sequence <= cursor);
            } else if let Some(gap) = gap {
                assert_eq!(
                    gap,
                    Discontinuity::Gap {
                        expected: live.packet_sequence - 1,
                        received: live.packet_sequence
                    }
                );
                assert_eq!(cursor, saved);
                let replay = replay_range(log, cursor, through);
                let split = archive.partition_point(|event| event.wal_sequence <= cursor);
                assert_eq!(replay, archive[split..]);
                assert_eq!(pending.len(), 1);
                pending.clear();
                projection.apply(&replay);
                cursor = through;
                recovered = true;
            } else {
                pending.push(*event);
                if live.event_index + 1 == live.event_count {
                    projection.apply(&pending);
                    pending.clear();
                    cursor = live.wal_sequence;
                }
            }
        }
    }
    assert!(recovered);
    projection
}
