use std::net::UdpSocket;
use std::time::{Duration, Instant};

use engine::{AccountId, AssetId, Engine, EngineConfig, VenueConfig, WalTuning};
use lightfin_protocol::{
    EventFrame, Frame, Funding, MarketEvent, OrderType, Outcome, PlaceOrder, ProtocolErrorCode,
    Request, Response, Side, TimeInForce, decode_event, decode_response, encode_request,
};
use lightfin_transport::{
    MarketDataPublisher, RecoveryCursor, UdpServer, UdpServerConfig, replay_public_events,
};

const VENUE: &str = r#"
venue_id = "transport-test"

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
max_orders = 64
max_price_levels = 16
"#;

fn engine_config(dir: &std::path::Path) -> EngineConfig {
    let mut config = EngineConfig::new(dir, VenueConfig::parse(VENUE).unwrap());
    config.wal = WalTuning {
        segment_max_bytes: 4096,
        flush_interval: Duration::from_micros(50),
        max_batch: 64,
        queue_capacity: 128,
    };
    config
}

fn server(dir: &std::path::Path) -> UdpServer {
    UdpServer::bind(
        "127.0.0.1:0",
        Engine::open(engine_config(dir)).unwrap(),
        UdpServerConfig {
            pending_capacity: 64,
            receive_batch: 64,
        },
    )
    .unwrap()
}

fn client() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}

fn exchange(
    server: &mut UdpServer,
    client: &UdpSocket,
    request: Frame<Request>,
) -> Frame<Response> {
    let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];
    let len = encode_request(&request, &mut bytes).unwrap();
    client
        .send_to(&bytes[..len], server.local_addr().unwrap())
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        server.poll(1_700_000_000_000).unwrap();
        match client.recv_from(&mut bytes) {
            Ok((len, _)) => return decode_response(&bytes[..len]).unwrap(),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("receive failed: {error}"),
        }
        assert!(Instant::now() < deadline, "timed out awaiting UDP response");
        std::thread::yield_now();
    }
}

fn deposit(sequence: u64, amount: u128) -> Frame<Request> {
    Frame {
        client_id: 7,
        sequence,
        message: Request::Deposit(Funding {
            account_id: 44,
            asset_id: 1,
            amount,
        }),
    }
}

fn resting_sell(sequence: u64, order_sequence: u64) -> Frame<Request> {
    Frame {
        client_id: 7,
        sequence,
        message: Request::Place(PlaceOrder {
            order_sequence,
            account_id: 44,
            market_id: 1,
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::GoodTilCancelled,
            post_only: false,
            self_trade_prevention: false,
            price: 100 * engine::SCALE,
            quantity: engine::SCALE,
        }),
    }
}

#[test]
fn commands_are_acknowledged_only_after_durability_and_gaps_are_not_applied() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let client = client();

    let first = exchange(&mut server, &client, deposit(1, 100));
    let first_wal_sequence = match first.message {
        Response::Committed {
            wal_sequence,
            outcome: Outcome::Funded { available_after },
        } => {
            assert_eq!(available_after, 100);
            assert!(wal_sequence <= server.engine().durable_sequence());
            wal_sequence
        }
        response => panic!("unexpected response: {response:?}"),
    };

    let gap = exchange(&mut server, &client, deposit(3, 999));
    assert_eq!(
        gap.message,
        Response::NotApplied {
            expected_sequence: 2
        }
    );
    assert_eq!(
        server.engine().balance(AccountId(44), AssetId(1)).available,
        100
    );

    let second = exchange(&mut server, &client, deposit(2, 25));
    assert!(matches!(
        second.message,
        Response::Committed {
            outcome: Outcome::Funded {
                available_after: 125
            },
            ..
        }
    ));

    let duplicate = exchange(&mut server, &client, deposit(1, 100));
    assert_eq!(duplicate, first);
    assert_eq!(
        match duplicate.message {
            Response::Committed { wal_sequence, .. } => wal_sequence,
            _ => unreachable!(),
        },
        first_wal_sequence
    );
    assert_eq!(server.counters().duplicate_commands, 1);
    assert_eq!(server.counters().gaps_rejected, 1);
}

#[test]
fn recovered_engine_resumes_each_clients_expected_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let client = client();
    {
        let mut server = server(dir.path());
        assert!(matches!(
            exchange(&mut server, &client, deposit(1, 10)).message,
            Response::Committed { .. }
        ));
    }

    let mut recovered = server(dir.path());
    let gap = exchange(&mut recovered, &client, deposit(3, 10));
    assert_eq!(
        gap.message,
        Response::NotApplied {
            expected_sequence: 2
        }
    );
    assert!(matches!(
        exchange(&mut recovered, &client, deposit(2, 10)).message,
        Response::Committed {
            outcome: Outcome::Funded {
                available_after: 20
            },
            ..
        }
    ));
}

#[test]
fn health_is_unsequenced_and_reports_the_durable_engine_head() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let client = client();

    // The initial binding record may still be crossing its first fsync. Poll
    // health until the engine becomes ready rather than baking disk timing
    // into the test.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let response = exchange(
            &mut server,
            &client,
            Frame {
                client_id: 0,
                sequence: 0,
                message: Request::Health,
            },
        );
        let Response::Health(health) = response.message else {
            panic!("unexpected response: {:?}", response.message);
        };
        if health.ready {
            assert!(!health.poisoned);
            assert!(health.durable_through >= health.applied_through);
            break;
        }
        assert!(Instant::now() < deadline, "engine did not become ready");
    }
}

#[test]
fn zero_client_and_sequence_are_refused_without_touching_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let client = client();

    let mut invalid = deposit(1, 10);
    invalid.client_id = 0;
    assert_eq!(
        exchange(&mut server, &client, invalid).message,
        Response::ProtocolError(ProtocolErrorCode::InvalidField)
    );
    assert_eq!(server.engine().state().open_order_count(), 0);
}

#[test]
fn public_events_are_sequenced_and_sent_only_for_durable_market_changes() {
    let dir = tempfile::tempdir().unwrap();
    let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
    receiver.set_nonblocking(true).unwrap();
    let publisher_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let publisher =
        MarketDataPublisher::new(publisher_socket, receiver.local_addr().unwrap(), 91).unwrap();
    let mut server = server(dir.path()).with_market_data(publisher);
    let client = client();

    assert!(matches!(
        exchange(
            &mut server,
            &client,
            deposit(1, u128::from(10 * engine::SCALE))
        )
        .message,
        Response::Committed { .. }
    ));
    let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];
    assert_eq!(
        receiver.recv_from(&mut bytes).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "private funding leaked onto the public feed"
    );

    let placed = exchange(&mut server, &client, resting_sell(2, 10));
    let placed_wal = match placed.message {
        Response::Committed { wal_sequence, .. } => wal_sequence,
        response => panic!("unexpected response: {response:?}"),
    };
    let (len, _) = receiver.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_event(&bytes[..len]).unwrap(),
        EventFrame {
            stream_epoch: 91,
            packet_sequence: 1,
            wal_sequence: placed_wal,
            event_index: 0,
            event: MarketEvent::OrderRested {
                market_id: 1,
                side: Side::Sell,
                order_client_id: 7,
                order_sequence: 10,
                price: 100 * engine::SCALE,
                quantity: engine::SCALE,
            },
        }
    );

    let cancelled = exchange(
        &mut server,
        &client,
        Frame {
            client_id: 7,
            sequence: 3,
            message: Request::Cancel(lightfin_protocol::CancelOrder {
                order_sequence: 10,
                account_id: 44,
            }),
        },
    );
    let cancelled_wal = match cancelled.message {
        Response::Committed { wal_sequence, .. } => wal_sequence,
        response => panic!("unexpected response: {response:?}"),
    };
    let (len, _) = receiver.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_event(&bytes[..len]).unwrap(),
        EventFrame {
            stream_epoch: 91,
            packet_sequence: 2,
            wal_sequence: cancelled_wal,
            event_index: 0,
            event: MarketEvent::OrderCancelled {
                market_id: 1,
                order_client_id: 7,
                order_sequence: 10,
                cancelled_quantity: engine::SCALE,
            },
        }
    );

    let mut replayed = Vec::new();
    let replay = replay_public_events(dir.path(), None, |event| replayed.push(event)).unwrap();
    assert_eq!(replay.events_visited, 2);
    assert_eq!(replayed[0].wal_sequence, placed_wal);
    assert_eq!(replayed[0].event_index, 0);
    assert_eq!(replayed[1].wal_sequence, cancelled_wal);

    let mut after_place = Vec::new();
    replay_public_events(
        dir.path(),
        Some(RecoveryCursor {
            wal_sequence: placed_wal,
            event_index: 0,
        }),
        |event| after_place.push(event),
    )
    .unwrap();
    assert_eq!(after_place.len(), 1);
    assert_eq!(after_place[0].wal_sequence, cancelled_wal);
}
