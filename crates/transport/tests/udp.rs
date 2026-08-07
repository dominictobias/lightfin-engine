use std::net::UdpSocket;
use std::time::{Duration, Instant};

use engine::{AccountId, AssetId, Engine, EngineConfig, VenueConfig, WalTuning};
use lightfin_protocol::{
    Frame, Funding, Outcome, ProtocolErrorCode, Request, Response, decode_response, encode_request,
};
use lightfin_transport::{UdpServer, UdpServerConfig};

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
