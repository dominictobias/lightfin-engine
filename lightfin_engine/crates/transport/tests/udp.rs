use std::net::{SocketAddr, UdpSocket};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use engine::{
    AccountId, Engine, EngineConfig, GatewayConfig, GatewayPermission, ReplicatedLog, VenueConfig,
    VenueId, WalTuning,
};
use lightfin_protocol::{
    AccountEvent, EventFrame, Frame, MAX_PACKED_DATAGRAM_LEN, MarketDefinition, MarketEvent,
    MarketStatus, OrderType, Outcome, PlaceOrder, ProtocolErrorCode, Request, Response, Side,
    TimeInForce, decode_event, decode_private_event, decode_response, encode_request, frames,
};
use lightfin_transport::{
    MarketDataPublisher, PrivateDataPublisher, RecoveryCursor, ReplayError, UdpServer,
    UdpServerConfig, replay_private_batch, replay_private_events, replay_public_batch,
    replay_public_events,
};

const VENUE: &str = r#"
venue_id = "transport-test"

[[gateway]]
venue_id = 7
source_ips = ["127.0.0.1"]
permissions = ["trading"]

[[gateway]]
venue_id = 8
source_ips = ["127.0.0.1"]
permissions = ["trading"]

[[market]]
id = 1
symbol = "BTC-USD"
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
        sync: wal::SyncLevel::Data,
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
            ..UdpServerConfig::default()
        },
    )
    .unwrap()
}

#[tokio::test]
async fn bounded_replay_reports_progress_across_eventless_records() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let sender = venue();
    server.checkpoint().await.unwrap();
    let snapshot = server.engine().account_snapshot(AccountId(44)).unwrap();
    let first = snapshot.wal_sequence + 1;
    let command = resting_sell(1, 1);
    let Request::Place(mut invalid) = command.message else {
        unreachable!()
    };
    invalid.quantity = 0;
    exchange(
        &mut server,
        &sender,
        Frame {
            message: Request::Place(invalid),
            ..command
        },
    );
    exchange(&mut server, &sender, resting_sell(2, 1));
    let log = server.engine().committed_log();
    let one_record = NonZeroU64::new(1).unwrap();
    let cursor = RecoveryCursor::after_record(snapshot.wal_sequence);

    let page = replay_public_batch(&log, cursor, one_record, |_| {
        panic!("a rejection is private")
    })
    .unwrap();
    assert_eq!(page.through, first);
    assert_eq!(page.committed_through, first + 1);
    assert_eq!(page.result.records_read, 1);
    assert_eq!(page.result.events_visited, 0);

    let mut public = Vec::new();
    let page = replay_public_batch(
        &log,
        RecoveryCursor::after_record(page.through),
        one_record,
        |event| public.push(event),
    )
    .unwrap();
    assert_eq!(page.through, page.committed_through);
    assert_eq!(public.len(), 1);
    assert!(matches!(public[0].event, MarketEvent::OrderRested { .. }));

    let mut private = Vec::new();
    let mut after = cursor;
    for sequence in first..=first + 1 {
        let page =
            replay_private_batch(&log, after, one_record, |event| private.push(event)).unwrap();
        assert_eq!(page.through, sequence);
        assert_eq!(page.result.records_read, 1);
        after = RecoveryCursor::after_record(page.through);
    }
    assert_eq!(private.len(), 2);
    assert!(matches!(
        private[0].event,
        AccountEvent::CommandRejected { .. }
    ));
    assert!(matches!(
        private[1].event,
        AccountEvent::VenueOrderPlaced { .. }
    ));

    server.checkpoint().await.unwrap();
    assert!(matches!(
        replay_private_batch(&log, cursor, one_record, |_| panic!(
            "expired cursor replayed"
        )),
        Err(ReplayError::CursorUnavailable { .. })
    ));
    let page = replay_private_batch(&log, after, one_record, |_| panic!("head is empty")).unwrap();
    assert_eq!(page.through, first + 1);
    assert_eq!(page.result.records_read, 0);
}

#[tokio::test]
async fn checkpointing_through_the_server_preserves_pending_durable_output() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = engine_config(dir.path());
    config.wal.flush_interval = Duration::from_secs(60);
    let mut server = UdpServer::bind(
        "127.0.0.1:0",
        Engine::open(config).unwrap(),
        UdpServerConfig {
            pending_capacity: 64,
            receive_batch: 64,
            ..UdpServerConfig::default()
        },
    )
    .unwrap();
    let venue = venue();
    let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];
    let request = resting_sell(1, 1);
    let len = encode_request(&request, &mut bytes).unwrap();
    venue
        .send_to(&bytes[..len], server.local_addr().unwrap())
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let polled = loop {
        let polled = server.poll(1_700_000_000_000).unwrap();
        if polled.received != 0 {
            break polled;
        }
        assert!(Instant::now() < deadline, "server did not receive command");
        std::thread::yield_now();
    };
    assert_eq!(polled.received, 1);
    assert_eq!(polled.pending, 1);

    let checkpoint_sequence = server.checkpoint().await.unwrap();
    assert_eq!(checkpoint_sequence, server.engine().applied_through());
    assert_eq!(checkpoint_sequence, server.engine().durable_sequence());

    let polled = server.poll(1_700_000_000_000).unwrap();
    assert_eq!(polled.sent, 1);
    assert_eq!(polled.pending, 0);
    let deadline = Instant::now() + Duration::from_secs(2);
    let len = loop {
        match venue.recv_from(&mut bytes) {
            Ok((len, _)) => break len,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("receive failed: {error}"),
        }
        assert!(
            Instant::now() < deadline,
            "venue did not receive committed response"
        );
        std::thread::yield_now();
    };
    assert!(matches!(
        decode_response(&bytes[..len]).unwrap().message,
        Response::Committed {
            wal_sequence,
            outcome: Outcome::Placed { .. },
        } if wal_sequence == checkpoint_sequence
    ));
}

#[test]
fn uncommitted_replica_state_is_never_acknowledged_or_published() {
    let dir = tempfile::tempdir().unwrap();
    let config = engine_config(dir.path());
    let wal = Arc::new(
        wal::Wal::open(wal::WalConfig {
            dir: config.dir.clone(),
            segment_max_bytes: config.wal.segment_max_bytes,
            flush_interval: config.wal.flush_interval,
            max_batch: config.wal.max_batch,
            queue_capacity: config.wal.queue_capacity,
            sync: config.wal.sync,
        })
        .unwrap(),
    );
    let committed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let (proposal_tx, _proposal_rx) = std::sync::mpsc::sync_channel(8);
    let log = ReplicatedLog::new(wal, 1, proposal_tx, 8, committed.clone(), failed);
    // No binding proposal in this synthetic harness: sequence one is the
    // command whose visibility gate we control directly.
    let engine = Engine::open_replicated(config, log, 0, false).unwrap();

    let private_receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
    private_receiver.set_nonblocking(true).unwrap();
    let publisher = PrivateDataPublisher::new(
        UdpSocket::bind("127.0.0.1:0").unwrap(),
        private_receiver.local_addr().unwrap(),
        1,
    )
    .unwrap();
    let mut server = UdpServer::bind(
        "127.0.0.1:0",
        engine,
        UdpServerConfig {
            pending_capacity: 8,
            receive_batch: 8,
            ..UdpServerConfig::default()
        },
    )
    .unwrap()
    .with_private_data(publisher);
    server.set_leadership(true, 1, 1, None);

    let venue = venue();
    let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];
    let len = encode_request(&resting_sell(1, 1), &mut bytes).unwrap();
    venue
        .send_to(&bytes[..len], server.local_addr().unwrap())
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let polled = server.poll(1_700_000_000_000).unwrap();
        if polled.received == 1 {
            assert_eq!(polled.pending, 1);
            break;
        }
        assert!(Instant::now() < deadline, "server did not ingest command");
    }
    assert_eq!(server.engine().applied_through(), 1);
    assert_eq!(committed.load(Ordering::Acquire), 0);

    // Repeated polls cannot cross the commit gate: neither the command-plane
    // acknowledgement nor its private placement event exists externally.
    for _ in 0..10 {
        server.poll(1_700_000_000_000).unwrap();
    }
    assert!(matches!(
        venue.recv_from(&mut bytes),
        Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock
    ));
    assert!(matches!(
        private_receiver.recv_from(&mut bytes),
        Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock
    ));

    // Leadership loss is the crash-boundary equivalent at the publication
    // stage: pending effects from the old term are discarded. Even a later
    // watermark change cannot make this deposed process publish them.
    server.set_leadership(false, 2, 2, None);
    committed.store(1, Ordering::Release);
    server.poll(1_700_000_000_000).unwrap();
    assert!(matches!(
        venue.recv_from(&mut bytes),
        Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock
    ));
    assert!(matches!(
        private_receiver.recv_from(&mut bytes),
        Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock
    ));
}

#[tokio::test]
async fn replay_ignores_a_persisted_trade_overwritten_after_failover() {
    let dir = tempfile::tempdir().unwrap();
    let config = engine_config(dir.path());
    let wal = Arc::new(
        wal::Wal::open(wal::WalConfig {
            dir: config.dir.clone(),
            segment_max_bytes: config.wal.segment_max_bytes,
            flush_interval: config.wal.flush_interval,
            max_batch: config.wal.max_batch,
            queue_capacity: config.wal.queue_capacity,
            sync: config.wal.sync,
        })
        .unwrap(),
    );
    wal.set_term(1);
    let committed = Arc::new(AtomicU64::new(0));
    let (proposal_tx, proposal_rx) = std::sync::mpsc::sync_channel(8);
    let log = ReplicatedLog::new(
        wal.clone(),
        1,
        proposal_tx,
        8,
        committed.clone(),
        Arc::default(),
    );
    let mut engine = Engine::open_replicated(config, log, 0, true).unwrap();

    let cmd_id = engine::CommandId::from_u64;
    let maker = AccountId(11);
    let taker = AccountId(22);
    let quantity = engine::SCALE;
    let price = 100 * engine::SCALE;
    let place = |sequence, account, side| {
        engine::Command::Place(engine::PlaceOrder {
            cmd_id: cmd_id(sequence),
            order_id: engine::OrderId::from_u64(sequence),
            account,
            market_id: engine::MarketId(1),
            side,
            order_type: engine::OrderType::Limit,
            time_in_force: engine::TimeInForce::GoodTilCancelled,
            price,
            quantity,
            post_only: false,
            self_trade_prevention: false,
        })
    };
    let resting = engine
        .submit(place(1, maker, engine::Side::Sell), 0)
        .unwrap();
    for proposal in proposal_rx.try_iter() {
        assert_eq!(
            wal.append_durable(proposal.payload).await.unwrap(),
            proposal.sequence
        );
    }
    committed.store(resting.sequence, Ordering::Release);

    let trade = engine
        .submit(place(2, taker, engine::Side::Buy), 0)
        .unwrap();
    let proposal = proposal_rx.try_recv().unwrap();
    assert_eq!(
        wal.append_durable(proposal.payload).await.unwrap(),
        trade.sequence
    );
    assert_eq!(wal.durable_sequence(), trade.sequence);
    assert!(matches!(
        trade.outcome,
        engine::Outcome::Placed {
            disposition: engine::Disposition::Filled,
            ..
        }
    ));

    let log = engine.committed_log();
    let mut public = Vec::new();
    let mut private = Vec::new();
    assert_eq!(
        replay_public_events(&log, None, |event| public.push(event))
            .unwrap()
            .records_read,
        resting.sequence as usize
    );
    assert_eq!(
        replay_private_events(&log, None, |event| private.push(event))
            .unwrap()
            .records_read,
        resting.sequence as usize
    );
    assert_eq!(public.len(), 1);
    assert!(matches!(public[0].event, MarketEvent::OrderRested { .. }));
    assert_eq!(private.len(), 1); // The maker placement.
    assert!(
        private
            .iter()
            .all(|event| event.wal_sequence <= resting.sequence)
    );

    // A new leader replaces the old trade at the same index with its
    // term barrier. Replay skips this empty, committed Raft entry.
    wal.truncate_from(trade.sequence).await.unwrap();
    wal.set_term(2);
    assert_eq!(
        wal.append_durable(Vec::new()).await.unwrap(),
        trade.sequence
    );
    committed.store(trade.sequence, Ordering::Release);
    let cursor = Some(RecoveryCursor::after_record(resting.sequence));
    assert_eq!(
        replay_public_events(&log, cursor, |_| panic!("unexpected market event"))
            .unwrap()
            .records_read,
        1
    );
    assert_eq!(
        replay_private_events(&log, cursor, |_| panic!("unexpected private effect"))
            .unwrap()
            .records_read,
        1
    );
}

#[test]
fn packed_commands_are_each_applied_and_their_acks_come_back_packed() {
    let dir = tempfile::tempdir().unwrap();
    let config = engine_config(dir.path());
    let wal = Arc::new(
        wal::Wal::open(wal::WalConfig {
            dir: config.dir.clone(),
            segment_max_bytes: config.wal.segment_max_bytes,
            flush_interval: config.wal.flush_interval,
            max_batch: config.wal.max_batch,
            queue_capacity: config.wal.queue_capacity,
            sync: config.wal.sync,
        })
        .unwrap(),
    );
    let committed = Arc::new(AtomicU64::new(0));
    let (proposal_tx, _proposal_rx) = std::sync::mpsc::sync_channel(8);
    let log = ReplicatedLog::new(
        wal,
        1,
        proposal_tx,
        8,
        committed.clone(),
        Arc::new(AtomicU64::new(0)),
    );
    let engine = Engine::open_replicated(config, log, 0, false).unwrap();
    let mut server = UdpServer::bind(
        "127.0.0.1:0",
        engine,
        UdpServerConfig {
            pending_capacity: 8,
            receive_batch: 8,
            ..UdpServerConfig::default()
        },
    )
    .unwrap();
    server.set_leadership(true, 1, 1, None);

    // Two commands packed back to back, then a trailing fragment that cannot
    // be delimited: the complete frames apply, the fragment is malformed.
    let venue = venue();
    let mut datagram = [0; MAX_PACKED_DATAGRAM_LEN];
    let mut len = encode_request(&resting_sell(1, 1), &mut datagram).unwrap();
    let denied = Frame {
        venue_id: 99,
        ..resting_sell(1, 1)
    };
    len += encode_request(&denied, &mut datagram[len..]).unwrap();
    len += encode_request(&resting_sell(2, 2), &mut datagram[len..]).unwrap();
    datagram[len..len + 4].copy_from_slice(&64_u32.to_le_bytes());
    venue
        .send_to(&datagram[..len + 4], server.local_addr().unwrap())
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while server.poll(1_700_000_000_000).unwrap().received == 0 {
        assert!(Instant::now() < deadline, "server did not ingest commands");
    }
    assert_eq!(server.engine().applied_through(), 2);
    assert_eq!(server.counters().commands_submitted, 2);
    assert_eq!(server.counters().malformed_datagrams, 1);
    assert_eq!(server.counters().unauthorized_requests, 1);
    venue.set_nonblocking(false).unwrap();
    venue
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN];
    let (len, _) = venue.recv_from(&mut bytes).unwrap();
    assert_eq!(
        decode_response(&bytes[..len]).unwrap().message,
        Response::ProtocolError(ProtocolErrorCode::Unauthorized)
    );

    // Both acks release at the same commit and share one datagram.
    committed.store(2, Ordering::Release);
    let polled = server.poll(1_700_000_000_000).unwrap();
    assert_eq!(polled.sent, 2);
    let (received, _) = venue.recv_from(&mut bytes).unwrap();
    let sequences: Vec<u64> = frames(&bytes[..received])
        .map(|frame| {
            let response = decode_response(frame.unwrap()).unwrap();
            assert!(matches!(response.message, Response::Committed { .. }));
            response.sequence
        })
        .collect();
    assert_eq!(sequences, vec![1, 2]);
}

fn venue() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}

fn exchange(server: &mut UdpServer, venue: &UdpSocket, request: Frame<Request>) -> Frame<Response> {
    let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];
    let len = encode_request(&request, &mut bytes).unwrap();
    venue
        .send_to(&bytes[..len], server.local_addr().unwrap())
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        server.poll(1_700_000_000_000).unwrap();
        match venue.recv_from(&mut bytes) {
            Ok((len, _)) => return decode_response(&bytes[..len]).unwrap(),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("receive failed: {error}"),
        }
        assert!(Instant::now() < deadline, "timed out awaiting UDP response");
        std::thread::yield_now();
    }
}

fn resting_sell(sequence: u64, order_sequence: u64) -> Frame<Request> {
    Frame {
        venue_id: 7,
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
fn crossing_amendment_has_one_receipt_and_matching_live_and_replayed_effects() {
    let dir = tempfile::tempdir().unwrap();
    let sender = venue();
    let receiver = || {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        socket
    };
    let public = receiver();
    let private = receiver();
    let mut server = server(dir.path())
        .with_market_data(
            MarketDataPublisher::new(receiver(), public.local_addr().unwrap(), 1).unwrap(),
        )
        .with_private_data(
            PrivateDataPublisher::new(receiver(), private.local_addr().unwrap(), 1).unwrap(),
        );
    exchange(&mut server, &sender, resting_sell(1, 10));
    let Request::Place(mut bid) = resting_sell(1, 20).message else {
        unreachable!();
    };
    bid.side = Side::Buy;
    bid.account_id = 55;
    bid.price = 90 * engine::SCALE;
    exchange(
        &mut server,
        &sender,
        Frame {
            venue_id: 8,
            sequence: 1,
            message: Request::Place(bid),
        },
    );
    let amend = Frame {
        venue_id: 8,
        sequence: 2,
        message: Request::Amend(lightfin_protocol::AmendOrder {
            order_sequence: 20,
            account_id: 55,
            price: 100 * engine::SCALE,
            quantity: 2 * engine::SCALE,
            post_only: false,
            self_trade_prevention: true,
        }),
    };
    let receipt = exchange(&mut server, &sender, amend);
    let Response::Committed {
        wal_sequence,
        outcome,
    } = receipt.message
    else {
        panic!("expected committed amendment, got {receipt:?}");
    };
    assert_eq!(
        outcome,
        Outcome::Amended {
            order_sequence: 20,
            previous_quantity: engine::SCALE,
            filled_quantity: engine::SCALE,
            resting_quantity: engine::SCALE,
            priority_retained: false,
        }
    );
    assert_eq!(exchange(&mut server, &sender, amend), receipt);
    assert_eq!(server.engine().commit_sequence(), wal_sequence);

    let log = server.engine().committed_log();
    let cursor = Some(RecoveryCursor::after_record(wal_sequence - 1));
    let mut public_replay = Vec::new();
    replay_public_events(&log, cursor, |frame| {
        public_replay.push((frame.event_index, frame.event));
    })
    .unwrap();
    let mut private_replay = Vec::new();
    replay_private_events(&log, cursor, |frame| {
        private_replay.push((frame.event_index, frame.event_count, frame.event));
    })
    .unwrap();
    assert!(matches!(
        public_replay.as_slice(),
        [
            (
                0,
                MarketEvent::Trade {
                    maker_order_sequence: 10,
                    taker_order_sequence: 20,
                    ..
                }
            ),
            (
                1,
                MarketEvent::OrderAmended {
                    order_sequence: 20,
                    resting_quantity: engine::SCALE,
                    priority_retained: false,
                    ..
                }
            ),
        ]
    ));
    assert!(matches!(
        private_replay.as_slice(),
        [
            (0, 2, AccountEvent::VenueExecution { fill_index: 0, .. }),
            (
                1,
                2,
                AccountEvent::VenueOrderAmended {
                    order_sequence: 20,
                    command_sequence: 2,
                    account_id: 55,
                    filled_quantity: engine::SCALE,
                    resting_quantity: engine::SCALE,
                    ..
                }
            ),
        ]
    ));

    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN];
    let mut public_live = Vec::new();
    while public_live.len() < public_replay.len() {
        let len = public.recv(&mut bytes).unwrap();
        for frame in frames(&bytes[..len]) {
            let event = decode_event(frame.unwrap()).unwrap();
            if event.wal_sequence == wal_sequence {
                public_live.push((event.event_index, event.event));
            }
        }
    }
    let mut private_live = Vec::new();
    while private_live.len() < private_replay.len() {
        let len = private.recv(&mut bytes).unwrap();
        for frame in frames(&bytes[..len]) {
            let event = decode_private_event(frame.unwrap()).unwrap();
            if event.wal_sequence == wal_sequence {
                private_live.push((event.event_index, event.event_count, event.event));
            }
        }
    }
    assert_eq!(public_live, public_replay);
    assert_eq!(private_live, private_replay);

    drop(server);
    let mut restarted = self::server(dir.path());
    assert_eq!(exchange(&mut restarted, &sender, amend), receipt);
    let book = restarted
        .engine()
        .market_snapshot(engine::MarketId(1))
        .unwrap();
    assert!(book.asks.is_empty());
    assert_eq!(book.bids.len(), 1);
    assert_eq!(book.bids[0].price, 100 * engine::SCALE);
    assert_eq!(book.bids[0].quantity, engine::SCALE);
}

#[test]
fn commands_are_acknowledged_only_after_durability_and_gaps_are_not_applied() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let venue = venue();

    let first = exchange(&mut server, &venue, resting_sell(1, 1));
    let first_wal_sequence = match first.message {
        Response::Committed {
            wal_sequence,
            outcome: Outcome::Placed {
                resting_quantity, ..
            },
        } => {
            assert_eq!(resting_quantity, engine::SCALE);
            assert!(wal_sequence <= server.engine().commit_sequence());
            wal_sequence
        }
        response => panic!("unexpected response: {response:?}"),
    };

    let gap = exchange(&mut server, &venue, resting_sell(3, 3));
    assert_eq!(
        gap.message,
        Response::NotApplied {
            expected_sequence: 2
        }
    );

    let second = exchange(&mut server, &venue, resting_sell(2, 2));
    assert!(matches!(
        second.message,
        Response::Committed {
            outcome: Outcome::Placed { .. },
            ..
        }
    ));

    let duplicate = exchange(&mut server, &venue, resting_sell(1, 1));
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
fn recovered_engine_resumes_each_venues_expected_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let venue = venue();
    {
        let mut server = server(dir.path());
        assert!(matches!(
            exchange(&mut server, &venue, resting_sell(1, 1)).message,
            Response::Committed { .. }
        ));
    }

    let mut recovered = server(dir.path());
    let gap = exchange(&mut recovered, &venue, resting_sell(3, 3));
    assert_eq!(
        gap.message,
        Response::NotApplied {
            expected_sequence: 2
        }
    );
    assert!(matches!(
        exchange(&mut recovered, &venue, resting_sell(2, 2)).message,
        Response::Committed {
            outcome: Outcome::Placed { .. },
            ..
        }
    ));
}

#[test]
fn health_is_unsequenced_and_reports_the_durable_engine_head() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let venue = venue();

    // The initial binding record may still be crossing its first fsync. Poll
    // health until the engine becomes ready rather than baking disk timing
    // into the test.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let response = exchange(
            &mut server,
            &venue,
            Frame {
                venue_id: 0,
                sequence: 0,
                message: Request::Health,
            },
        );
        let Response::Health(health) = response.message else {
            panic!("unexpected response: {:?}", response.message);
        };
        if health.ready {
            assert!(!health.poisoned);
            assert!(health.committed_through >= health.applied_through);
            assert!(health.durable_through >= health.committed_through);
            break;
        }
        assert!(Instant::now() < deadline, "engine did not become ready");
    }
}

#[test]
fn zero_venue_and_sequence_are_refused_without_touching_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let venue = venue();

    let mut invalid = resting_sell(1, 1);
    invalid.venue_id = 0;
    assert_eq!(
        exchange(&mut server, &venue, invalid).message,
        Response::ProtocolError(ProtocolErrorCode::InvalidField)
    );
    assert_eq!(server.engine().state().open_order_count(), 0);
}

#[test]
fn gateway_source_and_permissions_are_checked_before_sequencing_and_redirects() {
    use GatewayPermission::{MarketAdministration, Trading};

    let dir = tempfile::tempdir().unwrap();
    let mut config = engine_config(dir.path());
    config.venue.gateways = [
        (7, "::ffff:127.0.0.1", Trading),
        (8, "127.0.0.1", MarketAdministration),
        (9, "127.0.0.2", Trading),
    ]
    .map(|(id, source, permission)| GatewayConfig {
        venue_id: VenueId(id),
        source_ips: vec![source.parse().unwrap()],
        permissions: vec![permission],
    })
    .into();
    let mut server = UdpServer::bind(
        "127.0.0.1:0",
        Engine::open(config).unwrap(),
        UdpServerConfig::default(),
    )
    .unwrap();
    let venue = venue();
    let order = resting_sell(1, 1);
    let unauthorized = Response::ProtocolError(ProtocolErrorCode::Unauthorized);
    for is_leader in [false, true] {
        server.set_leader(is_leader);
        for venue_id in [8, 9, 10] {
            let request = Frame {
                venue_id,
                sequence: 99,
                ..order
            };
            assert_eq!(exchange(&mut server, &venue, request).message, unauthorized);
            assert_eq!(server.engine().next_sequence(VenueId(venue_id)), 1);
        }
    }
    assert_eq!(server.counters().unauthorized_requests, 6);
    assert_eq!(server.counters().commands_submitted, 0);
    assert_eq!(server.counters().gaps_rejected, 0);

    let receipt = exchange(&mut server, &venue, order);
    assert!(matches!(
        receipt.message,
        Response::Committed {
            outcome: Outcome::Placed { .. },
            ..
        },
    ));
    assert_eq!(exchange(&mut server, &venue, order), receipt);

    drop(server);
    let mut config = engine_config(dir.path());
    config.venue.gateways.clear();
    let mut reopened = UdpServer::bind(
        "127.0.0.1:0",
        Engine::open(config).unwrap(),
        UdpServerConfig::default(),
    )
    .unwrap();
    assert_eq!(reopened.engine().next_sequence(VenueId(7)), 2);
    assert_eq!(exchange(&mut reopened, &venue, order).message, unauthorized);
}

#[test]
fn only_market_administration_can_publish_lifecycle_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = engine_config(dir.path());
    config.venue.gateways.push(GatewayConfig {
        venue_id: VenueId(9),
        source_ips: vec!["127.0.0.1".parse().unwrap()],
        permissions: vec![GatewayPermission::MarketAdministration],
    });
    let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
    receiver
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let publisher = MarketDataPublisher::new(
        UdpSocket::bind("127.0.0.1:0").unwrap(),
        receiver.local_addr().unwrap(),
        91,
    )
    .unwrap();
    let mut server = UdpServer::bind(
        "127.0.0.1:0",
        Engine::open(config).unwrap(),
        UdpServerConfig::default(),
    )
    .unwrap()
    .with_market_data(publisher);
    let sender = venue();
    let mut definition = MarketDefinition {
        market_id: 2,
        symbol: [0; 24],
        tick_size: 1_000_000,
        lot_size: 10_000,
        min_order_size: 10_000,
        max_order_quantity: 0,
        min_price: 0,
        max_price: 0,
        max_orders: 64,
        max_price_levels: 16,
    };
    definition.symbol[..7].copy_from_slice(b"BTC-EUR");
    let list = Request::ListMarket(definition);
    let pause = Request::SetMarketStatus {
        market_id: 2,
        status: MarketStatus::Paused,
    };
    let unauthorized = Response::ProtocolError(ProtocolErrorCode::Unauthorized);
    for message in [list, pause] {
        let request = Frame {
            venue_id: 7,
            sequence: 1,
            message,
        };
        assert_eq!(
            exchange(&mut server, &sender, request).message,
            unauthorized
        );
    }
    assert_eq!(server.engine().state().next_sequence(VenueId(7)), 1);
    let trade = Frame {
        venue_id: 9,
        ..resting_sell(1, 1)
    };
    assert_eq!(exchange(&mut server, &sender, trade).message, unauthorized);

    let mut frames_seen = Vec::new();
    for (number, (message, status, event)) in [
        (
            list,
            MarketStatus::Active,
            MarketEvent::MarketListed(definition),
        ),
        (
            pause,
            MarketStatus::Paused,
            MarketEvent::MarketStatusChanged {
                market_id: 2,
                status: MarketStatus::Paused,
            },
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let sequence = number as u64 + 1;
        let request = Frame {
            venue_id: 9,
            sequence,
            message,
        };
        let reply = exchange(&mut server, &sender, request);
        let Response::Committed {
            wal_sequence,
            outcome,
        } = reply.message
        else {
            panic!("{reply:?}");
        };
        assert_eq!(
            outcome,
            Outcome::MarketChanged {
                market_id: 2,
                status
            }
        );
        let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];
        let (len, _) = receiver.recv_from(&mut bytes).unwrap();
        assert_eq!(
            decode_event(&bytes[..len]).unwrap(),
            EventFrame {
                stream_epoch: 91,
                packet_sequence: sequence,
                wal_sequence,
                event_index: 0,
                event,
            }
        );
        // No second feed event or WAL record on a retry.
        assert_eq!(exchange(&mut server, &sender, request), reply);
        assert_eq!(server.engine().applied_through(), wal_sequence);
        frames_seen.push((wal_sequence, 0, event));
    }
    let mut replayed = Vec::new();
    replay_public_events(&server.engine().committed_log(), None, |event| {
        replayed.push((event.wal_sequence, event.event_index, event.event));
    })
    .unwrap();
    assert_eq!(replayed, frames_seen);
}

#[tokio::test]
async fn public_events_are_sequenced_and_sent_only_for_durable_market_changes() {
    let dir = tempfile::tempdir().unwrap();
    let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
    receiver.set_nonblocking(true).unwrap();
    let publisher_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let publisher =
        MarketDataPublisher::new(publisher_socket, receiver.local_addr().unwrap(), 91).unwrap();
    let mut server = server(dir.path()).with_market_data(publisher);
    let venue = venue();

    let mut bytes = [0; lightfin_protocol::MAX_DATAGRAM_LEN];

    let placed = exchange(&mut server, &venue, resting_sell(1, 10));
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
                order_venue_id: 7,
                order_sequence: 10,
                price: 100 * engine::SCALE,
                quantity: engine::SCALE,
            },
        }
    );

    let cancelled = exchange(
        &mut server,
        &venue,
        Frame {
            venue_id: 7,
            sequence: 2,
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
                order_venue_id: 7,
                order_sequence: 10,
                cancelled_quantity: engine::SCALE,
            },
        }
    );

    let mut replayed = Vec::new();
    let log = server.engine().committed_log();
    let replay = replay_public_events(&log, None, |event| replayed.push(event)).unwrap();
    assert_eq!(replay.events_visited, 2);
    assert_eq!(replayed[0].wal_sequence, placed_wal);
    assert_eq!(replayed[0].event_index, 0);
    assert_eq!(replayed[1].wal_sequence, cancelled_wal);

    let mut after_place = Vec::new();
    replay_public_events(
        &log,
        Some(RecoveryCursor {
            wal_sequence: placed_wal,
            event_index: 0,
        }),
        |event| after_place.push(event),
    )
    .unwrap();
    assert_eq!(after_place.len(), 1);
    assert_eq!(after_place[0].wal_sequence, cancelled_wal);

    let boundary = server.checkpoint().await.unwrap();
    assert_eq!(boundary, cancelled_wal);
    let expired_cursor = Some(RecoveryCursor::after_event(boundary, 0));
    assert!(matches!(
        replay_public_events(&log, expired_cursor, |_| panic!("replayed an expired cursor")),
        Err(lightfin_transport::ReplayError::CursorUnavailable { first_available, .. })
            if first_available == boundary + 1
    ));
    let placed = exchange(&mut server, &venue, resting_sell(3, 11));
    assert!(
        matches!(placed.message, Response::Committed { wal_sequence, .. } if wal_sequence == boundary + 1)
    );
    for cursor in [None, Some(RecoveryCursor::after_record(boundary))] {
        let result = replay_public_events(&log, cursor, |event| {
            assert_eq!(event.wal_sequence, boundary + 1);
        })
        .unwrap();
        assert_eq!(result.events_visited, 1);
    }
}

#[tokio::test]
async fn venue_cleared_execution_and_outcomes_survive_replay_and_restart() {
    use lightfin_protocol::{Disposition, RejectionCode};

    let dir = tempfile::tempdir().unwrap();
    let mut config = engine_config(dir.path());
    config.command_window = 2;
    config.venue.gateways.push(GatewayConfig {
        venue_id: VenueId(9),
        source_ips: vec!["127.0.0.1".parse().unwrap()],
        permissions: vec![GatewayPermission::MarketAdministration],
    });
    let private = UdpSocket::bind("127.0.0.1:0").unwrap();
    private
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let publisher = PrivateDataPublisher::new(
        UdpSocket::bind("127.0.0.1:0").unwrap(),
        private.local_addr().unwrap(),
        77,
    )
    .unwrap();
    let open = || {
        UdpServer::bind(
            "127.0.0.1:0",
            Engine::open(config.clone()).unwrap(),
            UdpServerConfig::default(),
        )
        .unwrap()
    };
    let mut server = open().with_private_data(publisher);
    let venue = venue();
    let mut symbol = [0; 24];
    symbol[..8].copy_from_slice(b"BTC-PERP");
    let market = MarketDefinition {
        market_id: 2,
        symbol,
        tick_size: 5,
        lot_size: 1,
        min_order_size: 1,
        max_order_quantity: 100,
        min_price: 5,
        max_price: 100,
        max_orders: 64,
        max_price_levels: 16,
    };
    let listing = Frame {
        venue_id: 9,
        sequence: 1,
        message: Request::ListMarket(market),
    };
    assert!(matches!(
        exchange(&mut server, &venue, listing).message,
        Response::Committed {
            outcome: Outcome::MarketChanged { .. },
            ..
        }
    ));

    let place = |venue_id, sequence, account_id, side, quantity| Frame {
        venue_id,
        sequence,
        message: Request::Place(PlaceOrder {
            order_sequence: sequence + 10,
            account_id,
            market_id: 2,
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::GoodTilCancelled,
            post_only: false,
            self_trade_prevention: true,
            price: 25,
            quantity,
        }),
    };
    let first_maker = place(7, 1, 44, Side::Sell, 2);
    let second_maker = place(7, 2, 44, Side::Sell, 5);
    let sweep = place(8, 1, 55, Side::Buy, 4);
    for maker in [first_maker, second_maker] {
        assert!(matches!(
            exchange(&mut server, &venue, maker).message,
            Response::Committed {
                outcome: Outcome::Placed {
                    disposition: Disposition::Resting,
                    ..
                },
                ..
            }
        ));
    }
    let reply = exchange(&mut server, &venue, sweep);
    let Response::Committed {
        wal_sequence: sweep_wal,
        outcome:
            Outcome::Placed {
                filled_quantity: 4,
                resting_quantity: 0,
                disposition: Disposition::Filled,
                ..
            },
    } = reply.message
    else {
        panic!("{reply:?}")
    };
    assert_eq!(exchange(&mut server, &venue, sweep), reply);

    let cancel = |sequence, account_id| Frame {
        venue_id: 7,
        sequence,
        message: Request::Cancel(lightfin_protocol::CancelOrder {
            order_sequence: 12,
            account_id,
        }),
    };
    let wrong_owner = cancel(3, 55);
    assert!(matches!(
        exchange(&mut server, &venue, wrong_owner).message,
        Response::Committed {
            outcome: Outcome::Rejected {
                reason: RejectionCode::NotOrderOwner,
                ..
            },
            ..
        }
    ));
    assert_eq!(
        exchange(&mut server, &venue, first_maker).message,
        Response::ProtocolError(ProtocolErrorCode::OutcomeExpired)
    );
    let snapshot = server.engine().account_snapshot(AccountId(44)).unwrap();
    assert_eq!(snapshot.open_orders.len(), 1);
    assert_eq!(snapshot.open_orders[0].order_id.sequence, 12);
    assert_eq!(snapshot.open_orders[0].quantity, 3);

    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN];
    let mut live = Vec::new();
    while live.len() < 6 {
        let len = private.recv(&mut bytes).unwrap();
        live.extend(frames(&bytes[..len]).map(|frame| {
            let event = decode_private_event(frame.unwrap()).unwrap();
            (
                event.wal_sequence,
                event.event_index,
                event.event_count,
                event.event,
            )
        }));
    }
    assert!(matches!(
        live[0].3,
        AccountEvent::VenueOrderPlaced {
            venue_id: 7,
            command_sequence: 1,
            order_sequence: 11,
            resting_quantity: 2,
            ..
        }
    ));
    let log = server.engine().committed_log();
    let mut public = Vec::new();
    replay_public_events(
        &log,
        Some(RecoveryCursor::after_record(sweep_wal - 1)),
        |event| public.push(event),
    )
    .unwrap();
    assert_eq!(public.len(), 2);
    for (i, trade) in public.iter().enumerate() {
        let (sequence, index, count, execution) = live[i + 2];
        assert_eq!((sequence, index, count), (sweep_wal, trade.event_index, 3));
        let AccountEvent::VenueExecution {
            fill_index,
            maker_order_sequence,
            quantity,
            maker_remaining_quantity,
            executed_at_millis,
            maker_account_id: 44,
            taker_account_id: 55,
            maker_venue_id: 7,
            taker_venue_id: 8,
            taker_order_sequence: 11,
            market_id: 2,
            aggressor_side: Side::Buy,
            price: 25,
        } = execution
        else {
            panic!("{execution:?}")
        };
        assert_eq!(fill_index, index);
        assert_eq!(
            (maker_order_sequence, quantity, maker_remaining_quantity),
            (11 + i as u64, 2, 3 * i as u64)
        );
        assert!(matches!(trade.event, MarketEvent::Trade {
            maker_order_sequence: maker, quantity: filled, maker_remaining_quantity: remaining, executed_at_millis: timestamp, ..
        } if (maker, filled, remaining, timestamp) == (maker_order_sequence, quantity, maker_remaining_quantity, executed_at_millis)));
    }
    assert!(matches!(
        live[4],
        (
            _,
            2,
            3,
            AccountEvent::VenueOrderPlaced {
                venue_id: 8,
                command_sequence: 1,
                filled_quantity: 4,
                resting_quantity: 0,
                ..
            }
        )
    ));
    assert!(matches!(
        live[5],
        (
            _,
            0,
            1,
            AccountEvent::CommandRejected {
                venue_id: 7,
                command_sequence: 3,
                reason: RejectionCode::NotOrderOwner,
                ..
            }
        )
    ));

    drop(server);
    let mut server = open();
    let mut replayed = Vec::new();
    replay_private_events(&server.engine().committed_log(), None, |event| {
        replayed.push((
            event.wal_sequence,
            event.event_index,
            event.event_count,
            event.event,
        ));
    })
    .unwrap();
    assert_eq!(replayed, live);
    assert_eq!(
        server.engine().account_snapshot(AccountId(44)).unwrap(),
        snapshot
    );
    assert_eq!(server.checkpoint().await.unwrap(), snapshot.wal_sequence);
    drop(server);

    let mut server = open();
    assert_eq!(
        server.engine().account_snapshot(AccountId(44)).unwrap(),
        snapshot
    );
    assert_eq!(exchange(&mut server, &venue, sweep), reply);
    let cancel = cancel(4, 44);
    let response = exchange(&mut server, &venue, cancel);
    assert_eq!(exchange(&mut server, &venue, cancel), response);
    assert_eq!(
        response.message,
        Response::Committed {
            wal_sequence: snapshot.wal_sequence + 1,
            outcome: Outcome::Cancelled {
                order_sequence: 12,
                cancelled_quantity: 3
            },
        }
    );
    let mut replayed = Vec::new();
    replay_private_events(
        &server.engine().committed_log(),
        Some(RecoveryCursor::after_record(snapshot.wal_sequence)),
        |event| replayed.push(event.event),
    )
    .unwrap();
    assert_eq!(
        replayed,
        [AccountEvent::VenueOrderCancelled {
            venue_id: 7,
            command_sequence: 4,
            order_venue_id: 7,
            order_sequence: 12,
            account_id: 44,
            market_id: 2,
            cancelled_quantity: 3,
        }]
    );
    assert!(
        server
            .engine()
            .account_snapshot(AccountId(44))
            .unwrap()
            .open_orders
            .is_empty()
    );
}

#[test]
fn a_non_leader_redirects_commands_and_answers_health() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = server(dir.path());
    let venue = venue();

    // Demote, advertising where the leader is.
    let leader_addr: SocketAddr = "127.0.0.1:19011".parse().unwrap();
    server.set_leadership(false, 7, 2, Some(leader_addr));
    assert!(!server.is_leader());

    // A command to a non-leader is redirected, not served; engine state is
    // untouched.
    let redirect = exchange(&mut server, &venue, resting_sell(1, 1));
    assert_eq!(
        redirect.message,
        Response::NotLeader {
            term: 7,
            leader: Some(leader_addr),
        }
    );

    // Health is still answered by a non-leader, reporting the leader so a
    // gateway can rediscover it.
    let health = exchange(
        &mut server,
        &venue,
        Frame {
            venue_id: 7,
            sequence: 0,
            message: Request::Health,
        },
    );
    match health.message {
        Response::Health(health) => {
            assert!(!health.is_leader);
            assert_eq!(health.term, 7);
            assert_eq!(health.leader_id, 2);
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // Promote: the venue's retry (same venue_id, sequence) is served and
    // committed as a fresh command.
    server.set_leadership(true, 8, 1, None);
    assert!(server.is_leader());
    let served = exchange(&mut server, &venue, resting_sell(1, 1));
    assert!(matches!(
        served.message,
        Response::Committed {
            outcome: Outcome::Placed { .. },
            ..
        }
    ));
}
