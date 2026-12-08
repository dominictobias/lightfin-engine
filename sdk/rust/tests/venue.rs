use std::net::{SocketAddr, UdpSocket};
use std::thread;
use std::time::Duration;

use lightfin_venue_sdk::wire::*;
use lightfin_venue_sdk::{Batch, Client, Discontinuity, Error, MAX_BATCH, MarketFeed, PrivateFeed};

const TIMEOUT: Duration = Duration::from_secs(3);

fn socket() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    socket
}

fn receive(socket: &UdpSocket) -> (Vec<u8>, SocketAddr) {
    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN + 1];
    let (len, source) = socket.recv_from(&mut bytes).unwrap();
    assert!(len <= MAX_PACKED_DATAGRAM_LEN);
    (bytes[..len].to_vec(), source)
}

fn respond(socket: &UdpSocket, destination: SocketAddr, responses: &[Frame<Response>]) {
    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN];
    let mut len = 0;
    for reply in responses {
        len += encode_response(reply, &mut bytes[len..]).unwrap();
    }
    socket.send_to(&bytes[..len], destination).unwrap();
}

fn cancel(order_sequence: u64) -> Request {
    Request::Cancel(CancelOrder {
        order_sequence,
        account_id: 17,
    })
}

fn cancelled(venue_id: u32, sequence: u64, order_sequence: u64) -> Frame<Response> {
    Frame {
        venue_id,
        sequence,
        message: Response::Committed {
            wal_sequence: 100 + sequence,
            outcome: Outcome::Cancelled {
                order_sequence,
                cancelled_quantity: 31,
            },
        },
    }
}

#[test]
fn redirects_and_resends_only_missing_original_frames() {
    let follower = socket();
    let leader = socket();
    let leader_addr = leader.local_addr().unwrap();
    let mut client = Client::connect(&[follower.local_addr().unwrap()]).unwrap();
    let mut batch = Batch::new(7, 9);
    batch.push(cancel(42)).unwrap();
    batch.push(cancel(43)).unwrap();
    batch.push(cancel(44)).unwrap();
    let original = batch.as_bytes().to_vec();
    let expected = [
        cancelled(7, 9, 42),
        cancelled(7, 10, 43),
        cancelled(7, 11, 44),
    ];

    let server = thread::spawn(move || {
        let (data, from) = receive(&follower);
        assert_eq!(data, original);
        let [first, second, third] = frames(&data)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .try_into()
            .unwrap();
        respond(
            &follower,
            from,
            &[
                cancelled(7, 9, 999), // Wrong order identity.
                cancelled(8, 9, 42),  // Wrong venue identity.
                expected[1],
                expected[1], // Duplicate.
                Frame {
                    venue_id: 7,
                    sequence: 9,
                    message: Response::NotLeader {
                        term: 2,
                        leader: Some(leader_addr),
                    },
                },
            ],
        );
        let mut replayed = Vec::new();
        while replayed.len() < first.len() + third.len() {
            let (data, from) = receive(&leader);
            for bytes in frames(&data) {
                let bytes = bytes.unwrap();
                assert_ne!(bytes, second);
                replayed.extend_from_slice(bytes);
            }
            respond(&leader, from, &[expected[2], expected[0]]);
        }
        assert_eq!(replayed, [first, third].concat());
    });

    assert_eq!(
        client.exchange(batch.as_bytes(), TIMEOUT).unwrap(),
        expected
    );
    server.join().unwrap();
}

#[test]
fn packs_mtu_sized_datagrams_and_orders_replies() {
    let server = socket();
    let mut client = Client::connect(&[server.local_addr().unwrap()]).unwrap();
    let mut batch = Batch::new(7, 1);
    for sequence in 1..=100 {
        batch.push(cancel(sequence)).unwrap();
    }
    let engine = thread::spawn(move || {
        let mut count = 0;
        while count < 100 {
            let (bytes, from) = receive(&server);
            let mut replies: Vec<_> = frames(&bytes)
                .map(|bytes| {
                    let req = decode_request(bytes.unwrap()).unwrap();
                    count += 1;
                    assert_eq!(req.sequence, count);
                    assert_eq!(req.message, cancel(count));
                    cancelled(7, count, count)
                })
                .collect();
            // Response frames are longer than cancel requests.
            replies.reverse();
            for group in replies.chunks(20) {
                respond(&server, from, group);
            }
        }
    });
    let replies = client.exchange(batch.as_bytes(), TIMEOUT).unwrap();
    assert!(replies.iter().map(|r| r.sequence).eq(1..=100));
    engine.join().unwrap();
}

#[test]
fn health_and_noncommitted_responses_are_distinct() {
    let server = socket();
    let mut client = Client::connect(&[server.local_addr().unwrap()]).unwrap();
    let health = EngineHealth {
        ready: true,
        poisoned: false,
        is_leader: false,
        poisoned_sequence: 0,
        applied_through: 101,
        committed_through: 101,
        durable_through: 101,
        wal_write_failures: 0,
        wal_queue_rejections: 0,
        wal_flushes: 1,
        term: 2,
        leader_id: 2,
    };
    let engine = thread::spawn(move || {
        let (bytes, from) = receive(&server);
        let request = decode_request(&bytes).unwrap();
        assert_eq!((request.venue_id, request.message), (0, Request::Health));
        respond(
            &server,
            from,
            &[Frame {
                venue_id: 0,
                sequence: request.sequence,
                message: Response::Health(health),
            }],
        );
        for message in [
            Response::NotApplied {
                expected_sequence: 1,
            },
            Response::ProtocolError(ProtocolErrorCode::Unauthorized),
        ] {
            let (bytes, from) = receive(&server);
            let request = decode_request(&bytes).unwrap();
            respond(
                &server,
                from,
                &[Frame {
                    venue_id: request.venue_id,
                    sequence: request.sequence,
                    message,
                }],
            );
        }
    });
    assert_eq!(client.health(TIMEOUT).unwrap(), health);
    let mut batch = Batch::new(7, 2);
    batch.push(cancel(1)).unwrap();
    assert!(matches!(
        client.exchange(batch.as_bytes(), TIMEOUT),
        Err(Error::SequenceGap { expected: 1 })
    ));
    assert!(matches!(
        client.exchange(batch.as_bytes(), TIMEOUT),
        Err(Error::Refused {
            sequence: 2,
            code: ProtocolErrorCode::Unauthorized
        })
    ));
    engine.join().unwrap();
}

#[test]
fn validates_the_full_batch_before_sending() {
    let server = socket();
    let mut client = Client::connect(&[server.local_addr().unwrap()]).unwrap();
    let mut batch = Batch::new(7, u64::MAX - 1);
    batch.push(cancel(1)).unwrap();
    assert!(batch.push(cancel(2)).is_err());
    assert_eq!(frames(batch.as_bytes()).count(), 1);
    batch.reset(1);
    assert!(batch.push(Request::Health).is_err());
    for sequence in 1..=MAX_BATCH {
        batch.push(cancel(sequence as u64)).unwrap();
    }
    assert!(batch.push(cancel(1)).is_err());
    let mut extra = Batch::new(8, 1);
    extra.push(cancel(1)).unwrap();
    let mut malformed = batch.as_bytes().to_vec();
    malformed.extend_from_slice(extra.as_bytes());
    assert!(matches!(
        client.exchange(&malformed, TIMEOUT),
        Err(Error::InvalidBatch(_))
    ));
    server.set_nonblocking(true).unwrap();
    assert_eq!(
        server.recv_from(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn market_feed_drains_packed_frames_and_reports_discontinuities() {
    let mut feed = MarketFeed::from_socket(socket());
    let publisher = socket();
    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN];
    let mut len = 0;
    for (epoch, sequence) in [(10, 4), (10, 4), (10, 6), (11, 1)] {
        len += encode_event(
            &EventFrame {
                stream_epoch: epoch,
                packet_sequence: sequence,
                wal_sequence: 23,
                event_index: 0,
                event: MarketEvent::OrderCancelled {
                    market_id: 1,
                    order_venue_id: 7,
                    order_sequence: 9,
                    cancelled_quantity: 21,
                },
            },
            &mut bytes[len..],
        )
        .unwrap();
    }
    publisher
        .send_to(&bytes[..len], feed.local_addr().unwrap())
        .unwrap();
    let (event, gap) = feed.read().unwrap();
    assert_eq!((event.packet_sequence, gap), (4, None));
    let (event, gap) = feed.read().unwrap();
    assert_eq!(
        (event.packet_sequence, gap),
        (
            6,
            Some(Discontinuity::Gap {
                expected: 5,
                received: 6
            })
        )
    );
    let (event, gap) = feed.read().unwrap();
    assert_eq!(
        (event.packet_sequence, gap),
        (
            1,
            Some(Discontinuity::EpochChanged {
                previous: 10,
                current: 11
            })
        )
    );
}

#[test]
fn private_feed_preserves_complete_record_coordinates() {
    let mut feed = PrivateFeed::from_socket(socket());
    let publisher = socket();
    let mut bytes = [0; MAX_PACKED_DATAGRAM_LEN + 1];
    let destination = feed.local_addr().unwrap();
    publisher.send_to(&bytes, destination).unwrap();
    assert!(matches!(
        feed.read(),
        Err(Error::Codec(CodecError::InvalidLength))
    ));

    let mut len = 0;
    for index in 0..2 {
        len += encode_private_event(
            &PrivateEventFrame {
                stream_epoch: 2,
                packet_sequence: 8 + u64::from(index),
                wal_sequence: 151,
                event_index: index,
                event_count: 2,
                event: AccountEvent::CommandRejected {
                    venue_id: 7,
                    command_sequence: 19,
                    reason: RejectionCode::UnknownMarket,
                    detail: 4,
                },
            },
            &mut bytes[len..],
        )
        .unwrap();
    }
    publisher.send_to(&bytes[..len], destination).unwrap();
    for index in 0..2 {
        let (event, gap) = feed.read().unwrap();
        assert_eq!(
            (
                event.wal_sequence,
                event.event_index,
                event.event_count,
                gap
            ),
            (151, index, 2, None)
        );
    }
}

#[cfg(feature = "outbox")]
#[test]
fn outbox_replays_original_bytes_and_keeps_receipts_after_reopen() {
    use lightfin_venue_sdk::outbox::{Error as OutboxError, Outbox};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("venue.sqlite");
    let server = socket();
    let mut client = Client::connect(&[server.local_addr().unwrap()]).unwrap();
    let mut outbox = Outbox::open(&path).unwrap();
    let order = [cancel(42), cancel(43)];
    let first_reply = cancelled(7, 1, 42);
    let second_reply = Frame {
        venue_id: 7,
        sequence: 2,
        message: Response::Committed {
            wal_sequence: 102,
            outcome: Outcome::Rejected {
                reason: RejectionCode::OrderNotFound,
                detail: 0,
            },
        },
    };
    let short_timeout = Duration::from_millis(100);
    assert!(matches!(
        outbox.submit(&mut client, 7, "original", &order, short_timeout),
        Err(OutboxError::Sdk(Error::Timeout))
    ));
    let (original, _) = receive(&server); // Engine received the commands before the client timed out.
    drop(outbox);

    let mut outbox = Outbox::open(&path).unwrap();
    assert!(matches!(
        outbox.submit(&mut client, 7, "other", &[cancel(44)], TIMEOUT),
        Err(OutboxError::PendingOperation { key }) if key == "original"
    ));
    assert!(matches!(
        outbox.submit(&mut client, 7, "original", &[cancel(44)], TIMEOUT),
        Err(OutboxError::OperationConflict)
    ));

    let engine = thread::spawn(move || {
        let (retry, from) = receive(&server);
        assert_eq!(retry, original);
        respond(&server, from, &[second_reply, first_reply]);
        let (next, from) = receive(&server);
        let next = decode_request(&next).unwrap();
        assert_eq!(
            (next.venue_id, next.sequence, next.message),
            (7, 3, cancel(44))
        );
        respond(&server, from, &[cancelled(7, 3, 44)]);
    });
    let (key, receipts) = outbox.recover(&mut client, 7, TIMEOUT).unwrap().unwrap();
    assert_eq!(key, "original");
    assert_eq!(receipts, [first_reply, second_reply]);
    drop(outbox);

    let mut outbox = Outbox::open(&path).unwrap();
    assert!(outbox.recover(&mut client, 7, TIMEOUT).unwrap().is_none());
    assert_eq!(
        outbox
            .submit(&mut client, 7, "original", &order, TIMEOUT)
            .unwrap(),
        receipts
    );
    let next = outbox
        .submit(&mut client, 7, "other", &[cancel(44)], TIMEOUT)
        .unwrap();
    assert_eq!(next, [cancelled(7, 3, 44)]);
    engine.join().unwrap();
}

#[cfg(feature = "outbox")]
#[test]
fn a_late_duplicate_receipt_cannot_rewind_the_outbox_cursor() {
    use lightfin_venue_sdk::outbox::Outbox;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("venue.sqlite");
    let server = socket();
    let address = server.local_addr().unwrap();
    let submit = |path: std::path::PathBuf| {
        thread::spawn(move || {
            let mut outbox = Outbox::open(path).unwrap();
            let mut client = Client::connect(&[address]).unwrap();
            outbox
                .submit(&mut client, 7, "same operation", &[cancel(42)], TIMEOUT)
                .unwrap()
        })
    };

    let first = submit(path.clone());
    let (original, first_from) = receive(&server);
    let duplicate = submit(path.clone());
    let (retry, duplicate_from) = receive(&server);
    assert_eq!(original, retry);
    let first_reply = cancelled(7, 1, 42);
    respond(&server, first_from, &[first_reply]);
    assert_eq!(first.join().unwrap(), [first_reply]);

    let later = thread::spawn(move || {
        let mut outbox = Outbox::open(path).unwrap();
        let mut client = Client::connect(&[address]).unwrap();
        outbox
            .submit(&mut client, 7, "later operation", &[cancel(43)], TIMEOUT)
            .unwrap();
        (outbox, client)
    });
    let (data, from) = receive(&server);
    assert_eq!(decode_request(&data).unwrap().sequence, 2);
    respond(&server, from, &[cancelled(7, 2, 43)]);
    let (mut outbox, mut client) = later.join().unwrap();

    respond(&server, duplicate_from, &[first_reply]);
    assert_eq!(duplicate.join().unwrap(), [first_reply]);

    let engine = thread::spawn(move || {
        let (data, from) = receive(&server);
        assert_eq!(decode_request(&data).unwrap().sequence, 3);
        respond(&server, from, &[cancelled(7, 3, 44)]);
    });
    assert_eq!(
        outbox
            .submit(&mut client, 7, "next operation", &[cancel(44)], TIMEOUT)
            .unwrap(),
        [cancelled(7, 3, 44)]
    );
    engine.join().unwrap();
}
