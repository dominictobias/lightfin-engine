use std::io::{self, ErrorKind};
use std::net::{SocketAddr, UdpSocket};
use std::ops::Range;
use std::thread;
use std::time::{Duration, Instant};

use crate::wire::{
    EngineHealth, Frame, MAX_COMMAND_DATAGRAM_LEN, MAX_PACKED_DATAGRAM_LEN, MarketStatus, Outcome,
    ProtocolErrorCode, Request, Response, decode_request, decode_response, encode_request, frames,
};
use crate::{Error, MAX_BATCH};

const MAX_ATTEMPTS: usize = 6;
const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const UNAVAILABLE_BACKOFF: Duration = Duration::from_millis(5);

/// A response paired with its gateway ID and command sequence.
pub type Reply = Frame<Response>;

/// Connected UDP command session with one in-flight exchange at a time.
///
/// The client remembers the last engine endpoint used. Construct one session
/// per command worker and keep a single durable sequencer per venue ID.
pub struct Client {
    nodes: Vec<SocketAddr>,
    current: usize,
    peer: SocketAddr,
    socket: UdpSocket,
    pending: Vec<Pending>,
    health_id: u64,
}

impl Client {
    /// Opens a UDP session. Provide endpoints from one deployment.
    /// Use [Self::health] to check whether an engine responds.
    pub fn connect(nodes: &[SocketAddr]) -> Result<Self, Error> {
        if let Some(&node) = nodes.iter().find(|node| !valid_endpoint(**node)) {
            return Err(Error::InvalidEndpoint(node));
        }
        let mut last = Error::NoEndpoints;
        for (current, &peer) in nodes.iter().enumerate() {
            match connect(peer) {
                Ok(socket) => {
                    return Ok(Self {
                        nodes: nodes.to_vec(),
                        current,
                        peer,
                        socket,
                        pending: Vec::new(),
                        health_id: 0,
                    });
                }
                Err(error) => last = error.into(),
            }
        }
        Err(last)
    }

    /// Exchanges presequenced SBE commands and returns committed replies in
    /// request order. Keep the original bytes until the outcomes are durable
    /// locally. An error may leave some or all of the batch committed.
    pub fn exchange(&mut self, bytes: &[u8], timeout: Duration) -> Result<Vec<Reply>, Error> {
        let mut replies = Vec::new();
        self.exchange_into(bytes, timeout, &mut replies)?;
        Ok(replies)
    }

    /// Like [`Self::exchange`], with caller-owned reply storage for reuse.
    /// Leaves `replies` unchanged on failure.
    pub fn exchange_into(
        &mut self,
        bytes: &[u8],
        timeout: Duration,
        replies: &mut Vec<Reply>,
    ) -> Result<(), Error> {
        self.run(bytes, timeout, false)?;
        replies.clear();
        replies.extend(self.pending.iter().filter_map(|item| item.reply));
        Ok(())
    }

    /// Probes the current endpoint. Followers also answer health requests.
    /// An unreachable endpoint is retried using the configured peers.
    pub fn health(&mut self, timeout: Duration) -> Result<EngineHealth, Error> {
        self.health_id = self.health_id.wrapping_add(1);
        let mut bytes = [0; MAX_COMMAND_DATAGRAM_LEN];
        let len = encode_request(
            &Frame {
                venue_id: 0,
                sequence: self.health_id,
                message: Request::Health,
            },
            &mut bytes,
        )?;
        self.run(&bytes[..len], timeout, true)?;
        match self.pending[0].reply {
            Some(Frame {
                message: Response::Health(health),
                ..
            }) => Ok(health),
            _ => unreachable!("only a health response completes a health request"),
        }
    }

    fn run(&mut self, bytes: &[u8], timeout: Duration, health: bool) -> Result<(), Error> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::InvalidTimeout)?;
        let identity = prepare(&mut self.pending, bytes, health)?;
        let mut unanswered = self.pending.len();
        let mut previous_redirect = false;
        let mut retried_unavailable = false;
        let mut target = self.peer;
        for attempt in 1..=MAX_ATTEMPTS {
            remaining(deadline)?;
            let result = self.switch_peer(target).and_then(|()| {
                exchange_attempt(
                    &self.socket,
                    bytes,
                    identity,
                    &mut self.pending,
                    &mut unanswered,
                    deadline.min(Instant::now() + ATTEMPT_TIMEOUT),
                )
            });
            let error = match result {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            if attempt == MAX_ATTEMPTS {
                return Err(error);
            }

            match error {
                Error::NotLeader {
                    leader: Some(leader),
                    ..
                } if !previous_redirect && leader != self.peer && valid_endpoint(leader) => {
                    target = leader;
                    previous_redirect = true;
                    continue;
                }
                Error::Refused {
                    code: ProtocolErrorCode::EngineUnavailable,
                    ..
                } => {
                    thread::sleep(remaining(deadline)?.min(UNAVAILABLE_BACKOFF));
                    if !retried_unavailable {
                        retried_unavailable = true;
                        continue;
                    }
                }
                Error::Io(_) | Error::Timeout | Error::NotLeader { .. } => {}
                _ => return Err(error),
            }

            previous_redirect = false;
            retried_unavailable = false;
            self.current = (self.current + 1) % self.nodes.len();
            target = self.nodes[self.current];
        }
        unreachable!("the final attempt returns a result")
    }

    fn switch_peer(&mut self, peer: SocketAddr) -> Result<(), Error> {
        if peer != self.peer {
            self.socket = connect(peer)?;
            self.peer = peer;
            if let Some(index) = self.nodes.iter().position(|&node| node == peer) {
                self.current = index;
            }
        }
        Ok(())
    }
}

fn valid_endpoint(peer: SocketAddr) -> bool {
    peer.port() != 0 && !peer.ip().is_unspecified() && !peer.ip().is_multicast()
}

fn connect(peer: SocketAddr) -> io::Result<UdpSocket> {
    let bind = if peer.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let socket = UdpSocket::bind(bind)?;
    socket.connect(peer)?;
    Ok(socket)
}

#[derive(Clone, Copy)]
struct Identity {
    venue_id: u32,
    first: u64,
}

struct Pending {
    bytes: Range<usize>,
    expected: Expected,
    reply: Option<Reply>,
}

enum Expected {
    Place(u64),
    Cancel(u64),
    Amend(u64),
    Market(u16, MarketStatus),
    Health,
}

impl Expected {
    fn matches(&self, response: Response) -> bool {
        let outcome = match response {
            Response::Committed {
                wal_sequence,
                outcome,
            } if wal_sequence != 0 => outcome,
            Response::Health(_) => return matches!(self, Self::Health),
            _ => return false,
        };
        match (self, outcome) {
            (Self::Health, _) => false,
            (_, Outcome::Rejected { .. }) => true,
            (Self::Place(id), Outcome::Placed { order_sequence, .. })
            | (Self::Cancel(id), Outcome::Cancelled { order_sequence, .. })
            | (Self::Amend(id), Outcome::Amended { order_sequence, .. }) => *id == order_sequence,
            (Self::Market(id, expected), Outcome::MarketChanged { market_id, status }) => {
                *id == market_id && *expected == status
            }
            _ => false,
        }
    }
}

fn prepare(pending: &mut Vec<Pending>, bytes: &[u8], health: bool) -> Result<Identity, Error> {
    pending.clear();
    let mut identity = None;
    let mut start = 0;
    for bytes in frames(bytes) {
        let bytes = bytes?;
        let frame = decode_request(bytes)?;
        let id = identity.get_or_insert(Identity {
            venue_id: frame.venue_id,
            first: frame.sequence,
        });
        if pending.len() == MAX_BATCH {
            return Err(Error::InvalidBatch("too many commands"));
        }
        if health {
            debug_assert!(frame.message == Request::Health && pending.is_empty());
        } else if frame.venue_id == 0 || frame.sequence == 0 || frame.sequence == u64::MAX {
            return Err(Error::InvalidBatch("invalid venue ID or command sequence"));
        }

        if frame.venue_id != id.venue_id
            || id.first.checked_add(pending.len() as u64) != Some(frame.sequence)
        {
            return Err(Error::InvalidBatch(
                "commands must be consecutive for one venue",
            ));
        }
        let expected = match frame.message {
            Request::Place(order) => Expected::Place(order.order_sequence),
            Request::Cancel(order) => Expected::Cancel(order.order_sequence),
            Request::Amend(order) => Expected::Amend(order.order_sequence),
            Request::ListMarket(definition) => {
                Expected::Market(definition.market_id, MarketStatus::Active)
            }
            Request::SetMarketStatus { market_id, status } => Expected::Market(market_id, status),
            Request::Health if health => Expected::Health,
            Request::Health => {
                return Err(Error::InvalidBatch(
                    "use Client::health for health requests",
                ));
            }
        };
        let end = start + bytes.len();
        pending.push(Pending {
            bytes: start..end,
            expected,
            reply: None,
        });
        start = end;
    }
    identity.ok_or(Error::InvalidBatch("empty batch"))
}

fn exchange_attempt(
    socket: &UdpSocket,
    bytes: &[u8],
    identity: Identity,
    pending: &mut [Pending],
    unanswered: &mut usize,
    deadline: Instant,
) -> Result<(), Error> {
    if *unanswered == pending.len() {
        send_contiguous(socket, bytes, pending, deadline)?;
    } else {
        resend_unanswered(socket, bytes, pending, deadline)?;
    }
    let mut packet = [0; MAX_PACKED_DATAGRAM_LEN + 1];
    while *unanswered > 0 {
        socket.set_read_timeout(Some(remaining(deadline)?))?;
        let n = match socket.recv(&mut packet) {
            Ok(n) => n,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
                return Err(Error::Timeout);
            }
            Err(error) => return Err(error.into()),
        };
        if n > MAX_PACKED_DATAGRAM_LEN {
            continue;
        }
        let mut retry = None;
        for frame in frames(&packet[..n]) {
            let Ok(frame) = frame else { break };
            let Ok(reply) = decode_response(frame) else {
                continue;
            };
            if reply.venue_id != identity.venue_id {
                continue;
            }
            let Some(index) = reply
                .sequence
                .checked_sub(identity.first)
                .and_then(|index| usize::try_from(index).ok())
            else {
                continue;
            };
            let Some(item) = pending.get_mut(index) else {
                continue;
            };
            if item.reply.is_some() {
                continue;
            }
            match reply.message {
                Response::NotLeader { term, leader } => {
                    retry = Some(Error::NotLeader { term, leader });
                }
                Response::NotApplied { expected_sequence }
                    if expected_sequence < identity.first =>
                {
                    return Err(Error::SequenceGap {
                        expected: expected_sequence,
                    });
                }
                Response::ProtocolError(code) => {
                    let error = Error::Refused {
                        sequence: reply.sequence,
                        code,
                    };
                    if code != ProtocolErrorCode::EngineUnavailable {
                        return Err(error);
                    }
                    retry.get_or_insert(error);
                }
                response if item.expected.matches(response) => {
                    item.reply = Some(reply);
                    *unanswered -= 1;
                }
                _ => {}
            }
        }
        if *unanswered > 0
            && let Some(error) = retry
        {
            return Err(error);
        }
    }
    Ok(())
}

fn send_contiguous(
    socket: &UdpSocket,
    bytes: &[u8],
    pending: &[Pending],
    deadline: Instant,
) -> Result<(), Error> {
    let mut start = 0;
    for item in pending {
        if item.bytes.end - start > MAX_PACKED_DATAGRAM_LEN {
            send(socket, &bytes[start..item.bytes.start], deadline)?;
            start = item.bytes.start;
        }
    }
    send(socket, &bytes[start..], deadline)
}

fn resend_unanswered(
    socket: &UdpSocket,
    bytes: &[u8],
    pending: &[Pending],
    deadline: Instant,
) -> Result<(), Error> {
    // Once acknowledgements leave holes, repack only the unanswered frames.
    let mut packet = [0; MAX_PACKED_DATAGRAM_LEN];
    let mut len = 0;
    for item in pending.iter().filter(|item| item.reply.is_none()) {
        let frame = &bytes[item.bytes.clone()];
        if len + frame.len() > packet.len() {
            send(socket, &packet[..len], deadline)?;
            len = 0;
        }
        packet[len..len + frame.len()].copy_from_slice(frame);
        len += frame.len();
    }
    send(socket, &packet[..len], deadline)
}

fn send(socket: &UdpSocket, packet: &[u8], deadline: Instant) -> Result<(), Error> {
    loop {
        socket.set_write_timeout(Some(remaining(deadline)?))?;
        match socket.send(packet) {
            Ok(n) if n == packet.len() => return Ok(()),
            Ok(_) => return Err(io::Error::new(ErrorKind::WriteZero, "short UDP send").into()),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
                return Err(Error::Timeout);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn remaining(deadline: Instant) -> Result<Duration, Error> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(left)
    }
}
