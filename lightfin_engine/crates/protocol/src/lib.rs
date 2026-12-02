//! Fixed-layout wire protocol between a trusted venue gateway and Lightfin.
//!
//! The protocol deliberately does less than a general messaging stack:
//!
//! - the venue assigns each gateway a stable `venue_id`;
//! - command sequences begin at one and increase monotonically per venue;
//! - a datagram carries one or more complete messages packed back to back,
//!   and a message never spans datagrams;
//! - authentication, authorization, encryption, and public API concerns stay
//!   in the venue gateway;
//! - a venue retransmits when Lightfin reports the next expected sequence;
//! - a business outcome is not sent until its engine record is durable.
//!
//! Every field is little-endian and decoded directly from a caller-owned
//! buffer. Encoding and decoding do not allocate.
//!
//! The fixed-layout approach follows the same low-latency design principles
//! as [FIX Simple Binary Encoding](https://fixprotocol.io/fix-simple-binary-encoding/),
//! while keeping Lightfin's trusted internal protocol limited to its exact
//! command and event vocabulary.

use core::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

pub const MAGIC: [u8; 4] = *b"LTFN";
pub const VERSION: u16 = 2;
pub const HEADER_LEN: usize = 24;
/// Commands, responses, and public market-data frames retain the original
/// compact bound used by hot ingress and pending-response arenas.
pub const MAX_COMMAND_DATAGRAM_LEN: usize = 128;
/// Largest command, response, public event, or private account event. Every
/// frame remains far below a normal Ethernet MTU.
pub const MAX_DATAGRAM_LEN: usize = 192;
/// Largest command-plane datagram: frames packed back to back. It fits a
/// 1500-byte Ethernet MTU after IPv6 and UDP headers, with headroom for
/// encapsulation, so a packed datagram is never IP-fragmented.
pub const MAX_PACKED_DATAGRAM_LEN: usize = 1400;

const PLACE: u16 = 1;
const CANCEL: u16 = 2;
const DEPOSIT: u16 = 3;
const WITHDRAW: u16 = 4;
const HEALTH_REQUEST: u16 = 5;
const BALANCE_REQUEST: u16 = 6;
const TRADE_EVENT: u16 = 0x4001;
const ORDER_RESTED_EVENT: u16 = 0x4002;
const ORDER_CANCELLED_EVENT: u16 = 0x4003;
const ACCOUNT_RESERVED_EVENT: u16 = 0x5001;
const ACCOUNT_RELEASED_EVENT: u16 = 0x5002;
const ACCOUNT_FILL_EVENT: u16 = 0x5003;
const ACCOUNT_FUNDING_EVENT: u16 = 0x5004;
const COMMITTED: u16 = 0x8001;
const NOT_APPLIED: u16 = 0x8002;
const HEALTH_RESPONSE: u16 = 0x8003;
const BALANCE_RESPONSE: u16 = 0x8004;
const NOT_LEADER: u16 = 0x8005;
const PROTOCOL_ERROR: u16 = 0x80ff;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame<T> {
    pub venue_id: u32,
    pub sequence: u64,
    pub message: T,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Side {
    Buy = 1,
    Sell = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OrderType {
    Market = 1,
    Limit = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TimeInForce {
    GoodTilCancelled = 1,
    ImmediateOrCancel = 2,
    FillOrKill = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaceOrder {
    /// The order id is `(frame.venue_id, order_sequence)`.
    pub order_sequence: u64,
    pub account_id: u64,
    pub market_id: u16,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub self_trade_prevention: bool,
    /// Limit price, or the mandatory protection price for a market order.
    pub price: u64,
    pub quantity: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelOrder {
    /// The order id is `(frame.venue_id, order_sequence)`.
    pub order_sequence: u64,
    pub account_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Funding {
    pub account_id: u64,
    pub asset_id: u32,
    pub amount: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BalanceQuery {
    pub account_id: u64,
    pub asset_id: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    Place(PlaceOrder),
    Cancel(CancelOrder),
    Deposit(Funding),
    Withdraw(Funding),
    Health,
    /// Unsequenced, point-in-time read. It succeeds only when the returned
    /// engine state is fully durable.
    Balance(BalanceQuery),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Disposition {
    Filled = 1,
    Resting = 2,
    PartiallyFilledResting = 3,
    Cancelled = 4,
    PartiallyFilledCancelled = 5,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RejectionCode {
    UnknownMarket = 1,
    InvalidPrice = 2,
    InvalidQuantity = 3,
    BelowMinimumSize = 4,
    AboveMaximumQuantity = 5,
    OutsidePriceCollar = 6,
    InsufficientFunds = 7,
    DuplicateOrder = 8,
    OrderNotFound = 9,
    NotOrderOwner = 10,
    OrderCapacity = 11,
    PriceLevelCapacity = 12,
    WouldTakeLiquidity = 13,
    NotFillable = 14,
    InvalidOrderOptions = 15,
    InvalidAmount = 16,
    BalanceOverflow = 17,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Placed {
        order_sequence: u64,
        filled_quantity: u64,
        resting_quantity: u64,
        disposition: Disposition,
    },
    Cancelled {
        order_sequence: u64,
        released_amount: u128,
    },
    Funded {
        available_after: u128,
    },
    Rejected {
        reason: RejectionCode,
        /// Carries the unknown market id for `UnknownMarket`; zero otherwise.
        detail: u16,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineHealth {
    pub ready: bool,
    pub poisoned: bool,
    /// Whether this node currently leads its consensus group and serves
    /// order entry. Always true single-instance.
    pub is_leader: bool,
    pub poisoned_sequence: u64,
    pub applied_through: u64,
    /// Highest sequence that may be externally visible. Single-instance this
    /// equals `durable_through`; under replication it is the quorum commit
    /// index.
    pub committed_through: u64,
    pub durable_through: u64,
    pub wal_write_failures: u64,
    pub wal_queue_rejections: u64,
    pub wal_flushes: u64,
    /// Consensus term (feed stream epoch under replication); zero
    /// single-instance.
    pub term: u64,
    /// Node id of the current leader, or zero if none is known. A gateway can
    /// poll health across nodes to discover where to send commands.
    pub leader_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BalanceSnapshot {
    pub wal_sequence: u64,
    pub account_id: u64,
    pub asset_id: u32,
    pub available: u128,
    pub reserved: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ProtocolErrorCode {
    Malformed = 1,
    UnsupportedVersion = 2,
    UnsupportedMessage = 3,
    InvalidField = 4,
    EngineUnavailable = 5,
    OutcomeExpired = 6,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Response {
    Committed {
        wal_sequence: u64,
        outcome: Outcome,
    },
    /// This command was not applied. Resend starting at `expected_sequence`.
    NotApplied {
        expected_sequence: u64,
    },
    /// This node does not lead the consensus group, so it will not serve
    /// order entry. The venue should retry the same `(venue_id, sequence)`
    /// against `leader` if present (dedupe makes the retry safe), or poll the
    /// nodes' health to rediscover the leader. `term` is the sender's current
    /// consensus term.
    NotLeader {
        term: u64,
        leader: Option<SocketAddr>,
    },
    Health(EngineHealth),
    Balance(BalanceSnapshot),
    ProtocolError(ProtocolErrorCode),
}

/// One public market-data event. Account and balance information is never
/// present on this feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketEvent {
    Trade {
        market_id: u16,
        aggressor_side: Side,
        maker_venue_id: u32,
        maker_order_sequence: u64,
        taker_venue_id: u32,
        taker_order_sequence: u64,
        price: u64,
        quantity: u64,
        maker_remaining_quantity: u64,
        executed_at_millis: u64,
    },
    OrderRested {
        market_id: u16,
        side: Side,
        order_venue_id: u32,
        order_sequence: u64,
        price: u64,
        quantity: u64,
    },
    OrderCancelled {
        market_id: u16,
        order_venue_id: u32,
        order_sequence: u64,
        cancelled_quantity: u64,
    },
}

/// Multicast sequence plus its exact durable source coordinate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventFrame {
    /// Changes whenever the publisher restarts. Consumers must obtain a new
    /// snapshot rather than comparing packet sequences across epochs.
    pub stream_epoch: u64,
    /// Contiguous within one stream epoch; gaps indicate dropped datagrams.
    pub packet_sequence: u64,
    pub wal_sequence: u64,
    pub event_index: u32,
    pub event: MarketEvent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LiquidityRole {
    Maker = 1,
    Taker = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FundingDirection {
    Deposit = 1,
    Withdrawal = 2,
}

/// A private, account-scoped effect of one durable engine record. Consumers
/// apply every event sharing a WAL sequence atomically. The event coordinate
/// makes retries and replay idempotent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountEvent {
    Reserved {
        account_id: u64,
        order_venue_id: u32,
        order_sequence: u64,
        reservation_id: u64,
        asset_id: u32,
        amount: u128,
    },
    Released {
        account_id: u64,
        order_venue_id: u32,
        order_sequence: u64,
        reservation_id: u64,
        asset_id: u32,
        amount: u128,
    },
    Fill {
        account_id: u64,
        order_venue_id: u32,
        order_sequence: u64,
        counterparty_venue_id: u32,
        counterparty_order_sequence: u64,
        market_id: u16,
        side: Side,
        liquidity: LiquidityRole,
        debited_asset_id: u32,
        debited_amount: u128,
        credited_asset_id: u32,
        credited_amount: u128,
        price: u64,
        quantity: u64,
        executed_at_millis: u64,
    },
    Funding {
        account_id: u64,
        asset_id: u32,
        direction: FundingDirection,
        amount: u128,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrivateEventFrame {
    pub stream_epoch: u64,
    pub packet_sequence: u64,
    pub wal_sequence: u64,
    pub event_index: u32,
    /// Total private events produced by this WAL record. A consumer can
    /// publish the account changes only after all indexes are present.
    pub event_count: u32,
    pub event: AccountEvent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecError {
    BufferTooSmall,
    BadMagic,
    UnsupportedVersion(u16),
    UnsupportedMessage(u16),
    InvalidLength,
    InvalidFlags(u16),
    InvalidField,
}

impl fmt::Display for CodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BufferTooSmall => formatter.write_str("buffer is too small"),
            Self::BadMagic => formatter.write_str("invalid protocol magic"),
            Self::UnsupportedVersion(version) => {
                write!(formatter, "unsupported protocol version {version}")
            }
            Self::UnsupportedMessage(kind) => write!(formatter, "unsupported message {kind}"),
            Self::InvalidLength => formatter.write_str("invalid message length"),
            Self::InvalidFlags(flags) => write!(formatter, "unsupported header flags {flags:#x}"),
            Self::InvalidField => formatter.write_str("invalid field value"),
        }
    }
}

impl std::error::Error for CodecError {}

/// Fixed on-wire size of an optional socket address:
/// present(1) + version(1) + port(2) + 16 address bytes.
const ADDR_LEN: usize = 20;

/// Encodes an optional socket address in `ADDR_LEN` bytes. IPv4 stores its
/// four octets left-aligned with the trailing bytes zeroed; IPv6 stores all
/// sixteen. Absent leaders write all zeros.
fn encode_addr(addr: Option<SocketAddr>, writer: &mut Writer<'_>) {
    match addr {
        None => writer.zeros(ADDR_LEN),
        Some(addr) => {
            writer.u8(1);
            match addr.ip() {
                IpAddr::V4(v4) => {
                    writer.u8(4);
                    writer.u16(addr.port());
                    writer.put(&v4.octets());
                    writer.zeros(12);
                }
                IpAddr::V6(v6) => {
                    writer.u8(6);
                    writer.u16(addr.port());
                    writer.put(&v6.octets());
                }
            }
        }
    }
}

fn decode_addr(reader: &mut Reader<'_>) -> Result<Option<SocketAddr>, CodecError> {
    let present = reader.u8()?;
    let version = reader.u8()?;
    let port = reader.u16()?;
    let octets: [u8; 16] = reader.take(16)?.try_into().expect("sixteen bytes");
    match present {
        0 => {
            if version != 0 || port != 0 || octets.iter().any(|byte| *byte != 0) {
                return Err(CodecError::InvalidField);
            }
            Ok(None)
        }
        1 => {
            let ip = match version {
                4 => {
                    if octets[4..].iter().any(|byte| *byte != 0) {
                        return Err(CodecError::InvalidField);
                    }
                    IpAddr::V4(Ipv4Addr::new(octets[0], octets[1], octets[2], octets[3]))
                }
                6 => IpAddr::V6(Ipv6Addr::from(octets)),
                _ => return Err(CodecError::InvalidField),
            };
            Ok(Some(SocketAddr::new(ip, port)))
        }
        _ => Err(CodecError::InvalidField),
    }
}

/// Length of the frame at the start of `input`: its header plus declared
/// payload. Only the framing is checked; decode that prefix to validate the
/// frame itself. An error means the rest of the datagram cannot be delimited.
pub fn frame_len(input: &[u8]) -> Result<usize, CodecError> {
    let header = input.get(..HEADER_LEN).ok_or(CodecError::InvalidLength)?;
    if header[..4] != MAGIC {
        return Err(CodecError::BadMagic);
    }
    let len = HEADER_LEN + usize::from(u16::from_le_bytes([header[8], header[9]]));
    if len > input.len() {
        return Err(CodecError::InvalidLength);
    }
    Ok(len)
}

/// The frames packed into one datagram, in order. Yields an error, and then
/// stops, at the first frame that cannot be delimited.
pub fn frames(datagram: &[u8]) -> Frames<'_> {
    Frames { rest: datagram }
}

/// Iterator returned by [`frames`].
pub struct Frames<'a> {
    rest: &'a [u8],
}

impl<'a> Iterator for Frames<'a> {
    type Item = Result<&'a [u8], CodecError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        match frame_len(self.rest) {
            Ok(len) => {
                let (frame, rest) = self.rest.split_at(len);
                self.rest = rest;
                Some(Ok(frame))
            }
            Err(error) => {
                self.rest = &[];
                Some(Err(error))
            }
        }
    }
}

pub fn encode_request(frame: &Frame<Request>, output: &mut [u8]) -> Result<usize, CodecError> {
    let (kind, payload_len) = match frame.message {
        Request::Place(_) => (PLACE, 40),
        Request::Cancel(_) => (CANCEL, 16),
        Request::Deposit(_) => (DEPOSIT, 32),
        Request::Withdraw(_) => (WITHDRAW, 32),
        Request::Health => (HEALTH_REQUEST, 0),
        Request::Balance(_) => (BALANCE_REQUEST, 16),
    };
    let total = HEADER_LEN + payload_len;
    let bytes = output.get_mut(..total).ok_or(CodecError::BufferTooSmall)?;
    encode_header(bytes, kind, payload_len, frame.venue_id, frame.sequence);
    let mut writer = Writer::new(&mut bytes[HEADER_LEN..]);
    match frame.message {
        Request::Place(order) => {
            writer.u64(order.order_sequence);
            writer.u64(order.account_id);
            writer.u16(order.market_id);
            writer.u8(order.side as u8);
            writer.u8(order.order_type as u8);
            writer.u8(order.time_in_force as u8);
            writer.u8(u8::from(order.post_only) | (u8::from(order.self_trade_prevention) << 1));
            writer.u16(0);
            writer.u64(order.price);
            writer.u64(order.quantity);
        }
        Request::Cancel(cancel) => {
            writer.u64(cancel.order_sequence);
            writer.u64(cancel.account_id);
        }
        Request::Deposit(funding) | Request::Withdraw(funding) => {
            writer.u64(funding.account_id);
            writer.u32(funding.asset_id);
            writer.u32(0);
            writer.u128(funding.amount);
        }
        Request::Health => {}
        Request::Balance(query) => {
            writer.u64(query.account_id);
            writer.u32(query.asset_id);
            writer.u32(0);
        }
    }
    Ok(total)
}

pub fn decode_request(input: &[u8]) -> Result<Frame<Request>, CodecError> {
    let header = decode_header(input)?;
    let mut reader = Reader::new(&input[HEADER_LEN..]);
    let message = match header.kind {
        PLACE if header.payload_len == 40 => {
            let order_sequence = reader.u64()?;
            let account_id = reader.u64()?;
            let market_id = reader.u16()?;
            let side = Side::try_from(reader.u8()?)?;
            let order_type = OrderType::try_from(reader.u8()?)?;
            let time_in_force = TimeInForce::try_from(reader.u8()?)?;
            let flags = reader.u8()?;
            if flags & !0b11 != 0 || reader.u16()? != 0 {
                return Err(CodecError::InvalidField);
            }
            Request::Place(PlaceOrder {
                order_sequence,
                account_id,
                market_id,
                side,
                order_type,
                time_in_force,
                post_only: flags & 1 != 0,
                self_trade_prevention: flags & 2 != 0,
                price: reader.u64()?,
                quantity: reader.u64()?,
            })
        }
        CANCEL if header.payload_len == 16 => Request::Cancel(CancelOrder {
            order_sequence: reader.u64()?,
            account_id: reader.u64()?,
        }),
        DEPOSIT if header.payload_len == 32 => Request::Deposit(decode_funding(&mut reader)?),
        WITHDRAW if header.payload_len == 32 => Request::Withdraw(decode_funding(&mut reader)?),
        HEALTH_REQUEST if header.payload_len == 0 => Request::Health,
        BALANCE_REQUEST if header.payload_len == 16 => {
            let account_id = reader.u64()?;
            let asset_id = reader.u32()?;
            if reader.u32()? != 0 {
                return Err(CodecError::InvalidField);
            }
            Request::Balance(BalanceQuery {
                account_id,
                asset_id,
            })
        }
        PLACE | CANCEL | DEPOSIT | WITHDRAW | HEALTH_REQUEST | BALANCE_REQUEST => {
            return Err(CodecError::InvalidLength);
        }
        kind => return Err(CodecError::UnsupportedMessage(kind)),
    };
    Ok(Frame {
        venue_id: header.venue_id,
        sequence: header.sequence,
        message,
    })
}

pub fn encode_response(frame: &Frame<Response>, output: &mut [u8]) -> Result<usize, CodecError> {
    let (kind, payload_len) = match frame.message {
        Response::Committed { outcome, .. } => (
            COMMITTED,
            8 + match outcome {
                Outcome::Placed { .. } => 26,
                Outcome::Cancelled { .. } => 25,
                Outcome::Funded { .. } => 17,
                Outcome::Rejected { .. } => 4,
            },
        ),
        Response::NotApplied { .. } => (NOT_APPLIED, 8),
        Response::NotLeader { .. } => (NOT_LEADER, 8 + ADDR_LEN),
        Response::Health(_) => (HEALTH_RESPONSE, 80),
        Response::Balance(_) => (BALANCE_RESPONSE, 56),
        Response::ProtocolError(_) => (PROTOCOL_ERROR, 1),
    };
    let total = HEADER_LEN + payload_len;
    let bytes = output.get_mut(..total).ok_or(CodecError::BufferTooSmall)?;
    encode_header(bytes, kind, payload_len, frame.venue_id, frame.sequence);
    let mut writer = Writer::new(&mut bytes[HEADER_LEN..]);
    match frame.message {
        Response::Committed {
            wal_sequence,
            outcome,
        } => {
            writer.u64(wal_sequence);
            encode_outcome(outcome, &mut writer);
        }
        Response::NotApplied { expected_sequence } => writer.u64(expected_sequence),
        Response::NotLeader { term, leader } => {
            writer.u64(term);
            encode_addr(leader, &mut writer);
        }
        Response::Health(health) => {
            writer.u8(u8::from(health.ready));
            writer.u8(u8::from(health.poisoned));
            writer.u8(u8::from(health.is_leader));
            writer.zeros(5);
            writer.u64(health.poisoned_sequence);
            writer.u64(health.applied_through);
            writer.u64(health.committed_through);
            writer.u64(health.durable_through);
            writer.u64(health.wal_write_failures);
            writer.u64(health.wal_queue_rejections);
            writer.u64(health.wal_flushes);
            writer.u64(health.term);
            writer.u64(health.leader_id);
        }
        Response::Balance(balance) => {
            writer.u64(balance.wal_sequence);
            writer.u64(balance.account_id);
            writer.u32(balance.asset_id);
            writer.u32(0);
            writer.u128(balance.available);
            writer.u128(balance.reserved);
        }
        Response::ProtocolError(error) => writer.u8(error as u8),
    }
    Ok(total)
}

pub fn decode_response(input: &[u8]) -> Result<Frame<Response>, CodecError> {
    let header = decode_header(input)?;
    let mut reader = Reader::new(&input[HEADER_LEN..]);
    let message = match header.kind {
        COMMITTED => {
            let wal_sequence = reader.u64()?;
            let outcome = decode_outcome(&mut reader)?;
            if reader.remaining() != 0 {
                return Err(CodecError::InvalidLength);
            }
            Response::Committed {
                wal_sequence,
                outcome,
            }
        }
        NOT_APPLIED if header.payload_len == 8 => Response::NotApplied {
            expected_sequence: reader.u64()?,
        },
        NOT_LEADER if header.payload_len == 8 + ADDR_LEN => {
            let term = reader.u64()?;
            let leader = decode_addr(&mut reader)?;
            Response::NotLeader { term, leader }
        }
        HEALTH_RESPONSE if header.payload_len == 80 => {
            let ready = decode_bool(reader.u8()?)?;
            let poisoned = decode_bool(reader.u8()?)?;
            let is_leader = decode_bool(reader.u8()?)?;
            if !reader.take(5)?.iter().all(|byte| *byte == 0) {
                return Err(CodecError::InvalidField);
            }
            Response::Health(EngineHealth {
                ready,
                poisoned,
                is_leader,
                poisoned_sequence: reader.u64()?,
                applied_through: reader.u64()?,
                committed_through: reader.u64()?,
                durable_through: reader.u64()?,
                wal_write_failures: reader.u64()?,
                wal_queue_rejections: reader.u64()?,
                wal_flushes: reader.u64()?,
                term: reader.u64()?,
                leader_id: reader.u64()?,
            })
        }
        BALANCE_RESPONSE if header.payload_len == 56 => {
            let wal_sequence = reader.u64()?;
            let account_id = reader.u64()?;
            let asset_id = reader.u32()?;
            if reader.u32()? != 0 {
                return Err(CodecError::InvalidField);
            }
            Response::Balance(BalanceSnapshot {
                wal_sequence,
                account_id,
                asset_id,
                available: reader.u128()?,
                reserved: reader.u128()?,
            })
        }
        PROTOCOL_ERROR if header.payload_len == 1 => {
            Response::ProtocolError(ProtocolErrorCode::try_from(reader.u8()?)?)
        }
        NOT_APPLIED | NOT_LEADER | HEALTH_RESPONSE | BALANCE_RESPONSE | PROTOCOL_ERROR => {
            return Err(CodecError::InvalidLength);
        }
        kind => return Err(CodecError::UnsupportedMessage(kind)),
    };
    Ok(Frame {
        venue_id: header.venue_id,
        sequence: header.sequence,
        message,
    })
}

pub fn encode_event(frame: &EventFrame, output: &mut [u8]) -> Result<usize, CodecError> {
    let (kind, event_len) = match frame.event {
        MarketEvent::Trade { .. } => (TRADE_EVENT, 60),
        MarketEvent::OrderRested { .. } => (ORDER_RESTED_EVENT, 32),
        MarketEvent::OrderCancelled { .. } => (ORDER_CANCELLED_EVENT, 24),
    };
    let payload_len = 28 + event_len;
    let total = HEADER_LEN + payload_len;
    let bytes = output.get_mut(..total).ok_or(CodecError::BufferTooSmall)?;
    // Event streams do not have a command venue/sequence. Those header
    // fields stay zero; the payload begins with the feed coordinates.
    encode_header(bytes, kind, payload_len, 0, 0);
    let mut writer = Writer::new(&mut bytes[HEADER_LEN..]);
    writer.u64(frame.stream_epoch);
    writer.u64(frame.packet_sequence);
    writer.u64(frame.wal_sequence);
    writer.u32(frame.event_index);
    match frame.event {
        MarketEvent::Trade {
            market_id,
            aggressor_side,
            maker_venue_id,
            maker_order_sequence,
            taker_venue_id,
            taker_order_sequence,
            price,
            quantity,
            maker_remaining_quantity,
            executed_at_millis,
        } => {
            writer.u16(market_id);
            writer.u8(aggressor_side as u8);
            writer.u8(0);
            writer.u32(maker_venue_id);
            writer.u64(maker_order_sequence);
            writer.u32(taker_venue_id);
            writer.u64(taker_order_sequence);
            writer.u64(price);
            writer.u64(quantity);
            writer.u64(maker_remaining_quantity);
            writer.u64(executed_at_millis);
        }
        MarketEvent::OrderRested {
            market_id,
            side,
            order_venue_id,
            order_sequence,
            price,
            quantity,
        } => {
            writer.u16(market_id);
            writer.u8(side as u8);
            writer.u8(0);
            writer.u32(order_venue_id);
            writer.u64(order_sequence);
            writer.u64(price);
            writer.u64(quantity);
        }
        MarketEvent::OrderCancelled {
            market_id,
            order_venue_id,
            order_sequence,
            cancelled_quantity,
        } => {
            writer.u16(market_id);
            writer.u16(0);
            writer.u32(order_venue_id);
            writer.u64(order_sequence);
            writer.u64(cancelled_quantity);
        }
    }
    Ok(total)
}

pub fn decode_event(input: &[u8]) -> Result<EventFrame, CodecError> {
    let header = decode_header(input)?;
    if header.venue_id != 0 || header.sequence != 0 || header.payload_len < 28 {
        return Err(CodecError::InvalidField);
    }
    let mut reader = Reader::new(&input[HEADER_LEN..]);
    let stream_epoch = reader.u64()?;
    let packet_sequence = reader.u64()?;
    let wal_sequence = reader.u64()?;
    let event_index = reader.u32()?;
    let event = match header.kind {
        TRADE_EVENT if header.payload_len == 88 => {
            let market_id = reader.u16()?;
            let aggressor_side = Side::try_from(reader.u8()?)?;
            if reader.u8()? != 0 {
                return Err(CodecError::InvalidField);
            }
            MarketEvent::Trade {
                market_id,
                aggressor_side,
                maker_venue_id: reader.u32()?,
                maker_order_sequence: reader.u64()?,
                taker_venue_id: reader.u32()?,
                taker_order_sequence: reader.u64()?,
                price: reader.u64()?,
                quantity: reader.u64()?,
                maker_remaining_quantity: reader.u64()?,
                executed_at_millis: reader.u64()?,
            }
        }
        ORDER_RESTED_EVENT if header.payload_len == 60 => {
            let market_id = reader.u16()?;
            let side = Side::try_from(reader.u8()?)?;
            if reader.u8()? != 0 {
                return Err(CodecError::InvalidField);
            }
            MarketEvent::OrderRested {
                market_id,
                side,
                order_venue_id: reader.u32()?,
                order_sequence: reader.u64()?,
                price: reader.u64()?,
                quantity: reader.u64()?,
            }
        }
        ORDER_CANCELLED_EVENT if header.payload_len == 52 => {
            let market_id = reader.u16()?;
            if reader.u16()? != 0 {
                return Err(CodecError::InvalidField);
            }
            MarketEvent::OrderCancelled {
                market_id,
                order_venue_id: reader.u32()?,
                order_sequence: reader.u64()?,
                cancelled_quantity: reader.u64()?,
            }
        }
        TRADE_EVENT | ORDER_RESTED_EVENT | ORDER_CANCELLED_EVENT => {
            return Err(CodecError::InvalidLength);
        }
        kind => return Err(CodecError::UnsupportedMessage(kind)),
    };
    Ok(EventFrame {
        stream_epoch,
        packet_sequence,
        wal_sequence,
        event_index,
        event,
    })
}

pub fn encode_private_event(
    frame: &PrivateEventFrame,
    output: &mut [u8],
) -> Result<usize, CodecError> {
    let (kind, event_len) = match frame.event {
        AccountEvent::Reserved { .. } => (ACCOUNT_RESERVED_EVENT, 48),
        AccountEvent::Released { .. } => (ACCOUNT_RELEASED_EVENT, 48),
        AccountEvent::Fill { .. } => (ACCOUNT_FILL_EVENT, 100),
        AccountEvent::Funding { .. } => (ACCOUNT_FUNDING_EVENT, 32),
    };
    let payload_len = 32 + event_len;
    let total = HEADER_LEN + payload_len;
    let bytes = output.get_mut(..total).ok_or(CodecError::BufferTooSmall)?;
    encode_header(bytes, kind, payload_len, 0, 0);
    let mut writer = Writer::new(&mut bytes[HEADER_LEN..]);
    writer.u64(frame.stream_epoch);
    writer.u64(frame.packet_sequence);
    writer.u64(frame.wal_sequence);
    writer.u32(frame.event_index);
    writer.u32(frame.event_count);
    match frame.event {
        AccountEvent::Reserved {
            account_id,
            order_venue_id,
            order_sequence,
            reservation_id,
            asset_id,
            amount,
        }
        | AccountEvent::Released {
            account_id,
            order_venue_id,
            order_sequence,
            reservation_id,
            asset_id,
            amount,
        } => {
            writer.u64(account_id);
            writer.u32(order_venue_id);
            writer.u64(order_sequence);
            writer.u64(reservation_id);
            writer.u32(asset_id);
            writer.u128(amount);
        }
        AccountEvent::Fill {
            account_id,
            order_venue_id,
            order_sequence,
            counterparty_venue_id,
            counterparty_order_sequence,
            market_id,
            side,
            liquidity,
            debited_asset_id,
            debited_amount,
            credited_asset_id,
            credited_amount,
            price,
            quantity,
            executed_at_millis,
        } => {
            writer.u64(account_id);
            writer.u32(order_venue_id);
            writer.u64(order_sequence);
            writer.u32(counterparty_venue_id);
            writer.u64(counterparty_order_sequence);
            writer.u16(market_id);
            writer.u8(side as u8);
            writer.u8(liquidity as u8);
            writer.u32(debited_asset_id);
            writer.u32(credited_asset_id);
            writer.u128(debited_amount);
            writer.u128(credited_amount);
            writer.u64(price);
            writer.u64(quantity);
            writer.u64(executed_at_millis);
        }
        AccountEvent::Funding {
            account_id,
            asset_id,
            direction,
            amount,
        } => {
            writer.u64(account_id);
            writer.u32(asset_id);
            writer.u8(direction as u8);
            writer.zeros(3);
            writer.u128(amount);
        }
    }
    Ok(total)
}

pub fn decode_private_event(input: &[u8]) -> Result<PrivateEventFrame, CodecError> {
    let header = decode_header(input)?;
    if header.venue_id != 0 || header.sequence != 0 || header.payload_len < 32 {
        return Err(CodecError::InvalidField);
    }
    let mut reader = Reader::new(&input[HEADER_LEN..]);
    let stream_epoch = reader.u64()?;
    let packet_sequence = reader.u64()?;
    let wal_sequence = reader.u64()?;
    let event_index = reader.u32()?;
    let event_count = reader.u32()?;
    if event_count == 0 || event_index >= event_count {
        return Err(CodecError::InvalidField);
    }
    let event = match header.kind {
        ACCOUNT_RESERVED_EVENT | ACCOUNT_RELEASED_EVENT if header.payload_len == 80 => {
            let account_id = reader.u64()?;
            let order_venue_id = reader.u32()?;
            let order_sequence = reader.u64()?;
            let reservation_id = reader.u64()?;
            let asset_id = reader.u32()?;
            let amount = reader.u128()?;
            if header.kind == ACCOUNT_RESERVED_EVENT {
                AccountEvent::Reserved {
                    account_id,
                    order_venue_id,
                    order_sequence,
                    reservation_id,
                    asset_id,
                    amount,
                }
            } else {
                AccountEvent::Released {
                    account_id,
                    order_venue_id,
                    order_sequence,
                    reservation_id,
                    asset_id,
                    amount,
                }
            }
        }
        ACCOUNT_FILL_EVENT if header.payload_len == 132 => AccountEvent::Fill {
            account_id: reader.u64()?,
            order_venue_id: reader.u32()?,
            order_sequence: reader.u64()?,
            counterparty_venue_id: reader.u32()?,
            counterparty_order_sequence: reader.u64()?,
            market_id: reader.u16()?,
            side: Side::try_from(reader.u8()?)?,
            liquidity: LiquidityRole::try_from(reader.u8()?)?,
            debited_asset_id: reader.u32()?,
            credited_asset_id: reader.u32()?,
            debited_amount: reader.u128()?,
            credited_amount: reader.u128()?,
            price: reader.u64()?,
            quantity: reader.u64()?,
            executed_at_millis: reader.u64()?,
        },
        ACCOUNT_FUNDING_EVENT if header.payload_len == 64 => {
            let account_id = reader.u64()?;
            let asset_id = reader.u32()?;
            let direction = FundingDirection::try_from(reader.u8()?)?;
            if !reader.take(3)?.iter().all(|byte| *byte == 0) {
                return Err(CodecError::InvalidField);
            }
            AccountEvent::Funding {
                account_id,
                asset_id,
                direction,
                amount: reader.u128()?,
            }
        }
        ACCOUNT_RESERVED_EVENT
        | ACCOUNT_RELEASED_EVENT
        | ACCOUNT_FILL_EVENT
        | ACCOUNT_FUNDING_EVENT => return Err(CodecError::InvalidLength),
        kind => return Err(CodecError::UnsupportedMessage(kind)),
    };
    Ok(PrivateEventFrame {
        stream_epoch,
        packet_sequence,
        wal_sequence,
        event_index,
        event_count,
        event,
    })
}

fn decode_funding(reader: &mut Reader<'_>) -> Result<Funding, CodecError> {
    let account_id = reader.u64()?;
    let asset_id = reader.u32()?;
    if reader.u32()? != 0 {
        return Err(CodecError::InvalidField);
    }
    Ok(Funding {
        account_id,
        asset_id,
        amount: reader.u128()?,
    })
}

fn encode_outcome(outcome: Outcome, writer: &mut Writer<'_>) {
    match outcome {
        Outcome::Placed {
            order_sequence,
            filled_quantity,
            resting_quantity,
            disposition,
        } => {
            writer.u8(1);
            writer.u64(order_sequence);
            writer.u64(filled_quantity);
            writer.u64(resting_quantity);
            writer.u8(disposition as u8);
        }
        Outcome::Cancelled {
            order_sequence,
            released_amount,
        } => {
            writer.u8(2);
            writer.u64(order_sequence);
            writer.u128(released_amount);
        }
        Outcome::Funded { available_after } => {
            writer.u8(3);
            writer.u128(available_after);
        }
        Outcome::Rejected { reason, detail } => {
            writer.u8(4);
            writer.u8(reason as u8);
            writer.u16(detail);
        }
    }
}

fn decode_outcome(reader: &mut Reader<'_>) -> Result<Outcome, CodecError> {
    match reader.u8()? {
        1 => Ok(Outcome::Placed {
            order_sequence: reader.u64()?,
            filled_quantity: reader.u64()?,
            resting_quantity: reader.u64()?,
            disposition: Disposition::try_from(reader.u8()?)?,
        }),
        2 => Ok(Outcome::Cancelled {
            order_sequence: reader.u64()?,
            released_amount: reader.u128()?,
        }),
        3 => Ok(Outcome::Funded {
            available_after: reader.u128()?,
        }),
        4 => Ok(Outcome::Rejected {
            reason: RejectionCode::try_from(reader.u8()?)?,
            detail: reader.u16()?,
        }),
        _ => Err(CodecError::InvalidField),
    }
}

struct Header {
    kind: u16,
    payload_len: usize,
    venue_id: u32,
    sequence: u64,
}

fn encode_header(output: &mut [u8], kind: u16, payload_len: usize, venue_id: u32, sequence: u64) {
    output[..4].copy_from_slice(&MAGIC);
    output[4..6].copy_from_slice(&VERSION.to_le_bytes());
    output[6..8].copy_from_slice(&kind.to_le_bytes());
    output[8..10].copy_from_slice(&(payload_len as u16).to_le_bytes());
    output[10..12].fill(0);
    output[12..16].copy_from_slice(&venue_id.to_le_bytes());
    output[16..24].copy_from_slice(&sequence.to_le_bytes());
}

fn decode_header(input: &[u8]) -> Result<Header, CodecError> {
    let bytes = input.get(..HEADER_LEN).ok_or(CodecError::BufferTooSmall)?;
    if bytes[..4] != MAGIC {
        return Err(CodecError::BadMagic);
    }
    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    if version != VERSION {
        return Err(CodecError::UnsupportedVersion(version));
    }
    let flags = u16::from_le_bytes([bytes[10], bytes[11]]);
    if flags != 0 {
        return Err(CodecError::InvalidFlags(flags));
    }
    let payload_len = usize::from(u16::from_le_bytes([bytes[8], bytes[9]]));
    if input.len() != HEADER_LEN + payload_len {
        return Err(CodecError::InvalidLength);
    }
    Ok(Header {
        kind: u16::from_le_bytes([bytes[6], bytes[7]]),
        payload_len,
        venue_id: u32::from_le_bytes(bytes[12..16].try_into().expect("fixed header")),
        sequence: u64::from_le_bytes(bytes[16..24].try_into().expect("fixed header")),
    })
}

fn decode_bool(value: u8) -> Result<bool, CodecError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::InvalidField),
    }
}

macro_rules! byte_enum {
    ($type:ty, {$($value:literal => $variant:path),+ $(,)?}) => {
        impl TryFrom<u8> for $type {
            type Error = CodecError;

            fn try_from(value: u8) -> Result<Self, Self::Error> {
                match value {
                    $($value => Ok($variant),)+
                    _ => Err(CodecError::InvalidField),
                }
            }
        }
    };
}

byte_enum!(Side, { 1 => Side::Buy, 2 => Side::Sell });
byte_enum!(OrderType, { 1 => OrderType::Market, 2 => OrderType::Limit });
byte_enum!(TimeInForce, {
    1 => TimeInForce::GoodTilCancelled,
    2 => TimeInForce::ImmediateOrCancel,
    3 => TimeInForce::FillOrKill,
});
byte_enum!(Disposition, {
    1 => Disposition::Filled,
    2 => Disposition::Resting,
    3 => Disposition::PartiallyFilledResting,
    4 => Disposition::Cancelled,
    5 => Disposition::PartiallyFilledCancelled,
});
byte_enum!(RejectionCode, {
    1 => RejectionCode::UnknownMarket,
    2 => RejectionCode::InvalidPrice,
    3 => RejectionCode::InvalidQuantity,
    4 => RejectionCode::BelowMinimumSize,
    5 => RejectionCode::AboveMaximumQuantity,
    6 => RejectionCode::OutsidePriceCollar,
    7 => RejectionCode::InsufficientFunds,
    8 => RejectionCode::DuplicateOrder,
    9 => RejectionCode::OrderNotFound,
    10 => RejectionCode::NotOrderOwner,
    11 => RejectionCode::OrderCapacity,
    12 => RejectionCode::PriceLevelCapacity,
    13 => RejectionCode::WouldTakeLiquidity,
    14 => RejectionCode::NotFillable,
    15 => RejectionCode::InvalidOrderOptions,
    16 => RejectionCode::InvalidAmount,
    17 => RejectionCode::BalanceOverflow,
});
byte_enum!(ProtocolErrorCode, {
    1 => ProtocolErrorCode::Malformed,
    2 => ProtocolErrorCode::UnsupportedVersion,
    3 => ProtocolErrorCode::UnsupportedMessage,
    4 => ProtocolErrorCode::InvalidField,
    5 => ProtocolErrorCode::EngineUnavailable,
    6 => ProtocolErrorCode::OutcomeExpired,
});
byte_enum!(LiquidityRole, {
    1 => LiquidityRole::Maker,
    2 => LiquidityRole::Taker,
});
byte_enum!(FundingDirection, {
    1 => FundingDirection::Deposit,
    2 => FundingDirection::Withdrawal,
});

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or(CodecError::InvalidLength)?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or(CodecError::InvalidLength)?;
        self.offset = end;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, CodecError> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().expect("two bytes"),
        ))
    }

    fn u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("four bytes"),
        ))
    }

    fn u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn u128(&mut self) -> Result<u128, CodecError> {
        Ok(u128::from_le_bytes(
            self.take(16)?.try_into().expect("sixteen bytes"),
        ))
    }
}

struct Writer<'a> {
    bytes: &'a mut [u8],
    offset: usize,
}

impl<'a> Writer<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn put(&mut self, value: &[u8]) {
        let end = self.offset + value.len();
        self.bytes[self.offset..end].copy_from_slice(value);
        self.offset = end;
    }

    fn zeros(&mut self, len: usize) {
        let end = self.offset + len;
        self.bytes[self.offset..end].fill(0);
        self.offset = end;
    }

    fn u8(&mut self, value: u8) {
        self.put(&[value]);
    }

    fn u16(&mut self, value: u16) {
        self.put(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.put(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.put(&value.to_le_bytes());
    }

    fn u128(&mut self, value: u128) {
        self.put(&value.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip_request(request: Request) {
        let frame = Frame {
            venue_id: 17,
            sequence: 42,
            message: request,
        };
        let mut bytes = [0; MAX_DATAGRAM_LEN];
        let len = encode_request(&frame, &mut bytes).unwrap();
        assert!(len <= MAX_DATAGRAM_LEN);
        assert_eq!(decode_request(&bytes[..len]).unwrap(), frame);
    }

    fn round_trip_response(response: Response) {
        let frame = Frame {
            venue_id: 17,
            sequence: 42,
            message: response,
        };
        let mut bytes = [0; MAX_DATAGRAM_LEN];
        let len = encode_response(&frame, &mut bytes).unwrap();
        assert!(len <= MAX_DATAGRAM_LEN);
        assert_eq!(decode_response(&bytes[..len]).unwrap(), frame);
    }

    fn round_trip_private_event(event: AccountEvent) {
        let frame = PrivateEventFrame {
            stream_epoch: 10,
            packet_sequence: 11,
            wal_sequence: 12,
            event_index: 1,
            event_count: 3,
            event,
        };
        let mut bytes = [0; MAX_DATAGRAM_LEN];
        let len = encode_private_event(&frame, &mut bytes).unwrap();
        assert!(len <= MAX_DATAGRAM_LEN);
        assert_eq!(decode_private_event(&bytes[..len]).unwrap(), frame);
    }

    #[test]
    fn every_request_round_trips_without_allocation() {
        round_trip_request(Request::Place(PlaceOrder {
            order_sequence: 9,
            account_id: 123,
            market_id: 7,
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            post_only: false,
            self_trade_prevention: true,
            price: 55_000,
            quantity: 12,
        }));
        round_trip_request(Request::Cancel(CancelOrder {
            order_sequence: 9,
            account_id: 123,
        }));
        let funding = Funding {
            account_id: 123,
            asset_id: 8,
            amount: u128::MAX - 1,
        };
        round_trip_request(Request::Deposit(funding));
        round_trip_request(Request::Withdraw(funding));
        round_trip_request(Request::Health);
        round_trip_request(Request::Balance(BalanceQuery {
            account_id: 123,
            asset_id: 8,
        }));
    }

    #[test]
    fn every_response_round_trips_without_allocation() {
        for disposition in [
            Disposition::Filled,
            Disposition::Resting,
            Disposition::PartiallyFilledResting,
            Disposition::Cancelled,
            Disposition::PartiallyFilledCancelled,
        ] {
            round_trip_response(Response::Committed {
                wal_sequence: 99,
                outcome: Outcome::Placed {
                    order_sequence: 8,
                    filled_quantity: 5,
                    resting_quantity: 3,
                    disposition,
                },
            });
        }
        round_trip_response(Response::Committed {
            wal_sequence: 99,
            outcome: Outcome::Cancelled {
                order_sequence: 8,
                released_amount: u128::MAX,
            },
        });
        round_trip_response(Response::Committed {
            wal_sequence: 99,
            outcome: Outcome::Funded {
                available_after: u128::MAX,
            },
        });
        round_trip_response(Response::Committed {
            wal_sequence: 99,
            outcome: Outcome::Rejected {
                reason: RejectionCode::UnknownMarket,
                detail: 77,
            },
        });
        round_trip_response(Response::NotApplied {
            expected_sequence: 12,
        });
        round_trip_response(Response::NotLeader {
            term: 7,
            leader: None,
        });
        round_trip_response(Response::NotLeader {
            term: 9,
            leader: Some("203.0.113.7:19011".parse().unwrap()),
        });
        round_trip_response(Response::NotLeader {
            term: 11,
            leader: Some("[2001:db8::1]:19011".parse().unwrap()),
        });
        round_trip_response(Response::Health(EngineHealth {
            ready: true,
            poisoned: false,
            is_leader: true,
            poisoned_sequence: 0,
            applied_through: 20,
            committed_through: 18,
            durable_through: 18,
            wal_write_failures: 0,
            wal_queue_rejections: 3,
            wal_flushes: 4,
            term: 5,
            leader_id: 2,
        }));
        round_trip_response(Response::Balance(BalanceSnapshot {
            wal_sequence: 99,
            account_id: 123,
            asset_id: 8,
            available: u128::MAX - 1,
            reserved: 1,
        }));
        round_trip_response(Response::ProtocolError(ProtocolErrorCode::Malformed));
    }

    #[test]
    fn every_private_event_round_trips_under_one_mtu() {
        round_trip_private_event(AccountEvent::Reserved {
            account_id: 1,
            order_venue_id: 2,
            order_sequence: 3,
            reservation_id: 4,
            asset_id: 5,
            amount: u128::MAX,
        });
        round_trip_private_event(AccountEvent::Released {
            account_id: 1,
            order_venue_id: 2,
            order_sequence: 3,
            reservation_id: 4,
            asset_id: 5,
            amount: 6,
        });
        for (side, liquidity) in [
            (Side::Buy, LiquidityRole::Maker),
            (Side::Sell, LiquidityRole::Taker),
        ] {
            round_trip_private_event(AccountEvent::Fill {
                account_id: 1,
                order_venue_id: 2,
                order_sequence: 3,
                counterparty_venue_id: 4,
                counterparty_order_sequence: 5,
                market_id: 6,
                side,
                liquidity,
                debited_asset_id: 7,
                debited_amount: u128::MAX,
                credited_asset_id: 8,
                credited_amount: u128::MAX - 1,
                price: 9,
                quantity: 10,
                executed_at_millis: 11,
            });
        }
        for direction in [FundingDirection::Deposit, FundingDirection::Withdrawal] {
            round_trip_private_event(AccountEvent::Funding {
                account_id: 1,
                asset_id: 2,
                direction,
                amount: u128::MAX,
            });
        }
    }

    #[test]
    fn private_event_batch_coordinates_fail_closed() {
        let frame = PrivateEventFrame {
            stream_epoch: 1,
            packet_sequence: 1,
            wal_sequence: 1,
            event_index: 0,
            event_count: 1,
            event: AccountEvent::Funding {
                account_id: 1,
                asset_id: 1,
                direction: FundingDirection::Deposit,
                amount: 1,
            },
        };
        let mut bytes = [0; MAX_DATAGRAM_LEN];
        let len = encode_private_event(&frame, &mut bytes).unwrap();
        bytes[52..56].copy_from_slice(&0_u32.to_le_bytes());
        assert_eq!(
            decode_private_event(&bytes[..len]),
            Err(CodecError::InvalidField)
        );
    }

    #[test]
    fn malformed_frames_fail_closed() {
        let frame = Frame {
            venue_id: 1,
            sequence: 1,
            message: Request::Health,
        };
        let mut bytes = [0; MAX_DATAGRAM_LEN];
        let len = encode_request(&frame, &mut bytes).unwrap();

        for truncated in 0..len {
            assert!(decode_request(&bytes[..truncated]).is_err());
        }

        let mut corrupt = bytes[..len].to_vec();
        corrupt[0] ^= 1;
        assert_eq!(decode_request(&corrupt), Err(CodecError::BadMagic));

        let mut corrupt = bytes[..len].to_vec();
        corrupt[4..6].copy_from_slice(&1_u16.to_le_bytes());
        assert_eq!(
            decode_request(&corrupt),
            Err(CodecError::UnsupportedVersion(1))
        );

        let mut corrupt = bytes[..len].to_vec();
        corrupt.push(0);
        assert_eq!(decode_request(&corrupt), Err(CodecError::InvalidLength));
    }

    #[test]
    fn packed_frames_split_in_order_and_stop_at_a_broken_frame() {
        let first = Frame {
            venue_id: 1,
            sequence: 1,
            message: Request::Health,
        };
        let second = Frame {
            venue_id: 1,
            sequence: 2,
            message: Request::Cancel(CancelOrder {
                order_sequence: 9,
                account_id: 4,
            }),
        };
        let mut datagram = [0; MAX_PACKED_DATAGRAM_LEN];
        let first_len = encode_request(&first, &mut datagram).unwrap();
        let second_len = encode_request(&second, &mut datagram[first_len..]).unwrap();
        let len = first_len + second_len;

        let decoded: Vec<_> = frames(&datagram[..len])
            .map(|frame| decode_request(frame.unwrap()).unwrap())
            .collect();
        assert_eq!(decoded, vec![first, second]);

        // A truncated trailing frame cannot be delimited: the frames before
        // it still split, then iteration ends with the error.
        let mut split = frames(&datagram[..len - 1]);
        assert_eq!(split.next(), Some(Ok(&datagram[..first_len])));
        assert_eq!(split.next(), Some(Err(CodecError::InvalidLength)));
        assert_eq!(split.next(), None);

        let mut corrupt = datagram;
        corrupt[first_len] ^= 1;
        let mut split = frames(&corrupt[..len]);
        assert!(split.next().unwrap().is_ok());
        assert_eq!(split.next(), Some(Err(CodecError::BadMagic)));
        assert_eq!(split.next(), None);
    }

    #[test]
    fn every_market_event_round_trips_under_one_mtu() {
        let events = [
            MarketEvent::Trade {
                market_id: 1,
                aggressor_side: Side::Buy,
                maker_venue_id: 2,
                maker_order_sequence: 3,
                taker_venue_id: 4,
                taker_order_sequence: 5,
                price: 6,
                quantity: 7,
                maker_remaining_quantity: 8,
                executed_at_millis: 9,
            },
            MarketEvent::OrderRested {
                market_id: 1,
                side: Side::Sell,
                order_venue_id: 2,
                order_sequence: 3,
                price: 4,
                quantity: 5,
            },
            MarketEvent::OrderCancelled {
                market_id: 1,
                order_venue_id: 2,
                order_sequence: 3,
                cancelled_quantity: 4,
            },
        ];
        for (event_index, event) in events.into_iter().enumerate() {
            let frame = EventFrame {
                stream_epoch: 10,
                packet_sequence: 11 + event_index as u64,
                wal_sequence: 12,
                event_index: event_index as u32,
                event,
            };
            let mut bytes = [0; MAX_DATAGRAM_LEN];
            let len = encode_event(&frame, &mut bytes).unwrap();
            assert!(len <= MAX_DATAGRAM_LEN);
            assert_eq!(decode_event(&bytes[..len]).unwrap(), frame);
        }
    }

    #[test]
    fn place_is_exactly_one_cache_line() {
        let frame = Frame {
            venue_id: 1,
            sequence: 1,
            message: Request::Place(PlaceOrder {
                order_sequence: 1,
                account_id: 1,
                market_id: 1,
                side: Side::Sell,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::GoodTilCancelled,
                post_only: true,
                self_trade_prevention: false,
                price: 1,
                quantity: 1,
            }),
        };
        let mut bytes = [0; MAX_DATAGRAM_LEN];
        assert_eq!(encode_request(&frame, &mut bytes).unwrap(), 64);
    }
}
