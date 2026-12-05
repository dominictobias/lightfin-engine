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
//! Message accessors are generated from the Lightfin FIX SBE schema.

use core::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

mod codec;
pub use codec::*;
pub use lightfin_sbe as sbe;
/// Largest response buffer for the hot pending-response arena.
pub const MAX_RESPONSE_FRAME_LEN: usize = 128;
/// Largest buffer for a single command, including live market listing.
pub const MAX_COMMAND_DATAGRAM_LEN: usize = MAX_DATAGRAM_LEN;
/// Largest command, response, public event, or private account event. Every
/// frame remains far below a normal Ethernet MTU.
pub const MAX_DATAGRAM_LEN: usize = 192;
/// Largest datagram with frames packed back to back. It fits a
/// 1500-byte Ethernet MTU after IPv6 and UDP headers, with headroom for
/// encapsulation, so a packed datagram is never IP-fragmented.
pub const MAX_PACKED_DATAGRAM_LEN: usize = 1400;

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
#[repr(u8)]
pub enum MarketStatus {
    Active = 1,
    Paused = 2,
    Retired = 3,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum ClearingMode {
    #[default]
    Spot = 1,
    VenueCleared = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketDefinition {
    pub market_id: u16,
    pub clearing: ClearingMode,
    /// UTF-8 names, zero padded to the fixed field width.
    pub symbol: [u8; 24],
    pub base_asset_id: u32,
    pub base_asset: [u8; 16],
    pub quote_asset_id: u32,
    pub quote_asset: [u8; 16],
    pub tick_size: u64,
    pub lot_size: u64,
    pub min_order_size: u64,
    pub max_order_quantity: u64,
    pub min_price: u64,
    pub max_price: u64,
    pub max_orders: u32,
    pub max_price_levels: u32,
}

pub fn market_name(bytes: &[u8]) -> Result<&str, CodecError> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    if bytes[end..].iter().any(|&b| b != 0) {
        return Err(CodecError::InvalidField);
    }
    std::str::from_utf8(&bytes[..end]).map_err(|_| CodecError::InvalidField)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    Place(PlaceOrder),
    Cancel(CancelOrder),
    Deposit(Funding),
    Withdraw(Funding),
    Health,
    ListMarket(MarketDefinition),
    SetMarketStatus {
        market_id: u16,
        status: MarketStatus,
    },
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
    OrderWorkLimit = 18,
    MarketUnavailable = 19,
    DuplicateMarket = 20,
    InvalidMarketDefinition = 21,
    InvalidMarketTransition = 22,
    MarketHasOpenOrders = 23,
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
    VenueCancelled {
        order_sequence: u64,
        cancelled_quantity: u64,
    },
    Funded {
        available_after: u128,
    },
    MarketChanged {
        market_id: u16,
        status: MarketStatus,
    },
    Rejected {
        reason: RejectionCode,
        /// Carries the market id for market-specific rejections.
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
    Unauthorized = 7,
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
    MarketListed(MarketDefinition),
    MarketStatusChanged {
        market_id: u16,
        status: MarketStatus,
    },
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
    VenueExecution {
        fill_index: u32,
        market_id: u16,
        maker_venue_id: u32,
        maker_order_sequence: u64,
        maker_account_id: u64,
        taker_venue_id: u32,
        taker_order_sequence: u64,
        taker_account_id: u64,
        aggressor_side: Side,
        price: u64,
        quantity: u64,
        maker_remaining_quantity: u64,
        executed_at_millis: u64,
    },
    VenueOrderPlaced {
        venue_id: u32,
        command_sequence: u64,
        order_sequence: u64,
        account_id: u64,
        market_id: u16,
        side: Side,
        price: u64,
        filled_quantity: u64,
        resting_quantity: u64,
        disposition: Disposition,
        order_venue_id: u32,
    },
    VenueOrderCancelled {
        venue_id: u32,
        command_sequence: u64,
        order_sequence: u64,
        account_id: u64,
        market_id: u16,
        cancelled_quantity: u64,
        order_venue_id: u32,
    },
    CommandRejected {
        venue_id: u32,
        command_sequence: u64,
        reason: RejectionCode,
        detail: u16,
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
    WrongSchema(u16),
    UnsupportedVersion(u16),
    UnsupportedMessage(u16),
    InvalidLength,
    InvalidField,
}

impl fmt::Display for CodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BufferTooSmall => formatter.write_str("buffer is too small"),
            Self::WrongSchema(id) => write!(formatter, "unsupported SBE schema {id}"),
            Self::UnsupportedVersion(version) => {
                write!(formatter, "unsupported protocol version {version}")
            }
            Self::UnsupportedMessage(kind) => write!(formatter, "unsupported message {kind}"),
            Self::InvalidLength => formatter.write_str("invalid message length"),
            Self::InvalidField => formatter.write_str("invalid field value"),
        }
    }
}

impl std::error::Error for CodecError {}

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
byte_enum!(ClearingMode, {
    1 => ClearingMode::Spot,
    2 => ClearingMode::VenueCleared,
});
byte_enum!(MarketStatus, {
    1 => MarketStatus::Active,
    2 => MarketStatus::Paused,
    3 => MarketStatus::Retired,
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
    18 => RejectionCode::OrderWorkLimit,
    19 => RejectionCode::MarketUnavailable,
    20 => RejectionCode::DuplicateMarket,
    21 => RejectionCode::InvalidMarketDefinition,
    22 => RejectionCode::InvalidMarketTransition,
    23 => RejectionCode::MarketHasOpenOrders,
});
byte_enum!(ProtocolErrorCode, {
    1 => ProtocolErrorCode::Malformed,
    2 => ProtocolErrorCode::UnsupportedVersion,
    3 => ProtocolErrorCode::UnsupportedMessage,
    4 => ProtocolErrorCode::InvalidField,
    5 => ProtocolErrorCode::EngineUnavailable,
    6 => ProtocolErrorCode::OutcomeExpired,
    7 => ProtocolErrorCode::Unauthorized,
});
byte_enum!(LiquidityRole, {
    1 => LiquidityRole::Maker,
    2 => LiquidityRole::Taker,
});
byte_enum!(FundingDirection, {
    1 => FundingDirection::Deposit,
    2 => FundingDirection::Withdrawal,
});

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
        bytes[40..44].copy_from_slice(&0_u32.to_le_bytes());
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
        corrupt[8] ^= 1;
        assert_eq!(decode_request(&corrupt), Err(CodecError::WrongSchema(76)));

        let mut corrupt = bytes[..len].to_vec();
        corrupt[10..12].copy_from_slice(&1_u16.to_le_bytes());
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
        assert_eq!(split.next(), Some(Err(CodecError::InvalidLength)));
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
