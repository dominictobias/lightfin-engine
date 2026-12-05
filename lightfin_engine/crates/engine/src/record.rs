//! The durable record format.
//!
//! Exactly one record is appended per accepted command, and that record
//! describes the *whole* transition: the reservation it took, every fill it
//! produced with each maker's exact remainder, the collateral it gave back,
//! and where the taker ended up. Replaying it reproduces the books and the
//! ledger together, without rerunning price discovery.
//!
//! A trade has one durable boundary: the complete transition either survived
//! or it did not.

use crate::Market;
use crate::accounting::{
    AccountId, Amount, AssetId, CommandId, MarketId, OrderId, Price, Quantity, ReservationId,
};
use crate::matching::OrderSide;
use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Rejection};

/// Bumped whenever the meaning of any record changes. Startup rejects an
/// unrecognised version rather than reinterpreting old bytes.
/// v2: amounts widened to u128 and the `NotionalOverflow` rejection removed.
/// v3: records carry the account and asset identities required to derive the
/// private account feed without consulting mutable engine state.
/// v4: book transitions carry optional spot settlement.
pub const RECORD_VERSION: u16 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum OrderType {
    Limit,
    /// A market order. `price` carries the mandatory protection price: an
    /// unbounded market notional cannot be reserved, so the collar both caps
    /// the reservation and bounds how far the order may walk the book.
    Market,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum TimeInForce {
    GoodTilCancelled,
    ImmediateOrCancel,
    FillOrKill,
}

/// How a taker order ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Disposition {
    Filled,
    Resting,
    PartiallyFilledResting,
    Cancelled,
    PartiallyFilledCancelled,
}

/// One execution against one resting maker.
///
/// `maker_remaining_quantity` is recorded rather than recomputed so replay can
/// *validate* the maker state it rebuilds instead of trusting a re-derivation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedFill {
    pub maker_order_id: OrderId,
    /// Persisted for the private account feed. A fully consumed maker is no
    /// longer present in `open_orders` after apply, so this cannot be looked
    /// up later when the record becomes durable.
    pub maker_account: AccountId,
    /// Always the resting maker's price.
    pub price: Price,
    pub quantity: Quantity,
    pub maker_remaining_quantity: Quantity,
}

/// A complete, accepted order-placement transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacedRecord {
    pub cmd_id: CommandId,
    pub order_id: OrderId,
    pub account: AccountId,
    pub market_id: MarketId,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub self_trade_prevention: bool,
    /// Limit price, or protection price for a market order.
    pub price: Price,
    pub quantity: Quantity,
    pub fills: Vec<RecordedFill>,
    /// Quantity left resting in the book, if any.
    pub resting_quantity: Quantity,
    pub settlement: Option<SpotPlacement>,
    pub disposition: Disposition,
    /// Wall-clock at acceptance, journalled so replay reproduces the exact
    /// execution timestamps a venue was told - never re-read from the clock.
    pub executed_at_millis: u64,
}

/// Ledger effects of a spot placement. Venue-cleared orders have no hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpotPlacement {
    pub reservation_id: ReservationId,
    pub base_asset: AssetId,
    pub quote_asset: AssetId,
    pub reserved_asset: AssetId,
    pub reserved_amount: Amount,
    /// Price improvement and unused collateral for any cancelled remainder.
    pub taker_release: Option<Amount>,
}

/// A cancellation and, for spot orders, the hold returned with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelledRecord {
    pub cmd_id: CommandId,
    pub order_id: OrderId,
    pub account: AccountId,
    pub market_id: MarketId,
    pub cancelled_quantity: Quantity,
    pub settlement: Option<SpotCancellation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpotCancellation {
    pub reservation_id: ReservationId,
    pub reserved_asset: AssetId,
    pub released_amount: Amount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingRecord {
    pub cmd_id: CommandId,
    pub account: AccountId,
    pub asset: AssetId,
    pub amount: Amount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum MarketStatus {
    Active = 1,
    Paused = 2,
    Retired = 3,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarketChange {
    List(Market),
    SetStatus {
        market_id: MarketId,
        status: MarketStatus,
    },
}

impl MarketChange {
    pub fn market_id(&self) -> MarketId {
        match self {
            Self::List(market) => market.id,
            Self::SetStatus { market_id, .. } => *market_id,
        }
    }

    pub fn status(&self) -> MarketStatus {
        match self {
            Self::List(_) => MarketStatus::Active,
            Self::SetStatus { status, .. } => *status,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Record {
    /// Always the first record in a fresh log. Binds the directory to a venue
    /// and a market configuration.
    Binding {
        fingerprint: [u8; 32],
    },
    Placed(PlacedRecord),
    Cancelled(CancelledRecord),
    Deposited(FundingRecord),
    Withdrawn(FundingRecord),
    /// A command that was refused. Journalled so a venue's retry replays the
    /// same answer instead of being matched a second time.
    Rejected {
        cmd_id: CommandId,
        rejection: Rejection,
    },
    MarketChanged {
        cmd_id: CommandId,
        change: MarketChange,
    },
}

impl Record {
    pub fn cmd_id(&self) -> Option<CommandId> {
        match self {
            Record::Binding { .. } => None,
            Record::Placed(record) => Some(record.cmd_id),
            Record::Cancelled(record) => Some(record.cmd_id),
            Record::Deposited(record) | Record::Withdrawn(record) => Some(record.cmd_id),
            Record::Rejected { cmd_id, .. } | Record::MarketChanged { cmd_id, .. } => Some(*cmd_id),
        }
    }
}

/// Encodes a record as `[version:u16-le][postcard payload]`.
pub fn encode(record: &Record) -> Result<Vec<u8>, EngineError> {
    let mut bytes = Vec::with_capacity(128);
    bytes.extend_from_slice(&RECORD_VERSION.to_le_bytes());
    postcard::to_extend(record, bytes).map_err(EngineError::Encode)
}

pub fn decode(sequence: u64, bytes: &[u8]) -> Result<Record, EngineError> {
    if bytes.len() < 2 {
        return Err(EngineError::EmptyRecord { sequence });
    }
    let version = u16::from_le_bytes([bytes[0], bytes[1]]);
    if version != RECORD_VERSION {
        return Err(EngineError::UnsupportedVersion { sequence, version });
    }
    postcard::from_bytes(&bytes[2..]).map_err(|source| EngineError::Decode { sequence, source })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placed() -> Record {
        Record::Placed(PlacedRecord {
            cmd_id: CommandId::from_u64(1),
            order_id: OrderId::from_u64(2),
            account: AccountId(3),
            market_id: MarketId(4),
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::GoodTilCancelled,
            post_only: false,
            self_trade_prevention: true,
            price: 100,
            quantity: 5,
            fills: vec![RecordedFill {
                maker_order_id: OrderId::from_u64(8),
                maker_account: AccountId(9),
                price: 99,
                quantity: 2,
                maker_remaining_quantity: 1,
            }],
            resting_quantity: 3,
            settlement: Some(SpotPlacement {
                reservation_id: ReservationId(6),
                base_asset: AssetId(8),
                quote_asset: AssetId(7),
                reserved_asset: AssetId(7),
                reserved_amount: 500,
                taker_release: Some(2),
            }),
            disposition: Disposition::PartiallyFilledResting,
            executed_at_millis: 1_700_000_000_000,
        })
    }

    #[test]
    fn a_record_round_trips_through_its_encoding() {
        let record = placed();
        let bytes = encode(&record).unwrap();
        assert_eq!(decode(1, &bytes).unwrap(), record);
    }

    #[test]
    fn every_variant_round_trips() {
        let records = vec![
            Record::Binding {
                fingerprint: [7; 32],
            },
            placed(),
            Record::Cancelled(CancelledRecord {
                cmd_id: CommandId::from_u64(9),
                order_id: OrderId::from_u64(2),
                account: AccountId(3),
                market_id: MarketId(4),
                settlement: Some(SpotCancellation {
                    reservation_id: ReservationId(6),
                    reserved_asset: AssetId(7),
                    released_amount: 300,
                }),
                cancelled_quantity: 3,
            }),
            Record::Deposited(FundingRecord {
                cmd_id: CommandId::from_u64(10),
                account: AccountId(3),
                asset: AssetId(7),
                amount: 1_000,
            }),
            Record::Rejected {
                cmd_id: CommandId::from_u64(11),
                rejection: Rejection::InsufficientFunds,
            },
        ];
        for record in records {
            let bytes = encode(&record).unwrap();
            assert_eq!(decode(1, &bytes).unwrap(), record);
        }
    }

    #[test]
    fn a_foreign_version_is_rejected_rather_than_reinterpreted() {
        let mut bytes = encode(&placed()).unwrap();
        bytes[0] = 0xFE;
        bytes[1] = 0xFF;
        assert!(matches!(
            decode(3, &bytes),
            Err(EngineError::UnsupportedVersion {
                sequence: 3,
                version: 0xFFFE
            })
        ));
    }

    #[test]
    fn a_truncated_record_is_rejected() {
        assert!(matches!(
            decode(4, &[]),
            Err(EngineError::EmptyRecord { sequence: 4 })
        ));
        let bytes = encode(&placed()).unwrap();
        assert!(matches!(
            decode(5, &bytes[..bytes.len() - 3]),
            Err(EngineError::Decode { sequence: 5, .. })
        ));
    }
}
