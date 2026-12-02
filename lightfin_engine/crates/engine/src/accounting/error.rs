use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::ids::{AccountId, Amount, AssetId, ReservationId};

/// Every way a ledger mutation can be refused.
///
/// All variants are deterministic functions of `(state, arguments)`: replaying
/// the same durable record against the same state produces the same error, so
/// a rejection recorded before a crash is reproduced exactly on recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum CoreError {
    #[error(
        "account {account} asset {asset}: insufficient available balance: have {available}, need {amount}"
    )]
    InsufficientFunds {
        account: AccountId,
        asset: AssetId,
        available: Amount,
        amount: Amount,
    },

    #[error("reservation {0} not found (already captured/released, or never existed)")]
    ReservationNotFound(ReservationId),

    #[error("reservation {0} already exists")]
    ReservationAlreadyExists(ReservationId),

    #[error(
        "capture amount {amount} exceeds reservation {reservation_id} remaining balance {remaining}"
    )]
    AmountExceedsReservation {
        reservation_id: ReservationId,
        amount: Amount,
        remaining: Amount,
    },

    #[error("amount must be strictly positive, got {0}")]
    InvalidAmount(Amount),

    #[error("balance overflow for account {account} asset {asset}")]
    BalanceOverflow { account: AccountId, asset: AssetId },

    #[error("external funding totals for asset {0} are out of range")]
    FundingOverflow(AssetId),

    #[error("total holdings for asset {0} overflow")]
    AssetTotalsOverflow(AssetId),

    #[error("reserved balance underflow for account {account} asset {asset}")]
    ReservedBalanceUnderflow { account: AccountId, asset: AssetId },
}
