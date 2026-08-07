//! Pure, IO-free accounting state machine for every account in the venue.
//!
//! This module has no notion of network, disk, or partitioning - it only knows
//! how to move value between balances and report what happened. Everything
//! about durability (WAL), recovery, and matching lives in the parent engine
//! module.
//!
//! Because every method is a pure function of `(state, arguments) -> (state,
//! Result<_, CoreError>)`, replaying the same durable records from the same
//! starting snapshot always reproduces the same state - that is what makes
//! crash recovery deterministic.
//!
//! Accounting settles inline under the engine's durable record. Command
//! idempotency belongs at the client boundary in `engine`, where one identity
//! covers the complete transition.

mod error;
mod ids;
mod ledger;
mod model;

pub use error::CoreError;
pub use ids::{
    AccountId, Amount, AssetId, ClientId, CommandId, LevelQuantity, MarketId, OrderId, Price,
    Quantity, ReservationId, SCALE,
};
pub use ledger::Ledger;
pub use model::{AssetSummary, AssetTotals, Balance, FundingTotals, Reservation};
