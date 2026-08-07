//! Pure, IO-free accounting state machine for every account in the venue.
//!
//! This crate has no notion of network, disk, or partitioning - it only knows
//! how to move value between balances and report what happened. Everything
//! about durability (WAL), recovery, and matching lives in `engine`, which
//! wraps this crate.
//!
//! Because every method is a pure function of `(state, arguments) -> (state,
//! Result<_, CoreError>)`, replaying the same durable records from the same
//! starting snapshot always reproduces the same state - that is what makes
//! crash recovery deterministic.
//!
//! ## Differences from the sharded design
//!
//! There is no `shard_for_account` routing, no producer epoch registration or
//! retirement, no acknowledgement watermark, and no per-command idempotency
//! cache. Those existed to make a *remote* accounting service safe to retry
//! against and to bound the memory that safety cost. A single instance
//! settles inline under one durable record, so the only dedupe that remains
//! is at the client boundary in `engine`.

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
