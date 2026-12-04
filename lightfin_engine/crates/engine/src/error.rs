use crate::accounting::{CommandId, MarketId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Why a command was refused.
///
/// Every variant is a deterministic function of the command and the state it
/// met, so a rejection journalled before a crash is reproduced exactly by
/// replay. Rejections are durable outcomes, not transient failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum Rejection {
    #[error("unknown market {0}")]
    UnknownMarket(MarketId),
    #[error("price must be a positive multiple of the market's tick size")]
    InvalidPrice,
    #[error("quantity must be a positive multiple of the market's lot size")]
    InvalidQuantity,
    #[error("quantity is below the market's minimum order size")]
    BelowMinimumSize,
    #[error("quantity exceeds the market's maximum order quantity")]
    AboveMaximumQuantity,
    #[error("price is outside the market's collar")]
    OutsidePriceCollar,
    #[error("insufficient available balance")]
    InsufficientFunds,
    #[error("order id already exists")]
    DuplicateOrder,
    #[error("order not found")]
    OrderNotFound,
    #[error("order belongs to another account")]
    NotOrderOwner,
    #[error("the book is at its configured order capacity")]
    OrderCapacity,
    #[error("the book is at its configured price-level capacity")]
    PriceLevelCapacity,
    #[error("a post-only order would have taken liquidity")]
    WouldTakeLiquidity,
    #[error("a fill-or-kill order could not be filled in full")]
    NotFillable,
    #[error("invalid combination of order type and time in force")]
    InvalidOrderOptions,
    #[error("amount must be strictly positive")]
    InvalidAmount,
    #[error("the amount exceeds an account balance or asset funding limit")]
    BalanceOverflow,
    #[error("the order exceeds the maker visit or WAL record size limit")]
    OrderWorkLimit,
    #[error("market {0} is paused or retired")]
    MarketUnavailable(MarketId),
    #[error("market {0} already exists or its symbol is reserved")]
    DuplicateMarket(MarketId),
    #[error("invalid market definition for {0}")]
    InvalidMarketDefinition(MarketId),
    #[error("invalid market status transition for {0}")]
    InvalidMarketTransition(MarketId),
    #[error("market {0} still has open orders")]
    MarketHasOpenOrders(MarketId),
}

/// Errors that are *not* durable outcomes: they mean the caller misused the
/// engine, or the engine can no longer safely serve traffic.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("wal error: {0}")]
    Wal(#[from] wal::WalError),

    #[error("failed to encode a durable record: {0}")]
    Encode(postcard::Error),

    #[error("failed to decode a durable record at sequence {sequence}: {source}")]
    Decode {
        sequence: u64,
        source: postcard::Error,
    },

    #[error("durable record at sequence {sequence} has unsupported version {version}")]
    UnsupportedVersion { sequence: u64, version: u16 },

    #[error("durable record at sequence {sequence} is empty")]
    EmptyRecord { sequence: u64 },

    #[error(
        "this wal belongs to a different venue or market configuration: recorded {recorded}, \
         configured {configured}"
    )]
    FingerprintMismatch {
        recorded: String,
        configured: String,
    },

    #[error("replaying record at sequence {sequence} failed: {reason}")]
    Replay { sequence: u64, reason: String },

    #[error("invalid venue configuration: {0}")]
    Config(String),

    #[error(
        "the engine is poisoned: a durable append failed at sequence {sequence}, so in-memory \
         state may be ahead of the log; restart to recover from the log"
    )]
    Poisoned { sequence: u64 },

    #[error(
        "command {0} is older than this venue's retained command window; its outcome can no \
         longer be replayed"
    )]
    CommandExpired(CommandId),

    #[error(
        "a replicated engine's checkpoint is driven by the consensus layer, which owns the \
         snapshot boundary and the covered log segments"
    )]
    ReplicatedCheckpoint,
}

/// Why the engine cannot currently serve a committed point-in-time read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ReadError {
    #[error("unknown market {0}")]
    UnknownMarket(MarketId),

    #[error("engine is poisoned at WAL sequence {sequence}")]
    Poisoned { sequence: u64 },

    #[error(
        "engine state is not yet committed: applied through {applied_through}, committed through {committed_through}"
    )]
    NotCommitted {
        applied_through: u64,
        committed_through: u64,
    },

    #[error("the WAL writer has failed")]
    WalFailed,
}
