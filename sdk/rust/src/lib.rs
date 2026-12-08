//! Blocking Rust SDK for the Lightfin venue gateway protocol.
//!
//! Use a [Client] for command entry and separate [MarketFeed] and [PrivateFeed]
//! sockets for live events. The optional SQLite outbox persists command
//! identities and committed outcomes for venues without their own command log.

mod batch;
mod client;
mod feed;

#[cfg(feature = "outbox")]
pub mod outbox;

pub use batch::{Batch, MAX_BATCH};
pub use client::{Client, Reply};
pub use feed::{Discontinuity, Feed, MarketFeed, MulticastInterface, PrivateFeed};
pub use lightfin_protocol as wire;

use std::{io, net::SocketAddr};

use thiserror::Error;
use wire::{CodecError, ProtocolErrorCode};

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("invalid command batch: {0}")]
    InvalidBatch(&'static str),
    #[error("at least one engine endpoint is required")]
    NoEndpoints,
    #[error("invalid engine endpoint {0}")]
    InvalidEndpoint(SocketAddr),
    #[error("exchange deadline elapsed")]
    Timeout,
    #[error("exchange timeout is too large")]
    InvalidTimeout,
    #[error("engine refused sequence {sequence}: {code:?}")]
    Refused {
        sequence: u64,
        code: ProtocolErrorCode,
    },
    #[error("engine expects earlier sequence {expected}; replay the original commands")]
    SequenceGap { expected: u64 },
    #[error("engine responded as a follower in term {term}, leader {leader:?}")]
    NotLeader {
        term: u64,
        leader: Option<SocketAddr>,
    },
}
