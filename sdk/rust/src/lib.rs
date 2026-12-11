//! Blocking Rust client for the trusted Lightfin venue gateway protocol.
//!
//! # Check an engine endpoint
//!
//! ```no_run
//! use std::time::Duration;
//! use lightfin_venue_sdk::Client;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let endpoint = "127.0.0.1:9000".parse()?;
//! let mut client = Client::connect(&[endpoint])?;
//! let health = client.health(Duration::from_secs(2))?;
//! println!("ready={} leader={}", health.ready, health.is_leader);
//! # Ok(())
//! # }
//! ```
//!
//! # Send commands
//!
//! Give each command worker a [Client] and keep one durable sequencer per
//! gateway ID. With the default `outbox` feature, the
//! `outbox::Outbox` command log persists requests before sending and saves
//! their committed receipts. Gateways with their own transactional command
//! store can encode a [Batch] and send it with [Client::exchange].
//!
//! Retry an uncertain operation using the same gateway ID, sequence, and
//! request bytes. A `Response::Committed` reply can report either a
//! successful command or a business rejection.
//!
//! # Receive events
//!
//! Use a [MarketFeed] for public book and trade events and a [PrivateFeed] for
//! account effects. On a [Discontinuity], recover from your last fully applied
//! WAL record using the venue's replay service before applying live events.
//! Use the [wire protocol](../lightfin_protocol/index.html) reference for
//! command, reply, and event types exposed through `wire`.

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

/// A local transport or codec failure, or a protocol response that interrupted an exchange.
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
    /// The exchange deadline elapsed. The engine may have committed some or all of the batch.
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
