use serde::{Deserialize, Serialize};

use std::fmt;

pub const SCALE: u64 = 100_000_000;
/// A ledger value (balances, holds, funding). Deliberately wider than
/// [`Price`]/[`Quantity`]: u64 at the fixed 1e8 scale caps a balance at
/// ~1.8e11 whole units, which cannot even represent a realistic position in a
/// high-supply asset, and makes settlement-credit overflow a reachable
/// engine-poisoning edge. At u128 a fill's quote value (`u64 * u64 / SCALE`)
/// always fits exactly, so notional arithmetic is infallible. Prices and
/// quantities stay u64 so an order-book node still packs into one cache line.
pub type Amount = u128;
pub type Price = u64;
pub type Quantity = u64;
pub type LevelQuantity = u128;

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct AssetId(pub u32);

impl fmt::Display for AssetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct MarketId(pub u16);

impl fmt::Display for MarketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The owner of a balance.
///
/// In the sharded design this was also the routing key, because a balance
/// could only be mutated by the one shard that owned the account. A single
/// instance owns every account under one writer, so this is now nothing more
/// than a balance's name - double-spend is excluded by there being exactly
/// one writer for the whole venue, not by a hash partition.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct AccountId(pub u64);

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A connected order-entry session.
///
/// Client identity is what makes command dedupe possible without a
/// distributed producer/epoch scheme: each session owns one monotonic
/// sequence, so a retry is recognised by `(client, sequence)` alone.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct ClientId(pub u32);

impl fmt::Display for ClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A client-assigned command identity, unique within its session's stream.
/// Retrying an identical `CommandId` replays the recorded outcome instead of
/// matching again.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct CommandId {
    pub client: ClientId,
    pub sequence: u64,
}

impl CommandId {
    pub const fn new(client: ClientId, sequence: u64) -> Self {
        Self { client, sequence }
    }

    /// Convenience constructor for tests and local tools using client zero.
    pub const fn from_u64(sequence: u64) -> Self {
        Self::new(ClientId(0), sequence)
    }
}

impl fmt::Display for CommandId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.client, self.sequence)
    }
}

/// A client-assigned order identity. Distinct from [`CommandId`] because
/// several commands (place, then cancel) act on one order.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct OrderId {
    pub client: ClientId,
    pub sequence: u64,
}

impl OrderId {
    pub const fn new(client: ClientId, sequence: u64) -> Self {
        Self { client, sequence }
    }

    /// Convenience constructor for tests and local tools using client zero.
    pub const fn from_u64(sequence: u64) -> Self {
        Self::new(ClientId(0), sequence)
    }
}

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.client, self.sequence)
    }
}

/// A hold on a balance.
///
/// The sharded design needed a `(producer, epoch, sequence)` triple here so a
/// crashed market-service could be fenced off and its orphaned holds
/// reclaimed. A single instance allocates reservations from its own durable
/// counter, and a hold cannot outlive the process that owns it, so a plain
/// monotonic integer is sufficient.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct ReservationId(pub u64);

impl fmt::Display for ReservationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
