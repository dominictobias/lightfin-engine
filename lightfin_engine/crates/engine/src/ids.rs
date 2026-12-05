use serde::{Deserialize, Serialize};

use std::fmt;

pub const SCALE: u64 = 100_000_000;
pub type Price = u64;
pub type Quantity = u64;
pub type LevelQuantity = u128;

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

/// A venue-assigned trading account used for order ownership and matching.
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
/// Each session owns one monotonic sequence, so a retry is recognised by
/// `(venue, sequence)` alone.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[repr(transparent)]
pub struct VenueId(pub u32);

impl fmt::Display for VenueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A venue-assigned command identity, unique within its session's stream.
/// Retrying an identical `CommandId` replays the recorded outcome instead of
/// matching again.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct CommandId {
    pub venue: VenueId,
    pub sequence: u64,
}

impl CommandId {
    pub const fn new(venue: VenueId, sequence: u64) -> Self {
        Self { venue, sequence }
    }

    /// Convenience constructor for tests and local tools using venue zero.
    pub const fn from_u64(sequence: u64) -> Self {
        Self::new(VenueId(0), sequence)
    }
}

impl fmt::Display for CommandId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.venue, self.sequence)
    }
}

/// A venue-assigned order identity. Distinct from [`CommandId`] because
/// several commands (place, then cancel) act on one order.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct OrderId {
    pub venue: VenueId,
    pub sequence: u64,
}

impl OrderId {
    pub const fn new(venue: VenueId, sequence: u64) -> Self {
        Self { venue, sequence }
    }

    /// Convenience constructor for tests and local tools using venue zero.
    pub const fn from_u64(sequence: u64) -> Self {
        Self::new(VenueId(0), sequence)
    }
}

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.venue, self.sequence)
    }
}
