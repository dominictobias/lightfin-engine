//! Durable engine state and the one function that mutates it.
//!
//! [`EngineState::apply`] is the *only* place books and command outcomes change. The
//! live path computes a plan, journals it, and then calls `apply`; recovery
//! decodes the same record and calls the same `apply`. There is deliberately
//! no second mutation path, because two paths would have to be proven equal -
//! and that proof is exactly what crash-consistency bugs hide behind.

use std::collections::VecDeque;

use crate::config::{Market, VenueConfig};
use crate::ids::{AccountId, CommandId, MarketId, OrderId, Price, Quantity, VenueId};
use crate::matching::{MatchingConfig, OrderBook, OrderSide};
use ahash::AHashMap;
use serde::{Deserialize, Serialize};

use crate::error::Rejection;
use crate::record::{AmendedRecord, Disposition, MarketChange, MarketStatus, PlacedRecord, Record};

const MARKET_SYMBOL_BYTES: usize = 24;
// Limit the book allocation a single live listing can request on every voter.
const MAX_LISTED_ORDERS: u32 = 1_000_000;
const MAX_LISTED_LEVELS: u32 = 100_000;
const SNAPSHOT_HEADER: &[u8] = b"lightfin-state\x06";

pub struct Books {
    markets: AHashMap<MarketId, MarketBook>,
}

pub(crate) struct MarketBook {
    pub definition: Market,
    pub status: MarketStatus,
    pub book: Option<OrderBook>,
}

impl MarketBook {
    fn new(definition: Market, status: MarketStatus) -> Result<Self, String> {
        let book = if status == MarketStatus::Retired {
            None
        } else {
            Some(
                OrderBook::new(MatchingConfig {
                    max_orders: definition.max_orders as usize,
                    max_price_levels: definition.max_price_levels as usize,
                })
                .map_err(|error| format!("market {}: {error:?}", definition.symbol))?,
            )
        };
        Ok(Self {
            definition,
            status,
            book,
        })
    }
}

impl Books {
    pub(crate) fn market(&self, market_id: MarketId) -> Option<&MarketBook> {
        self.markets.get(&market_id)
    }

    pub(crate) fn markets(&self) -> impl Iterator<Item = &MarketBook> {
        self.markets.values()
    }

    pub fn get(&self, market_id: MarketId) -> Option<&OrderBook> {
        self.market(market_id)?.book.as_ref()
    }

    pub fn get_mut(&mut self, market_id: MarketId) -> Option<&mut OrderBook> {
        self.markets.get_mut(&market_id)?.book.as_mut()
    }

    fn active_book_mut(&mut self, market_id: MarketId) -> Result<&mut OrderBook, String> {
        let market = self
            .markets
            .get_mut(&market_id)
            .ok_or_else(|| format!("unknown market {market_id}"))?;
        if market.status != MarketStatus::Active {
            return Err(format!("order entry in inactive market {market_id}"));
        }
        Ok(market.book.as_mut().expect("active market has a book"))
    }

    pub(crate) fn validate_change(&self, change: &MarketChange) -> Result<(), Rejection> {
        match change {
            MarketChange::List(definition) => {
                let id = definition.id;
                let valid_name = |name: &str, max: usize| {
                    !name.trim().is_empty() && name.len() <= max && !name.contains('\0')
                };
                if definition.validate().is_err()
                    || !valid_name(&definition.symbol, MARKET_SYMBOL_BYTES)
                    || definition.max_orders > MAX_LISTED_ORDERS
                    || definition.max_price_levels > MAX_LISTED_LEVELS
                {
                    return Err(Rejection::InvalidMarketDefinition(id));
                }
                if self.markets.contains_key(&id)
                    || self
                        .markets
                        .values()
                        .any(|market| market.definition.symbol == definition.symbol)
                {
                    return Err(Rejection::DuplicateMarket(id));
                }
            }
            MarketChange::SetStatus { market_id, status } => {
                let id = *market_id;
                let market = self.market(id).ok_or(Rejection::UnknownMarket(id))?;
                match (market.status, status) {
                    (MarketStatus::Active, MarketStatus::Paused)
                    | (MarketStatus::Paused, MarketStatus::Active) => {}
                    (MarketStatus::Paused, MarketStatus::Retired) => {
                        if self.get(id).is_some_and(|book| !book.is_empty()) {
                            return Err(Rejection::MarketHasOpenOrders(id));
                        }
                    }
                    _ => return Err(Rejection::InvalidMarketTransition(id)),
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MarketOverride {
    /// Absent for markets defined in the bootstrap configuration.
    definition: Option<Market>,
    status: MarketStatus,
}

/// An accepted resting order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenOrder {
    pub order_id: OrderId,
    pub account: AccountId,
    pub market_id: MarketId,
    pub side: OrderSide,
    pub price: Price,
    /// Quantity still resting.
    pub quantity: Quantity,
    /// The WAL sequence at which this order gained book priority. Recovery
    /// rebuilds books in this order so FIFO priority never depends on
    /// hash-map iteration order.
    pub priority_sequence: u64,
}

/// What a venue is told, and what a retry of the same command replays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Placed {
        order_id: OrderId,
        filled_quantity: Quantity,
        resting_quantity: Quantity,
        disposition: Disposition,
    },
    Cancelled {
        order_id: OrderId,
        cancelled_quantity: Quantity,
    },
    Rejected(Rejection),
    MarketChanged {
        market_id: MarketId,
        status: MarketStatus,
    },
    Amended {
        order_id: OrderId,
        previous_quantity: Quantity,
        filled_quantity: Quantity,
        resting_quantity: Quantity,
        priority_retained: bool,
    },
}

/// Bounded per-venue dedupe.
///
/// Dedupe happens once at command ingress and is bounded by a fixed
/// per-venue window.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandLog {
    window: usize,
    venues: AHashMap<VenueId, VenueStream>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct VenueStream {
    /// Sequences at or below this have been compacted out of the window.
    floor: u64,
    outcomes: AHashMap<u64, RecordedOutcome>,
    order: VecDeque<u64>,
    /// Highest command sequence applied for this venue. Protocol ingress
    /// uses this to resume strict sequencing after recovery.
    high_water: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct RecordedOutcome {
    outcome: Outcome,
    wal_sequence: u64,
}

/// Whether a command id can be served without running the command again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    /// Never seen: run it.
    Fresh,
    /// Seen, with this recorded outcome: replay it.
    Known { outcome: Outcome, wal_sequence: u64 },
    /// Older than the retained window: its outcome is gone, so it can neither
    /// be replayed nor safely re-run.
    Expired,
}

impl CommandLog {
    pub fn new(window: usize) -> Self {
        Self {
            window: window.max(1),
            venues: AHashMap::new(),
        }
    }

    pub fn lookup(&self, cmd_id: CommandId) -> Lookup {
        let Some(stream) = self.venues.get(&cmd_id.venue) else {
            return Lookup::Fresh;
        };
        if let Some(recorded) = stream.outcomes.get(&cmd_id.sequence) {
            return Lookup::Known {
                outcome: recorded.outcome,
                wal_sequence: recorded.wal_sequence,
            };
        }
        if cmd_id.sequence <= stream.floor {
            return Lookup::Expired;
        }
        Lookup::Fresh
    }

    fn record(&mut self, cmd_id: CommandId, outcome: Outcome, wal_sequence: u64) {
        let window = self.window;
        let stream = self.venues.entry(cmd_id.venue).or_default();
        stream.high_water = stream.high_water.max(cmd_id.sequence);
        if stream
            .outcomes
            .insert(
                cmd_id.sequence,
                RecordedOutcome {
                    outcome,
                    wal_sequence,
                },
            )
            .is_none()
        {
            stream.order.push_back(cmd_id.sequence);
        }
        while stream.order.len() > window {
            let evicted = stream.order.pop_front().expect("window is non-empty");
            stream.outcomes.remove(&evicted);
            stream.floor = stream.floor.max(evicted);
        }
    }

    pub fn retained(&self) -> usize {
        self.venues.values().map(|stream| stream.order.len()).sum()
    }

    /// Next sequence a strictly ordered protocol venue must send.
    pub fn next_sequence(&self, venue: VenueId) -> u64 {
        self.venues
            .get(&venue)
            .map_or(1, |stream| stream.high_water.saturating_add(1))
    }

    pub(crate) fn high_watermarks(&self) -> impl Iterator<Item = (VenueId, u64)> + '_ {
        self.venues
            .iter()
            .map(|(&venue, stream)| (venue, stream.high_water))
    }
}

/// Everything a snapshot must contain to reconstruct the engine.
///
/// Books are *not* in here: they are rebuilt from `open_orders` in
/// `priority_sequence` order, which keeps the snapshot free of the book's
/// internal slab indexes and makes recovery independent of them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineState {
    pub fingerprint: [u8; 32],
    open_orders: AHashMap<OrderId, OpenOrder>,
    commands: CommandLog,
    /// Highest WAL sequence this state has applied.
    pub applied_through: u64,
    // Stored in the versioned market snapshot payload.
    market_overrides: AHashMap<MarketId, MarketOverride>,
}

impl EngineState {
    pub fn new(fingerprint: [u8; 32], command_window: usize) -> Self {
        Self {
            fingerprint,
            open_orders: AHashMap::new(),
            commands: CommandLog::new(command_window),
            applied_through: 0,
            market_overrides: AHashMap::new(),
        }
    }

    pub(crate) fn encode_snapshot(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_extend(self, SNAPSHOT_HEADER.to_vec())
    }

    pub(crate) fn decode_snapshot(bytes: &[u8]) -> Result<Self, postcard::Error> {
        let payload = bytes
            .strip_prefix(SNAPSHOT_HEADER)
            .ok_or(postcard::Error::DeserializeBadEncoding)?;
        let (state, remaining) = postcard::take_from_bytes(payload)?;
        if !remaining.is_empty() {
            return Err(postcard::Error::DeserializeBadEncoding);
        }
        Ok(state)
    }

    pub fn open_order(&self, order_id: &OrderId) -> Option<&OpenOrder> {
        self.open_orders.get(order_id)
    }

    pub fn open_order_count(&self) -> usize {
        self.open_orders.len()
    }

    pub fn open_orders(&self) -> impl Iterator<Item = &OpenOrder> {
        self.open_orders.values()
    }

    pub fn lookup(&self, cmd_id: CommandId) -> Lookup {
        self.commands.lookup(cmd_id)
    }

    pub fn commands(&self) -> &CommandLog {
        &self.commands
    }

    pub fn next_sequence(&self, venue: VenueId) -> u64 {
        self.commands.next_sequence(venue)
    }

    /// Rebuilds every book from the open orders this state holds.
    ///
    /// Orders are inserted in `(priority_sequence, order_id)` order, which is
    /// the exact order they originally gained priority in, so a recovered
    /// book has byte-identical FIFO behaviour to the one that was lost.
    pub fn rebuild_books(&self, venue: &VenueConfig) -> Result<Books, String> {
        let mut books = Books {
            markets: AHashMap::with_capacity(venue.markets.len() + self.market_overrides.len()),
        };
        for definition in &venue.markets {
            let status = self
                .market_overrides
                .get(&definition.id)
                .map_or(MarketStatus::Active, |entry| entry.status);
            books
                .markets
                .insert(definition.id, MarketBook::new(definition.clone(), status)?);
        }
        for (&id, entry) in &self.market_overrides {
            if let Some(definition) = &entry.definition {
                if definition.id != id || books.market(id).is_some() {
                    return Err(format!("invalid listed market {id} in snapshot"));
                }
                books
                    .markets
                    .insert(id, MarketBook::new(definition.clone(), entry.status)?);
            } else if books.market(id).is_none() {
                return Err(format!("snapshot references unknown market {id}"));
            }
        }
        let mut ordered: Vec<&OpenOrder> = self.open_orders.values().collect();
        ordered.sort_unstable_by_key(|order| (order.priority_sequence, order.order_id));
        for order in ordered {
            let market = books.markets.get_mut(&order.market_id).ok_or_else(|| {
                format!("open order refers to unknown market {}", order.market_id)
            })?;
            let book = market.book.as_mut().ok_or_else(|| {
                format!("open order refers to retired market {}", order.market_id)
            })?;
            book.insert_resting(
                order.order_id,
                order.account,
                order.side,
                order.price,
                order.quantity,
            );
        }
        Ok(books)
    }

    /// Applies one durable record to books and command outcomes.
    ///
    /// This is total with respect to a record the engine itself produced: any
    /// error here means the log and the code that wrote it disagree, which is
    /// a corruption signal, not a business rejection.
    pub fn apply(
        &mut self,
        books: &mut Books,
        record: &Record,
        sequence: u64,
    ) -> Result<(), String> {
        match record {
            Record::Binding { fingerprint } => {
                if *fingerprint != self.fingerprint {
                    return Err("binding record does not match the configured venue".to_string());
                }
            }
            Record::Placed(placed) => {
                self.apply_placed(books.active_book_mut(placed.market_id)?, placed, sequence)?;
                self.commands.record(
                    placed.cmd_id,
                    Outcome::Placed {
                        order_id: placed.order_id,
                        filled_quantity: placed.fills.iter().map(|fill| fill.quantity).sum(),
                        resting_quantity: placed.resting_quantity,
                        disposition: placed.disposition,
                    },
                    sequence,
                );
            }
            Record::Amended(amended) => self.apply_amended(books, amended, sequence)?,
            Record::Cancelled(cancelled) => {
                let open = self
                    .open_orders
                    .remove(&cancelled.order_id)
                    .ok_or_else(|| format!("cancel of unknown order {}", cancelled.order_id))?;
                if open.account != cancelled.account
                    || open.market_id != cancelled.market_id
                    || open.quantity != cancelled.cancelled_quantity
                {
                    return Err(format!(
                        "cancel record does not match open order {}",
                        cancelled.order_id
                    ));
                }
                let book = books
                    .get_mut(cancelled.market_id)
                    .ok_or_else(|| format!("unknown market {}", cancelled.market_id))?;
                book.cancel(cancelled.order_id)
                    .map_err(|error| format!("cancel {}: {error:?}", cancelled.order_id))?;
                self.commands.record(
                    cancelled.cmd_id,
                    Outcome::Cancelled {
                        order_id: cancelled.order_id,
                        cancelled_quantity: cancelled.cancelled_quantity,
                    },
                    sequence,
                );
            }
            Record::MarketChanged { cmd_id, change } => {
                books
                    .validate_change(change)
                    .map_err(|error| error.to_string())?;
                let market_id = change.market_id();
                let status = change.status();
                match change {
                    MarketChange::List(definition) => {
                        books
                            .markets
                            .insert(market_id, MarketBook::new(definition.clone(), status)?);
                        self.market_overrides.insert(
                            market_id,
                            MarketOverride {
                                definition: Some(definition.clone()),
                                status,
                            },
                        );
                    }
                    MarketChange::SetStatus { .. } => {
                        let market = books.markets.get_mut(&market_id).expect("validated market");
                        market.status = status;
                        if status == MarketStatus::Retired {
                            market.book = None;
                        }
                        self.market_overrides
                            .entry(market_id)
                            .and_modify(|entry| entry.status = status)
                            .or_insert(MarketOverride {
                                definition: None,
                                status,
                            });
                    }
                }
                self.commands.record(
                    *cmd_id,
                    Outcome::MarketChanged { market_id, status },
                    sequence,
                );
            }
            Record::Rejected { cmd_id, rejection } => {
                self.commands
                    .record(*cmd_id, Outcome::Rejected(*rejection), sequence);
            }
        }
        self.applied_through = sequence;
        Ok(())
    }

    fn apply_placed(
        &mut self,
        book: &mut OrderBook,
        placed: &PlacedRecord,
        sequence: u64,
    ) -> Result<(), String> {
        for fill in &placed.fills {
            let maker = *self
                .open_orders
                .get(&fill.maker_order_id)
                .ok_or_else(|| format!("fill references unknown maker {}", fill.maker_order_id))?;
            if maker.account != fill.maker_account
                || maker.market_id != placed.market_id
                || maker.side == placed.side
                || maker.price != fill.price
            {
                return Err(format!("fill does not match maker {}", fill.maker_order_id));
            }
            let remaining = book
                .consume(fill.maker_order_id, fill.quantity)
                .map_err(|error| format!("consume {}: {error:?}", fill.maker_order_id))?;
            // The recorded remainder is authoritative: replay validates the
            // book it rebuilt against it rather than trusting a
            // recomputation.
            if remaining != fill.maker_remaining_quantity {
                return Err(format!(
                    "maker {} remainder {remaining} disagrees with the recorded {}",
                    fill.maker_order_id, fill.maker_remaining_quantity
                ));
            }
            if remaining == 0 {
                self.open_orders.remove(&fill.maker_order_id);
            } else {
                self.open_orders
                    .get_mut(&fill.maker_order_id)
                    .expect("maker was present")
                    .quantity = remaining;
            }
        }

        if placed.resting_quantity != 0 {
            book.insert_resting(
                placed.order_id,
                placed.account,
                placed.side,
                placed.price,
                placed.resting_quantity,
            );
            self.open_orders.insert(
                placed.order_id,
                OpenOrder {
                    order_id: placed.order_id,
                    account: placed.account,
                    market_id: placed.market_id,
                    side: placed.side,
                    price: placed.price,
                    quantity: placed.resting_quantity,
                    priority_sequence: sequence,
                },
            );
        }

        Ok(())
    }

    fn apply_amended(
        &mut self,
        books: &mut Books,
        amended: &AmendedRecord,
        sequence: u64,
    ) -> Result<(), String> {
        let replacement = &amended.replacement;
        let order_id = replacement.order_id;
        let original = self
            .open_orders
            .get_mut(&order_id)
            .ok_or_else(|| format!("amendment of unknown order {order_id}"))?;
        if original.account != replacement.account
            || original.market_id != replacement.market_id
            || original.side != replacement.side
            || original.quantity != amended.previous_quantity
            || replacement.cmd_id.venue != order_id.venue
            || amended.priority_retained
                != AmendedRecord::retains_priority(
                    original.price,
                    original.quantity,
                    replacement.price,
                    replacement.quantity,
                )
        {
            return Err(format!("amendment does not match open order {order_id}"));
        }
        let book = books.active_book_mut(original.market_id)?;
        let filled_quantity = replacement
            .fills
            .iter()
            .try_fold(0u64, |total, fill| total.checked_add(fill.quantity))
            .ok_or_else(|| format!("amendment fill overflow for {order_id}"))?;
        if replacement.quantity == 0
            || filled_quantity.checked_add(replacement.resting_quantity)
                != Some(replacement.quantity)
            || (amended.priority_retained && !replacement.fills.is_empty())
        {
            return Err(format!("invalid amendment quantities for {order_id}"));
        }
        if amended.priority_retained {
            let reduction = original.quantity - replacement.resting_quantity;
            if reduction > 0 {
                let remaining = book
                    .consume(order_id, reduction)
                    .map_err(|error| format!("reduce {order_id}: {error:?}"))?;
                if remaining != replacement.resting_quantity {
                    return Err(format!("amendment remainder disagrees for {order_id}"));
                }
                original.quantity = remaining;
            }
        } else {
            book.cancel(order_id)
                .map_err(|error| format!("replace {order_id}: {error:?}"))?;
            self.open_orders.remove(&order_id);
            self.apply_placed(book, replacement, sequence)?;
        }

        self.commands.record(
            replacement.cmd_id,
            Outcome::Amended {
                order_id,
                previous_quantity: amended.previous_quantity,
                filled_quantity,
                resting_quantity: replacement.resting_quantity,
                priority_retained: amended.priority_retained,
            },
            sequence,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_command_window_evicts_oldest_first_and_reports_expiry() {
        let mut log = CommandLog::new(2);
        let venue = VenueId(1);
        for sequence in 1..=2 {
            log.record(
                CommandId::new(venue, sequence),
                Outcome::Rejected(Rejection::InvalidQuantity),
                sequence,
            );
        }
        assert!(matches!(
            log.lookup(CommandId::new(venue, 1)),
            Lookup::Known { .. }
        ));

        log.record(
            CommandId::new(venue, 3),
            Outcome::Rejected(Rejection::InvalidQuantity),
            3,
        );
        assert_eq!(log.lookup(CommandId::new(venue, 1)), Lookup::Expired);
        assert!(matches!(
            log.lookup(CommandId::new(venue, 2)),
            Lookup::Known { .. }
        ));
        assert_eq!(log.retained(), 2);
    }

    #[test]
    fn separate_venues_do_not_evict_each_other() {
        let mut log = CommandLog::new(1);
        log.record(
            CommandId::new(VenueId(1), 1),
            Outcome::Rejected(Rejection::InvalidQuantity),
            1,
        );
        log.record(
            CommandId::new(VenueId(2), 1),
            Outcome::Rejected(Rejection::InvalidQuantity),
            2,
        );
        assert!(matches!(
            log.lookup(CommandId::new(VenueId(1), 1)),
            Lookup::Known { .. }
        ));
        assert!(matches!(
            log.lookup(CommandId::new(VenueId(2), 1)),
            Lookup::Known { .. }
        ));
    }

    #[test]
    fn an_unseen_command_inside_the_window_is_fresh() {
        let mut log = CommandLog::new(4);
        log.record(
            CommandId::new(VenueId(1), 5),
            Outcome::Rejected(Rejection::InvalidQuantity),
            7,
        );
        assert_eq!(log.lookup(CommandId::new(VenueId(1), 6)), Lookup::Fresh);
        assert_eq!(log.lookup(CommandId::new(VenueId(9), 1)), Lookup::Fresh);
        assert_eq!(log.next_sequence(VenueId(1)), 6);
        assert_eq!(log.next_sequence(VenueId(9)), 1);
    }
}
