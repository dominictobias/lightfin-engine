//! Durable engine state and the one function that mutates it.
//!
//! [`EngineState::apply`] is the *only* place books and balances change. The
//! live path computes a plan, journals it, and then calls `apply`; recovery
//! decodes the same record and calls the same `apply`. There is deliberately
//! no second mutation path, because two paths would have to be proven equal -
//! and that proof is exactly what crash-consistency bugs hide behind.

use std::collections::VecDeque;

use crate::accounting::{
    AccountId, Amount, AssetId, CommandId, Ledger, MarketId, OrderId, Price, Quantity,
    ReservationId, SCALE, VenueId,
};
use crate::config::{ClearingMode, Market, VenueConfig};
use crate::matching::{MatchingConfig, OrderBook, OrderSide};
use ahash::{AHashMap, AHashSet};
use serde::{Deserialize, Serialize};

use crate::error::Rejection;
use crate::record::{Disposition, MarketChange, MarketStatus, PlacedRecord, Record};

/// The asset identities needed to settle a spot trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketMeta {
    pub base_asset: AssetId,
    pub quote_asset: AssetId,
}

impl From<&Market> for MarketMeta {
    fn from(market: &Market) -> Self {
        Self {
            base_asset: market.base_asset_id,
            quote_asset: market.quote_asset_id,
        }
    }
}

const MARKET_SYMBOL_BYTES: usize = 24;
const ASSET_SYMBOL_BYTES: usize = 16;
// Limit the book allocation a single live listing can request on every voter.
const MAX_LISTED_ORDERS: u32 = 1_000_000;
const MAX_LISTED_LEVELS: u32 = 100_000;
const SNAPSHOT_HEADER: &[u8] = b"lightfin-state\x05";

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

    pub(crate) fn validate_change(&self, change: &MarketChange) -> Result<(), Rejection> {
        match change {
            MarketChange::List(definition) => {
                let id = definition.id;
                let valid_name = |name: &str, max: usize| {
                    !name.trim().is_empty() && name.len() <= max && !name.contains('\0')
                };
                if definition.validate().is_err()
                    || !valid_name(&definition.symbol, MARKET_SYMBOL_BYTES)
                    || (definition.clearing == ClearingMode::Spot
                        && (!valid_name(&definition.base_asset, ASSET_SYMBOL_BYTES)
                            || !valid_name(&definition.quote_asset, ASSET_SYMBOL_BYTES)))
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

/// An accepted resting order, with a reservation for spot markets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenOrder {
    pub order_id: OrderId,
    pub account: AccountId,
    pub market_id: MarketId,
    pub side: OrderSide,
    pub price: Price,
    /// Quantity still resting.
    pub quantity: Quantity,
    pub reservation_id: Option<ReservationId>,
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
        released_amount: Amount,
    },
    VenueCancelled {
        order_id: OrderId,
        cancelled_quantity: Quantity,
    },
    Funded {
        available_after: Amount,
    },
    Rejected(Rejection),
    MarketChanged {
        market_id: MarketId,
        status: MarketStatus,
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
    pub ledger: Ledger,
    open_orders: AHashMap<OrderId, OpenOrder>,
    commands: CommandLog,
    next_reservation: u64,
    /// Highest WAL sequence this state has applied.
    pub applied_through: u64,
    // Stored in the versioned market snapshot payload.
    market_overrides: AHashMap<MarketId, MarketOverride>,
}

impl EngineState {
    pub fn new(fingerprint: [u8; 32], command_window: usize) -> Self {
        Self {
            fingerprint,
            ledger: Ledger::new(),
            open_orders: AHashMap::new(),
            commands: CommandLog::new(command_window),
            next_reservation: 1,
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

    pub fn peek_next_reservation(&self) -> ReservationId {
        ReservationId(self.next_reservation)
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
            if order.reservation_id.is_some() != (market.definition.clearing == ClearingMode::Spot)
            {
                return Err(format!(
                    "open order {} has an invalid clearing mode",
                    order.order_id
                ));
            }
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

    /// Applies one durable record to books, balances, and command outcomes.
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
            Record::Placed(placed) => self.apply_placed(books, placed, sequence)?,
            Record::Cancelled(cancelled) => {
                let open = self
                    .open_orders
                    .remove(&cancelled.order_id)
                    .ok_or_else(|| format!("cancel of unknown order {}", cancelled.order_id))?;
                if open.account != cancelled.account
                    || open.market_id != cancelled.market_id
                    || open.quantity != cancelled.cancelled_quantity
                    || open.reservation_id != cancelled.settlement.map(|spot| spot.reservation_id)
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
                let outcome = if let Some(spot) = cancelled.settlement {
                    let reservation =
                        self.ledger
                            .reservation(&spot.reservation_id)
                            .ok_or_else(|| {
                                format!("cancel of unreserved order {}", cancelled.order_id)
                            })?;
                    if reservation.account != cancelled.account
                        || reservation.asset != spot.reserved_asset
                        || reservation.remaining != spot.released_amount
                    {
                        return Err(format!(
                            "cancel reservation does not match record for {}",
                            cancelled.order_id
                        ));
                    }
                    self.ledger
                        .release(spot.reservation_id)
                        .map_err(|error| format!("release {}: {error}", spot.reservation_id))?;
                    Outcome::Cancelled {
                        order_id: cancelled.order_id,
                        released_amount: spot.released_amount,
                    }
                } else {
                    Outcome::VenueCancelled {
                        order_id: cancelled.order_id,
                        cancelled_quantity: cancelled.cancelled_quantity,
                    }
                };
                self.commands.record(cancelled.cmd_id, outcome, sequence);
            }
            Record::Deposited(funding) => {
                let available_after = self
                    .ledger
                    .deposit(funding.account, funding.asset, funding.amount)
                    .map_err(|error| format!("deposit: {error}"))?;
                self.commands.record(
                    funding.cmd_id,
                    Outcome::Funded { available_after },
                    sequence,
                );
            }
            Record::Withdrawn(funding) => {
                let available_after = self
                    .ledger
                    .withdraw(funding.account, funding.asset, funding.amount)
                    .map_err(|error| format!("withdraw: {error}"))?;
                self.commands.record(
                    funding.cmd_id,
                    Outcome::Funded { available_after },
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

    /// Proves the whole settlement fits before the engine journals it.
    pub(crate) fn preflight_settlement(
        &self,
        placed: &PlacedRecord,
        meta: MarketMeta,
    ) -> Result<(), Rejection> {
        if placed.fills.is_empty() {
            return Ok(());
        }

        // Gross deposits bound any account's starting balance. If there is
        // room above that bound for the entire sweep, all intermediate
        // credits fit. A saturated legacy counter also takes the slow path.
        let quote_bound = quote_amount(Price::MAX, placed.quantity);
        if self.ledger.funding_for(&meta.base_asset).gross_deposited
            <= Amount::MAX - Amount::from(placed.quantity)
            && self.ledger.funding_for(&meta.quote_asset).gross_deposited
                <= Amount::MAX - quote_bound
        {
            return Ok(());
        }

        // Near the limit, track the affected totals in apply order. Repeated
        // fills accumulate on the same account, and a self-trade can spend
        // one asset before crediting that same account on the other leg.
        let maker_side = match placed.side {
            OrderSide::Buy => OrderSide::Sell,
            OrderSide::Sell => OrderSide::Buy,
        };
        let mut totals = AHashMap::new();
        let balance_total = |(account, asset)| {
            self.ledger
                .balance(&account, &asset)
                .total()
                .expect("ledger balance fits")
        };
        for fill in &placed.fills {
            let quote = quote_amount(fill.price, fill.quantity);
            for (account, side) in [
                (fill.maker_account, maker_side),
                (placed.account, placed.side),
            ] {
                let (capture, credit_asset, credit) =
                    settlement_amounts(side, meta, fill.quantity, quote);
                let captured = totals
                    .entry((account, reservation_asset(side, meta)))
                    .or_insert_with_key(|key| balance_total(*key));
                *captured = captured
                    .checked_sub(capture)
                    .expect("the plan funds every fill");
                let credited = totals
                    .entry((account, credit_asset))
                    .or_insert_with_key(|key| balance_total(*key));
                *credited = credited
                    .checked_add(credit)
                    .ok_or(Rejection::BalanceOverflow)?;
            }
        }
        Ok(())
    }

    fn apply_placed(
        &mut self,
        books: &mut Books,
        placed: &PlacedRecord,
        sequence: u64,
    ) -> Result<(), String> {
        let market = books
            .market(placed.market_id)
            .ok_or_else(|| format!("unknown market {}", placed.market_id))?;
        if market.status != MarketStatus::Active {
            return Err(format!("placement in inactive market {}", placed.market_id));
        }
        let meta = MarketMeta::from(&market.definition);
        let settlement = placed.settlement;
        if settlement.is_some() != (market.definition.clearing == ClearingMode::Spot) {
            return Err(format!(
                "invalid clearing mode in placement for {}",
                placed.market_id
            ));
        }
        if let Some(spot) = settlement {
            if spot.base_asset != meta.base_asset
                || spot.quote_asset != meta.quote_asset
                || spot.reserved_asset != reservation_asset(placed.side, meta)
            {
                return Err(format!(
                    "recorded assets for market {} do not match venue configuration",
                    placed.market_id
                ));
            }
            if spot.reservation_id != ReservationId(self.next_reservation) {
                return Err(format!(
                    "reservation {} is out of stream order; expected {}",
                    spot.reservation_id, self.next_reservation
                ));
            }
            self.next_reservation += 1;
            self.ledger
                .reserve(
                    spot.reservation_id,
                    placed.account,
                    spot.reserved_asset,
                    spot.reserved_amount,
                )
                .map_err(|error| format!("reserve for {}: {error}", placed.order_id))?;
        }
        let book = books
            .get_mut(placed.market_id)
            .expect("active market has a book");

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
            if let Some(spot) = settlement {
                let maker_reservation = maker.reservation_id.ok_or_else(|| {
                    format!(
                        "spot fill references unreserved maker {}",
                        fill.maker_order_id
                    )
                })?;
                let quote = quote_amount(fill.price, fill.quantity);
                settle_side(
                    &mut self.ledger,
                    maker.side,
                    maker_reservation,
                    meta,
                    fill.quantity,
                    quote,
                )
                .map_err(|error| format!("maker {} settlement: {error}", fill.maker_order_id))?;
                settle_side(
                    &mut self.ledger,
                    placed.side,
                    spot.reservation_id,
                    meta,
                    fill.quantity,
                    quote,
                )
                .map_err(|error| format!("taker {} settlement: {error}", placed.order_id))?;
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

        if let Some(spot) = settlement {
            if let Some(release) = spot.taker_release {
                self.ledger
                    .release_amount(spot.reservation_id, release)
                    .map_err(|error| format!("taker release for {}: {error}", placed.order_id))?;
            }
            if placed.resting_quantity == 0
                && self.ledger.reservation(&spot.reservation_id).is_some()
            {
                return Err(format!(
                    "order {} left no resting quantity but still holds reservation {}",
                    placed.order_id, spot.reservation_id
                ));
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
                    reservation_id: settlement.map(|spot| spot.reservation_id),
                    priority_sequence: sequence,
                },
            );
        }

        let filled: Quantity = placed.fills.iter().map(|fill| fill.quantity).sum();
        self.commands.record(
            placed.cmd_id,
            Outcome::Placed {
                order_id: placed.order_id,
                filled_quantity: filled,
                resting_quantity: placed.resting_quantity,
                disposition: placed.disposition,
            },
            sequence,
        );
        Ok(())
    }

    /// Accounts currently holding at least one open order. Used by tests and
    /// operator tooling to reconcile holds against resting quantity.
    pub fn accounts_with_open_orders(&self) -> AHashSet<AccountId> {
        self.open_orders
            .values()
            .map(|order| order.account)
            .collect()
    }
}

/// Applies one side of a fill: capture what it gives up, credit what it gets.
fn settle_side(
    ledger: &mut Ledger,
    side: OrderSide,
    reservation_id: ReservationId,
    meta: MarketMeta,
    base_quantity: Quantity,
    quote: Amount,
) -> Result<(), String> {
    let (capture, credit_asset, credit) = settlement_amounts(side, meta, base_quantity, quote);
    ledger
        .capture_and_credit(reservation_id, capture, credit_asset, credit)
        .map_err(|error| error.to_string())
}

fn settlement_amounts(
    side: OrderSide,
    meta: MarketMeta,
    base_quantity: Quantity,
    quote: Amount,
) -> (Amount, AssetId, Amount) {
    match side {
        // A seller gives up base and receives quote.
        OrderSide::Sell => (Amount::from(base_quantity), meta.quote_asset, quote),
        // A buyer gives up quote and receives base.
        OrderSide::Buy => (quote, meta.base_asset, Amount::from(base_quantity)),
    }
}

/// A fill's quote value: `price * quantity / SCALE`.
///
/// Venue validation requires `tick_size * lot_size` to be a multiple of
/// `SCALE`, so for any well-formed order this division is exact - there is no
/// settlement truncation dust. Infallible: a `u64 * u64` product always fits
/// the u128 [`Amount`], which is exactly why amounts are wider than prices.
pub fn quote_amount(price: Price, quantity: Quantity) -> Amount {
    u128::from(price) * u128::from(quantity) / u128::from(SCALE)
}

/// What an order must hold to be good for its full quantity.
///
/// A seller must hold the base it is offering; a buyer must hold the quote it
/// would owe at its worst allowed price (its limit, or a market order's
/// protection price).
pub fn reservation_amount(side: OrderSide, price: Price, quantity: Quantity) -> Amount {
    match side {
        OrderSide::Sell => Amount::from(quantity),
        OrderSide::Buy => quote_amount(price, quantity),
    }
}

/// The asset an order's hold is taken in.
pub fn reservation_asset(side: OrderSide, meta: MarketMeta) -> AssetId {
    match side {
        OrderSide::Sell => meta.base_asset,
        OrderSide::Buy => meta.quote_asset,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_amount_is_exact_for_scaled_inputs() {
        assert_eq!(
            quote_amount(100 * SCALE, 2 * SCALE),
            Amount::from(200 * SCALE)
        );
        // The extreme corner fits the wider Amount instead of overflowing.
        assert_eq!(
            quote_amount(u64::MAX, u64::MAX),
            u128::from(u64::MAX) * u128::from(u64::MAX) / u128::from(SCALE)
        );
    }

    #[test]
    fn a_seller_reserves_base_and_a_buyer_reserves_quote_notional() {
        assert_eq!(
            reservation_amount(OrderSide::Sell, 100 * SCALE, 3 * SCALE),
            Amount::from(3 * SCALE)
        );
        assert_eq!(
            reservation_amount(OrderSide::Buy, 100 * SCALE, 3 * SCALE),
            Amount::from(300 * SCALE)
        );
    }

    #[test]
    fn the_command_window_evicts_oldest_first_and_reports_expiry() {
        let mut log = CommandLog::new(2);
        let venue = VenueId(1);
        for sequence in 1..=2 {
            log.record(
                CommandId::new(venue, sequence),
                Outcome::Funded {
                    available_after: sequence.into(),
                },
                sequence,
            );
        }
        assert!(matches!(
            log.lookup(CommandId::new(venue, 1)),
            Lookup::Known { .. }
        ));

        log.record(
            CommandId::new(venue, 3),
            Outcome::Funded { available_after: 3 },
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
            Outcome::Funded { available_after: 1 },
            1,
        );
        log.record(
            CommandId::new(VenueId(2), 1),
            Outcome::Funded { available_after: 2 },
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
            Outcome::Funded { available_after: 1 },
            7,
        );
        assert_eq!(log.lookup(CommandId::new(VenueId(1), 6)), Lookup::Fresh);
        assert_eq!(log.lookup(CommandId::new(VenueId(9), 1)), Lookup::Fresh);
        assert_eq!(log.next_sequence(VenueId(1)), 6);
        assert_eq!(log.next_sequence(VenueId(9)), 1);
    }
}
