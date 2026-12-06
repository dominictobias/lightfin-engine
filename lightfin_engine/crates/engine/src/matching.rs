//! Deterministic, IO-free price/time-priority matching.
//!
//! All storage is allocated by [`OrderBook::new`]. Submitting and cancelling
//! orders only mutates preallocated vectors and hash tables; fills are written
//! into a caller-owned slice. The book deliberately has no accounting or WAL
//! knowledge so the engine can journal a match plan before making it
//! externally visible.
//!
//! ## Supported order types
//!
//! Limit and market orders, GTC/IOC/FOK, post-only, and cancel-newest
//! self-trade prevention.
//!
//! Stop-limit and stop-market orders are deliberately **not** supported.
//! Carrying them meant a second dormant-order slab, a cold trigger-metadata
//! slab, a pair of directional trigger indexes, and - by far the most
//! expensive part - a cascade planner in the durable coordinator that had to
//! defer and replan any command whose match could activate a stop owned by
//! another in-flight command. Venues that need stops can implement them in a
//! gateway that watches the public trade feed and submits an ordinary order on
//! trigger, which keeps that complexity out of the matching core entirely.
//!
//! Good-til-date is likewise not supported: see `engine`'s crate docs.

use crate::ids::{AccountId, OrderId, Price, Quantity};
use ahash::AHashMap;
use serde::{Deserialize, Serialize};

const NONE: u32 = u32::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatchingConfig {
    /// Maximum number of orders resting across both sides of one book.
    pub max_orders: usize,
    /// Maximum number of distinct prices resting across both sides.
    pub max_price_levels: usize,
}

impl Default for MatchingConfig {
    fn default() -> Self {
        Self {
            max_orders: 1_000_000,
            max_price_levels: 100_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderKind {
    Market,
    Limit { price: Price },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeInForce {
    GoodTilCancelled,
    ImmediateOrCancel,
    FillOrKill,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncomingOrder {
    pub order_id: OrderId,
    pub account: AccountId,
    pub side: OrderSide,
    pub quantity: Quantity,
    pub kind: OrderKind,
    pub time_in_force: TimeInForce,
    /// A post-only order is rejected when any part would execute immediately.
    /// It is valid only for GTC limit orders.
    pub post_only: bool,
    /// Cancel-newest self-trade prevention: the walk halts at the first
    /// resting maker owned by the same account, keeping any fills already
    /// matched against other accounts and cancelling the rest of this order
    /// outright rather than resting or skipping past it. The resting maker
    /// is left untouched.
    pub self_trade_prevention: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fill {
    pub maker_order_id: OrderId,
    pub taker_order_id: OrderId,
    /// Always the resting maker's price.
    pub price: Price,
    pub quantity: Quantity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionStatus {
    Filled,
    Resting,
    PartiallyFilledResting,
    Cancelled,
    PartiallyFilledCancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionReport {
    pub status: ExecutionStatus,
    pub filled_quantity: Quantity,
    pub resting_quantity: Quantity,
    pub fill_count: usize,
    /// True when self-trade prevention halted the maker walk, so the caller
    /// can journal/notify the specific reason for a cancellation distinct
    /// from ordinary IOC/FOK/liquidity-exhaustion cancellations.
    pub self_trade_prevented: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelledOrder {
    pub order_id: OrderId,
    pub side: OrderSide,
    pub price: Price,
    pub remaining_quantity: Quantity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchError {
    InvalidConfiguration,
    InvalidQuantity,
    InvalidPrice,
    InvalidOrderOptions,
    DuplicateOrder,
    OrderNotFound,
    OrderCapacity,
    PriceLevelCapacity,
    FillBufferTooSmall { required: usize },
    MakerVisitLimit,
    WouldTakeLiquidity,
    NotFillable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestingOrder {
    pub order_id: OrderId,
    pub side: OrderSide,
    pub price: Price,
    pub remaining_quantity: Quantity,
}

#[derive(Debug, Clone, Copy)]
struct MatchPlan {
    filled_quantity: Quantity,
    fill_count: usize,
    makers_removed: usize,
    levels_removed: usize,
    /// Set when the walk halted early on a same-account maker. Forces the
    /// remainder to cancel rather than rest, overriding the order's own
    /// time-in-force/kind (see [`IncomingOrder::self_trade_prevention`]).
    self_trade_halted: bool,
}

#[derive(Debug, Clone, Copy)]
#[repr(C, align(64))]
struct OrderNode {
    order_id: OrderId,
    /// Self-trade prevention's maker key. Carried here (rather than looked
    /// up) so the maker walk stays O(1) per node with no extra indirection.
    account: AccountId,
    quantity: Quantity,
    price: Price,
    prev: u32,
    next: u32,
    level: u32,
    next_free: u32,
    side: OrderSide,
    occupied: bool,
    _padding: [u8; 6],
}

const _: () = assert!(std::mem::size_of::<OrderNode>() == 64);

impl OrderNode {
    fn free(next_free: u32) -> Self {
        Self {
            order_id: OrderId::from_u64(0),
            account: AccountId(0),
            quantity: 0,
            price: 0,
            prev: NONE,
            next: NONE,
            level: NONE,
            next_free,
            side: OrderSide::Buy,
            occupied: false,
            _padding: [0; 6],
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[repr(C, align(64))]
struct PriceLevel {
    total_quantity: u128,
    price: Price,
    head: u32,
    tail: u32,
    order_count: u32,
    next_free: u32,
    side: OrderSide,
    occupied: bool,
    _padding: [u8; 22],
}

const _: () = assert!(std::mem::size_of::<PriceLevel>() == 64);

impl PriceLevel {
    fn free(next_free: u32) -> Self {
        Self {
            total_quantity: 0,
            price: 0,
            head: NONE,
            tail: NONE,
            order_count: 0,
            next_free,
            side: OrderSide::Buy,
            occupied: false,
            _padding: [0; 22],
        }
    }
}

/// A single-market order book. One instance is constructed per market.
///
/// `bids` and `asks` contain stable price-level slot indexes, best price
/// first. Orders at a level form an intrusive FIFO list. This makes
/// add/cancel/match allocation-free after construction, with O(1) order
/// lookup and maker removal. Creating/removing a price level shifts a bounded
/// index vector; orders themselves never move.
pub struct OrderBook {
    config: MatchingConfig,
    orders: Vec<OrderNode>,
    levels: Vec<PriceLevel>,
    order_index: AHashMap<OrderId, u32>,
    level_index: AHashMap<Price, u32>,
    bids: Vec<u32>,
    asks: Vec<u32>,
    free_order: u32,
    free_level: u32,
}

impl OrderBook {
    pub fn new(config: MatchingConfig) -> Result<Self, MatchError> {
        if config.max_orders == 0
            || config.max_price_levels == 0
            || config.max_orders >= NONE as usize
            || config.max_price_levels >= NONE as usize
        {
            return Err(MatchError::InvalidConfiguration);
        }

        let mut orders = Vec::with_capacity(config.max_orders);
        for index in 0..config.max_orders {
            let next = if index + 1 == config.max_orders {
                NONE
            } else {
                (index + 1) as u32
            };
            orders.push(OrderNode::free(next));
        }
        let mut levels = Vec::with_capacity(config.max_price_levels);
        for index in 0..config.max_price_levels {
            let next = if index + 1 == config.max_price_levels {
                NONE
            } else {
                (index + 1) as u32
            };
            levels.push(PriceLevel::free(next));
        }

        Ok(Self {
            config,
            orders,
            levels,
            order_index: AHashMap::with_capacity(config.max_orders),
            level_index: AHashMap::with_capacity(config.max_price_levels),
            bids: Vec::with_capacity(config.max_price_levels),
            asks: Vec::with_capacity(config.max_price_levels),
            free_order: 0,
            free_level: 0,
        })
    }

    /// Number of occupied order slots.
    pub fn len(&self) -> usize {
        self.order_index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order_index.is_empty()
    }

    pub fn price_level_count(&self) -> usize {
        self.level_index.len()
    }

    pub fn best_bid(&self) -> Option<(Price, u128)> {
        self.best(OrderSide::Buy)
    }

    pub fn best_ask(&self) -> Option<(Price, u128)> {
        self.best(OrderSide::Sell)
    }

    pub fn order(&self, order_id: OrderId) -> Option<RestingOrder> {
        let node = &self.orders[*self.order_index.get(&order_id)? as usize];
        Some(RestingOrder {
            order_id: node.order_id,
            side: node.side,
            price: node.price,
            remaining_quantity: node.quantity,
        })
    }

    /// Computes the result and checks every book-side rejection without
    /// mutating the book.
    pub fn preview(&self, incoming: IncomingOrder) -> Result<ExecutionReport, MatchError> {
        let (plan, will_rest) = self.preflight(incoming, usize::MAX, usize::MAX)?;
        Ok(Self::report(incoming.quantity, plan, will_rest))
    }

    /// Writes the exact maker traversal a later [`Self::execute`] will use,
    /// without mutating the book.
    pub fn preview_fills(
        &self,
        incoming: IncomingOrder,
        fills: &mut [Fill],
    ) -> Result<ExecutionReport, MatchError> {
        self.preview_fills_with_limit(incoming, fills, usize::MAX, false)
    }

    pub(crate) fn preview_fills_with_limit(
        &self,
        incoming: IncomingOrder,
        fills: &mut [Fill],
        maker_visit_limit: usize,
        replacing: bool,
    ) -> Result<ExecutionReport, MatchError> {
        let (plan, will_rest) = if replacing {
            let index = *self
                .order_index
                .get(&incoming.order_id)
                .ok_or(MatchError::OrderNotFound)?;
            let original = &self.orders[index as usize];
            debug_assert_eq!(original.side, incoming.side);
            self.check_acceptance(incoming, true)?;
            // The original is on the same side, so removing it only affects
            // resting capacity. Its level is freed only if it is the sole order.
            let frees_level = self.levels[original.level as usize].order_count == 1;
            self.preflight_plan(incoming, fills.len(), maker_visit_limit, true, frees_level)?
        } else {
            self.preflight(incoming, fills.len(), maker_visit_limit)?
        };
        let mut remaining = incoming.quantity;
        let mut fill_count = 0;
        'levels: for &level_index in self.opposite_levels(incoming.side) {
            let level = &self.levels[level_index as usize];
            if !incoming.crosses(level.price) {
                break;
            }
            let mut node_index = level.head;
            while node_index != NONE && remaining != 0 {
                let maker = self.orders[node_index as usize];
                if incoming.self_trade_prevention && maker.account == incoming.account {
                    break 'levels;
                }
                let quantity = remaining.min(maker.quantity);
                fills[fill_count] = Fill {
                    maker_order_id: maker.order_id,
                    taker_order_id: incoming.order_id,
                    price: maker.price,
                    quantity,
                };
                fill_count += 1;
                remaining -= quantity;
                node_index = maker.next;
            }
            if remaining == 0 {
                break;
            }
        }
        debug_assert_eq!(fill_count, plan.fill_count);
        Ok(Self::report(incoming.quantity, plan, will_rest))
    }

    /// Preflights all rejection conditions before mutating the book.
    pub fn execute(
        &mut self,
        incoming: IncomingOrder,
        fills: &mut [Fill],
    ) -> Result<ExecutionReport, MatchError> {
        self.check_acceptance(incoming, false)?;
        let (plan, will_rest) =
            self.preflight_plan(incoming, fills.len(), usize::MAX, false, false)?;

        let mut remaining = incoming.quantity;
        let mut fill_count = 0;

        // Hoist: find the first crossing level once. Re-lookup only when
        // a level is fully consumed and removed.
        let mut level_index = match self.best_crossing_level(incoming) {
            Some(idx) => idx,
            None => {
                // No crossing levels - either rest or cancel.
                if will_rest {
                    self.insert_resting(
                        incoming.order_id,
                        incoming.account,
                        incoming.side,
                        incoming.limit_price().expect("resting orders are limits"),
                        remaining,
                    );
                }
                return Ok(Self::report(incoming.quantity, plan, will_rest));
            }
        };

        while remaining != 0 {
            let maker_index = self.levels[level_index as usize].head;
            assert!(
                maker_index != NONE,
                "best crossing level {level_index} has no orders"
            );
            let maker = self.orders[maker_index as usize];
            if incoming.self_trade_prevention && maker.account == incoming.account {
                // Cancel-newest: stop the walk at the first self-owned
                // maker. Fills already matched against other accounts
                // stand; the rest of this order is cancelled outright
                // (`will_rest` already reflects that - see `plan`).
                break;
            }
            let quantity = remaining.min(maker.quantity);

            // Release-mode bounds protection: plan/execute divergence
            // indicates a logic bug and must not silently corrupt memory.
            assert!(
                fill_count < fills.len(),
                "fill buffer overflow at fill {fill_count}: plan counted {plan_fills}",
                plan_fills = plan.fill_count
            );

            fills[fill_count] = Fill {
                maker_order_id: maker.order_id,
                taker_order_id: incoming.order_id,
                price: maker.price,
                quantity,
            };
            fill_count += 1;
            remaining -= quantity;

            // Determine whether this maker's level will be emptied *before*
            // consuming, so we know whether to re-lookup the next level.
            let level_emptied = maker.next == NONE && quantity >= maker.quantity;
            self.consume_maker(maker_index, quantity);

            if level_emptied && remaining != 0 {
                level_index = match self.best_crossing_level(incoming) {
                    Some(idx) => idx,
                    None => break,
                };
            }
        }

        assert_eq!(
            fill_count,
            plan.fill_count,
            "plan/execute fill count divergence: plan {plan_fills}, executed {exec_fills}",
            plan_fills = plan.fill_count,
            exec_fills = fill_count
        );
        assert_eq!(
            incoming.quantity - remaining,
            plan.filled_quantity,
            "plan/execute filled quantity divergence"
        );

        if will_rest {
            self.insert_resting(
                incoming.order_id,
                incoming.account,
                incoming.side,
                incoming.limit_price().expect("resting orders are limits"),
                remaining,
            );
        }

        Ok(Self::report(incoming.quantity, plan, will_rest))
    }

    pub fn cancel(&mut self, order_id: OrderId) -> Result<CancelledOrder, MatchError> {
        let node_index = *self
            .order_index
            .get(&order_id)
            .ok_or(MatchError::OrderNotFound)?;
        let node = self.orders[node_index as usize];
        let level_index = node.level;

        if node.prev == NONE {
            self.levels[level_index as usize].head = node.next;
        } else {
            self.orders[node.prev as usize].next = node.next;
        }
        if node.next == NONE {
            self.levels[level_index as usize].tail = node.prev;
        } else {
            self.orders[node.next as usize].prev = node.prev;
        }
        let level = &mut self.levels[level_index as usize];
        level.total_quantity -= u128::from(node.quantity);
        level.order_count -= 1;
        self.order_index.remove(&order_id);
        self.release_order_slot(node_index);
        if self.levels[level_index as usize].order_count == 0 {
            self.remove_level(level_index);
        }

        Ok(CancelledOrder {
            order_id,
            side: node.side,
            price: node.price,
            remaining_quantity: node.quantity,
        })
    }

    /// Applies one recorded execution against a named maker, returning the
    /// maker's remaining quantity.
    ///
    /// This is how a durable plan is replayed into the book: the engine
    /// computes fills once with [`Self::preview_fills`], journals them, and
    /// then applies exactly those fills - on the live path and during
    /// recovery alike - rather than rerunning price discovery and hoping it
    /// lands the same way twice.
    ///
    /// Unlike the internal maker walk this does not assume the maker is at
    /// its level's FIFO head, so it stays correct if a caller ever applies a
    /// plan out of order.
    pub fn consume(
        &mut self,
        order_id: OrderId,
        quantity: Quantity,
    ) -> Result<Quantity, MatchError> {
        if quantity == 0 {
            return Err(MatchError::InvalidQuantity);
        }
        let node_index = *self
            .order_index
            .get(&order_id)
            .ok_or(MatchError::OrderNotFound)?;
        let node = self.orders[node_index as usize];
        if quantity > node.quantity {
            return Err(MatchError::InvalidQuantity);
        }
        if quantity < node.quantity {
            self.orders[node_index as usize].quantity -= quantity;
            self.levels[node.level as usize].total_quantity -= u128::from(quantity);
            return Ok(node.quantity - quantity);
        }
        self.cancel(order_id)?;
        Ok(0)
    }

    fn validate(&self, incoming: IncomingOrder) -> Result<(), MatchError> {
        if incoming.quantity == 0 {
            return Err(MatchError::InvalidQuantity);
        }
        if matches!(incoming.kind, OrderKind::Limit { price: 0 }) {
            return Err(MatchError::InvalidPrice);
        }
        if incoming.post_only
            && (!matches!(incoming.kind, OrderKind::Limit { .. })
                || incoming.time_in_force != TimeInForce::GoodTilCancelled)
        {
            return Err(MatchError::InvalidOrderOptions);
        }
        if incoming.kind == OrderKind::Market
            && incoming.time_in_force == TimeInForce::GoodTilCancelled
        {
            return Err(MatchError::InvalidOrderOptions);
        }
        Ok(())
    }

    /// Common acceptance checks shared by [`Self::preflight`] and
    /// [`Self::execute`]. These are O(1) and must pass before any book
    /// mutation.
    fn check_acceptance(&self, incoming: IncomingOrder, replacing: bool) -> Result<(), MatchError> {
        self.validate(incoming)?;
        if !replacing && self.order_index.contains_key(&incoming.order_id) {
            return Err(MatchError::DuplicateOrder);
        }
        if incoming.post_only && self.best_crossing_level(incoming).is_some() {
            return Err(MatchError::WouldTakeLiquidity);
        }
        Ok(())
    }

    fn preflight(
        &self,
        incoming: IncomingOrder,
        fill_capacity: usize,
        maker_visit_limit: usize,
    ) -> Result<(MatchPlan, bool), MatchError> {
        self.check_acceptance(incoming, false)?;
        self.preflight_plan(incoming, fill_capacity, maker_visit_limit, false, false)
    }

    /// Post-acceptance preflight: computes the match plan and validates
    /// FOK fillability, buffer capacity, and resting capacity.
    fn preflight_plan(
        &self,
        incoming: IncomingOrder,
        fill_capacity: usize,
        maker_visit_limit: usize,
        frees_order: bool,
        frees_level: bool,
    ) -> Result<(MatchPlan, bool), MatchError> {
        let plan = self.plan(incoming, maker_visit_limit)?;
        if incoming.time_in_force == TimeInForce::FillOrKill
            && plan.filled_quantity != incoming.quantity
        {
            return Err(MatchError::NotFillable);
        }
        if fill_capacity < plan.fill_count {
            return Err(MatchError::FillBufferTooSmall {
                required: plan.fill_count,
            });
        }

        let remainder = incoming.quantity - plan.filled_quantity;
        // Self-trade prevention cancels the remainder outright: it never
        // rests, regardless of the order's own kind/time-in-force.
        let will_rest = remainder != 0
            && !plan.self_trade_halted
            && matches!(incoming.kind, OrderKind::Limit { .. })
            && incoming.time_in_force == TimeInForce::GoodTilCancelled;
        if will_rest {
            let price = incoming.limit_price().expect("resting orders are limits");
            if !frees_order && self.free_order == NONE && plan.makers_removed == 0 {
                return Err(MatchError::OrderCapacity);
            }
            if !frees_level
                && !self.has_level(price)
                && self.free_level == NONE
                && plan.levels_removed == 0
            {
                return Err(MatchError::PriceLevelCapacity);
            }
        }
        Ok((plan, will_rest))
    }

    fn report(incoming_quantity: Quantity, plan: MatchPlan, will_rest: bool) -> ExecutionReport {
        let remaining = incoming_quantity - plan.filled_quantity;
        let status = if remaining == 0 {
            ExecutionStatus::Filled
        } else if will_rest && plan.filled_quantity == 0 {
            ExecutionStatus::Resting
        } else if will_rest {
            ExecutionStatus::PartiallyFilledResting
        } else if plan.filled_quantity == 0 {
            ExecutionStatus::Cancelled
        } else {
            ExecutionStatus::PartiallyFilledCancelled
        };
        ExecutionReport {
            status,
            filled_quantity: plan.filled_quantity,
            resting_quantity: if will_rest { remaining } else { 0 },
            fill_count: plan.fill_count,
            self_trade_prevented: plan.self_trade_halted,
        }
    }

    fn plan(
        &self,
        incoming: IncomingOrder,
        maker_visit_limit: usize,
    ) -> Result<MatchPlan, MatchError> {
        if incoming.post_only {
            return Ok(MatchPlan {
                filled_quantity: 0,
                fill_count: 0,
                makers_removed: 0,
                levels_removed: 0,
                self_trade_halted: false,
            });
        }
        let levels = self.opposite_levels(incoming.side);
        let mut remaining = incoming.quantity;
        let mut fill_count = 0;
        let mut makers_removed = 0;
        let mut levels_removed = 0;
        let mut self_trade_halted = false;

        'levels: for &level_index in levels {
            let level = &self.levels[level_index as usize];
            if !incoming.crosses(level.price) {
                break;
            }
            // A level is removed only when the taker's remaining quantity
            // (before consuming any node in this level) can absorb the
            // level's entire total *and* the walk does not halt on a
            // same-account maker partway through - which can only be known
            // by actually walking the level below, so the increment is
            // applied after the loop and skipped entirely on a halt.
            let would_absorb_level = u128::from(remaining) >= level.total_quantity;
            let mut node_index = level.head;
            while node_index != NONE && remaining != 0 {
                // Every prior visit produced a fill. Self-trade prevention
                // can spend the final visit and then end the walk.
                if fill_count == maker_visit_limit {
                    return Err(MatchError::MakerVisitLimit);
                }
                let node = &self.orders[node_index as usize];
                if incoming.self_trade_prevention && node.account == incoming.account {
                    self_trade_halted = true;
                    break 'levels;
                }
                fill_count += 1;
                if remaining >= node.quantity {
                    remaining -= node.quantity;
                    makers_removed += 1;
                } else {
                    remaining = 0;
                }
                node_index = node.next;
            }
            if would_absorb_level {
                levels_removed += 1;
            }
            if remaining == 0 {
                break;
            }
        }
        Ok(MatchPlan {
            filled_quantity: incoming.quantity - remaining,
            fill_count,
            makers_removed,
            levels_removed,
            self_trade_halted,
        })
    }

    fn best_crossing_level(&self, incoming: IncomingOrder) -> Option<u32> {
        let level_index = *self.opposite_levels(incoming.side).first()?;
        incoming
            .crosses(self.levels[level_index as usize].price)
            .then_some(level_index)
    }

    fn consume_maker(&mut self, node_index: u32, quantity: Quantity) {
        // Capture the node before any mutation so reads are unambiguous.
        let node = self.orders[node_index as usize];
        let level_index = node.level;

        self.orders[node_index as usize].quantity -= quantity;
        self.levels[level_index as usize].total_quantity -= u128::from(quantity);

        if node.quantity > quantity {
            // Partially filled - maker stays at head with reduced quantity.
            return;
        }

        // Fully consumed - unlink from the level's FIFO list.
        assert!(
            node.prev == NONE,
            "matching always consumes the FIFO head; node {node_index} has prev={prev}",
            prev = node.prev
        );
        self.levels[level_index as usize].head = node.next;
        if node.next == NONE {
            self.levels[level_index as usize].tail = NONE;
        } else {
            self.orders[node.next as usize].prev = NONE;
        }
        self.levels[level_index as usize].order_count -= 1;
        self.order_index.remove(&node.order_id);
        self.release_order_slot(node_index);
        if self.levels[level_index as usize].order_count == 0 {
            self.remove_level(level_index);
        }
    }

    /// Inserts a resting order at the tail of its price level's FIFO.
    ///
    /// Public so the engine's recovery can rebuild a book from durable open
    /// orders in priority order without replaying price discovery.
    pub fn insert_resting(
        &mut self,
        order_id: OrderId,
        account: AccountId,
        side: OrderSide,
        price: Price,
        quantity: Quantity,
    ) {
        let level_index = match self.level_index.get(&price).copied() {
            Some(index) => {
                assert_eq!(
                    self.levels[index as usize].side, side,
                    "price {price} already exists on the opposite side"
                );
                index
            }
            None => self.insert_level(side, price),
        };
        let node_index = self.take_order_slot();
        let tail = self.levels[level_index as usize].tail;
        self.orders[node_index as usize] = OrderNode {
            order_id,
            account,
            quantity,
            price,
            prev: tail,
            next: NONE,
            level: level_index,
            next_free: NONE,
            side,
            occupied: true,
            _padding: [0; 6],
        };
        if tail == NONE {
            self.levels[level_index as usize].head = node_index;
        } else {
            self.orders[tail as usize].next = node_index;
        }
        let level = &mut self.levels[level_index as usize];
        level.tail = node_index;
        level.order_count += 1;
        level.total_quantity += u128::from(quantity);
        let old = self.order_index.insert(order_id, node_index);
        debug_assert!(old.is_none());
    }

    fn insert_level(&mut self, side: OrderSide, price: Price) -> u32 {
        let level_index = self.take_level_slot();
        self.levels[level_index as usize] = PriceLevel {
            total_quantity: 0,
            price,
            head: NONE,
            tail: NONE,
            order_count: 0,
            next_free: NONE,
            side,
            occupied: true,
            _padding: [0; 22],
        };
        let levels = match side {
            OrderSide::Buy => &mut self.bids,
            OrderSide::Sell => &mut self.asks,
        };
        let position = levels.partition_point(|&index| {
            let existing = self.levels[index as usize].price;
            match side {
                OrderSide::Buy => existing > price,
                OrderSide::Sell => existing < price,
            }
        });
        levels.insert(position, level_index);
        let old = self.level_index.insert(price, level_index);
        debug_assert!(old.is_none());
        level_index
    }

    fn remove_level(&mut self, level_index: u32) {
        let level = self.levels[level_index as usize];
        debug_assert_eq!(level.order_count, 0);
        debug_assert_eq!(level.total_quantity, 0);
        let levels = match level.side {
            OrderSide::Buy => &mut self.bids,
            OrderSide::Sell => &mut self.asks,
        };
        let position = levels.partition_point(|&index| {
            let existing = self.levels[index as usize].price;
            match level.side {
                OrderSide::Buy => existing > level.price,
                OrderSide::Sell => existing < level.price,
            }
        });
        debug_assert_eq!(levels.get(position), Some(&level_index));
        levels.remove(position);
        self.level_index.remove(&level.price);
        self.release_level_slot(level_index);
    }

    fn best(&self, side: OrderSide) -> Option<(Price, u128)> {
        let level_index = *self.side_levels(side).first()?;
        let level = &self.levels[level_index as usize];
        Some((level.price, level.total_quantity))
    }

    fn has_level(&self, price: Price) -> bool {
        self.level_index.contains_key(&price)
    }

    fn side_levels(&self, side: OrderSide) -> &[u32] {
        match side {
            OrderSide::Buy => &self.bids,
            OrderSide::Sell => &self.asks,
        }
    }

    fn opposite_levels(&self, side: OrderSide) -> &[u32] {
        match side {
            OrderSide::Buy => &self.asks,
            OrderSide::Sell => &self.bids,
        }
    }

    fn take_order_slot(&mut self) -> u32 {
        let index = self.free_order;
        debug_assert_ne!(index, NONE);
        self.free_order = self.orders[index as usize].next_free;
        index
    }

    fn release_order_slot(&mut self, index: u32) {
        self.orders[index as usize] = OrderNode::free(self.free_order);
        self.free_order = index;
    }

    fn take_level_slot(&mut self) -> u32 {
        let index = self.free_level;
        debug_assert_ne!(index, NONE);
        self.free_level = self.levels[index as usize].next_free;
        index
    }

    fn release_level_slot(&mut self, index: u32) {
        self.levels[index as usize] = PriceLevel::free(self.free_level);
        self.free_level = index;
    }

    pub fn config(&self) -> MatchingConfig {
        self.config
    }
}

impl IncomingOrder {
    fn limit_price(self) -> Option<Price> {
        match self.kind {
            OrderKind::Market => None,
            OrderKind::Limit { price } => Some(price),
        }
    }

    fn crosses(self, maker_price: Price) -> bool {
        match (self.side, self.kind) {
            (_, OrderKind::Market) => true,
            (OrderSide::Buy, OrderKind::Limit { price }) => maker_price <= price,
            (OrderSide::Sell, OrderKind::Limit { price }) => maker_price >= price,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(value: u64) -> OrderId {
        OrderId::from_u64(value)
    }

    fn account(value: u64) -> AccountId {
        AccountId(value)
    }

    fn book(max_orders: usize, max_price_levels: usize) -> OrderBook {
        OrderBook::new(MatchingConfig {
            max_orders,
            max_price_levels,
        })
        .unwrap()
    }

    fn limit(order_id: u64, side: OrderSide, price: Price, quantity: Quantity) -> IncomingOrder {
        IncomingOrder {
            order_id: id(order_id),
            account: account(0),
            side,
            quantity,
            kind: OrderKind::Limit { price },
            time_in_force: TimeInForce::GoodTilCancelled,
            post_only: false,
            self_trade_prevention: false,
        }
    }

    fn limit_owned(
        order_id: u64,
        owner: u64,
        side: OrderSide,
        price: Price,
        quantity: Quantity,
    ) -> IncomingOrder {
        IncomingOrder {
            account: account(owner),
            ..limit(order_id, side, price, quantity)
        }
    }

    fn limit_stp(
        order_id: u64,
        owner: u64,
        side: OrderSide,
        price: Price,
        quantity: Quantity,
    ) -> IncomingOrder {
        IncomingOrder {
            account: account(owner),
            self_trade_prevention: true,
            ..limit(order_id, side, price, quantity)
        }
    }

    fn execute(book: &mut OrderBook, order: IncomingOrder) -> (ExecutionReport, Vec<Fill>) {
        let mut fills = vec![
            Fill {
                maker_order_id: id(0),
                taker_order_id: id(0),
                price: 0,
                quantity: 0,
            };
            book.config.max_orders
        ];
        let report = book.execute(order, &mut fills).unwrap();
        fills.truncate(report.fill_count);
        (report, fills)
    }

    #[test]
    fn node_and_level_are_one_cache_line_each() {
        assert_eq!(std::mem::size_of::<OrderNode>(), 64);
        assert_eq!(std::mem::align_of::<OrderNode>(), 64);
        assert_eq!(std::mem::size_of::<PriceLevel>(), 64);
        assert_eq!(std::mem::align_of::<PriceLevel>(), 64);
    }

    #[test]
    fn matches_price_then_fifo_at_the_maker_price() {
        let mut book = book(8, 8);
        execute(&mut book, limit(1, OrderSide::Sell, 101, 3));
        execute(&mut book, limit(2, OrderSide::Sell, 100, 2));
        execute(&mut book, limit(3, OrderSide::Sell, 100, 4));

        let (report, fills) = execute(&mut book, limit(4, OrderSide::Buy, 101, 7));
        assert_eq!(report.status, ExecutionStatus::Filled);
        assert_eq!(
            fills,
            vec![
                Fill {
                    maker_order_id: id(2),
                    taker_order_id: id(4),
                    price: 100,
                    quantity: 2,
                },
                Fill {
                    maker_order_id: id(3),
                    taker_order_id: id(4),
                    price: 100,
                    quantity: 4,
                },
                Fill {
                    maker_order_id: id(1),
                    taker_order_id: id(4),
                    price: 101,
                    quantity: 1,
                },
            ]
        );
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
        assert_eq!(book.best_ask(), Some((101, 2)));
    }

    #[test]
    fn limit_remainder_rests_without_crossing_worse_prices() {
        let mut book = book(8, 8);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));
        execute(&mut book, limit(2, OrderSide::Sell, 102, 5));

        let (report, fills) = execute(&mut book, limit(3, OrderSide::Buy, 101, 4));
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledResting);
        assert_eq!(report.filled_quantity, 2);
        assert_eq!(report.resting_quantity, 2);
        assert_eq!(fills[0].price, 100);
        assert_eq!(book.best_bid(), Some((101, 2)));
        assert_eq!(book.best_ask(), Some((102, 5)));
    }

    #[test]
    fn sell_matches_highest_bid_first_and_respects_its_limit() {
        let mut book = book(8, 8);
        execute(&mut book, limit(1, OrderSide::Buy, 99, 2));
        execute(&mut book, limit(2, OrderSide::Buy, 101, 1));
        execute(&mut book, limit(3, OrderSide::Buy, 100, 2));

        let (report, fills) = execute(&mut book, limit(4, OrderSide::Sell, 100, 4));
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledResting);
        assert_eq!(report.filled_quantity, 3);
        assert_eq!(fills[0].maker_order_id, id(2));
        assert_eq!(fills[0].price, 101);
        assert_eq!(fills[1].maker_order_id, id(3));
        assert_eq!(fills[1].price, 100);
        assert_eq!(book.best_bid(), Some((99, 2)));
        assert_eq!(book.best_ask(), Some((100, 1)));
    }

    #[test]
    fn market_ioc_cancels_unfilled_remainder() {
        let mut book = book(4, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));
        let market = IncomingOrder {
            order_id: id(2),
            account: account(0),
            side: OrderSide::Buy,
            quantity: 5,
            kind: OrderKind::Market,
            time_in_force: TimeInForce::ImmediateOrCancel,
            post_only: false,
            self_trade_prevention: false,
        };
        let (report, _) = execute(&mut book, market);
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledCancelled);
        assert_eq!(report.filled_quantity, 2);
        assert_eq!(report.resting_quantity, 0);
        assert!(book.is_empty());
    }

    #[test]
    fn a_gtc_market_order_is_rejected() {
        let book = book(4, 4);
        let market = IncomingOrder {
            order_id: id(1),
            account: account(0),
            side: OrderSide::Buy,
            quantity: 1,
            kind: OrderKind::Market,
            time_in_force: TimeInForce::GoodTilCancelled,
            post_only: false,
            self_trade_prevention: false,
        };
        assert_eq!(book.preview(market), Err(MatchError::InvalidOrderOptions));
    }

    #[test]
    fn fok_rejection_is_atomic() {
        let mut book = book(4, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));
        let fok = IncomingOrder {
            order_id: id(2),
            account: account(0),
            side: OrderSide::Buy,
            quantity: 3,
            kind: OrderKind::Limit { price: 100 },
            time_in_force: TimeInForce::FillOrKill,
            post_only: false,
            self_trade_prevention: false,
        };
        assert_eq!(
            book.execute(
                fok,
                &mut [Fill {
                    maker_order_id: id(0),
                    taker_order_id: id(0),
                    price: 0,
                    quantity: 0
                }; 4]
            ),
            Err(MatchError::NotFillable)
        );
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
    }

    #[test]
    fn fok_executes_all_or_nothing_across_levels() {
        let mut book = book(8, 8);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));
        execute(&mut book, limit(2, OrderSide::Sell, 101, 3));
        let fok = IncomingOrder {
            order_id: id(3),
            account: account(0),
            side: OrderSide::Buy,
            quantity: 5,
            kind: OrderKind::Limit { price: 101 },
            time_in_force: TimeInForce::FillOrKill,
            post_only: false,
            self_trade_prevention: false,
        };
        let (report, fills) = execute(&mut book, fok);
        assert_eq!(report.status, ExecutionStatus::Filled);
        assert_eq!(fills.len(), 2);
        assert!(book.is_empty());
    }

    #[test]
    fn post_only_rejects_crossing_order_without_mutation() {
        let mut book = book(4, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));
        let mut post_only = limit(2, OrderSide::Buy, 100, 1);
        post_only.post_only = true;
        assert_eq!(
            book.execute(post_only, &mut []),
            Err(MatchError::WouldTakeLiquidity)
        );
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
        assert!(book.order(id(2)).is_none());
    }

    #[test]
    fn preview_reports_the_same_result_without_mutation() {
        let mut book = book(4, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));

        let preview = book.preview(limit(2, OrderSide::Buy, 100, 3)).unwrap();
        assert_eq!(preview.status, ExecutionStatus::PartiallyFilledResting);
        assert_eq!(preview.filled_quantity, 2);
        assert_eq!(preview.resting_quantity, 1);
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
        assert!(book.order(id(2)).is_none());
    }

    #[test]
    fn preview_fills_matches_what_execute_produces() {
        let mut book = book(8, 8);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 2));
        execute(&mut book, limit(2, OrderSide::Sell, 101, 3));

        let taker = limit(3, OrderSide::Buy, 101, 4);
        let mut previewed = [Fill {
            maker_order_id: id(0),
            taker_order_id: id(0),
            price: 0,
            quantity: 0,
        }; 8];
        let preview = book.preview_fills(taker, &mut previewed).unwrap();

        let (report, fills) = execute(&mut book, taker);
        assert_eq!(preview, report);
        assert_eq!(&previewed[..report.fill_count], fills.as_slice());
    }

    #[test]
    fn too_small_fill_buffer_does_not_mutate() {
        let mut book = book(4, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 1));
        execute(&mut book, limit(2, OrderSide::Sell, 100, 1));
        assert_eq!(
            book.execute(
                limit(3, OrderSide::Buy, 100, 2),
                &mut [Fill {
                    maker_order_id: id(0),
                    taker_order_id: id(0),
                    price: 0,
                    quantity: 0,
                }]
            ),
            Err(MatchError::FillBufferTooSmall { required: 2 })
        );
        assert_eq!(book.len(), 2);
        assert_eq!(book.best_ask(), Some((100, 2)));
    }

    #[test]
    fn full_book_can_accept_order_when_matching_reclaims_a_slot() {
        let mut book = book(1, 1);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 1));
        let (report, _) = execute(&mut book, limit(2, OrderSide::Buy, 100, 2));
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledResting);
        assert_eq!(book.order(id(2)).unwrap().remaining_quantity, 1);
        assert_eq!(book.best_bid(), Some((100, 1)));
    }

    #[test]
    fn capacity_rejection_is_atomic() {
        let mut book = book(1, 1);
        execute(&mut book, limit(1, OrderSide::Buy, 100, 1));
        assert_eq!(
            book.execute(limit(2, OrderSide::Buy, 99, 1), &mut []),
            Err(MatchError::OrderCapacity)
        );
        assert_eq!(book.best_bid(), Some((100, 1)));
    }

    #[test]
    fn distinct_price_capacity_rejection_is_atomic() {
        let mut book = book(4, 1);
        execute(&mut book, limit(1, OrderSide::Buy, 100, 1));
        assert_eq!(
            book.execute(limit(2, OrderSide::Buy, 99, 1), &mut []),
            Err(MatchError::PriceLevelCapacity)
        );
        assert_eq!(book.len(), 1);
        assert_eq!(book.price_level_count(), 1);
        assert_eq!(book.best_bid(), Some((100, 1)));
    }

    #[test]
    fn cancelling_middle_order_preserves_fifo_links() {
        let mut book = book(8, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 1));
        execute(&mut book, limit(2, OrderSide::Sell, 100, 1));
        execute(&mut book, limit(3, OrderSide::Sell, 100, 1));
        assert_eq!(book.cancel(id(2)).unwrap().remaining_quantity, 1);

        let (_, fills) = execute(&mut book, limit(4, OrderSide::Buy, 100, 2));
        assert_eq!(fills[0].maker_order_id, id(1));
        assert_eq!(fills[1].maker_order_id, id(3));
        assert!(book.is_empty());
    }

    #[test]
    fn cancelling_an_unknown_order_is_rejected() {
        let mut book = book(4, 4);
        assert_eq!(book.cancel(id(1)), Err(MatchError::OrderNotFound));
    }

    #[test]
    fn duplicate_resting_id_is_rejected() {
        let mut book = book(4, 4);
        execute(&mut book, limit(1, OrderSide::Buy, 100, 1));
        assert_eq!(
            book.execute(limit(1, OrderSide::Buy, 99, 1), &mut []),
            Err(MatchError::DuplicateOrder)
        );
    }

    #[test]
    fn self_trade_prevention_cancels_newest_leaving_resting_maker_untouched() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 1, OrderSide::Sell, 100, 3));

        let (report, fills) = execute(&mut book, limit_stp(2, 1, OrderSide::Buy, 100, 5));
        assert_eq!(report.status, ExecutionStatus::Cancelled);
        assert_eq!(report.filled_quantity, 0);
        assert_eq!(report.resting_quantity, 0);
        assert!(fills.is_empty());
        assert!(report.self_trade_prevented);
        // The resting maker is completely untouched.
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 3);
        assert!(book.order(id(2)).is_none());
    }

    #[test]
    fn a_maker_that_triggers_self_trade_prevention_still_counts_as_a_visit() {
        let mut book = book(4, 4);
        execute(&mut book, limit_owned(1, 9, OrderSide::Sell, 100, 1));
        execute(&mut book, limit_owned(2, 1, OrderSide::Sell, 100, 1));
        let taker = limit_stp(3, 1, OrderSide::Buy, 100, 2);
        let mut fills = [Fill {
            maker_order_id: id(0),
            taker_order_id: id(0),
            price: 0,
            quantity: 0,
        }];

        assert_eq!(
            book.preview_fills_with_limit(taker, &mut fills, 1, false),
            Err(MatchError::MakerVisitLimit)
        );
        let report = book
            .preview_fills_with_limit(taker, &mut fills, 2, false)
            .unwrap();
        assert_eq!(report.fill_count, 1);
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledCancelled);
        assert!(report.self_trade_prevented);
    }

    #[test]
    fn self_trade_prevention_keeps_fills_against_other_accounts_before_halting() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 9, OrderSide::Sell, 100, 2));
        execute(&mut book, limit_owned(2, 1, OrderSide::Sell, 100, 3));
        execute(&mut book, limit_owned(3, 9, OrderSide::Sell, 101, 4));

        // Taker owned by account 1 crosses both price levels. It fills
        // against account 9's resting order first (FIFO ahead of its own),
        // then halts the instant it reaches its own resting order rather
        // than skipping past it to reach account 9's order at the worse
        // price behind it.
        let (report, fills) = execute(&mut book, limit_stp(4, 1, OrderSide::Buy, 101, 10));
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledCancelled);
        assert_eq!(report.filled_quantity, 2);
        assert_eq!(report.resting_quantity, 0);
        assert!(report.self_trade_prevented);
        assert_eq!(
            fills,
            vec![Fill {
                maker_order_id: id(1),
                taker_order_id: id(4),
                price: 100,
                quantity: 2,
            }]
        );
        // Both the self-owned maker and the untouched far-side maker remain.
        assert_eq!(book.order(id(2)).unwrap().remaining_quantity, 3);
        assert_eq!(book.order(id(3)).unwrap().remaining_quantity, 4);
        assert!(book.order(id(1)).is_none());
        assert!(book.order(id(4)).is_none());
    }

    #[test]
    fn self_trade_prevention_halts_mid_level_preserving_fifo_for_the_rest() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 9, OrderSide::Sell, 100, 2));
        execute(&mut book, limit_owned(2, 1, OrderSide::Sell, 100, 2));
        execute(&mut book, limit_owned(3, 9, OrderSide::Sell, 100, 2));

        let (report, fills) = execute(&mut book, limit_stp(4, 1, OrderSide::Buy, 100, 6));
        assert_eq!(report.status, ExecutionStatus::PartiallyFilledCancelled);
        assert_eq!(report.filled_quantity, 2);
        assert!(report.self_trade_prevented);
        assert_eq!(fills[0].maker_order_id, id(1));
        // The self-owned maker and everything behind it in the same price
        // level are untouched, in original FIFO order.
        assert_eq!(book.order(id(2)).unwrap().remaining_quantity, 2);
        assert_eq!(book.order(id(3)).unwrap().remaining_quantity, 2);
        assert_eq!(book.best_ask(), Some((100, 4)));
    }

    #[test]
    fn self_trade_prevention_does_not_rest_a_gtc_remainder() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 1, OrderSide::Sell, 100, 2));

        let (report, _) = execute(&mut book, limit_stp(2, 1, OrderSide::Buy, 100, 5));
        // Ordinary GTC semantics would rest the unfilled 5; self-trade
        // prevention cancels it outright instead.
        assert_eq!(report.status, ExecutionStatus::Cancelled);
        assert_eq!(report.resting_quantity, 0);
        assert!(book.order(id(2)).is_none());
        assert!(book.best_bid().is_none());
    }

    #[test]
    fn self_trade_prevention_fok_rejects_without_mutation_when_self_owned_blocks_the_fill() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 9, OrderSide::Sell, 100, 2));
        execute(&mut book, limit_owned(2, 1, OrderSide::Sell, 100, 3));

        let fok = IncomingOrder {
            time_in_force: TimeInForce::FillOrKill,
            ..limit_stp(3, 1, OrderSide::Buy, 100, 5)
        };
        assert_eq!(
            book.execute(
                fok,
                &mut [Fill {
                    maker_order_id: id(0),
                    taker_order_id: id(0),
                    price: 0,
                    quantity: 0,
                }; 4]
            ),
            Err(MatchError::NotFillable)
        );
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
        assert_eq!(book.order(id(2)).unwrap().remaining_quantity, 3);
    }

    #[test]
    fn self_trade_prevention_ioc_cancels_unfilled_remainder() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 1, OrderSide::Sell, 100, 2));

        let ioc = IncomingOrder {
            time_in_force: TimeInForce::ImmediateOrCancel,
            ..limit_stp(2, 1, OrderSide::Buy, 100, 5)
        };
        let (report, fills) = execute(&mut book, ioc);
        assert_eq!(report.status, ExecutionStatus::Cancelled);
        assert!(fills.is_empty());
        assert!(report.self_trade_prevented);
        // The resting maker (also owned by account 1) is untouched.
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
    }

    #[test]
    fn self_trade_prevention_without_the_flag_still_self_matches() {
        let mut book = book(8, 8);
        execute(&mut book, limit_owned(1, 1, OrderSide::Sell, 100, 2));

        // Same account, but the taker did not opt into self-trade
        // prevention: ordinary matching applies.
        let (report, fills) = execute(&mut book, limit_owned(2, 1, OrderSide::Buy, 100, 2));
        assert_eq!(report.status, ExecutionStatus::Filled);
        assert_eq!(fills.len(), 1);
        assert!(!report.self_trade_prevented);
    }

    #[test]
    fn self_trade_prevention_cancellation_needs_no_resting_capacity() {
        // Both order slots and the only price-level slot are already full.
        // A GTC limit that could not otherwise be accepted must still
        // succeed as an outright cancellation when self-trade prevention
        // halts it before it would ever try to rest.
        let mut book = book(2, 1);
        execute(&mut book, limit_owned(1, 1, OrderSide::Sell, 100, 2));
        execute(&mut book, limit_owned(2, 9, OrderSide::Sell, 100, 2));

        let (report, fills) = execute(&mut book, limit_stp(3, 1, OrderSide::Buy, 100, 5));
        assert_eq!(report.status, ExecutionStatus::Cancelled);
        assert!(fills.is_empty());
        assert!(report.self_trade_prevented);
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 2);
        assert_eq!(book.order(id(2)).unwrap().remaining_quantity, 2);
    }

    #[test]
    fn applying_previewed_fills_reproduces_execute_exactly() {
        // The engine journals a plan from `preview_fills`, then replays it
        // with `consume` + `insert_resting`. That path must land the book in
        // the same place `execute` would have.
        let build = || {
            let mut book = book(8, 8);
            execute(&mut book, limit_owned(1, 9, OrderSide::Sell, 100, 2));
            execute(&mut book, limit_owned(2, 8, OrderSide::Sell, 100, 3));
            execute(&mut book, limit_owned(3, 7, OrderSide::Sell, 101, 4));
            book
        };
        let taker = limit_owned(4, 1, OrderSide::Buy, 101, 7);

        let mut executed = build();
        let (report, fills) = execute(&mut executed, taker);

        let mut replayed = build();
        let mut previewed = [Fill {
            maker_order_id: id(0),
            taker_order_id: id(0),
            price: 0,
            quantity: 0,
        }; 8];
        let preview = replayed.preview_fills(taker, &mut previewed).unwrap();
        assert_eq!(preview, report);
        for fill in &previewed[..preview.fill_count] {
            replayed
                .consume(fill.maker_order_id, fill.quantity)
                .unwrap();
        }
        if preview.resting_quantity != 0 {
            replayed.insert_resting(
                taker.order_id,
                taker.account,
                taker.side,
                101,
                preview.resting_quantity,
            );
        }

        assert_eq!(&previewed[..preview.fill_count], fills.as_slice());
        assert_eq!(replayed.best_bid(), executed.best_bid());
        assert_eq!(replayed.best_ask(), executed.best_ask());
        assert_eq!(replayed.len(), executed.len());
        for order in [1_u64, 2, 3, 4] {
            assert_eq!(replayed.order(id(order)), executed.order(id(order)));
        }
    }

    #[test]
    fn consume_reports_the_makers_remainder_and_removes_it_when_exhausted() {
        let mut book = book(8, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 5));
        assert_eq!(book.consume(id(1), 2).unwrap(), 3);
        assert_eq!(book.best_ask(), Some((100, 3)));
        assert_eq!(book.consume(id(1), 3).unwrap(), 0);
        assert!(book.is_empty());
        assert_eq!(book.best_ask(), None);
    }

    #[test]
    fn consume_rejects_an_unknown_order_or_an_oversized_quantity() {
        let mut book = book(8, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 5));
        assert_eq!(book.consume(id(2), 1), Err(MatchError::OrderNotFound));
        assert_eq!(book.consume(id(1), 6), Err(MatchError::InvalidQuantity));
        assert_eq!(book.consume(id(1), 0), Err(MatchError::InvalidQuantity));
        // Nothing moved.
        assert_eq!(book.order(id(1)).unwrap().remaining_quantity, 5);
    }

    #[test]
    fn consume_can_take_a_maker_that_is_not_at_the_fifo_head() {
        let mut book = book(8, 4);
        execute(&mut book, limit(1, OrderSide::Sell, 100, 1));
        execute(&mut book, limit(2, OrderSide::Sell, 100, 1));
        execute(&mut book, limit(3, OrderSide::Sell, 100, 1));
        assert_eq!(book.consume(id(2), 1).unwrap(), 0);

        let (_, fills) = execute(&mut book, limit(4, OrderSide::Buy, 100, 2));
        assert_eq!(fills[0].maker_order_id, id(1));
        assert_eq!(fills[1].maker_order_id, id(3));
        assert!(book.is_empty());
    }

    #[test]
    fn rebuilding_by_insert_resting_preserves_fifo_priority() {
        // Recovery replays open orders in durable priority order rather than
        // rerunning price discovery. Inserting them in that order must give
        // the same maker traversal the original book had.
        let mut original = book(8, 4);
        execute(&mut original, limit(1, OrderSide::Sell, 100, 1));
        execute(&mut original, limit(2, OrderSide::Sell, 100, 1));
        execute(&mut original, limit(3, OrderSide::Sell, 100, 1));

        let mut rebuilt = book(8, 4);
        for order in [1_u64, 2, 3] {
            rebuilt.insert_resting(id(order), account(0), OrderSide::Sell, 100, 1);
        }

        let (_, original_fills) = execute(&mut original, limit(4, OrderSide::Buy, 100, 3));
        let (_, rebuilt_fills) = execute(&mut rebuilt, limit(4, OrderSide::Buy, 100, 3));
        assert_eq!(original_fills, rebuilt_fills);
    }

    #[test]
    #[should_panic(expected = "price 100 already exists on the opposite side")]
    fn rebuilding_rejects_opposite_sides_at_the_same_price() {
        let mut rebuilt = book(8, 4);
        rebuilt.insert_resting(id(1), account(1), OrderSide::Buy, 100, 1);
        rebuilt.insert_resting(id(2), account(2), OrderSide::Sell, 100, 1);
    }
}
