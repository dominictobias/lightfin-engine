use std::fs::File;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use lightfin_venue_sdk::wire::{AccountEvent, PlaceOrder, PrivateEventFrame, Side};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, Table, TableDefinition};
use venue_rust_example::{ORDERS, SCALE};

pub const BASE: u32 = 1;
pub const QUOTE: u32 = 100;
const META: TableDefinition<&str, u64> = TableDefinition::new("venue-ledger-v1");
const CURSOR: &str = "cursor";
const ORDERS_REMAINING: TableDefinition<u32, u64> = TableDefinition::new("orders-remaining");
const BALANCES: TableDefinition<(u64, u32), (u128, u128)> = TableDefinition::new("balances");

pub struct Ledger(Database);

impl Ledger {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Database::create(path)?;
        let mut transaction = db.begin_write()?;
        transaction.set_durability(Durability::Immediate)?;
        {
            let mut meta = transaction.open_table(META)?;
            if meta.get(CURSOR)?.is_some() {
                drop(meta);
                drop(transaction);
                return Ok(Self(db));
            }
            let mut remaining = transaction.open_table(ORDERS_REMAINING)?;
            let mut balances = transaction.open_table(BALANCES)?;
            for (venue, order) in ORDERS {
                remaining.insert(venue, order.quantity)?;
                let asset = input_asset(order.side);
                let held = amount(asset, order.price, order.quantity);
                let initial = if asset == BASE {
                    u128::from(SCALE)
                } else {
                    1_000 * u128::from(SCALE)
                };
                let available = initial
                    .checked_sub(held)
                    .context("demo collateral exceeds funds")?;
                balances.insert((order.account_id, asset), (available, held))?;
            }
            meta.insert(CURSOR, 0)?;
        }
        transaction.commit()?;
        File::open(
            path.canonicalize()?
                .parent()
                .context("missing ledger directory")?,
        )?
        .sync_all()?;
        Ok(Self(db))
    }

    pub fn cursor(&self) -> Result<u64> {
        let snapshot = self.0.begin_read()?;
        let meta = snapshot.open_table(META)?;
        Ok(meta.get(CURSOR)?.context("missing durable cursor")?.value())
    }

    pub fn balance(&self, account: u64, asset: u32) -> Result<Balance> {
        let snapshot = self.0.begin_read()?;
        let balances = snapshot.open_table(BALANCES)?;
        Ok(balances
            .get((account, asset))?
            .map_or((0, 0), |entry| entry.value()))
    }

    pub fn apply(&self, sequence: u64, events: &[PrivateEventFrame]) -> Result<()> {
        let mut transaction = self.0.begin_write()?;
        transaction.set_durability(Durability::Immediate)?;
        {
            let mut meta = transaction.open_table(META)?;
            if sequence <= meta.get(CURSOR)?.context("missing durable cursor")?.value() {
                return Ok(());
            }
            if !events.is_empty() {
                let mut orders = transaction.open_table(ORDERS_REMAINING)?;
                let mut balances = transaction.open_table(BALANCES)?;
                for frame in events {
                    apply_event(&mut orders, &mut balances, frame.event)
                        .with_context(|| format!("WAL {sequence} event {}", frame.event_index))?;
                }
            }
            meta.insert(CURSOR, sequence)?;
        }
        transaction.commit()?;
        Ok(())
    }
}

type Balance = (u128, u128); // Available and reserved.
type Balances<'txn> = Table<'txn, (u64, u32), Balance>;
type Orders<'txn> = Table<'txn, u32, u64>;

#[derive(Clone, Copy)]
enum Change {
    Fill { quantity: u64, price: u64 },
    Rest(u64),
}

fn apply_event(
    orders: &mut Orders<'_>,
    balances: &mut Balances<'_>,
    event: AccountEvent,
) -> Result<()> {
    match event {
        AccountEvent::VenueExecution {
            market_id: 1,
            maker_venue_id,
            maker_order_sequence,
            taker_venue_id,
            taker_order_sequence,
            quantity,
            price,
            ..
        } => {
            let fill = Change::Fill { quantity, price };
            update(orders, balances, maker_venue_id, maker_order_sequence, fill)?;
            update(orders, balances, taker_venue_id, taker_order_sequence, fill)?;
        }
        AccountEvent::VenueOrderPlaced {
            order_venue_id,
            order_sequence,
            resting_quantity,
            ..
        } => {
            update(
                orders,
                balances,
                order_venue_id,
                order_sequence,
                Change::Rest(resting_quantity),
            )?;
        }
        AccountEvent::VenueOrderCancelled {
            order_venue_id,
            order_sequence,
            ..
        } => {
            update(
                orders,
                balances,
                order_venue_id,
                order_sequence,
                Change::Rest(0),
            )?;
        }
        AccountEvent::VenueOrderAmended { order_venue_id, .. } => {
            ensure!(
                orders.get(order_venue_id)?.is_none(),
                "no amendment reservation for this demo order"
            );
        }
        AccountEvent::CommandRejected {
            venue_id,
            command_sequence: 1,
            ..
        } => {
            if let Some((_, order)) = ORDERS.iter().find(|(venue, _)| *venue == venue_id) {
                update(
                    orders,
                    balances,
                    venue_id,
                    order.order_sequence,
                    Change::Rest(0),
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn update(
    orders: &mut Orders<'_>,
    balances: &mut Balances<'_>,
    venue: u32,
    order_id: u64,
    change: Change,
) -> Result<()> {
    let Some((_, order)) = ORDERS.iter().find(|(owner, _)| *owner == venue) else {
        return Ok(());
    };
    let remaining = orders
        .get(venue)?
        .context("missing order reservation")?
        .value();
    ensure!(
        order.order_sequence == order_id,
        "unexpected order {venue}/{order_id}"
    );
    let (released, spent, received) = settlement(*order, remaining, change)?;

    let input = input_asset(order.side);
    let input_key = (order.account_id, input);
    let (available, reserved) = balances
        .get(input_key)?
        .context("missing reservation")?
        .value();
    let held = amount(input, order.price, released);
    let refund = held
        .checked_sub(spent)
        .context("execution exceeds demo collateral")?;
    let available = available
        .checked_add(refund)
        .context("available balance overflow")?;
    let reserved = reserved
        .checked_sub(held)
        .context("reserved balance underflow")?;
    balances.insert(input_key, (available, reserved))?;

    if received != 0 {
        let output = if input == BASE { QUOTE } else { BASE };
        let output_key = (order.account_id, output);
        let (available, reserved) = balances
            .get(output_key)?
            .map_or((0, 0), |entry| entry.value());
        balances.insert(
            output_key,
            (
                available.checked_add(received).context("credit overflow")?,
                reserved,
            ),
        )?;
    }
    orders.insert(venue, remaining - released)?;
    Ok(())
}

fn settlement(order: PlaceOrder, remaining: u64, change: Change) -> Result<(u64, u128, u128)> {
    match change {
        Change::Rest(rest) => Ok((
            remaining
                .checked_sub(rest)
                .context("rest exceeds reservation")?,
            0,
            0,
        )),
        Change::Fill { quantity, price } => {
            ensure!(quantity <= remaining, "fill exceeds reservation");
            let base = amount(BASE, price, quantity);
            let quote = amount(QUOTE, price, quantity);
            match order.side {
                Side::Sell => Ok((quantity, base, quote)),
                Side::Buy => Ok((quantity, quote, base)),
            }
        }
    }
}

fn input_asset(side: Side) -> u32 {
    match side {
        Side::Sell => BASE,
        Side::Buy => QUOTE,
    }
}

fn amount(asset: u32, price: u64, quantity: u64) -> u128 {
    let quantity = u128::from(quantity);
    if asset == BASE {
        quantity
    } else {
        u128::from(price) * quantity / u128::from(SCALE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use venue_rust_example::{BUY, SELL};

    #[test]
    fn both_legs_and_the_cursor_commit_together() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("ledger.redb");
        let ledger = Ledger::open(&path)?;
        let fill = |taker_order_sequence| PrivateEventFrame {
            stream_epoch: 0,
            packet_sequence: 0,
            wal_sequence: 2,
            event_index: 0,
            event_count: 1,
            event: AccountEvent::VenueExecution {
                fill_index: 0,
                market_id: 1,
                maker_venue_id: 7,
                maker_order_sequence: SELL.order_sequence,
                maker_account_id: SELL.account_id,
                taker_venue_id: 8,
                taker_order_sequence,
                taker_account_id: BUY.account_id,
                aggressor_side: Side::Buy,
                price: SELL.price,
                quantity: SELL.quantity,
                maker_remaining_quantity: 0,
                executed_at_millis: 0,
            },
        };

        // Fail after the maker leg has been staged.
        assert!(ledger.apply(2, &[fill(999)]).is_err());
        assert_eq!(ledger.cursor()?, 0);
        assert_eq!(ledger.balance(SELL.account_id, QUOTE)?, (0, 0));
        assert_eq!(
            ledger.balance(SELL.account_id, BASE)?.1,
            u128::from(SELL.quantity)
        );

        let record = [fill(BUY.order_sequence)];
        ledger.apply(2, &record)?;
        drop(ledger);
        let ledger = Ledger::open(&path)?;
        ledger.apply(2, &record)?;
        assert_eq!(ledger.cursor()?, 2);
        assert_eq!(
            ledger.balance(SELL.account_id, QUOTE)?,
            (30 * u128::from(SCALE), 0)
        );
        assert_eq!(
            ledger.balance(BUY.account_id, BASE)?,
            (u128::from(BUY.quantity), 0)
        );
        Ok(())
    }
}
