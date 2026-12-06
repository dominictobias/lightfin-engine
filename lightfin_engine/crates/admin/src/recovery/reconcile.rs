use std::collections::HashMap;
use std::fs::File;
use std::hash::Hash;
use std::io::{BufRead, BufReader};
use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::Counter;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Reconciliation {
    expected_wal_sequence: Counter,
    restored_wal_sequence: Counter,
    open_orders: Comparison,
    gateway_watermarks: Comparison,
}

impl Reconciliation {
    pub(super) fn matches(&self) -> bool {
        self.expected_wal_sequence == self.restored_wal_sequence
            && self.open_orders.matches()
            && self.gateway_watermarks.matches()
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct Comparison {
    matched: usize,
    missing: usize,
    unexpected: usize,
    changed: usize,
}

impl Comparison {
    fn matches(&self) -> bool {
        self.missing == 0 && self.unexpected == 0 && self.changed == 0
    }

    fn compare<K: Eq + Hash, V: Eq>(expected: &HashMap<K, V>, actual: &HashMap<K, V>) -> Self {
        let mut result = Self::default();
        for (id, record) in expected {
            match actual.get(id) {
                Some(other) if other == record => result.matched += 1,
                Some(_) => result.changed += 1,
                None => result.missing += 1,
            }
        }
        result.unexpected = actual.len() - result.matched - result.changed;
        result
    }
}

#[derive(PartialEq, Eq)]
struct Order {
    account: u64,
    market: u16,
    buy: bool,
    price: u64,
    remaining: u64,
    priority: u64,
}

struct Report {
    wal_sequence: Counter,
    orders: HashMap<(u32, u64), Order>,
    watermarks: HashMap<u32, u64>,
}

fn wal_sequence(lines: &mut impl Iterator<Item = std::io::Result<String>>) -> Result<Counter> {
    let header = lines
        .next()
        .context("missing WAL sequence in reconciliation report")??;
    let sequence = header
        .strip_prefix("wal_sequence\t")
        .context("invalid reconciliation header")?;
    Ok(Counter(sequence.parse()?))
}

pub(super) fn read_sequence(path: &Path) -> Result<Counter> {
    wal_sequence(&mut BufReader::new(File::open(path)?).lines())
}

impl Report {
    fn read(path: &Path) -> Result<Self> {
        let mut lines = BufReader::new(File::open(path)?).lines();
        let mut report = Self {
            wal_sequence: wal_sequence(&mut lines)?,
            orders: HashMap::new(),
            watermarks: HashMap::new(),
        };
        for (index, line) in lines.enumerate() {
            let line = line?;
            report
                .add(&line)
                .with_context(|| format!("invalid row {} in {}", index + 2, path.display()))?;
        }
        // A missing gateway watermark signifies zero in the recovery report.
        report.watermarks.retain(|_, sequence| *sequence != 0);
        Ok(report)
    }

    fn add(&mut self, line: &str) -> Result<()> {
        let fields = line.split('\t').collect::<Vec<_>>();
        match fields.as_slice() {
            [
                "order",
                id,
                account,
                market,
                side @ ("buy" | "sell"),
                price,
                remaining,
                priority,
            ] => {
                let (venue, sequence) = id.split_once(':').context("invalid order ID")?;
                let order = Order {
                    account: account.parse()?,
                    market: market.parse()?,
                    buy: *side == "buy",
                    price: price.parse()?,
                    remaining: remaining.parse()?,
                    priority: priority.parse()?,
                };
                ensure!(
                    self.orders
                        .insert((venue.parse()?, sequence.parse()?), order)
                        .is_none(),
                    "duplicate order ID"
                );
            }
            ["gateway", venue, sequence] => {
                ensure!(
                    self.watermarks
                        .insert(venue.parse()?, sequence.parse()?)
                        .is_none(),
                    "duplicate gateway watermark"
                );
            }
            _ => bail!("unrecognized reconciliation row"),
        }
        Ok(())
    }
}

pub(super) fn compare(expected: &Path, actual: &Path) -> Result<Reconciliation> {
    let expected = Report::read(expected)?;
    let actual = Report::read(actual)?;
    Ok(Reconciliation {
        expected_wal_sequence: expected.wal_sequence,
        restored_wal_sequence: actual.wal_sequence,
        open_orders: Comparison::compare(&expected.orders, &actual.orders),
        gateway_watermarks: Comparison::compare(&expected.watermarks, &actual.watermarks),
    })
}
