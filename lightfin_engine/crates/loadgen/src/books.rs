use anyhow::{Context, ensure};
use engine::{Market, VenueConfig};
use lightfin_protocol::{self as wire, Disposition, Side};

use crate::{Args, Command};

pub(crate) struct Books {
    markets: Vec<Market>,
    levels: u64,
    orders_per_level: u64,
}

impl Books {
    pub(crate) fn new(
        config: VenueConfig,
        levels: u32,
        orders_per_level: u32,
    ) -> anyhow::Result<Self> {
        let levels = u64::from(levels);
        let orders_per_level = u64::from(orders_per_level);
        ensure!(levels >= 2, "--levels must be at least 2");
        ensure!(orders_per_level > 0, "--orders-per-level must be positive");
        let price_levels = 2 * levels;
        let seed_per_market = price_levels
            .checked_mul(orders_per_level)
            .context("book size overflow")?;
        for market in &config.markets {
            ensure!(
                seed_per_market <= u64::from(market.max_orders)
                    && price_levels <= u64::from(market.max_price_levels),
                "{} lacks capacity for {seed_per_market} orders at {price_levels} prices",
                market.symbol,
            );
            let highest = (price_levels - 1)
                .checked_mul(market.tick_size)
                .and_then(|range| market.min_price.max(market.tick_size).checked_add(range))
                .with_context(|| format!("{} price ladder overflows", market.symbol))?;
            ensure!(
                market.max_price == 0 || highest <= market.max_price,
                "{} price collar is too narrow for {price_levels} prices",
                market.symbol,
            );
        }
        Ok(Self {
            markets: config.markets,
            levels,
            orders_per_level,
        })
    }

    pub(crate) fn seed_orders(&self) -> u64 {
        self.markets.len() as u64 * 2 * self.levels * self.orders_per_level
    }

    pub(crate) fn single_market(&self) -> Option<&Market> {
        match self.markets.as_slice() {
            [market] => Some(market),
            _ => None,
        }
    }

    pub(crate) fn describe(&self) {
        eprintln!(
            "seeding {} markets with {} levels per side and {} orders per level ({} orders)",
            self.markets.len(),
            self.levels,
            self.orders_per_level,
            self.seed_orders(),
        );
    }

    pub(crate) fn command(&self, args: &Args, first_seq: u64, sequence: u64) -> Command {
        let index = sequence - first_seq;
        let orders_per_side = self.levels * self.orders_per_level;
        let orders_per_market = 2 * orders_per_side;
        if index < self.seed_orders() {
            let market = &self.markets[(index / orders_per_market) as usize];
            let slot = index % orders_per_market;
            let side = slot / orders_per_side;
            let level = (slot % orders_per_side) / self.orders_per_level;
            return self.place(
                market,
                sequence,
                side,
                level,
                args.maker,
                Disposition::Resting,
            );
        }

        // Four commands per market per round. Alternate the side being
        // refreshed each round, and cycle through the non-best order slots
        // on that side. Sequence numbers determine cancel targets even after
        // retransmission or a leader change.
        let index = index - self.seed_orders();
        let round_width = 4 * self.markets.len() as u64;
        let round = index / round_width;
        let market_index = (index % round_width) / 4;
        let market = &self.markets[market_index as usize];
        let side = round % 2;
        let deep_slots = orders_per_side - self.orders_per_level;
        let slot = self.orders_per_level + (round / 2) % deep_slots;
        let level = slot / self.orders_per_level;
        match index % 4 {
            0 => {
                let order_sequence = if round / 2 < deep_slots {
                    first_seq + market_index * orders_per_market + side * orders_per_side + slot
                } else {
                    sequence - 2 * deep_slots * round_width + 1
                };
                Command::Cancel(
                    wire::CancelOrder {
                        order_sequence,
                        account_id: args.maker,
                    },
                    market.min_order_size,
                )
            }
            1 => self.place(
                market,
                sequence,
                side,
                level,
                args.maker,
                Disposition::Resting,
            ),
            2 => self.place(market, sequence, side, 0, args.taker, Disposition::Filled),
            _ => self.place(market, sequence, side, 0, args.maker, Disposition::Resting),
        }
    }

    fn place(
        &self,
        market: &Market,
        sequence: u64,
        book_side: u64,
        level: u64,
        account_id: u64,
        disposition: Disposition,
    ) -> Command {
        let resting = disposition == Disposition::Resting;
        // Bid prices descend away from the spread, and ask prices ascend.
        // A taker uses the opposite side and the exact best price.
        let ticks = if book_side == 0 {
            self.levels - 1 - level
        } else {
            self.levels + level
        };
        let price = market.min_price.max(market.tick_size) + ticks * market.tick_size;
        let side = if (book_side == 0) == resting {
            Side::Buy
        } else {
            Side::Sell
        };
        let time_in_force = if resting {
            wire::TimeInForce::GoodTilCancelled
        } else {
            wire::TimeInForce::ImmediateOrCancel
        };
        Command::Place(
            wire::PlaceOrder {
                order_sequence: sequence,
                account_id,
                market_id: market.id.0,
                side,
                order_type: wire::OrderType::Limit,
                time_in_force,
                post_only: resting,
                self_trade_prevention: true,
                price,
                quantity: market.min_order_size,
            },
            disposition,
        )
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn cancel_targets_follow_the_latest_replacement_on_each_market_and_side() {
        let config =
            VenueConfig::parse(include_str!("../../../config/venue.example.toml")).unwrap();
        let books = Books::new(config, 2, 2).unwrap();
        let args = Args::parse_from(["lightfin-loadgen"]);
        let first_seed = 7;
        let first_round = first_seed + books.seed_orders();

        // Each market gets eight seed orders and four commands per round.
        // In market two, seed IDs 17–18 are deep bids and 21–22 are deep asks.
        let market_two = first_round + 4;
        let cancel_target =
            |round: u64| match books.command(&args, first_seed, market_two + 12 * round) {
                Command::Cancel(cancel, _) => cancel.order_sequence,
                _ => panic!("round did not start with a cancel"),
            };
        assert_eq!(cancel_target(0), 17);
        assert_eq!(cancel_target(1), 21);
        assert_eq!(cancel_target(2), 18);
        assert_eq!(cancel_target(3), 22);
        assert_eq!(cancel_target(4), market_two + 1);
        assert_eq!(cancel_target(5), market_two + 13);
        assert_eq!(cancel_target(8), market_two + 49);
    }
}
