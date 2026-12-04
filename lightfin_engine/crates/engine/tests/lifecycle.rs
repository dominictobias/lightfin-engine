//! End-to-end behaviour of the fused engine: matching, settlement, holds,
//! dedupe, and recovery across a restart.

mod common;

use common::*;
use engine::{
    AccountId, Amount, AssetId, Command, Disposition, Engine, EngineError,
    MAX_MAKER_VISITS_PER_ORDER, MAX_PLACED_RECORD_BYTES, MarketChange, MarketId,
    MarketSnapshotOrder, MarketStatus, Outcome, ReadError, Record, Rejection, Side, TimeInForce,
    VenueConfig,
};

/// Deposits enough for a 2 BTC @ 100 trade on both sides.
async fn funded(dir: &std::path::Path) -> engine::Engine {
    let mut engine = open(dir);
    engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, qty(10)))
        .await
        .unwrap();
    engine
        .submit_committed(deposit(cmd(0, 2), BUYER, USD, price(10_000)))
        .await
        .unwrap();
    engine
}

#[tokio::test]
async fn a_deposit_credits_available_balance_and_conserves_funding() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

    let outcome = engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, qty(3)))
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Funded {
            available_after: amt(3)
        }
    );
    assert_eq!(engine.balance(SELLER, BTC).available, amt(3));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_resting_order_holds_exactly_its_collateral() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    // A seller holds the base it is offering.
    assert_eq!(engine.balance(SELLER, BTC).reserved, amt(2));
    assert_eq!(engine.balance(SELLER, BTC).available, amt(8));
    assert_eq!(engine.best_ask(MARKET), Some((price(100), qty(2) as u128)));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_trade_settles_both_sides_atomically_and_conserves_value() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();
    let outcome = engine
        .submit_committed(limit(
            cmd(2, 1),
            order(2, 1),
            BUYER,
            Side::Buy,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        Outcome::Placed {
            order_id: order(2, 1),
            filled_quantity: qty(2),
            resting_quantity: 0,
            disposition: Disposition::Filled,
        }
    );

    // The seller gave up 2 BTC and received 200 USD; the buyer the reverse.
    assert_eq!(engine.balance(SELLER, BTC).available, amt(8));
    assert_eq!(engine.balance(SELLER, BTC).reserved, 0);
    assert_eq!(engine.balance(SELLER, USD).available, amt(200));
    assert_eq!(engine.balance(BUYER, BTC).available, amt(2));
    assert_eq!(engine.balance(BUYER, USD).available, amt(9_800));
    assert_eq!(engine.balance(BUYER, USD).reserved, 0);

    // No hold outlives the trade, and nothing was created or destroyed.
    assert_eq!(engine.state().ledger.open_reservation_count(), 0);
    assert!(engine.state().ledger.funding_invariant_holds());
    assert!(engine.best_bid(MARKET).is_none());
    assert!(engine.best_ask(MARKET).is_none());
}

#[tokio::test]
async fn exceeding_the_maker_limit_is_durable_and_leaves_the_whole_order_unfilled() {
    let dir = tempfile::tempdir().unwrap();
    let maker_limit = MAX_MAKER_VISITS_PER_ORDER as u64;
    let mut config = config(dir.path());
    config.venue.markets[0].max_orders = maker_limit as u32 + 1;
    let mut engine = Engine::open(config.clone()).unwrap();
    engine
        .submit(deposit(cmd(0, 1), SELLER, BTC, amt(maker_limit + 1)), 0)
        .unwrap();
    engine
        .submit(
            deposit(cmd(0, 2), BUYER, USD, amt((maker_limit + 1) * 102)),
            0,
        )
        .unwrap();
    for sequence in 1..=maker_limit + 1 {
        let price = price(if sequence <= maker_limit { 100 } else { 101 });
        engine
            .submit(
                limit(
                    cmd(1, sequence),
                    order(1, sequence),
                    SELLER,
                    Side::Sell,
                    price,
                    qty(1),
                ),
                0,
            )
            .unwrap();
    }

    let seller_before = engine.balance(SELLER, BTC);
    let buyer_before = engine.balance(BUYER, USD);
    let sweep = |sequence, quantity, tif| {
        with_tif(
            limit(
                cmd(2, sequence),
                order(2, sequence),
                BUYER,
                Side::Buy,
                price(101),
                quantity,
            ),
            tif,
        )
    };
    let mut rejection_sequence = 0;
    for (index, tif) in [
        TimeInForce::GoodTilCancelled,
        TimeInForce::ImmediateOrCancel,
        TimeInForce::FillOrKill,
    ]
    .into_iter()
    .enumerate()
    {
        let commit = engine
            .submit(sweep(index as u64 + 1, qty(maker_limit + 1), tif), 0)
            .unwrap();
        rejection_sequence = commit.sequence;
        assert_eq!(
            commit.confirm().await.unwrap(),
            Outcome::Rejected(Rejection::OrderWorkLimit)
        );
    }
    drop(engine);

    let mut engine = Engine::open(config).unwrap();
    let mut retry = engine
        .submit(sweep(3, qty(maker_limit + 1), TimeInForce::FillOrKill), 1)
        .unwrap();
    assert_eq!(retry.sequence, rejection_sequence);
    assert!(retry.take_record().is_none());
    assert_eq!(
        retry.confirm().await.unwrap(),
        Outcome::Rejected(Rejection::OrderWorkLimit)
    );
    assert_eq!(engine.balance(SELLER, BTC), seller_before);
    assert_eq!(engine.balance(BUYER, USD), buyer_before);
    assert_eq!(
        engine.market_snapshot(MARKET).unwrap().asks.len() as u64,
        maker_limit + 1
    );

    assert_eq!(
        engine
            .submit_committed(sweep(4, qty(maker_limit), TimeInForce::FillOrKill))
            .await
            .unwrap(),
        Outcome::Placed {
            order_id: order(2, 4),
            filled_quantity: qty(maker_limit),
            resting_quantity: 0,
            disposition: Disposition::Filled
        }
    );
    let book = engine.market_snapshot(MARKET).unwrap();
    assert_eq!(book.asks.len(), 1);
    assert_eq!(book.asks[0].order_id, order(1, maker_limit + 1));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_placement_within_the_maker_limit_can_exceed_the_encoded_wal_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.venue.markets[0].max_orders = MAX_MAKER_VISITS_PER_ORDER as u32;
    let mut engine = Engine::open(config).unwrap();
    let seller = AccountId(u64::MAX);
    let maker_price = price(10_000_000_000);
    let maker_quantity = qty(10_000_000);
    let sweep_quantity = maker_quantity * MAX_MAKER_VISITS_PER_ORDER as u64;
    let quote = Amount::from(maker_price / engine::SCALE) * Amount::from(sweep_quantity);
    engine
        .submit(deposit(cmd(0, 1), seller, BTC, sweep_quantity), 0)
        .unwrap();
    engine
        .submit(deposit(cmd(0, 2), BUYER, USD, quote), 0)
        .unwrap();
    for sequence in 1..=MAX_MAKER_VISITS_PER_ORDER as u64 {
        let maker = limit(
            cmd(1, sequence),
            order(u32::MAX, u64::MAX - sequence),
            seller,
            Side::Sell,
            maker_price,
            maker_quantity,
        );
        engine.submit(maker, 0).unwrap();
    }

    let sweep = |sequence, quantity| {
        with_tif(
            limit(
                cmd(2, sequence),
                order(2, sequence),
                BUYER,
                Side::Buy,
                maker_price,
                quantity,
            ),
            TimeInForce::FillOrKill,
        )
    };
    let commit = engine.submit(sweep(1, sweep_quantity), 0).unwrap();
    let sequence = commit.sequence;
    let rejection = Rejection::OrderWorkLimit;
    assert_eq!(
        commit.confirm().await.unwrap(),
        Outcome::Rejected(rejection)
    );
    let entries = wal::replay(dir.path()).unwrap();
    let entry = entries.last().unwrap();
    assert_eq!(entry.index, sequence);
    assert!(entry.payload.len() <= MAX_PLACED_RECORD_BYTES);
    assert_eq!(
        engine::record::decode(sequence, &entry.payload).unwrap(),
        Record::Rejected {
            cmd_id: cmd(2, 1),
            rejection
        }
    );
    assert_eq!(
        engine.market_snapshot(MARKET).unwrap().asks.len(),
        MAX_MAKER_VISITS_PER_ORDER
    );
    assert_eq!(
        engine.balance(seller, BTC).reserved,
        Amount::from(sweep_quantity)
    );
    assert_eq!(engine.balance(BUYER, USD).available, quote);
    assert_eq!(engine.balance(BUYER, USD).reserved, 0);

    let smaller = engine.submit(sweep(2, maker_quantity), 0).unwrap();
    assert!(matches!(
        smaller.confirm().await.unwrap(),
        Outcome::Placed {
            disposition: Disposition::Filled,
            ..
        }
    ));
}

#[tokio::test]
async fn a_buy_that_improves_on_its_limit_gets_the_difference_straight_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    // Resting ask is cheaper than the buyer's limit.
    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(90),
            qty(2),
        ))
        .await
        .unwrap();
    engine
        .submit_committed(limit(
            cmd(2, 1),
            order(2, 1),
            BUYER,
            Side::Buy,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    // Reserved 200 at the limit, paid 180 at the maker's price, so 20 comes
    // straight back rather than sitting in a stranded hold.
    assert_eq!(engine.balance(BUYER, USD).available, amt(9_820));
    assert_eq!(engine.balance(BUYER, USD).reserved, 0);
    assert_eq!(engine.balance(SELLER, USD).available, amt(180));
    assert_eq!(engine.state().ledger.open_reservation_count(), 0);
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_partial_fill_keeps_exactly_the_hold_its_remainder_needs() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(1),
        ))
        .await
        .unwrap();
    let outcome = engine
        .submit_committed(limit(
            cmd(2, 1),
            order(2, 1),
            BUYER,
            Side::Buy,
            price(100),
            qty(3),
        ))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        Outcome::Placed {
            order_id: order(2, 1),
            filled_quantity: qty(1),
            resting_quantity: qty(2),
            disposition: Disposition::PartiallyFilledResting,
        }
    );
    // 300 reserved, 100 paid, 200 still held against the resting remainder.
    assert_eq!(engine.balance(BUYER, USD).reserved, amt(200));
    assert_eq!(engine.balance(BUYER, USD).available, amt(9_700));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn an_ioc_remainder_is_cancelled_and_its_hold_returned() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(1),
        ))
        .await
        .unwrap();
    let ioc = with_tif(
        limit(cmd(2, 1), order(2, 1), BUYER, Side::Buy, price(100), qty(3)),
        TimeInForce::ImmediateOrCancel,
    );
    let outcome = engine.submit_committed(ioc).await.unwrap();

    assert_eq!(
        outcome,
        Outcome::Placed {
            order_id: order(2, 1),
            filled_quantity: qty(1),
            resting_quantity: 0,
            disposition: Disposition::PartiallyFilledCancelled,
        }
    );
    assert_eq!(engine.balance(BUYER, USD).reserved, 0);
    assert_eq!(engine.balance(BUYER, USD).available, amt(9_900));
    assert_eq!(engine.state().ledger.open_reservation_count(), 0);
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn cancelling_removes_the_order_and_returns_its_hold_in_one_step() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();
    let outcome = engine
        .submit_committed(Command::Cancel(engine::CancelOrder {
            cmd_id: cmd(1, 2),
            order_id: order(1, 1),
            account: SELLER,
        }))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        Outcome::Cancelled {
            order_id: order(1, 1),
            released_amount: amt(2),
        }
    );
    assert_eq!(engine.balance(SELLER, BTC).reserved, 0);
    assert_eq!(engine.balance(SELLER, BTC).available, amt(10));
    assert!(engine.best_ask(MARKET).is_none());
    assert!(engine.open_order(order(1, 1)).is_none());
    assert_eq!(engine.state().ledger.open_reservation_count(), 0);
}

#[tokio::test]
async fn cancelling_someone_elses_order_is_refused_without_touching_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();
    let outcome = engine
        .submit_committed(Command::Cancel(engine::CancelOrder {
            cmd_id: cmd(2, 1),
            order_id: order(1, 1),
            account: BUYER,
        }))
        .await
        .unwrap();

    assert_eq!(outcome, Outcome::Rejected(Rejection::NotOrderOwner));
    assert_eq!(engine.balance(SELLER, BTC).reserved, amt(2));
    assert!(engine.open_order(order(1, 1)).is_some());
}

#[tokio::test]
async fn an_underfunded_order_is_rejected_without_reserving_anything() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());
    engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, qty(1)))
        .await
        .unwrap();

    let outcome = engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    assert_eq!(outcome, Outcome::Rejected(Rejection::InsufficientFunds));
    assert_eq!(engine.balance(SELLER, BTC).reserved, 0);
    assert_eq!(engine.balance(SELLER, BTC).available, amt(1));
    assert_eq!(engine.state().ledger.open_reservation_count(), 0);
    assert!(engine.best_ask(MARKET).is_none());
}

#[tokio::test]
async fn a_withdrawal_cannot_reach_funds_held_against_an_open_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;
    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(6),
        ))
        .await
        .unwrap();

    let outcome = engine
        .submit_committed(withdraw(cmd(0, 3), SELLER, BTC, qty(5)))
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Rejected(Rejection::InsufficientFunds));

    let outcome = engine
        .submit_committed(withdraw(cmd(0, 4), SELLER, BTC, qty(4)))
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Funded { available_after: 0 });
    assert_eq!(engine.balance(SELLER, BTC).reserved, amt(6));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn retrying_a_command_replays_its_outcome_instead_of_matching_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    let taker = limit(cmd(2, 1), order(2, 1), BUYER, Side::Buy, price(100), qty(2));
    let first = engine.submit_committed(taker.clone()).await.unwrap();
    let sequence_after_first = engine.applied_through();

    // The identical retry a venue would send after a timeout.
    let second = engine.submit_committed(taker).await.unwrap();

    assert_eq!(first, second);
    // Nothing new was journalled, and balances did not move twice.
    assert_eq!(engine.applied_through(), sequence_after_first);
    assert_eq!(engine.balance(BUYER, BTC).available, amt(2));
    assert_eq!(engine.balance(SELLER, USD).available, amt(200));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_command_older_than_the_retained_window_is_refused_not_reprocessed() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.command_window = 2;
    let mut engine = engine::Engine::open(config).unwrap();

    for sequence in 1..=3 {
        engine
            .submit_committed(deposit(cmd(0, sequence), SELLER, BTC, qty(1)))
            .await
            .unwrap();
    }

    // The first command's outcome has been evicted; replaying the deposit
    // would double-credit, so it is refused instead.
    let error = engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, qty(1)))
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::CommandExpired(_)));
    assert_eq!(engine.balance(SELLER, BTC).available, amt(3));
}

#[tokio::test]
async fn a_post_only_order_that_would_cross_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;
    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    let mut place = match limit(cmd(2, 1), order(2, 1), BUYER, Side::Buy, price(100), qty(1)) {
        Command::Place(place) => place,
        _ => unreachable!(),
    };
    place.post_only = true;

    let outcome = engine
        .submit_committed(Command::Place(place))
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Rejected(Rejection::WouldTakeLiquidity));
    assert_eq!(engine.balance(BUYER, USD).reserved, 0);
}

#[tokio::test]
async fn an_order_off_the_lot_or_tick_grid_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    let outcome = engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100) + 1,
            qty(1),
        ))
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Rejected(Rejection::InvalidPrice));

    let outcome = engine
        .submit_committed(limit(
            cmd(1, 2),
            order(1, 2),
            SELLER,
            Side::Sell,
            price(100),
            qty(1) + 1,
        ))
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Rejected(Rejection::InvalidQuantity));
}

#[tokio::test]
async fn state_survives_a_clean_restart_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let (before_seller, before_buyer, applied) = {
        let mut engine = funded(dir.path()).await;
        engine
            .submit_committed(limit(
                cmd(1, 1),
                order(1, 1),
                SELLER,
                Side::Sell,
                price(100),
                qty(2),
            ))
            .await
            .unwrap();
        engine
            .submit_committed(limit(
                cmd(1, 2),
                order(1, 2),
                SELLER,
                Side::Sell,
                price(101),
                qty(3),
            ))
            .await
            .unwrap();
        engine
            .submit_committed(limit(
                cmd(2, 1),
                order(2, 1),
                BUYER,
                Side::Buy,
                price(100),
                qty(1),
            ))
            .await
            .unwrap();
        (
            engine.balance(SELLER, BTC),
            engine.balance(BUYER, USD),
            engine.applied_through(),
        )
    };

    let engine = open(dir.path());
    assert_eq!(engine.balance(SELLER, BTC), before_seller);
    assert_eq!(engine.balance(BUYER, USD), before_buyer);
    assert_eq!(engine.applied_through(), applied);
    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(1));
    assert_eq!(engine.open_order(order(1, 2)).unwrap().quantity, qty(3));
    assert_eq!(engine.best_ask(MARKET), Some((price(100), qty(1) as u128)));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_snapshot_replaces_the_log_without_changing_state() {
    let dir = tempfile::tempdir().unwrap();
    let expected = {
        let mut engine = funded(dir.path()).await;
        engine
            .submit_committed(limit(
                cmd(1, 1),
                order(1, 1),
                SELLER,
                Side::Sell,
                price(100),
                qty(2),
            ))
            .await
            .unwrap();
        engine
            .submit_committed(limit(
                cmd(2, 1),
                order(2, 1),
                BUYER,
                Side::Buy,
                price(100),
                qty(1),
            ))
            .await
            .unwrap();
        let sequence = engine.checkpoint().await.unwrap();
        assert!(sequence > 0);
        (
            engine.balance(SELLER, BTC),
            engine.balance(SELLER, USD),
            engine.balance(BUYER, BTC),
            engine.balance(BUYER, USD),
        )
    };

    let engine = open(dir.path());
    assert_eq!(
        (
            engine.balance(SELLER, BTC),
            engine.balance(SELLER, USD),
            engine.balance(BUYER, BTC),
            engine.balance(BUYER, USD),
        ),
        expected
    );
    // The resting maker's FIFO position survived the snapshot.
    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(1));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_public_market_snapshot_is_durable_and_price_time_ordered() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;

    for (command_id, order_id, side, order_price, quantity) in [
        (cmd(1, 1), order(1, 1), Side::Sell, price(102), qty(1)),
        (cmd(1, 2), order(1, 2), Side::Sell, price(101), qty(2)),
        (cmd(1, 3), order(1, 3), Side::Sell, price(101), qty(3)),
        (cmd(2, 1), order(2, 1), Side::Buy, price(98), qty(1)),
        (cmd(2, 2), order(2, 2), Side::Buy, price(99), qty(2)),
        (cmd(2, 3), order(2, 3), Side::Buy, price(99), qty(3)),
    ] {
        engine
            .submit_committed(limit(
                command_id,
                order_id,
                if side == Side::Buy { BUYER } else { SELLER },
                side,
                order_price,
                quantity,
            ))
            .await
            .unwrap();
    }

    let snapshot = engine.market_snapshot(MARKET).unwrap();
    assert_eq!(snapshot.wal_sequence, engine.applied_through());
    assert_eq!(snapshot.market_id, MARKET);
    assert_eq!(
        snapshot.bids,
        vec![
            MarketSnapshotOrder {
                order_id: order(2, 2),
                price: price(99),
                quantity: qty(2),
            },
            MarketSnapshotOrder {
                order_id: order(2, 3),
                price: price(99),
                quantity: qty(3),
            },
            MarketSnapshotOrder {
                order_id: order(2, 1),
                price: price(98),
                quantity: qty(1),
            },
        ]
    );
    assert_eq!(
        snapshot.asks,
        vec![
            MarketSnapshotOrder {
                order_id: order(1, 2),
                price: price(101),
                quantity: qty(2),
            },
            MarketSnapshotOrder {
                order_id: order(1, 3),
                price: price(101),
                quantity: qty(3),
            },
            MarketSnapshotOrder {
                order_id: order(1, 1),
                price: price(102),
                quantity: qty(1),
            },
        ]
    );
    assert_eq!(
        engine.market_snapshot(MarketId(999)).unwrap_err(),
        ReadError::UnknownMarket(MarketId(999))
    );
}

#[tokio::test]
async fn a_live_market_survives_replay_and_checkpoint_while_the_original_book_is_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = funded(dir.path()).await;
    let original_order = limit(
        cmd(1, 1),
        order(1, 1),
        SELLER,
        Side::Sell,
        price(100),
        qty(2),
    );
    engine.submit_committed(original_order).await.unwrap();
    let original = engine.market_snapshot(MARKET).unwrap();
    engine.checkpoint().await.unwrap();
    drop(engine);

    let mut engine = open(dir.path());
    assert_eq!(engine.market_snapshot(MARKET).unwrap(), original);
    let market_id = MarketId(2);
    let mut market = venue().markets.remove(0);
    market.id = market_id;
    market.symbol = "BTC-EUR".into();
    market.quote_asset_id = AssetId(3);
    market.quote_asset = "EUR".into();
    let list = |sequence, market| Command::Market {
        cmd_id: cmd(7, sequence),
        change: MarketChange::List(market),
    };
    let control = |sequence, status| Command::Market {
        cmd_id: cmd(7, sequence),
        change: MarketChange::SetStatus { market_id, status },
    };
    let mut invalid = market.clone();
    invalid.tick_size = 0;
    assert_eq!(
        engine.submit_committed(list(1, invalid)).await.unwrap(),
        Outcome::Rejected(Rejection::InvalidMarketDefinition(market_id))
    );
    assert_eq!(
        engine
            .submit_committed(list(2, market.clone()))
            .await
            .unwrap(),
        Outcome::MarketChanged {
            market_id,
            status: MarketStatus::Active
        }
    );
    let mut duplicate_symbol = market.clone();
    duplicate_symbol.id = MarketId(3);
    assert_eq!(
        engine
            .submit_committed(list(3, duplicate_symbol))
            .await
            .unwrap(),
        Outcome::Rejected(Rejection::DuplicateMarket(MarketId(3)))
    );

    let Command::Place(mut sell) = limit(
        cmd(1, 2),
        order(1, 2),
        SELLER,
        Side::Sell,
        price(101),
        qty(3),
    ) else {
        unreachable!()
    };
    sell.market_id = market_id;
    engine.submit_committed(Command::Place(sell)).await.unwrap();
    engine
        .submit_committed(control(4, MarketStatus::Paused))
        .await
        .unwrap();
    drop(engine);

    let mut engine = open(dir.path());
    assert_eq!(
        engine.market_snapshot(market_id).unwrap().status,
        MarketStatus::Paused
    );
    assert_eq!(engine.best_ask(market_id), Some((price(101), amt(3))));
    engine.checkpoint().await.unwrap();
    drop(engine);

    let mut engine = open(dir.path());
    assert_eq!(
        engine.market_catalog().unwrap().1[1],
        (market.clone(), MarketStatus::Paused)
    );
    assert_eq!(
        engine
            .submit_committed(control(5, MarketStatus::Retired))
            .await
            .unwrap(),
        Outcome::Rejected(Rejection::MarketHasOpenOrders(market_id))
    );
    assert_eq!(
        engine
            .submit_committed(Command::Cancel(engine::CancelOrder {
                cmd_id: cmd(1, 3),
                order_id: sell.order_id,
                account: SELLER,
            }))
            .await
            .unwrap(),
        Outcome::Cancelled {
            order_id: sell.order_id,
            released_amount: amt(3)
        }
    );
    let retire = control(6, MarketStatus::Retired);
    let outcome = Outcome::MarketChanged {
        market_id,
        status: MarketStatus::Retired,
    };
    assert_eq!(
        engine.submit_committed(retire.clone()).await.unwrap(),
        outcome
    );
    engine.checkpoint().await.unwrap();
    drop(engine);

    let mut engine = open(dir.path());
    assert_eq!(
        engine.market_catalog().unwrap().1[1],
        (market.clone(), MarketStatus::Retired)
    );
    let sequence = engine.applied_through();
    assert_eq!(engine.submit_committed(retire).await.unwrap(), outcome);
    assert_eq!(engine.applied_through(), sequence);
    assert_eq!(
        engine
            .submit_committed(control(7, MarketStatus::Active))
            .await
            .unwrap(),
        Outcome::Rejected(Rejection::InvalidMarketTransition(market_id))
    );
    assert_eq!(
        engine.submit_committed(list(8, market)).await.unwrap(),
        Outcome::Rejected(Rejection::DuplicateMarket(market_id))
    );
    assert_eq!(engine.market_snapshot(MARKET).unwrap().asks, original.asks);
    assert_eq!(engine.balance(SELLER, BTC).reserved, amt(2));
    assert!(engine.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn a_log_bound_to_another_market_configuration_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut engine = funded(dir.path()).await;
        engine
            .submit_committed(limit(
                cmd(1, 1),
                order(1, 1),
                SELLER,
                Side::Sell,
                price(100),
                qty(2),
            ))
            .await
            .unwrap();
    }

    // Changing a market's tick size changes what every recorded price means.
    let mut config = config(dir.path());
    config.venue =
        VenueConfig::parse(&VENUE_TOML.replace("tick_size = \"0.01\"", "tick_size = \"0.05\""))
            .unwrap();

    match engine::Engine::open(config) {
        Err(EngineError::FingerprintMismatch { .. }) => {}
        Err(other) => panic!("expected a fingerprint mismatch, got {other:?}"),
        Ok(_) => panic!("expected a fingerprint mismatch, but the engine opened"),
    }
}

#[tokio::test]
async fn an_open_order_id_cannot_be_reused_in_another_market() {
    // The book only detects duplicates within its own market; the engine must
    // refuse a reuse venue-wide, or the second order would overwrite the
    // first's open-order state and orphan its hold.
    const ETH: AssetId = AssetId(3);
    const ETH_MARKET: MarketId = MarketId(2);
    let two_markets = format!(
        r#"{VENUE_TOML}
[[market]]
id = 2
symbol = "ETH-USD"
base_asset_id = 3
base_asset = "ETH"
quote_asset_id = 2
quote_asset = "USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 64
max_price_levels = 16
"#
    );

    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.venue = VenueConfig::parse(&two_markets).unwrap();
    let mut engine = engine::Engine::open(config).unwrap();
    engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, qty(10)))
        .await
        .unwrap();
    engine
        .submit_committed(deposit(cmd(0, 2), SELLER, ETH, qty(10)))
        .await
        .unwrap();

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    let mut reuse = match limit(
        cmd(1, 2),
        order(1, 1),
        SELLER,
        Side::Sell,
        price(10),
        qty(1),
    ) {
        Command::Place(place) => place,
        _ => unreachable!(),
    };
    reuse.market_id = ETH_MARKET;
    let outcome = engine
        .submit_committed(Command::Place(reuse))
        .await
        .unwrap();

    assert_eq!(outcome, Outcome::Rejected(Rejection::DuplicateOrder));
    // The original order and its hold are untouched, and nothing rests in
    // the second market.
    let open = engine.open_order(order(1, 1)).unwrap();
    assert_eq!(open.market_id, MARKET);
    assert_eq!(open.quantity, qty(2));
    assert_eq!(engine.balance(SELLER, ETH).reserved, 0);
    assert!(engine.best_ask(ETH_MARKET).is_none());
    assert_eq!(engine.state().ledger.open_reservation_count(), 1);
}

#[tokio::test]
async fn a_deposit_overflowing_the_total_balance_is_rejected_without_poisoning() {
    // `available + amount` can fit while `available + reserved + amount`
    // overflows; the plan must reject exactly what apply would refuse, or the
    // journalled record poisons the engine.
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());
    engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, Amount::MAX))
        .await
        .unwrap();
    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(1),
        ))
        .await
        .unwrap();
    assert_eq!(engine.balance(SELLER, BTC).reserved, amt(1));

    let outcome = engine
        .submit_committed(deposit(cmd(0, 2), SELLER, BTC, qty(1)))
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Rejected(Rejection::BalanceOverflow));
    assert!(!engine.is_poisoned());

    // The engine still serves work afterwards.
    engine
        .submit_committed(withdraw(cmd(0, 3), SELLER, BTC, qty(1)))
        .await
        .unwrap();
}

#[tokio::test]
async fn lifetime_funding_overflow_is_rejected_across_accounts_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());
    let initial = [
        deposit(cmd(0, 1), SELLER, BTC, Amount::MAX),
        withdraw(cmd(0, 2), SELLER, BTC, Amount::MAX),
    ];
    for command in initial {
        assert!(matches!(
            engine.submit_committed(command).await.unwrap(),
            Outcome::Funded { .. }
        ));
    }
    let rejected = deposit(cmd(0, 3), BUYER, BTC, 1_u128);
    assert_eq!(
        engine.submit_committed(rejected.clone()).await.unwrap(),
        Outcome::Rejected(Rejection::BalanceOverflow)
    );
    assert!(!engine.is_poisoned());
    assert!(engine.state().ledger.funding_invariant_holds());
    drop(engine);

    let mut recovered = open(dir.path());
    let funding = recovered.state().ledger.funding_for(&BTC);
    assert_eq!(funding.gross_deposited, Amount::MAX);
    assert_eq!(funding.gross_withdrawn, Amount::MAX);
    assert_eq!(funding.deposit_count, 1);
    assert_eq!(funding.withdraw_count, 1);
    assert_eq!(recovered.balance(BUYER, BTC).available, 0);
    assert!(recovered.state().ledger.funding_invariant_holds());
    assert_eq!(
        recovered.submit_committed(rejected).await.unwrap(),
        Outcome::Rejected(Rejection::BalanceOverflow)
    );
}

#[tokio::test]
async fn a_multi_fill_with_an_overflowing_self_trade_rejects_the_entire_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());
    let ask = price(100);
    let initial = [
        deposit(cmd(0, 1), SELLER, BTC, qty(1)),
        deposit(cmd(0, 2), BUYER, BTC, qty(2)),
        deposit(cmd(0, 3), BUYER, USD, Amount::MAX),
        limit(cmd(1, 1), order(1, 1), SELLER, Side::Sell, ask, qty(1)),
        limit(cmd(1, 2), order(1, 2), BUYER, Side::Sell, ask, qty(2)),
    ];
    for command in initial {
        assert!(!matches!(
            engine.submit_committed(command).await.unwrap(),
            Outcome::Rejected(_)
        ));
    }

    let sweep = limit(cmd(1, 3), order(1, 3), BUYER, Side::Buy, ask, qty(3));
    let rejected = Outcome::Rejected(Rejection::BalanceOverflow);
    assert_eq!(
        engine.submit_committed(sweep.clone()).await.unwrap(),
        rejected
    );
    assert!(!engine.is_poisoned());
    drop(engine);

    let mut recovered = open(dir.path());
    assert_eq!(recovered.submit_committed(sweep).await.unwrap(), rejected);
    assert_eq!(recovered.open_order(order(1, 1)).unwrap().quantity, qty(1));
    assert_eq!(recovered.open_order(order(1, 2)).unwrap().quantity, qty(2));
    assert!(recovered.open_order(order(1, 3)).is_none());
    assert_eq!(recovered.state().ledger.open_reservation_count(), 2);
    assert_eq!(recovered.balance(BUYER, USD).available, Amount::MAX);
    assert_eq!(recovered.balance(BUYER, USD).reserved, 0);
    assert_eq!(recovered.balance(BUYER, BTC).reserved, amt(2));
    assert_eq!(recovered.balance(SELLER, BTC).reserved, amt(1));
    assert_eq!(recovered.balance(SELLER, USD).available, 0);
    assert!(recovered.state().ledger.funding_invariant_holds());

    // Both fills fit once the first fill frees enough room for the self-trade.
    let smaller_sweep = limit(cmd(1, 4), order(1, 4), BUYER, Side::Buy, ask, qty(2));
    assert!(matches!(
        recovered.submit_committed(smaller_sweep).await.unwrap(),
        Outcome::Placed {
            disposition: Disposition::Filled,
            ..
        }
    ));
    assert_eq!(
        recovered.balance(BUYER, USD).available,
        Amount::MAX - u128::from(ask)
    );
    assert_eq!(recovered.open_order(order(1, 2)).unwrap().quantity, qty(1));
    assert!(recovered.state().ledger.funding_invariant_holds());
}

#[tokio::test]
async fn self_trade_prevention_halts_the_walk_and_returns_the_whole_hold() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());
    engine
        .submit_committed(deposit(cmd(0, 1), SELLER, BTC, qty(10)))
        .await
        .unwrap();
    engine
        .submit_committed(deposit(cmd(0, 2), SELLER, USD, price(10_000)))
        .await
        .unwrap();

    engine
        .submit_committed(limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(2),
        ))
        .await
        .unwrap();

    let mut place = match limit(
        cmd(1, 2),
        order(1, 2),
        SELLER,
        Side::Buy,
        price(100),
        qty(2),
    ) {
        Command::Place(place) => place,
        _ => unreachable!(),
    };
    place.self_trade_prevention = true;
    let outcome = engine
        .submit_committed(Command::Place(place))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        Outcome::Placed {
            order_id: order(1, 2),
            filled_quantity: 0,
            resting_quantity: 0,
            disposition: Disposition::Cancelled,
        }
    );
    // The taker's whole hold came back and the resting maker is untouched.
    assert_eq!(engine.balance(SELLER, USD).available, amt(10_000));
    assert_eq!(engine.balance(SELLER, USD).reserved, 0);
    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(2));
    assert!(engine.state().ledger.funding_invariant_holds());
}
