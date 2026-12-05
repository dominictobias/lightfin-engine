//! End-to-end matching, sequencing, and recovery.

mod common;

use common::*;
use engine::{
    AccountId, Command, Disposition, Engine, EngineError, MAX_MAKER_VISITS_PER_ORDER,
    MAX_PLACED_RECORD_BYTES, MarketChange, MarketId, MarketSnapshotOrder, MarketStatus, Outcome,
    ReadError, Record, Rejection, Side, TimeInForce, VenueConfig,
};

#[tokio::test]
async fn a_resting_order_is_visible_on_the_book() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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

    assert_eq!(engine.best_ask(MARKET), Some((price(100), qty(2) as u128)));
}

#[tokio::test]
async fn a_full_fill_removes_both_orders() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
async fn a_partial_fill_rests_the_unfilled_quantity() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
}

#[tokio::test]
async fn an_ioc_remainder_is_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
}

#[tokio::test]
async fn cancelling_removes_the_order_and_reports_cancelled_quantity() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
            cancelled_quantity: qty(2),
        }
    );

    assert!(engine.best_ask(MARKET).is_none());
    assert!(engine.open_order(order(1, 1)).is_none());
}

#[tokio::test]
async fn cancelling_someone_elses_order_is_refused_without_touching_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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

    assert!(engine.open_order(order(1, 1)).is_some());
}

#[tokio::test]
async fn retrying_a_command_replays_its_outcome_instead_of_matching_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
}

#[tokio::test]
async fn a_command_older_than_the_retained_window_is_refused_not_reprocessed() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.command_window = 2;
    let mut engine = engine::Engine::open(config).unwrap();

    let resting = |sequence| {
        limit(
            cmd(1, sequence),
            order(1, sequence),
            SELLER,
            Side::Sell,
            price(100),
            qty(1),
        )
    };
    for sequence in 1..=3 {
        engine.submit_committed(resting(sequence)).await.unwrap();
    }

    let error = engine.submit_committed(resting(1)).await.unwrap_err();
    assert!(matches!(error, EngineError::CommandExpired(_)));
}

#[tokio::test]
async fn a_post_only_order_that_would_cross_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());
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
}

#[tokio::test]
async fn an_order_off_the_lot_or_tick_grid_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
    let before = {
        let mut engine = open(dir.path());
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
        engine.reconciliation().unwrap()
    };

    let engine = open(dir.path());

    assert_eq!(engine.reconciliation().unwrap(), before);
    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(1));
    assert_eq!(engine.open_order(order(1, 2)).unwrap().quantity, qty(3));
    assert_eq!(engine.best_ask(MARKET), Some((price(100), qty(1) as u128)));
}

#[tokio::test]
async fn a_snapshot_replaces_the_log_without_changing_state() {
    let dir = tempfile::tempdir().unwrap();
    let expected = {
        let mut engine = open(dir.path());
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
        engine.reconciliation().unwrap()
    };

    let engine = open(dir.path());
    assert_eq!(engine.reconciliation().unwrap(), expected);
    // The resting maker's FIFO position survived the snapshot.
    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(1));
}

#[tokio::test]
async fn a_public_market_snapshot_is_durable_and_price_time_ordered() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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
    let mut engine = open(dir.path());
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
    assert_eq!(
        engine.best_ask(market_id),
        Some((price(101), u128::from(qty(3))))
    );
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
            cancelled_quantity: qty(3)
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
}

#[tokio::test]
async fn a_log_bound_to_another_market_configuration_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut engine = open(dir.path());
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
    // first's open-order state.
    const ETH_MARKET: MarketId = MarketId(2);
    let two_markets = format!(
        r#"{VENUE_TOML}
[[market]]
id = 2
symbol = "ETH-USD"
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
    // The original order is untouched, and nothing rests in
    // the second market.
    let open = engine.open_order(order(1, 1)).unwrap();
    assert_eq!(open.market_id, MARKET);
    assert_eq!(open.quantity, qty(2));

    assert!(engine.best_ask(ETH_MARKET).is_none());
}

#[tokio::test]
async fn self_trade_prevention_halts_the_walk_and_preserves_the_maker() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(dir.path());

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

    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(2));
}
