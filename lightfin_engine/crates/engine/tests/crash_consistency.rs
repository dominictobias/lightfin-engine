//! Crash consistency at every durable boundary.
//!
//! A trade is one record. At every truncation point the engine must recover to
//! a state where the maker remainder and taker outcome agree.

mod common;

use std::path::Path;
use std::time::Duration;

use common::*;
use engine::{Command, Engine, Outcome, Side};

/// What a venue can actually observe. Raw snapshot bytes are not canonical
/// (the state's `AHashMap`s seed their iteration order per process), so
/// recovery equality is asserted over this projection instead.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Observed {
    maker_resting: Option<u64>,
    taker_resting: Option<u64>,
    open_orders: usize,
    best_ask: Option<(u64, u128)>,
}

fn observe(engine: &Engine) -> Observed {
    Observed {
        maker_resting: engine.open_order(order(1, 1)).map(|o| o.quantity),
        taker_resting: engine.open_order(order(2, 1)).map(|o| o.quantity),
        open_orders: engine.state().open_order_count(),
        best_ask: engine.best_ask(MARKET),
    }
}

/// Runs the full lifecycle once and returns the exact WAL payloads it wrote.
async fn record_lifecycle(dir: &Path) -> Vec<Vec<u8>> {
    {
        let mut engine = open(dir);
        for command in lifecycle() {
            engine.submit_committed(command).await.unwrap();
        }
    }
    wal::replay(dir)
        .unwrap()
        .into_iter()
        .map(|entry| entry.payload)
        .collect()
}

/// Rest a maker, then partially fill it.
fn lifecycle() -> Vec<Command> {
    vec![
        limit(
            cmd(1, 1),
            order(1, 1),
            SELLER,
            Side::Sell,
            price(100),
            qty(4),
        ),
        limit(cmd(2, 1), order(2, 1), BUYER, Side::Buy, price(100), qty(3)),
    ]
}

/// Writes raw WAL payloads into a fresh directory, in order.
async fn write_entries(dir: &Path, entries: &[Vec<u8>]) {
    let wal = wal::Wal::open(wal::WalConfig {
        dir: dir.to_path_buf(),
        segment_max_bytes: 4096,
        flush_interval: Duration::from_millis(1),
        max_batch: 64,
        queue_capacity: wal::DEFAULT_QUEUE_CAPACITY,
        sync: wal::SyncLevel::Data,
    })
    .unwrap();
    for entry in entries {
        wal.append_durable(entry.clone()).await.unwrap();
    }
}

#[tokio::test]
async fn recovery_is_crash_consistent_at_every_durable_boundary() {
    let source = tempfile::tempdir().unwrap();
    let records = record_lifecycle(source.path()).await;
    // Binding, the resting maker, and the filling taker.
    assert_eq!(records.len(), 3);

    // Index of the record whose durability first makes the fill visible.
    const FILL_BOUNDARY: usize = 3;

    // The uninterrupted terminal state every crash must converge back to.
    let terminal_dir = tempfile::tempdir().unwrap();
    write_entries(terminal_dir.path(), &records).await;
    let terminal_engine = open(terminal_dir.path());
    let terminal = observe(&terminal_engine);
    let terminal_sequence = terminal_engine.applied_through();
    drop(terminal_engine);
    assert_eq!(terminal.maker_resting, Some(qty(1)));

    let mut previous_sequence = 0;
    for crash_after in 0..=records.len() {
        let dir = tempfile::tempdir().unwrap();
        write_entries(dir.path(), &records[..crash_after]).await;

        let engine = open(dir.path());
        let observed = observe(&engine);
        let sequence = engine.applied_through();

        let expected_maker = match crash_after {
            0..=1 => None,
            2 => Some(qty(4)),
            _ => Some(qty(1)),
        };
        assert_eq!(
            observed.maker_resting, expected_maker,
            "torn maker quantity at boundary {crash_after}"
        );
        assert!(
            observed.taker_resting.is_none(),
            "a fully-filling taker must never rest, boundary {crash_after}"
        );
        let taker = engine.state().lookup(cmd(2, 1));
        assert_eq!(
            matches!(taker, engine::Lookup::Known { outcome: Outcome::Placed { filled_quantity, .. }, .. } if filled_quantity == qty(3)),
            crash_after >= FILL_BOUNDARY
        );

        // The durable head only advances as more records survive.
        assert!(
            sequence >= previous_sequence,
            "durable head regressed at boundary {crash_after}"
        );
        previous_sequence = sequence;
        drop(engine);

        // 5. Recovering the identical prefix again is deterministic.
        let echo_dir = tempfile::tempdir().unwrap();
        write_entries(echo_dir.path(), &records[..crash_after]).await;
        let echo = open(echo_dir.path());
        assert_eq!(
            observe(&echo),
            observed,
            "recovery at boundary {crash_after} is not deterministic"
        );
        assert_eq!(echo.applied_through(), sequence);
        drop(echo);

        // 6. Compacting the recovered prefix to a snapshot preserves it.
        let mut compacting = open(dir.path());
        compacting.checkpoint().await.unwrap();
        drop(compacting);
        let compacted = open(dir.path());
        assert_eq!(
            observe(&compacted),
            observed,
            "snapshot compaction at boundary {crash_after} changed state"
        );
        drop(compacted);

        // 7. Restart-and-resume: appending the records that never made it
        //    lands the exact uninterrupted terminal state.
        let resume_dir = tempfile::tempdir().unwrap();
        write_entries(resume_dir.path(), &records[..crash_after]).await;
        write_entries(resume_dir.path(), &records[crash_after..]).await;
        let resumed = open(resume_dir.path());
        assert_eq!(
            observe(&resumed),
            terminal,
            "resuming after a crash at boundary {crash_after} diverged"
        );
        assert_eq!(resumed.applied_through(), terminal_sequence);
    }
}

#[tokio::test]
async fn a_crash_mid_lifecycle_lets_the_same_commands_be_retried_cleanly() {
    // A venue that never got its acknowledgement retries after the restart.
    // Whether or not its command survived, the retry must leave the venue in
    // the same place - never a double fill.
    let source = tempfile::tempdir().unwrap();
    let records = record_lifecycle(source.path()).await;

    let terminal_dir = tempfile::tempdir().unwrap();
    write_entries(terminal_dir.path(), &records).await;
    let terminal = observe(&open(terminal_dir.path()));

    for crash_after in 0..records.len() {
        let dir = tempfile::tempdir().unwrap();
        write_entries(dir.path(), &records[..crash_after]).await;

        let mut engine = open(dir.path());
        // Replay every command from the start, exactly as a reconnecting set
        // of venues would.
        for command in lifecycle() {
            engine.submit_committed(command).await.unwrap();
        }

        assert_eq!(
            observe(&engine),
            terminal,
            "retrying every command after a crash at boundary {crash_after} diverged"
        );
    }
}

#[tokio::test]
async fn a_torn_final_write_is_dropped_rather_than_half_applied() {
    // The classic power-loss failure: the process died mid-append, so the
    // last entry is physically incomplete on disk. Recovery must land on the
    // state before that entry, not somewhere in between.
    let source = tempfile::tempdir().unwrap();
    let records = record_lifecycle(source.path()).await;

    let dir = tempfile::tempdir().unwrap();
    write_entries(dir.path(), &records[..records.len() - 1]).await;
    let intact = observe(&open(dir.path()));

    // Write the whole lifecycle, then physically truncate the trade record
    // mid-way through the segment file.
    let full_dir = tempfile::tempdir().unwrap();
    write_entries(full_dir.path(), &records).await;
    let segment = std::fs::read_dir(full_dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().and_then(|e| e.to_str()) == Some("wal"))
        .max()
        .expect("a wal segment exists");
    let bytes = std::fs::metadata(&segment).unwrap().len();
    let last = records.last().unwrap().len() as u64;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&segment)
        .unwrap()
        .set_len(bytes - last / 2)
        .unwrap();

    let engine = open(full_dir.path());
    assert_eq!(
        observe(&engine),
        intact,
        "a torn tail record must not be partially applied"
    );

    // And the repaired log accepts new work, continuing from the intact
    // prefix rather than from the torn entry.
    let mut engine = engine;
    engine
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
    assert_eq!(engine.open_order(order(1, 1)).unwrap().quantity, qty(1));
}

#[tokio::test]
async fn many_interleaved_trades_preserve_the_book_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut engine = open(dir.path());

        // Rest a ladder of asks, then sweep it with crossing buys.
        for step in 0..10_u64 {
            engine
                .submit_committed(limit(
                    cmd(1, step + 1),
                    order(1, step + 1),
                    SELLER,
                    Side::Sell,
                    price(100 + step),
                    qty(2),
                ))
                .await
                .unwrap();
        }
        for step in 0..10_u64 {
            engine
                .submit_committed(limit(
                    cmd(2, step + 1),
                    order(2, step + 1),
                    BUYER,
                    Side::Buy,
                    price(105),
                    qty(1),
                ))
                .await
                .unwrap();
        }
    }

    let engine = open(dir.path());
    // Ten 1-lot buys at 105 all cross the ladder's 100..=105 levels.
    assert_eq!(
        engine.best_ask(MARKET),
        Some((price(105), u128::from(qty(2))))
    );
    assert_eq!(engine.state().open_order_count(), 5);
}
