use std::fs;
use std::path::PathBuf;
use std::process::Command;

use engine::{
    AccountId, Command as EngineCommand, CommandId, Engine, EngineConfig, MarketId, OrderId,
    OrderType, PlaceOrder, SCALE, Side, TimeInForce, VenueConfig, VenueId,
};

fn recovery_output(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

async fn append_order(engine: &mut Engine, sequence: u64, side: Side, size: u64) -> u64 {
    let gateway = VenueId(1);
    let order = EngineCommand::Place(PlaceOrder {
        cmd_id: CommandId::new(gateway, sequence),
        order_id: OrderId::new(gateway, sequence),
        account: AccountId(sequence),
        market_id: MarketId(1),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::GoodTilCancelled,
        price: 100 * SCALE,
        quantity: size * SCALE,
        post_only: false,
        self_trade_prevention: false,
    });
    let entry = engine.submit(order, 0).unwrap();
    let index = entry.sequence;
    entry.confirm().await.unwrap();
    index
}

#[tokio::test]
async fn published_archive_can_seed_and_report_the_committed_wal() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("voter");
    let vault = root.path().join("vault");
    let config = root.path().join("venue.toml");
    let topology = root.path().join("voters.txt");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&vault).unwrap();
    fs::write(&topology, "1 2 3\n").unwrap();
    fs::write(
        &config,
        r#"
venue_id = "recovery-test"

[[market]]
id = 1
symbol = "BTC-USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 16
max_price_levels = 16
"#,
    )
    .unwrap();

    let mut hard_state = wal::HardState {
        term: 7,
        vote: 2,
        commit: 0,
    };
    wal::write_hard_state(&source, hard_state).unwrap();
    let venue = VenueConfig::load(&config).unwrap();
    let mut engine = Engine::open(EngineConfig::new(&source, venue)).unwrap();
    append_order(&mut engine, 1, Side::Sell, 4).await;
    let checkpoint = engine.checkpoint().await.unwrap();
    hard_state.commit = append_order(&mut engine, 2, Side::Buy, 1).await;
    // Simulate a tail that became durable on one voter without reaching quorum.
    append_order(&mut engine, 3, Side::Buy, 2).await;
    drop(engine);
    wal::write_hard_state(&source, hard_state).unwrap();

    let binary = env!("CARGO_BIN_EXE_lightfin-recovery");
    let archive = recovery_output(
        Command::new(binary)
            .arg("retain")
            .arg("--source")
            .arg(&source)
            .arg("--vault")
            .arg(vault)
            .arg("--config")
            .arg(config)
            .arg("--topology")
            .arg(topology)
            .args(["--release-id", "test-release"]),
    );
    let archive = PathBuf::from(archive.trim_end());
    fs::remove_dir_all(source).unwrap();
    let seed = root.path().join("seed");
    assert_eq!(
        recovery_output(
            Command::new(binary)
                .args(["copy", "--source"])
                .arg(&archive)
                .arg("--output")
                .arg(&seed)
        ),
        format!(
            "checkpoint {checkpoint}, committed through {}\n",
            hard_state.commit
        )
    );

    let expected = format!(
        "wal_sequence\t{}\norder\t1:1\t1\t1\tsell\t10000000000\t300000000\t{checkpoint}\ngateway\t1\t2\n",
        hard_state.commit
    );
    for source in [&archive, &seed] {
        let report = recovery_output(
            Command::new(binary)
                .args(["report", "--source"])
                .arg(source)
                .arg("--config")
                .arg(archive.join("venue.toml")),
        );
        assert_eq!(report, expected, "{}", source.display());
    }

    // A lower commit hint would otherwise yield a valid but older seed.
    let archived_wal = archive.join("wal");
    let mut archived_state = wal::read_hard_state(&archived_wal).unwrap();
    archived_state.commit = checkpoint;
    wal::write_hard_state(&archived_wal, archived_state).unwrap();

    let rejected_seed = root.path().join("rejected-seed");
    for (command, flag, path) in [
        ("copy", "--output", rejected_seed.clone()),
        ("report", "--config", archive.join("venue.toml")),
    ] {
        let output = Command::new(binary)
            .args([command, "--source"])
            .arg(&archive)
            .arg(flag)
            .arg(path)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{command} accepted an older WAL");
        assert!(output.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("archive manifest does not match WAL")
        );
    }
    assert!(!rejected_seed.exists());
}
