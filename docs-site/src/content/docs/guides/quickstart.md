---
title: Quickstart
description: Run Lightfin locally and watch two BTC/USD orders match.
---

Run a local exchange in miniature. The demo starts Lightfin, sends two BTC/USD orders from the Rust gateway, and prints the committed trade.

## Run your first trade

You need a checkout of [Lightfin](https://github.com/dominictobias/lightfin-engine), a current Rust toolchain with Cargo, and `protoc` on your `PATH`. On macOS, install `protoc` with `brew install protobuf`. On Debian or Ubuntu, use `sudo apt install protobuf-compiler`.

Run this from the repository root on macOS or Linux.

```bash
bash ./lightfin_engine/deploy/quickstart.sh
```

The first run builds both binaries in release mode. Every run creates a fresh directory under `lightfin_engine/data/`, starts a loopback-only engine, runs the gateway, and stops the engine when the gateway exits. The directory preserves the engine log, its write-ahead log, and the matching gateway command log.

Look for two `Committed` receipts, a public `Trade`, and private `VenueExecution` and `VenueOrderPlaced` events. The sell order rests first. The buy order then fills it at 30,000 USD for 0.001 BTC.

## Keep a node running

To keep the engine up while you work on the gateway, start it from `lightfin_engine/`.

```bash
cd lightfin_engine
cargo run --locked --release -p lightfin-server -- \
  --config config/venue.example.toml \
  --data-dir data/local \
  --bind 127.0.0.1:9000 \
  --market-data 127.0.0.1:9101 \
  --private-data 127.0.0.1:9102
```

In another terminal, enter `lightfin_engine/` and run the gateway against that engine.

```bash
cd lightfin_engine
cargo run --locked --release -p venue-rust-example -- \
  --command-log data/local/venue.wal
```

The next gateway run reuses its saved command receipts. Live UDP events are emitted when the trade first commits. The [ledger example](https://github.com/dominictobias/lightfin-engine/tree/main/venue_rust_example#recover-the-venue-ledger) shows how a gateway can replay those events after a restart.

:::tip[If a port is already in use]
The demo uses loopback UDP ports `9000`, `9101`, and `9102`. Stop the local demo or test process occupying those ports. To run both side by side, use the manual commands with matching engine and gateway addresses.
:::

## Build on the demo

- Use the [Rust SDK guide](../rust-sdk/) to submit commands from your own gateway.
- Read [venue integration](../../concepts/venue-integration/) to connect your risk and settlement systems.
- Follow [deployment](../../operations/deploy/) when you want a long-running three-node service.
