# Lightfin Rust venue SDK

`lightfin-venue-sdk` is a blocking Rust client for the trusted venue UDP
protocol. It uses the same FIX SBE codecs as the engine. The venue gateway
owns user authorization, pre-trade checks, settlement, and its public API.
[Gateway protocol](../../lightfin_engine/docs/protocol.md) · [Venue clearing](../../lightfin_engine/docs/venue-cleared-matching.md)

Depend on the SDK directly from GitHub. During pre-alpha, pin `rev` to the
Lightfin commit deployed by your venue so the engine and SDK use the same schema.

```toml
[dependencies]
lightfin-venue-sdk = { git = "https://github.com/dominictobias/lightfin-engine.git", rev = "<commit-sha>" }
```

For local development, use a path relative to your gateway's manifest.

```toml
[dependencies]
lightfin-venue-sdk = { path = "../lightfin-engine/sdk/rust" }
```

The durable command log is enabled by default. It stores exact requests and
completed receipts in a local append-only WAL. Set `default-features = false`
if your gateway already persists command sequences, request bytes, and
committed outcomes in its own durable store.

## Submit commands

```rust
use std::{net::SocketAddr, path::Path, time::Duration};

use lightfin_venue_sdk::Client;
use lightfin_venue_sdk::outbox::Outbox;
use lightfin_venue_sdk::wire::{PlaceOrder, Request, Response};

fn submit(
    nodes: &[SocketAddr],
    log_path: &Path,
    venue_id: u32,
    operation_key: &str,
    order: PlaceOrder,
) -> Result<Vec<lightfin_venue_sdk::Reply>, Box<dyn std::error::Error>> {
    let mut client = Client::connect(nodes)?;
    let command_log = Outbox::open(log_path)?;
    let timeout = Duration::from_secs(3);

    if let Some((key, replies)) = command_log.recover(&mut client, venue_id, timeout)? {
        // Reconcile the completed operation with the venue's own records.
        println!("Recovered {key}: {replies:?}");
    }

    let replies = command_log.submit(
        &mut client, venue_id, operation_key, &[Request::Place(order)], timeout,
    )?;
    for reply in &replies {
        if let Response::Committed { wal_sequence, outcome } = reply.message {
            println!("Command {} committed at {wal_sequence}: {outcome:?}", reply.sequence);
        }
    }
    Ok(replies)
}
```

In a long-lived gateway, open the client and the command log once and reuse them.
A batch supports up to 1,024 contiguous commands for one venue ID, including
placement, cancellation, amendment, listing, and market status changes.
Configure the venue ID, source IPs, and permissions on each engine node. Use
`Client::health` for the unsequenced health probe. [Gateway permissions](../../lightfin_engine/docs/protocol.md#gateway-permissions)

Use one durable command log per engine deployment. The log assigns sequences
starting at one for a new venue ID, saves exact command bytes before sending,
and allows one pending operation per venue ID. Keep a stable business
operation key and repeat it with the same commands to retrieve existing
receipts. `recover` retries an outstanding operation from the saved bytes.
Each operation key can be up to 32,768 UTF-8 bytes. Share clones of one open
`Outbox` among command workers. The file lock prevents a second writer.

The WAL syncs the request before sending and syncs the receipts and sequence
advancement together before returning. It retains all completed receipts.
Opening the log scans its records to rebuild an in-memory key and offset
index. Recovery trims incomplete trailing records and reports a corrupted
complete record. Startup work, disk usage, and index size grow with retained
history. Use a fresh WAL for a new engine history, where venue sequences start
at one. Previous SQLite outbox files are rejected.

If you own the transactional log, use `Batch` to encode commands starting at
your persisted next sequence. Save the resulting bytes before passing them to
`Client::exchange` or `Client::exchange_into`. The client packs UDP datagrams,
follows leader hints, and retries unanswered commands using the original
bytes. Replies are in request order. After an error, the engine may have
committed a prefix or the entire batch. Retry with the original bytes.
`Outcome::Rejected` is a committed result. `Error::Refused` is an engine
protocol reply. If its code is `OutcomeExpired`, reconcile the missing
outcome using the venue's records and committed engine history. [Command durability](../../lightfin_engine/docs/protocol.md#durability)

## Read live feeds

Use `MarketFeed` for public market data and `PrivateFeed` for private account
events. Use `bind` for unicast, `subscribe` for multicast with an explicit
interface, or `from_socket` for a configured UDP socket. The reader drains all
packed frames and reports gaps or epoch changes. On either discontinuity,
recover from the last applied WAL coordinate before applying more live events.
Apply a private WAL record only after receiving all `event_count` events.
[Public feed handoff](../../lightfin_engine/docs/protocol.md#public-market-data-exhaust) · [Private account feed](../../lightfin_engine/docs/protocol.md#private-account-state-plane)

## Run the examples

The standalone gateway demonstrates order entry with the command WAL. The
ledger example uses committed private-feed replay to recover venue balances.
[Run the Rust venue examples](../../venue_rust_example/README.md).

From `lightfin_engine/`, run the SDK tests with `cargo test -p lightfin-venue-sdk`.

## Generate the API reference

From `lightfin_engine/`, generate the reference with stable rustdoc and run the SDK documentation tests.

```sh
cargo doc --locked --no-deps --all-features \
  -p lightfin-venue-sdk -p lightfin-protocol -p lightfin_sbe
cargo test --locked -p lightfin-venue-sdk --doc
```

Open `target/doc/lightfin_venue_sdk/index.html` to browse the result.

Add crate and module guides with `//!`, document public items with `///`, and
use intra-doc links such as `[Client::exchange]` in the comments. Rust code
blocks become documentation tests. Mark examples that need a live engine
`no_run` so Cargo still checks that they compile.

The [documentation site](../../docs-site/README.md) builds a themed version
alongside the guides and includes the linked wire protocol and SBE types.
