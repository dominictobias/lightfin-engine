---
title: Rust SDK
description: Send commands, handle committed receipts, and follow live feeds from a Rust gateway.
---

Use `lightfin-venue-sdk` to connect your Rust gateway to a Lightfin deployment. Start with `Client` for command entry, `Outbox` for durable retries, and a separate socket for each live feed. The SDK uses blocking I/O, so give each command worker its own client.

[Open the generated Rust API reference ↗](../../api/lightfin_venue_sdk/index.html)

## Add the crate

Pin the SDK to the same commit as the engine you deploy while the protocol is evolving.

```toml title="Cargo.toml"
[dependencies]
lightfin-venue-sdk = { git = "https://github.com/dominictobias/lightfin-engine.git", rev = "<commit-sha>" }
```

The default `outbox` feature provides a durable outbox backed by an append-only WAL. Gateways with their own transactional command store can disable that feature and use `Batch` to encode commands for `Client::exchange` or `Client::exchange_into`.

## Submit an authorized order

Open the client and outbox once and keep them for subsequent commands. Configure the stream ID and gateway source IP on every engine node. In this example, the caller provides an order it has already authorized and a stable operation key, such as a persisted request ID.

```rust
use std::time::Duration;

use lightfin_venue_sdk::{Client, Reply, outbox::Outbox};
use lightfin_venue_sdk::wire::{PlaceOrder, Request, Response};

fn place_order(
    client: &mut Client,
    outbox: &Outbox,
    operation_key: &str,
    order: PlaceOrder,
) -> Result<Vec<Reply>, lightfin_venue_sdk::outbox::Error> {
    let replies = outbox.submit(
        client, 7, operation_key, &[Request::Place(order)], Duration::from_secs(3),
    )?;

    for reply in &replies {
        if let Response::Committed { wal_sequence, outcome } = reply.message {
            println!("WAL {wal_sequence}: {outcome:?}");
        }
    }
    Ok(replies)
}
```

A committed rejection is a business outcome inside a receipt. A timeout can mean some or all of the batch committed. Retry with the same operation key and identical commands. On startup, call `Outbox::recover` for each gateway stream before taking new work, then reconcile any returned receipts with the venue's records.

Keep one outbox per engine history. An outbox holds one pending operation per gateway stream and retains its completed receipts. Startup time and disk usage grow with that history. If you reuse `Client::exchange` with your own store, persist the exact encoded bytes and sequences before sending them. See the [gateway contract](../../reference/protocol/) for expired outcomes and failover.

## Read the live feeds

Bind a `MarketFeed` for public order and trade events and a `PrivateFeed` for account effects. On multicast, supply the multicast interface when you subscribe. A `read()` yields an event and an optional discontinuity. If you see a gap or a new epoch, recover from your last fully applied write-ahead log (WAL) record before applying further live events.

For private events, apply the entire record and update your replay cursor in the same venue transaction. See [venue integration](../../concepts/venue-integration/) for the full handoff.
