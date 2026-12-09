# Lightfin venue SDK

The Go SDK uses generated FIX SBE codecs for order entry and both UDP feeds. It packs batches, follows leader redirects, and retries outstanding commands with their original bytes. The optional durable command log uses bbolt to store the gateway's pending engine commands and completed receipts in a local database file. The same implementation is available through a C ABI.

## Go

The module currently lives in this repository. See the [example module](../../venue_go_example/go.mod) for a local dependency and the [runnable gateway](../../venue_go_example/README.md) for an order and feed walkthrough.

```go
client, err := lightfin.Dial(nodes)
if err != nil {
    return err
}
defer client.Close()

commandLog, err := outbox.Open("venue.outbox")
if err != nil {
    return err
}
defer commandLog.Close()

replies, err := commandLog.Submit(ctx, client, venueID, operationID, func(b *lightfin.Batch) {
    b.Place(order)
})
```

Use one durable command log per engine deployment and one sequencer per venue ID. A batch holds up to 1,024 commands for one venue. The log assigns sequences and saves the exact command bytes before sending. Use a stable operation key and repeat it with the same commands to retrieve existing receipts. `Recover` retries a pending operation using the saved bytes. The log retains completed receipts for the life of the database. If your venue already persists command sequences, request bytes, and committed outcomes in its own log, call `Exchange` with presequenced SBE batches.

Configure each gateway's venue ID, source IPs and permissions on every engine node. The client returns a `RefusedError` with code `Unauthorized` when the engine refuses a request under these grants. [Gateway permissions](../../lightfin_engine/docs/protocol.md#gateway-permissions)

A gateway with `market_administration` can append `Batch.ListMarket` and
`Batch.SetMarketStatus` commands. Persist the encoded command bytes with the
original sequence and use `Exchange`, or pass the encoded templates through
`Outbox.SubmitFrames` for sequencing and persistence. Successful replies
decode as `*sbe.CommittedMarketChanged`. Public feed consumers receive
`*sbe.MarketListed` and `*sbe.MarketStatusChanged`. [Market lifecycle](../../lightfin_engine/docs/protocol.md#market-lifecycle)

A successful cancel replies with `*sbe.CommittedVenueCancelled`.
`Batch.Amend(Amendment{...})` replaces a resting order's price and remaining
quantity under the same order ID. The successful reply decodes as
`*sbe.CommittedAmended`. Public and private feed consumers receive
`*sbe.OrderAmended` and `*sbe.VenueOrderAmended` after any replacement fills
from the same WAL record. [Amendment contract](../../lightfin_engine/docs/protocol.md#atomic-amendment)

The private feed also exposes
`*sbe.VenueExecution`, `*sbe.VenueOrderPlaced`,
`*sbe.VenueOrderCancelled` and `*sbe.CommandRejected`.
Use the original command identity from the venue's durable command log to resolve outcomes during
replay. [Venue clearing contract](../../lightfin_engine/docs/venue-cleared-matching.md)

`ListenMarket` and `ListenPrivate` return typed events backed by their receive bytes. A gap or epoch change means the consumer needs its recovery path before applying further live events. Apply a private WAL record only after receiving all of its events. [Protocol contract](../../lightfin_engine/docs/protocol.md) · [Go venue ledger recovery example](../../venue_go_example/README.md#recover-the-venue-ledger)

## Native ABI and other languages

From this directory, use a Go installation with cgo and a C compiler.

```sh
go build -buildmode=c-shared -o liblightfin.so ./cmd/lightfin-client
```

On macOS use `liblightfin.dylib` as the output name. Go emits a `liblightfin.h` header alongside the library. A venue can bind those functions from its language and use codecs generated from [lightfin.xml](../../lightfin_engine/schema/lightfin.xml).

| Functions | Contract |
| --- | --- |
| `lf_open`, `lf_close` | Open a session using comma-separated UDP endpoints. Close releases any session, command log, or feed handle. |
| `lf_exchange` | Send presequenced frames for one venue, or a single health request. A caller with its own log retains the original command bytes across failures. |
| `lf_outbox_open`, `lf_submit` | Open a durable command log and submit command batches through it. Submit takes a venue ID and a stable operation key, assigns identities over the supplied SBE command templates, and returns packed outcomes in request order. |
| `lf_recover` | Recover a pending operation and return its key and packed outcomes. Provide a 32,769-byte key buffer. An empty key and zero output length mean there was no pending operation. |
| `lf_feed_open`, `lf_feed_read` | Receive one SBE event at a time. Read blocks until an event, error, or close. The gap output is 0 for continuity, 1 for a packet gap, and 2 for an epoch change. |

Buffers belong to the caller. Status 0 means success, 1 means an output buffer is too small, and −1 means an error with a message in the supplied error buffer. For status 1, the length output gives the required reply capacity. Sizing calls do not send commands or consume a feed event. After an ambiguous send failure, retry with the same presequenced bytes or recover through the same command log.

## Regenerate codecs

Fetch `sbe-all-1.42.1.jar` from [Maven Central](https://repo.maven.apache.org/maven2/uk/co/real-logic/sbe-all/1.42.1/). With a JDK and Rustfmt installed, run this from the repository root.

```sh
python3 lightfin_engine/schema/generate.py /path/to/sbe-all-1.42.1.jar
python3 lightfin_engine/schema/generate.py --check /path/to/sbe-all-1.42.1.jar
```

The generated Go and Rust codecs are checked in, so ordinary builds do not need Java. For another language, pass `-Dsbe.target.language=Java`, `C`, `Cpp`, or `uk.co.real_logic.sbe.generation.csharp.CSharp` to SbeTool. [Generator options](https://github.com/aeron-io/simple-binary-encoding/wiki/Sbe-Tool-Guide)

The [shared wire vectors](../../lightfin_engine/schema/vectors.txt) hold one hexadecimal frame per template. The Go, Rust, and JVM SDKs run tests against the same frames.
