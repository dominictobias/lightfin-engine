# Lightfin JVM venue SDK

A blocking Kotlin client for trusted Lightfin venue gateways, usable from Java or Kotlin on JDK 17+. It uses Java FIX SBE codecs generated from the engine's [schema](../../lightfin_engine/schema/lightfin.xml). Use the SDK from the same Lightfin revision as your engine. The venue still owns pre-trade authorization, clearing, and the public API. [Gateway protocol](../../lightfin_engine/docs/protocol.md) · [Venue clearing](../../lightfin_engine/docs/venue-cleared-matching.md)

From `sdk/jvm`, run `./gradlew test` or `./gradlew publishToMavenLocal` (on Windows, use `gradlew.bat`). For a local build, add `mavenLocal()` and `mavenCentral()` to your gateway's repositories, then depend on `io.lightfin:lightfin-venue-sdk:0.1.0-SNAPSHOT`. For source development, you can use `includeBuild("../lightfin-engine/sdk/jvm")` in your gateway's Gradle settings instead of publishing locally.

When starting your gateway, pass `--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED` for Agrona's low-latency SBE buffers on the classpath. On JDK 24+, also pass `--enable-native-access=ALL-UNNAMED` if you use the SQLite outbox. The SDK's test task sets both flags.

## Submit commands

Kotlin:

```kotlin
import io.lightfin.venue.Client
import io.lightfin.venue.Outbox
import io.lightfin.venue.Place
import java.net.InetSocketAddress
import java.nio.file.Path
import java.time.Duration
import lightfin_sbe.OrderType
import lightfin_sbe.Side
import lightfin_sbe.TimeInForce

fun submit(venueId: Long, operationKey: String, orderSequence: Long, accountId: Long) {
    val timeout = Duration.ofSeconds(3)
    val order = Place(orderSequence, accountId, 1, Side.Buy, OrderType.Limit,
        TimeInForce.GoodTilCancelled, false, true, 5_000_000_000_000L, 100_000L)

    Client.connect(listOf(InetSocketAddress("127.0.0.1", 9000))).use { client ->
        Outbox.open(Path.of("venue.sqlite")).use { log ->
            log.recover(client, venueId, timeout)?.let { recovered ->
                // Reconcile recovered.operationKey and recovered.replies with venue records.
                println("Recovered ${recovered.operationKey}")
            }
            for (reply in log.submit(client, venueId, operationKey, listOf(order), timeout)) {
                println(reply.decoder())
            }
        }
    }
}
```

Java, using the same API:

```java
import io.lightfin.venue.Client;
import io.lightfin.venue.Frame;
import io.lightfin.venue.Outbox;
import io.lightfin.venue.Place;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import lightfin_sbe.CommittedPlacedDecoder;

// `order` is a Place constructed with the same fields as above.
try (var client = Client.connect(List.of(new InetSocketAddress("127.0.0.1", 9000)));
     var log = Outbox.open(Path.of("venue.sqlite"))) {
    var timeout = Duration.ofSeconds(3);
    var recovered = log.recover(client, venueId, timeout);
    if (recovered != null) {
        // Reconcile recovered.getOperationKey() and recovered.getReplies().
        System.out.println("Recovered " + recovered.getOperationKey());
    }
    for (Frame reply : log.submit(client, venueId, operationKey, List.of(order), timeout)) {
        if (reply.decoder() instanceof CommittedPlacedDecoder placed) {
            System.out.println(Long.toUnsignedString(placed.walSequence()));
        } else {
            System.out.println(reply.getTemplate());
        }
    }
}
```

Reuse the client and log in a long-lived gateway. Use one command log per engine deployment and one durable sequencer per venue ID. The outbox starts a new venue at sequence one, saves the **exact bytes before sending**, and saves receipts and the next sequence in a single SQLite transaction. Only one operation per venue can be pending. Retry the same stable key with identical commands to recover its receipts, or use `recover` after a restart. Completed receipts are retained indefinitely. The database is local, uses SQLite JDBC, and is not interchangeable with the Rust or Go outbox files.

Commands include `Place`, `Cancel`, `Amend`, `ListMarket`, and `SetMarketStatus`. Listing and status changes require `market_administration` permission. Wire `uint64` fields are represented as raw `Long`/`long` bits (use unsigned comparison and formatting as needed). `uint32` and `uint16` fields are widened to `Long` and `Int`, respectively. Prices and quantities are scaled by 10⁸.

A venue with its own transactional command log can skip `Outbox`: build `Batch(venueId, firstSequence).add(order).bytes()`, persist the resulting bytes, then call `Client.exchange(bytes, timeout)`. Each batch can contain up to 1,024 contiguous commands for one venue. The client packs datagrams, follows leader hints from connected endpoints, falls back to configured peers, and retries unanswered commands verbatim. `Client.health(timeout)` sends an unsequenced probe. Use all of these only on the trusted venue network.

Replies are in request order. `Frame.template` identifies the type, `Frame.decoder()` provides a detached generated SBE decoder (e.g. `CommittedPlacedDecoder`), and `Frame.bytes()` returns the original wire frame as a copy. `COMMITTED_REJECTED` is a durable result, not a `Client.RefusedException`. An exchange error does **not** imply that the engine applied nothing; replay the same bytes. For `OutcomeExpired`, reconcile using the venue records and committed engine history. [Command durability](../../lightfin_engine/docs/protocol.md#durability) · [Gateway permissions](../../lightfin_engine/docs/protocol.md#gateway-permissions)

## Read live feeds

Use `Feed.bindMarket(address)` or `Feed.bindPrivate(address)` for unicast. For multicast, use `Feed.subscribeMarket(group, networkInterface)` or `Feed.subscribePrivate(group, networkInterface)`. `Feed.fromSocket(socket, type)` takes ownership of a configured socket. Use one reader per feed; `close()` unblocks a waiting reader.

`Feed.read()` returns an owned `FeedEvent` with a `Frame`, WAL and packet coordinates, and an optional `Discontinuity`. For example:

```kotlin
import io.lightfin.venue.Feed
import java.net.InetSocketAddress

Feed.bindMarket(InetSocketAddress("127.0.0.1", 9101)).use { feed ->
    val event = feed.read(3_000)
    if (event.discontinuity == null) {
        println(event.frame.decoder())
    } else {
        // Recover from the last applied WAL coordinate before applying more live data.
        println(event.discontinuity)
    }
}
```

The reader drains packed frames and skips duplicates and late packets within an epoch. The first received event establishes live continuity, not a durable baseline. On a gap or epoch change, recover the projection before applying more live events. Apply a private WAL record only after receiving all `eventCount` events. [Public feed handoff](../../lightfin_engine/docs/protocol.md#public-market-data-exhaust) · [Private account feed](../../lightfin_engine/docs/protocol.md#private-account-state-plane)
