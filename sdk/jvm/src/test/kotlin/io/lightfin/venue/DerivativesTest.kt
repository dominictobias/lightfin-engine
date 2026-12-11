package io.lightfin.venue

import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.TimeUnit
import lightfin_sbe.CommandRejectedDecoder
import lightfin_sbe.CommittedMarketChangedDecoder
import lightfin_sbe.CommittedPlacedDecoder
import lightfin_sbe.CommittedRejectedDecoder
import lightfin_sbe.CommittedVenueCancelledDecoder
import lightfin_sbe.Disposition
import lightfin_sbe.MarketStatus
import lightfin_sbe.OrderType
import lightfin_sbe.RejectionCode
import lightfin_sbe.Side
import lightfin_sbe.TimeInForce
import lightfin_sbe.VenueExecutionDecoder
import lightfin_sbe.VenueOrderCancelledDecoder
import lightfin_sbe.VenueOrderPlacedDecoder
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import org.junit.jupiter.api.io.TempDir

class DerivativesTest {
    @TempDir
    lateinit var dir: Path

    @Test
    @EnabledIfEnvironmentVariable(named = "LIGHTFIN_TEST_SERVER", matches = ".+")
    fun `dated future and option preserve the fill before the committed cutoff`() {
        Feed.bindPrivate(InetSocketAddress("127.0.0.1", 0)).use { feed ->
            val log = dir.resolve("server.log").toFile()
            val engine = ProcessBuilder(
                System.getenv("LIGHTFIN_TEST_SERVER"),
                "--config", "../../lightfin_engine/crates/transport/tests/derivatives.toml",
                "--data-dir", dir.resolve("wal").toString(),
                "--bind", "127.0.0.1:0",
                "--private-data", "127.0.0.1:${feed.localAddress.port}",
                "--checkpoint-secs", "0",
            ).redirectErrorStream(true).redirectOutput(log).apply {
                environment()["RUST_LOG"] = "info"
                environment()["NO_COLOR"] = "1"
            }.start()
            try {
                Client.connect(listOf(awaitAddress(engine, log.toPath()))).use { client ->
                    val next = mutableMapOf(7L to 1L, 8L to 1L, 9L to 1L)
                    fun encode(venue: Long, command: Command): ByteArray {
                        val sequence = next.getValue(venue)
                        next[venue] = sequence + 1
                        return Batch(venue, sequence).add(command).bytes()
                    }
                    fun send(venue: Long, command: Command): Frame =
                        client.exchange(encode(venue, command), timeout).single()
                    fun read(): FeedEvent = feed.read(2000).also { assertNull(it.discontinuity) }

                    for (market in listOf(
                        Series(70, "COM-2027-03", 5_000_000, 8_500_000_000),
                        Series(71, "IDX-2027-03-C4000", 25_000_000, 1_500_000_000),
                    )) {
                        val listed = send(9, ListMarket(market.id, market.symbol, market.tick, lot, lot, 10 * lot,
                            market.price - market.tick, market.price + market.tick, 64, 16))
                            .decoder() as CommittedMarketChangedDecoder
                        assertEquals(MarketStatus.Active, listed.status(), market.symbol)
                        assertEquals(market.id, listed.marketId())

                        val order = 10L * market.id
                        val maker = Place(order, 44, market.id, Side.Sell, OrderType.Limit, TimeInForce.GoodTilCancelled,
                            false, true, market.price, 3 * lot)
                        for ((invalid, reason) in listOf(
                            maker.copy(price = maker.price + 1) to RejectionCode.InvalidPrice,
                            maker.copy(quantity = maker.quantity + 1) to RejectionCode.InvalidQuantity,
                        )) {
                            val rejected = send(7, invalid).decoder() as CommittedRejectedDecoder
                            assertEquals(reason, rejected.reason())
                            val event = read()
                            assertEquals(rejected.walSequence(), event.walSequence)
                            assertEquals(reason, (event.frame.decoder() as CommandRejectedDecoder).reason())
                        }
                        val resting = send(7, maker).decoder() as CommittedPlacedDecoder
                        assertEquals(Disposition.Resting, resting.disposition())
                        assertEquals(3 * lot, resting.restingQuantity())
                        assertEquals(resting.walSequence(), read().walSequence)

                        val take = maker.copy(orderSequence = order + 1, accountId = 55, side = Side.Buy, quantity = 2 * lot)
                        val saved = encode(8, take)
                        val receipt = client.exchange(saved, timeout).single()
                        val fill = receipt.decoder() as CommittedPlacedDecoder
                        assertEquals(Disposition.Filled, fill.disposition())
                        assertEquals(2 * lot, fill.filledQuantity())
                        assertEquals(0L, fill.restingQuantity())
                        val paused = send(9, SetMarketStatus(market.id, MarketStatus.Paused))
                            .decoder() as CommittedMarketChangedDecoder
                        assertEquals(fill.walSequence() + 1, paused.walSequence())
                        assertEquals(MarketStatus.Paused, paused.status())
                        assertArrayEquals(receipt.bytes(), client.exchange(saved, timeout).single().bytes())

                        val event = read()
                        val execution = event.frame.decoder() as VenueExecutionDecoder
                        assertEquals(fill.walSequence(), event.walSequence)
                        assertEquals(0L, event.eventIndex)
                        assertEquals(2L, event.eventCount)
                        assertEquals(0L, execution.fillIndex())
                        assertEquals(market.id, execution.marketId())
                        assertEquals(7L, execution.makerVenueId())
                        assertEquals(8L, execution.takerVenueId())
                        assertEquals(order, execution.makerOrderSequence())
                        assertEquals(take.orderSequence, execution.takerOrderSequence())
                        assertEquals(market.price, execution.price())
                        assertEquals(2 * lot, execution.quantity())
                        assertEquals(lot, execution.makerRemainingQuantity())
                        val placed = read()
                        assertEquals(event.walSequence, placed.walSequence)
                        assertEquals(1L, placed.eventIndex)
                        assertEquals(2L, placed.eventCount)
                        assertEquals(fill.filledQuantity(), (placed.frame.decoder() as VenueOrderPlacedDecoder).filledQuantity())

                        val refused = send(8, take.copy(orderSequence = order + 2))
                            .decoder() as CommittedRejectedDecoder
                        assertEquals(paused.walSequence() + 1, refused.walSequence())
                        assertEquals(RejectionCode.MarketUnavailable, refused.reason())
                        assertEquals(market.id, refused.detail())
                        val refusedEvent = read()
                        assertEquals(refused.walSequence(), refusedEvent.walSequence)
                        assertEquals(RejectionCode.MarketUnavailable,
                            (refusedEvent.frame.decoder() as CommandRejectedDecoder).reason())
                        val blocked = send(9, SetMarketStatus(market.id, MarketStatus.Retired))
                            .decoder() as CommittedRejectedDecoder
                        assertEquals(RejectionCode.MarketHasOpenOrders, blocked.reason())
                        assertEquals(blocked.walSequence(), read().walSequence)
                        val cancelled = send(7, Cancel(order, 44)).decoder() as CommittedVenueCancelledDecoder
                        assertEquals(lot, cancelled.cancelledQuantity())
                        val drain = read()
                        assertEquals(cancelled.walSequence(), drain.walSequence)
                        assertEquals(order, (drain.frame.decoder() as VenueOrderCancelledDecoder).orderSequence())
                        val retired = send(9, SetMarketStatus(market.id, MarketStatus.Retired))
                            .decoder() as CommittedMarketChangedDecoder
                        assertEquals(cancelled.walSequence() + 1, retired.walSequence())
                        assertEquals(MarketStatus.Retired, retired.status())
                        assertEquals(market.id, retired.marketId())
                    }
                }
            } finally {
                engine.destroyForcibly()
                check(engine.waitFor(5, TimeUnit.SECONDS)) { "server did not stop" }
            }
        }
    }

    private fun awaitAddress(engine: Process, log: Path): InetSocketAddress {
        val deadline = System.nanoTime() + timeout.toNanos()
        val address = Regex("command plane ready.*bound=127[.]0[.]0[.]1:([0-9]+)\\s")
        while (true) {
            val output = Files.readString(log)
            val port = address.find(output)?.groupValues?.get(1)?.toInt()
            if (port != null) return InetSocketAddress("127.0.0.1", port)
            check(engine.isAlive && System.nanoTime() < deadline) { "engine failed to start:\n$output" }
            Thread.sleep(10)
        }
    }

    private data class Series(val id: Int, val symbol: String, val tick: Long, val price: Long)

    private companion object {
        const val lot = 100_000_000L
        val timeout: Duration = Duration.ofSeconds(5)
    }
}
