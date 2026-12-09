package io.lightfin.venue

import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.ByteBuffer
import java.nio.ByteOrder.LITTLE_ENDIAN
import java.util.HexFormat
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import lightfin_sbe.OrderRestedDecoder
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout

@Timeout(10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class FeedTest {
    @Test
    fun `drains packed market frames and retains their original bytes`() {
        withFeed(Feed.bindMarket(loopback)) { feed, sender ->
            val first = event("OrderRested", sequence = 21)
            val second = event("Trade", sequence = 22, index = 2)
            val third = event("MarketStatusChanged", sequence = 24, wal = 27, index = 0)
            sender.send(feed, first + second + third)

            val receivedFirst = feed.read(READ_TIMEOUT)
            val receivedSecond = feed.read(READ_TIMEOUT)
            val receivedThird = feed.read(READ_TIMEOUT)
            assertEquals(FeedType.MARKET, feed.type)
            assertEquals(20L, receivedFirst.streamEpoch)
            assertEquals(21L, receivedFirst.packetSequence)
            assertEquals(22L, receivedFirst.walSequence)
            assertEquals(1L, receivedFirst.eventIndex)
            assertNull(receivedFirst.eventCount)
            assertNull(receivedFirst.discontinuity)
            assertEquals(Template.ORDER_RESTED, receivedFirst.frame.template)
            assertEquals(2L, receivedSecond.eventIndex)
            assertNull(receivedSecond.discontinuity)
            assertEquals(27L, receivedThird.walSequence)
            assertEquals(Discontinuity.Gap(23, 24), receivedThird.discontinuity)

            // Overwrite the entire receive buffer with another datagram.
            sender.send(feed, event("Trade", sequence = 25) + event("Trade", sequence = 26) +
                event("Trade", sequence = 27))
            assertNull(feed.read(READ_TIMEOUT).discontinuity)
            assertArrayEquals(first, receivedFirst.frame.bytes())
            assertArrayEquals(second, receivedSecond.frame.bytes())
            assertArrayEquals(third, receivedThird.frame.bytes())
            val decoder = assertInstanceOf(OrderRestedDecoder::class.java, receivedFirst.frame.decoder())
            assertEquals(21L, decoder.packetSequence())
        }
    }

    @Test
    fun `receives a full size datagram after a short one`() {
        withFeed(Feed.bindMarket(loopback)) { feed, sender ->
            sender.send(feed, event("MarketStatusChanged", sequence = 1))
            assertNull(feed.read(READ_TIMEOUT).discontinuity)

            // 21 status changes (43 bytes each) and 7 rests (71 bytes each) fit exactly.
            val full = (2L..29L).fold(ByteArray(0)) { bytes, sequence ->
                val name = if (sequence <= 22) "MarketStatusChanged" else "OrderRested"
                bytes + event(name, sequence)
            }
            assertEquals(Wire.MAX_DATAGRAM, full.size)
            sender.send(feed, full)
            for (sequence in 2L..29L) {
                val received = feed.read(READ_TIMEOUT)
                assertEquals(sequence, received.packetSequence)
                assertNull(received.discontinuity)
            }
        }
    }

    @Test
    fun `compares packet sequences unsigned and drops duplicate and late frames`() {
        withFeed(Feed.bindMarket(loopback)) { feed, sender ->
            fun frame(sequence: Long, epoch: Long = -2) = event("OrderRested", sequence, epoch, wal = -3)
            sender.send(feed, frame(Long.MAX_VALUE) + frame(Long.MIN_VALUE) + frame(Long.MIN_VALUE) +
                frame(Long.MAX_VALUE) + frame(Long.MIN_VALUE + 2) + frame(-1) + frame(1) + frame(1, epoch = 3))

            val baseline = feed.read(READ_TIMEOUT)
            assertEquals(Long.MAX_VALUE, baseline.packetSequence)
            assertEquals(-3L, baseline.walSequence)
            assertNull(baseline.discontinuity)
            val next = feed.read(READ_TIMEOUT)
            assertEquals(Long.MIN_VALUE, next.packetSequence)
            assertNull(next.discontinuity)
            assertEquals(Discontinuity.Gap(Long.MIN_VALUE + 1, Long.MIN_VALUE + 2), feed.read(READ_TIMEOUT).discontinuity)
            assertEquals(Discontinuity.Gap(Long.MIN_VALUE + 3, -1), feed.read(READ_TIMEOUT).discontinuity)
            val restarted = feed.read(READ_TIMEOUT)
            assertEquals(1L, restarted.packetSequence)
            assertEquals(Discontinuity.EpochChanged(-2, 3), restarted.discontinuity)

            sender.send(feed, frame(2, epoch = 3))
            assertNull(feed.read(READ_TIMEOUT).discontinuity)
        }
    }

    @Test
    fun `exposes private record coordinates without assembling or recovering records`() {
        withFeed(Feed.bindPrivate(loopback)) { feed, sender ->
            val first = event("VenueExecution", sequence = 21, index = 0, count = 2)
            val second = event("VenueOrderPlaced", sequence = 22, index = 1, count = 2)
            sender.send(feed, first + second)
            for ((index, bytes) in listOf(first, second).withIndex()) {
                val received = feed.read(READ_TIMEOUT)
                assertEquals(22L, received.walSequence)
                assertEquals(index.toLong(), received.eventIndex)
                assertEquals(2L, received.eventCount)
                assertNull(received.discontinuity)
                assertTrue(received.frame.template.isPrivateEvent)
                assertArrayEquals(bytes, received.frame.bytes())
            }

            // A gap can land in the middle of a private record; the caller gets the raw coordinates.
            sender.send(feed, event("CommandRejected", sequence = 24, wal = 25, index = Int.MIN_VALUE, count = -2))
            val afterGap = feed.read(READ_TIMEOUT)
            assertEquals(25L, afterGap.walSequence)
            assertEquals(0x8000_0000L, afterGap.eventIndex)
            assertEquals(0xffff_fffeL, afterGap.eventCount)
            assertEquals(Discontinuity.Gap(23, 24), afterGap.discontinuity)
        }
    }

    @Test
    fun `rejects empty oversized and broken datagrams without losing continuity`() {
        withFeed(Feed.bindMarket(loopback)) { feed, sender ->
            val first = event("OrderRested", sequence = 1)
            val second = event("OrderRested", sequence = 2)
            sender.send(feed, first)
            assertEquals(1L, feed.read(READ_TIMEOUT).packetSequence)

            for (bad in listOf(ByteArray(0), second.copyOf(Wire.MAX_DATAGRAM + 20), byteArrayOf(1, 2, 3), second.copyOf(20))) {
                sender.send(feed, bad)
                assertThrows(FrameException::class.java) { feed.read(READ_TIMEOUT) }
            }
            sender.send(feed, second + byteArrayOf(1, 2, 3))
            assertNull(feed.read(READ_TIMEOUT).discontinuity)
            assertThrows(FrameException::class.java) { feed.read(READ_TIMEOUT) }

            sender.send(feed, event("Trade", sequence = 3))
            assertNull(feed.read(READ_TIMEOUT).discontinuity)
        }
    }

    @Test
    fun `rejects bad headers wrong feed classes and zero live coordinates`() {
        withFeed(Feed.bindMarket(loopback)) { feed, sender ->
            val first = event("OrderRested", sequence = 1)
            sender.send(feed, first)
            assertNull(feed.read(READ_TIMEOUT).discontinuity)
            val second = event("OrderRested", sequence = 2)
            val badSchema = second.copyOf().also { it[8] = 0 }
            for (bad in listOf(
                badSchema,
                vector("HealthRequest"),
                event("VenueExecution", sequence = 2),
                event("OrderRested", sequence = 2, epoch = 0),
                event("OrderRested", sequence = 0),
            )) {
                sender.send(feed, bad)
                assertThrows(FrameException::class.java) { feed.read(READ_TIMEOUT) }
            }
            // A well-delimited bad frame does not discard the subsequent packed frame.
            sender.send(feed, badSchema + second)
            assertThrows(FrameException::class.java) { feed.read(READ_TIMEOUT) }
            val received = feed.read(READ_TIMEOUT)
            assertEquals(2L, received.packetSequence)
            assertNull(received.discontinuity)
        }
    }

    @Test
    fun `rejects market frames and invalid private indexes and counts`() {
        withFeed(Feed.bindPrivate(loopback)) { feed, sender ->
            for (bad in listOf(
                event("Trade", sequence = 20),
                event("VenueExecution", sequence = 20, index = 0, count = 0),
                event("VenueExecution", sequence = 20, index = 2, count = 2),
                event("VenueExecution", sequence = 20, index = -1, count = 2),
            )) {
                sender.send(feed, bad)
                assertThrows(FrameException::class.java) { feed.read(READ_TIMEOUT) }
            }
            sender.send(feed, event("VenueExecution", sequence = 1))
            val baseline = feed.read(READ_TIMEOUT)
            assertEquals(1L, baseline.packetSequence)
            assertNull(baseline.discontinuity)
        }
    }

    @Test
    fun `read honors adopted socket timeout and close owns the socket`() {
        DatagramSocket(loopback).use { socket ->
            socket.soTimeout = 50
            Feed.fromSocket(socket, FeedType.MARKET).use { feed ->
                assertEquals(socket.localSocketAddress, feed.localAddress)
                assertThrows(SocketTimeoutException::class.java) { feed.read() }
            }
            assertTrue(socket.isClosed)
        }
    }

    @Test
    fun `skipping duplicates does not restart the receive deadline`() {
        val duplicate = event("OrderRested", sequence = 21)
        var receives = 0
        val socket = object : DatagramSocket(loopback) {
            override fun receive(packet: DatagramPacket) {
                check(++receives <= 100) { "duplicate stream never timed out" }
                if (receives > 1) Thread.sleep(10)
                duplicate.copyInto(packet.data, packet.offset)
                packet.length = duplicate.size
            }
        }
        socket.soTimeout = READ_TIMEOUT
        Feed.fromSocket(socket, FeedType.MARKET).use { feed ->
            assertEquals(21L, feed.read().packetSequence)
            assertThrows(SocketTimeoutException::class.java) { feed.read(250) }
            assertTrue(receives > 1)
            assertEquals(READ_TIMEOUT, socket.soTimeout)
        }
    }

    @Test
    fun `closing unblocks an idle read`() {
        val receiving = CountDownLatch(1)
        val socket = object : DatagramSocket(loopback) {
            override fun receive(packet: DatagramPacket) {
                receiving.countDown()
                super.receive(packet)
            }
        }
        Feed.fromSocket(socket, FeedType.PRIVATE).use { feed ->
            val reader = Executors.newSingleThreadExecutor()
            try {
                val pending = reader.submit<FeedEvent> { feed.read() }
                assertTrue(receiving.await(2, SECONDS))
                feed.close()
                val error = assertThrows(ExecutionException::class.java) { pending.get(2, SECONDS) }
                assertInstanceOf(SocketException::class.java, error.cause)
                assertThrows(SocketException::class.java) { feed.read() }
            } finally {
                feed.close()
                reader.shutdownNow()
            }
        }
    }

    private fun withFeed(feed: Feed, block: (Feed, DatagramSocket) -> Unit) {
        feed.use { DatagramSocket(loopback).use { sender -> block(feed, sender) } }
    }

    private fun DatagramSocket.send(feed: Feed, bytes: ByteArray) {
        send(DatagramPacket(bytes, bytes.size, feed.localAddress))
    }

    private fun event(
        name: String,
        sequence: Long,
        epoch: Long = 20,
        wal: Long = 22,
        index: Int? = null,
        count: Int? = null,
    ): ByteArray = vector(name).also { bytes ->
        val body = Wire.BODY_OFFSET
        val buffer = ByteBuffer.wrap(bytes).order(LITTLE_ENDIAN)
        buffer.putLong(body, epoch).putLong(body + 8, sequence).putLong(body + 16, wal)
        if (index != null) buffer.putInt(body + 24, index)
        if (count != null) buffer.putInt(body + 28, count)
    }

    private fun vector(name: String): ByteArray = HexFormat.of().parseHex(vectors.getValue(name))

    companion object {
        private const val READ_TIMEOUT = 2_000
        private val loopback = InetSocketAddress("127.0.0.1", 0)
        private val vectors by lazy {
            checkNotNull(FeedTest::class.java.getResourceAsStream("/vectors.txt")).bufferedReader().useLines { lines ->
                lines.filter { it.isNotBlank() }.associate { line ->
                    val (name, hex) = line.split(' ', limit = 2)
                    name to hex
                }
            }
        }
    }
}
