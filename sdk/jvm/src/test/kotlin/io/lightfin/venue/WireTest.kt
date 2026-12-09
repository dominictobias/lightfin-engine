package io.lightfin.venue

import java.nio.ByteOrder.LITTLE_ENDIAN
import lightfin_sbe.CancelDecoder
import lightfin_sbe.CommittedRejectedDecoder
import lightfin_sbe.HealthRequestDecoder
import lightfin_sbe.ListMarketDecoder
import lightfin_sbe.MarketDefinitionDecoder
import lightfin_sbe.MarketStatus
import lightfin_sbe.MessageHeaderDecoder
import lightfin_sbe.NotLeaderDecoder
import lightfin_sbe.OrderType
import lightfin_sbe.PlaceDecoder
import lightfin_sbe.Side
import lightfin_sbe.TimeInForce
import lightfin_sbe.VenueExecutionDecoder
import org.agrona.concurrent.UnsafeBuffer
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class WireTest {
    @Test
    fun `all shared vectors decode on their own and in a packed batch`() {
        val expectedTemplates = vectors.map { (name, bytes) ->
            val frame = Wire.decode(bytes)
            val decoder = frame.decoder()
            assertEquals(name + "Decoder", decoder.javaClass.simpleName)
            assertEquals(frame.template.id, decoder.sbeTemplateId())
            assertEquals(frame.template.blockLength, decoder.sbeBlockLength())
            assertArrayEquals(bytes, frame.bytes())
            frame.template
        }
        assertEquals(Template.entries.toSet(), expectedTemplates.toSet())
        val packed = vectors.flatMap { (_, bytes) -> bytes.asList() }.toByteArray()
        assertTrue(packed.size > Wire.MAX_DATAGRAM)
        assertEquals(expectedTemplates, Wire.decodeBatch(packed).map { it.template })
        assertTrue(Wire.decodeBatch(byteArrayOf()).isEmpty())
        assertThrows(FrameException::class.java) { Wire.decode(packed) }
        assertThrows(FrameException::class.java) { Wire.decodeBatch(packed + byteArrayOf(0)) }
    }

    @Test
    fun `builder matches all shared command vectors`() {
        val commands = listOf(
            "Place" to place,
            "Cancel" to Cancel(99, 123),
            "Amend" to Amend(99, 123, 10_000_000_000, 100_000_000, false, true),
            "ListMarket" to listing,
            "SetMarketStatus" to SetMarketStatus(2, MarketStatus.Paused),
        )
        for ((name, command) in commands) {
            val batch = Batch(7, 42)
            assertSame(batch, batch.add(command))
            assertArrayEquals(vector(name), batch.bytes(), name)
            assertTrue(Wire.decode(batch.bytes()).template.isCommand)
        }
        val health = Wire.healthRequest(42)
        assertArrayEquals(changed("HealthRequest") { putInt(Wire.BODY_OFFSET, 0, LITTLE_ENDIAN) }, health)
        val frame = Wire.decode(health)
        assertFalse(frame.template.isCommand)
        assertEquals(0L, (frame.decoder() as HealthRequestDecoder).venueId())
        assertEquals(42L, (frame.decoder() as HealthRequestDecoder).sequence())
    }

    @Test
    fun `validation is offset based and retained frames are independent`() {
        val original = vector("Place")
        val offset = 7
        val data = ByteArray(offset + original.size + 12) { 0x7f }
        original.copyInto(data, offset)
        val buffer = UnsafeBuffer(data)
        assertThrows(FrameException::class.java) { Wire.frameSize(buffer, offset, offset + original.size - 1) }
        assertThrows(FrameException::class.java) { Wire.frameSize(buffer, offset, buffer.capacity() + 1) }
        assertThrows(FrameException::class.java) { Wire.frameSize(buffer, -1, buffer.capacity()) }
        val size = Wire.frameSize(buffer, offset, offset + original.size)
        assertEquals(original.size, size)
        val template = Wire.validate(buffer, offset, size)
        assertEquals(Template.PLACE, template)
        val frame = Wire.retain(buffer, offset, template)
        data.fill(0)
        frame.bytes().fill(0)
        (frame.decoder() as PlaceDecoder).buffer().byteArray().fill(0)
        assertEquals(42L, (frame.decoder() as PlaceDecoder).sequence())
        assertEquals(original.size, frame.encodedSize)
        val result = ByteArray(offset + size)
        frame.copyTo(result, offset)
        assertArrayEquals(ByteArray(offset) + original, result)
    }

    @Test
    fun `prefix scanning leaves exact schema and field validation to validate`() {
        val header = Int.SIZE_BYTES
        val body = Wire.BODY_OFFSET
        val mutations: List<UnsafeBuffer.() -> Unit> = listOf(
            { putShort(header + MessageHeaderDecoder.blockLengthEncodingOffset(), 51, LITTLE_ENDIAN) },
            { putShort(header + MessageHeaderDecoder.templateIdEncodingOffset(), 3, LITTLE_ENDIAN) },
            { putShort(header + MessageHeaderDecoder.schemaIdEncodingOffset(), 1, LITTLE_ENDIAN) },
            { putShort(header + MessageHeaderDecoder.versionEncodingOffset(), 2, LITTLE_ENDIAN) },
            { putByte(body + PlaceDecoder.sideEncodingOffset(), 0xff.toByte()) },
            { putByte(body + PlaceDecoder.orderTypeEncodingOffset(), 0) },
            { putByte(body + PlaceDecoder.timeInForceEncodingOffset(), 4) },
            { putByte(body + PlaceDecoder.postOnlyEncodingOffset(), 2) },
            { putByte(body + PlaceDecoder.selfTradePreventionEncodingOffset(), 2) },
            { putByte(body + PlaceDecoder.paddingEncodingOffset(), 1) },
        )
        for (mutate in mutations) {
            val bytes = changed("Place", mutate)
            val buffer = UnsafeBuffer(bytes)
            assertEquals(bytes.size, Wire.frameSize(buffer, 0, bytes.size))
            assertThrows(FrameException::class.java) { Wire.validate(buffer, 0, bytes.size) }
        }
        for (length in listOf(0, 11, 65, -1)) {
            val malformed = changed("Place") { putInt(0, length, LITTLE_ENDIAN) }
            assertThrows(FrameException::class.java) { Wire.decodeBatch(malformed) }
        }
        val invalidReason = changed("CommittedRejected") {
            putByte(body + CommittedRejectedDecoder.reasonEncodingOffset(), 7)
        }
        assertThrows(FrameException::class.java) { Wire.decode(invalidReason) }
    }

    @Test
    fun `leader address and unsigned private event bounds are checked`() {
        val body = Wire.BODY_OFFSET
        val family = body + NotLeaderDecoder.addressFamilyEncodingOffset()
        val address = body + NotLeaderDecoder.addressEncodingOffset()
        val port = body + NotLeaderDecoder.portEncodingOffset()
        assertThrows(FrameException::class.java) { Wire.decode(changed("NotLeader") { putByte(address + 4, 1) }) }
        assertThrows(FrameException::class.java) { Wire.decode(changed("NotLeader") { putByte(family, 5) }) }
        assertThrows(FrameException::class.java) { Wire.decode(changed("NotLeader") { putByte(family, 0) }) }
        assertEquals(Template.NOT_LEADER, Wire.decode(changed("NotLeader") {
            putByte(family, 0)
            putShort(port, 0, LITTLE_ENDIAN)
            setMemory(address, NotLeaderDecoder.addressLength(), 0)
        }).template)
        assertEquals(Template.NOT_LEADER, Wire.decode(changed("NotLeader") {
            putByte(family, 6)
            putByte(address + 15, 1)
        }).template)

        for ((name, bytes) in vectors) {
            val template = Wire.decode(bytes).template
            if (!template.isPrivateEvent) continue
            val index = body + VenueExecutionDecoder.eventIndexEncodingOffset()
            val count = body + VenueExecutionDecoder.eventCountEncodingOffset()
            assertThrows(FrameException::class.java) { Wire.decode(changed(name) { putInt(count, 0, LITTLE_ENDIAN) }) }
            val upperHalf = changed(name) {
                putInt(index, Int.MIN_VALUE, LITTLE_ENDIAN)
                putInt(count, -1, LITTLE_ENDIAN)
            }
            assertEquals(template, Wire.decode(upperHalf).template)
            assertThrows(FrameException::class.java) {
                Wire.decode(upperHalf.also { UnsafeBuffer(it).putInt(index, -1, LITTLE_ENDIAN) })
            }
        }
    }

    @Test
    fun `symbols are strict UTF-8 and use only trailing zero padding`() {
        val symbol = Wire.BODY_OFFSET + ListMarketDecoder.definitionEncodingOffset() +
            MarketDefinitionDecoder.symbolEncodingOffset()
        val width = MarketDefinitionDecoder.symbolLength()
        val invalid = listOf(
            intArrayOf(0, 'X'.code), // noncanonical padding
            intArrayOf(0xc0, 0xaf), // overlong sequence
            intArrayOf(0xed, 0xa0, 0x80), // a surrogate encoded as UTF-8
            intArrayOf(0xf4, 0x90, 0x80, 0x80), // past U+10FFFF
            intArrayOf(0xe2, 0x82), // truncated sequence
        )
        for (prefix in invalid) {
            val bytes = changed("ListMarket") {
                setMemory(symbol, width, 0)
                prefix.forEachIndexed { index, byte -> putByte(symbol + index, byte.toByte()) }
            }
            assertThrows(FrameException::class.java) { Wire.decode(bytes) }
        }
        for (name in listOf("", "é€🚀", "🚀".repeat(6))) {
            val bytes = Batch(7, 42).add(listing.copy(symbol = name)).bytes()
            val encodedSymbol = name.toByteArray().copyOf(width)
            assertArrayEquals(encodedSymbol, bytes.copyOfRange(symbol, symbol + width))
            assertEquals(Template.LIST_MARKET, Wire.decode(bytes).template)
        }
    }

    @Test
    fun `invalid builder fields do not advance sequence or alter encoded bytes`() {
        val batch = Batch(7, 42).add(Cancel(0, 0))
        val first = batch.bytes()
        val invalid = listOf(
            place.copy(marketId = -1), place.copy(marketId = 65_536), place.copy(side = Side.NULL_VAL),
            listing.copy(maxOrders = -1), listing.copy(maxPriceLevels = 0x1_0000_0000L),
            listing.copy(symbol = "🚀".repeat(7)), listing.copy(symbol = "A\u0000"),
            listing.copy(symbol = "\ud800"), SetMarketStatus(0, MarketStatus.NULL_VAL),
        )
        for (command in invalid) {
            assertThrows(IllegalArgumentException::class.java) { batch.add(command) }
            assertArrayEquals(first, batch.bytes())
        }
        batch.add(Cancel(-1, Long.MIN_VALUE))
        val decoder = Wire.decodeBatch(batch.bytes()).last().decoder() as CancelDecoder
        assertEquals(43L, decoder.sequence())
        assertEquals(-1L, decoder.orderSequence())
        assertEquals(Long.MIN_VALUE, decoder.accountId())
        first.fill(0)
        assertEquals(2, Wire.decodeBatch(batch.bytes()).size)
    }

    @Test
    fun `batch limits respect unsigned boundaries and allow all uint32 venues except zero`() {
        for (venue in listOf(0L, -1L, 0x1_0000_0000L)) {
            assertThrows(IllegalArgumentException::class.java) { Batch(venue, 1) }
        }
        for (sequence in listOf(0L, -1L)) {
            assertThrows(IllegalArgumentException::class.java) { Batch(1, sequence) }
        }
        val cancel = Cancel(0, 0)
        val empty = Batch(1, 1)
        assertArrayEquals(byteArrayOf(), empty.bytes())
        val full = Batch(0xffff_ffffL, Long.MAX_VALUE)
        repeat(Batch.MAX_BATCH) { full.add(cancel) }
        assertThrows(IllegalStateException::class.java) { full.add(cancel) }
        val messages = Wire.decodeBatch(full.bytes())
        assertEquals(Batch.MAX_BATCH, messages.size)
        assertEquals(0xffff_ffffL, (messages[0].decoder() as CancelDecoder).venueId())
        assertEquals(Long.MAX_VALUE, (messages[0].decoder() as CancelDecoder).sequence())
        assertEquals(Long.MIN_VALUE, (messages[1].decoder() as CancelDecoder).sequence())
        val last = Batch(1, -2).add(cancel)
        assertThrows(IllegalStateException::class.java) { last.add(cancel) }
        assertEquals(-2L, (Wire.decode(last.bytes()).decoder() as CancelDecoder).sequence())
    }

    private fun vector(name: String): ByteArray = vectors.first { it.first == name }.second

    private fun changed(name: String, mutate: UnsafeBuffer.() -> Unit): ByteArray =
        vector(name).copyOf().also { UnsafeBuffer(it).mutate() }

    companion object {
        private val vectors = checkNotNull(WireTest::class.java.getResourceAsStream("/vectors.txt"))
            .bufferedReader().useLines { lines ->
                lines.filter { it.isNotBlank() }.map { line ->
                    val (name, hex) = line.split(' ', limit = 2)
                    name to hex.chunked(2).map { it.toInt(16).toByte() }.toByteArray()
                }.toList()
            }
        private val place = Place(
            99, 123, 1, Side.Sell, OrderType.Limit, TimeInForce.ImmediateOrCancel,
            false, true, 10_000_000_000, 100_000_000,
        )
        private val listing = ListMarket(
            2, "BTC-EUR", 1_000_000, 10_000, 10_000, 3_000_000_000, 5_000_000, 60_000_000, 64, 16,
        )
    }
}
