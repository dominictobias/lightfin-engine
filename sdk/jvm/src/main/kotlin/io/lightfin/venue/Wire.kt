package io.lightfin.venue

import java.io.IOException
import java.nio.ByteOrder.LITTLE_ENDIAN
import lightfin_sbe.*
import lightfin_sbe.Boolean as SbeBoolean
import org.agrona.DirectBuffer
import org.agrona.concurrent.UnsafeBuffer
import org.agrona.sbe.MessageDecoderFlyweight

class FrameException(message: String) : IOException(message)

enum class Template(
    val id: Int,
    val blockLength: Int,
    private val decoderFactory: () -> MessageDecoderFlyweight,
    private val kind: Kind = Kind.OTHER,
) {
    PLACE(PlaceDecoder.TEMPLATE_ID, PlaceDecoder.BLOCK_LENGTH, ::PlaceDecoder, Kind.COMMAND),
    CANCEL(CancelDecoder.TEMPLATE_ID, CancelDecoder.BLOCK_LENGTH, ::CancelDecoder, Kind.COMMAND),
    AMEND(AmendDecoder.TEMPLATE_ID, AmendDecoder.BLOCK_LENGTH, ::AmendDecoder, Kind.COMMAND),
    LIST_MARKET(ListMarketDecoder.TEMPLATE_ID, ListMarketDecoder.BLOCK_LENGTH, ::ListMarketDecoder, Kind.COMMAND),
    SET_MARKET_STATUS(SetMarketStatusDecoder.TEMPLATE_ID, SetMarketStatusDecoder.BLOCK_LENGTH, ::SetMarketStatusDecoder, Kind.COMMAND),
    HEALTH_REQUEST(HealthRequestDecoder.TEMPLATE_ID, HealthRequestDecoder.BLOCK_LENGTH, ::HealthRequestDecoder),
    COMMITTED_PLACED(CommittedPlacedDecoder.TEMPLATE_ID, CommittedPlacedDecoder.BLOCK_LENGTH, ::CommittedPlacedDecoder),
    COMMITTED_REJECTED(CommittedRejectedDecoder.TEMPLATE_ID, CommittedRejectedDecoder.BLOCK_LENGTH, ::CommittedRejectedDecoder),
    NOT_APPLIED(NotAppliedDecoder.TEMPLATE_ID, NotAppliedDecoder.BLOCK_LENGTH, ::NotAppliedDecoder),
    NOT_LEADER(NotLeaderDecoder.TEMPLATE_ID, NotLeaderDecoder.BLOCK_LENGTH, ::NotLeaderDecoder),
    HEALTH_RESPONSE(HealthResponseDecoder.TEMPLATE_ID, HealthResponseDecoder.BLOCK_LENGTH, ::HealthResponseDecoder),
    PROTOCOL_ERROR(ProtocolErrorDecoder.TEMPLATE_ID, ProtocolErrorDecoder.BLOCK_LENGTH, ::ProtocolErrorDecoder),
    COMMITTED_MARKET_CHANGED(CommittedMarketChangedDecoder.TEMPLATE_ID, CommittedMarketChangedDecoder.BLOCK_LENGTH, ::CommittedMarketChangedDecoder),
    COMMITTED_VENUE_CANCELLED(CommittedVenueCancelledDecoder.TEMPLATE_ID, CommittedVenueCancelledDecoder.BLOCK_LENGTH, ::CommittedVenueCancelledDecoder),
    COMMITTED_AMENDED(CommittedAmendedDecoder.TEMPLATE_ID, CommittedAmendedDecoder.BLOCK_LENGTH, ::CommittedAmendedDecoder),
    TRADE(TradeDecoder.TEMPLATE_ID, TradeDecoder.BLOCK_LENGTH, ::TradeDecoder, Kind.MARKET_EVENT),
    ORDER_RESTED(OrderRestedDecoder.TEMPLATE_ID, OrderRestedDecoder.BLOCK_LENGTH, ::OrderRestedDecoder, Kind.MARKET_EVENT),
    ORDER_CANCELLED(OrderCancelledDecoder.TEMPLATE_ID, OrderCancelledDecoder.BLOCK_LENGTH, ::OrderCancelledDecoder, Kind.MARKET_EVENT),
    ORDER_AMENDED(OrderAmendedDecoder.TEMPLATE_ID, OrderAmendedDecoder.BLOCK_LENGTH, ::OrderAmendedDecoder, Kind.MARKET_EVENT),
    MARKET_LISTED(MarketListedDecoder.TEMPLATE_ID, MarketListedDecoder.BLOCK_LENGTH, ::MarketListedDecoder, Kind.MARKET_EVENT),
    MARKET_STATUS_CHANGED(MarketStatusChangedDecoder.TEMPLATE_ID, MarketStatusChangedDecoder.BLOCK_LENGTH, ::MarketStatusChangedDecoder, Kind.MARKET_EVENT),
    VENUE_EXECUTION(VenueExecutionDecoder.TEMPLATE_ID, VenueExecutionDecoder.BLOCK_LENGTH, ::VenueExecutionDecoder, Kind.PRIVATE_EVENT),
    VENUE_ORDER_PLACED(VenueOrderPlacedDecoder.TEMPLATE_ID, VenueOrderPlacedDecoder.BLOCK_LENGTH, ::VenueOrderPlacedDecoder, Kind.PRIVATE_EVENT),
    VENUE_ORDER_CANCELLED(VenueOrderCancelledDecoder.TEMPLATE_ID, VenueOrderCancelledDecoder.BLOCK_LENGTH, ::VenueOrderCancelledDecoder, Kind.PRIVATE_EVENT),
    VENUE_ORDER_AMENDED(VenueOrderAmendedDecoder.TEMPLATE_ID, VenueOrderAmendedDecoder.BLOCK_LENGTH, ::VenueOrderAmendedDecoder, Kind.PRIVATE_EVENT),
    COMMAND_REJECTED(CommandRejectedDecoder.TEMPLATE_ID, CommandRejectedDecoder.BLOCK_LENGTH, ::CommandRejectedDecoder, Kind.PRIVATE_EVENT),
    ;

    private enum class Kind { OTHER, COMMAND, MARKET_EVENT, PRIVATE_EVENT }

    /** A sequenced command, not a health probe. */
    val isCommand: Boolean get() = kind == Kind.COMMAND
    val isMarketEvent: Boolean get() = kind == Kind.MARKET_EVENT
    val isPrivateEvent: Boolean get() = kind == Kind.PRIVATE_EVENT

    internal fun decoder(buffer: DirectBuffer): MessageDecoderFlyweight =
        decoderFactory().wrap(buffer, Wire.BODY_OFFSET, blockLength, MessageHeaderDecoder.SCHEMA_VERSION)

    companion object {
        private val byId = arrayOfNulls<Template>(entries.maxOf { it.id } + 1).also { lookup ->
            for (template in entries) lookup[template.id] = template
        }

        internal fun find(id: Int): Template? = byId.getOrNull(id)
    }
}

/** A validated, independently owned frame, including its length prefix. */
class Frame private constructor(val template: Template, private val encoded: ByteArray) {
    internal val encodedSize: Int get() = encoded.size

    internal fun copyTo(target: ByteArray, offset: Int) {
        encoded.copyInto(target, offset)
    }

    fun bytes(): ByteArray = encoded.copyOf()

    /**
     * Returns a fresh SBE flyweight; cast it to the generated class for [template].
     * Its buffer is detached because generated accessors expose the backing buffer.
     */
    fun decoder(): MessageDecoderFlyweight = template.decoder(UnsafeBuffer(bytes()))

    companion object {
        internal fun copyOf(buffer: DirectBuffer, offset: Int, template: Template): Frame {
            val encoded = ByteArray(Wire.BODY_OFFSET + template.blockLength)
            buffer.getBytes(offset, encoded)
            return Frame(template, encoded)
        }
    }
}

object Wire {
    const val MAX_DATAGRAM = 1400
    private const val PREFIX_SIZE = Int.SIZE_BYTES
    const val BODY_OFFSET = PREFIX_SIZE + MessageHeaderDecoder.ENCODED_LENGTH

    private val sides = enumValues(Side.values(), Side::value)
    private val orderTypes = enumValues(OrderType.values(), OrderType::value)
    private val timeInForce = enumValues(TimeInForce.values(), TimeInForce::value)
    private val booleans = enumValues(SbeBoolean.values(), SbeBoolean::value)
    private val dispositions = enumValues(Disposition.values(), Disposition::value)
    private val marketStatuses = enumValues(MarketStatus.values(), MarketStatus::value)
    private val rejectionCodes = enumValues(RejectionCode.values(), RejectionCode::value)
    private val protocolErrorCodes = enumValues(ProtocolErrorCode.values(), ProtocolErrorCode::value)

    @JvmStatic
    @Throws(FrameException::class)
    fun decode(bytes: ByteArray): Frame {
        val buffer = UnsafeBuffer(bytes)
        return retain(buffer, 0, validate(buffer, 0, bytes.size))
    }

    /** Decodes concatenated frames; the batch may span multiple datagrams. */
    @JvmStatic
    @Throws(FrameException::class)
    fun decodeBatch(bytes: ByteArray): List<Frame> {
        if (bytes.isEmpty()) return emptyList()
        val buffer = UnsafeBuffer(bytes)
        val frames = ArrayList<Frame>()
        var offset = 0
        while (offset < bytes.size) {
            val size = frameSize(buffer, offset, bytes.size)
            frames.add(retain(buffer, offset, validate(buffer, offset, size)))
            offset += size
        }
        return frames
    }

    /** Reads only the inclusive length prefix, within the exclusive [limit]. */
    internal fun frameSize(buffer: DirectBuffer, offset: Int, limit: Int): Int {
        if (offset < 0 || limit > buffer.capacity() || limit < offset || limit - offset < PREFIX_SIZE) {
            throw FrameException("Truncated Lightfin frame prefix")
        }
        val size = buffer.getInt(offset, LITTLE_ENDIAN)
        // A uint32 with its top bit set cannot fit in a DirectBuffer.
        if (size < BODY_OFFSET || size > limit - offset) {
            throw FrameException("Invalid Lightfin frame length: ${Integer.toUnsignedString(size)}")
        }
        return size
    }

    internal fun validate(buffer: DirectBuffer, offset: Int, size: Int): Template {
        if (size < BODY_OFFSET || offset < 0 || offset > buffer.capacity() - size ||
            buffer.getInt(offset, LITTLE_ENDIAN) != size
        ) {
            throw FrameException("Invalid Lightfin frame length")
        }
        val header = offset + PREFIX_SIZE
        val blockLength = buffer.u16(header + MessageHeaderDecoder.blockLengthEncodingOffset())
        val schema = buffer.u16(header + MessageHeaderDecoder.schemaIdEncodingOffset())
        val version = buffer.u16(header + MessageHeaderDecoder.versionEncodingOffset())
        if (schema != MessageHeaderDecoder.SCHEMA_ID) throw FrameException("Unknown Lightfin schema: $schema")
        if (version != MessageHeaderDecoder.SCHEMA_VERSION) throw FrameException("Unsupported Lightfin version: $version")
        val id = buffer.u16(header + MessageHeaderDecoder.templateIdEncodingOffset())
        val template = Template.find(id) ?: throw FrameException("Unknown Lightfin template: $id")
        if (blockLength != template.blockLength || size != BODY_OFFSET + blockLength) {
            throw FrameException("Invalid Lightfin block length for $template")
        }
        if (!validFields(buffer, offset + BODY_OFFSET, template)) {
            throw FrameException("Invalid Lightfin fields for $template")
        }
        return template
    }

    /** Copies a frame only after the caller has validated it. */
    internal fun retain(buffer: DirectBuffer, offset: Int, template: Template): Frame =
        Frame.copyOf(buffer, offset, template)

    internal fun healthRequest(sequence: Long): ByteArray {
        val bytes = ByteArray(BODY_OFFSET + HealthRequestEncoder.BLOCK_LENGTH)
        val buffer = UnsafeBuffer(bytes)
        buffer.putInt(0, bytes.size, LITTLE_ENDIAN)
        HealthRequestEncoder().wrapAndApplyHeader(buffer, PREFIX_SIZE, MessageHeaderEncoder())
            .venueId(0L).sequence(sequence)
        return bytes
    }

    private fun validFields(b: DirectBuffer, body: Int, template: Template): Boolean {
        // All private event templates share the stream prefix through eventCount.
        if (template.isPrivateEvent && Integer.compareUnsigned(
                b.getInt(body + VenueExecutionDecoder.eventIndexEncodingOffset(), LITTLE_ENDIAN),
                b.getInt(body + VenueExecutionDecoder.eventCountEncodingOffset(), LITTLE_ENDIAN),
            ) >= 0
        ) return false

        return when (template) {
            Template.PLACE -> sides[b.u8(body + PlaceDecoder.sideEncodingOffset())] &&
                orderTypes[b.u8(body + PlaceDecoder.orderTypeEncodingOffset())] &&
                timeInForce[b.u8(body + PlaceDecoder.timeInForceEncodingOffset())] &&
                booleans[b.u8(body + PlaceDecoder.postOnlyEncodingOffset())] &&
                booleans[b.u8(body + PlaceDecoder.selfTradePreventionEncodingOffset())] &&
                b.u8(body + PlaceDecoder.paddingEncodingOffset()) == 0
            Template.AMEND -> booleans[b.u8(body + AmendDecoder.postOnlyEncodingOffset())] &&
                booleans[b.u8(body + AmendDecoder.selfTradePreventionEncodingOffset())]
            Template.LIST_MARKET -> validSymbol(b, body + ListMarketDecoder.definitionEncodingOffset())
            Template.MARKET_LISTED -> validSymbol(b, body + MarketListedDecoder.definitionEncodingOffset())
            Template.SET_MARKET_STATUS -> marketStatuses[b.u8(body + SetMarketStatusDecoder.statusEncodingOffset())]
            Template.COMMITTED_MARKET_CHANGED -> marketStatuses[b.u8(body + CommittedMarketChangedDecoder.statusEncodingOffset())]
            Template.MARKET_STATUS_CHANGED -> marketStatuses[b.u8(body + MarketStatusChangedDecoder.statusEncodingOffset())]
            Template.COMMITTED_PLACED -> dispositions[b.u8(body + CommittedPlacedDecoder.dispositionEncodingOffset())]
            Template.COMMITTED_AMENDED -> booleans[b.u8(body + CommittedAmendedDecoder.priorityRetainedEncodingOffset())]
            Template.COMMITTED_REJECTED -> rejectionCodes[b.u8(body + CommittedRejectedDecoder.reasonEncodingOffset())]
            Template.NOT_LEADER -> validAddress(b, body)
            Template.HEALTH_RESPONSE -> booleans[b.u8(body + HealthResponseDecoder.readyEncodingOffset())] &&
                booleans[b.u8(body + HealthResponseDecoder.poisonedEncodingOffset())] &&
                booleans[b.u8(body + HealthResponseDecoder.isLeaderEncodingOffset())]
            Template.PROTOCOL_ERROR -> protocolErrorCodes[b.u8(body + ProtocolErrorDecoder.codeEncodingOffset())]
            Template.TRADE -> sides[b.u8(body + TradeDecoder.aggressorSideEncodingOffset())]
            Template.ORDER_RESTED -> sides[b.u8(body + OrderRestedDecoder.sideEncodingOffset())]
            Template.ORDER_AMENDED -> sides[b.u8(body + OrderAmendedDecoder.sideEncodingOffset())] &&
                booleans[b.u8(body + OrderAmendedDecoder.priorityRetainedEncodingOffset())]
            Template.VENUE_EXECUTION -> sides[b.u8(body + VenueExecutionDecoder.aggressorSideEncodingOffset())]
            Template.VENUE_ORDER_PLACED -> sides[b.u8(body + VenueOrderPlacedDecoder.sideEncodingOffset())] &&
                dispositions[b.u8(body + VenueOrderPlacedDecoder.dispositionEncodingOffset())]
            Template.VENUE_ORDER_AMENDED -> sides[b.u8(body + VenueOrderAmendedDecoder.sideEncodingOffset())] &&
                booleans[b.u8(body + VenueOrderAmendedDecoder.priorityRetainedEncodingOffset())]
            Template.COMMAND_REJECTED -> rejectionCodes[b.u8(body + CommandRejectedDecoder.reasonEncodingOffset())]
            Template.CANCEL, Template.HEALTH_REQUEST, Template.NOT_APPLIED, Template.COMMITTED_VENUE_CANCELLED,
            Template.ORDER_CANCELLED, Template.VENUE_ORDER_CANCELLED -> true
        }
    }

    private fun validAddress(buffer: DirectBuffer, body: Int): Boolean {
        val address = body + NotLeaderDecoder.addressEncodingOffset()
        val end = address + NotLeaderDecoder.addressLength()
        return when (buffer.u8(body + NotLeaderDecoder.addressFamilyEncodingOffset())) {
            0 -> buffer.u16(body + NotLeaderDecoder.portEncodingOffset()) == 0 && allZero(buffer, address, end)
            4 -> allZero(buffer, address + 4, end)
            6 -> true
            else -> false
        }
    }

    // Check UTF-8 and canonical zero padding in place, without allocating strings or a charset decoder.
    private fun validSymbol(buffer: DirectBuffer, definition: Int): Boolean {
        var i = definition + MarketDefinitionDecoder.symbolEncodingOffset()
        val end = i + MarketDefinitionDecoder.symbolLength()
        while (i < end) {
            val first = buffer.u8(i++)
            val tails = when (first) {
                0 -> return allZero(buffer, i, end)
                in 1..0x7f -> continue
                in 0xc2..0xdf -> 1
                in 0xe0..0xef -> 2
                in 0xf0..0xf4 -> 3
                else -> return false
            }
            if (end - i < tails) return false
            val second = buffer.u8(i++)
            if (second !in 0x80..0xbf ||
                (first == 0xe0 && second < 0xa0) || (first == 0xed && second >= 0xa0) ||
                (first == 0xf0 && second < 0x90) || (first == 0xf4 && second >= 0x90)
            ) return false
            repeat(tails - 1) {
                if (buffer.u8(i++) !in 0x80..0xbf) return false
            }
        }
        return true
    }

    private fun allZero(buffer: DirectBuffer, start: Int, end: Int): Boolean {
        for (i in start until end) if (buffer.getByte(i) != 0.toByte()) return false
        return true
    }

    private fun DirectBuffer.u8(offset: Int): Int = getByte(offset).toInt() and 0xff
    private fun DirectBuffer.u16(offset: Int): Int = getShort(offset, LITTLE_ENDIAN).toInt() and 0xffff

    private inline fun <E> enumValues(values: Array<E>, code: (E) -> Short): BooleanArray =
        BooleanArray(256).also { valid ->
            for (value in values) {
                val raw = code(value).toInt()
                if (raw != 255) valid[raw] = true // SBE's uint8 null sentinel is not a wire value.
            }
        }
}
