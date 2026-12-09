package io.lightfin.venue

import java.nio.ByteOrder.LITTLE_ENDIAN
import lightfin_sbe.AmendEncoder
import lightfin_sbe.Boolean as SbeBoolean
import lightfin_sbe.CancelEncoder
import lightfin_sbe.ListMarketEncoder
import lightfin_sbe.MarketDefinitionEncoder
import lightfin_sbe.MarketStatus
import lightfin_sbe.MessageHeaderEncoder
import lightfin_sbe.OrderType
import lightfin_sbe.PlaceEncoder
import lightfin_sbe.SetMarketStatusEncoder
import lightfin_sbe.Side
import lightfin_sbe.TimeInForce
import org.agrona.concurrent.UnsafeBuffer

/** A sequenced venue command. Unsigned 64-bit fields use the raw bits of a [Long]. */
sealed interface Command

data class Place(
    val orderSequence: Long,
    val accountId: Long,
    val marketId: Int,
    val side: Side,
    val orderType: OrderType,
    val timeInForce: TimeInForce,
    val postOnly: Boolean,
    val selfTradePrevention: Boolean,
    val price: Long,
    val quantity: Long,
) : Command

data class Cancel(val orderSequence: Long, val accountId: Long) : Command

/** Replaces a resting order's price and quantity without changing its order ID. */
data class Amend(
    val orderSequence: Long,
    val accountId: Long,
    val price: Long,
    val quantity: Long,
    val postOnly: Boolean,
    val selfTradePrevention: Boolean,
) : Command

data class ListMarket(
    val marketId: Int,
    val symbol: String,
    val tickSize: Long,
    val lotSize: Long,
    val minOrderSize: Long,
    val maxOrderQuantity: Long,
    val minPrice: Long,
    val maxPrice: Long,
    val maxOrders: Long,
    val maxPriceLevels: Long,
) : Command

data class SetMarketStatus(val marketId: Int, val status: MarketStatus) : Command

/**
 * Builds a contiguous batch for a venue-owned durable sequence cursor. Persist [bytes] before
 * sending and replay those exact bytes after an uncertain outcome. This builder is not thread-safe.
 */
class Batch(private val venueId: Long, firstSequence: Long) {
    init {
        require(venueId in 1L..UINT32_MAX) { "venueId must be a nonzero uint32" }
        require(firstSequence != 0L && firstSequence != -1L) { "firstSequence must be neither zero nor uint64 MAX" }
    }

    private var next = firstSequence
    private var count = 0
    private var length = 0
    private var encoded = ByteArray(128)
    private val buffer = UnsafeBuffer(encoded)
    private val header = MessageHeaderEncoder()
    private val place = PlaceEncoder()
    private val cancel = CancelEncoder()
    private val amend = AmendEncoder()
    private val listMarket = ListMarketEncoder()
    private val setMarketStatus = SetMarketStatusEncoder()

    /** Appends one command. Invalid wire fields do not consume a sequence. */
    fun add(command: Command): Batch {
        check(count < MAX_BATCH) { "Batch is limited to $MAX_BATCH commands" }
        check(next != -1L) { "Command sequence exhausted" }
        when (command) {
            is Place -> {
                requireMarketId(command.marketId)
                require(command.side != Side.NULL_VAL) { "Invalid side" }
                require(command.orderType != OrderType.NULL_VAL) { "Invalid order type" }
                require(command.timeInForce != TimeInForce.NULL_VAL) { "Invalid time in force" }
                append(Template.PLACE) { offset ->
                    place.wrapAndApplyHeader(buffer, offset, header).venueId(venueId).sequence(next)
                        .orderSequence(command.orderSequence).accountId(command.accountId).marketId(command.marketId)
                        .side(command.side).orderType(command.orderType).timeInForce(command.timeInForce)
                        .postOnly(command.postOnly.toSbe()).selfTradePrevention(command.selfTradePrevention.toSbe())
                        .padding(0).price(command.price).quantity(command.quantity)
                }
            }
            is Cancel -> append(Template.CANCEL) { offset ->
                cancel.wrapAndApplyHeader(buffer, offset, header).venueId(venueId).sequence(next)
                    .orderSequence(command.orderSequence).accountId(command.accountId)
            }
            is Amend -> append(Template.AMEND) { offset ->
                amend.wrapAndApplyHeader(buffer, offset, header).venueId(venueId).sequence(next)
                    .orderSequence(command.orderSequence).accountId(command.accountId)
                    .price(command.price).quantity(command.quantity)
                    .postOnly(command.postOnly.toSbe()).selfTradePrevention(command.selfTradePrevention.toSbe())
            }
            is ListMarket -> {
                requireMarketId(command.marketId)
                require(command.maxOrders in 0L..UINT32_MAX) { "maxOrders must be a uint32" }
                require(command.maxPriceLevels in 0L..UINT32_MAX) { "maxPriceLevels must be a uint32" }
                val symbol = encodeSymbol(command.symbol)
                append(Template.LIST_MARKET) { offset ->
                    listMarket.wrapAndApplyHeader(buffer, offset, header).venueId(venueId).sequence(next).definition()
                        .marketId(command.marketId).putSymbol(symbol, 0, symbol.size)
                        .tickSize(command.tickSize).lotSize(command.lotSize).minOrderSize(command.minOrderSize)
                        .maxOrderQuantity(command.maxOrderQuantity).minPrice(command.minPrice).maxPrice(command.maxPrice)
                        .maxOrders(command.maxOrders).maxPriceLevels(command.maxPriceLevels)
                }
            }
            is SetMarketStatus -> {
                requireMarketId(command.marketId)
                require(command.status != MarketStatus.NULL_VAL) { "Invalid market status" }
                append(Template.SET_MARKET_STATUS) { offset ->
                    setMarketStatus.wrapAndApplyHeader(buffer, offset, header).venueId(venueId).sequence(next)
                        .marketId(command.marketId).status(command.status)
                }
            }
        }
        return this
    }

    /** A detached snapshot, including a zero-length array if no commands have been added. */
    fun bytes(): ByteArray = encoded.copyOf(length)

    private inline fun append(template: Template, encode: (Int) -> Unit) {
        val size = Wire.BODY_OFFSET + template.blockLength
        val end = length + size
        if (end > encoded.size) {
            encoded = encoded.copyOf(maxOf(encoded.size * 2, end))
            buffer.wrap(encoded)
        }
        buffer.putInt(length, size, LITTLE_ENDIAN)
        encode(length + Int.SIZE_BYTES)
        length = end
        // Crossing Long.MAX_VALUE preserves the unsigned sequence. MAX itself is reserved.
        next++
        count++
    }

    private fun requireMarketId(marketId: Int) {
        require(marketId in 0..0xffff) { "marketId must be a uint16" }
    }

    private fun encodeSymbol(symbol: String): ByteArray {
        val width = MarketDefinitionEncoder.symbolLength()
        require(symbol.length <= width && '\u0000' !in symbol) { "Invalid market symbol" }
        // String.toByteArray would otherwise silently replace an unpaired UTF-16 surrogate.
        var index = 0
        while (index < symbol.length) {
            val char = symbol[index++]
            if (char.isHighSurrogate()) {
                require(index < symbol.length && symbol[index++].isLowSurrogate()) { "Invalid market symbol" }
            } else {
                require(!char.isLowSurrogate()) { "Invalid market symbol" }
            }
        }
        val bytes = symbol.toByteArray(Charsets.UTF_8)
        require(bytes.size <= width) { "Market symbol exceeds $width UTF-8 bytes" }
        return bytes
    }

    private fun Boolean.toSbe(): SbeBoolean = if (this) SbeBoolean.True else SbeBoolean.False

    companion object {
        const val MAX_BATCH = 1024
        private const val UINT32_MAX = 0xffff_ffffL
    }
}
