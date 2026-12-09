package io.lightfin.venue

import java.io.Closeable
import java.io.IOException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.MulticastSocket
import java.net.NetworkInterface
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.ByteOrder.LITTLE_ENDIAN
import lightfin_sbe.TradeDecoder
import lightfin_sbe.VenueExecutionDecoder
import org.agrona.concurrent.UnsafeBuffer

enum class FeedType { MARKET, PRIVATE }

/** A break in observed live packet continuity, not a recovery cursor. */
sealed interface Discontinuity {
    /** Sequence numbers are unsigned 64-bit values represented as Java `long` bit patterns. */
    data class Gap(val expected: Long, val received: Long) : Discontinuity

    /** Epochs are opaque unsigned 64-bit values represented as Java `long` bit patterns. */
    data class EpochChanged(val previous: Long, val current: Long) : Discontinuity
}

/**
 * An independently owned live frame and its coordinates. Epoch, packet and WAL sequence are
 * unsigned 64-bit values represented as Java `long` bit patterns. Index and count are widened
 * unsigned 32-bit values; [eventCount] is null on the market feed.
 */
data class FeedEvent(
    val frame: Frame,
    val streamEpoch: Long,
    val packetSequence: Long,
    val walSequence: Long,
    val eventIndex: Long,
    val eventCount: Long?,
    val discontinuity: Discontinuity?,
)

/**
 * Blocking reader for one UDP feed. The first event establishes a continuity baseline. A gap or
 * epoch change is reported on the received event; callers must recover from their last applied
 * durable WAL cursor before applying more live data. This reader does not perform recovery or
 * assemble private WAL records.
 *
 * Use one reader thread. Another thread can [close] the feed to unblock an idle read.
 */
class Feed private constructor(private val socket: DatagramSocket, val type: FeedType) : Closeable {
    val localAddress: InetSocketAddress = socket.localSocketAddress as InetSocketAddress

    // An extra byte lets receive distinguish a maximum-size datagram from a truncated one.
    private val bytes = ByteArray(Wire.MAX_DATAGRAM + 1)
    private val packet = DatagramPacket(bytes, bytes.size)
    private val buffer = UnsafeBuffer(bytes)
    private var start = 0
    private var end = 0
    private var lastEpoch = 0L
    private var lastSequence = 0L

    /**
     * Reads the next event using the socket's configured timeout (by default, no timeout).
     * Malformed datagrams or frames throw [FrameException].
     */
    @Throws(IOException::class)
    fun read(): FeedEvent {
        val timeoutMillis = socket.soTimeout
        return readEvent(timeoutMillis, timeoutMillis)
    }

    /**
     * Reads the next event with one receive deadline for this call, even when skipping duplicates
     * or late packets. Zero waits indefinitely. Buffered frames do not require a socket receive.
     * This does not change the socket's configured timeout for subsequent reads.
     */
    @Throws(IOException::class)
    fun read(timeoutMillis: Int): FeedEvent {
        require(timeoutMillis >= 0) { "timeoutMillis must be non-negative" }
        return readEvent(timeoutMillis, socket.soTimeout)
    }

    private fun readEvent(timeoutMillis: Int, originalTimeout: Int): FeedEvent {
        if (socket.isClosed) throw SocketException("Feed is closed")
        val deadline = if (timeoutMillis == 0) 0L else System.nanoTime() + timeoutMillis * NANOS_PER_MILLI
        var receiveTimeout = originalTimeout
        try {
            while (true) {
                if (start == end) {
                    val remainingMillis = if (timeoutMillis == 0) {
                        0
                    } else {
                        val remaining = deadline - System.nanoTime()
                        if (remaining <= 0) throw SocketTimeoutException("Feed read timed out")
                        ((remaining + NANOS_PER_MILLI - 1) / NANOS_PER_MILLI).toInt()
                    }
                    if (remainingMillis != receiveTimeout) {
                        socket.soTimeout = remainingMillis
                        receiveTimeout = remainingMillis
                    }
                    packet.length = bytes.size
                    socket.receive(packet)
                    if (packet.length !in 1..Wire.MAX_DATAGRAM) {
                        throw FrameException("Invalid feed datagram length: ${packet.length}")
                    }
                    start = 0
                    end = packet.length
                }

                val offset = start
                val size = try {
                    Wire.frameSize(buffer, offset, end)
                } catch (e: FrameException) {
                    start = end
                    throw e
                }
                start += size
                val template = Wire.validate(buffer, offset, size)
                val privateFeed = type == FeedType.PRIVATE
                if (!(if (privateFeed) template.isPrivateEvent else template.isMarketEvent)) {
                    throw FrameException("Unexpected template $template on $type feed")
                }

                val body = offset + Wire.BODY_OFFSET
                // All event templates share this prefix through eventIndex.
                val epoch = buffer.getLong(body + TradeDecoder.streamEpochEncodingOffset(), LITTLE_ENDIAN)
                val sequence = buffer.getLong(body + TradeDecoder.packetSequenceEncodingOffset(), LITTLE_ENDIAN)

                if (epoch == 0L || sequence == 0L) throw FrameException("Zero feed epoch or packet sequence")

                val discontinuity = when {
                    lastEpoch == 0L -> null
                    epoch != lastEpoch -> Discontinuity.EpochChanged(lastEpoch, epoch)
                    java.lang.Long.compareUnsigned(sequence, lastSequence) <= 0 -> continue
                    sequence != lastSequence + 1 -> Discontinuity.Gap(lastSequence + 1, sequence)
                    else -> null
                }
                val wal = buffer.getLong(body + TradeDecoder.walSequenceEncodingOffset(), LITTLE_ENDIAN)
                val index =
                    Integer.toUnsignedLong(buffer.getInt(body + TradeDecoder.eventIndexEncodingOffset(), LITTLE_ENDIAN))
                val count = if (privateFeed) {
                    Integer.toUnsignedLong(
                        buffer.getInt(
                            body + VenueExecutionDecoder.eventCountEncodingOffset(),
                            LITTLE_ENDIAN
                        )
                    )
                } else null
                val frame = Wire.retain(buffer, offset, template)
                lastEpoch = epoch
                lastSequence = sequence
                return FeedEvent(frame, epoch, sequence, wal, index, count, discontinuity)
            }
        } finally {
            if (receiveTimeout != originalTimeout && !socket.isClosed) {
                try {
                    socket.soTimeout = originalTimeout
                } catch (e: SocketException) {
                    if (!socket.isClosed) throw e
                }
            }
        }
    }

    override fun close() = socket.close()

    companion object {
        private const val NANOS_PER_MILLI = 1_000_000L

        @JvmStatic
        @Throws(SocketException::class)
        fun bindMarket(address: InetSocketAddress): Feed = Feed(DatagramSocket(address), FeedType.MARKET)

        @JvmStatic
        @Throws(SocketException::class)
        fun bindPrivate(address: InetSocketAddress): Feed = Feed(DatagramSocket(address), FeedType.PRIVATE)

        @JvmStatic
        @Throws(IOException::class)
        fun subscribeMarket(group: InetSocketAddress, networkInterface: NetworkInterface): Feed =
            subscribe(group, networkInterface, FeedType.MARKET)

        @JvmStatic
        @Throws(IOException::class)
        fun subscribePrivate(group: InetSocketAddress, networkInterface: NetworkInterface): Feed =
            subscribe(group, networkInterface, FeedType.PRIVATE)

        /** Takes ownership of an open, bound socket, including its configured receive timeout. */
        @JvmStatic
        fun fromSocket(socket: DatagramSocket, type: FeedType): Feed {
            require(socket.isBound && !socket.isClosed) { "Expected an open, bound datagram socket" }
            return Feed(socket, type)
        }

        private fun subscribe(group: InetSocketAddress, networkInterface: NetworkInterface, type: FeedType): Feed {
            require(group.address?.isMulticastAddress == true && group.port != 0) {
                "Expected a resolved multicast group and non-zero port"
            }
            val socket = MulticastSocket(null)
            try {
                socket.reuseAddress = true
                socket.bind(InetSocketAddress(group.port))
                socket.joinGroup(group, networkInterface)
                return Feed(socket, type)
            } catch (e: Throwable) {
                socket.close()
                throw e
            }
        }
    }
}
