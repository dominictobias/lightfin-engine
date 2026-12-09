package io.lightfin.venue

import java.io.Closeable
import java.io.IOException
import java.io.InterruptedIOException
import java.lang.Long.compareUnsigned
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.ByteOrder.LITTLE_ENDIAN
import java.time.Duration
import lightfin_sbe.CancelDecoder
import lightfin_sbe.CommittedMarketChangedDecoder
import lightfin_sbe.CommittedPlacedDecoder
import lightfin_sbe.HealthResponseDecoder
import lightfin_sbe.ListMarketDecoder
import lightfin_sbe.MarketDefinitionDecoder
import lightfin_sbe.MarketStatus
import lightfin_sbe.NotAppliedDecoder
import lightfin_sbe.NotLeaderDecoder
import lightfin_sbe.PlaceDecoder
import lightfin_sbe.ProtocolErrorCode
import lightfin_sbe.ProtocolErrorDecoder
import lightfin_sbe.SetMarketStatusDecoder
import org.agrona.DirectBuffer
import org.agrona.concurrent.UnsafeBuffer

/** Blocking UDP command session for one trusted engine deployment, with one exchange at a time. */
class Client private constructor(
    private val nodes: List<InetSocketAddress>,
    private var current: Int,
    private var socket: DatagramSocket,
) : Closeable {
    /** A protocol refusal, not a durable business rejection. */
    class RefusedException(val sequence: Long, val code: ProtocolErrorCode) :
        IOException("Engine refused sequence ${java.lang.Long.toUnsignedString(sequence)}: $code")

    /** An earlier sequence must be resolved before this batch can be applied. */
    class SequenceGapException(val expectedSequence: Long) :
        IOException("Engine expects sequence ${java.lang.Long.toUnsignedString(expectedSequence)}; replay the original outstanding commands")

    class NotLeaderException(val leader: InetSocketAddress?) :
        IOException(if (leader == null) "Engine is not leader" else "Engine redirected to $leader")

    private var peer = nodes[current]
    private val request = UnsafeBuffer(0, 0)
    private val offsets = IntArray(Batch.MAX_BATCH + 1)
    private val kinds = arrayOfNulls<Template>(Batch.MAX_BATCH)
    private val replies = arrayOfNulls<Frame>(Batch.MAX_BATCH)
    private val sendBytes = ByteArray(Wire.MAX_DATAGRAM)
    private val receiveBytes = ByteArray(Wire.MAX_DATAGRAM + 1)
    private val receive = DatagramPacket(receiveBytes, receiveBytes.size)
    private val send = DatagramPacket(sendBytes, 0, peer)
    private val input = UnsafeBuffer(receiveBytes)
    private var healthId = 0L
    private var unanswered = 0

    /**
     * Sends 1–1,024 contiguous presequenced commands and returns committed replies in request order.
     * Persist the input before sending and do not mutate it during the exchange. An error may leave
     * some or all commands committed. Retry with the exact original bytes within engine retention.
     * The timeout covers the network attempts, not time waiting for another call on this session.
     */
    @Synchronized
    @Throws(IOException::class)
    fun exchange(bytes: ByteArray, timeout: Duration): List<Frame> = run(bytes, timeout, false)

    /** Encodes a batch and exchanges it. The venue must already have persisted the exact bytes. */
    @Throws(IOException::class)
    fun execute(batch: Batch, timeout: Duration): List<Frame> = exchange(batch.bytes(), timeout)

    /** Probes the current endpoint; followers also respond to this unsequenced request. */
    @Synchronized
    @Throws(IOException::class)
    fun health(timeout: Duration): HealthResponseDecoder {
        healthId++
        return run(Wire.healthRequest(healthId), timeout, true).single().decoder() as HealthResponseDecoder
    }

    /** Closes the session after any active exchange returns. */
    @Synchronized
    override fun close() = socket.close()

    private fun run(bytes: ByteArray, timeout: Duration, health: Boolean): List<Frame> {
        val budget = timeoutNanos(timeout)
        if (socket.isClosed) throw SocketException("Client is closed")
        val deadline = System.nanoTime() + budget
        request.wrap(bytes)
        try {
            val count = prepare(bytes.size, health)
            val venue = request.venue(Wire.BODY_OFFSET)
            val first = request.sequence(Wire.BODY_OFFSET)
            unanswered = count
            var target = peer
            var redirected = false
            var retriedUnavailable = false
            for (attempt in 1..MAX_ATTEMPTS) {
                val now = System.nanoTime()
                val attemptDeadline = now + minOf(remainingNanos(deadline, now), ATTEMPT_NANOS)
                val failure = try {
                    switchPeer(target)
                    if (unanswered == count) sendContiguous(bytes, count, attemptDeadline)
                    else resendUnanswered(bytes, count, attemptDeadline)
                    receiveReplies(count, venue, first, attemptDeadline) ?: return List(count) { replies[it]!! }
                } catch (failure: IOException) {
                    if (failure is SequenceGapException || failure is RefusedException ||
                        failure is InterruptedIOException && failure !is SocketTimeoutException
                    ) throw failure
                    failure
                }
                if (attempt == MAX_ATTEMPTS) throw failure
                when (failure) {
                    is NotLeaderException -> {
                        val hint = failure.leader
                        if (hint != null && !redirected && hint != target && validEndpoint(hint)) {
                            target = hint
                            redirected = true
                            continue
                        }
                    }

                    is RefusedException -> {
                        // EngineUnavailable can mean a temporarily full queue on an otherwise healthy leader.
                        val pause = minOf(remainingNanos(deadline), UNAVAILABLE_BACKOFF_NANOS)
                        try {
                            Thread.sleep(pause / NANOS_PER_MILLI, (pause % NANOS_PER_MILLI).toInt())
                        } catch (_: InterruptedException) {
                            Thread.currentThread().interrupt()
                            throw InterruptedIOException("Lightfin exchange interrupted")
                        }
                        if (!retriedUnavailable) {
                            retriedUnavailable = true
                            continue
                        }
                    }
                }
                current = (current + 1) % nodes.size
                target = nodes[current]
                redirected = false
                retriedUnavailable = false
            }
            error("Unreachable retry state")
        } finally {
            replies.fill(null)
            request.wrap(0, 0)
            // The reusable DatagramPacket must not retain a caller-owned batch between exchanges.
            send.setData(sendBytes, 0, 0)
        }
    }

    private fun receiveReplies(count: Int, venue: Long, first: Long, deadline: Long): IOException? {
        while (true) {
            socket.soTimeout = ((remainingNanos(deadline) + NANOS_PER_MILLI - 1) / NANOS_PER_MILLI).toInt()
            receive.length = receiveBytes.size
            socket.receive(receive)
            val length = receive.length
            if (length > Wire.MAX_DATAGRAM) continue
            var offset = 0
            var retry: IOException? = null
            while (offset < length) {
                val start = offset
                val size = try {
                    Wire.frameSize(input, start, length)
                } catch (_: FrameException) {
                    break
                }
                offset += size
                val kind = try {
                    Wire.validate(input, start, size)
                } catch (_: FrameException) {
                    continue
                }
                if (kind.isCommand || kind.isMarketEvent || kind.isPrivateEvent || kind == Template.HEALTH_REQUEST) continue
                val body = start + Wire.BODY_OFFSET
                if (input.venue(body) != venue) continue
                val sequence = input.sequence(body)
                if (compareUnsigned(sequence, first) < 0) continue
                val index = sequence - first
                if (index < 0 || index >= count || replies[index.toInt()] != null) continue
                val i = index.toInt()
                when (kind) {
                    Template.NOT_LEADER -> retry = NotLeaderException(leaderHint(body))
                    Template.NOT_APPLIED -> {
                        val expected =
                            input.getLong(body + NotAppliedDecoder.expectedSequenceEncodingOffset(), LITTLE_ENDIAN)
                        if (compareUnsigned(expected, first) < 0) throw SequenceGapException(expected)
                    }

                    Template.PROTOCOL_ERROR -> {
                        val code = ProtocolErrorCode.get(
                            input.getByte(body + ProtocolErrorDecoder.codeEncodingOffset()).toShort()
                        )
                        val refusal = RefusedException(sequence, code)
                        if (code != ProtocolErrorCode.EngineUnavailable) throw refusal
                        if (retry == null) retry = refusal
                    }

                    else -> if (matches(i, kind, body)) {
                        replies[i] = Wire.retain(input, start, kind)
                        if (--unanswered == 0) return null
                    }
                }
            }
            if (retry != null) return retry
        }
    }

    private fun prepare(length: Int, health: Boolean): Int {
        require(length != 0) { "Empty command batch" }
        var count = 0
        var offset = 0
        var venue = 0L
        var previous = 0L
        while (offset < length) {
            require(count < Batch.MAX_BATCH) { "Batch is limited to ${Batch.MAX_BATCH} commands" }
            val size = Wire.frameSize(request, offset, length)
            val kind = Wire.validate(request, offset, size)
            val body = offset + Wire.BODY_OFFSET
            val sequence = request.sequence(body)
            val venueId = request.venue(body)
            if (health) {
                check(kind == Template.HEALTH_REQUEST && size == length)
            } else {
                require(kind.isCommand) { "Expected a sequenced command; use health() for probes" }
                require(venueId != 0L && sequence != 0L && sequence != -1L) { "Invalid command venue or sequence" }
                require(count == 0 || venueId == venue && sequence == previous + 1) {
                    "Commands must have consecutive sequences for one venue"
                }
            }
            venue = venueId
            previous = sequence
            kinds[count] = kind
            offsets[count++] = offset
            offset += size
        }
        offsets[count] = offset
        return count
    }

    private fun matches(index: Int, reply: Template, body: Int): Boolean {
        val command = kinds[index]!!
        if (command == Template.HEALTH_REQUEST) return reply == Template.HEALTH_RESPONSE
        val expected = when (command) {
            Template.PLACE -> Template.COMMITTED_PLACED
            Template.CANCEL -> Template.COMMITTED_VENUE_CANCELLED
            Template.AMEND -> Template.COMMITTED_AMENDED
            Template.LIST_MARKET, Template.SET_MARKET_STATUS -> Template.COMMITTED_MARKET_CHANGED
            else -> return false
        }
        if (reply != expected && reply != Template.COMMITTED_REJECTED) return false
        // All committed replies put the WAL sequence immediately after venue and command sequence.
        if (input.getLong(body + CommittedPlacedDecoder.walSequenceEncodingOffset(), LITTLE_ENDIAN) == 0L) return false
        if (reply == Template.COMMITTED_REJECTED) return true
        val source = offsets[index] + Wire.BODY_OFFSET
        return when (command) {
            Template.PLACE, Template.CANCEL, Template.AMEND ->
                request.getLong(source + PlaceDecoder.orderSequenceEncodingOffset(), LITTLE_ENDIAN) ==
                        input.getLong(body + CommittedPlacedDecoder.orderSequenceEncodingOffset(), LITTLE_ENDIAN)

            Template.LIST_MARKET, Template.SET_MARKET_STATUS -> {
                val marketOffset: Int
                val status: Byte
                if (command == Template.LIST_MARKET) {
                    marketOffset =
                        ListMarketDecoder.definitionEncodingOffset() + MarketDefinitionDecoder.marketIdEncodingOffset()
                    status = MarketStatus.Active.value().toByte()
                } else {
                    marketOffset = SetMarketStatusDecoder.marketIdEncodingOffset()
                    status = request.getByte(source + SetMarketStatusDecoder.statusEncodingOffset())
                }
                request.getShort(source + marketOffset, LITTLE_ENDIAN) ==
                        input.getShort(body + CommittedMarketChangedDecoder.marketIdEncodingOffset(), LITTLE_ENDIAN) &&
                        input.getByte(body + CommittedMarketChangedDecoder.statusEncodingOffset()) == status
            }
        }
    }

    private fun sendContiguous(bytes: ByteArray, count: Int, deadline: Long) {
        var start = 0
        for (i in 0 until count) {
            if (offsets[i + 1] - start > Wire.MAX_DATAGRAM) {
                sendPacket(bytes, start, offsets[i] - start, deadline)
                start = offsets[i]
            }
        }
        sendPacket(bytes, start, offsets[count] - start, deadline)
    }

    private fun resendUnanswered(bytes: ByteArray, count: Int, deadline: Long) {
        var length = 0
        for (i in 0 until count) {
            if (replies[i] != null) continue
            val size = offsets[i + 1] - offsets[i]
            if (length + size > Wire.MAX_DATAGRAM) {
                sendPacket(sendBytes, 0, length, deadline)
                length = 0
            }
            bytes.copyInto(sendBytes, length, offsets[i], offsets[i + 1])
            length += size
        }
        sendPacket(sendBytes, 0, length, deadline)
    }

    private fun sendPacket(bytes: ByteArray, offset: Int, length: Int, deadline: Long) {
        remainingNanos(deadline)
        send.setData(bytes, offset, length)
        socket.send(send)
    }

    private fun switchPeer(target: InetSocketAddress) {
        if (peer == target) return
        val replacement = openSocket(target)
        socket.close()
        socket = replacement
        peer = target
        send.socketAddress = peer
        val index = nodes.indexOf(target)
        if (index >= 0) current = index
    }

    private fun leaderHint(body: Int): InetSocketAddress? {
        val size = when (input.getByte(body + NotLeaderDecoder.addressFamilyEncodingOffset()).toInt()) {
            4 -> 4
            6 -> 16
            else -> return null
        }
        val address = ByteArray(size)
        input.getBytes(body + NotLeaderDecoder.addressEncodingOffset(), address)
        return InetSocketAddress(
            InetAddress.getByAddress(address),
            input.getShort(body + NotLeaderDecoder.portEncodingOffset(), LITTLE_ENDIAN).toInt() and 0xffff
        )
    }

    // Requests and replies share their venue/sequence prefix.
    private fun DirectBuffer.venue(body: Int): Long =
        Integer.toUnsignedLong(getInt(body + CancelDecoder.venueIdEncodingOffset(), LITTLE_ENDIAN))

    private fun DirectBuffer.sequence(body: Int): Long =
        getLong(body + CancelDecoder.sequenceEncodingOffset(), LITTLE_ENDIAN)

    private fun remainingNanos(deadline: Long, now: Long = System.nanoTime()): Long {
        if (Thread.currentThread().isInterrupted) throw InterruptedIOException("Lightfin exchange interrupted")
        val remaining = deadline - now
        if (remaining <= 0) throw SocketTimeoutException("Lightfin exchange timed out; retry the original command bytes")
        return remaining
    }

    companion object {
        private const val MAX_ATTEMPTS = 6
        private const val ATTEMPT_NANOS = 500_000_000L
        private const val UNAVAILABLE_BACKOFF_NANOS = 5_000_000L
        private const val NANOS_PER_MILLI = 1_000_000L

        /** Opens a connected UDP session. Use only trusted, resolved endpoints in one deployment. */
        @JvmStatic
        @Throws(IOException::class)
        fun connect(nodes: List<InetSocketAddress>): Client {
            val endpoints = nodes.toList()
            require(endpoints.isNotEmpty()) { "At least one engine endpoint is required" }
            require(endpoints.all(::validEndpoint)) { "Expected resolved engine endpoints with a nonzero port and a unicast address" }
            var failure: IOException? = null
            for ((index, endpoint) in endpoints.withIndex()) {
                try {
                    return Client(endpoints, index, openSocket(endpoint))
                } catch (e: IOException) {
                    failure = e
                }
            }
            throw checkNotNull(failure)
        }

        @JvmSynthetic
        internal fun timeoutNanos(timeout: Duration): Long {
            require(!timeout.isNegative && !timeout.isZero) { "Timeout must be positive" }
            return try {
                timeout.toNanos()
            } catch (_: ArithmeticException) {
                throw IllegalArgumentException("Timeout is too large")
            }
        }

        private fun validEndpoint(endpoint: InetSocketAddress): Boolean {
            val address = endpoint.address ?: return false
            return endpoint.port != 0 && !address.isAnyLocalAddress && !address.isMulticastAddress
        }

        private fun openSocket(endpoint: InetSocketAddress): DatagramSocket {
            val socket = DatagramSocket()
            try {
                socket.connect(endpoint)
                return socket
            } catch (failure: Throwable) {
                socket.close()
                throw failure
            }
        }
    }
}
