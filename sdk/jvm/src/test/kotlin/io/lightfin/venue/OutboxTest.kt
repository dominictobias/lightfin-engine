package io.lightfin.venue

import java.io.IOException
import java.net.SocketTimeoutException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.SQLException
import java.time.Duration
import java.util.HexFormat
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

class OutboxTest {
    @TempDir
    lateinit var directory: Path

    private val timeout = Duration.ofSeconds(1)
    private val venue = 7L
    private val commands = listOf(Cancel(orderSequence = 99, accountId = 123))
    private val vectors by lazy {
        checkNotNull(javaClass.getResourceAsStream("/vectors.txt")).bufferedReader().use { reader ->
            reader.readLines().map { it.split(' ', limit = 2) }.groupBy({ it[0] }, { HexFormat.of().parseHex(it[1]) })
        }
    }

    @Test
    fun `pending requests and raw receipts survive reopen`() {
        val path = directory.resolve("outbox #% café.sqlite")
        val batch = commands + Cancel(orderSequence = 100, accountId = 123)
        val request = frame("Cancel", venue, 1) + frame("Cancel", venue, 2).also {
            ByteBuffer.wrap(it).order(ByteOrder.LITTLE_ENDIAN).putLong(24, 100)
        }
        val firstReceipt = frame("CommittedVenueCancelled", venue, 1)
        val secondReceipt = frame("CommittedRejected", venue, 2, variant = 1)
        val key = "cancel-①"

        Outbox.open(path).use { box ->
            assertThrows(SocketTimeoutException::class.java) {
                box.submitWithExchange(venue, key, batch, timeout) { bytes, forwardedTimeout ->
                    assertArrayEquals(request, bytes)
                    assertEquals(timeout, forwardedTimeout)
                    // A different connection can see the durable request before any reply arrives.
                    assertArrayEquals(request, storedBytes(path, "request", key))
                    assertNull(storedBytes(path, "replies", key))
                    throw SocketTimeoutException("lost acknowledgement")
                }
            }
        }
        Outbox.open(path).use { box ->
            val pending = assertThrows(Outbox.PendingOperationException::class.java) {
                box.submitWithExchange(venue, "next", commands, timeout, ::unexpectedExchange)
            }
            assertEquals(key, pending.operationKey)
            assertThrows(Outbox.OperationConflictException::class.java) {
                box.submitWithExchange(venue, key, batch.reversed(), timeout, ::unexpectedExchange)
            }
            assertThrows(IOException::class.java) {
                box.submitWithExchange(venue, key, batch, timeout) { bytes, _ ->
                    assertArrayEquals(request, bytes)
                    Wire.decodeBatch(firstReceipt)
                }
            }
            val recovered = checkNotNull(box.recoverWithExchange(venue, timeout) { bytes, _ ->
                assertArrayEquals(request, bytes)
                Wire.decodeBatch(firstReceipt + secondReceipt)
            })
            assertEquals(key, recovered.operationKey)
            assertReplies(recovered.replies, firstReceipt, secondReceipt)
            assertArrayEquals(firstReceipt + secondReceipt, storedBytes(path, "replies", key))
        }
        Outbox.open(path).use { box ->
            assertNull(box.recoverWithExchange(venue, timeout, ::unexpectedExchange))
            assertReplies(box.submitWithExchange(venue, key, batch, timeout, ::unexpectedExchange), firstReceipt, secondReceipt)
            assertThrows(Outbox.OperationConflictException::class.java) {
                box.submitWithExchange(venue, key, commands, timeout, ::unexpectedExchange)
            }
            box.submitWithExchange(venue, "next", commands, timeout) { bytes, _ ->
                assertArrayEquals(frame("Cancel", venue, 3), bytes)
                Wire.decodeBatch(frame("CommittedVenueCancelled", venue, 3))
            }
        }
    }

    @Test
    fun `concurrent opens and submissions share one pending slot`() {
        val path = directory.resolve("concurrent.sqlite")
        val pool = Executors.newFixedThreadPool(2)
        val opening = CyclicBarrier(2)
        val submitting = CyclicBarrier(2)
        val rejected = CountDownLatch(1)
        try {
            val attempts = listOf("a", "b").map { key ->
                pool.submit<String> {
                    opening.await(5, SECONDS)
                    Outbox.open(path).use { box ->
                        submitting.await(5, SECONDS)
                        try {
                            box.submitWithExchange(venue, key, commands, timeout) { bytes, _ ->
                                assertArrayEquals(frame("Cancel", venue, 1), bytes)
                                // The competing submission must run while this exchange is in flight.
                                assertTrue(rejected.await(5, SECONDS))
                                Wire.decodeBatch(frame("CommittedVenueCancelled", venue, 1))
                            }
                            key
                        } catch (pending: Outbox.PendingOperationException) {
                            rejected.countDown()
                            pending.operationKey
                        }
                    }
                }
            }
            assertEquals(1, attempts.map { it.get(10, SECONDS) }.distinct().size)
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `late same-key completion returns the original receipt and cannot rewind the cursor`() {
        val path = directory.resolve("late.sqlite")
        val original = frame("CommittedVenueCancelled", venue, 1)
        Outbox.open(path).use { first ->
            Outbox.open(path).use { second ->
                val replies = first.submitWithExchange(venue, "same", commands, timeout) { request, _ ->
                    assertReplies(second.submitWithExchange(venue, "same", commands, timeout) { retry, _ ->
                        assertArrayEquals(request, retry)
                        Wire.decodeBatch(original)
                    }, original)
                    second.submitWithExchange(venue, "next", commands, timeout) { bytes, _ ->
                        assertArrayEquals(frame("Cancel", venue, 2), bytes)
                        Wire.decodeBatch(frame("CommittedVenueCancelled", venue, 2))
                    }
                    Wire.decodeBatch(frame("CommittedRejected", venue, 1))
                }
                assertReplies(replies, original)
                first.submitWithExchange(venue, "later", commands, timeout) { bytes, _ ->
                    assertArrayEquals(frame("Cancel", venue, 3), bytes)
                    Wire.decodeBatch(frame("CommittedVenueCancelled", venue, 3))
                }
            }
        }
    }

    @Test
    fun `a later exchange failure returns a receipt another worker committed`() {
        val path = directory.resolve("retry.sqlite")
        val receipt = frame("CommittedVenueCancelled", venue, 1)
        Outbox.open(path).use { first ->
            val result = first.submitWithExchange(venue, "retry", commands, timeout) { request, _ ->
                Outbox.open(path).use { second ->
                    val recovered = checkNotNull(second.recoverWithExchange(venue, timeout) { bytes, _ ->
                        assertArrayEquals(request, bytes)
                        Wire.decodeBatch(receipt)
                    })
                    assertEquals("retry", recovered.operationKey)
                }
                throw SocketTimeoutException("other worker received the reply")
            }
            assertReplies(result, receipt)
        }
    }

    @Test
    fun `a failed cursor update rolls back the receipt`() {
        val path = directory.resolve("rollback.sqlite")
        val request = frame("Cancel", venue, 1)
        val receipt = frame("CommittedVenueCancelled", venue, 1)
        Outbox.open(path).use { box ->
            execute(path, """CREATE TRIGGER fail_cursor BEFORE INSERT ON cursors
                BEGIN SELECT RAISE(ABORT, 'simulated cursor failure'); END""")
            assertThrows(SQLException::class.java) {
                box.submitWithExchange(venue, "op", commands, timeout) { bytes, _ ->
                    assertArrayEquals(request, bytes)
                    Wire.decodeBatch(receipt)
                }
            }
            assertNull(storedBytes(path, "replies", "op"))
        }
        execute(path, "DROP TRIGGER fail_cursor")
        Outbox.open(path).use { box ->
            val result = checkNotNull(box.recoverWithExchange(venue, timeout) { bytes, _ ->
                assertArrayEquals(request, bytes)
                Wire.decodeBatch(receipt)
            })
            assertEquals("op", result.operationKey)
            assertReplies(result.replies, receipt)
        }
    }

    @Test
    fun `venues have independent unsigned sequence cursors`() {
        val path = directory.resolve("unsigned.sqlite")
        val otherVenue = 0x8000_0001L
        Outbox.open(path).use { box ->
            execute(path, "INSERT INTO cursors VALUES ($otherVenue, ${Long.MAX_VALUE})")
            assertThrows(SocketTimeoutException::class.java) {
                box.submitWithExchange(venue, "same", commands, timeout) { _, _ -> throw SocketTimeoutException() }
            }
            box.submitWithExchange(otherVenue, "same", commands, timeout) { bytes, _ ->
                assertArrayEquals(frame("Cancel", otherVenue, Long.MAX_VALUE), bytes)
                Wire.decodeBatch(frame("CommittedVenueCancelled", otherVenue, Long.MAX_VALUE))
            }
        }
        Outbox.open(path).use { box ->
            box.submitWithExchange(otherVenue, "next", commands, timeout) { bytes, _ ->
                assertArrayEquals(frame("Cancel", otherVenue, Long.MIN_VALUE), bytes)
                Wire.decodeBatch(frame("CommittedVenueCancelled", otherVenue, Long.MIN_VALUE))
            }
        }
    }

    @Test
    fun `foreign databases and unknown versions are rejected`() {
        val path = directory.resolve("foreign.sqlite")
        execute(path, "CREATE TABLE unrelated (value TEXT)")
        assertThrows(Outbox.WrongDatabaseException::class.java) { Outbox.open(path).close() }
        execute(path, "DROP TABLE unrelated")
        Outbox.open(path).close()
        execute(path, "PRAGMA user_version = 99")
        assertThrows(Outbox.WrongDatabaseException::class.java) { Outbox.open(path).close() }
    }

    @Test
    fun `invalid input does not create a pending operation`() {
        Outbox.open(directory.resolve("invalid.sqlite")).use { box ->
            for (invalid in listOf(0L, -1L, 0x1_0000_0000L)) {
                assertThrows(IllegalArgumentException::class.java) {
                    box.submitWithExchange(invalid, "op", commands, timeout, ::unexpectedExchange)
                }
                assertThrows(IllegalArgumentException::class.java) {
                    box.recoverWithExchange(invalid, timeout, ::unexpectedExchange)
                }
            }
            assertThrows(IllegalArgumentException::class.java) {
                box.submitWithExchange(venue, "", commands, timeout, ::unexpectedExchange)
            }
            assertThrows(IllegalArgumentException::class.java) {
                box.submitWithExchange(venue, "op", emptyList(), timeout, ::unexpectedExchange)
            }
            assertNull(box.recoverWithExchange(venue, timeout, ::unexpectedExchange))
        }
    }

    private fun frame(template: String, venueId: Long, sequence: Long, variant: Int = 0): ByteArray =
        vectors.getValue(template)[variant].copyOf().also {
            // The first fields of the SBE body (after the 4-byte length and 8-byte header).
            ByteBuffer.wrap(it).order(ByteOrder.LITTLE_ENDIAN).putInt(12, venueId.toInt()).putLong(16, sequence)
        }

    private fun assertReplies(actual: List<Frame>, vararg expected: ByteArray) {
        assertEquals(expected.size, actual.size)
        for (i in expected.indices) assertArrayEquals(expected[i], actual[i].bytes())
    }

    private fun execute(path: Path, sql: String) {
        DriverManager.getConnection("jdbc:sqlite:${path.toUri().toASCIIString()}").use { db ->
            db.createStatement().use { it.execute(sql) }
        }
    }

    private fun storedBytes(path: Path, column: String, key: String): ByteArray? =
        DriverManager.getConnection("jdbc:sqlite:${path.toUri().toASCIIString()}?mode=ro").use { db ->
            db.prepareStatement("SELECT $column FROM operations WHERE operation_key = ?").use { statement ->
                statement.setString(1, key)
                statement.executeQuery().use { rows ->
                    assertTrue(rows.next(), "operation must already be committed")
                    rows.getBytes(1)
                }
            }
        }

    private fun unexpectedExchange(bytes: ByteArray, timeout: Duration): Nothing =
        throw AssertionError("Unexpected ${bytes.size}-byte exchange with timeout $timeout")
}
