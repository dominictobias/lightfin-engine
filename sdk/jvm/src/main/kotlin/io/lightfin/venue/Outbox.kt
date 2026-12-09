package io.lightfin.venue

import java.io.Closeable
import java.io.IOException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration

/** The key and ordered, committed replies of an operation finished by [Outbox.recover]. */
data class RecoveredOperation(val operationKey: String, val replies: List<Frame>)

/**
 * A durable command log for one engine deployment. Each venue starts at sequence one. All
 * workers sequencing commands for a venue must use the same database. Completed operations
 * and their receipts are retained indefinitely; use stable business keys scoped to a venue.
 *
 * Multiple instances can share a database. At most one operation per venue is pending, but
 * concurrent retries can send duplicate copies of that operation's exact bytes. The engine
 * deduplicates those copies by venue and sequence. No database transaction spans an exchange;
 * concurrent exchanges should use separate [Client] sessions.
 */
class Outbox private constructor(private val db: Connection) : Closeable {
    /** The file is not a JVM Outbox database with the supported schema version. */
    class WrongDatabaseException internal constructor() :
        SQLException("Unrecognized JVM outbox database application or schema version")

    /** A venue's operation key was reused for a different encoded command batch. */
    class OperationConflictException internal constructor() :
        IllegalArgumentException("Operation key reused with different commands")

    /** Recover or retry [operationKey] before submitting new work for that venue. */
    class PendingOperationException internal constructor(val operationKey: String) :
        IllegalStateException("Operation '$operationKey' is pending; recover or retry it first")

    /**
     * Commits the exact batch before its first send. Submit the same key and commands to retry
     * a pending batch or return saved replies without sending anything. An exchange failure
     * does not imply that the engine applied nothing; the operation stays pending until its
     * replies and the next sequence are committed together. [timeout] is for the exchange only.
     *
     * @throws IllegalArgumentException if the venue, key or batch is invalid.
     * @throws OperationConflictException if the key already names a different batch.
     * @throws PendingOperationException if a different key is pending for the venue.
     * @throws IOException if the exchange fails and there are no saved replies.
     * @throws SQLException if the database cannot be read or updated.
     */
    @Throws(IOException::class, SQLException::class)
    fun submit(
        client: Client,
        venueId: Long,
        operationKey: String,
        commands: List<Command>,
        timeout: Duration,
    ): List<Frame> = submitWithExchange(venueId, operationKey, commands, timeout, client::exchange)

    /**
     * Resends a venue's pending batch verbatim and returns its key and committed replies.
     * Returns `null` if there is no pending batch. [timeout] is for the exchange only.
     *
     * @throws IllegalArgumentException if the venue is not a nonzero uint32.
     * @throws IOException if the exchange fails and there are no saved replies.
     * @throws SQLException if the database cannot be read or updated.
     */
    @Throws(IOException::class, SQLException::class)
    fun recover(client: Client, venueId: Long, timeout: Duration): RecoveredOperation? =
        recoverWithExchange(venueId, timeout, client::exchange)

    @JvmSynthetic
    internal fun submitWithExchange(
        venueId: Long,
        operationKey: String,
        commands: List<Command>,
        timeout: Duration,
        exchange: (ByteArray, Duration) -> List<Frame>,
    ): List<Frame> {
        validateVenue(venueId)
        require(operationKey.isNotEmpty() && Charsets.UTF_8.newEncoder().canEncode(operationKey)) {
            "Operation key must be nonempty and valid Unicode"
        }
        require(commands.size in 1..Batch.MAX_BATCH) { "Command batch must contain 1 to ${Batch.MAX_BATCH} commands" }
        Client.timeoutNanos(timeout)
        val operation = transaction {
            val prior = query(
                "SELECT first_sequence, command_count, request, replies FROM operations WHERE venue_id = ? AND operation_key = ?",
                { setLong(1, venueId); setString(2, operationKey) },
            ) { Operation(operationKey, getLong(1), getInt(2), getBytes(3), getBytes(4)) }
            if (prior != null) {
                if (!encode(venueId, prior.first, commands).contentEquals(prior.request)) {
                    throw OperationConflictException()
                }
                return@transaction prior
            }

            val pending = query(
                "SELECT operation_key FROM operations WHERE venue_id = ? AND replies IS NULL",
                { setLong(1, venueId) },
            ) { getString(1) }
            if (pending != null) throw PendingOperationException(pending)

            val first = query(
                "SELECT next_sequence FROM cursors WHERE venue_id = ?",
                { setLong(1, venueId) },
            ) { getLong(1) } ?: 1L
            val request = encode(venueId, first, commands)
            update(
                "INSERT INTO operations (venue_id, operation_key, first_sequence, command_count, request) VALUES (?, ?, ?, ?, ?)",
            ) {
                setLong(1, venueId)
                setString(2, operationKey)
                setLong(3, first)
                setInt(4, commands.size)
                setBytes(5, request)
            }
            Operation(operationKey, first, commands.size, request, null)
        }
        return operation.replies?.let { Wire.decodeBatch(it) } ?: deliver(venueId, operation, timeout, exchange)
    }

    @JvmSynthetic
    internal fun recoverWithExchange(
        venueId: Long,
        timeout: Duration,
        exchange: (ByteArray, Duration) -> List<Frame>,
    ): RecoveredOperation? {
        validateVenue(venueId)
        Client.timeoutNanos(timeout)
        val pending = synchronized(db) {
            query(
                "SELECT operation_key, first_sequence, command_count, request FROM operations WHERE venue_id = ? AND replies IS NULL",
                { setLong(1, venueId) },
            ) { Operation(getString(1), getLong(2), getInt(3), getBytes(4), null) }
        } ?: return null
        return RecoveredOperation(pending.key, deliver(venueId, pending, timeout, exchange))
    }

    private fun deliver(
        venueId: Long,
        operation: Operation,
        timeout: Duration,
        exchange: (ByteArray, Duration) -> List<Frame>,
    ): List<Frame> {
        val replies = try {
            exchange(operation.request, timeout)
        } catch (failure: IOException) {
            // Another worker may have saved the receipt while this exchange was in flight.
            val saved = try {
                synchronized(db) { receipt(venueId, operation.key) }
            } catch (dbFailure: SQLException) {
                failure.addSuppressed(dbFailure)
                throw failure
            }
            return saved?.let { Wire.decodeBatch(it) } ?: throw failure
        }

        // Client.exchange guarantees one committed reply per command, in request order.
        if (replies.size != operation.commandCount) throw IOException("Incomplete outbox exchange")
        val packed = ByteArray(replies.sumOf { it.encodedSize })
        var offset = 0
        for (reply in replies) {
            reply.copyTo(packed, offset)
            offset += reply.encodedSize
        }

        val saved = transaction {
            val updated =
                update("UPDATE operations SET replies = ? WHERE venue_id = ? AND operation_key = ? AND replies IS NULL") {
                    setBytes(1, packed)
                    setLong(2, venueId)
                    setString(3, operation.key)
                }
            if (updated == 0) {
                // A late duplicate must neither replace the original receipt nor rewind the cursor.
                return@transaction receipt(venueId, operation.key)
                    ?: throw SQLException("Pending outbox operation is missing")
            }
            update(
                "INSERT INTO cursors (venue_id, next_sequence) VALUES (?, ?) " +
                        "ON CONFLICT (venue_id) DO UPDATE SET next_sequence = excluded.next_sequence",
            ) {
                setLong(1, venueId)
                setLong(2, operation.first + operation.commandCount)
            }
            null
        }
        return saved?.let { Wire.decodeBatch(it) } ?: replies
    }

    private fun receipt(venueId: Long, key: String): ByteArray? = query(
        "SELECT replies FROM operations WHERE venue_id = ? AND operation_key = ?",
        { setLong(1, venueId); setString(2, key) },
    ) { getBytes(1) }

    /** Releases the database connection. Call after outstanding operations finish. */
    @Throws(IOException::class)
    override fun close() {
        synchronized(db) {
            try {
                db.close()
            } catch (failure: SQLException) {
                throw IOException("Could not close outbox database", failure)
            }
        }
    }

    private inline fun <T> transaction(body: () -> T): T = synchronized(db) {
        // Use explicit transaction control so COMMIT does not start another JDBC transaction.
        execute("BEGIN IMMEDIATE")
        try {
            val result = body()
            execute("COMMIT")
            result
        } catch (failure: Throwable) {
            runCatching { execute("ROLLBACK") }.onFailure(failure::addSuppressed)
            throw failure
        }
    }

    private fun execute(sql: String) {
        db.createStatement().use { it.execute(sql) }
    }

    private inline fun update(sql: String, bind: PreparedStatement.() -> Unit): Int =
        db.prepareStatement(sql).use { statement ->
            statement.bind()
            statement.executeUpdate()
        }

    private inline fun <T> query(
        sql: String,
        bind: PreparedStatement.() -> Unit = {},
        read: ResultSet.() -> T,
    ): T? = db.prepareStatement(sql).use { statement ->
        statement.bind()
        statement.executeQuery().use { rows -> if (rows.next()) rows.read() else null }
    }

    private class Operation(
        val key: String,
        val first: Long,
        val commandCount: Int,
        val request: ByteArray,
        val replies: ByteArray?,
    )

    companion object {
        private const val APPLICATION_ID = 0x4c46_4a4f // LFJO; independent of the Rust/Go formats.
        private const val SCHEMA_VERSION = 1

        /**
         * Opens or creates a SQLite outbox at [path]. New POSIX files are owner-only. Only
         * empty databases and this SDK's current format are accepted; no migration is attempted.
         * Use a local filesystem that supports SQLite locking and durable synchronization.
         *
         * @throws IOException if the file cannot be created.
         * @throws WrongDatabaseException if the file holds a different SQLite application or version.
         * @throws SQLException if SQLite cannot open or initialize the database.
         */
        @JvmStatic
        @Throws(IOException::class, SQLException::class)
        fun open(path: Path): Outbox {
            val file = path.toAbsolutePath()
            try {
                if ("posix" in file.fileSystem.supportedFileAttributeViews()) {
                    Files.createFile(
                        file,
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
                    )
                } else {
                    Files.createFile(file)
                }
            } catch (_: FileAlreadyExistsException) {
                // Another process may be initializing this file. BEGIN IMMEDIATE serializes initialization.
            }
            val db = DriverManager.getConnection("jdbc:sqlite:${file.toUri().toASCIIString()}?mode=rw")
            val outbox = Outbox(db)
            try {
                outbox.execute("PRAGMA busy_timeout = 1000")
                outbox.execute("PRAGMA synchronous = EXTRA")
                outbox.execute("PRAGMA fullfsync = ON")
                outbox.transaction {
                    val application = outbox.query("PRAGMA application_id") { getInt(1) }
                    val version = outbox.query("PRAGMA user_version") { getInt(1) }
                    if (application != APPLICATION_ID || version != SCHEMA_VERSION) {
                        val objects = outbox.query("SELECT count(*) FROM sqlite_schema") { getLong(1) }
                        if (application != 0 || version != 0 || objects != 0L) throw WrongDatabaseException()
                        outbox.createSchema()
                    }
                }
                return outbox
            } catch (failure: Throwable) {
                runCatching { db.close() }.onFailure(failure::addSuppressed)
                throw failure
            }
        }

        private fun validateVenue(venueId: Long) {
            require(venueId in 1L..0xffff_ffffL) { "Venue ID must be a nonzero uint32" }
        }

        private fun encode(venueId: Long, first: Long, commands: List<Command>): ByteArray {
            // The wire reserves zero and uint64 max. Addition may cross the signed Long boundary.
            require(first != 0L && java.lang.Long.compareUnsigned(first, -1L - commands.size) <= 0) {
                "Command sequence space exhausted or invalid"
            }
            val batch = Batch(venueId, first)
            for (command in commands) batch.add(command)
            return batch.bytes()
        }
    }

    private fun createSchema() {
        // SQLite INTEGER preserves all uint64 bits in a Long; no SQL arithmetic is done on sequences.
        execute("CREATE TABLE cursors (venue_id INTEGER PRIMARY KEY, next_sequence INTEGER NOT NULL) STRICT")
        execute(
            """CREATE TABLE operations (
                venue_id INTEGER NOT NULL,
                operation_key TEXT NOT NULL,
                first_sequence INTEGER NOT NULL,
                command_count INTEGER NOT NULL CHECK (command_count > 0),
                request BLOB NOT NULL,
                replies BLOB,
                PRIMARY KEY (venue_id, operation_key)
            ) STRICT, WITHOUT ROWID""",
        )
        execute("CREATE UNIQUE INDEX pending_operation ON operations (venue_id) WHERE replies IS NULL")
        execute("PRAGMA application_id = $APPLICATION_ID")
        execute("PRAGMA user_version = $SCHEMA_VERSION")
    }
}
