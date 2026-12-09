package io.lightfin.venue;

import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import lightfin_sbe.Boolean;
import lightfin_sbe.CommittedPlacedEncoder;
import lightfin_sbe.CommittedRejectedDecoder;
import lightfin_sbe.CommittedRejectedEncoder;
import lightfin_sbe.CommittedVenueCancelledEncoder;
import lightfin_sbe.Disposition;
import lightfin_sbe.HealthRequestDecoder;
import lightfin_sbe.HealthResponseDecoder;
import lightfin_sbe.HealthResponseEncoder;
import lightfin_sbe.MessageHeaderEncoder;
import lightfin_sbe.NotAppliedEncoder;
import lightfin_sbe.NotLeaderEncoder;
import lightfin_sbe.OrderType;
import lightfin_sbe.ProtocolErrorCode;
import lightfin_sbe.ProtocolErrorEncoder;
import lightfin_sbe.RejectionCode;
import lightfin_sbe.Side;
import lightfin_sbe.TimeInForce;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(12)
class ClientTest {
    private static final long VENUE = 7;
    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    private static final Cancel CANCEL = new Cancel(123, 5);

    @Test
    void returnsPackedRepliesInRequestOrderAndIgnoresNonMatchingOutcomes() throws Exception {
        Batch batch = new Batch(VENUE, 42)
                .add(new Place(99, 5, 1, Side.Buy, OrderType.Limit, TimeInForce.GoodTilCancelled,
                        false, false, 100, 10))
                .add(CANCEL);
        byte[] placedReply = placed(VENUE, 42, 101, 99);
        byte[] cancelledReply = cancelled(43, 102, 123);
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                PeerScript script = new PeerScript(() -> {
                    Request request = peer.expect(batch.bytes());
                    peer.reply(request, pack(
                            placed(VENUE + 1, 42, 90, 99), // wrong venue
                            placed(VENUE, 41, 91, 99),     // outside the batch
                            placed(VENUE, 42, 92, 98),     // wrong order on a place reply
                            cancelled(43, 93, 124),       // wrong order on a cancel reply
                            cancelled(42, 94, 99),        // wrong success template for Place
                            placed(VENUE, 42, 0, 99),      // missing durable WAL identity
                            cancelled(43, 0, 123),
                            rejected(43, 0),
                            cancelledReply,
                            cancelled(43, 103, 123),       // duplicate must not replace the first reply
                            placedReply));
                })) {
            List<Frame> replies = client.execute(batch, TIMEOUT);
            assertEquals(List.of(Template.COMMITTED_PLACED, Template.COMMITTED_VENUE_CANCELLED),
                    replies.stream().map(Frame::getTemplate).toList());
            assertArrayEquals(placedReply, replies.get(0).bytes());
            assertArrayEquals(cancelledReply, replies.get(1).bytes());
        }
    }

    @Test
    void retriesOnlyUnansweredFramesWithTheirExactBytes() throws Exception {
        byte[] first = new Batch(VENUE, 50).add(CANCEL).bytes();
        byte[] second = new Batch(VENUE, 51).add(new Cancel(124, 6)).bytes();
        byte[] third = new Batch(VENUE, 52).add(new Cancel(125, 7)).bytes();
        byte[] fourth = new Batch(VENUE, 53).add(new Cancel(126, 8)).bytes();
        byte[] firstReply = cancelled(50, 201, 123);
        byte[] secondReply = cancelled(51, 202, 124);
        byte[] thirdReply = cancelled(52, 203, 125);
        byte[] fourthReply = cancelled(53, 204, 126);
        byte[] batch = pack(first, second, third, fourth);
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                PeerScript script = new PeerScript(() -> {
                    Request request = peer.expect(batch);
                    peer.reply(request, pack(fourthReply, secondReply));
                    Request retry = peer.expect(pack(first, third));
                    peer.reply(retry, pack(thirdReply, firstReply));
                })) {
            List<Frame> replies = client.exchange(batch, TIMEOUT);
            assertEquals(4, replies.size());
            assertArrayEquals(firstReply, replies.get(0).bytes());
            assertArrayEquals(secondReply, replies.get(1).bytes());
            assertArrayEquals(thirdReply, replies.get(2).bytes());
            assertArrayEquals(fourthReply, replies.get(3).bytes());
        }
    }

    @Test
    void splitsDatagramsOnlyAtFrameBoundaries() throws Exception {
        Batch batch = new Batch(VENUE, 1);
        for (int i = 1; i <= 80; i++) batch.add(new Cancel(i, 5));
        byte[] original = batch.bytes();
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                PeerScript script = new PeerScript(() -> {
                    int offset = 0;
                    long sequence = 1;
                    while (offset < original.length) {
                        Request packet = peer.receive();
                        List<Frame> commands = Wire.decodeBatch(packet.bytes());
                        assertTrue(!commands.isEmpty());
                        assertArrayEquals(Arrays.copyOfRange(original, offset, offset + packet.bytes().length),
                                packet.bytes());
                        offset += packet.bytes().length;
                        for (Frame command : commands) {
                            assertEquals(Template.CANCEL, command.getTemplate());
                            peer.reply(packet, cancelled(sequence, 100 + sequence, sequence));
                            sequence++;
                        }
                    }
                    assertEquals(81L, sequence);
                })) {
            assertEquals(80, client.exchange(original, TIMEOUT).size());
        }
    }

    @Test
    void retriesEngineUnavailableOnTheSameEndpointFirst() throws Exception {
        byte[] request = new Batch(VENUE, 42).add(CANCEL).bytes();
        byte[] receipt = cancelled(42, 101, 123);
        try (Peer leader = new Peer(); Peer fallback = new Peer();
                Client client = Client.connect(List.of(leader.address(), fallback.address()));
                PeerScript script = new PeerScript(() -> {
                    Request first = leader.expect(request);
                    leader.reply(first, refusal(42, ProtocolErrorCode.EngineUnavailable));
                    Request retry = leader.expect(request);
                    assertEquals(first.sender(), retry.sender());
                    leader.reply(retry, receipt);
                })) {
            assertArrayEquals(receipt, client.exchange(request, TIMEOUT).get(0).bytes());
        }
    }

    @Test
    void followsAnUnconfiguredLeaderHintThenFallsBackToAConfiguredPeer() throws Exception {
        byte[] request = new Batch(VENUE, 42).add(CANCEL).bytes();
        byte[] receipt = cancelled(42, 101, 123);
        try (Peer follower = new Peer(); Peer hinted = new Peer(); Peer fallback = new Peer();
                Client client = Client.connect(List.of(follower.address(), fallback.address()));
                PeerScript script = new PeerScript(() -> {
                    follower.reply(follower.expect(request), notLeader(42, hinted.address()));
                    hinted.reply(hinted.expect(request), notLeader(42, null));
                    fallback.reply(fallback.expect(request), receipt);
                })) {
            List<Frame> replies = client.exchange(request, TIMEOUT);
            assertEquals(1, replies.size());
            assertArrayEquals(receipt, replies.get(0).bytes());
        }
    }

    @Test
    void distinguishesCommittedRejectionFromTypedProtocolRefusals() throws Exception {
        Batch rejectedBatch = new Batch(VENUE, 42).add(CANCEL);
        Batch unauthorized = new Batch(VENUE, 43).add(CANCEL);
        Batch expired = new Batch(VENUE, 44).add(CANCEL);
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                PeerScript script = new PeerScript(() -> {
                    peer.reply(peer.expect(rejectedBatch.bytes()), rejected(42, 101));
                    peer.reply(peer.expect(unauthorized.bytes()), refusal(43, ProtocolErrorCode.Unauthorized));
                    peer.reply(peer.expect(expired.bytes()), refusal(44, ProtocolErrorCode.OutcomeExpired));
                })) {
            List<Frame> replies = client.execute(rejectedBatch, TIMEOUT);
            assertEquals(1, replies.size());
            assertEquals(Template.COMMITTED_REJECTED, replies.get(0).getTemplate());
            CommittedRejectedDecoder result = (CommittedRejectedDecoder) replies.get(0).decoder();
            assertEquals(101L, result.walSequence());
            assertEquals(RejectionCode.OrderNotFound, result.reason());

            Client.RefusedException denied = assertThrows(Client.RefusedException.class,
                    () -> client.execute(unauthorized, TIMEOUT));
            assertEquals(43L, denied.getSequence());
            assertEquals(ProtocolErrorCode.Unauthorized, denied.getCode());

            Client.RefusedException gone = assertThrows(Client.RefusedException.class,
                    () -> client.execute(expired, TIMEOUT));
            assertEquals(44L, gone.getSequence());
            assertEquals(ProtocolErrorCode.OutcomeExpired, gone.getCode());
        }
    }

    @Test
    void reportsNotAppliedWhenTheExpectedUnsignedSequencePrecedesTheBatch() throws Exception {
        long first = Long.MIN_VALUE;
        Batch batch = new Batch(VENUE, first).add(CANCEL).add(CANCEL);
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                PeerScript script = new PeerScript(() -> {
                    byte[] gap = frame(NotAppliedEncoder.BLOCK_LENGTH, (buffer, header) ->
                            new NotAppliedEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                                    .venueId(VENUE).sequence(first + 1).expectedSequence(Long.MAX_VALUE));
                    peer.reply(peer.expect(batch.bytes()), gap);
                })) {
            Client.SequenceGapException gap = assertThrows(Client.SequenceGapException.class,
                    () -> client.execute(batch, TIMEOUT));
            assertEquals(Long.MAX_VALUE, gap.getExpectedSequence());
        }
    }

    @Test
    void healthCorrelatesUnsequencedProbesAndAcceptsAFollowerResponse() throws Exception {
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                PeerScript script = new PeerScript(() -> {
                    Request first = peer.receive();
                    long firstId = healthRequestId(first);
                    peer.reply(first, health(0, firstId, 21));
                    Request second = peer.receive();
                    long secondId = healthRequestId(second);
                    assertNotEquals(firstId, secondId, "health probes must have distinct correlation IDs");
                    peer.reply(second, pack(health(0, firstId, 21), health(VENUE, secondId, 22),
                            health(0, secondId, 23)));
                })) {
            assertEquals(21L, client.health(TIMEOUT).appliedThrough());
            HealthResponseDecoder response = client.health(TIMEOUT);
            assertEquals(0L, response.venueId());
            assertEquals(Boolean.True, response.ready());
            assertEquals(Boolean.False, response.isLeader());
            assertEquals(23L, response.appliedThrough());
        }
    }

    @Test
    void outboxReopensAfterTimeoutAndRecoversTheExactPendingRequest(@TempDir Path directory) throws Exception {
        Path database = directory.resolve("outbox.sqlite");
        List<Command> commands = List.of(CANCEL);
        byte[] sent;
        try (Peer silent = new Peer(); Client client = Client.connect(List.of(silent.address()));
                Outbox outbox = Outbox.open(database)) {
            assertThrows(IllegalArgumentException.class,
                    () -> outbox.submit(client, VENUE, "invalid-timeout", commands, Duration.ZERO));
            assertNull(outbox.recover(client, VENUE, TIMEOUT));
            assertThrows(IOException.class,
                    () -> outbox.submit(client, VENUE, "cancel-123", commands, Duration.ofMillis(250)));
            sent = silent.expect(new Batch(VENUE, 1).add(CANCEL).bytes()).bytes();
        }

        byte[] receipt = cancelled(1, 101, 123);
        byte[] nextReceipt = cancelled(2, 102, 124);
        Cancel next = new Cancel(124, 6);
        try (Peer peer = new Peer(); Client client = Client.connect(List.of(peer.address()));
                Outbox outbox = Outbox.open(database);
                PeerScript script = new PeerScript(() -> {
                    peer.reply(peer.expect(sent), receipt);
                    peer.reply(peer.expect(new Batch(VENUE, 2).add(next).bytes()), nextReceipt);
                })) {
            RecoveredOperation recovered = outbox.recover(client, VENUE, TIMEOUT);
            assertNotNull(recovered);
            assertEquals("cancel-123", recovered.getOperationKey());
            assertEquals(1, recovered.getReplies().size());
            assertArrayEquals(receipt, recovered.getReplies().get(0).bytes());
            assertNull(outbox.recover(client, VENUE, TIMEOUT));
            // The peer expects only the new operation next; a cached submit must not send.
            assertArrayEquals(receipt, outbox.submit(client, VENUE, "cancel-123", commands, TIMEOUT).get(0).bytes());
            assertArrayEquals(nextReceipt,
                    outbox.submit(client, VENUE, "cancel-124", List.of(next), TIMEOUT).get(0).bytes());
        }
    }

    private static long healthRequestId(Request request) throws IOException {
        Frame frame = Wire.decode(request.bytes());
        assertEquals(Template.HEALTH_REQUEST, frame.getTemplate());
        HealthRequestDecoder decoder = (HealthRequestDecoder) frame.decoder();
        assertEquals(0L, decoder.venueId());
        return decoder.sequence();
    }

    private static byte[] placed(long venue, long sequence, long wal, long order) {
        return frame(CommittedPlacedEncoder.BLOCK_LENGTH, (buffer, header) ->
                new CommittedPlacedEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                        .venueId(venue).sequence(sequence).walSequence(wal).orderSequence(order)
                        .filledQuantity(0).restingQuantity(10).disposition(Disposition.Resting));
    }

    private static byte[] cancelled(long sequence, long wal, long order) {
        return frame(CommittedVenueCancelledEncoder.BLOCK_LENGTH, (buffer, header) ->
                new CommittedVenueCancelledEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                        .venueId(VENUE).sequence(sequence).walSequence(wal).orderSequence(order)
                        .cancelledQuantity(10));
    }

    private static byte[] rejected(long sequence, long wal) {
        return frame(CommittedRejectedEncoder.BLOCK_LENGTH, (buffer, header) ->
                new CommittedRejectedEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                        .venueId(VENUE).sequence(sequence).walSequence(wal).reason(RejectionCode.OrderNotFound)
                        .detail(0));
    }

    private static byte[] refusal(long sequence, ProtocolErrorCode code) {
        return frame(ProtocolErrorEncoder.BLOCK_LENGTH, (buffer, header) ->
                new ProtocolErrorEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                        .venueId(VENUE).sequence(sequence).code(code));
    }

    private static byte[] notLeader(long sequence, InetSocketAddress leader) {
        return frame(NotLeaderEncoder.BLOCK_LENGTH, (buffer, header) -> {
            NotLeaderEncoder encoder = new NotLeaderEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                    .venueId(VENUE).sequence(sequence).term(3);
            if (leader == null) {
                encoder.addressFamily((short) 0).port(0);
            } else {
                byte[] ip = leader.getAddress().getAddress();
                encoder.addressFamily((short) 4).port(leader.getPort()).putAddress(ip, 0, ip.length);
            }
        });
    }

    private static byte[] health(long venue, long sequence, long applied) {
        return frame(HealthResponseEncoder.BLOCK_LENGTH, (buffer, header) ->
                new HealthResponseEncoder().wrapAndApplyHeader(buffer, Integer.BYTES, header)
                        .venueId(venue).sequence(sequence).ready(Boolean.True).poisoned(Boolean.False)
                        .isLeader(Boolean.False).appliedThrough(applied).committedThrough(applied)
                        .durableThrough(applied).term(3).leaderId(2));
    }

    private static byte[] frame(int blockLength, BiConsumer<UnsafeBuffer, MessageHeaderEncoder> write) {
        byte[] bytes = new byte[Wire.BODY_OFFSET + blockLength];
        UnsafeBuffer buffer = new UnsafeBuffer(bytes);
        buffer.putInt(0, bytes.length, LITTLE_ENDIAN);
        write.accept(buffer, new MessageHeaderEncoder());
        return bytes;
    }

    private static byte[] pack(byte[]... frames) {
        byte[] packet = new byte[Arrays.stream(frames).mapToInt(frame -> frame.length).sum()];
        int offset = 0;
        for (byte[] frame : frames) {
            System.arraycopy(frame, 0, packet, offset, frame.length);
            offset += frame.length;
        }
        return packet;
    }

    private record Request(byte[] bytes, InetSocketAddress sender) {}

    private static final class Peer implements AutoCloseable {
        private final DatagramSocket socket;

        Peer() throws IOException {
            socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
            socket.setSoTimeout(4_000);
        }

        InetSocketAddress address() {
            return (InetSocketAddress) socket.getLocalSocketAddress();
        }

        Request receive() throws IOException {
            byte[] buffer = new byte[Wire.MAX_DATAGRAM + 1];
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            socket.receive(packet);
            assertTrue(packet.getLength() <= Wire.MAX_DATAGRAM, "client sent an oversized UDP datagram");
            return new Request(Arrays.copyOf(buffer, packet.getLength()),
                    (InetSocketAddress) packet.getSocketAddress());
        }

        Request expect(byte[] bytes) throws IOException {
            Request request = receive();
            assertArrayEquals(bytes, request.bytes(), "request to " + address());
            return request;
        }

        void reply(Request request, byte[] bytes) throws IOException {
            socket.send(new DatagramPacket(bytes, bytes.length, request.sender()));
        }

        @Override
        public void close() {
            socket.close();
        }
    }

    @FunctionalInterface
    private interface Scenario {
        void run() throws Exception;
    }

    private static final class PeerScript implements AutoCloseable {
        private final FutureTask<Void> result;

        PeerScript(Scenario scenario) {
            result = new FutureTask<>(() -> {
                scenario.run();
                return null;
            });
            Thread thread = new Thread(result, "lightfin-test-peer");
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        public void close() throws Exception {
            try {
                result.get(5, TimeUnit.SECONDS);
            } catch (ExecutionException failure) {
                throw new AssertionError("UDP peer script failed", failure.getCause());
            }
        }
    }
}
