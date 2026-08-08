package gateway

import (
	"net"

	"lightfin.example/venue/protocol"
)

// Feed is a bound UDP socket receiving one of the engine's best-effort feeds.
// The engine sends here; nothing is sent back. Because the feeds are UDP,
// datagrams may be dropped or reordered — use GapTracker to detect it and fall
// back to a snapshot plus replay when a gap appears.
type Feed struct {
	conn *net.UDPConn
	buf  []byte
}

// Listen binds a UDP socket at addr (host:port) to receive a feed. Pass this
// socket's address to the engine as its --market-data or --private-data target.
func Listen(addr string) (*Feed, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	return &Feed{conn: conn, buf: make([]byte, 256)}, nil
}

// Close releases the feed socket. A goroutine blocked in a Read call returns
// with an error once the socket is closed.
func (f *Feed) Close() error { return f.conn.Close() }

// LocalAddr is the address the engine should publish to.
func (f *Feed) LocalAddr() net.Addr { return f.conn.LocalAddr() }

// ReadMarketEvent blocks for the next public market-data datagram and decodes
// it. Malformed datagrams return an error; the caller decides whether to
// continue reading.
func (f *Feed) ReadMarketEvent() (protocol.EventFrame, error) {
	n, err := f.conn.Read(f.buf)
	if err != nil {
		return protocol.EventFrame{}, err
	}
	return protocol.DecodeEvent(f.buf[:n])
}

// ReadPrivateEvent blocks for the next private account datagram and decodes it.
func (f *Feed) ReadPrivateEvent() (protocol.PrivateEventFrame, error) {
	n, err := f.conn.Read(f.buf)
	if err != nil {
		return protocol.PrivateEventFrame{}, err
	}
	return protocol.DecodePrivateEvent(f.buf[:n])
}

// GapTracker follows a feed's (stream_epoch, packet_sequence) coordinates and
// reports drops and publisher restarts. Both feeds carry the same contract:
// packet sequences are contiguous within an epoch, and a changed epoch means
// the sequence space reset and any cached state must be rebuilt from a snapshot.
type GapTracker struct {
	epoch   uint64
	next    uint64
	started bool
}

// Observe records one received packet. It returns how many packets were missed
// immediately before this one, and whether the stream epoch changed (a reset,
// after which the caller must obtain a fresh snapshot). Duplicates and
// out-of-order arrivals report a zero gap.
func (g *GapTracker) Observe(epoch, packetSequence uint64) (missed uint64, reset bool) {
	if !g.started {
		// First packet ever seen on this feed: nothing to compare against.
		g.started = true
		g.epoch = epoch
		g.next = packetSequence + 1
		return 0, false
	}
	if epoch != g.epoch {
		// The publisher restarted; the sequence space is new.
		g.epoch = epoch
		g.next = packetSequence + 1
		return 0, true
	}
	if packetSequence >= g.next {
		missed = packetSequence - g.next
		g.next = packetSequence + 1
	}
	return missed, false
}
