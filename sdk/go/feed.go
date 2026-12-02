package lightfin

import (
	"fmt"
	"net"
	"sync"
)

// Event carries its packet coordinates and durable WAL coordinate.
type Event interface {
	Message
	StreamEpoch() uint64
	PacketSequence() uint64
	WalSequence() uint64
	EventIndex() uint32
}
type Gap struct {
	Expected, Received uint64
	EpochChanged       bool
}
type Feed struct {
	readMu      sync.Mutex
	conn        *net.UDPConn
	private     bool
	epoch, next uint64
	started     bool
}

func ListenMarket(addr string) (*Feed, error)  { return listen(addr, false) }
func ListenPrivate(addr string) (*Feed, error) { return listen(addr, true) }
func listen(addr string, private bool) (*Feed, error) {
	a, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	var c *net.UDPConn
	if a.IP.IsMulticast() {
		c, err = net.ListenMulticastUDP("udp", nil, a)
	} else {
		c, err = net.ListenUDP("udp", a)
	}
	if err != nil {
		return nil, err
	}
	return &Feed{conn: c, private: private}, nil
}
func (f *Feed) Close() error { return f.conn.Close() }

// Read returns an independently owned event, skipping duplicates within an epoch.
// A gap or epoch change means projections must recover before applying more live events.
// One goroutine owns Read; another may Close the socket.
func (f *Feed) Read() (Event, *Gap, error) {
	ev, _, gap, err := f.read()
	return ev, gap, err
}

// ReadFrame returns the same checked event in its original SBE representation.
func (f *Feed) ReadFrame() ([]byte, *Gap, error) {
	_, data, gap, err := f.read()
	return data, gap, err
}
func (f *Feed) read() (Event, []byte, *Gap, error) {
	f.readMu.Lock()
	defer f.readMu.Unlock()
	for {
		var buf [MaxDatagram + 1]byte
		n, err := f.conn.Read(buf[:])
		if err != nil {
			return nil, nil, nil, err
		}
		if n > MaxDatagram {
			return nil, nil, nil, errFrame
		}
		msg, err := Decode(buf[:n])
		if err != nil {
			return nil, nil, nil, err
		}
		ev, ok := msg.(Event)
		if !ok {
			return nil, nil, nil, fmt.Errorf("expected feed event, got %T", msg)
		}
		p, isPrivate := ev.(interface{ EventCount() uint32 })
		if isPrivate != f.private || (isPrivate && ev.EventIndex() >= p.EventCount()) {
			return nil, nil, nil, errFrame
		}
		epoch, seq := ev.StreamEpoch(), ev.PacketSequence()
		var gap *Gap
		if f.started {
			if epoch == f.epoch && seq < f.next {
				continue
			}
			if epoch != f.epoch || seq != f.next {
				gap = &Gap{Expected: f.next, Received: seq, EpochChanged: epoch != f.epoch}
			}
		}
		f.started = true
		f.epoch = epoch
		f.next = seq + 1
		return ev, buf[:n], gap, nil
	}
}
