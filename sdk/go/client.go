// Package lightfin uses the same session implementation for Go and for the batch C ABI.
package lightfin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	sbe "lightfin.example/sdk/lightfin_sbe"
)

// MaxBatch limits the number of commands in one in-flight window.
const MaxBatch = 1024
const attemptTimeout = 500 * time.Millisecond

type Client struct {
	mu      sync.Mutex
	nodes   []*net.UDPAddr
	current int
	socket  *net.UDPConn
	readID  uint64
}

func Dial(addresses []string) (*Client, error) {
	c := new(Client)
	for _, address := range addresses {
		addr, err := net.ResolveUDPAddr("udp", address)
		if err != nil {
			return nil, err
		}
		if addr.Port == 0 || addr.IP.IsUnspecified() {
			return nil, fmt.Errorf("invalid engine address %q", address)
		}
		c.nodes = append(c.nodes, addr)
	}
	if len(c.nodes) == 0 {
		return nil, errors.New("at least one engine address is required")
	}
	if err := c.connect(c.nodes[0]); err != nil {
		return nil, err
	}
	return c, nil
}
func (c *Client) connect(addr *net.UDPAddr) error {
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return err
	}
	if c.socket != nil {
		c.socket.Close()
	}
	c.socket = conn
	return nil
}
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.socket == nil {
		return nil
	}
	err := c.socket.Close()
	c.socket = nil
	return err
}

// RefusedError carries a protocol-level error distinct from a durable rejection.
type RefusedError struct {
	Sequence uint64
	Code     sbe.ProtocolErrorCode
}

func (e RefusedError) Error() string {
	return fmt.Sprintf("engine refused sequence %d: %s", e.Sequence, e.Code)
}

type identity interface {
	Message
	VenueId() uint32
	Sequence() uint64
}
type item struct {
	command, reply []byte
	kind           uint16
}

func requests(data []byte) (items []item, venue uint32, first uint64, err error) {
	for len(data) > 0 {
		f, rest, e := split(data)
		if e != nil {
			return nil, 0, 0, e
		}
		m, e := Decode(f)
		if e != nil {
			return nil, 0, 0, e
		}
		var id identity
		switch v := m.(type) {
		case *sbe.Place:
			id = v
		case *sbe.Cancel:
			id = v
		case *sbe.Deposit:
			id = v
		case *sbe.Withdraw:
			id = v
		case *sbe.ListMarket:
			id = v
		case *sbe.SetMarketStatus:
			id = v
		case *sbe.HealthRequest:
			id = v
		case *sbe.BalanceRequest:
			id = v
		default:
			return nil, 0, 0, errors.New("expected a request")
		}
		if len(items) == 0 {
			venue, first = id.VenueId(), id.Sequence()
		}
		if readRequest(id.SbeTemplateId()) {
			if len(items) != 0 || len(rest) != 0 {
				return nil, 0, 0, errors.New("send each unsequenced read separately")
			}
		} else if venue == 0 || id.Sequence() == 0 {
			return nil, 0, 0, errors.New("sequenced commands require a nonzero venue and sequence")
		}
		if id.VenueId() != venue || id.Sequence() != first+uint64(len(items)) {
			return nil, 0, 0, errors.New("batch must have consecutive sequences for one venue")
		}
		if !readRequest(id.SbeTemplateId()) && id.Sequence() == ^uint64(0) {
			return nil, 0, 0, errors.New("sequence space exhausted")
		}
		if len(items) == MaxBatch {
			return nil, 0, 0, fmt.Errorf("batch exceeds %d commands", MaxBatch)
		}
		items = append(items, item{command: f, kind: id.SbeTemplateId()})
		data = rest
	}
	if len(items) == 0 {
		return nil, 0, 0, errors.New("empty batch")
	}
	return items, venue, first, nil
}
func readRequest(k uint16) bool {
	return k == sbe.HealthRequestSbeTemplateID || k == sbe.BalanceRequestSbeTemplateID
}

// Exchange accepts one unsequenced read or a contiguous batch of already identified commands.
// The caller owns the durable input bytes. A failed call can have committed a prefix or the
// entire batch. Repeating the same bytes retrieves the original outcomes, within engine retention.
// Replies are in request order and remain owned by the caller across subsequent exchanges.
func (c *Client) Exchange(ctx context.Context, data []byte) ([][]byte, error) {
	items, venue, first, err := requests(data)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.socket == nil {
		return nil, net.ErrClosed
	}
	remaining := len(items)
	var packet [MaxDatagram + 1]byte
	var last error
	for attempt := 0; attempt < 6; attempt++ {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		deadline := time.Now().Add(attemptTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		if err = c.socket.SetDeadline(deadline); err != nil {
			return nil, err
		}
		last = c.send(items, packet[:MaxDatagram])
		var leader *net.UDPAddr
		retryHere := false
		for last == nil && remaining > 0 {
			n, e := c.socket.Read(packet[:])
			if e != nil {
				last = e
				break
			}
			if n > MaxDatagram {
				continue
			}
			for rest := packet[:n]; len(rest) > 0; {
				var frame []byte
				frame, rest, e = split(rest)
				if e != nil {
					break
				}
				m, e := Decode(frame)
				if e != nil {
					continue
				}
				id, ok := m.(identity)
				if !ok || id.VenueId() != venue || id.Sequence() < first {
					continue
				}
				index := id.Sequence() - first
				if index >= uint64(len(items)) || items[index].reply != nil {
					continue
				}
				switch v := m.(type) {
				case *sbe.NotLeader:
					leader = leaderAddr(v)
					last = errors.New("leader changed")
				case *sbe.NotApplied:
					if v.ExpectedSequence() < first {
						return nil, fmt.Errorf("engine expects sequence %d before this batch; replay the original outstanding commands", v.ExpectedSequence())
					}
					// Missing acknowledgements and holes are retried with their original bytes.
					continue
				case *sbe.ProtocolError:
					if v.Code() == sbe.ProtocolErrorCode_EngineUnavailable {
						last = RefusedError{Sequence: id.Sequence(), Code: v.Code()}
						retryHere = true
						break
					}
					return nil, RefusedError{Sequence: id.Sequence(), Code: v.Code()}
				default:
					if !matches(items[index].kind, m.SbeTemplateId()) {
						continue
					}
					items[index].reply = append([]byte(nil), frame...)
					remaining--
				}
				if last != nil {
					break
				}
			}
		}
		if remaining == 0 {
			out := make([][]byte, len(items))
			for i := range items {
				out[i] = items[i].reply
			}
			return out, nil
		}
		if attempt == 5 {
			break
		}
		if retryHere {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Millisecond):
				continue
			}
		}
		if leader == nil {
			c.current = (c.current + 1) % len(c.nodes)
			leader = c.nodes[c.current]
		}
		if e := c.connect(leader); e != nil {
			last = e
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("outcomes incomplete after retries: %w", last)
}

func matches(request, reply uint16) bool {
	switch request {
	case sbe.HealthRequestSbeTemplateID:
		return reply == sbe.HealthResponseSbeTemplateID
	case sbe.BalanceRequestSbeTemplateID:
		return reply == sbe.BalanceResponseSbeTemplateID
	case sbe.PlaceSbeTemplateID:
		return reply == sbe.CommittedPlacedSbeTemplateID || reply == sbe.CommittedRejectedSbeTemplateID
	case sbe.ListMarketSbeTemplateID, sbe.SetMarketStatusSbeTemplateID:
		return reply == sbe.CommittedMarketChangedSbeTemplateID || reply == sbe.CommittedRejectedSbeTemplateID
	case sbe.CancelSbeTemplateID:
		return reply == sbe.CommittedCancelledSbeTemplateID || reply == sbe.CommittedVenueCancelledSbeTemplateID || reply == sbe.CommittedRejectedSbeTemplateID
	default:
		return reply == sbe.CommittedFundedSbeTemplateID || reply == sbe.CommittedRejectedSbeTemplateID
	}
}
func (c *Client) send(items []item, buf []byte) error {
	n := 0
	for _, it := range items {
		if it.reply != nil {
			continue
		}
		if n+len(it.command) > len(buf) {
			if _, err := c.socket.Write(buf[:n]); err != nil {
				return err
			}
			n = 0
		}
		n += copy(buf[n:], it.command)
	}
	if n > 0 {
		_, err := c.socket.Write(buf[:n])
		return err
	}
	return nil
}
func leaderAddr(m *sbe.NotLeader) *net.UDPAddr {
	var ip net.IP
	switch m.AddressFamily() {
	case 4:
		ip = m.Address()[:4]
	case 6:
		ip = m.Address()
	default:
		return nil
	}
	return &net.UDPAddr{IP: append(net.IP(nil), ip...), Port: int(m.Port())}
}

func (c *Client) readBatch() *Batch {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readID++
	return NewBatch(0, c.readID)
}
func (c *Client) Health(ctx context.Context) (*sbe.HealthResponse, error) {
	b := c.readBatch()
	appendRequest(b, new(sbe.HealthRequest))
	v, err := c.Exchange(ctx, b.Bytes())
	if err != nil {
		return nil, err
	}
	m, err := Decode(v[0])
	if err != nil {
		return nil, err
	}
	return m.(*sbe.HealthResponse), nil
}
func (c *Client) Balance(ctx context.Context, account uint64, asset uint32) (*sbe.BalanceResponse, error) {
	b := c.readBatch()
	appendRequest(b, new(sbe.BalanceRequest)).SetAccountId(account).SetAssetId(asset)
	v, err := c.Exchange(ctx, b.Bytes())
	if err != nil {
		return nil, err
	}
	m, err := Decode(v[0])
	if err != nil {
		return nil, err
	}
	r := m.(*sbe.BalanceResponse)
	if r.AccountId() != account || r.AssetId() != asset {
		return nil, errors.New("balance response coordinates differ")
	}
	return r, nil
}

// Do decodes all ordered replies from one batch.
func (c *Client) Do(ctx context.Context, b *Batch) ([]Message, error) {
	replies, err := c.Exchange(ctx, b.Bytes())
	if err != nil {
		return nil, err
	}
	out := make([]Message, len(replies))
	for i, r := range replies {
		out[i], err = Decode(r)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ReplyCapacity gives an upper bound for concatenated successful replies to a batch.
func ReplyCapacity(data []byte) (int, error) {
	items, _, _, err := requests(data)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, it := range items {
		var size uint16
		switch it.kind {
		case sbe.PlaceSbeTemplateID:
			size = sbe.CommittedPlacedSbeBlockLength
		case sbe.CancelSbeTemplateID:
			size = sbe.CommittedCancelledSbeBlockLength
		case sbe.ListMarketSbeTemplateID, sbe.SetMarketStatusSbeTemplateID:
			size = sbe.CommittedMarketChangedSbeBlockLength
		case sbe.HealthRequestSbeTemplateID:
			size = sbe.HealthResponseSbeBlockLength
		case sbe.BalanceRequestSbeTemplateID:
			size = sbe.BalanceResponseSbeBlockLength
		default:
			size = sbe.CommittedFundedSbeBlockLength
		}
		total += BodyOffset + int(max(size, sbe.CommittedRejectedSbeBlockLength))
	}
	return total, nil
}
