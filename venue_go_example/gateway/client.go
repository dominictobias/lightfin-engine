// Package gateway is a small venue-side client for a Lightfin engine: an
// order-entry Client on the trusted command plane, plus Feed listeners for the
// public market-data and private account streams.
//
// A gateway owns a stable client id assigned by the venue. Its command
// sequence begins at one and increases by one per durably applied command. If
// an acknowledgement is lost the gateway simply retransmits the same sequence;
// the engine recognises the duplicate and replays the original durable outcome,
// so every command is applied at most once.
package gateway

import (
	"errors"
	"fmt"
	"net"
	"time"

	"lightfin.example/venue/protocol"
)

// Client speaks the command plane to a Lightfin deployment. It is single
// threaded: issue one request at a time from one goroutine.
//
// Given several engine addresses (a replicated cluster), the client follows
// NotLeader redirects to the current leader and rotates to another node when
// one stops answering, so it keeps working across automatic failover without
// the caller tracking who leads.
type Client struct {
	addrs    []*net.UDPAddr
	current  int
	conn     *net.UDPConn
	clientID uint32
	seq      uint64 // next command sequence to use
	timeout  time.Duration
	retries  int
	buf      []byte
}

// Dial connects a client to one or more engine command addresses (host:port).
// A single address is the single-instance case; several are the nodes of a
// replicated cluster, tried in order and followed across failover.
func Dial(engineAddrs []string, clientID uint32) (*Client, error) {
	if clientID == 0 {
		return nil, fmt.Errorf("gateway: client id must be non-zero")
	}
	if len(engineAddrs) == 0 {
		return nil, fmt.Errorf("gateway: at least one engine address is required")
	}
	addrs := make([]*net.UDPAddr, 0, len(engineAddrs))
	for _, address := range engineAddrs {
		addr, err := net.ResolveUDPAddr("udp", address)
		if err != nil {
			return nil, err
		}
		addrs = append(addrs, addr)
	}
	c := &Client{
		addrs:    addrs,
		clientID: clientID,
		seq:      1,
		timeout:  500 * time.Millisecond,
		retries:  5,
		buf:      make([]byte, 256),
	}
	if err := c.dialIndex(0); err != nil {
		return nil, err
	}
	return c, nil
}

// dialIndex points the client's socket at the node at addrs[i].
func (c *Client) dialIndex(i int) error {
	conn, err := net.DialUDP("udp", nil, c.addrs[i])
	if err != nil {
		return err
	}
	if c.conn != nil {
		c.conn.Close()
	}
	c.conn = conn
	c.current = i
	return nil
}

// redirect points the client at the leader named in a NotLeader reply, or at
// the next known node when the leader address is unknown. A failed dial is
// swallowed: the caller retries and rotates again.
func (c *Client) redirect(leader *net.UDPAddr) {
	if leader != nil {
		if conn, err := net.DialUDP("udp", nil, leader); err == nil {
			if c.conn != nil {
				c.conn.Close()
			}
			c.conn = conn
			return
		}
	}
	c.rotate()
}

// rotate moves to the next known node - used when the current one stops
// answering (it may be down, or a follower whose leader is unknown).
func (c *Client) rotate() {
	_ = c.dialIndex((c.current + 1) % len(c.addrs))
}

// Close releases the client socket.
func (c *Client) Close() error { return c.conn.Close() }

// ClientID is the stable identity the engine sees for this gateway.
func (c *Client) ClientID() uint32 { return c.clientID }

// NextSequence is the sequence the next sequenced command will carry.
func (c *Client) NextSequence() uint64 { return c.seq }

// SetTimeout overrides the per-attempt retransmit timeout.
func (c *Client) SetTimeout(d time.Duration) { c.timeout = d }

// EngineRefused is a transport-level refusal returned by the engine. The
// command did not reach a durable outcome; the caller may retry.
type EngineRefused struct{ Code protocol.ProtocolErrorCode }

func (e EngineRefused) Error() string { return "engine refused command: " + e.Code.String() }

// Deposit credits an account with an asset amount.
func (c *Client) Deposit(account uint64, asset uint32, amount protocol.Uint128) (protocol.Committed, error) {
	f := protocol.Funding{AccountID: account, AssetID: asset, Amount: amount}
	return c.commit(func(seq uint64) []byte { return protocol.EncodeDeposit(c.clientID, seq, f) })
}

// Withdraw debits an account, subject to available balance.
func (c *Client) Withdraw(account uint64, asset uint32, amount protocol.Uint128) (protocol.Committed, error) {
	f := protocol.Funding{AccountID: account, AssetID: asset, Amount: amount}
	return c.commit(func(seq uint64) []byte { return protocol.EncodeWithdraw(c.clientID, seq, f) })
}

// Place submits an order. The returned Committed carries the durable outcome,
// which may itself be a Rejected result decided by the matching layer.
func (c *Client) Place(o protocol.PlaceOrder) (protocol.Committed, error) {
	return c.commit(func(seq uint64) []byte { return protocol.EncodePlace(c.clientID, seq, o) })
}

// Cancel removes a resting order owned by this client.
func (c *Client) Cancel(orderSequence, account uint64) (protocol.Committed, error) {
	cancel := protocol.CancelOrder{OrderSequence: orderSequence, AccountID: account}
	return c.commit(func(seq uint64) []byte { return protocol.EncodeCancel(c.clientID, seq, cancel) })
}

// commit drives one sequenced command to a durable acknowledgement, retransmitting
// on loss and realigning if the engine reports a different expected sequence.
func (c *Client) commit(encode func(seq uint64) []byte) (protocol.Committed, error) {
	seq := c.seq
	datagram := encode(seq)
	for attempt := 0; attempt <= c.retries; attempt++ {
		if _, err := c.conn.Write(datagram); err != nil {
			return protocol.Committed{}, err
		}
		resp, err := c.await(c.clientID, seq)
		if err != nil {
			if isTimeout(err) {
				// The ack may have been lost, or this node may be down or no
				// longer the leader. Try another node and resend the same
				// sequence; dedupe makes the retry safe.
				c.rotate()
				continue
			}
			return protocol.Committed{}, err
		}
		switch m := resp.(type) {
		case protocol.Committed:
			c.seq = seq + 1
			return m, nil
		case protocol.NotApplied:
			// A gap: an earlier command has not been applied, so the engine is
			// still expecting m.ExpectedSequence. Realign and resend there.
			if m.ExpectedSequence == seq {
				continue
			}
			seq = m.ExpectedSequence
			datagram = encode(seq)
			attempt = -1 // realignment is progress, not a failed attempt.
		case protocol.NotLeader:
			// This node does not lead; follow the redirect and resend the same
			// sequence. Dedupe replays the original outcome if it committed.
			c.redirect(m.Leader)
			attempt = -1 // rediscovery is progress, not a failed attempt.
		case protocol.ProtocolError:
			return protocol.Committed{}, EngineRefused{Code: m.Code}
		default:
			return protocol.Committed{}, fmt.Errorf("gateway: unexpected response %T", resp)
		}
	}
	return protocol.Committed{}, fmt.Errorf("gateway: no durable acknowledgement after %d attempts", c.retries+1)
}

// Health reads the engine's operational snapshot. It is unsequenced and carries
// the conventional zero identity.
func (c *Client) Health() (protocol.Health, error) {
	resp, err := c.exchangeUnsequenced(protocol.EncodeHealth(), 0, 0)
	if err != nil {
		return protocol.Health{}, err
	}
	health, ok := resp.(protocol.Health)
	if !ok {
		return protocol.Health{}, fmt.Errorf("gateway: unexpected response %T to health", resp)
	}
	return health, nil
}

// Balance reads a durable point-in-time balance. It is unsequenced; the client
// id and sequence used here only correlate the reply and never advance the
// command stream.
func (c *Client) Balance(account uint64, asset uint32) (protocol.Balance, error) {
	q := protocol.BalanceQuery{AccountID: account, AssetID: asset}
	// Sequence 0 keeps this correlation distinct from any sequenced command.
	resp, err := c.exchangeUnsequenced(protocol.EncodeBalance(c.clientID, 0, q), c.clientID, 0)
	if err != nil {
		return protocol.Balance{}, err
	}
	switch m := resp.(type) {
	case protocol.Balance:
		return m, nil
	case protocol.ProtocolError:
		return protocol.Balance{}, EngineRefused{Code: m.Code}
	default:
		return protocol.Balance{}, fmt.Errorf("gateway: unexpected response %T to balance", resp)
	}
}

func (c *Client) exchangeUnsequenced(datagram []byte, echoClientID uint32, echoSeq uint64) (protocol.Response, error) {
	for attempt := 0; attempt <= c.retries; attempt++ {
		if _, err := c.conn.Write(datagram); err != nil {
			return nil, err
		}
		resp, err := c.await(echoClientID, echoSeq)
		if err != nil {
			if isTimeout(err) {
				c.rotate()
				continue
			}
			return nil, err
		}
		// A leader-only read (balance) reached a non-leader: follow the
		// redirect. Health is answered everywhere and never lands here.
		if nl, ok := resp.(protocol.NotLeader); ok {
			c.redirect(nl.Leader)
			attempt = -1
			continue
		}
		return resp, nil
	}
	return nil, fmt.Errorf("gateway: no response after %d attempts", c.retries+1)
}

// await reads until a reply echoing (clientID, seq) arrives or the per-attempt
// deadline passes. Stale or malformed datagrams are discarded.
func (c *Client) await(clientID uint32, seq uint64) (protocol.Response, error) {
	if err := c.conn.SetReadDeadline(time.Now().Add(c.timeout)); err != nil {
		return nil, err
	}
	for {
		n, err := c.conn.Read(c.buf)
		if err != nil {
			return nil, err
		}
		frame, derr := protocol.DecodeResponse(c.buf[:n])
		if derr != nil {
			continue
		}
		if frame.ClientID != clientID || frame.Sequence != seq {
			continue
		}
		return frame.Response, nil
	}
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
