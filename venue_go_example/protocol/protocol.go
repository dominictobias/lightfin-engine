// Package protocol is a Go implementation of the fixed-layout wire protocol
// spoken between a trusted venue gateway and a Lightfin engine instance.
//
// It mirrors the Rust `lightfin-protocol` crate byte for byte:
//
//   - every field is little-endian and one message occupies one datagram;
//   - a 24-byte header carries the magic, version, message kind, payload
//     length, a stable client id, and the per-client command sequence;
//   - commands and responses flow on the trusted command plane, while public
//     market-data and private account events arrive on their own feeds.
//
// Encoding and decoding never fragment: the caller owns one datagram buffer.
package protocol

import (
	"encoding/binary"
	"fmt"
	"math/big"
)

// Framing constants shared by every message.
const (
	Version   = 1
	HeaderLen = 24
	// MaxDatagramLen bounds the largest command, response, or feed frame. Every
	// frame stays far below a normal Ethernet MTU.
	MaxDatagramLen = 192
)

// Magic prefixes every datagram: the ASCII bytes "LTFN".
var Magic = [4]byte{'L', 'T', 'F', 'N'}

// Message kinds. Requests and responses share the command plane; the 0x40xx
// and 0x50xx ranges are the public and private feeds respectively.
const (
	kindPlace    = 0x0001
	kindCancel   = 0x0002
	kindDeposit  = 0x0003
	kindWithdraw = 0x0004
	kindHealth   = 0x0005
	kindBalance  = 0x0006

	kindTradeEvent          = 0x4001
	kindOrderRestedEvent    = 0x4002
	kindOrderCancelledEvent = 0x4003

	kindAccountReservedEvent = 0x5001
	kindAccountReleasedEvent = 0x5002
	kindAccountFillEvent     = 0x5003
	kindAccountFundingEvent  = 0x5004

	kindCommitted     = 0x8001
	kindNotApplied    = 0x8002
	kindHealthResp    = 0x8003
	kindBalanceResp   = 0x8004
	kindNotLeader     = 0x8005
	kindProtocolError = 0x80ff
)

// Side is the direction of an order.
type Side uint8

const (
	Buy  Side = 1
	Sell Side = 2
)

func (s Side) String() string {
	switch s {
	case Buy:
		return "buy"
	case Sell:
		return "sell"
	default:
		return fmt.Sprintf("side(%d)", uint8(s))
	}
}

// OrderType selects market or limit matching.
type OrderType uint8

const (
	Market OrderType = 1
	Limit  OrderType = 2
)

// TimeInForce controls how long an order may live.
type TimeInForce uint8

const (
	GoodTilCancelled  TimeInForce = 1
	ImmediateOrCancel TimeInForce = 2
	FillOrKill        TimeInForce = 3
)

// Disposition is where a placed order ended up.
type Disposition uint8

const (
	DispFilled                  Disposition = 1
	DispResting                 Disposition = 2
	DispPartiallyFilledResting  Disposition = 3
	DispCancelled               Disposition = 4
	DispPartiallyFilledCanceled Disposition = 5
)

func (d Disposition) String() string {
	switch d {
	case DispFilled:
		return "filled"
	case DispResting:
		return "resting"
	case DispPartiallyFilledResting:
		return "partially-filled-resting"
	case DispCancelled:
		return "cancelled"
	case DispPartiallyFilledCanceled:
		return "partially-filled-cancelled"
	default:
		return fmt.Sprintf("disposition(%d)", uint8(d))
	}
}

// RejectionCode explains why a command was refused by the engine.
type RejectionCode uint8

const (
	RejectUnknownMarket       RejectionCode = 1
	RejectInvalidPrice        RejectionCode = 2
	RejectInvalidQuantity     RejectionCode = 3
	RejectBelowMinimumSize    RejectionCode = 4
	RejectAboveMaximumQty     RejectionCode = 5
	RejectOutsidePriceCollar  RejectionCode = 6
	RejectInsufficientFunds   RejectionCode = 7
	RejectDuplicateOrder      RejectionCode = 8
	RejectOrderNotFound       RejectionCode = 9
	RejectNotOrderOwner       RejectionCode = 10
	RejectOrderCapacity       RejectionCode = 11
	RejectPriceLevelCapacity  RejectionCode = 12
	RejectWouldTakeLiquidity  RejectionCode = 13
	RejectNotFillable         RejectionCode = 14
	RejectInvalidOrderOptions RejectionCode = 15
	RejectInvalidAmount       RejectionCode = 16
	RejectBalanceOverflow     RejectionCode = 17
)

func (r RejectionCode) String() string {
	names := map[RejectionCode]string{
		RejectUnknownMarket: "unknown-market", RejectInvalidPrice: "invalid-price",
		RejectInvalidQuantity: "invalid-quantity", RejectBelowMinimumSize: "below-minimum-size",
		RejectAboveMaximumQty: "above-maximum-quantity", RejectOutsidePriceCollar: "outside-price-collar",
		RejectInsufficientFunds: "insufficient-funds", RejectDuplicateOrder: "duplicate-order",
		RejectOrderNotFound: "order-not-found", RejectNotOrderOwner: "not-order-owner",
		RejectOrderCapacity: "order-capacity", RejectPriceLevelCapacity: "price-level-capacity",
		RejectWouldTakeLiquidity: "would-take-liquidity", RejectNotFillable: "not-fillable",
		RejectInvalidOrderOptions: "invalid-order-options", RejectInvalidAmount: "invalid-amount",
		RejectBalanceOverflow: "balance-overflow",
	}
	if name, ok := names[r]; ok {
		return name
	}
	return fmt.Sprintf("rejection(%d)", uint8(r))
}

// ProtocolErrorCode is a transport-level refusal that never reached matching.
type ProtocolErrorCode uint8

const (
	ProtoMalformed          ProtocolErrorCode = 1
	ProtoUnsupportedVersion ProtocolErrorCode = 2
	ProtoUnsupportedMessage ProtocolErrorCode = 3
	ProtoInvalidField       ProtocolErrorCode = 4
	ProtoEngineUnavailable  ProtocolErrorCode = 5
	ProtoOutcomeExpired     ProtocolErrorCode = 6
)

func (p ProtocolErrorCode) String() string {
	switch p {
	case ProtoMalformed:
		return "malformed"
	case ProtoUnsupportedVersion:
		return "unsupported-version"
	case ProtoUnsupportedMessage:
		return "unsupported-message"
	case ProtoInvalidField:
		return "invalid-field"
	case ProtoEngineUnavailable:
		return "engine-unavailable"
	case ProtoOutcomeExpired:
		return "outcome-expired"
	default:
		return fmt.Sprintf("protocol-error(%d)", uint8(p))
	}
}

// LiquidityRole marks whether an account made or took liquidity in a fill.
type LiquidityRole uint8

const (
	Maker LiquidityRole = 1
	Taker LiquidityRole = 2
)

func (l LiquidityRole) String() string {
	switch l {
	case Maker:
		return "maker"
	case Taker:
		return "taker"
	default:
		return fmt.Sprintf("liquidity(%d)", uint8(l))
	}
}

// FundingDirection distinguishes a deposit from a withdrawal on the feed.
type FundingDirection uint8

const (
	Deposit    FundingDirection = 1
	Withdrawal FundingDirection = 2
)

func (f FundingDirection) String() string {
	switch f {
	case Deposit:
		return "deposit"
	case Withdrawal:
		return "withdrawal"
	default:
		return fmt.Sprintf("funding-direction(%d)", uint8(f))
	}
}

// Uint128 is a 128-bit unsigned amount, stored little-endian on the wire. The
// engine works in 1e8 fixed point, so balances can exceed 64 bits.
type Uint128 struct {
	Lo uint64
	Hi uint64
}

// FromUint64 lifts a 64-bit value into a Uint128.
func FromUint64(v uint64) Uint128 { return Uint128{Lo: v} }

// Big returns the amount as an arbitrary-precision integer.
func (u Uint128) Big() *big.Int {
	hi := new(big.Int).SetUint64(u.Hi)
	hi.Lsh(hi, 64)
	return hi.Or(hi, new(big.Int).SetUint64(u.Lo))
}

func (u Uint128) String() string { return u.Big().String() }

// Errors returned by the decoders.
var (
	errBufferTooSmall = fmt.Errorf("protocol: buffer too small")
	errBadMagic       = fmt.Errorf("protocol: bad magic")
	errBadVersion     = fmt.Errorf("protocol: unsupported version")
	errBadFlags       = fmt.Errorf("protocol: non-zero header flags")
	errBadLength      = fmt.Errorf("protocol: payload length mismatch")
	errBadField       = fmt.Errorf("protocol: invalid field value")
	errBadKind        = fmt.Errorf("protocol: unsupported message kind")
)

// header is the decoded 24-byte frame prefix.
type header struct {
	kind       uint16
	payloadLen int
	clientID   uint32
	sequence   uint64
}

func decodeHeader(buf []byte) (header, error) {
	if len(buf) < HeaderLen {
		return header{}, errBufferTooSmall
	}
	if buf[0] != Magic[0] || buf[1] != Magic[1] || buf[2] != Magic[2] || buf[3] != Magic[3] {
		return header{}, errBadMagic
	}
	if binary.LittleEndian.Uint16(buf[4:6]) != Version {
		return header{}, errBadVersion
	}
	if binary.LittleEndian.Uint16(buf[10:12]) != 0 {
		return header{}, errBadFlags
	}
	h := header{
		kind:       binary.LittleEndian.Uint16(buf[6:8]),
		payloadLen: int(binary.LittleEndian.Uint16(buf[8:10])),
		clientID:   binary.LittleEndian.Uint32(buf[12:16]),
		sequence:   binary.LittleEndian.Uint64(buf[16:24]),
	}
	if len(buf) != HeaderLen+h.payloadLen {
		return header{}, errBadLength
	}
	return h, nil
}

// writer lays out a datagram at a running offset. Its methods panic on
// overflow because every message length is fixed and known at encode time.
type writer struct {
	buf []byte
	off int
}

func newWriter(kind uint16, payloadLen int, clientID uint32, sequence uint64) *writer {
	w := &writer{buf: make([]byte, HeaderLen+payloadLen)}
	copy(w.buf[0:4], Magic[:])
	binary.LittleEndian.PutUint16(w.buf[4:6], Version)
	binary.LittleEndian.PutUint16(w.buf[6:8], kind)
	binary.LittleEndian.PutUint16(w.buf[8:10], uint16(payloadLen))
	// bytes 10:12 (flags) and the rest stay zero until written.
	binary.LittleEndian.PutUint32(w.buf[12:16], clientID)
	binary.LittleEndian.PutUint64(w.buf[16:24], sequence)
	w.off = HeaderLen
	return w
}

func (w *writer) u8(v uint8)   { w.buf[w.off] = v; w.off++ }
func (w *writer) u16(v uint16) { binary.LittleEndian.PutUint16(w.buf[w.off:], v); w.off += 2 }
func (w *writer) u32(v uint32) { binary.LittleEndian.PutUint32(w.buf[w.off:], v); w.off += 4 }
func (w *writer) u64(v uint64) { binary.LittleEndian.PutUint64(w.buf[w.off:], v); w.off += 8 }
func (w *writer) u128(v Uint128) {
	binary.LittleEndian.PutUint64(w.buf[w.off:], v.Lo)
	binary.LittleEndian.PutUint64(w.buf[w.off+8:], v.Hi)
	w.off += 16
}
func (w *writer) zeros(n int) { w.off += n } // buffer is already zero-filled

func (w *writer) bytes() []byte { return w.buf }

// reader walks a decoded payload. It returns an error on any short read so a
// truncated or malformed datagram fails closed rather than reading garbage.
type reader struct {
	buf []byte
	off int
	err error
}

func newReader(payload []byte) *reader { return &reader{buf: payload} }

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return make([]byte, n)
	}
	if r.off+n > len(r.buf) {
		r.err = errBadLength
		return make([]byte, n)
	}
	out := r.buf[r.off : r.off+n]
	r.off += n
	return out
}

func (r *reader) u8() uint8   { return r.take(1)[0] }
func (r *reader) u16() uint16 { return binary.LittleEndian.Uint16(r.take(2)) }
func (r *reader) u32() uint32 { return binary.LittleEndian.Uint32(r.take(4)) }
func (r *reader) u64() uint64 { return binary.LittleEndian.Uint64(r.take(8)) }
func (r *reader) u128() Uint128 {
	b := r.take(16)
	return Uint128{Lo: binary.LittleEndian.Uint64(b[0:8]), Hi: binary.LittleEndian.Uint64(b[8:16])}
}

// remaining reports the unconsumed payload length.
func (r *reader) remaining() int { return len(r.buf) - r.off }
