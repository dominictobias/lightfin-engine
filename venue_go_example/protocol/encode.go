package protocol

// This file encodes the six command-plane requests. Each returns a single
// ready-to-send datagram whose length exactly matches the Rust decoder's
// expectation for that message kind.

// PlaceOrder submits a new order. The order id is (clientID, OrderSequence).
type PlaceOrder struct {
	OrderSequence       uint64
	AccountID           uint64
	MarketID            uint16
	Side                Side
	OrderType           OrderType
	TimeInForce         TimeInForce
	PostOnly            bool
	SelfTradePrevention bool
	// Price is the limit price, or a market order's mandatory protection price.
	Price    uint64
	Quantity uint64
}

// CancelOrder removes a resting order. The order id is (clientID, OrderSequence).
type CancelOrder struct {
	OrderSequence uint64
	AccountID     uint64
}

// Funding is a deposit or withdrawal of an asset for an account.
type Funding struct {
	AccountID uint64
	AssetID   uint32
	Amount    Uint128
}

// BalanceQuery is an unsequenced, point-in-time durable balance read.
type BalanceQuery struct {
	AccountID uint64
	AssetID   uint32
}

func flagByte(postOnly, selfTradePrevention bool) uint8 {
	var b uint8
	if postOnly {
		b |= 1
	}
	if selfTradePrevention {
		b |= 2
	}
	return b
}

// EncodePlace builds a PLACE datagram (40-byte payload).
func EncodePlace(clientID uint32, sequence uint64, o PlaceOrder) []byte {
	w := newWriter(kindPlace, 40, clientID, sequence)
	w.u64(o.OrderSequence)
	w.u64(o.AccountID)
	w.u16(o.MarketID)
	w.u8(uint8(o.Side))
	w.u8(uint8(o.OrderType))
	w.u8(uint8(o.TimeInForce))
	w.u8(flagByte(o.PostOnly, o.SelfTradePrevention))
	w.u16(0) // reserved
	w.u64(o.Price)
	w.u64(o.Quantity)
	return w.bytes()
}

// EncodeCancel builds a CANCEL datagram (16-byte payload).
func EncodeCancel(clientID uint32, sequence uint64, c CancelOrder) []byte {
	w := newWriter(kindCancel, 16, clientID, sequence)
	w.u64(c.OrderSequence)
	w.u64(c.AccountID)
	return w.bytes()
}

// EncodeDeposit builds a DEPOSIT datagram (32-byte payload).
func EncodeDeposit(clientID uint32, sequence uint64, f Funding) []byte {
	return encodeFunding(kindDeposit, clientID, sequence, f)
}

// EncodeWithdraw builds a WITHDRAW datagram (32-byte payload).
func EncodeWithdraw(clientID uint32, sequence uint64, f Funding) []byte {
	return encodeFunding(kindWithdraw, clientID, sequence, f)
}

func encodeFunding(kind uint16, clientID uint32, sequence uint64, f Funding) []byte {
	w := newWriter(kind, 32, clientID, sequence)
	w.u64(f.AccountID)
	w.u32(f.AssetID)
	w.u32(0) // reserved
	w.u128(f.Amount)
	return w.bytes()
}

// EncodeHealth builds an unsequenced HEALTH request (empty payload). The engine
// answers regardless of client id or sequence; convention sends both as zero.
func EncodeHealth() []byte {
	return newWriter(kindHealth, 0, 0, 0).bytes()
}

// EncodeBalance builds an unsequenced BALANCE request (16-byte payload). The
// clientID and sequence are echoed back untouched so a caller can correlate
// the reply; they do not advance the command sequence.
func EncodeBalance(clientID uint32, sequence uint64, q BalanceQuery) []byte {
	w := newWriter(kindBalance, 16, clientID, sequence)
	w.u64(q.AccountID)
	w.u32(q.AssetID)
	w.u32(0) // reserved
	return w.bytes()
}
