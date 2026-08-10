package protocol

import "net"

// This file decodes everything the engine emits: command-plane responses, the
// public market-data feed, and the private account feed. Each decoder mirrors
// the Rust encoder's exact layout and fails closed on any inconsistency.

// ---- Command-plane responses ------------------------------------------------

// Outcome is the business result carried by a Committed response.
type Outcome interface{ isOutcome() }

// Placed reports where a submitted order ended up.
type Placed struct {
	OrderSequence   uint64
	FilledQuantity  uint64
	RestingQuantity uint64
	Disposition     Disposition
}

// Cancelled reports a removed order and the collateral released back.
type Cancelled struct {
	OrderSequence  uint64
	ReleasedAmount Uint128
}

// Funded reports the available balance after a deposit or withdrawal.
type Funded struct {
	AvailableAfter Uint128
}

// Rejected reports why a command was refused at the matching layer.
type Rejected struct {
	Reason RejectionCode
	// Detail carries the unknown market id for UnknownMarket; zero otherwise.
	Detail uint16
}

func (Placed) isOutcome()    {}
func (Cancelled) isOutcome() {}
func (Funded) isOutcome()    {}
func (Rejected) isOutcome()  {}

// Response is one decoded reply on the command plane.
type Response interface{ isResponse() }

// Committed means the command's engine record is durable.
type Committed struct {
	WALSequence uint64
	Outcome     Outcome
}

// NotApplied means this command was not applied; resend from ExpectedSequence.
type NotApplied struct {
	ExpectedSequence uint64
}

// Health is the engine's operational snapshot.
type Health struct {
	Ready            bool
	Poisoned         bool
	IsLeader         bool
	PoisonedSequence uint64
	AppliedThrough   uint64
	CommittedThrough uint64
	DurableThrough   uint64
	WALWriteFailures uint64
	WALQueueRejects  uint64
	WALFlushes       uint64
	Term             uint64 // consensus term / feed stream epoch; 0 single-instance
	LeaderID         uint64 // node id of the current leader, or 0 if unknown
}

// NotLeader means this node does not lead the consensus group and will not
// serve order entry. Retry the same (client id, sequence) at Leader if known;
// dedupe makes the retry safe. Leader is nil when no leader is known yet.
type NotLeader struct {
	Term   uint64
	Leader *net.UDPAddr
}

// Balance is a durable point-in-time balance snapshot.
type Balance struct {
	WALSequence uint64
	AccountID   uint64
	AssetID     uint32
	Available   Uint128
	Reserved    Uint128
}

// ProtocolError is a transport-level refusal that never reached matching.
type ProtocolError struct {
	Code ProtocolErrorCode
}

func (Committed) isResponse()     {}
func (NotApplied) isResponse()    {}
func (NotLeader) isResponse()     {}
func (Health) isResponse()        {}
func (Balance) isResponse()       {}
func (ProtocolError) isResponse() {}

// ResponseFrame pairs the echoed command identity with the decoded response.
type ResponseFrame struct {
	ClientID uint32
	Sequence uint64
	Response Response
}

// DecodeResponse parses one command-plane reply datagram.
func DecodeResponse(buf []byte) (ResponseFrame, error) {
	h, err := decodeHeader(buf)
	if err != nil {
		return ResponseFrame{}, err
	}
	r := newReader(buf[HeaderLen:])
	var msg Response
	switch h.kind {
	case kindCommitted:
		walSequence := r.u64()
		outcome, err := decodeOutcome(r)
		if err != nil {
			return ResponseFrame{}, err
		}
		if r.err != nil || r.remaining() != 0 {
			return ResponseFrame{}, errBadLength
		}
		msg = Committed{WALSequence: walSequence, Outcome: outcome}
	case kindNotApplied:
		if h.payloadLen != 8 {
			return ResponseFrame{}, errBadLength
		}
		msg = NotApplied{ExpectedSequence: r.u64()}
	case kindNotLeader:
		if h.payloadLen != 8+addrLen {
			return ResponseFrame{}, errBadLength
		}
		term := r.u64()
		leader, err := decodeAddr(r)
		if err != nil {
			return ResponseFrame{}, err
		}
		msg = NotLeader{Term: term, Leader: leader}
	case kindHealthResp:
		if h.payloadLen != 80 {
			return ResponseFrame{}, errBadLength
		}
		ready := decodeBool(r.u8())
		poisoned := decodeBool(r.u8())
		isLeader := decodeBool(r.u8())
		r.take(5) // reserved
		msg = Health{
			Ready: ready, Poisoned: poisoned, IsLeader: isLeader,
			PoisonedSequence: r.u64(),
			AppliedThrough:   r.u64(),
			CommittedThrough: r.u64(),
			DurableThrough:   r.u64(),
			WALWriteFailures: r.u64(),
			WALQueueRejects:  r.u64(),
			WALFlushes:       r.u64(),
			Term:             r.u64(),
			LeaderID:         r.u64(),
		}
	case kindBalanceResp:
		if h.payloadLen != 56 {
			return ResponseFrame{}, errBadLength
		}
		walSequence := r.u64()
		accountID := r.u64()
		assetID := r.u32()
		r.take(4) // reserved
		msg = Balance{
			WALSequence: walSequence, AccountID: accountID, AssetID: assetID,
			Available: r.u128(), Reserved: r.u128(),
		}
	case kindProtocolError:
		if h.payloadLen != 1 {
			return ResponseFrame{}, errBadLength
		}
		msg = ProtocolError{Code: ProtocolErrorCode(r.u8())}
	default:
		return ResponseFrame{}, errBadKind
	}
	if r.err != nil {
		return ResponseFrame{}, r.err
	}
	return ResponseFrame{ClientID: h.clientID, Sequence: h.sequence, Response: msg}, nil
}

func decodeOutcome(r *reader) (Outcome, error) {
	switch r.u8() {
	case 1:
		return Placed{
			OrderSequence:   r.u64(),
			FilledQuantity:  r.u64(),
			RestingQuantity: r.u64(),
			Disposition:     Disposition(r.u8()),
		}, nil
	case 2:
		return Cancelled{OrderSequence: r.u64(), ReleasedAmount: r.u128()}, nil
	case 3:
		return Funded{AvailableAfter: r.u128()}, nil
	case 4:
		return Rejected{Reason: RejectionCode(r.u8()), Detail: r.u16()}, nil
	default:
		return nil, errBadField
	}
}

func decodeBool(v uint8) bool { return v != 0 }

// addrLen is the fixed on-wire size of an optional socket address:
// present(1) + version(1) + port(2) + 16 address bytes.
const addrLen = 20

// decodeAddr mirrors the Rust `encode_addr`: IPv4 stores four octets
// left-aligned, IPv6 all sixteen; an absent leader is all zeros.
func decodeAddr(r *reader) (*net.UDPAddr, error) {
	present := r.u8()
	version := r.u8()
	port := r.u16()
	octets := r.take(16)
	switch present {
	case 0:
		return nil, nil
	case 1:
		var ip net.IP
		switch version {
		case 4:
			ip = net.IPv4(octets[0], octets[1], octets[2], octets[3])
		case 6:
			ip = make(net.IP, 16)
			copy(ip, octets)
		default:
			return nil, errBadField
		}
		return &net.UDPAddr{IP: ip, Port: int(port)}, nil
	default:
		return nil, errBadField
	}
}

// ---- Public market-data feed ------------------------------------------------

// MarketEvent is one public market change. It never carries account data.
type MarketEvent interface{ isMarketEvent() }

// Trade is one execution between a resting maker and an incoming taker.
type Trade struct {
	MarketID               uint16
	AggressorSide          Side
	MakerClientID          uint32
	MakerOrderSequence     uint64
	TakerClientID          uint32
	TakerOrderSequence     uint64
	Price                  uint64
	Quantity               uint64
	MakerRemainingQuantity uint64
	ExecutedAtMillis       uint64
}

// OrderRested announces a new resting order at the top of its price/time queue.
type OrderRested struct {
	MarketID      uint16
	Side          Side
	OrderClientID uint32
	OrderSequence uint64
	Price         uint64
	Quantity      uint64
}

// OrderCancelled announces removed resting quantity.
type OrderCancelled struct {
	MarketID          uint16
	OrderClientID     uint32
	OrderSequence     uint64
	CancelledQuantity uint64
}

func (Trade) isMarketEvent()          {}
func (OrderRested) isMarketEvent()    {}
func (OrderCancelled) isMarketEvent() {}

// EventFrame is one public feed datagram with its stream coordinates.
type EventFrame struct {
	// StreamEpoch changes whenever the publisher restarts; a consumer must
	// re-snapshot rather than compare packet sequences across epochs.
	StreamEpoch uint64
	// PacketSequence is contiguous within one epoch; gaps indicate drops.
	PacketSequence uint64
	WALSequence    uint64
	EventIndex     uint32
	Event          MarketEvent
}

// DecodeEvent parses one public market-data datagram.
func DecodeEvent(buf []byte) (EventFrame, error) {
	h, err := decodeHeader(buf)
	if err != nil {
		return EventFrame{}, err
	}
	if h.clientID != 0 || h.sequence != 0 || h.payloadLen < 28 {
		return EventFrame{}, errBadField
	}
	r := newReader(buf[HeaderLen:])
	frame := EventFrame{
		StreamEpoch:    r.u64(),
		PacketSequence: r.u64(),
		WALSequence:    r.u64(),
		EventIndex:     r.u32(),
	}
	switch h.kind {
	case kindTradeEvent:
		if h.payloadLen != 88 {
			return EventFrame{}, errBadLength
		}
		marketID := r.u16()
		side := Side(r.u8())
		r.take(1) // reserved
		frame.Event = Trade{
			MarketID: marketID, AggressorSide: side,
			MakerClientID:          r.u32(),
			MakerOrderSequence:     r.u64(),
			TakerClientID:          r.u32(),
			TakerOrderSequence:     r.u64(),
			Price:                  r.u64(),
			Quantity:               r.u64(),
			MakerRemainingQuantity: r.u64(),
			ExecutedAtMillis:       r.u64(),
		}
	case kindOrderRestedEvent:
		if h.payloadLen != 60 {
			return EventFrame{}, errBadLength
		}
		marketID := r.u16()
		side := Side(r.u8())
		r.take(1) // reserved
		frame.Event = OrderRested{
			MarketID: marketID, Side: side,
			OrderClientID: r.u32(), OrderSequence: r.u64(),
			Price: r.u64(), Quantity: r.u64(),
		}
	case kindOrderCancelledEvent:
		if h.payloadLen != 52 {
			return EventFrame{}, errBadLength
		}
		marketID := r.u16()
		r.take(2) // reserved
		frame.Event = OrderCancelled{
			MarketID: marketID, OrderClientID: r.u32(),
			OrderSequence: r.u64(), CancelledQuantity: r.u64(),
		}
	default:
		return EventFrame{}, errBadKind
	}
	if r.err != nil {
		return EventFrame{}, r.err
	}
	return frame, nil
}

// ---- Private account feed ---------------------------------------------------

// AccountEvent is one private, account-scoped effect of a durable record.
type AccountEvent interface{ isAccountEvent() }

// Reserved is collateral held for a new resting order.
type Reserved struct {
	AccountID     uint64
	OrderClientID uint32
	OrderSequence uint64
	ReservationID uint64
	AssetID       uint32
	Amount        Uint128
}

// Released is collateral returned when an order leaves the book.
type Released struct {
	AccountID     uint64
	OrderClientID uint32
	OrderSequence uint64
	ReservationID uint64
	AssetID       uint32
	Amount        Uint128
}

// Fill is one account's side of an execution: what it paid and what it received.
type Fill struct {
	AccountID                 uint64
	OrderClientID             uint32
	OrderSequence             uint64
	CounterpartyClientID      uint32
	CounterpartyOrderSequence uint64
	MarketID                  uint16
	Side                      Side
	Liquidity                 LiquidityRole
	DebitedAssetID            uint32
	CreditedAssetID           uint32
	DebitedAmount             Uint128
	CreditedAmount            Uint128
	Price                     uint64
	Quantity                  uint64
	ExecutedAtMillis          uint64
}

// FundingEvent is a deposit or withdrawal reflected on the private feed.
type FundingEvent struct {
	AccountID uint64
	AssetID   uint32
	Direction FundingDirection
	Amount    Uint128
}

func (Reserved) isAccountEvent()     {}
func (Released) isAccountEvent()     {}
func (Fill) isAccountEvent()         {}
func (FundingEvent) isAccountEvent() {}

// PrivateEventFrame is one private feed datagram with its stream coordinates.
type PrivateEventFrame struct {
	StreamEpoch    uint64
	PacketSequence uint64
	WALSequence    uint64
	EventIndex     uint32
	// EventCount is the total private events from this WAL record. A consumer
	// applies the account changes only once every index is present.
	EventCount uint32
	Event      AccountEvent
}

// DecodePrivateEvent parses one private account datagram.
func DecodePrivateEvent(buf []byte) (PrivateEventFrame, error) {
	h, err := decodeHeader(buf)
	if err != nil {
		return PrivateEventFrame{}, err
	}
	if h.clientID != 0 || h.sequence != 0 || h.payloadLen < 32 {
		return PrivateEventFrame{}, errBadField
	}
	r := newReader(buf[HeaderLen:])
	frame := PrivateEventFrame{
		StreamEpoch:    r.u64(),
		PacketSequence: r.u64(),
		WALSequence:    r.u64(),
		EventIndex:     r.u32(),
		EventCount:     r.u32(),
	}
	if frame.EventCount == 0 || frame.EventIndex >= frame.EventCount {
		return PrivateEventFrame{}, errBadField
	}
	switch h.kind {
	case kindAccountReservedEvent, kindAccountReleasedEvent:
		if h.payloadLen != 80 {
			return PrivateEventFrame{}, errBadLength
		}
		accountID := r.u64()
		orderClientID := r.u32()
		orderSequence := r.u64()
		reservationID := r.u64()
		assetID := r.u32()
		amount := r.u128()
		if h.kind == kindAccountReservedEvent {
			frame.Event = Reserved{
				AccountID: accountID, OrderClientID: orderClientID, OrderSequence: orderSequence,
				ReservationID: reservationID, AssetID: assetID, Amount: amount,
			}
		} else {
			frame.Event = Released{
				AccountID: accountID, OrderClientID: orderClientID, OrderSequence: orderSequence,
				ReservationID: reservationID, AssetID: assetID, Amount: amount,
			}
		}
	case kindAccountFillEvent:
		if h.payloadLen != 132 {
			return PrivateEventFrame{}, errBadLength
		}
		frame.Event = Fill{
			AccountID:                 r.u64(),
			OrderClientID:             r.u32(),
			OrderSequence:             r.u64(),
			CounterpartyClientID:      r.u32(),
			CounterpartyOrderSequence: r.u64(),
			MarketID:                  r.u16(),
			Side:                      Side(r.u8()),
			Liquidity:                 LiquidityRole(r.u8()),
			DebitedAssetID:            r.u32(),
			CreditedAssetID:           r.u32(),
			DebitedAmount:             r.u128(),
			CreditedAmount:            r.u128(),
			Price:                     r.u64(),
			Quantity:                  r.u64(),
			ExecutedAtMillis:          r.u64(),
		}
	case kindAccountFundingEvent:
		if h.payloadLen != 64 {
			return PrivateEventFrame{}, errBadLength
		}
		accountID := r.u64()
		assetID := r.u32()
		direction := FundingDirection(r.u8())
		r.take(3) // reserved
		frame.Event = FundingEvent{
			AccountID: accountID, AssetID: assetID, Direction: direction, Amount: r.u128(),
		}
	default:
		return PrivateEventFrame{}, errBadKind
	}
	if r.err != nil {
		return PrivateEventFrame{}, r.err
	}
	return frame, nil
}
