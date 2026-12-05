// Package lightfin provides a client for the Lightfin trusted UDP protocol.
package lightfin

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	sbe "lightfin.example/sdk/lightfin_sbe"
	"unicode/utf8"
)

const (
	PrefixSize  = 4
	BodyOffset  = PrefixSize + int(sbe.MessageHeaderEncodedLength)
	MaxDatagram = 1400
)

var errFrame = errors.New("invalid Lightfin SBE frame")

// Message is a generated SBE view. Its backing bytes must remain immutable while in use.
type Message interface {
	SbeTemplateId() uint16
	SbeBlockLength() uint16
}

func split(data []byte) (frame, rest []byte, err error) {
	if len(data) < BodyOffset {
		return nil, nil, errFrame
	}
	n := uint64(binary.LittleEndian.Uint32(data))
	if n < uint64(BodyOffset) || n > uint64(len(data)) {
		return nil, nil, errFrame
	}
	return data[:n], data[n:], nil
}

type decoder[T any] interface {
	Message
	WrapForDecode([]byte, uint64, uint64, uint64, uint64) T
}

func view[T decoder[T]](m T, h *sbe.MessageHeader, b []byte) (T, error) {
	if h.BlockLength() != m.SbeBlockLength() {
		return m, errFrame
	}
	m.WrapForDecode(b, uint64(BodyOffset), uint64(h.BlockLength()), uint64(h.Version()), uint64(len(b)))
	if !validFields(m) {
		return m, errFrame
	}
	return m, nil
}

// Decode checks the length and schema before binding generated accessors to one frame.
func Decode(b []byte) (Message, error) {
	_, rest, err := split(b)
	if err != nil || len(rest) != 0 {
		return nil, errFrame
	}
	var h sbe.MessageHeader
	h.Wrap(b, PrefixSize, 0, uint64(len(b)))
	if h.SchemaId() != sbe.MessageHeaderSbeSchemaID || h.Version() != sbe.MessageHeaderSbeSchemaVersion || int(h.BlockLength())+BodyOffset != len(b) {
		return nil, errFrame
	}
	switch h.TemplateId() {
	case sbe.PlaceSbeTemplateID:
		return view(new(sbe.Place), &h, b)
	case sbe.CancelSbeTemplateID:
		return view(new(sbe.Cancel), &h, b)
	case sbe.DepositSbeTemplateID:
		return view(new(sbe.Deposit), &h, b)
	case sbe.WithdrawSbeTemplateID:
		return view(new(sbe.Withdraw), &h, b)
	case sbe.HealthRequestSbeTemplateID:
		return view(new(sbe.HealthRequest), &h, b)
	case sbe.BalanceRequestSbeTemplateID:
		return view(new(sbe.BalanceRequest), &h, b)
	case sbe.ListMarketSbeTemplateID:
		return view(new(sbe.ListMarket), &h, b)
	case sbe.SetMarketStatusSbeTemplateID:
		return view(new(sbe.SetMarketStatus), &h, b)
	case sbe.CommittedPlacedSbeTemplateID:
		return view(new(sbe.CommittedPlaced), &h, b)
	case sbe.CommittedCancelledSbeTemplateID:
		return view(new(sbe.CommittedCancelled), &h, b)
	case sbe.CommittedFundedSbeTemplateID:
		return view(new(sbe.CommittedFunded), &h, b)
	case sbe.CommittedMarketChangedSbeTemplateID:
		return view(new(sbe.CommittedMarketChanged), &h, b)
	case sbe.CommittedRejectedSbeTemplateID:
		return view(new(sbe.CommittedRejected), &h, b)
	case sbe.NotAppliedSbeTemplateID:
		return view(new(sbe.NotApplied), &h, b)
	case sbe.NotLeaderSbeTemplateID:
		return view(new(sbe.NotLeader), &h, b)
	case sbe.HealthResponseSbeTemplateID:
		return view(new(sbe.HealthResponse), &h, b)
	case sbe.BalanceResponseSbeTemplateID:
		return view(new(sbe.BalanceResponse), &h, b)
	case sbe.ProtocolErrorSbeTemplateID:
		return view(new(sbe.ProtocolError), &h, b)
	case sbe.TradeSbeTemplateID:
		return view(new(sbe.Trade), &h, b)
	case sbe.OrderRestedSbeTemplateID:
		return view(new(sbe.OrderRested), &h, b)
	case sbe.OrderCancelledSbeTemplateID:
		return view(new(sbe.OrderCancelled), &h, b)
	case sbe.MarketListedSbeTemplateID:
		return view(new(sbe.MarketListed), &h, b)
	case sbe.MarketStatusChangedSbeTemplateID:
		return view(new(sbe.MarketStatusChanged), &h, b)
	case sbe.ReservedSbeTemplateID:
		return view(new(sbe.Reserved), &h, b)
	case sbe.ReleasedSbeTemplateID:
		return view(new(sbe.Released), &h, b)
	case sbe.FillSbeTemplateID:
		return view(new(sbe.Fill), &h, b)
	case sbe.FundingEventSbeTemplateID:
		return view(new(sbe.FundingEvent), &h, b)
	case sbe.CommandRejectedSbeTemplateID:
		return view(new(sbe.CommandRejected), &h, b)
	case sbe.VenueOrderCancelledSbeTemplateID:
		return view(new(sbe.VenueOrderCancelled), &h, b)
	case sbe.VenueOrderPlacedSbeTemplateID:
		return view(new(sbe.VenueOrderPlaced), &h, b)
	case sbe.VenueExecutionSbeTemplateID:
		return view(new(sbe.VenueExecution), &h, b)
	case sbe.CommittedVenueCancelledSbeTemplateID:
		return view(new(sbe.CommittedVenueCancelled), &h, b)
	}
	return nil, fmt.Errorf("%w: unknown template %d", errFrame, h.TemplateId())
}

type encoder[T any] interface {
	Message
	WrapAndApplyHeader([]byte, uint64, uint64) T
	SetVenueId(uint32) T
	SetSequence(uint64) T
}

func appendRequest[T encoder[T]](b *Batch, m T) T {
	size := BodyOffset + int(m.SbeBlockLength())
	start := len(b.data)
	b.data = append(b.data, make([]byte, size)...)
	buf := b.data[start:]
	binary.LittleEndian.PutUint32(buf, uint32(size))
	m.WrapAndApplyHeader(buf, PrefixSize, uint64(size)).SetVenueId(b.venue).SetSequence(b.next)
	b.next++
	return m
}

// Batch assigns successive command identities beginning with a venue-owned durable cursor.
// Retain Bytes until every result has been recorded. Reuse the exact batch after a timeout.
type Batch struct {
	venue uint32
	next  uint64
	data  []byte
}

func NewBatch(venue uint32, firstSequence uint64) *Batch {
	return &Batch{venue: venue, next: firstSequence}
}
func (b *Batch) Bytes() []byte { return b.data }

type Amount struct{ Lo, Hi uint64 }
type Order struct {
	OrderSequence, AccountID      uint64
	MarketID                      uint16
	Side                          sbe.Side
	OrderType                     sbe.OrderType
	TimeInForce                   sbe.TimeInForce
	PostOnly, SelfTradePrevention bool
	Price, Quantity               uint64
}

// MarketDefinition describes a live listing. Prices and quantities are scaled by 1e8.
type MarketDefinition struct {
	MarketID                                          uint16
	Clearing                                          sbe.ClearingMode
	Symbol, BaseAsset, QuoteAsset                     string
	BaseAssetID, QuoteAssetID                         uint32
	TickSize, LotSize, MinOrderSize, MaxOrderQuantity uint64
	MinPrice, MaxPrice                                uint64
	MaxOrders, MaxPriceLevels                         uint32
}

// ListMarket appends a listing command. An invalid wire name leaves the batch unchanged.
func (b *Batch) ListMarket(m MarketDefinition) error {
	var shape sbe.MarketDefinition
	if m.Clearing == 0 {
		m.Clearing = sbe.ClearingMode_Spot
	}
	if !validEnum(uint8(m.Clearing), sbe.LookupClearingMode) {
		return fmt.Errorf("%w: invalid clearing mode", errFrame)
	}
	if !validName(m.Symbol, shape.SymbolLength()) ||
		!validName(m.BaseAsset, shape.BaseSymbolLength()) ||
		!validName(m.QuoteAsset, shape.QuoteSymbolLength()) {
		return fmt.Errorf("%w: invalid market or asset name", errFrame)
	}
	d := appendRequest(b, new(sbe.ListMarket)).Definition()
	d.SetMarketId(m.MarketID).PutSymbol([]byte(m.Symbol)).SetBaseAssetId(m.BaseAssetID).
		PutBaseSymbol([]byte(m.BaseAsset)).SetQuoteAssetId(m.QuoteAssetID).PutQuoteSymbol([]byte(m.QuoteAsset)).
		SetTickSize(m.TickSize).SetLotSize(m.LotSize).SetMinOrderSize(m.MinOrderSize).
		SetMaxOrderQuantity(m.MaxOrderQuantity).SetMinPrice(m.MinPrice).SetMaxPrice(m.MaxPrice).
		SetMaxOrders(m.MaxOrders).SetMaxPriceLevels(m.MaxPriceLevels).SetClearing(m.Clearing)
	return nil
}

// SetMarketStatus requests pause, resume (active), or retirement.
func (b *Batch) SetMarketStatus(marketID uint16, status sbe.MarketStatus) error {
	if !validEnum(uint8(status), sbe.LookupMarketStatus) {
		return fmt.Errorf("%w: invalid market status", errFrame)
	}
	appendRequest(b, new(sbe.SetMarketStatus)).SetMarketId(marketID).SetStatus(status)
	return nil
}

func validName(name string, width int) bool {
	return len(name) <= width && utf8.ValidString(name) && bytes.IndexByte([]byte(name), 0) == -1
}

func validMarketDefinition(d *sbe.MarketDefinition) bool {
	if !validEnum(d.ClearingRaw(), sbe.LookupClearingMode) {
		return false
	}
	for _, field := range [][]byte{d.Symbol(), d.BaseSymbol(), d.QuoteSymbol()} {
		if !validName(string(bytes.TrimRight(field, "\x00")), len(field)) {
			return false
		}
	}
	return true
}

func flag(v bool) sbe.Boolean {
	if v {
		return sbe.Boolean_True
	}
	return sbe.Boolean_False
}
func (b *Batch) Place(o Order) {
	m := appendRequest(b, new(sbe.Place))
	m.SetOrderSequence(o.OrderSequence).SetAccountId(o.AccountID).SetMarketId(o.MarketID).
		SetSide(o.Side).SetOrderType(o.OrderType).SetTimeInForce(o.TimeInForce).
		SetPostOnly(flag(o.PostOnly)).SetSelfTradePrevention(flag(o.SelfTradePrevention)).SetPrice(o.Price).SetQuantity(o.Quantity)
}
func (b *Batch) Cancel(order, account uint64) {
	appendRequest(b, new(sbe.Cancel)).SetOrderSequence(order).SetAccountId(account)
}
func (b *Batch) Deposit(account uint64, asset uint32, amount Amount) {
	appendRequest(b, new(sbe.Deposit)).SetAccountId(account).SetAssetId(asset).Amount().SetLo(amount.Lo).SetHi(amount.Hi)
}
func (b *Batch) Withdraw(account uint64, asset uint32, amount Amount) {
	appendRequest(b, new(sbe.Withdraw)).SetAccountId(account).SetAssetId(asset).Amount().SetLo(amount.Lo).SetHi(amount.Hi)
}

// DecodeBatch returns generated views of complete length-prefixed SBE frames.
func DecodeBatch(data []byte) ([]Message, error) {
	var messages []Message
	for len(data) > 0 {
		f, rest, err := split(data)
		if err != nil {
			return nil, err
		}
		m, err := Decode(f)
		if err != nil {
			return nil, err
		}
		messages = append(messages, m)
		data = rest
	}
	return messages, nil
}

func validEnum[T ~uint8](value uint8, lookup func(uint8) (T, error)) bool {
	if value == 255 {
		return false
	}
	_, err := lookup(value)
	return err == nil
}

func validAddress(v *sbe.NotLeader) bool {
	switch v.AddressFamily() {
	case 0:
		return v.Port() == 0 && bytes.Equal(v.Address(), make([]byte, 16))
	case 4:
		return bytes.Equal(v.Address()[4:], make([]byte, 12))
	case 6:
		return true
	default:
		return false
	}
}
func validFields(m Message) bool {
	switch v := m.(type) {
	case *sbe.Place:
		return validEnum(v.SideRaw(), sbe.LookupSide) &&
			validEnum(v.OrderTypeRaw(), sbe.LookupOrderType) &&
			validEnum(v.TimeInForceRaw(), sbe.LookupTimeInForce) &&
			validEnum(v.PostOnlyRaw(), sbe.LookupBoolean) &&
			validEnum(v.SelfTradePreventionRaw(), sbe.LookupBoolean) &&
			v.Padding() == 0
	case *sbe.ListMarket:
		return validMarketDefinition(v.Definition())
	case *sbe.MarketListed:
		return validMarketDefinition(v.Definition())
	case *sbe.SetMarketStatus:
		return validEnum(v.StatusRaw(), sbe.LookupMarketStatus)
	case *sbe.CommittedMarketChanged:
		return validEnum(v.StatusRaw(), sbe.LookupMarketStatus)
	case *sbe.MarketStatusChanged:
		return validEnum(v.StatusRaw(), sbe.LookupMarketStatus)
	case *sbe.CommittedPlaced:
		return validEnum(v.DispositionRaw(), sbe.LookupDisposition)
	case *sbe.CommittedRejected:
		return validEnum(v.ReasonRaw(), sbe.LookupRejectionCode)
	case *sbe.NotLeader:
		return validAddress(v)
	case *sbe.HealthResponse:
		return validEnum(v.ReadyRaw(), sbe.LookupBoolean) &&
			validEnum(v.PoisonedRaw(), sbe.LookupBoolean) &&
			validEnum(v.IsLeaderRaw(), sbe.LookupBoolean)
	case *sbe.ProtocolError:
		return validEnum(v.CodeRaw(), sbe.LookupProtocolErrorCode)
	case *sbe.Trade:
		return validEnum(v.AggressorSideRaw(), sbe.LookupSide)
	case *sbe.OrderRested:
		return validEnum(v.SideRaw(), sbe.LookupSide)
	case *sbe.Reserved:
		return v.EventIndex() < v.EventCount()
	case *sbe.Released:
		return v.EventIndex() < v.EventCount()
	case *sbe.Fill:
		return validEnum(v.SideRaw(), sbe.LookupSide) &&
			validEnum(v.LiquidityRaw(), sbe.LookupLiquidityRole) &&
			v.EventIndex() < v.EventCount()
	case *sbe.VenueExecution:
		return validEnum(v.AggressorSideRaw(), sbe.LookupSide) &&
			v.EventIndex() < v.EventCount()
	case *sbe.VenueOrderPlaced:
		return validEnum(v.SideRaw(), sbe.LookupSide) &&
			validEnum(v.DispositionRaw(), sbe.LookupDisposition) &&
			v.EventIndex() < v.EventCount()
	case *sbe.VenueOrderCancelled:
		return v.EventIndex() < v.EventCount()
	case *sbe.CommandRejected:
		return validEnum(v.ReasonRaw(), sbe.LookupRejectionCode) &&
			v.EventIndex() < v.EventCount()
	case *sbe.FundingEvent:
		return validEnum(v.DirectionRaw(), sbe.LookupFundingDirection) &&
			v.EventIndex() < v.EventCount()
	default:
		return true
	}
}

// Commands binds an encoded batch to the supplied identity. This is used by the
// durable outbox when foreign callers build request bodies with their SBE generator.
func Commands(venue uint32, first uint64, template []byte) (*Batch, error) {
	b := NewBatch(venue, first)
	if err := b.AppendCommands(template); err != nil {
		return nil, err
	}
	return b, nil
}

// AppendCommands copies unsequenced command templates and assigns the batch's next identities.
// On error the batch retains its original contents.
func (b *Batch) AppendCommands(template []byte) error {
	data := append([]byte(nil), template...)
	seq := b.next
	for rest := data; len(rest) > 0; {
		frame, tail, err := split(rest)
		if err != nil {
			return err
		}
		msg, err := Decode(frame)
		if err != nil {
			return err
		}
		switch v := msg.(type) {
		case *sbe.Place:
			v.SetVenueId(b.venue).SetSequence(seq)
		case *sbe.Cancel:
			v.SetVenueId(b.venue).SetSequence(seq)
		case *sbe.Deposit:
			v.SetVenueId(b.venue).SetSequence(seq)
		case *sbe.Withdraw:
			v.SetVenueId(b.venue).SetSequence(seq)
		case *sbe.ListMarket:
			v.SetVenueId(b.venue).SetSequence(seq)
		case *sbe.SetMarketStatus:
			v.SetVenueId(b.venue).SetSequence(seq)
		default:
			return errors.New("expected a sequenced command template")
		}
		seq++
		rest = tail
	}
	b.data = append(b.data, data...)
	b.next = seq
	return nil
}
