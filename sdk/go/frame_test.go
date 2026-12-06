package lightfin

import (
	"bytes"
	"encoding/hex"
	"os"
	"reflect"
	"strings"
	"testing"

	sbe "lightfin.example/sdk/lightfin_sbe"
)

func TestVenueVectors(t *testing.T) {
	data, err := os.ReadFile("../../lightfin_engine/schema/vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	var packed []byte
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	for _, line := range lines {
		name, code, _ := strings.Cut(line, " ")
		f, err := hex.DecodeString(code)
		if err != nil {
			t.Fatal(err)
		}
		m, err := Decode(f)
		if err != nil || reflect.TypeOf(m).Elem().Name() != name {
			t.Fatalf("%s: %T %v", name, m, err)
		}
		b := NewBatch(7, 42)
		switch v := m.(type) {
		case *sbe.Place:
			b.Place(Order{OrderSequence: 99, AccountID: 123, MarketID: 1, Side: sbe.Side_Sell, OrderType: sbe.OrderType_Limit, TimeInForce: sbe.TimeInForce_ImmediateOrCancel, SelfTradePrevention: true, Price: 10000000000, Quantity: 100000000})
		case *sbe.Cancel:
			b.Cancel(99, 123)
		case *sbe.Amend:
			b.Amend(Amendment{OrderSequence: 99, AccountID: 123, Price: 10_000_000_000,
				Quantity: 100_000_000, SelfTradePrevention: true})
			bound, err := Commands(9, 12, f)
			if err != nil {
				t.Fatal(err)
			}
			items, venue, first, err := requests(bound.Bytes())
			if err != nil || venue != 9 || first != 12 || len(items) != 1 ||
				!matches(items[0].kind, sbe.CommittedAmendedSbeTemplateID) {
				t.Fatalf("amendment routing: %d:%d %v", venue, first, err)
			}
			if size, err := ReplyCapacity(bound.Bytes()); err != nil ||
				size != BodyOffset+int(sbe.CommittedAmendedSbeBlockLength) {
				t.Fatalf("amendment reply capacity: %d %v", size, err)
			}
		case *sbe.HealthRequest:
			appendRequest(b, new(sbe.HealthRequest))
		case *sbe.ListMarket:
			if err := b.ListMarket(MarketDefinition{
				MarketID: 2, Symbol: "BTC-EUR",
				TickSize: 1_000_000, LotSize: 10_000,
				MinOrderSize: 10_000, MaxOrderQuantity: 3_000_000_000, MinPrice: 5_000_000,
				MaxPrice: 60_000_000, MaxOrders: 64, MaxPriceLevels: 16,
			}); err != nil {
				t.Fatal(err)
			}
		case *sbe.SetMarketStatus:
			if err := b.SetMarketStatus(2, sbe.MarketStatus_Paused); err != nil {
				t.Fatal(err)
			}
		case *sbe.CommittedVenueCancelled:
			if !matches(sbe.CancelSbeTemplateID, v.SbeTemplateId()) || v.CancelledQuantity() != 19 {
				t.Fatal("venue-cleared cancellation reply")
			}
		case *sbe.CommittedAmended:
			if v.PreviousQuantity() != 19 || v.FilledQuantity() != 5 || v.RestingQuantity() != 25 {
				t.Fatal("committed amendment quantities")
			}
		case *sbe.OrderAmended:
			if v.OrderSequence() != 99 || v.RestingQuantity() != 25 || v.PriorityRetained() != sbe.Boolean_False {
				t.Fatal("public amendment effect")
			}
		case *sbe.VenueOrderAmended:
			if v.CommandSequence() != 42 || v.AccountId() != 321 || v.EventCount() != 2 || v.EventIndex() != 1 {
				t.Fatal("private amendment effect")
			}
		case *sbe.VenueExecution:
			if v.FillIndex() != 0 || v.MakerAccountId() != 123 || v.TakerAccountId() != 321 || v.MakerRemainingQuantity() != 15 {
				t.Fatal("venue-cleared execution")
			}

		}
		if b.Bytes() != nil && !bytes.Equal(b.Bytes(), f) {
			t.Fatalf("%s encoder differs from published bytes", name)
		}
		if name == "ListMarket" || name == "SetMarketStatus" {
			bound, err := Commands(9, 12, f)
			if err != nil {
				t.Fatal(err)
			}
			items, venue, first, err := requests(bound.Bytes())
			if err != nil || venue != 9 || first != 12 || len(items) != 1 {
				t.Fatalf("%s failed to rebind to 9:12: %d:%d %v", name, venue, first, err)
			}
			if !matches(items[0].kind, sbe.CommittedMarketChangedSbeTemplateID) {
				t.Fatalf("%s rejected the lifecycle acknowledgement", name)
			}
		}
		for i := 0; i < len(f); i++ {
			if _, err := Decode(f[:i]); err == nil {
				t.Fatalf("%s accepted %d bytes", name, i)
			}
		}
		packed = append(packed, f...)
	}
	all, err := DecodeBatch(packed)
	if err != nil || len(all) != len(lines) {
		t.Fatalf("decoded %d frames: %v", len(all), err)
	}
}
func TestInvalidField(t *testing.T) {
	b := NewBatch(7, 1)
	b.Place(Order{Side: sbe.Side(8), OrderType: sbe.OrderType_Limit, TimeInForce: sbe.TimeInForce_GoodTilCancelled})
	if _, err := Decode(b.Bytes()); err == nil {
		t.Fatal("accepted unknown side")
	}
}
