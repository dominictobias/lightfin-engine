package lightfin

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	sbe "lightfin.example/sdk/lightfin_sbe"
)

func TestDerivativePerpetualOrdersAgainstEngine(t *testing.T) {
	binary := os.Getenv("LIGHTFIN_TEST_SERVER")
	if binary == "" {
		t.Skip("set LIGHTFIN_TEST_SERVER to the absolute path of a built lightfin binary")
	}
	feed, err := ListenPrivate("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	client := startDerivativeEngine(t, binary, feed.LocalAddr().String())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	next := map[uint32]uint64{7: 1, 8: 1, 9: 1}
	const unit = 100_000_000

	for _, market := range []struct {
		id               uint16
		symbol           string
		price, tick, lot uint64
		maker, close     sbe.Side
		worse            uint64
	}{
		{72, "BTC-USD-LINEAR", 24_950 * unit, unit / 20, unit, sbe.Side_Buy, sbe.Side_Sell, 24_950*unit - unit/20},
		{73, "BTC-USD-INVERSE", 25_000 * unit, unit / 2, 2 * unit, sbe.Side_Sell, sbe.Side_Buy, 25_000*unit + unit/2},
	} {
		t.Run(market.symbol, func(t *testing.T) {
			send := func(venue uint32, add func(*Batch), retry bool) Message {
				t.Helper()
				sequence := next[venue]
				next[venue]++
				batch := NewBatch(venue, sequence)
				add(batch)
				raw, err := client.Exchange(ctx, batch.Bytes())
				if err != nil || len(raw) != 1 {
					t.Fatalf("exchange %d/%d returned %d receipts: %v", venue, sequence, len(raw), err)
				}
				if retry {
					again, err := client.Exchange(ctx, batch.Bytes())
					if err != nil || len(again) != 1 || !bytes.Equal(again[0], raw[0]) {
						t.Fatalf("retry %d/%d changed the receipt: %v", venue, sequence, err)
					}
				}
				msg, err := Decode(raw[0])
				if err != nil {
					t.Fatal(err)
				}
				return msg
			}
			read := func() Event {
				t.Helper()
				if err := feed.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
					t.Fatal(err)
				}
				event, gap, err := feed.Read()
				if err != nil || gap != nil {
					t.Fatalf("private feed: gap %v, error %v", gap, err)
				}
				return event
			}

			listed := send(9, func(b *Batch) {
				if err := b.ListMarket(MarketDefinition{
					MarketID: market.id, Symbol: market.symbol, TickSize: market.tick, LotSize: market.lot,
					MinOrderSize: market.lot, MaxOrders: 64, MaxPriceLevels: 16,
				}); err != nil {
					t.Fatal(err)
				}
			}, false)
			if r, ok := listed.(*sbe.CommittedMarketChanged); !ok || r.MarketId() != market.id || r.Status() != sbe.MarketStatus_Active {
				t.Fatalf("expected active listing, got %v", listed)
			}
			base := uint64(market.id) * 10
			for i, price := range []uint64{market.price, market.worse} {
				maker := Order{
					OrderSequence: base + uint64(i), AccountID: 44, MarketID: market.id, Side: market.maker,
					OrderType: sbe.OrderType_Limit, TimeInForce: sbe.TimeInForce_GoodTilCancelled,
					Price: price, Quantity: 2 * market.lot,
				}
				msg := send(7, func(b *Batch) { b.Place(maker) }, false)
				if r, ok := msg.(*sbe.CommittedPlaced); !ok || r.Disposition() != sbe.Disposition_Resting || r.RestingQuantity() != maker.Quantity {
					t.Fatalf("expected resting maker, got %v", msg)
				}
				if event, ok := read().(*sbe.VenueOrderPlaced); !ok || event.OrderSequence() != maker.OrderSequence {
					t.Fatalf("missing maker event: %v", event)
				}
			}

			closeOrder := Order{
				OrderSequence: base + 2, AccountID: 55, MarketID: market.id, Side: market.close,
				OrderType: sbe.OrderType_Market, TimeInForce: sbe.TimeInForce_FillOrKill,
				Price: market.price, Quantity: 3 * market.lot,
			}
			for _, invalid := range []struct {
				price, quantity uint64
				reason          sbe.RejectionCode
			}{
				{market.price + 1, closeOrder.Quantity, sbe.RejectionCode_InvalidPrice},
				{market.price, closeOrder.Quantity + 1, sbe.RejectionCode_InvalidQuantity},
				{market.price, closeOrder.Quantity, sbe.RejectionCode_NotFillable},
			} {
				order := closeOrder
				order.Price, order.Quantity = invalid.price, invalid.quantity
				msg := send(8, func(b *Batch) { b.Place(order) }, false)
				if r, ok := msg.(*sbe.CommittedRejected); !ok || r.Reason() != invalid.reason {
					t.Fatalf("expected %v, got %v", invalid.reason, msg)
				}
				if event, ok := read().(*sbe.CommandRejected); !ok || event.Reason() != invalid.reason || event.EventCount() != 1 {
					t.Fatalf("missing rejection event: %v", event)
				}
			}

			closeOrder.OrderSequence++
			closeOrder.TimeInForce = sbe.TimeInForce_ImmediateOrCancel
			msg := send(8, func(b *Batch) { b.Place(closeOrder) }, true)
			reply, ok := msg.(*sbe.CommittedPlaced)
			if !ok || reply.Disposition() != sbe.Disposition_PartiallyFilledCancelled ||
				reply.FilledQuantity() != 2*market.lot || reply.RestingQuantity() != 0 {
				t.Fatalf("expected a protected partial IOC, got %v", msg)
			}
			execution, ok := read().(*sbe.VenueExecution)
			if !ok || execution.WalSequence() != reply.WalSequence() || execution.EventIndex() != 0 ||
				execution.FillIndex() != 0 || execution.EventCount() != 2 || execution.MarketId() != market.id ||
				execution.MakerVenueId() != 7 || execution.TakerVenueId() != 8 || execution.MakerOrderSequence() != base ||
				execution.TakerOrderSequence() != closeOrder.OrderSequence || execution.AggressorSide() != market.close ||
				execution.Price() != market.price || execution.Quantity() != reply.FilledQuantity() || execution.MakerRemainingQuantity() != 0 {
				t.Fatalf("unexpected execution: %v", execution)
			}
			outcome, ok := read().(*sbe.VenueOrderPlaced)
			if !ok || outcome.WalSequence() != reply.WalSequence() || outcome.EventIndex() != 1 ||
				outcome.EventCount() != 2 || outcome.Disposition() != reply.Disposition() ||
				outcome.FilledQuantity() != reply.FilledQuantity() || outcome.RestingQuantity() != 0 {
				t.Fatalf("unexpected placement outcome: %v", outcome)
			}
			// A wider protection price can fill against the untouched level.
			closeOrder.OrderSequence++
			closeOrder.TimeInForce = sbe.TimeInForce_FillOrKill
			closeOrder.Price, closeOrder.Quantity = market.worse, 2*market.lot
			msg = send(8, func(b *Batch) { b.Place(closeOrder) }, false)
			reply, ok = msg.(*sbe.CommittedPlaced)
			if !ok || reply.Disposition() != sbe.Disposition_Filled || reply.FilledQuantity() != closeOrder.Quantity || reply.RestingQuantity() != 0 {
				t.Fatalf("expected a fully filled FOK, got %v", msg)
			}
			execution, ok = read().(*sbe.VenueExecution)
			if !ok || execution.WalSequence() != reply.WalSequence() || execution.Price() != market.worse ||
				execution.MakerOrderSequence() != base+1 || execution.MakerRemainingQuantity() != 0 {
				t.Fatalf("unexpected wider FOK execution: %v", execution)
			}
			if outcome, ok := read().(*sbe.VenueOrderPlaced); !ok || outcome.WalSequence() != reply.WalSequence() || outcome.EventIndex() != 1 {
				t.Fatalf("missing FOK outcome: %v", outcome)
			}
		})
	}
}

func startDerivativeEngine(t *testing.T, binary, privateAddress string) *Client {
	t.Helper()
	dir := t.TempDir()
	config := "../../lightfin_engine/crates/transport/tests/derivatives.toml"
	logPath := filepath.Join(dir, "server.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	cmd := exec.Command(binary, "--config", config, "--data-dir", filepath.Join(dir, "wal"),
		"--bind", "127.0.0.1:0", "--private-data", privateAddress, "--checkpoint-secs", "0")
	cmd.Env = append(os.Environ(), "RUST_LOG=info", "NO_COLOR=1")
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	address := regexp.MustCompile(`command plane ready.*bound=(127\.0\.0\.1:[0-9]+)\s`)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		if match := address.FindSubmatch(data); match != nil {
			client, err := Dial([]string{string(match[1])})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { client.Close() })
			return client
		}
		if time.Now().After(deadline) {
			t.Fatalf("engine did not report its UDP address:\n%s", data)
		}
	}
}
