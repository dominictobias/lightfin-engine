package main

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"path/filepath"
	"slices"
	"testing"
	"time"

	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
)

type recoveryFixture struct {
	floor    uint64
	head     uint64
	records  map[uint64][]privateEvent
	requests []uint64
}

func (f *recoveryFixture) replay(_ context.Context, after uint64) (replayPage, error) {
	f.requests = append(f.requests, after)
	if after < f.floor {
		return replayPage{}, errCursorExpired
	}
	page := replayPage{through: min(after+1, f.head), head: f.head}
	if page.through > after {
		page.events = f.records[page.through]
	}
	return page, nil
}

func TestVenueLedgerReplaysAcrossUDPLossEpochChangeAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "ledger")
	store, err := openProjection(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if err := store.initialize(); err != nil {
		t.Fatal(err)
	}
	resting := initEvent(new(sbe.VenueOrderPlaced), 1, 1, 7, 0, 1)
	resting.SetSide(sbe.Side_Sell).SetDisposition(sbe.Disposition_Resting).SetOrderVenueId(7).SetOrderSequence(10).SetRestingQuantity(scale / 1000)
	trade := demoExecution(1, 2, 8, 0, 2)
	placed := initEvent(new(sbe.VenueOrderPlaced), 1, 3, 8, 1, 2)
	placed.SetSide(sbe.Side_Buy).SetDisposition(sbe.Disposition_Filled).SetOrderVenueId(8).SetOrderSequence(20)
	source := &recoveryFixture{
		head: 7,
		records: map[uint64][]privateEvent{
			7: {resting},
			8: {trade, placed},
			9: {unrelatedRejection(1, 4, 9)},
		},
	}
	r := recovery{store: store, source: source}
	if err := r.start(ctx); err != nil {
		t.Fatal(err)
	}
	assertProjection(t, store, 7, scale-scale/1000, scale/1000)
	if !slices.Equal(source.requests, []uint64{0, 1, 2, 3, 4, 5, 6}) {
		t.Fatalf("expected replay to advance through empty records, got %v", source.requests)
	}

	feed, err := lf.ListenPrivate("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	if err := feed.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	sender, err := net.Dial("udp", feed.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	deliver := func(event privateEvent) *lf.Gap {
		t.Helper()
		data := event.(interface{ Buffer() []byte }).Buffer()
		if _, err := sender.Write(data); err != nil {
			t.Fatal(err)
		}
		incoming, gap, err := feed.Read()
		if err != nil {
			t.Fatal(err)
		}
		if err := r.live(ctx, incoming.(privateEvent), gap); err != nil {
			t.Fatal(err)
		}
		return gap
	}
	deliver(resting)
	deliver(trade)
	assertProjection(t, store, 7, scale-scale/1000, scale/1000)

	source.head = 9
	gap := deliver(source.records[9][0])
	if gap == nil || gap.Expected != 3 || gap.Received != 4 || gap.EpochChanged {
		t.Fatalf("unexpected UDP gap %+v", gap)
	}
	assertProjection(t, store, 9, scale-scale/1000, 0)
	assertBalance(t, store, 44, quoteAsset, 30*scale, 0)
	assertBalance(t, store, 55, quoteAsset, 970*scale, 0)
	assertBalance(t, store, 55, baseAsset, scale/1000, 0)

	source.head = 10
	source.records[10] = []privateEvent{unrelatedRejection(1, 5, 10)}
	requests := len(source.requests)
	deliver(source.records[10][0])
	assertProjection(t, store, 10, scale-scale/1000, 0)
	if len(source.requests) != requests {
		t.Fatal("contiguous live record required replay after handoff")
	}

	source.head = 11
	source.records[11] = []privateEvent{unrelatedRejection(2, 1, 11)}
	if gap := deliver(source.records[11][0]); gap == nil || !gap.EpochChanged {
		t.Fatalf("expected new epoch, got %+v", gap)
	}
	assertProjection(t, store, 11, scale-scale/1000, 0)

	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openProjection(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.db.Close()
	if err := reopened.initialize(); err != nil {
		t.Fatal(err)
	}
	restarted := recovery{store: reopened, source: source}
	if err := restarted.start(ctx); err != nil {
		t.Fatal(err)
	}
	assertProjection(t, reopened, 11, scale-scale/1000, 0)

	source.floor, source.head = 14, 15
	if err := restarted.catchUp(ctx, 0); !errors.Is(err, errCursorExpired) {
		t.Fatalf("expected expired cursor, got %v", err)
	}
	assertProjection(t, reopened, 11, scale-scale/1000, 0)
}

func TestVenueLedgerRollsBackWholeWALRecordAndCursor(t *testing.T) {
	store, err := openProjection(filepath.Join(t.TempDir(), "ledger"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if err := store.initialize(); err != nil {
		t.Fatal(err)
	}
	if err := store.advance(20); err != nil {
		t.Fatal(err)
	}
	r := recovery{store: store, cursor: 20, anchored: true}
	if err := r.live(context.Background(), demoExecution(1, 1, 21, 0, 2), nil); err != nil {
		t.Fatal(err)
	}
	if err := r.live(context.Background(), demoExecution(1, 2, 21, 1, 2), nil); err == nil {
		t.Fatal("expected a second execution to exceed the reservation")
	}
	assertProjection(t, store, 20, scale-scale/1000, scale/1000)
	assertBalance(t, store, 44, quoteAsset, 0, 0)
}

func demoExecution(epoch, packet, wal uint64, index, count uint32) *sbe.VenueExecution {
	m := initEvent(new(sbe.VenueExecution), epoch, packet, wal, index, count)
	return m.SetMarketId(1).SetMakerVenueId(7).SetMakerOrderSequence(10).SetMakerAccountId(44).
		SetTakerVenueId(8).SetTakerOrderSequence(20).SetTakerAccountId(55).SetAggressorSide(sbe.Side_Buy).
		SetPrice(30_000 * scale).SetQuantity(scale / 1000)
}

func unrelatedRejection(epoch, packet, wal uint64) *sbe.CommandRejected {
	return initEvent(new(sbe.CommandRejected), epoch, packet, wal, 0, 1).
		SetVenueId(99).SetReason(sbe.RejectionCode_UnknownMarket)
}

type eventEncoder[T any] interface {
	SbeBlockLength() uint16
	WrapAndApplyHeader([]byte, uint64, uint64) T
	SetStreamEpoch(uint64) T
	SetPacketSequence(uint64) T
	SetWalSequence(uint64) T
	SetEventIndex(uint32) T
	SetEventCount(uint32) T
}

func initEvent[T eventEncoder[T]](event T, epoch, packet, wal uint64, index, count uint32) T {
	data := make([]byte, lf.BodyOffset+int(event.SbeBlockLength()))
	binary.LittleEndian.PutUint32(data, uint32(len(data)))
	event.WrapAndApplyHeader(data, lf.PrefixSize, uint64(len(data)))
	event.SetStreamEpoch(epoch)
	event.SetPacketSequence(packet)
	event.SetWalSequence(wal)
	event.SetEventIndex(index)
	event.SetEventCount(count)
	return event
}

func assertProjection(t *testing.T, store *projection, wantWAL, available, reserved uint64) {
	t.Helper()
	cursor, exists, err := store.cursor()
	if err != nil || !exists || cursor != wantWAL {
		t.Fatalf("cursor = %d, present %t, error %v, want %d", cursor, exists, err, wantWAL)
	}
	assertBalance(t, store, 44, baseAsset, available, reserved)
}

func assertBalance(t *testing.T, store *projection, account uint64, asset uint32, available, reserved uint64) {
	t.Helper()
	b, err := store.balance(account, asset)
	if err != nil || !b.available.IsUint64() || b.available.Uint64() != available ||
		!b.reserved.IsUint64() || b.reserved.Uint64() != reserved {
		t.Fatalf("account %d asset %d balance = (%s, %s), error %v, want (%d, %d)", account, asset, &b.available, &b.reserved, err, available, reserved)
	}
}
