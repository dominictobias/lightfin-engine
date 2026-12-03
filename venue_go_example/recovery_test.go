package main

import (
	"context"
	"encoding/binary"
	"net"
	"path/filepath"
	"slices"
	"testing"
	"time"

	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
)

type recoveryFixture struct {
	base      snapshot
	floor     uint64
	head      uint64
	records   map[uint64][]privateEvent
	snapshots int
	requests  []uint64
}

func (f *recoveryFixture) snapshot(context.Context) (snapshot, error) {
	f.snapshots++
	return f.base, nil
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

func TestSnapshotToLiveAcrossUDPLossEpochChangeAndExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "projection")
	store, err := openProjection(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	funding := func(epoch, packet, wal, amount uint64) *sbe.FundingEvent {
		m := initEvent(new(sbe.FundingEvent), epoch, packet, wal, 0, 1)
		m.SetAccountId(44).SetAssetId(1).SetDirection(sbe.FundingDirection_Deposit).Amount().SetLo(amount)
		return m
	}
	reserve := initEvent(new(sbe.Reserved), 1, 2, 8, 0, 2)
	reserve.SetAccountId(44).SetAssetId(1).Amount().SetLo(30)
	release := initEvent(new(sbe.Released), 1, 3, 8, 1, 2)
	release.SetAccountId(44).SetAssetId(1).Amount().SetLo(20)
	source := &recoveryFixture{
		base: snapshot{through: 5, rows: []balanceRow{row(44, 1, 100)}},
		head: 7,
		records: map[uint64][]privateEvent{
			7: {funding(1, 1, 7, 10)},
			8: {reserve, release},
			9: {funding(1, 4, 9, 2)},
		},
	}
	r := recovery{store: store, source: source}
	if err := r.start(ctx); err != nil {
		t.Fatal(err)
	}
	assertProjection(t, store, 7, 110, 0)
	if !slices.Equal(source.requests, []uint64{5, 6}) {
		t.Fatalf("expected replay to advance across empty WAL 6, got %v", source.requests)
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
		// Send real UDP frames through the SDK to exercise its continuity
		// checks before any event gets to the recovery consumer.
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
	deliver(source.records[7][0])
	deliver(reserve)
	assertProjection(t, store, 7, 110, 0) // A partial record is invisible.

	// Packet 3 (the release) is lost. Reliable replay includes it and the
	// original reserve, with no duplicate application of the first index.
	source.head = 9
	gap := deliver(source.records[9][0])
	if gap == nil || gap.Expected != 3 || gap.Received != 4 || gap.EpochChanged {
		t.Fatalf("unexpected UDP gap %+v", gap)
	}
	assertProjection(t, store, 9, 102, 10)

	source.head = 10
	source.records[10] = []privateEvent{funding(1, 5, 10, 1)}
	requests := len(source.requests)
	deliver(source.records[10][0])
	assertProjection(t, store, 10, 103, 10)
	if len(source.requests) != requests {
		t.Fatal("contiguous live record required replay after handoff")
	}

	// The first received frame in the new epoch starts inside a record.
	first := initEvent(new(sbe.Reserved), 2, 1, 11, 0, 2)
	first.SetAccountId(44).SetAssetId(1).Amount().SetLo(5)
	anchor := initEvent(new(sbe.Released), 2, 2, 11, 1, 2)
	anchor.SetAccountId(44).SetAssetId(1).Amount().SetLo(2)
	source.head = 11
	source.records[11] = []privateEvent{first, anchor}
	if gap := deliver(anchor); gap == nil || !gap.EpochChanged {
		t.Fatalf("expected new epoch, got %+v", gap)
	}
	assertProjection(t, store, 11, 100, 13)
	if source.snapshots != 1 {
		t.Fatal("retained cursor could have recovered the epoch change")
	}

	source.floor, source.head = 14, 15
	source.base = snapshot{through: 14} // The refreshed balance projection has no rows.
	source.records[15] = []privateEvent{funding(2, 5, 15, 3)}
	deliver(source.records[15][0])
	assertProjection(t, store, 15, 3, 0)
	if source.snapshots != 2 {
		t.Fatalf("expired cursor should refresh the snapshot once, got %d total snapshots", source.snapshots)
	}

	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openProjection(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.db.Close()
	restarted := recovery{store: reopened, source: source}
	if err := restarted.start(ctx); err != nil {
		t.Fatal(err)
	}
	assertProjection(t, reopened, 15, 3, 0)
	if source.snapshots != 2 {
		t.Fatal("restart should resume from the persisted cursor")
	}
}

func TestProjectionRollsBackWholeWALRecordAndCursor(t *testing.T) {
	store, err := openProjection(filepath.Join(t.TempDir(), "projection"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if err := store.replace(snapshot{through: 20, rows: []balanceRow{row(44, 1, 100)}}); err != nil {
		t.Fatal(err)
	}
	reserve := initEvent(new(sbe.Reserved), 1, 1, 21, 0, 2)
	reserve.SetAccountId(44).SetAssetId(1).Amount().SetLo(50)
	invalid := initEvent(new(sbe.Reserved), 1, 2, 21, 1, 2)
	invalid.SetAccountId(44).SetAssetId(1).Amount().SetLo(100)
	r := recovery{store: store, cursor: 20, anchored: true}
	if err := r.live(context.Background(), reserve, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.live(context.Background(), invalid, nil); err == nil {
		t.Fatal("expected the second event to fail")
	}
	assertProjection(t, store, 20, 100, 0)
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

func row(account uint64, asset uint32, available uint64) balanceRow {
	row := balanceRow{account: account, asset: asset}
	row.available.SetUint64(available)
	return row
}

func assertProjection(t *testing.T, store *projection, wantWAL, available, reserved uint64) {
	t.Helper()
	cursor, exists, err := store.cursor()
	if err != nil || !exists || cursor != wantWAL {
		t.Fatalf("cursor = %d, present %t, error %v, want %d", cursor, exists, err, wantWAL)
	}
	b, err := store.balance(44, 1)
	if err != nil || !b.available.IsUint64() || b.available.Uint64() != available ||
		!b.reserved.IsUint64() || b.reserved.Uint64() != reserved {
		t.Fatalf("balance = (%s, %s), error %v, want (%d, %d)", &b.available, &b.reserved, err, available, reserved)
	}
}
