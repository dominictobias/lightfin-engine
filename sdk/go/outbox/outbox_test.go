package outbox_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"path/filepath"
	"testing"
	"time"

	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
	"lightfin.example/sdk/outbox"
)

func placed(seq uint64) []byte {
	data := make([]byte, lf.BodyOffset+int(sbe.CommittedPlacedSbeBlockLength))
	binary.LittleEndian.PutUint32(data, uint32(len(data)))
	var reply sbe.CommittedPlaced
	reply.WrapAndApplyHeader(data, lf.PrefixSize, uint64(len(data))).SetVenueId(7).SetSequence(seq).SetWalSequence(100 + seq)
	reply.SetOrderSequence(seq).SetRestingQuantity(100).SetDisposition(sbe.Disposition_Resting)
	return data
}

func TestRecoverExactBytesAndRecordOrderedResults(t *testing.T) {
	engine, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	client, err := lf.Dial([]string{engine.LocalAddr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	path := filepath.Join(t.TempDir(), "outbox")
	box, err := outbox.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	build := func(b *lf.Batch) {
		for _, account := range []uint64{55, 66} {
			b.Place(lf.Order{OrderSequence: account, AccountID: account, MarketID: 1,
				Side: sbe.Side_Buy, OrderType: sbe.OrderType_Limit,
				TimeInForce: sbe.TimeInForce_GoodTilCancelled, Price: 100, Quantity: 100})
		}
	}
	initial, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := box.Submit(initial, client, 7, "op", build); err == nil {
		t.Fatal("expected missing acknowledgement")
	}
	if err = box.Close(); err != nil {
		t.Fatal(err)
	}
	var packet [lf.MaxDatagram]byte
	engine.SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := engine.ReadFromUDP(packet[:])
	if err != nil {
		t.Fatal(err)
	}
	first := bytes.Clone(packet[:n])

	box, err = outbox.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err = box.Submit(ctx, client, 7, "different operation", build); err == nil {
		t.Fatal("overwrote outstanding batch")
	}
	if _, err = box.Submit(ctx, client, 7, "op", func(b *lf.Batch) { b.Cancel(99, 55) }); err == nil {
		t.Fatal("changed outstanding command bytes")
	}
	done := make(chan error, 1)
	go func() {
		n, addr, e := engine.ReadFromUDP(packet[:])
		if e == nil && !bytes.Equal(first, packet[:n]) {
			t.Error("recovery changed command bytes")
		}
		if e == nil {
			_, e = engine.WriteToUDP(bytes.Join([][]byte{placed(2), placed(2), placed(1)}, nil), addr)
		}
		done <- e
	}()
	key, results, err := box.Recover(ctx, client, 7)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if err != nil || key != "op" || len(results) != 2 {
		t.Fatalf("recover: %q %d %v", key, len(results), err)
	}
	for i, r := range results {
		if r.(*sbe.CommittedPlaced).Sequence() != uint64(i+1) {
			t.Fatal("replies out of order")
		}
	}
	// A fresh caller can retrieve the receipt after the engine is gone.
	engine.Close()
	if _, err = box.Submit(ctx, client, 7, "op", build); err != nil {
		t.Fatal(err)
	}
	if _, err = box.Submit(ctx, client, 7, "op", func(b *lf.Batch) { b.Cancel(99, 55) }); err == nil {
		t.Fatal("reused key for different bytes")
	}
	key, _, err = box.Recover(ctx, client, 7)
	if err != nil || key != "" {
		t.Fatalf("still pending: %q %v", key, err)
	}
}
