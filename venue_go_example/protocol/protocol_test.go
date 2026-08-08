package protocol

import (
	"encoding/binary"
	"math/big"
	"testing"
)

// A PLACE command is exactly one 64-byte cache line: a 24-byte header plus a
// 40-byte payload. The Rust crate asserts the same total.
func TestPlaceIsOneCacheLine(t *testing.T) {
	buf := EncodePlace(7, 42, PlaceOrder{
		OrderSequence: 10, AccountID: 44, MarketID: 1,
		Side: Sell, OrderType: Limit, TimeInForce: GoodTilCancelled,
		PostOnly: true, Price: 30_000 * 100_000_000, Quantity: 100_000,
	})
	if len(buf) != 64 {
		t.Fatalf("place datagram length = %d, want 64", len(buf))
	}
	if string(buf[0:4]) != "LTFN" {
		t.Fatalf("magic = %q, want LTFN", buf[0:4])
	}
	if got := binary.LittleEndian.Uint16(buf[4:6]); got != Version {
		t.Fatalf("version = %d, want %d", got, Version)
	}
	if got := binary.LittleEndian.Uint16(buf[6:8]); got != kindPlace {
		t.Fatalf("kind = %#x, want %#x", got, kindPlace)
	}
	if got := binary.LittleEndian.Uint16(buf[8:10]); got != 40 {
		t.Fatalf("payload length = %d, want 40", got)
	}
	if got := binary.LittleEndian.Uint32(buf[12:16]); got != 7 {
		t.Fatalf("client id = %d, want 7", got)
	}
	// The options flag byte packs post_only (bit0) and self-trade (bit1).
	if buf[24+8+8+2+3] != 0b01 {
		t.Fatalf("options flag = %#b, want 0b01", buf[24+8+8+2+3])
	}
}

func TestRequestPayloadLengths(t *testing.T) {
	cases := []struct {
		name string
		buf  []byte
		want int
	}{
		{"deposit", EncodeDeposit(1, 1, Funding{AccountID: 1, AssetID: 1, Amount: FromUint64(5)}), 32},
		{"withdraw", EncodeWithdraw(1, 1, Funding{AccountID: 1, AssetID: 1, Amount: FromUint64(5)}), 32},
		{"cancel", EncodeCancel(1, 1, CancelOrder{OrderSequence: 1, AccountID: 1}), 16},
		{"health", EncodeHealth(), 0},
		{"balance", EncodeBalance(1, 1, BalanceQuery{AccountID: 1, AssetID: 1}), 16},
	}
	for _, c := range cases {
		if got := len(c.buf) - HeaderLen; got != c.want {
			t.Errorf("%s payload length = %d, want %d", c.name, got, c.want)
		}
	}
}

// Building a COMMITTED/Funded frame by hand and decoding it exercises the
// response reader without needing a live engine.
func TestDecodeCommittedFunded(t *testing.T) {
	w := newWriter(kindCommitted, 8+17, 7, 42)
	w.u64(99) // wal sequence
	w.u8(3)   // Funded tag
	w.u128(FromUint64(125))
	frame, err := DecodeResponse(w.bytes())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if frame.ClientID != 7 || frame.Sequence != 42 {
		t.Fatalf("identity = (%d,%d), want (7,42)", frame.ClientID, frame.Sequence)
	}
	committed, ok := frame.Response.(Committed)
	if !ok {
		t.Fatalf("response type = %T, want Committed", frame.Response)
	}
	funded, ok := committed.Outcome.(Funded)
	if !ok {
		t.Fatalf("outcome type = %T, want Funded", committed.Outcome)
	}
	if funded.AvailableAfter.Lo != 125 || committed.WALSequence != 99 {
		t.Fatalf("funded = %+v wal = %d", funded, committed.WALSequence)
	}
}

func TestDecodeRejectsBadMagic(t *testing.T) {
	buf := EncodeHealth()
	buf[0] ^= 0xff
	if _, err := DecodeResponse(buf); err == nil {
		t.Fatal("expected an error decoding a corrupt magic")
	}
}

func TestUint128RoundTrip(t *testing.T) {
	w := newWriter(0, 16, 0, 0)
	value := Uint128{Lo: 0xdead_beef_0000_0001, Hi: 0x0000_0000_0000_00ff}
	w.u128(value)
	r := newReader(w.bytes()[HeaderLen:])
	if got := r.u128(); got != value {
		t.Fatalf("round trip = %+v, want %+v", got, value)
	}
	// Big() must equal Hi<<64 | Lo, computed independently.
	want := new(big.Int).SetUint64(value.Hi)
	want.Lsh(want, 64)
	want.Or(want, new(big.Int).SetUint64(value.Lo))
	if value.Big().Cmp(want) != 0 {
		t.Fatalf("Big() = %s, want %s", value.Big(), want)
	}
}
