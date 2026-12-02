package lightfin

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	sbe "lightfin.example/sdk/lightfin_sbe"
)

func TestFeedReadsPackedEvents(t *testing.T) {
	feed, err := ListenMarket("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	if err := feed.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	sender, err := net.DialUDP("udp", nil, feed.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	frame := func(sequence uint64) []byte {
		event := new(sbe.OrderRested)
		data := make([]byte, BodyOffset+int(event.SbeBlockLength()))
		binary.LittleEndian.PutUint32(data, uint32(len(data)))
		event.WrapAndApplyHeader(data, PrefixSize, uint64(len(data)))
		event.SetStreamEpoch(1).SetPacketSequence(sequence).SetSide(sbe.Side_Buy)
		return data
	}
	if _, err := sender.Write(append(frame(1), frame(3)...)); err != nil {
		t.Fatal(err)
	}
	first, gap, err := feed.Read()
	if err != nil || gap != nil || first == nil || first.PacketSequence() != 1 {
		t.Fatalf("first event: %v, gap %v, error %v", first, gap, err)
	}
	raw, gap, err := feed.ReadFrame()
	if err != nil || gap == nil || *gap != (Gap{Expected: 2, Received: 3}) {
		t.Fatalf("second event: gap %v, error %v", gap, err)
	}
	if _, err := sender.Write(frame(4)); err != nil {
		t.Fatal(err)
	}
	third, gap, err := feed.Read()
	if err != nil || gap != nil || third == nil || third.PacketSequence() != 4 {
		t.Fatalf("third event: %v, gap %v, error %v", third, gap, err)
	}
	second, err := Decode(raw)
	event, ok := second.(Event)
	if err != nil || !ok || event.PacketSequence() != 3 || first.PacketSequence() != 1 {
		t.Fatalf("returned frames changed after another read: %v, %v, %v", first, second, err)
	}
}
