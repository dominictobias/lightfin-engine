// Build with go build -buildmode=c-shared -o liblightfin.so ./cmd/lightfin-client.
package main

/*
#include <stdint.h>
#include <stddef.h>
*/
import "C"
import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	bolt "go.etcd.io/bbolt"
	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
	"lightfin.example/sdk/outbox"
)

// Handle lookup and close may race. A looked-up Go reference remains live through Exchange.
var handles sync.Map
var serial atomic.Uintptr

func register(v io.Closer, out *C.uintptr_t) {
	h := serial.Add(1)
	handles.Store(h, v)
	*out = C.uintptr_t(h)
}
func lookup[T any](h C.uintptr_t) (T, bool) {
	v, _ := handles.Load(uintptr(h))
	typed, ok := v.(T)
	return typed, ok
}

func report(dst *C.char, cap C.size_t, err error) C.int {
	if dst != nil && cap > 0 && uint64(cap) <= uint64(^uint(0)>>1) {
		buf := unsafe.Slice((*byte)(unsafe.Pointer(dst)), int(cap))
		n := copy(buf[:len(buf)-1], err.Error())
		buf[n] = 0
	}
	return -1
}

//export lf_open
func lf_open(addresses *C.char, out *C.uintptr_t, msg *C.char, cap C.size_t) C.int {
	if addresses == nil || out == nil {
		return report(msg, cap, fmt.Errorf("expected addresses and output handle"))
	}
	c, err := lf.Dial(strings.Split(C.GoString(addresses), ","))
	if err != nil {
		return report(msg, cap, err)
	}
	register(c, out)
	return 0
}

//export lf_close
func lf_close(handle C.uintptr_t) {
	if v, ok := handles.LoadAndDelete(uintptr(handle)); ok {
		v.(io.Closer).Close()
	}
}

//export lf_outbox_open
func lf_outbox_open(path *C.char, out *C.uintptr_t, msg *C.char, cap C.size_t) C.int {
	if path == nil || out == nil {
		return report(msg, cap, fmt.Errorf("expected command log path and output handle"))
	}
	box, err := outbox.Open(C.GoString(path))
	if err != nil {
		return report(msg, cap, err)
	}
	register(box, out)
	return 0
}

//export lf_feed_open
func lf_feed_open(addr *C.char, accountFeed C.int, out *C.uintptr_t, msg *C.char, cap C.size_t) C.int {
	if addr == nil || out == nil || (accountFeed != 0 && accountFeed != 1) {
		return report(msg, cap, fmt.Errorf("invalid feed arguments"))
	}
	listen := lf.ListenMarket
	if accountFeed == 1 {
		listen = lf.ListenPrivate
	}
	f, err := listen(C.GoString(addr))
	if err != nil {
		return report(msg, cap, err)
	}
	register(f, out)
	return 0
}

//export lf_feed_read
func lf_feed_read(handle C.uintptr_t, output *C.uint8_t, capacity C.size_t, written *C.size_t, gap *C.int, msg *C.char, msgCap C.size_t) C.int {
	f, ok := lookup[*lf.Feed](handle)
	if !ok || written == nil || gap == nil {
		return report(msg, msgCap, fmt.Errorf("invalid feed read arguments"))
	}
	if capacity < lf.MaxDatagram {
		*written = lf.MaxDatagram
		return 1
	}
	if output == nil {
		return report(msg, msgCap, fmt.Errorf("missing feed output buffer"))
	}
	frame, g, err := f.ReadFrame()
	if err != nil {
		return report(msg, msgCap, err)
	}
	copy(unsafe.Slice((*byte)(unsafe.Pointer(output)), lf.MaxDatagram), frame)
	*written = C.size_t(len(frame))
	*gap = 0
	if g != nil {
		*gap = 1
		if g.EpochChanged {
			*gap = 2
		}
	}
	return 0
}

//export lf_exchange
func lf_exchange(handle C.uintptr_t, input *C.uint8_t, size C.size_t, output *C.uint8_t, capacity C.size_t, written *C.size_t, timeoutMS C.uint32_t, msg *C.char, msgCap C.size_t) C.int {
	return exchange(handle, nil, 0, "", input, size, output, capacity, written, timeoutMS, msg, msgCap)
}

//export lf_submit
func lf_submit(handle, boxHandle C.uintptr_t, venue C.uint32_t, key *C.char, input *C.uint8_t, size C.size_t, output *C.uint8_t, capacity C.size_t, written *C.size_t, timeoutMS C.uint32_t, msg *C.char, msgCap C.size_t) C.int {
	box, ok := lookup[*outbox.Outbox](boxHandle)
	if !ok || venue == 0 || key == nil {
		return report(msg, msgCap, fmt.Errorf("invalid command log, venue or operation key"))
	}
	return exchange(handle, box, uint32(venue), C.GoString(key), input, size, output, capacity, written, timeoutMS, msg, msgCap)
}

//export lf_recover
func lf_recover(handle, boxHandle C.uintptr_t, venue C.uint32_t, key *C.char, keyCap C.size_t, output *C.uint8_t, capacity C.size_t, written *C.size_t, timeoutMS C.uint32_t, msg *C.char, msgCap C.size_t) C.int {
	c, clientOK := lookup[*lf.Client](handle)
	box, boxOK := lookup[*outbox.Outbox](boxHandle)
	if !clientOK || !boxOK || venue == 0 || written == nil || timeoutMS == 0 {
		return report(msg, msgCap, fmt.Errorf("invalid recovery arguments"))
	}
	*written = 0
	// Preflight against the largest possible sequenced response for each command.
	const maxBlock = max(sbe.CommittedPlacedSbeBlockLength, sbe.CommittedVenueCancelledSbeBlockLength,
		sbe.CommittedAmendedSbeBlockLength, sbe.CommittedMarketChangedSbeBlockLength,
		sbe.CommittedRejectedSbeBlockLength)
	const replyCapacity = lf.MaxBatch * (lf.BodyOffset + int(maxBlock))
	const keyCapacity = bolt.MaxKeySize + 1
	if capacity < C.size_t(replyCapacity) || keyCap < keyCapacity {
		*written = C.size_t(replyCapacity)
		return 1
	}
	if output == nil || key == nil {
		return report(msg, msgCap, fmt.Errorf("missing recovery output buffer"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()
	operation, replies, err := box.RecoverFrames(ctx, c, uint32(venue))
	if err != nil {
		return report(msg, msgCap, err)
	}
	keyBuf := unsafe.Slice((*byte)(unsafe.Pointer(key)), keyCapacity)
	n := copy(keyBuf, operation)
	keyBuf[n] = 0
	*written = C.size_t(copy(unsafe.Slice((*byte)(unsafe.Pointer(output)), replyCapacity), replies))
	return 0
}

func exchange(handle C.uintptr_t, box *outbox.Outbox, venue uint32, key string, input *C.uint8_t, size C.size_t, output *C.uint8_t, capacity C.size_t, written *C.size_t, timeoutMS C.uint32_t, msg *C.char, msgCap C.size_t) C.int {
	c, ok := lookup[*lf.Client](handle)
	if !ok || input == nil || (output == nil && capacity != 0) || written == nil || size == 0 || uint64(size) > lf.MaxBatch*lf.MaxDatagram || uint64(capacity) > uint64(^uint(0)>>1) || timeoutMS == 0 {
		return report(msg, msgCap, fmt.Errorf("invalid exchange arguments"))
	}
	*written = 0
	data := unsafe.Slice((*byte)(unsafe.Pointer(input)), int(size))
	// Size before sending so callers can resize and retry without submitting anything.
	sized := data
	if box != nil {
		batch, err := lf.Commands(venue, 1, data)
		if err != nil {
			return report(msg, msgCap, err)
		}
		sized = batch.Bytes()
	}
	needed, err := lf.ReplyCapacity(sized)
	if err != nil {
		return report(msg, msgCap, err)
	}
	if uint64(capacity) < uint64(needed) {
		*written = C.size_t(needed)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()
	buf := unsafe.Slice((*byte)(unsafe.Pointer(output)), int(capacity))
	if box != nil {
		packed, err := box.SubmitFrames(ctx, c, venue, key, data)
		if err != nil {
			return report(msg, msgCap, err)
		}
		*written = C.size_t(copy(buf, packed))
		return 0
	}
	replies, err := c.Exchange(ctx, data)
	if err != nil {
		return report(msg, msgCap, err)
	}
	n := 0
	for _, r := range replies {
		n += copy(buf[n:], r)
	}
	*written = C.size_t(n)
	return 0
}
func main() {}
