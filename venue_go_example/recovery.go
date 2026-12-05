package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	lf "lightfin.example/sdk"
)

type privateEvent interface {
	lf.Event
	EventCount() uint32
}

type replayPage struct {
	through, head uint64
	events        []privateEvent
}

var errCursorExpired = errors.New("replay cursor expired; restore the venue ledger from a reconciled checkpoint or archive")

type recoverySource interface {
	replay(context.Context, uint64) (replayPage, error)
}

// The venue chooses the reliable transport. This adapter speaks the local
// Unix socket protocol in the Rust venue_recovery example.
type unixRecovery string

func (u unixRecovery) replay(ctx context.Context, after uint64) (replayPage, error) {
	reader, closeConn, err := u.request(ctx, fmt.Sprintf("replay %d\n", after))
	if err != nil {
		return replayPage{}, err
	}
	defer closeConn()
	header, err := reader.ReadSlice('\n')
	if err != nil {
		return replayPage{}, err
	}
	if string(header) == "expired\n" {
		return replayPage{}, errCursorExpired
	}
	var page replayPage
	var size int
	// The embedder caps each page at 16 WAL records. Also cap the bytes
	// accepted from the adapter before allocating.
	const maxPageBytes = 4 << 20
	if _, err := fmt.Sscanf(string(header), "replay %d %d %d\n", &page.through, &page.head, &size); err != nil || size < 0 || size > maxPageBytes {
		return replayPage{}, fmt.Errorf("invalid replay header %q", header)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(reader, data); err != nil {
		return replayPage{}, err
	}
	frames, err := lf.DecodeBatch(data)
	if err != nil {
		return replayPage{}, err
	}
	for _, frame := range frames {
		event, ok := frame.(privateEvent)
		if !ok {
			return replayPage{}, fmt.Errorf("unexpected replay frame %T", frame)
		}
		page.events = append(page.events, event)
	}
	return page, nil
}

func (u unixRecovery) request(ctx context.Context, request string) (*bufio.Reader, func(), error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", string(u))
	if err != nil {
		cancel()
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	closeConn := func() {
		stop()
		conn.Close()
		cancel()
	}
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		closeConn()
		return nil, nil, err
	}
	if _, err := io.WriteString(conn, request); err != nil {
		closeConn()
		return nil, nil, err
	}
	return bufio.NewReader(conn), closeConn, nil
}

type recovery struct {
	source   recoverySource
	store    *projection
	cursor   uint64
	anchored bool
	pending  []privateEvent
}

func (r *recovery) start(ctx context.Context) error {
	cursor, _, err := r.store.cursor()
	if err != nil {
		return err
	}
	r.cursor = cursor
	return r.catchUp(ctx, 0)
}

// Catch up to the first page's commit watermark. Fixing the target lets
// recovery finish while new commands keep committing. An anchor represents
// the first UDP frame on startup or after a discontinuity.
func (r *recovery) catchUp(ctx context.Context, anchor uint64) error {
	r.pending = nil
	target := anchor
	first := true
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := r.source.replay(ctx, r.cursor)
		if err != nil {
			return err
		}
		if page.head < target || page.through > page.head || page.through < r.cursor ||
			(page.through == r.cursor && page.through < page.head) {
			return fmt.Errorf("invalid replay range after %d through %d (head %d, target %d)", r.cursor, page.through, page.head, target)
		}
		if first {
			target = page.head
			first = false
		}
		for _, event := range page.events {
			if event.WalSequence() <= r.cursor || event.WalSequence() > page.through {
				return fmt.Errorf("replay event outside batch at WAL %d", event.WalSequence())
			}
			if err := r.apply(event); err != nil {
				return err
			}
		}
		if len(r.pending) != 0 {
			return errors.New("replay page ended inside a private WAL record")
		}
		if page.through > r.cursor {
			if err := r.store.advance(page.through); err != nil {
				return err
			}
			r.cursor = page.through
		}
		if r.cursor >= target {
			return nil
		}
	}
}

func (r *recovery) live(ctx context.Context, event privateEvent, gap *lf.Gap) error {
	if !r.anchored || gap != nil {
		// Cover the entire anchor record even when this frame begins partway
		// through it. Subsequent buffered UDP frames overlap replay by WAL.
		if err := r.catchUp(ctx, event.WalSequence()); err != nil {
			return err
		}
		r.anchored = true
		return nil
	}
	if event.WalSequence() <= r.cursor {
		return nil
	}
	return r.apply(event)
}

func (r *recovery) apply(event privateEvent) error {
	index := uint32(len(r.pending))
	if event.EventIndex() != index || index >= event.EventCount() {
		return fmt.Errorf("unexpected event index %d at WAL %d, expected %d", event.EventIndex(), event.WalSequence(), index)
	}
	if index > 0 && (event.WalSequence() != r.pending[0].WalSequence() || event.EventCount() != r.pending[0].EventCount()) {
		return fmt.Errorf("interrupted private WAL record %d", r.pending[0].WalSequence())
	}
	r.pending = append(r.pending, event)
	if index+1 < event.EventCount() {
		return nil
	}
	if err := r.store.apply(event.WalSequence(), r.pending); err != nil {
		return err
	}
	r.cursor = event.WalSequence()
	clear(r.pending)
	r.pending = r.pending[:0]
	return nil
}

func (r *recovery) follow(ctx context.Context, feed *lf.Feed) error {
	r.anchored = false
	for ctx.Err() == nil {
		// Idle-time replay also recovers a dropped last frame when a packet
		// gap cannot yet be detected from a later UDP frame.
		if err := feed.SetReadDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
			return err
		}
		event, gap, err := feed.Read()
		if ctx.Err() != nil {
			break
		}
		if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
			if err := r.catchUp(ctx, 0); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		private, ok := event.(privateEvent)
		if !ok {
			return fmt.Errorf("unexpected private feed event %T", event)
		}
		if err := r.live(ctx, private, gap); err != nil {
			return err
		}
	}
	return ctx.Err()
}
