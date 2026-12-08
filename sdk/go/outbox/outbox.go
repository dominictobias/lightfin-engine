// Package outbox provides the Lightfin client's durable command log, backed by bbolt.
package outbox

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
	lf "lightfin.example/sdk"
)

// Outbox stores sequenced commands and their committed receipts under venue-defined operation keys.
type Outbox struct {
	mu sync.Mutex
	db *bolt.DB
}

func Open(path string) (*Outbox, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	return &Outbox{db: db}, nil
}
func (o *Outbox) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.db.Close()
}

var (
	nextKey      = []byte("next")
	operationKey = []byte("operation")
	commandKey   = []byte("commands")
	receipts     = []byte("receipts")
)

func venueKey(venue uint32) []byte { return binary.BigEndian.AppendUint32(nil, venue) }
func next(b *bolt.Bucket) uint64 {
	if v := b.Get(nextKey); v != nil {
		return binary.BigEndian.Uint64(v)
	}
	return 1
}

// Submit saves a batch before its first send. Use a stable business operation key;
// retrying the same key returns the recorded replies, including after a process restart.
// The build callback must reproduce identical commands for that operation.
func (o *Outbox) Submit(ctx context.Context, c *lf.Client, venue uint32, key string, build func(*lf.Batch)) ([]lf.Message, error) {
	if build == nil {
		return nil, errors.New("missing command builder")
	}
	packed, err := o.submit(ctx, c, venue, key, func(b *lf.Batch) error { build(b); return nil })
	if err != nil {
		return nil, err
	}
	return lf.DecodeBatch(packed)
}

// SubmitFrames assigns identities to encoded command templates and returns packed replies.
func (o *Outbox) SubmitFrames(ctx context.Context, c *lf.Client, venue uint32, key string, frames []byte) ([]byte, error) {
	return o.submit(ctx, c, venue, key, func(b *lf.Batch) error { return b.AppendCommands(frames) })
}
func (o *Outbox) submit(ctx context.Context, c *lf.Client, venue uint32, key string, build func(*lf.Batch) error) ([]byte, error) {
	if venue == 0 || key == "" || len(key) > bolt.MaxKeySize || build == nil {
		return nil, errors.New("venue, operation key and command builder are required")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var data, completed []byte
	err := o.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(venueKey(venue))
		if err != nil {
			return err
		}
		results, err := b.CreateBucketIfNotExists(receipts)
		if err != nil {
			return err
		}
		seq := next(b)
		prior := results.Get([]byte(key))
		if prior != nil {
			seq = binary.BigEndian.Uint64(prior)
		}
		batch := lf.NewBatch(venue, seq)
		if err := build(batch); err != nil {
			return err
		}
		data = bytes.Clone(batch.Bytes())
		if len(data) == 0 {
			return errors.New("empty command batch")
		}
		if _, err := lf.ReplyCapacity(data); err != nil {
			return err
		}
		if prior != nil {
			n := binary.BigEndian.Uint32(prior[8:])
			if !bytes.Equal(data, prior[12:12+n]) {
				return errors.New("operation key reused for different commands")
			}
			completed = bytes.Clone(prior[12+n:])
			return nil
		}
		if pending := b.Get(operationKey); pending != nil {
			if string(pending) != key {
				return fmt.Errorf("operation %q is outstanding; recover it before submitting %q", pending, key)
			}
			if !bytes.Equal(data, b.Get(commandKey)) {
				return errors.New("pending operation has different command bytes")
			}
			return nil
		}
		if err = b.Put(operationKey, []byte(key)); err != nil {
			return err
		}
		return b.Put(commandKey, data)
	})
	if err != nil {
		return nil, err
	}
	if completed != nil {
		return completed, nil
	}
	return o.deliver(ctx, c, venue, key, data)
}

// Recover finishes the outstanding batch using the stored bytes. An empty key means no work.
func (o *Outbox) Recover(ctx context.Context, c *lf.Client, venue uint32) (string, []lf.Message, error) {
	key, replies, err := o.RecoverFrames(ctx, c, venue)
	if err != nil {
		return key, nil, err
	}
	messages, err := lf.DecodeBatch(replies)
	return key, messages, err
}

// RecoverFrames returns the pending operation key and packed SBE replies.
func (o *Outbox) RecoverFrames(ctx context.Context, c *lf.Client, venue uint32) (string, []byte, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var key string
	var data []byte
	err := o.db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket(venueKey(venue)); b != nil {
			key = string(b.Get(operationKey))
			data = bytes.Clone(b.Get(commandKey))
		}
		return nil
	})
	if err != nil || key == "" {
		return key, nil, err
	}
	replies, err := o.deliver(ctx, c, venue, key, data)
	if err != nil {
		return key, nil, err
	}
	return key, replies, nil
}
func (o *Outbox) deliver(ctx context.Context, c *lf.Client, venue uint32, key string, data []byte) ([]byte, error) {
	replies, err := c.Exchange(ctx, data)
	if err != nil {
		return nil, err
	}
	packed := bytes.Join(replies, nil)
	err = o.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(venueKey(venue))
		seq := next(b)
		value := binary.BigEndian.AppendUint64(nil, seq)
		value = binary.BigEndian.AppendUint32(value, uint32(len(data)))
		value = append(value, data...)
		value = append(value, packed...)
		if err := b.Bucket(receipts).Put([]byte(key), value); err != nil {
			return err
		}
		if err := b.Put(nextKey, binary.BigEndian.AppendUint64(nil, seq+uint64(len(replies)))); err != nil {
			return err
		}
		if err := b.Delete(operationKey); err != nil {
			return err
		}
		return b.Delete(commandKey)
	})
	if err != nil {
		return nil, err
	}
	return packed, nil
}
