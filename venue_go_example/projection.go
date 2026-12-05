package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"time"

	bolt "go.etcd.io/bbolt"
	sbe "lightfin.example/sdk/lightfin_sbe"
)

var (
	balancesBucket = []byte("balances")
	cursorKey      = []byte("wal")
)

type projection struct{ db *bolt.DB }

func openProjection(path string) (*projection, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	return &projection{db}, nil
}

type balance struct {
	available, reserved big.Int
}

func (b *balance) valid() bool {
	if b.available.Sign() < 0 || b.reserved.Sign() < 0 {
		return false
	}
	return new(big.Int).Add(&b.available, &b.reserved).BitLen() <= 128
}

type balanceRow struct {
	account uint64
	asset   uint32
	balance
}

func balanceKey(account uint64, asset uint32) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, account), asset)
}

func getBalance(bucket *bolt.Bucket, key []byte) balance {
	var result balance
	if bucket != nil {
		if data := bucket.Get(key); data != nil {
			result.available.SetBytes(data[:16])
			result.reserved.SetBytes(data[16:])
		}
	}
	return result
}

func putBalance(bucket *bolt.Bucket, key []byte, value *balance) error {
	if !value.valid() {
		return errors.New("balance outside the engine's unsigned 128-bit range")
	}
	if value.available.Sign() == 0 && value.reserved.Sign() == 0 {
		return bucket.Delete(key)
	}
	data := make([]byte, 32)
	value.available.FillBytes(data[:16])
	value.reserved.FillBytes(data[16:])
	return bucket.Put(key, data)
}

func (p *projection) cursor() (seq uint64, exists bool, err error) {
	err = p.db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket(balancesBucket); b != nil {
			seq = binary.BigEndian.Uint64(b.Get(cursorKey))
			exists = true
		}
		return nil
	})
	return seq, exists, err
}

func (p *projection) balance(account uint64, asset uint32) (result balance, err error) {
	err = p.db.View(func(tx *bolt.Tx) error {
		result = getBalance(tx.Bucket(balancesBucket), balanceKey(account, asset))
		return nil
	})
	return result, err
}

func (p *projection) replace(current snapshot) error {
	return p.db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(balancesBucket) != nil {
			if err := tx.DeleteBucket(balancesBucket); err != nil {
				return err
			}
		}
		b, err := tx.CreateBucket(balancesBucket)
		if err != nil {
			return err
		}
		for _, row := range current.rows {
			if err := putBalance(b, balanceKey(row.account, row.asset), &row.balance); err != nil {
				return err
			}
		}
		return b.Put(cursorKey, binary.BigEndian.AppendUint64(nil, current.through))
	})
}

func (p *projection) advance(sequence uint64) error {
	return p.apply(sequence, nil)
}

func (p *projection) apply(sequence uint64, events []privateEvent) error {
	return p.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(balancesBucket)
		if sequence <= binary.BigEndian.Uint64(b.Get(cursorKey)) {
			return nil
		}
		for _, event := range events {
			if err := applyBalanceEvent(b, event); err != nil {
				return fmt.Errorf("WAL %d event %d: %w", sequence, event.EventIndex(), err)
			}
		}
		// An interrupted process sees either the old cursor and old balances
		// or the new cursor and every balance change from the record.
		return b.Put(cursorKey, binary.BigEndian.AppendUint64(nil, sequence))
	})
}

func applyBalanceEvent(bucket *bolt.Bucket, event privateEvent) error {
	adjust := func(account uint64, asset uint32, available, reserved *big.Int) error {
		// This example snapshots the two demo accounts. It still consumes
		// every event index, including events for accounts it doesn't project.
		if account != 44 && account != 55 {
			return nil
		}
		key := balanceKey(account, asset)
		current := getBalance(bucket, key)
		if available != nil {
			current.available.Add(&current.available, available)
		}
		if reserved != nil {
			current.reserved.Add(&current.reserved, reserved)
		}
		return putBalance(bucket, key, &current)
	}
	switch e := event.(type) {
	case *sbe.Reserved:
		delta := wireAmount(e.Amount())
		return adjust(e.AccountId(), e.AssetId(), new(big.Int).Neg(delta), delta)
	case *sbe.Released:
		delta := wireAmount(e.Amount())
		return adjust(e.AccountId(), e.AssetId(), delta, new(big.Int).Neg(delta))
	case *sbe.Fill:
		debit := wireAmount(e.DebitedAmount())
		if err := adjust(e.AccountId(), e.DebitedAssetId(), nil, debit.Neg(debit)); err != nil {
			return err
		}
		return adjust(e.AccountId(), e.CreditedAssetId(), wireAmount(e.CreditedAmount()), nil)
	case *sbe.FundingEvent:
		delta := wireAmount(e.Amount())
		if e.Direction() == sbe.FundingDirection_Withdrawal {
			delta.Neg(delta)
		}
		return adjust(e.AccountId(), e.AssetId(), delta, nil)
	case *sbe.VenueExecution, *sbe.VenueOrderPlaced, *sbe.VenueOrderCancelled, *sbe.CommandRejected:
		return nil
	default:
		return fmt.Errorf("unexpected balance event %T", event)
	}
}

func wireAmount(a *sbe.Amount) *big.Int {
	n := new(big.Int).SetUint64(a.Hi())
	return n.Lsh(n, 64).Or(n, new(big.Int).SetUint64(a.Lo()))
}
