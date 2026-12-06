package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"time"

	bolt "go.etcd.io/bbolt"
	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
)

const (
	baseAsset  = 1
	quoteAsset = 100
)

var demoOrders = []struct {
	venue uint32
	lf.Order
}{
	{7, lf.Order{OrderSequence: 10, AccountID: 44, MarketID: 1, Side: sbe.Side_Sell,
		OrderType: sbe.OrderType_Limit, TimeInForce: sbe.TimeInForce_GoodTilCancelled,
		Price: 30_000 * scale, Quantity: scale / 1000}},
	{8, lf.Order{OrderSequence: 20, AccountID: 55, MarketID: 1, Side: sbe.Side_Buy,
		OrderType: sbe.OrderType_Limit, TimeInForce: sbe.TimeInForce_ImmediateOrCancel,
		Price: 30_000 * scale, Quantity: scale / 1000}},
}

var (
	ledgerBucket = []byte("venue-ledger-v1")
	ordersBucket = []byte("orders")
	cursorKey    = []byte("wal")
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

// initialize funds the two demo users locally and saves the holds with the
// exact presequenced commands before either command can reach the engine.
func (p *projection) initialize() error {
	return p.db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(ledgerBucket) != nil {
			return nil
		}
		if tx.Bucket([]byte("balances")) != nil {
			return errors.New("this file contains a legacy engine balance projection; use a fresh demo database and WAL history")
		}
		ledger, err := tx.CreateBucket(ledgerBucket)
		if err != nil {
			return err
		}
		orders, err := ledger.CreateBucket(ordersBucket)
		if err != nil {
			return err
		}
		for _, order := range demoOrders {
			batch := lf.NewBatch(order.venue, 1)
			batch.Place(order.Order)
			key := binary.BigEndian.AppendUint32(nil, order.venue)
			if err := orders.Put(key, batch.Bytes()); err != nil {
				return err
			}
			if err := orders.Put(remainingKey(key), binary.BigEndian.AppendUint64(nil, order.Quantity)); err != nil {
				return err
			}
			asset, held := collateral(order.Side, order.Price, order.Quantity)
			available := big.NewInt(scale)
			if asset == quoteAsset {
				available.SetInt64(1000 * scale)
			}
			available.Sub(available, held)
			if err := adjust(ledger, order.AccountID, asset, available, held); err != nil {
				return err
			}
		}
		return ledger.Put(cursorKey, make([]byte, 8))
	})
}

func (p *projection) command(venue uint32) (command []byte, err error) {
	err = p.db.View(func(tx *bolt.Tx) error {
		command = bytes.Clone(tx.Bucket(ledgerBucket).Bucket(ordersBucket).Get(binary.BigEndian.AppendUint32(nil, venue)))
		return nil
	})
	return command, err
}

func remainingKey(venue []byte) []byte { return append(bytes.Clone(venue), 0) }

func balanceKey(account uint64, asset uint32) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, account), asset)
}

func getBalance(ledger *bolt.Bucket, key []byte) balance {
	var result balance
	if data := ledger.Get(key); data != nil {
		result.available.SetBytes(data[:16])
		result.reserved.SetBytes(data[16:])
	}
	return result
}

func adjust(ledger *bolt.Bucket, account uint64, asset uint32, available, reserved *big.Int) error {
	key := balanceKey(account, asset)
	current := getBalance(ledger, key)
	if available != nil {
		current.available.Add(&current.available, available)
	}
	if reserved != nil {
		current.reserved.Add(&current.reserved, reserved)
	}
	if current.available.Sign() < 0 || current.reserved.Sign() < 0 ||
		new(big.Int).Add(&current.available, &current.reserved).BitLen() > 128 {
		return fmt.Errorf("invalid balance for account %d asset %d", account, asset)
	}
	data := make([]byte, 32)
	current.available.FillBytes(data[:16])
	current.reserved.FillBytes(data[16:])
	return ledger.Put(key, data)
}

func (p *projection) cursor() (seq uint64, exists bool, err error) {
	err = p.db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket(ledgerBucket); b != nil {
			seq = binary.BigEndian.Uint64(b.Get(cursorKey))
			exists = true
		}
		return nil
	})
	return seq, exists, err
}

func (p *projection) balance(account uint64, asset uint32) (result balance, err error) {
	err = p.db.View(func(tx *bolt.Tx) error {
		result = getBalance(tx.Bucket(ledgerBucket), balanceKey(account, asset))
		return nil
	})
	return result, err
}

func (p *projection) advance(sequence uint64) error {
	return p.apply(sequence, nil)
}

func (p *projection) apply(sequence uint64, events []privateEvent) error {
	return p.db.Update(func(tx *bolt.Tx) error {
		ledger := tx.Bucket(ledgerBucket)
		if sequence <= binary.BigEndian.Uint64(ledger.Get(cursorKey)) {
			return nil
		}
		for _, event := range events {
			if err := applyBalanceEvent(ledger, event); err != nil {
				return fmt.Errorf("WAL %d event %d: %w", sequence, event.EventIndex(), err)
			}
		}
		return ledger.Put(cursorKey, binary.BigEndian.AppendUint64(nil, sequence))
	})
}

func collateral(side sbe.Side, price, quantity uint64) (uint32, *big.Int) {
	size := new(big.Int).SetUint64(quantity)
	if side == sbe.Side_Sell {
		return baseAsset, size
	}
	notional := size.Mul(size, new(big.Int).SetUint64(price))
	return quoteAsset, notional.Quo(notional, big.NewInt(scale))
}

// The demo owns one order per gateway and trades a single market. A venue
// serving multiple orders would index this state by (gateway ID, order ID).
func updateOrder(ledger *bolt.Bucket, venue uint32, orderID uint64, fill, price uint64, rest *uint64) error {
	orders := ledger.Bucket(ordersBucket)
	venueKey := binary.BigEndian.AppendUint32(nil, venue)
	command := orders.Get(venueKey)
	if command == nil {
		return nil
	}
	message, err := lf.Decode(command)
	if err != nil {
		return err
	}
	order := message.(*sbe.Place)
	if orderID != order.OrderSequence() {
		return fmt.Errorf("unknown order %d/%d", venue, orderID)
	}
	key := remainingKey(venueKey)
	remaining := binary.BigEndian.Uint64(orders.Get(key))
	var release uint64
	if rest != nil {
		if *rest > remaining {
			return errors.New("committed remainder exceeds the venue reservation")
		}
		release = remaining - *rest
	}
	if fill > remaining || release > remaining-fill {
		return errors.New("execution exceeds the venue reservation")
	}
	account, side := order.AccountId(), order.Side()
	asset, held := collateral(side, order.Price(), fill+release)
	_, debit := collateral(side, price, fill)
	if side == sbe.Side_Buy && fill > 0 && price > order.Price() {
		return errors.New("buy execution exceeds the venue limit")
	}
	refund := new(big.Int).Sub(held, debit)
	if err := adjust(ledger, account, asset, refund, new(big.Int).Neg(held)); err != nil {
		return err
	}
	if fill != 0 {
		creditSide := sbe.Side_Buy
		if side == sbe.Side_Buy {
			creditSide = sbe.Side_Sell
		}
		receivedAsset, credit := collateral(creditSide, price, fill)
		if err := adjust(ledger, account, receivedAsset, credit, nil); err != nil {
			return err
		}
	}
	return orders.Put(key, binary.BigEndian.AppendUint64(nil, remaining-fill-release))
}

func applyBalanceEvent(ledger *bolt.Bucket, event privateEvent) error {
	zero := uint64(0)
	switch e := event.(type) {
	case *sbe.VenueExecution:
		if e.MarketId() != 1 {
			return nil
		}
		if err := updateOrder(ledger, e.MakerVenueId(), e.MakerOrderSequence(), e.Quantity(), e.Price(), nil); err != nil {
			return err
		}
		return updateOrder(ledger, e.TakerVenueId(), e.TakerOrderSequence(), e.Quantity(), e.Price(), nil)
	case *sbe.VenueOrderPlaced:
		remaining := e.RestingQuantity()
		return updateOrder(ledger, e.OrderVenueId(), e.OrderSequence(), 0, 0, &remaining)
	case *sbe.VenueOrderCancelled:
		return updateOrder(ledger, e.OrderVenueId(), e.OrderSequence(), 0, 0, &zero)
	case *sbe.VenueOrderAmended:
		venue := binary.BigEndian.AppendUint32(nil, e.OrderVenueId())
		if ledger.Bucket(ordersBucket).Get(venue) != nil {
			return fmt.Errorf("no amendment reservation for demo order %d/%d",
				e.OrderVenueId(), e.OrderSequence())
		}
		return nil
	case *sbe.CommandRejected:
		for _, order := range demoOrders {
			if e.VenueId() == order.venue && e.CommandSequence() == 1 {
				return updateOrder(ledger, order.venue, order.OrderSequence, 0, 0, &zero)
			}
		}
		return nil
	default:
		return fmt.Errorf("unexpected execution event %T", event)
	}
}
