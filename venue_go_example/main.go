// Command venue funds two accounts, crosses a BTC/USD order and consumes both Lightfin feeds.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"strings"
	"time"

	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
	"lightfin.example/sdk/outbox"
)

const scale = 100_000_000

func main() {
	nodes := flag.String("engine", "127.0.0.1:9000", "comma-separated engine addresses")
	market := flag.String("market-data-listen", "127.0.0.1:9101", "public feed address")
	private := flag.String("private-data-listen", "127.0.0.1:9102", "private feed address")
	path := flag.String("outbox", "venue.outbox", "durable command and result database for this engine")
	flag.Parse()
	if err := run(strings.Split(*nodes, ","), *market, *private, *path); err != nil {
		log.Fatal(err)
	}
}
func run(nodes []string, market, private, path string) error {
	c, err := lf.Dial(nodes)
	if err != nil {
		return err
	}
	defer c.Close()
	box, err := outbox.Open(path)
	if err != nil {
		return err
	}
	defer box.Close()
	publicFeed, err := lf.ListenMarket(market)
	if err != nil {
		return err
	}
	defer publicFeed.Close()
	accountFeed, err := lf.ListenPrivate(private)
	if err != nil {
		return err
	}
	defer accountFeed.Close()
	go printFeed("market", publicFeed)
	go printFeed("private", accountFeed)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		h, err := c.Health(ctx)
		if err == nil && h.Ready() == sbe.Boolean_True {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for engine readiness: %w", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	// Stable operation keys let the same demo restart and recover the original outcomes.
	for _, order := range []struct {
		venue            uint32
		account, orderID uint64
		asset            uint32
		funds            uint64
		side             sbe.Side
		tif              sbe.TimeInForce
	}{
		{7, 44, 10, 1, scale, sbe.Side_Sell, sbe.TimeInForce_GoodTilCancelled},
		{8, 55, 20, 100, 1000 * scale, sbe.Side_Buy, sbe.TimeInForce_ImmediateOrCancel},
	} {
		replies, err := box.Submit(ctx, c, order.venue, "fund-and-place", func(b *lf.Batch) {
			b.Deposit(order.account, order.asset, lf.Amount{Lo: order.funds})
			b.Place(lf.Order{OrderSequence: order.orderID, AccountID: order.account, MarketID: 1, Side: order.side,
				OrderType: sbe.OrderType_Limit, TimeInForce: order.tif, Price: 30_000 * scale, Quantity: scale / 1000})
		})
		if err != nil {
			return err
		}
		for _, reply := range replies {
			switch v := reply.(type) {
			case *sbe.CommittedFunded:
				log.Printf("account %d funded, available %s (WAL %d)", order.account, amount(v.AvailableAfter()), v.WalSequence())
			case *sbe.CommittedPlaced:
				log.Printf("order %d/%d %s, filled %s resting %s (WAL %d)", order.venue, v.OrderSequence(), v.Disposition(), fixed(v.FilledQuantity()), fixed(v.RestingQuantity()), v.WalSequence())
			case *sbe.CommittedRejected:
				return fmt.Errorf("venue %d rejected: %v (detail %d)", order.venue, v.Reason(), v.Detail())
			}
		}
	}
	for _, account := range []uint64{44, 55} {
		for _, asset := range []uint32{1, 100} {
			b, err := c.Balance(ctx, account, asset)
			if err != nil {
				return err
			}
			log.Printf("account %d asset %d available %s reserved %s (WAL %d)", account, asset, amount(b.Available()), amount(b.Reserved()), b.WalSequence())
		}
	}
	return nil
}
func printFeed(name string, f *lf.Feed) {
	for {
		ev, gap, err := f.Read()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				log.Printf("%s feed: %v", name, err)
			}
			return
		}
		if gap != nil {
			log.Printf("%s gap at epoch %d sequence %d: recover before updating projections", name, ev.StreamEpoch(), ev.PacketSequence())
			return
		}
		switch e := ev.(type) {
		case *sbe.Trade:
			log.Printf("[market] trade %s @ %s", fixed(e.Quantity()), fixed(e.Price()))
		case *sbe.Fill:
			log.Printf("[private] account %d %s fill, debited %s credited %s", e.AccountId(), e.Liquidity(), amount(e.DebitedAmount()), amount(e.CreditedAmount()))
		default:
			log.Printf("[%s] %T (WAL %d)", name, e, e.WalSequence())
		}
	}
}
func amount(a *sbe.Amount) string {
	n := new(big.Int).SetUint64(a.Hi())
	n.Lsh(n, 64).Or(n, new(big.Int).SetUint64(a.Lo()))
	return new(big.Rat).SetFrac(n, big.NewInt(scale)).FloatString(8)
}
func fixed(v uint64) string { return fmt.Sprintf("%d.%08d", v/scale, v%scale) }
