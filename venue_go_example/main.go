// Command venue crosses two authorized BTC/USD orders and consumes both Lightfin feeds.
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
	commandLogPath := flag.String("command-log", "venue.outbox", "path to the durable command log for this engine")
	recoverySocket := flag.String("recovery-socket", "", "Unix socket of the venue recovery example")
	projectionPath := flag.String("projection", "venue.projection", "durable venue ledger for this engine")
	flag.Parse()
	if err := run(strings.Split(*nodes, ","), *market, *private, *commandLogPath, *recoverySocket, *projectionPath); err != nil {
		log.Fatal(err)
	}
}
func run(nodes []string, market, private, commandLogPath, recoverySocket, projectionPath string) error {
	c, err := lf.Dial(nodes)
	if err != nil {
		return err
	}
	defer c.Close()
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
	var commandLog *outbox.Outbox
	var projected *projection
	var projectionError <-chan error
	if recoverySocket == "" {
		commandLog, err = outbox.Open(commandLogPath)
		if err != nil {
			return err
		}
		defer commandLog.Close()
		go printFeed("private", accountFeed)
	} else {
		projected, err = openProjection(projectionPath)
		if err != nil {
			return err
		}
		defer projected.db.Close()
		if err := projected.initialize(); err != nil {
			return err
		}
		r := recovery{source: unixRecovery(recoverySocket), store: projected}
		if err := r.start(ctx); err != nil {
			return fmt.Errorf("bootstrap private projection: %w", err)
		}
		failure := make(chan error, 1)
		done := make(chan struct{})
		projectionError = failure
		go func() {
			defer close(done)
			failure <- r.follow(ctx, accountFeed)
		}()
		defer func() {
			cancel()
			accountFeed.Close()
			<-done
		}()
	}
	var lastCommand uint64
	for _, order := range demoOrders {
		var replies []lf.Message
		var err error
		if projected == nil {
			replies, err = commandLog.Submit(ctx, c, order.venue, "place", func(b *lf.Batch) { b.Place(order.Order) })
		} else {
			var command []byte
			command, err = projected.command(order.venue)
			if err == nil {
				var frames [][]byte
				frames, err = c.Exchange(ctx, command)
				if err == nil {
					reply, decodeErr := lf.Decode(frames[0])
					err = decodeErr
					replies = []lf.Message{reply}
				}
			}
		}
		if err != nil {
			return err
		}
		for _, reply := range replies {
			switch v := reply.(type) {
			case *sbe.CommittedPlaced:
				lastCommand = max(lastCommand, v.WalSequence())
				log.Printf("order %d/%d %s, filled %s resting %s (WAL %d)", order.venue, v.OrderSequence(), v.Disposition(), fixed(v.FilledQuantity()), fixed(v.RestingQuantity()), v.WalSequence())
			case *sbe.CommittedRejected:
				return fmt.Errorf("venue %d rejected: %v (detail %d)", order.venue, v.Reason(), v.Detail())
			}
		}
	}
	if projected != nil {
		if err := waitForProjection(ctx, projected, lastCommand, projectionError); err != nil {
			return err
		}
		for _, account := range []uint64{44, 55} {
			for _, asset := range []uint32{baseAsset, quoteAsset} {
				balance, err := projected.balance(account, asset)
				if err != nil {
					return err
				}
				log.Printf("[venue] account %d asset %d available %s reserved %s", account, asset, formatAmount(&balance.available), formatAmount(&balance.reserved))
			}
		}
	}
	return nil
}

func waitForProjection(ctx context.Context, db *projection, target uint64, failed <-chan error) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		cursor, _, err := db.cursor()
		if err != nil {
			return err
		}
		if cursor >= target {
			return nil
		}
		select {
		case err := <-failed:
			return fmt.Errorf("follow private feed: %w", err)
		case <-ctx.Done():
			return fmt.Errorf("waiting for projection at WAL %d: %w", target, ctx.Err())
		case <-ticker.C:
		}
	}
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
		case *sbe.VenueExecution:
			log.Printf("[private] execution %d/%d for accounts %d and %d, %s @ %s", e.WalSequence(), e.FillIndex(), e.MakerAccountId(), e.TakerAccountId(), fixed(e.Quantity()), fixed(e.Price()))
		default:
			log.Printf("[%s] %T (WAL %d)", name, e, e.WalSequence())
		}
	}
}
func formatAmount(n *big.Int) string {
	return new(big.Rat).SetFrac(n, big.NewInt(scale)).FloatString(8)
}
func fixed(v uint64) string { return fmt.Sprintf("%d.%08d", v/scale, v%scale) }
