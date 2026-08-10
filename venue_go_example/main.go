// Command venue is a worked example of a venue gateway driving a Lightfin
// engine over UDP. It sends funding and orders on the command plane and prints
// the public trades and private account effects that the engine publishes back.
//
// Run a `lightfin` engine first (see README.md), then:
//
//	go run . --engine 127.0.0.1:9000 \
//	    --market-data-listen 127.0.0.1:9101 \
//	    --private-data-listen 127.0.0.1:9102
//
// The listen addresses must match the engine's --market-data / --private-data
// targets, because the engine pushes those feeds to fixed destinations.
package main

import (
	"flag"
	"log"
	"math/big"
	"strings"
	"time"

	"lightfin.example/venue/gateway"
	"lightfin.example/venue/protocol"
)

// The engine works in 1e8 fixed point. These match config/venue.example.toml:
// market 1 is BTC-USD, with BTC as asset 1 and USD as asset 100.
const (
	scale = 100_000_000

	marketBTCUSD = 1
	assetBTC     = 1
	assetUSD     = 100

	sellerClientID = 7
	sellerAccount  = 44
	buyerClientID  = 8
	buyerAccount   = 55
)

func main() {
	engineAddr := flag.String("engine", "127.0.0.1:9000", "engine command plane address(es), comma-separated for a replicated cluster")
	marketListen := flag.String("market-data-listen", "127.0.0.1:9101", "bind address for the public market-data feed")
	privateListen := flag.String("private-data-listen", "127.0.0.1:9102", "bind address for the private account feed")
	flag.Parse()

	engineAddrs := strings.Split(*engineAddr, ",")

	log.SetFlags(log.Ltime | log.Lmicroseconds)

	// Bind the feed listeners the engine publishes to, and print every frame.
	market, err := gateway.Listen(*marketListen)
	if err != nil {
		log.Fatalf("binding market-data feed: %v", err)
	}
	defer market.Close()
	private, err := gateway.Listen(*privateListen)
	if err != nil {
		log.Fatalf("binding private feed: %v", err)
	}
	defer private.Close()
	go consumeMarketData(market)
	go consumePrivateData(private)
	log.Printf("listening for market data on %s and private events on %s", market.LocalAddr(), private.LocalAddr())

	seller, err := gateway.Dial(engineAddrs, sellerClientID)
	if err != nil {
		log.Fatalf("dialing engine as seller: %v", err)
	}
	defer seller.Close()
	buyer, err := gateway.Dial(engineAddrs, buyerClientID)
	if err != nil {
		log.Fatalf("dialing engine as buyer: %v", err)
	}
	defer buyer.Close()

	waitForReady(seller)

	// 1. The seller funds BTC and rests an ask for 0.001 BTC at 30,000 USD.
	committed, err := seller.Deposit(sellerAccount, assetBTC, protocol.FromUint64(1*scale))
	mustCommit("seller deposits 1 BTC", committed, err)
	committed, err = seller.Place(protocol.PlaceOrder{
		OrderSequence: 10,
		AccountID:     sellerAccount,
		MarketID:      marketBTCUSD,
		Side:          protocol.Sell,
		OrderType:     protocol.Limit,
		TimeInForce:   protocol.GoodTilCancelled,
		Price:         30_000 * scale,
		Quantity:      scale / 1000, // 0.001 BTC
	})
	mustCommit("seller rests 0.001 BTC ask @ 30,000 USD", committed, err)

	// 2. The buyer funds USD and crosses the spread, trading against the ask.
	committed, err = buyer.Deposit(buyerAccount, assetUSD, protocol.FromUint64(1_000*scale))
	mustCommit("buyer deposits 1,000 USD", committed, err)
	committed, err = buyer.Place(protocol.PlaceOrder{
		OrderSequence: 20,
		AccountID:     buyerAccount,
		MarketID:      marketBTCUSD,
		Side:          protocol.Buy,
		OrderType:     protocol.Limit,
		TimeInForce:   protocol.ImmediateOrCancel,
		Price:         30_000 * scale,
		Quantity:      scale / 1000, // 0.001 BTC
	})
	mustCommit("buyer takes 0.001 BTC @ 30,000 USD (IOC)", committed, err)

	// Let the best-effort feeds catch up before we read balances and exit.
	time.Sleep(300 * time.Millisecond)

	log.Printf("--- durable balances after the trade ---")
	reportBalance(buyer, "buyer", buyerAccount, assetBTC, "BTC")
	reportBalance(buyer, "buyer", buyerAccount, assetUSD, "USD")
	reportBalance(seller, "seller", sellerAccount, assetBTC, "BTC")
	reportBalance(seller, "seller", sellerAccount, assetUSD, "USD")

	if health, err := seller.Health(); err != nil {
		log.Printf("health query failed: %v", err)
	} else {
		log.Printf("engine health: ready=%v applied_through=%d committed_through=%d flushes=%d",
			health.Ready, health.AppliedThrough, health.CommittedThrough, health.WALFlushes)
	}

	time.Sleep(200 * time.Millisecond)
	log.Printf("done")
}

// waitForReady polls health until the engine reports its initial state committed.
func waitForReady(c *gateway.Client) {
	deadline := time.Now().Add(5 * time.Second)
	for {
		health, err := c.Health()
		if err == nil && health.Ready {
			log.Printf("engine ready (committed_through=%d)", health.CommittedThrough)
			return
		}
		if time.Now().After(deadline) {
			log.Fatalf("engine did not become ready within 5s (last error: %v)", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func mustCommit(what string, committed protocol.Committed, err error) {
	if err != nil {
		log.Fatalf("%s: %v", what, err)
	}
	switch o := committed.Outcome.(type) {
	case protocol.Funded:
		log.Printf("%s -> funded, available now %s (wal %d)", what, scaled(o.AvailableAfter.Big()), committed.WALSequence)
	case protocol.Placed:
		log.Printf("%s -> %s, filled %s resting %s (wal %d)", what, o.Disposition,
			scaledU64(o.FilledQuantity), scaledU64(o.RestingQuantity), committed.WALSequence)
	case protocol.Cancelled:
		log.Printf("%s -> cancelled, released %s (wal %d)", what, scaled(o.ReleasedAmount.Big()), committed.WALSequence)
	case protocol.Rejected:
		log.Fatalf("%s -> REJECTED: %s (detail %d)", what, o.Reason, o.Detail)
	default:
		log.Printf("%s -> %T (wal %d)", what, o, committed.WALSequence)
	}
}

func reportBalance(c *gateway.Client, who string, account uint64, asset uint32, symbol string) {
	balance, err := c.Balance(account, asset)
	if err != nil {
		log.Printf("%s balance %s: %v", who, symbol, err)
		return
	}
	log.Printf("%s account %d: %s %s available, %s reserved (durable wal %d)",
		who, account, scaled(balance.Available.Big()), symbol, scaled(balance.Reserved.Big()), balance.WALSequence)
}

func consumeMarketData(feed *gateway.Feed) {
	var gaps gateway.GapTracker
	for {
		frame, err := feed.ReadMarketEvent()
		if err != nil {
			return // socket closed on shutdown
		}
		if missed, reset := gaps.Observe(frame.StreamEpoch, frame.PacketSequence); reset {
			log.Printf("[market] stream epoch changed to %d; re-snapshot required", frame.StreamEpoch)
		} else if missed > 0 {
			log.Printf("[market] missed %d packet(s) before #%d", missed, frame.PacketSequence)
		}
		switch e := frame.Event.(type) {
		case protocol.Trade:
			log.Printf("[market] TRADE market %d: %s aggressor, %s @ %s (maker %d/%d, taker %d/%d)",
				e.MarketID, e.AggressorSide, scaledU64(e.Quantity), scaledU64(e.Price),
				e.MakerClientID, e.MakerOrderSequence, e.TakerClientID, e.TakerOrderSequence)
		case protocol.OrderRested:
			log.Printf("[market] RESTED market %d: %s %s @ %s (order %d/%d)",
				e.MarketID, e.Side, scaledU64(e.Quantity), scaledU64(e.Price), e.OrderClientID, e.OrderSequence)
		case protocol.OrderCancelled:
			log.Printf("[market] CANCELLED market %d: %s removed (order %d/%d)",
				e.MarketID, scaledU64(e.CancelledQuantity), e.OrderClientID, e.OrderSequence)
		}
	}
}

func consumePrivateData(feed *gateway.Feed) {
	var gaps gateway.GapTracker
	for {
		frame, err := feed.ReadPrivateEvent()
		if err != nil {
			return
		}
		if missed, reset := gaps.Observe(frame.StreamEpoch, frame.PacketSequence); reset {
			log.Printf("[private] stream epoch changed to %d; re-snapshot required", frame.StreamEpoch)
		} else if missed > 0 {
			log.Printf("[private] missed %d packet(s) before #%d", missed, frame.PacketSequence)
		}
		switch e := frame.Event.(type) {
		case protocol.FundingEvent:
			log.Printf("[private] FUNDING account %d: %s %s of asset %d",
				e.AccountID, e.Direction, scaled(e.Amount.Big()), e.AssetID)
		case protocol.Reserved:
			log.Printf("[private] RESERVED account %d: %s of asset %d for order %d/%d",
				e.AccountID, scaled(e.Amount.Big()), e.AssetID, e.OrderClientID, e.OrderSequence)
		case protocol.Released:
			log.Printf("[private] RELEASED account %d: %s of asset %d for order %d/%d",
				e.AccountID, scaled(e.Amount.Big()), e.AssetID, e.OrderClientID, e.OrderSequence)
		case protocol.Fill:
			log.Printf("[private] FILL account %d (%s %s): debit %s of asset %d, credit %s of asset %d @ %s",
				e.AccountID, e.Side, e.Liquidity, scaled(e.DebitedAmount.Big()), e.DebitedAssetID,
				scaled(e.CreditedAmount.Big()), e.CreditedAssetID, scaledU64(e.Price))
		}
	}
}

// scaled renders a 1e8 fixed-point amount as a trimmed decimal string.
func scaled(v *big.Int) string {
	q, r := new(big.Int), new(big.Int)
	q.QuoRem(v, big.NewInt(scale), r)
	frac := strings.TrimRight(pad8(r.Int64()), "0")
	if frac == "" {
		return q.String()
	}
	return q.String() + "." + frac
}

func scaledU64(v uint64) string { return scaled(new(big.Int).SetUint64(v)) }

func pad8(v int64) string {
	s := big.NewInt(v).String()
	for len(s) < 8 {
		s = "0" + s
	}
	return s
}
