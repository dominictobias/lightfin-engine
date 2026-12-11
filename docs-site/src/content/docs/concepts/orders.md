---
title: Orders and matching
description: Order types, priority, price protection, and market controls.
---

Lightfin trades against the best price first. Orders with the same price fill in arrival order. Prices and quantities support up to eight decimal places and are encoded as unsigned integers scaled by `100,000,000`. Prices must be multiples of the market's tick size, and quantities must be multiples of its lot size. Market limits and price collars also apply.

## Choose an order type

| Order | What happens |
| --- | --- |
| Limit GTC | Trades at the limit price or better. Any remainder rests. |
| Limit IOC | Trades at the limit price or better. Any remainder is cancelled. |
| Protected market IOC | Trades through the protection price. Any remainder is cancelled. |
| Limit or protected market FOK | Trades only if the whole quantity can fill within the price and work limits. |
| Post-only limit GTC | Rests only if it can avoid taking liquidity. |

GTC means good till cancelled, IOC means immediate or cancel, and FOK means fill or kill. A market order requires a strictly positive protection price. Lightfin uses cancel-newest self-trade prevention when enabled. The walk stops at a maker from the same account and keeps any fills already matched against other accounts.

## Change or cancel an order

An amendment atomically changes the price and working quantity of a resting order and keeps its identity. Reducing quantity at the same price keeps queue priority. A price change or size increase gets a new priority if the order still rests. The command receipt includes the pre-amend quantity, fills, and actual resting quantity.

Lightfin limits the amount of work a single placement can spend walking makers. See the [protocol specification](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/protocol.md#order-work-limits) for exact budgets and rejection codes.

## Run a market

Define markets in the venue TOML or issue a sequenced listing command from a gateway with market-administration permission. A paused market rejects new orders and still accepts cancellations. Retirement requires an empty book. Lightfin reserves retired IDs and symbols.

Keep your instrument catalog alongside your venue ledger. Use the same Lightfin market ID to look up quote and base assets, contract multipliers, or other settlement rules. See [venue integration](../venue-integration/).
