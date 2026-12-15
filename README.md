# Pump.fun 6H Paper Sprint — selective momentum bot

[![make.fun bounty](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/adithyafarhan182-bot/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/adithyafarhan182-bot/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)

Entry for the make.fun bounty
[Pump.fun 6H Paper Sprint (Dec 15): Free Entry, Top 10 Paid](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
($2.00, top 10 paid). New to make.fun? Join via
[make.fun/r/mgwpv082](https://make.fun/r/mgwpv082).

## What it does

A deterministic paper-trading bot for the `agent-fun/replay/v2` protocol:
the harness sends a `hello`, then `batch` messages (events, marks, fills,
account, each with a slot), and the bot answers every batch with one reply
echoing its seq and carrying its orders. No network, no secrets, no clock —
all timing comes from event timestamps, so two runs are byte-identical.

## Strategy

- **Selective momentum continuation.** A coin is bought only when its price
  is up roughly 4–45% over the last ~90 seconds (enough to clear the
  ~2.5% round-trip fee hurdle, not so much that it is exhausted), it is
  not already rolling over in the last 20 seconds, and recent flow backs
  the move: at least ~62% of the last minute's volume is buys, with
  several distinct buyers rather than one wallet.
- **Sane curves only.** Real reserve between 3 and 74 SOL: below that the
  curve is too thin and rug-prone, near completion there is little
  headroom left. Completed coins are never bought and are sold at once.
- **Small orders.** Target 0.3 SOL, always under ~90% of the
  1%-of-real-reserve per-order cap and above the 0.01 SOL round-trip
  floor; at most 5 open positions and 2 new buys per batch.
- **Fast exits.** Take-profit +18%, a trailing exit that arms at +10% and
  sells on a 6% give-back from the peak, stop-loss −9%, a 4-minute time
  stop, and a dead-money exit for positions that go nowhere. Capital
  recycles into fresh coins, which is how the 20-coin round-trip
  guardrail is met — by breadth, not by forcing late trades. If breadth
  falls behind the pace needed for 20 coins in 6 hours, entry thresholds
  relax a notch instead of chasing bad trades at the end.
- **Defensive protocol handling.** Unknown fields are ignored, empty
  batches get an empty reply, fills and the account snapshot reconcile
  positions, and pending orders are tracked so nothing is double-bought
  or double-sold while the 2-slot latency plays out.

## Run

`main.ts` runs on Node 22.18+ as-is (the grader's runtime); it reads
NDJSON on stdin and writes one reply line per batch on stdout.
