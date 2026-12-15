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

Studying the dev window (and grading early versions locally) showed the
usual traps clearly: most pump.fun coins dump within minutes, launch
bundles pump and fade inside a slot or two — before a 2-slot-latency fill
can capture them — and the ~2.5% round-trip fee hurdle makes frequent
trading systematically negative. So this bot trades rarely on purpose.

- **Pacing budget.** Roughly four entries per hour at most, only the
  single best-scoring candidate at a time. That clears the 20-coin
  round-trip guardrail in six hours with headroom without paying the fee
  hurdle over and over. If breadth falls behind the pace needed for 20
  coins, flow thresholds relax a notch instead of forcing trades early.
- **Three selective setups**, all requiring buy-dominant recent flow from
  at least two distinct buyers and a real reserve of 2.5–60 SOL:
  young coins (2–15 minutes old) still trending up over five minutes;
  quiet established coins (over 30 minutes old) with strongly
  buy-dominant flow; and washed-out coins down 8–25% over five minutes
  whose flow has turned back to buys. Completed coins are never bought
  and are sold at once; each mint is traded at most once.
- **Small orders.** At most 0.035 SOL, always under ~90% of the
  1%-of-real-reserve per-order cap and above the 0.01 SOL round-trip
  floor, with a 6% slippage cap so a pumped fill is refused rather than
  chased.
- **Fast exits.** Take-profit +11%, a trailing exit that arms at +7% and
  sells on a 4% give-back from the peak, stop-loss −7%, a 160-second
  time stop, and a dead-money exit for positions that go nowhere.
- **Defensive protocol handling.** Unknown fields are ignored, empty
  batches get an empty reply, fills and the account snapshot reconcile
  positions, and pending orders are tracked so nothing is double-bought
  or double-sold while the 2-slot latency plays out.

Local dev grading (process driver, no transcripts attached) is mildly
negative, as it is for every frequent-trading variant tried — the design
goal is to stay close to breakeven with enough breadth and variance to
finish above zero in the unseen final window, rather than to overfit the
dev coins.

## Run

`main.ts` runs on Node 22.18+ as-is (the grader's runtime); it reads
NDJSON on stdin and writes one reply line per batch on stdout.
