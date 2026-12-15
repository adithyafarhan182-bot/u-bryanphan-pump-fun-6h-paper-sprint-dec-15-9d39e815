// Pump.fun 6H Paper Sprint bot — agent-fun/replay/v2
// Protocol: harness sends hello, then batch messages (events, marks, fills,
// account) each carrying a slot; we answer every batch with one reply whose
// orders echo that batch's seq. Deterministic: no clock, no randomness, no
// network. All timing comes from event timestamps inside the batch stream.
//
// Idea, from studying the dev window's shape (not its individual coins)
// and from grade-local runs: pump.fun coins mostly dump within minutes,
// launch bundles pump and fade inside a slot or two (before a 2-slot
// latency fill can capture them), and the ~2.5% round-trip fee hurdle
// makes frequent trading systematically negative. The least-bad, near-
// breakeven setups are selective ones — young coins still trending up
// minutes after launch with buy-dominant flow, quiet established coins
// with buy-dominant flow, and washed-out coins whose flow turns back to
// buys. So this bot trades rarely on purpose: a pacing budget of roughly
// five entries per hour (enough for the 20-coin guardrail in 6 hours,
// with headroom), only the best-scoring candidate at a time, moderate
// size under the 1%-of-real-reserve cap, and exits that let a winner run
// to +20% while cutting losers at -12% or five minutes. If breadth falls
// behind pace late in the window, thresholds relax instead of forcing
// trades early.

type Order =
  | { side: "buy"; client_id: string; mint: string; quote_lamports: string; max_slippage_bps: number }
  | { side: "sell"; client_id: string; mint: string; token_amount: string; max_slippage_bps: number };

interface Snap { t: number; price: number; }
interface TradeRec { t: number; buy: boolean; sol: number; user: string; }

interface Coin {
  mint: string;
  firstT: number;
  lastT: number;
  price: number;          // SOL per token (virtual reserves ratio)
  realSol: number;        // real quote reserve, SOL
  snaps: Snap[];          // throttled price history
  trades: TradeRec[];     // recent trades, pruned to ~10 minutes
  complete: boolean;
  entries: number;        // times we bought this mint
  cooldownUntil: number;  // timestamp before which we will not re-enter
  createT: number;        // CreateEvent timestamp, 0 if never seen created
  createPrice: number;    // price at creation
  lastBuy: boolean;       // was the latest trade a buy?
}

interface Pos {
  mint: string;
  entryT: number;
  entryPrice: number;     // SOL per token paid (quote / tokens, fee incl. approx)
  peakPrice: number;
  costSol: number;
}

const LAMPORTS = 1e9;

// ---- strategy constants (tuned on dev grade-local, kept round for the
// unseen final window; nothing here is fitted to individual coins) ----
const ORDER_MIN_SOL = 0.02;      // above the 0.01 round-trip floor
const ORDER_MAX_SOL = 0.06;      // fixed tx fees argue against tiny orders
const TAKE_PROFIT = 0.11;
const TRAIL_ARM = 0.07;          // trailing exit arms after +7%
const TRAIL_GIVEBACK = 0.04;     // sell if price falls 4% from the peak
const STOP_LOSS = -0.07;
const TIME_STOP_SEC = 160;
const DEAD_SEC = 85;             // held this long and barely green: leave
const DEAD_PNL = 0.01;
const COOLDOWN_SEC = 240;
const MAX_ENTRIES_PER_MINT = 1;

const coins = new Map<string, Coin>();
const positions = new Map<string, Pos>();
const pendingBuy = new Map<string, number>();   // mint -> decided timestamp
const pendingSell = new Map<string, number>();
const boughtMints = new Set<string>();          // distinct mints bought >= 0.01 SOL
let cashSol = 10;
let maxOpen = 5;
let maxOrdersPerBatch = 16;
let orderBpsCap = 100;
let nowT = 0;          // latest event timestamp seen
let startT = 0;        // first event timestamp seen
let clientSeq = 0;
let lastSlot = 0;

function num(v: unknown): number {
  const n = typeof v === "string" ? Number(v) : typeof v === "number" ? v : NaN;
  return Number.isFinite(n) ? n : 0;
}

function coinFor(mint: string, t: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = { mint, firstT: t, lastT: t, price: 0, realSol: 0, snaps: [], trades: [],
          complete: false, entries: 0, cooldownUntil: 0,
          createT: 0, createPrice: 0, lastBuy: false };
    coins.set(mint, c);
  }
  return c;
}

// price `sec` seconds ago (oldest snapshot at or before that time), or 0
function priceAgo(c: Coin, sec: number): number {
  const target = nowT - sec;
  let best = 0;
  for (const s of c.snaps) {
    if (s.t <= target) best = s.price;
    else break;
  }
  return best;
}

interface WindowStats { buyVol: number; sellVol: number; trades: number; buyers: number; }
function windowStats(c: Coin, sec: number): WindowStats {
  const from = nowT - sec;
  let buyVol = 0, sellVol = 0, trades = 0;
  const buyers = new Set<string>();
  for (let i = c.trades.length - 1; i >= 0; i--) {
    const tr = c.trades[i];
    if (tr.t < from) break;
    trades++;
    if (tr.buy) { buyVol += tr.sol; buyers.add(tr.user); }
    else sellVol += tr.sol;
  }
  return { buyVol, sellVol, trades, buyers: buyers.size };
}

function ingestEvent(ev: any): void {
  if (!ev || typeof ev !== "object") return;
  const t = num(ev.timestamp);
  if (t > 0) {
    if (startT === 0) startT = t;
    if (t > nowT) nowT = t;
  }
  const mint = typeof ev.mint === "string" ? ev.mint : "";
  if (!mint) return;
  if (ev.event === "CreateEvent") {
    const c = coinFor(mint, t || nowT);
    const vt = num(ev.virtual_token_reserves), vs = num(ev.virtual_sol_reserves) || num(ev.virtual_quote_reserves);
    if (vt > 0 && vs > 0) { c.price = vs / LAMPORTS / vt; c.createPrice = c.price; }
    c.createT = t || nowT;
    c.lastT = t || nowT;
    return;
  }
  if (ev.event === "CompleteEvent") {
    coinFor(mint, t || nowT).complete = true;
    return;
  }
  if (ev.event !== "TradeEvent") return;
  const c = coinFor(mint, t || nowT);
  const vt = num(ev.virtual_token_reserves);
  const vs = num(ev.virtual_sol_reserves) || num(ev.virtual_quote_reserves);
  if (vt > 0 && vs > 0) c.price = vs / LAMPORTS / vt; // SOL per token base unit
  const real = num(ev.real_sol_reserves) || num(ev.real_quote_reserves);
  if (real > 0) c.realSol = real / LAMPORTS;
  c.lastT = t || nowT;
  c.lastBuy = ev.is_buy === true;
  c.trades.push({ t: t || nowT, buy: ev.is_buy === true,
                  sol: num(ev.sol_amount) / LAMPORTS,
                  user: typeof ev.user === "string" ? ev.user : "" });
  // throttle snapshots to one per ~4s, keep ~12 minutes
  const last = c.snaps[c.snaps.length - 1];
  if (c.price > 0 && (!last || nowT - last.t >= 4)) c.snaps.push({ t: nowT, price: c.price });
  while (c.snaps.length > 0 && c.snaps[0].t < nowT - 720) c.snaps.shift();
  while (c.trades.length > 0 && c.trades[0].t < nowT - 600) c.trades.shift();
}

function ingestFill(f: any): void {
  if (!f || typeof f !== "object" || typeof f.mint !== "string") return;
  const mint: string = f.mint;
  if (f.side === "buy") pendingBuy.delete(mint); else pendingSell.delete(mint);
  if (f.status !== "filled") {
    // a failed/rejected buy should not instantly retry the same coin
    if (f.side === "buy") coinFor(mint, nowT).cooldownUntil = nowT + 60;
    return;
  }
  const quote = num(f.quote_lamports) / LAMPORTS;
  const tokens = num(f.token_amount);
  if (f.side === "buy") {
    if (quote >= 0.01) boughtMints.add(mint);
    const c = coins.get(mint);
    if (c) c.entries++;
    positions.set(mint, {
      mint, entryT: nowT,
      entryPrice: tokens > 0 ? quote / tokens : (c ? c.price : 0),
      peakPrice: c ? c.price : 0,
      costSol: quote,
    });
  } else {
    positions.delete(mint);
    const c = coins.get(mint);
    if (c) c.cooldownUntil = nowT + COOLDOWN_SEC;
  }
}

function syncAccount(account: any): void {
  if (!account || typeof account !== "object") return;
  cashSol = num(account.cash_lamports) / LAMPORTS;
  const held = new Set<string>();
  if (Array.isArray(account.positions)) {
    for (const p of account.positions) {
      if (!p || typeof p.mint !== "string" || num(p.token_amount) <= 0) continue;
      held.add(p.mint);
      if (!positions.has(p.mint)) {
        // position we did not see fill (defensive): anchor on cost basis
        const tokens = num(p.token_amount);
        const cost = num(p.cost_lamports) / LAMPORTS;
        const c = coins.get(p.mint);
        positions.set(p.mint, { mint: p.mint, entryT: nowT,
          entryPrice: tokens > 0 ? cost / tokens : (c ? c.price : 0),
          peakPrice: c ? c.price : 0, costSol: cost });
      }
    }
  }
  for (const mint of [...positions.keys()]) {
    if (!held.has(mint) && !pendingBuy.has(mint)) positions.delete(mint);
  }
}

function exitOrders(account: any, budget: number): Order[] {
  const orders: Order[] = [];
  if (!account || !Array.isArray(account.positions)) return orders;
  for (const p of account.positions) {
    if (orders.length >= budget) break;
    if (!p || typeof p.mint !== "string") continue;
    const tokens = typeof p.token_amount === "string" ? p.token_amount : String(p.token_amount ?? "0");
    if (num(tokens) <= 0 || pendingSell.has(p.mint)) continue;
    const pos = positions.get(p.mint);
    const c = coins.get(p.mint);
    const price = c && c.price > 0 ? c.price : 0;
    if (pos && price > pos.peakPrice) pos.peakPrice = price;
    let sell = false;
    if (c && c.complete) sell = true;
    else if (pos && pos.entryPrice > 0 && price > 0) {
      const pnl = price / pos.entryPrice - 1;
      const peakPnl = pos.peakPrice / pos.entryPrice - 1;
      const held = nowT - pos.entryT;
      if (pnl >= TAKE_PROFIT) sell = true;
      else if (pnl <= STOP_LOSS) sell = true;
      else if (peakPnl >= TRAIL_ARM && price <= pos.peakPrice * (1 - TRAIL_GIVEBACK)) sell = true;
      else if (held >= TIME_STOP_SEC) sell = true;
      else if (held >= DEAD_SEC && pnl < DEAD_PNL) sell = true;
      else if (c && nowT - c.lastT > 90 && held > 60) sell = true; // coin went quiet
    } else if (pos && nowT - pos.entryT >= TIME_STOP_SEC) sell = true;
    if (sell) {
      pendingSell.set(p.mint, nowT);
      orders.push({ side: "sell", client_id: `s${++clientSeq}`, mint: p.mint,
                    token_amount: tokens, max_slippage_bps: 2500 });
    }
  }
  return orders;
}

function entryOrders(budget: number): Order[] {
  const orders: Order[] = [];
  const openCount = positions.size + pendingBuy.size;
  const slotsFree = Math.min(maxOpen - openCount, budget);
  if (slotsFree <= 0 || cashSol < ORDER_MIN_SOL + 0.01) return orders;

  // Pacing budget: about five entries an hour. Frequent trading pays the
  // fee hurdle over and over; this pace clears the 20-coin guardrail in
  // six hours with headroom while only taking the best setup available.
  const elapsedH = startT > 0 ? (nowT - startT) / 3600 : 0;
  const behind = elapsedH > 2 && boughtMints.size < elapsedH * 3.2;
  const budgetCount = behind ? 30 : 3 + elapsedH * 4;
  if (boughtMints.size + pendingBuy.size >= budgetCount) return orders;
  const shareRelax = behind ? 0.10 : 0.03;

  interface Cand { c: Coin; score: number; size: number; slip: number; }
  const cands: Cand[] = [];
  for (const c of coins.values()) {
    if (c.complete || c.price <= 0) continue;
    if (positions.has(c.mint) || pendingBuy.has(c.mint) || pendingSell.has(c.mint)) continue;
    if (c.entries >= MAX_ENTRIES_PER_MINT || nowT < c.cooldownUntil) continue;
    if (nowT - c.lastT > 15) continue;                    // must be trading now
    if (c.realSol < 2.5 || c.realSol > 60) continue;
    const age = nowT - (c.createT > 0 ? c.createT : c.firstT);
    const p60 = priceAgo(c, 60), p300 = priceAgo(c, 300);
    if (p60 <= 0 || p300 <= 0) continue;
    const mom60 = c.price / p60 - 1;
    const mom300 = c.price / p300 - 1;
    const w = windowStats(c, 60);
    if (w.buyers < 2) continue;
    const share = w.buyVol / Math.max(1e-9, w.buyVol + w.sellVol);

    // Three setups, best first. Scores are comparable across setups.
    let score = -Infinity;
    if (age >= 120 && age <= 900 && mom300 > 0.15 && mom300 < 0.9
        && mom60 > -0.03 && share > 0.60 - shareRelax && w.buyVol > 0.4) {
      score = 3 + Math.min(mom300, 0.5) + share;          // young, still trending
    } else if (age > 1800 && share > 0.75 - shareRelax
        && w.buyVol > 0.2 && w.buyVol < 3 && mom60 > -0.05 && mom60 < 0.15) {
      score = 2 + share + Math.min(w.buyers, 8) / 16;     // quiet, buy-dominant
    } else if (age > 600 && mom300 < -0.08 && mom300 > -0.25
        && share > 0.65 - shareRelax && w.buyVol > 0.3 && mom60 > -0.02) {
      score = 1 + share;                                   // washed out, flow turning
    }
    if (!Number.isFinite(score)) continue;
    const capSol = (c.realSol * orderBpsCap) / 10000;
    const size = Math.min(ORDER_MAX_SOL, capSol * 0.9, cashSol * 0.05);
    if (size < ORDER_MIN_SOL) continue;
    cands.push({ c, score, size, slip: 600 });
  }

  cands.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
  for (const cand of cands.slice(0, Math.min(slotsFree, 1))) {
    pendingBuy.set(cand.c.mint, nowT);
    orders.push({ side: "buy", client_id: `b${++clientSeq}`, mint: cand.c.mint,
                  quote_lamports: String(Math.floor(cand.size * LAMPORTS)),
                  max_slippage_bps: cand.slip });
  }
  return orders;
}

function prune(): void {
  if (coins.size < 4000) return;
  for (const [mint, c] of coins) {
    if (!positions.has(mint) && nowT - c.lastT > 1800) coins.delete(mint);
  }
  for (const [mint, t] of pendingBuy) if (nowT - t > 120) pendingBuy.delete(mint);
  for (const [mint, t] of pendingSell) if (nowT - t > 120) pendingSell.delete(mint);
}

// ---- NDJSON loop: hello -> batch... -> done; one reply per batch ----
let buffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  let idx: number;
  while ((idx = buffer.indexOf("\n")) >= 0) {
    const line = buffer.slice(0, idx).trim();
    buffer = buffer.slice(idx + 1);
    if (!line) continue;
    let msg: any;
    try { msg = JSON.parse(line); } catch { continue; }
    try { handle(msg); } catch { /* never crash on a malformed batch */ }
  }
});

function handle(msg: any): void {
  if (!msg || typeof msg !== "object") return;
  if (msg.type === "hello") {
    const caps = msg.caps ?? {};
    if (Number.isFinite(caps.max_open_positions)) maxOpen = caps.max_open_positions;
    if (Number.isFinite(caps.max_orders_per_batch)) maxOrdersPerBatch = caps.max_orders_per_batch;
    if (Number.isFinite(caps.max_order_bps_of_real_reserve)) orderBpsCap = caps.max_order_bps_of_real_reserve;
    if (msg.capital) cashSol = num(msg.capital.lamports) / LAMPORTS;
    return;
  }
  if (msg.type === "done") return;
  if (msg.type !== "batch") return;
  const seq = Number.isFinite(msg.seq) ? msg.seq : 0;
  if (Number.isFinite(msg.slot)) lastSlot = msg.slot;
  if (Array.isArray(msg.events)) for (const ev of msg.events) ingestEvent(ev);
  if (Array.isArray(msg.marks)) {
    for (const m of msg.marks) {
      if (!m || typeof m.mint !== "string") continue;
      const c = coins.get(m.mint);
      if (!c) continue;
      const vt = num(m.virtual_token_reserves), vq = num(m.virtual_quote_reserves);
      if (vt > 0 && vq > 0) c.price = vq / LAMPORTS / vt;
      const rq = num(m.real_quote_reserves);
      if (rq > 0) c.realSol = rq / LAMPORTS;
    }
  }
  if (Array.isArray(msg.fills)) for (const f of msg.fills) ingestFill(f);
  syncAccount(msg.account);
  prune();

  const orders: Order[] = [];
  orders.push(...exitOrders(msg.account, maxOrdersPerBatch));
  if (orders.length < maxOrdersPerBatch) {
    orders.push(...entryOrders(maxOrdersPerBatch - orders.length));
  }
  const reply = JSON.stringify({ type: "reply", seq, orders: orders.slice(0, maxOrdersPerBatch) });
  process.stdout.write(reply + "\n");
}
