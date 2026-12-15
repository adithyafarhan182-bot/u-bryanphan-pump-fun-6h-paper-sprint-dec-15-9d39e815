// Pump.fun 6H Paper Sprint bot — agent-fun/replay/v2
// Protocol: harness sends hello, then batch messages (events, marks, fills,
// account) each carrying a slot; we answer every batch with one reply whose
// orders echo that batch's seq. Deterministic: no clock, no randomness, no
// network. All timing comes from event timestamps inside the batch stream.
//
// Idea: short-horizon momentum continuation on the bonding curve, but only
// where several independent buyers are pushing volume up and the price has
// already moved enough to clear the ~2.5% round-trip fee hurdle. Small
// orders (well under the 1%-of-real-reserve cap), fast exits: take-profit,
// trailing give-back, stop-loss and a hard time stop, so capital recycles
// into fresh coins and the 20-coin round-trip guardrail is met by breadth,
// not by forcing late trades.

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
const MIN_REAL_SOL = 3;          // below this the curve is too thin / rug-prone
const MAX_REAL_SOL = 74;         // near-complete curves have little headroom
const MOM_MIN = 0.04;            // +4% over the lookback: clears fees with room
const MOM_MAX = 0.45;            // beyond this it is usually exhaustion
const LOOKBACK_SEC = 90;
const BUY_SHARE_MIN = 0.62;      // share of recent volume that is buys
const BUY_VOL_MIN = 0.8;         // SOL of buy volume in the recent window
const TRADES_MIN = 6;
const BUYERS_MIN = 4;            // distinct buyers, not one wallet wash
const ORDER_SOL = 0.3;           // target size before the reserve cap
const ORDER_MIN_SOL = 0.03;      // comfortably above the 0.01 round-trip floor
const TAKE_PROFIT = 0.18;
const TRAIL_ARM = 0.10;          // trailing exit arms after +10%
const TRAIL_GIVEBACK = 0.06;     // sell if price falls 6% from the peak
const STOP_LOSS = -0.09;
const TIME_STOP_SEC = 240;
const DEAD_SEC = 130;            // held this long and barely green: leave
const DEAD_PNL = 0.02;
const COOLDOWN_SEC = 240;
const MAX_ENTRIES_PER_MINT = 2;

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
          complete: false, entries: 0, cooldownUntil: 0 };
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
    if (vt > 0 && vs > 0) c.price = vs / vt;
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
  if (vt > 0 && vs > 0) c.price = vs / vt;
  const real = num(ev.real_sol_reserves) || num(ev.real_quote_reserves);
  if (real > 0) c.realSol = real / LAMPORTS;
  c.lastT = t || nowT;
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

  // Breadth pace: the guardrail needs 20 distinct round trips in 6 hours.
  // If we are behind pace, relax thresholds a notch rather than forcing
  // bad trades at the end.
  const elapsedH = startT > 0 ? (nowT - startT) / 3600 : 0;
  const behind = elapsedH > 1.5 && boughtMints.size < elapsedH * 4;
  const farBehind = elapsedH > 2.5 && boughtMints.size < elapsedH * 2.5;
  const momMin = farBehind ? 0.015 : behind ? 0.025 : MOM_MIN;
  const shareMin = farBehind ? 0.54 : behind ? 0.58 : BUY_SHARE_MIN;
  const volMin = farBehind ? 0.35 : behind ? 0.55 : BUY_VOL_MIN;
  const buyersMin = farBehind ? 3 : BUYERS_MIN;

  interface Cand { c: Coin; score: number; size: number; }
  const cands: Cand[] = [];
  for (const c of coins.values()) {
    if (c.complete || c.price <= 0) continue;
    if (positions.has(c.mint) || pendingBuy.has(c.mint) || pendingSell.has(c.mint)) continue;
    if (c.entries >= MAX_ENTRIES_PER_MINT || nowT < c.cooldownUntil) continue;
    if (nowT - c.lastT > 12) continue;                    // must be trading now
    if (c.realSol < MIN_REAL_SOL || c.realSol > MAX_REAL_SOL) continue;
    if (nowT - c.firstT < 25 && c.trades.length < 10) continue; // let it prove itself
    const past = priceAgo(c, LOOKBACK_SEC) || priceAgo(c, 45);
    if (past <= 0) continue;
    const mom = c.price / past - 1;
    if (mom < momMin || mom > MOM_MAX) continue;
    const recentPast = priceAgo(c, 20);
    if (recentPast > 0 && c.price / recentPast - 1 < -0.025) continue; // already rolling over
    const w = windowStats(c, 60);
    if (w.trades < TRADES_MIN || w.buyers < buyersMin) continue;
    if (w.buyVol < volMin) continue;
    const share = w.buyVol / Math.max(1e-9, w.buyVol + w.sellVol);
    if (share < shareMin) continue;
    // size: target, but never above ~90% of the per-order reserve cap
    const capSol = (c.realSol * orderBpsCap) / 10000;
    const size = Math.min(ORDER_SOL, capSol * 0.9, cashSol * 0.2);
    if (size < ORDER_MIN_SOL) continue;
    // score: momentum quality, breadth and flow, penalising extension
    const score = Math.min(mom, 0.25) * 2 + share + Math.min(w.buyers, 12) / 12
                + Math.min(w.buyVol, 6) / 6 - Math.max(0, mom - 0.25);
    cands.push({ c, score, size });
  }
  cands.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
  for (const cand of cands.slice(0, Math.min(slotsFree, 2))) {
    pendingBuy.set(cand.c.mint, nowT);
    orders.push({ side: "buy", client_id: `b${++clientSeq}`, mint: cand.c.mint,
                  quote_lamports: String(Math.floor(cand.size * LAMPORTS)),
                  max_slippage_bps: 900 });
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
      if (vt > 0 && vq > 0) c.price = vq / vt;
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
