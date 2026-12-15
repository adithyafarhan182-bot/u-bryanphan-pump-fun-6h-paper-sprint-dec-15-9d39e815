// Pump.fun 6H Paper Sprint bot — agent-fun/replay/v2
// Protocol: harness sends hello, then batch messages (events, marks, fills,
// account) each carrying a slot; we answer every batch with one reply whose
// orders echo that batch's seq. Deterministic: no clock, no randomness, no
// network. All timing comes from event timestamps inside the batch stream.
//
// Idea, from studying the dev window's shape (not its individual coins):
// chasing momentum on older coins buys local tops — most pump.fun coins
// dump within minutes and the ~2.5% round-trip fee hurdle eats the rest.
// The one systematically positive moment is a coin's first minute: when a
// fresh coin's real reserve jumps past ~1.5 SOL almost immediately (a
// committed creator / first-buyer bundle), follow-on buying usually
// carries it further before it fades. So this bot snipes that moment with
// a small order sized under the 1%-of-real-reserve cap, exits fast
// (take-profit, trailing give-back, stop-loss, hard time stop), and
// recycles into the next fresh coin. Breadth across dozens of launches
// meets the 20-coin round-trip guardrail naturally. A quiet-old-coin
// fallback only switches on if launches dry up and breadth falls behind.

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
const SNIPE_AGE_SEC = 25;        // only the launch moment itself; later is chasing
const SNIPE_MIN_REAL = 1.5;      // real reserve must jump past this, fast
const SNIPE_MAX_REAL = 8;        // beyond this the easy move is gone
const SNIPE_MAX_MULT = 1.45;     // price vs creation price ceiling
const ORDER_MIN_SOL = 0.012;     // above the 0.01 round-trip floor
const TAKE_PROFIT = 0.16;
const TRAIL_ARM = 0.10;          // trailing exit arms after +10%
const TRAIL_GIVEBACK = 0.06;     // sell if price falls 6% from the peak
const STOP_LOSS = -0.12;
const TIME_STOP_SEC = 110;
const DEAD_SEC = 60;             // held this long and not green: leave
const DEAD_PNL = 0.0;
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

  interface Cand { c: Coin; score: number; size: number; slip: number; }
  const cands: Cand[] = [];
  for (const c of coins.values()) {
    if (c.complete || c.price <= 0 || c.createT <= 0) continue;
    if (positions.has(c.mint) || pendingBuy.has(c.mint) || pendingSell.has(c.mint)) continue;
    if (c.entries >= MAX_ENTRIES_PER_MINT || nowT < c.cooldownUntil) continue;
    const age = nowT - c.createT;
    if (age < 0 || age > SNIPE_AGE_SEC) continue;         // first minute only
    if (nowT - c.lastT > 8 || !c.lastBuy) continue;       // still being bought
    if (c.realSol < SNIPE_MIN_REAL || c.realSol > SNIPE_MAX_REAL) continue;
    if (c.createPrice > 0 && c.price / c.createPrice > SNIPE_MAX_MULT) continue;
    // someone already dumping into the launch kills the follow-on
    const w = windowStats(c, 90);
    if (w.sellVol > 0.35 * Math.max(w.buyVol, 1e-9)) continue;
    // size: ~90% of the per-order reserve cap (reserve can dip by fill time)
    const capSol = (c.realSol * orderBpsCap) / 10000;
    const size = Math.min(capSol * 0.9, cashSol * 0.1);
    if (size < ORDER_MIN_SOL) continue;
    // prefer the freshest, most-committed launches
    const score = c.realSol - age * 0.05;
    cands.push({ c, score, size, slip: 700 }); // refuse to chase a pumped fill
  }

  // Fallback breadth: only if launches dried up and we are far behind the
  // 20-coin pace, take quiet established coins with buy-dominant flow.
  const elapsedH = startT > 0 ? (nowT - startT) / 3600 : 0;
  if (cands.length === 0 && elapsedH > 2 && boughtMints.size < 12) {
    for (const c of coins.values()) {
      if (c.complete || c.price <= 0) continue;
      if (positions.has(c.mint) || pendingBuy.has(c.mint) || pendingSell.has(c.mint)) continue;
      if (c.entries >= MAX_ENTRIES_PER_MINT || nowT < c.cooldownUntil) continue;
      if (nowT - c.firstT < 1800 || nowT - c.lastT > 12) continue;
      if (c.realSol < 2 || c.realSol > 40) continue;
      const past = priceAgo(c, 90);
      if (past <= 0) continue;
      const mom = c.price / past - 1;
      if (mom < -0.05 || mom > 0.15) continue;
      const w = windowStats(c, 60);
      if (w.buyVol < 0.2 || w.buyVol > 3 || w.buyers < 2) continue;
      if (w.buyVol / Math.max(1e-9, w.buyVol + w.sellVol) < 0.75) continue;
      const capSol = (c.realSol * orderBpsCap) / 10000;
      const size = Math.min(0.03, capSol * 0.9);
      if (size < ORDER_MIN_SOL) continue;
      cands.push({ c, score: mom, size, slip: 900 });
    }
  }

  cands.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
  for (const cand of cands.slice(0, Math.min(slotsFree, 3))) {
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
