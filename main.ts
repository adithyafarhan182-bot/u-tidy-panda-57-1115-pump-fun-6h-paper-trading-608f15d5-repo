// Selective momentum paper-trading bot for agent-fun/replay/v2 (hello / batch / orders / slot).
// Standalone: speaks newline-delimited JSON on stdin/stdout, no imports, no network,
// no randomness, no wall clock. Every decision is a pure function of the event stream,
// so the two verification runs produce byte-identical order logs.
//
// Idea: pump.fun curves mostly die. The ones that pay share a shape before they move:
// broad demand (many distinct buyers, not one wallet), buy flow clearly dominating
// sell flow, real SOL reserve already meaningful (so an order can be sized in absolute
// SOL, not dust), price rising but not yet vertical, and a creator who has not sold.
// We buy only that shape, size well under the 1%-of-real-reserve cap to keep our own
// price impact below the fee load, and leave on take-profit, a trailing stop once a
// move is real, a hard stop, a creator sell, flow reversal, or a time stop.
// Breadth pacing relaxes entry quality late in the window only if the distinct-coin
// guardrail is still at risk; it never forces a trade into a dead curve.

type AnyObj = Record<string, any>;

const LAMPORTS = 1_000_000_000;

// ---- tunable parameters (seconds are event-timestamp seconds) ----
const P = {
  // entry shape
  minAgeSec: 20,          // ignore the first seconds of a curve (bundler snipes)
  maxAgeSec: 6 * 3600,    // older curves can still qualify if flow is fresh
  minRealSol: 3,          // real reserve floor: order size and exit liquidity
  maxRealSol: 88,         // near graduation the curve is about to complete
  minTrades: 8,
  windowSec: 240,         // recent-flow window
  minBuyers: 4,           // distinct buyers inside the window
  minBuyCount: 6,
  minBuySellRatio: 1.6,   // buy SOL / (sell SOL + epsilon) inside the window
  minNetFlowSol: 0.3,     // net buy SOL inside the window
  maxSingleBuyShare: 0.42, // one wallet may not be most of the demand
  minPriceUp: 0.15,       // price vs window start: a real move already underway...
  maxPriceUp: 0.6,        // ...but not already vertical
  maxOffPeak: 0.05,       // not rolling over from the window peak
  // sizing
  targetSol: 0.55,        // desired order size
  reserveFrac: 0.009,     // 0.9% of real reserve (harness cap is 1%)
  minOrderSol: 0.02,      // comfortably above the 0.01 round-trip guardrail
  maxDeployFrac: 0.75,    // of starting capital across open positions
  // exits
  takeProfit: 0.22,
  trailArm: 0.04,         // trailing stop arms after +4% peak
  trailGiveBack: 0.12,    // wide give-back: pump moves are noisy, cut only real rollovers
  stopLoss: -0.15,
  softTimeSec: 10 * 60,   // if not meaningfully green by then, leave
  softTimeMinGain: 0.025,
  hardTimeSec: 30 * 60,
  // pacing / breadth
  guardrailCoins: 24,     // aim a little above the 20-coin minimum
  windowHoursSec: 6 * 3600, // final window length, for breadth pacing
  cooldownSec: 25 * 60,   // before re-entering the same mint
  maxEntriesPerMint: 2,
  buySlippageBps: 600,
  sellSlippageBps: 900,
};

interface FlowTick { t: number; buy: boolean; sol: number; user: string; price: number }

interface Coin {
  mint: string;
  creator: string;
  createdT: number;       // event time first seen / created
  lastT: number;
  trades: number;
  price: number;          // virtual SOL / virtual token, SOL per token unit (scaled)
  peakWindowPrice: number;
  realSol: number;
  virtualSol: number;
  creatorSold: boolean;
  complete: boolean;
  ticks: FlowTick[];      // recent window only
  entries: number;
  lastExitT: number;
  banned: boolean;
}

interface Position {
  mint: string;
  entryT: number;
  entryPrice: number;     // curve price at decision time
  peakPrice: number;
  spentSol: number;
  pendingSell: boolean;
  pendingBuy: boolean;
}

const coins = new Map<string, Coin>();
const positions = new Map<string, Position>();
const pendingBuys = new Map<string, string>();  // client_id -> mint
const pendingSells = new Map<string, string>();
const roundTripped = new Set<string>();
let capitalSol = 10;
let cashSol = 10;
let maxOpen = 5;
let maxOrdersPerBatch = 16;
let firstT = -1;
let nowT = 0;
let orderSeq = 0;
let deployedSol = 0;

function num(v: unknown): number {
  const n = typeof v === 'string' ? Number(v) : (v as number);
  return Number.isFinite(n) ? n : 0;
}

function getCoin(mint: string, t: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint, creator: '', createdT: t, lastT: t, trades: 0, price: 0,
      peakWindowPrice: 0, realSol: 0, virtualSol: 0, creatorSold: false,
      complete: false, ticks: [], entries: 0, lastExitT: -1e9, banned: false,
    };
    coins.set(mint, c);
  }
  return c;
}

function prune(c: Coin): void {
  const cutoff = nowT - P.windowSec;
  let i = 0;
  while (i < c.ticks.length && c.ticks[i].t < cutoff) i++;
  if (i > 0) c.ticks.splice(0, i);
}

interface Flow {
  buyers: number; buyCount: number; sellCount: number;
  buySol: number; sellSol: number; maxBuy: number;
  startPrice: number; peakPrice: number;
}

function flowOf(c: Coin): Flow {
  const buyers = new Set<string>();
  let buyCount = 0, sellCount = 0, buySol = 0, sellSol = 0, maxBuy = 0, peak = 0;
  for (const tk of c.ticks) {
    if (tk.price > peak) peak = tk.price;
    if (tk.buy) {
      buyCount++; buySol += tk.sol; buyers.add(tk.user);
      if (tk.sol > maxBuy) maxBuy = tk.sol;
    } else {
      sellCount++; sellSol += tk.sol;
    }
  }
  return {
    buyers: buyers.size, buyCount, sellCount, buySol, sellSol, maxBuy,
    startPrice: c.ticks.length ? c.ticks[0].price : c.price, peakPrice: peak,
  };
}

// Entry score: >0 qualifies; higher is better. Relaxation only loosens the
// breadth/flow thresholds late in the window when the guardrail is at risk.
function entryScore(c: Coin, relax: number): number {
  if (c.complete || c.banned || c.creatorSold) return -1;
  if (positions.has(c.mint)) return -1;
  if (c.entries >= P.maxEntriesPerMint) return -1;
  if (nowT - c.lastExitT < P.cooldownSec) return -1;
  const age = nowT - c.createdT;
  if (age < P.minAgeSec || age > P.maxAgeSec) return -1;
  if (c.trades < P.minTrades) return -1;
  if (c.realSol < P.minRealSol * (1 - 0.6 * relax) || c.realSol > P.maxRealSol) return -1;
  if (c.price <= 0) return -1;
  prune(c);
  const f = flowOf(c);
  const minBuyers = Math.max(3, Math.round(P.minBuyers * (1 - 0.4 * relax)));
  const minRatio = P.minBuySellRatio * (1 - 0.35 * relax);
  const minNet = P.minNetFlowSol * (1 - 0.5 * relax);
  if (f.buyers < minBuyers) return -1;
  if (f.buyCount < Math.max(4, P.minBuyCount - Math.round(3 * relax))) return -1;
  if (f.buySol < minRatio * (f.sellSol + 0.05)) return -1;
  if (f.buySol - f.sellSol < minNet) return -1;
  if (f.buySol > 0 && f.maxBuy / f.buySol > P.maxSingleBuyShare + 0.2 * relax) return -1;
  if (f.startPrice <= 0) return -1;
  const up = c.price / f.startPrice - 1;
  if (up < P.minPriceUp * (1 - 0.6 * relax) || up > P.maxPriceUp) return -1;
  if (f.peakPrice > 0 && c.price < f.peakPrice * (1 - P.maxOffPeak)) return -1;
  // Rank: breadth and net flow first, moderate momentum, deeper reserve.
  const breadth = Math.min(f.buyers, 25) / 25;
  const flowScore = Math.min((f.buySol - f.sellSol) / 6, 1);
  const momScore = 1 - Math.min(Math.abs(up - 0.22) / 0.6, 1);
  const depthScore = Math.min(c.realSol / 55, 1);
  const fresh = roundTripped.has(c.mint) ? 0.82 : 1; // prefer new coins for breadth
  return (0.34 * breadth + 0.30 * flowScore + 0.20 * momScore + 0.16 * depthScore) * fresh;
}

function orderSizeSol(c: Coin): number {
  let size = Math.min(P.targetSol, P.reserveFrac * c.realSol);
  size = Math.min(size, cashSol * 0.35);
  const room = capitalSol * P.maxDeployFrac - deployedSol;
  size = Math.min(size, room);
  return size;
}

function exitReason(c: Coin, pos: Position): string | null {
  if (c.complete) return null; // harness closes it
  if (c.creatorSold) return 'creator-sold';
  if (c.price <= 0 || pos.entryPrice <= 0) return null;
  const gain = c.price / pos.entryPrice - 1;
  const held = nowT - pos.entryT;
  if (gain >= P.takeProfit) return 'take-profit';
  if (gain <= P.stopLoss) return 'stop-loss';
  const peakGain = pos.peakPrice / pos.entryPrice - 1;
  if (peakGain >= P.trailArm && c.price <= pos.peakPrice * (1 - P.trailGiveBack)) return 'trailing';
  // Flow reversal while underwater-ish: sellers took over the window.
  prune(c);
  const f = flowOf(c);
  if (held > 120 && gain < 0.02 && f.sellSol > 1.6 * (f.buySol + 0.05) && f.sellCount >= 5) return 'flow-reversal';
  if (held >= P.softTimeSec && gain < P.softTimeMinGain) return 'soft-time';
  if (held >= P.hardTimeSec) return 'hard-time';
  return null;
}

function handleHello(msg: AnyObj): void {
  capitalSol = num(msg.capital?.lamports) / LAMPORTS || 10;
  cashSol = capitalSol;
  maxOpen = Math.max(1, Math.floor(num(msg.caps?.max_open_positions)) || 5);
  maxOrdersPerBatch = Math.max(1, Math.floor(num(msg.caps?.max_orders_per_batch)) || 16);
}

function applyFill(fill: AnyObj): void {
  const mint = String(fill.mint ?? '');
  const c = coins.get(mint);
  if (fill.side === 'buy') {
    pendingBuys.delete(String(fill.client_id));
    const pos = positions.get(mint);
    if (fill.status === 'filled') {
      const spent = num(fill.quote_lamports) / LAMPORTS;
      if (pos) {
        deployedSol = Math.max(0, deployedSol - pos.spentSol + spent);
        pos.pendingBuy = false; pos.spentSol = spent;
      }
      if (c) c.entries += 1;
    } else if (pos && pos.pendingBuy) {
      deployedSol = Math.max(0, deployedSol - pos.spentSol);
      positions.delete(mint); // rejected/failed buy: no position
    }
  } else if (fill.side === 'sell') {
    pendingSells.delete(String(fill.client_id));
    const pos = positions.get(mint);
    if (fill.status === 'filled') {
      if (pos) deployedSol = Math.max(0, deployedSol - pos.spentSol);
      positions.delete(mint);
      roundTripped.add(mint);
      if (c) c.lastExitT = nowT;
    } else if (pos) {
      pos.pendingSell = false; // retry on a later batch
    }
  }
}

function applyEvent(ev: AnyObj, touched: Set<string>): void {
  const mint = String(ev.mint ?? '');
  if (!mint) return;
  const t = num(ev.timestamp) || num(ev.block_time) || nowT;
  if (t > 0) {
    if (firstT < 0) firstT = t;
    if (t > nowT) nowT = t;
  }
  const c = getCoin(mint, t);
  c.lastT = t;
  if (ev.event === 'CreateEvent') {
    c.creator = String(ev.creator ?? ev.user ?? '');
    c.createdT = t;
    const vSol = num(ev.virtual_quote_reserves) || num(ev.virtual_sol_reserves);
    const vTok = num(ev.virtual_token_reserves);
    if (vSol > 0 && vTok > 0) c.price = vSol / vTok;
    c.virtualSol = vSol / LAMPORTS;
    return;
  }
  if (ev.event === 'CompleteEvent') {
    c.complete = true;
    return;
  }
  if (ev.event !== 'TradeEvent') return;
  if (!c.creator) c.creator = String(ev.creator ?? '');
  c.trades += 1;
  const vSol = num(ev.virtual_quote_reserves) || num(ev.virtual_sol_reserves);
  const vTok = num(ev.virtual_token_reserves);
  const rSol = num(ev.real_quote_reserves) || num(ev.real_sol_reserves);
  if (vSol > 0 && vTok > 0) c.price = vSol / vTok;
  c.virtualSol = vSol / LAMPORTS;
  c.realSol = rSol / LAMPORTS;
  const isBuy = ev.is_buy === true;
  const sol = (num(ev.quote_amount) || num(ev.sol_amount)) / LAMPORTS;
  const user = String(ev.user ?? '');
  if (!isBuy && c.creator && user === c.creator) {
    c.creatorSold = true;
    c.banned = true;
  }
  c.ticks.push({ t, buy: isBuy, sol, user, price: c.price });
  if (c.ticks.length > 4000) prune(c);
  touched.add(mint);
  const pos = positions.get(mint);
  if (pos && c.price > pos.peakPrice) pos.peakPrice = c.price;
}

function decide(batch: AnyObj): AnyObj[] {
  const orders: AnyObj[] = [];
  const touched = new Set<string>();
  for (const fill of (batch.fills ?? []) as AnyObj[]) applyFill(fill);
  if (batch.account) {
    cashSol = num(batch.account.cash_lamports) / LAMPORTS;
    // Reconcile: a position the account no longer holds was closed by the harness.
    const held = new Set<string>();
    for (const p of (batch.account.positions ?? []) as AnyObj[]) {
      if (num(p.token_amount) > 0) held.add(String(p.mint));
    }
    for (const [mint, pos] of [...positions]) {
      if (!pos.pendingBuy && !held.has(mint)) {
        deployedSol = Math.max(0, deployedSol - pos.spentSol);
        positions.delete(mint);
        roundTripped.add(mint);
        const c = coins.get(mint);
        if (c) c.lastExitT = nowT;
      }
    }
    // Remember token amounts for sell orders.
    tokenAmounts.clear();
    for (const p of (batch.account.positions ?? []) as AnyObj[]) {
      tokenAmounts.set(String(p.mint), String(p.token_amount));
    }
  }
  for (const ev of (batch.events ?? []) as AnyObj[]) applyEvent(ev, touched);
  for (const mark of (batch.marks ?? []) as AnyObj[]) {
    const c = coins.get(String(mark.mint ?? ''));
    if (!c) continue;
    const vSol = num(mark.virtual_quote_reserves);
    const vTok = num(mark.virtual_token_reserves);
    if (vSol > 0 && vTok > 0) c.price = vSol / vTok;
    c.realSol = num(mark.real_quote_reserves) / LAMPORTS;
    const pos = positions.get(c.mint);
    if (pos && c.price > pos.peakPrice) pos.peakPrice = c.price;
  }

  // Exits first: they free slots and cash for entries in later batches.
  for (const [mint, pos] of [...positions]) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (pos.pendingBuy || pos.pendingSell) continue;
    const c = coins.get(mint);
    if (!c) continue;
    if (!exitReason(c, pos)) continue;
    const tokens = tokenAmounts.get(mint);
    if (!tokens || tokens === '0') continue;
    const id = `s${++orderSeq}`;
    pendingSells.set(id, mint);
    pos.pendingSell = true;
    orders.push({ side: 'sell', client_id: id, mint, token_amount: tokens, max_slippage_bps: P.sellSlippageBps });
  }

  // Entries: only coins that traded in this batch (fresh signal), best score first.
  const elapsed = firstT >= 0 ? nowT - firstT : 0;
  const breadth = roundTripped.size + positions.size;
  // Breadth pacing: the final window is 6 hours, so the distinct-coin count
  // must keep roughly linear pace toward the guardrail target. Falling behind
  // pace gradually relaxes entry thresholds; being on pace never does.
  let relax = 0;
  const expected = P.guardrailCoins * Math.min(elapsed / P.windowHoursSec, 1);
  if (elapsed > 1800 && breadth < expected) {
    relax = Math.min(1, (expected - breadth) / Math.max(expected, 1) + (elapsed / P.windowHoursSec) * 0.5);
  }
  const openCount = positions.size; // includes pending buys
  if (openCount < maxOpen && orders.length < maxOrdersPerBatch) {
    const scored: Array<{ c: Coin; score: number }> = [];
    for (const mint of touched) {
      const c = coins.get(mint);
      if (!c) continue;
      const score = entryScore(c, relax);
      if (score > 0) scored.push({ c, score });
    }
    scored.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
    let slots = maxOpen - openCount;
    for (const { c } of scored) {
      if (slots <= 0 || orders.length >= maxOrdersPerBatch) break;
      const size = orderSizeSol(c);
      if (size < P.minOrderSol) continue;
      const id = `b${++orderSeq}`;
      pendingBuys.set(id, c.mint);
      positions.set(c.mint, {
        mint: c.mint, entryT: nowT, entryPrice: c.price, peakPrice: c.price,
        spentSol: size, pendingBuy: true, pendingSell: false,
      });
      deployedSol += size; // reserve deployment room while the buy is pending
      orders.push({
        side: 'buy', client_id: id, mint: c.mint,
        quote_lamports: String(Math.floor(size * LAMPORTS)),
        max_slippage_bps: P.buySlippageBps,
      });
      slots -= 1;
      cashSol -= size; // reserve locally until the account snapshot catches up
    }
  }
  return orders;
}

const tokenAmounts = new Map<string, string>();

async function main(): Promise<void> {
  const decoder = new TextDecoder();
  let buf = '';
  const out: string[] = [];
  const flush = () => {
    if (out.length) process.stdout.write(out.join(''));
    out.length = 0;
  };
  for await (const chunk of process.stdin as AsyncIterable<Uint8Array>) {
    buf += decoder.decode(chunk, { stream: true });
    let nl = buf.indexOf('\n');
    while (nl >= 0) {
      const line = buf.slice(0, nl).trim();
      buf = buf.slice(nl + 1);
      nl = buf.indexOf('\n');
      if (!line) continue;
      let msg: AnyObj;
      try { msg = JSON.parse(line) as AnyObj; } catch { continue; }
      if (msg.type === 'hello') {
        handleHello(msg);
      } else if (msg.type === 'batch') {
        const orders = decide(msg);
        out.push(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
        flush();
      } else if (msg.type === 'done') {
        flush();
        return;
      }
    }
  }
  flush();
}

void main();
