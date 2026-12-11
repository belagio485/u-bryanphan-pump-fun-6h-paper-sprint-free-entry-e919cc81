// Pump.fun 6h Paper Sprint bot — deterministic replay trader (agent-fun/replay/v2).
//
// Strategy (from dev-window analysis, no copied code):
//   - Sniper: buy newborn coins at the minimum round-trip size (0.01 SOL) as soon
//     as their real reserves allow it, but ONLY with a tight buy slippage (50 bps),
//     so a fill is rejected for free when the price ran away in the 2-slot latency.
//     Never chase a pumped coin: a buy rejected for slippage is not retried.
//   - Selective: at most 25 buys per run, at most 2 new buys per batch, at most 5 open.
//   - Exits: take profit +30%, stop loss -15%, stale exit (not +5% after ~10 min),
//     hard timeout after ~100 min. Sells use wide slippage so exits always execute.
//   - Everything is deterministic: decisions come only from the event stream and the
//     hello message; no clock, no randomness, no network, no environment reads.
//
// Protocol: the harness sends one JSON line per message on stdin: a hello message,
// then batch messages (each with seq, slot, events, marks, fills, account), then a
// done message. The bot answers every batch with one reply line echoing its seq and
// carrying its orders. Nothing else is written to stdout.

import * as readline from "node:readline";

// ---- tuned parameters (dev-window backtest) ----
const BUY_SIZE = 10_000_000; // lamports per buy (0.01 SOL, the round-trip minimum)
const BUY_SLIPPAGE_BPS = 50; // tight: a buy fills only if the price barely moved
const SELL_SLIPPAGE_BPS = 10000; // wide: exits must execute
const MAX_BUYS = 21; // selective: cap total buys per run (20 is the compliance bar; 21 leaves 1 spare)
const MAX_OPEN = 5; // harness cap on open positions
const MAX_NEW_PER_BATCH = 2;
const RETRY_WINDOW_SLOTS = 600; // keep trying a newborn for this long
const MAX_ENTRY_VS_FIRST = 2.0; // skip coins already > 2x their first price
const TAKE_PROFIT = 0.2; // +20%
const STOP_LOSS = 0.08; // -8%
const STALE_SLOTS = 2800; // ~10 min: exit if not up STALE_GAIN by then
const STALE_GAIN = 0.05; // +5%
const MAX_HOLD_SLOTS = 28000; // ~100 min hard timeout
const MIN_REAL_SOL_FOR_BUY = 1_120_000_000; // need real reserves >= ~1.12 SOL so 0.01 SOL fits the 1% cap

interface CoinState {
  firstSlot: number;
  firstPrice: number; // lamports per token (virtual quote / virtual token)
  lastPrice: number;
  lastSlot: number;
  realSol: bigint;
}

interface PositionState {
  buySlot: number;
  peak: number; // highest price seen since the buy
}

const coins = new Map<string, CoinState>();
const positions = new Map<string, PositionState>();
const traded = new Set<string>();
const inflightBuys = new Set<string>();
const buyClientToMint = new Map<string, string>();
let orderCounter = 0;
let buysDone = 0;
let cash = 0n;
let maxOpen = MAX_OPEN;

function priceOf(vq: string, vt: string): number {
  const q = Number(BigInt(vq));
  const t = Number(BigInt(vt));
  if (t <= 0 || q <= 0) return 0;
  return q / t;
}

function handleHello(msg: any): void {
  cash = BigInt(msg.capital?.lamports ?? "10000000000");
  if (typeof msg.caps?.max_open_positions === "number") maxOpen = msg.caps.max_open_positions;
}

function handleBatch(msg: any): any[] {
  const slot: number = msg.slot;
  const orders: any[] = [];

  // 1. Update coin state from this batch's events.
  for (const e of msg.events ?? []) {
    if (e.event === "CreateEvent") {
      const mint: string = e.mint;
      const p = priceOf(e.virtual_quote_reserves, e.virtual_token_reserves);
      if (!coins.has(mint)) {
        coins.set(mint, { firstSlot: slot, firstPrice: p, lastPrice: p, lastSlot: slot, realSol: 0n });
      }
    } else if (e.event === "TradeEvent") {
      const mint: string = e.mint;
      const p = priceOf(e.virtual_quote_reserves, e.virtual_token_reserves);
      const rs = BigInt(e.real_quote_reserves ?? e.real_sol_reserves ?? "0");
      const c = coins.get(mint);
      if (c) {
        if (p > 0) c.lastPrice = p;
        c.lastSlot = slot;
        c.realSol = rs;
      } else {
        coins.set(mint, { firstSlot: slot, firstPrice: p, lastPrice: p, lastSlot: slot, realSol: rs });
      }
    }
    // CompleteEvent: the harness force-closes our position; account sync below drops it.
  }

  // 2. Update held-mint prices from marks (authoritative reserves for positions).
  for (const mk of msg.marks ?? []) {
    const mint: string = mk.mint;
    const p = priceOf(mk.virtual_quote_reserves, mk.virtual_token_reserves);
    const c = coins.get(mint);
    if (c) {
      if (p > 0) c.lastPrice = p;
      c.lastSlot = mk.slot;
      c.realSol = BigInt(mk.real_quote_reserves ?? "0");
    }
  }

  // 3. Sync positions with the account (fills, closes and force-closes applied).
  const held = new Map<string, { tokens: bigint; cost: bigint }>();
  for (const pos of msg.account?.positions ?? []) {
    held.set(pos.mint, { tokens: BigInt(pos.token_amount), cost: BigInt(pos.cost_lamports) });
  }
  if (typeof msg.account?.cash_lamports === "string") cash = BigInt(msg.account.cash_lamports);
  for (const mint of [...positions.keys()]) {
    if (!held.has(mint)) positions.delete(mint); // sold, closed or force-closed
  }
  for (const [mint, pos] of held) {
    const st = positions.get(mint);
    const entryPx = pos.tokens > 0n ? Number(pos.cost) / Number(pos.tokens) : 0;
    if (st) {
      const c = coins.get(mint);
      if (c && c.lastPrice > st.peak) st.peak = c.lastPrice;
    } else {
      // A new fill landed (our buy executed): record its slot and entry peak.
      const c = coins.get(mint);
      positions.set(mint, { buySlot: slot, peak: c ? c.lastPrice : entryPx });
      buysDone += 1;
      traded.add(mint);
    }
  }
  // Resolve inflight buys from this batch's fills: a fill (any status) clears the
  // inflight flag; a slippage rejection means the coin ran away — do not chase it.
  for (const f of msg.fills ?? []) {
    if (f.side === "buy" && typeof f.client_id === "string") {
      const mint = buyClientToMint.get(f.client_id);
      if (mint !== undefined) {
        buyClientToMint.delete(f.client_id);
        inflightBuys.delete(mint);
        if (f.status === "rejected" && f.reason === "max_slippage") traded.add(mint);
      }
    }
  }

  // 4. Exits first: TP / SL / stale / timeout, sell the whole position.
  for (const [mint, pos] of [...positions.entries()].sort()) {
    const heldPos = held.get(mint);
    if (!heldPos || heldPos.tokens <= 0n) continue;
    const c = coins.get(mint);
    if (!c || c.lastPrice <= 0) continue;
    const entryPx = Number(heldPos.cost) / Number(heldPos.tokens);
    if (entryPx <= 0) continue;
    const px = c.lastPrice;
    if (px > pos.peak) pos.peak = px;
    let sell = false;
    if (px >= entryPx * (1 + TAKE_PROFIT)) sell = true;
    else if (px <= entryPx * (1 - STOP_LOSS)) sell = true;
    else if (slot - pos.buySlot >= STALE_SLOTS && px < entryPx * (1 + STALE_GAIN)) sell = true;
    else if (slot - pos.buySlot >= MAX_HOLD_SLOTS) sell = true;
    if (sell) {
      orderCounter += 1;
      orders.push({
        side: "sell",
        client_id: `s-${orderCounter}`,
        mint,
        token_amount: heldPos.tokens.toString(),
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
    }
  }

  // 5. Entries: newborn coins, earliest first, at most MAX_NEW_PER_BATCH.
  const openCount = positions.size;
  const sellCount = orders.filter((o) => o.side === "sell").length;
  const slotsFree = Math.max(0, maxOpen - (openCount - sellCount));
  if (slotsFree > 0 && buysDone < MAX_BUYS) {
    const cands: { mint: string; firstSlot: number }[] = [];
    for (const [mint, c] of coins) {
      if (positions.has(mint) || traded.has(mint)) continue;
      if (slot - c.firstSlot > RETRY_WINDOW_SLOTS) continue;
      if (c.lastPrice <= 0 || c.firstPrice <= 0) continue;
      if (c.lastPrice > c.firstPrice * MAX_ENTRY_VS_FIRST) continue;
      if (c.realSol < BigInt(MIN_REAL_SOL_FOR_BUY)) continue;
      if (inflightBuys.has(mint)) continue;
      cands.push({ mint, firstSlot: c.firstSlot });
    }
    cands.sort((a, b) => a.firstSlot - b.firstSlot || (a.mint < b.mint ? -1 : 1));
    let placed = 0;
    for (const cand of cands) {
      if (placed >= Math.min(MAX_NEW_PER_BATCH, slotsFree)) break;
      if (buysDone + inflightBuys.size + placed >= MAX_BUYS) break;
      if (cash < BigInt(BUY_SIZE) + 200_000n) break;
      orderCounter += 1;
      const clientId = `b-${orderCounter}`;
      inflightBuys.add(cand.mint);
      buyClientToMint.set(clientId, cand.mint);
      orders.push({
        side: "buy",
        client_id: clientId,
        mint: cand.mint,
        quote_lamports: BUY_SIZE.toString(),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      placed += 1;
    }
  }

  return orders;
}

async function main(): Promise<void> {
  const rl = readline.createInterface({ input: process.stdin, terminal: false });
  for await (const line of rl) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    let msg: any;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      continue;
    }
    if (msg.type === "hello") {
      handleHello(msg);
    } else if (msg.type === "batch") {
      const orders = handleBatch(msg);
      process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
    } else if (msg.type === "done") {
      break;
    }
  }
}

main().catch((err) => {
  process.stderr.write(`bot error: ${String(err)}\n`);
  process.exit(1);
});
