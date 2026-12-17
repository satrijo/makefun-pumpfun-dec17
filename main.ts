// Pump.fun 6H Paper Sprint deterministic trading bot (agent-fun/replay/v2).
// Self-contained TypeScript for Node 22+ (erasable types only, zero external deps).

interface HelloMsg {
  type: 'hello';
  protocol: string;
  seed: string;
  universe: {
    program: string;
    quote: string;
    mayhem: string;
    exclude_cashback: boolean;
    sample: { hash: string; modulus: number; residue: number };
  };
  capital: { lamports: string };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: boolean;
    leverage: boolean;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: string;
    priority_fee_lamports: string;
    failed_tx_bps: number;
  };
}

interface TradeEvent {
  event: 'TradeEvent';
  mint: string;
  sol_amount: string;
  quote_amount: string;
  token_amount: string;
  is_buy: boolean;
  virtual_quote_reserves: string;
  virtual_token_reserves: string;
  real_quote_reserves: string;
  real_token_reserves: string;
  slot: number;
  block_time: number | null;
}

interface CreateEvent {
  event: 'CreateEvent';
  mint: string;
  virtual_quote_reserves: string;
  virtual_token_reserves: string;
  real_token_reserves: string;
  slot: number;
  block_time: number | null;
}

interface CompleteEvent {
  event: 'CompleteEvent';
  mint: string;
  slot: number;
  block_time: number | null;
}

type ChainEvent = TradeEvent | CreateEvent | CompleteEvent;

interface Mark {
  mint: string;
  slot: number;
  virtual_token_reserves: string;
  virtual_quote_reserves: string;
  real_token_reserves: string;
  real_quote_reserves: string;
}

interface Fill {
  client_id: string;
  mint: string;
  side: 'buy' | 'sell';
  status: 'filled' | 'rejected' | 'failed';
  reason: string | null;
  decided_slot: number;
  slot: number;
  quote_lamports: string;
  token_amount: string;
  fee_lamports: string;
  tx_fee_lamports: string;
  fee_fallback: boolean;
}

interface AccountPosition {
  mint: string;
  token_amount: string;
  cost_lamports: string;
}

interface BatchMsg {
  type: 'batch';
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: {
    cash_lamports: string;
    positions: AccountPosition[];
  };
}

interface DoneMsg {
  type: 'done';
  seq: number;
  reason: string;
}

type HarnessMsg = HelloMsg | BatchMsg | DoneMsg;

interface BuyOrder {
  side: 'buy';
  client_id: string;
  mint: string;
  quote_lamports: string;
  max_slippage_bps: number;
}

interface SellOrder {
  side: 'sell';
  client_id: string;
  mint: string;
  token_amount: string;
  max_slippage_bps: number;
}

type Order = BuyOrder | SellOrder;

interface FlowBucket {
  slot: number;
  netSol: number;
  buySol: number;
  sellSol: number;
}

interface MintState {
  mint: string;
  createSlot: number;
  complete: boolean;
  vq: number;
  vt: number;
  rq: number;
  rt: number;
  price: number;
  peakRq: number;
  lastSlot: number;
  flow: FlowBucket[];
  headShort: number;
  headMed: number;
  sumShort: number;
  sumMed: number;
  sumBuyMed: number;
  sumSellMed: number;
  lastExitSlot: number;
  entriesCount: number;
}

interface PendingBuy {
  clientId: string;
  mint: string;
  quoteLamports: bigint;
  decidedSlot: number;
  isFallback: boolean;
}

interface PendingSell {
  clientId: string;
  mint: string;
  tokenAmount: bigint;
  decidedSlot: number;
}

interface PositionState {
  mint: string;
  firstBuyDecidedSlot: number;
  openedSlot: number;
  batchesSent: number;
  firstDecisionPrice: number;
  entryPrice: number;
  peakPrice: number;
  roundTripBoughtLamports: bigint;
  isFallback: boolean;
}

const LAMPORTS_PER_SOL = 1_000_000_000;
const LAMPORTS_PER_SOL_N = 1_000_000_000n;
const MIN_ROUND_TRIP_BUY = 10_000_000n; // 0.01 SOL guardrail floor

// Strategy configuration (v3: shallow pullback + directional buy ratio + capped size + safe 2nd batch)
const CFG = {
  // Primary entry gates
  minRqSol: 20.0,
  maxRqSol: 65.0,
  minRqToPeakRatio: 0.84,
  minBuyRatioMed: 0.58,
  maxAgeSlots: 1500,
  shortWindowSlots: 30,
  medWindowSlots: 300,
  maxShortFlowSol: -0.5,
  minMedFlowSol: 12.0,
  reentryCooldownSlots: 300,
  maxEntriesPerMint: 1,

  // Entry sizing & batching
  orderReserveBps: 95, // safety margin under 100 bps cap
  maxBatchLamports: 450_000_000n, // 0.45 SOL max per batch (0.90 SOL max per coin)
  maxBatches: 2,
  secondBatchMaxDelaySlots: 4,
  secondBatchMinJump: -0.05,
  secondBatchMaxJump: 0.04,
  buyMaxSlippageBps: 1000,
  sellMaxSlippageBps: 10000,
  minPrimaryBuyLamports: 12_000_000n,

  // Primary exits
  stopLoss: -0.30,
  takeProfit: 1.00,
  maxHoldSlots: 180,
  trailActivate: 0.55,
  trailDrop: 0.22,

  // Sparse-window fallback for >=20 distinct coins guardrail
  fallbackTargetCoins: 22,
  fallbackBuyLamports: 16_000_000n,
  fallbackHoldSlots: 30,
  fallbackStopLoss: -0.25,
  fallbackTakeProfit: 0.35,
};

let maxOpenPositions = 5;
let maxOrderBps = 100;
let maxOrdersPerBatch = 16;
let txFeeLamports = 105_000n;

const mints = new Map<string, MintState>();
const positions = new Map<string, PositionState>();
const pendingBuys = new Map<string, PendingBuy>();
const pendingSells = new Map<string, PendingSell>();
const qualifiedMints = new Set<string>();

let orderSeq = 0;
let firstBlockTime: number | null = null;
let lastBlockTime: number | null = null;
let firstSlot: number | null = null;

function nextClientId(prefix: string): string {
  orderSeq += 1;
  return `${prefix}${orderSeq}`;
}

function pruneFlow(st: MintState, currentSlot: number): void {
  const shortCutoff = currentSlot - CFG.shortWindowSlots;
  const medCutoff = currentSlot - CFG.medWindowSlots;
  const arr = st.flow;
  while (st.headShort < arr.length && arr[st.headShort].slot < shortCutoff) {
    st.sumShort -= arr[st.headShort].netSol;
    st.headShort += 1;
  }
  while (st.headMed < arr.length && arr[st.headMed].slot < medCutoff) {
    st.sumMed -= arr[st.headMed].netSol;
    st.sumBuyMed -= arr[st.headMed].buySol;
    st.sumSellMed -= arr[st.headMed].sellSol;
    st.headMed += 1;
  }
  if (st.headMed > 256 && st.headMed * 2 >= arr.length) {
    const cut = st.headMed;
    st.flow = arr.slice(cut);
    st.headMed = 0;
    st.headShort = Math.max(0, st.headShort - cut);
  }
}

function addFlow(st: MintState, slot: number, isBuy: boolean, solAmt: number): void {
  const signed = isBuy ? solAmt : -solAmt;
  const arr = st.flow;
  if (arr.length > 0 && arr[arr.length - 1].slot === slot) {
    const b = arr[arr.length - 1];
    b.netSol += signed;
    if (isBuy) b.buySol += solAmt;
    else b.sellSol += solAmt;
  } else {
    arr.push({
      slot,
      netSol: signed,
      buySol: isBuy ? solAmt : 0,
      sellSol: isBuy ? 0 : solAmt,
    });
  }
  st.sumShort += signed;
  st.sumMed += signed;
  if (isBuy) st.sumBuyMed += solAmt;
  else st.sumSellMed += solAmt;
}

function handleHello(msg: HelloMsg): void {
  maxOpenPositions = msg.caps.max_open_positions;
  maxOrderBps = msg.caps.max_order_bps_of_real_reserve;
  maxOrdersPerBatch = msg.caps.max_orders_per_batch;
  txFeeLamports = BigInt(msg.fees.base_fee_lamports) + BigInt(msg.fees.priority_fee_lamports);
}

function handleBatch(batch: BatchMsg): Order[] {
  const slot = batch.slot;
  if (firstSlot === null) firstSlot = slot;

  // 1. Process fills first to update pending orders and position metadata
  for (const f of batch.fills) {
    if (f.side === 'buy') {
      const pb = pendingBuys.get(f.client_id);
      if (pb) pendingBuys.delete(f.client_id);
      if (f.status === 'filled') {
        const q = BigInt(f.quote_lamports);
        const tok = BigInt(f.token_amount);
        const fillPrice = tok > 0n ? Number(q) / Number(tok) : 0;
        let ps = positions.get(f.mint);
        if (!ps) {
          ps = {
            mint: f.mint,
            firstBuyDecidedSlot: pb ? pb.decidedSlot : f.decided_slot,
            openedSlot: f.slot,
            batchesSent: 1,
            firstDecisionPrice: fillPrice,
            entryPrice: fillPrice,
            peakPrice: fillPrice,
            roundTripBoughtLamports: q,
            isFallback: pb ? pb.isFallback : false,
          };
          positions.set(f.mint, ps);
        } else {
          if (ps.openedSlot < 0) ps.openedSlot = f.slot;
          ps.roundTripBoughtLamports += q;
          if (fillPrice > 0 && ps.entryPrice <= 0) {
            ps.entryPrice = fillPrice;
            ps.peakPrice = fillPrice;
          }
        }
      } else {
        // Buy rejected or failed: if no position tokens and no other pending buy on this mint, clean up
        const ps = positions.get(f.mint);
        if (ps && ps.openedSlot < 0) {
          let hasOtherPending = false;
          for (const other of pendingBuys.values()) {
            if (other.mint === f.mint) {
              hasOtherPending = true;
              break;
            }
          }
          if (!hasOtherPending) {
            positions.delete(f.mint);
            const mst = mints.get(f.mint);
            if (mst && mst.entriesCount > 0) mst.entriesCount -= 1;
          }
        }
      }
    } else {
      // Sell fill or harness close (_complete_, _flatten_, _writeoff_)
      const psell = pendingSells.get(f.client_id);
      if (psell) pendingSells.delete(f.client_id);
      if (f.status === 'filled') {
        const ps = positions.get(f.mint);
        if (ps && ps.roundTripBoughtLamports >= MIN_ROUND_TRIP_BUY) {
          qualifiedMints.add(f.mint);
        }
      }
    }
  }

  // Sync open positions with authoritative account.positions
  const acctPosMap = new Map<string, AccountPosition>();
  for (const ap of batch.account.positions) {
    if (BigInt(ap.token_amount) > 0n) {
      acctPosMap.set(ap.mint, ap);
    }
  }

  // Update entry prices from authoritative cost_lamports/token_amount and prune closed positions
  for (const [mint, ps] of positions) {
    const ap = acctPosMap.get(mint);
    if (ap) {
      const tok = Number(ap.token_amount);
      const cost = Number(ap.cost_lamports);
      if (tok > 0 && cost > 0) {
        ps.entryPrice = cost / tok;
        if (ps.peakPrice < ps.entryPrice) ps.peakPrice = ps.entryPrice;
      }
    } else if (ps.openedSlot >= 0) {
      // Position was closed!
      if (ps.roundTripBoughtLamports >= MIN_ROUND_TRIP_BUY) {
        qualifiedMints.add(mint);
      }
      const mst = mints.get(mint);
      if (mst) mst.lastExitSlot = slot;
      positions.delete(mint);
    }
  }

  // 2. Process chain events
  const touchedMints = new Set<string>();
  for (const ev of batch.events) {
    if (ev.block_time !== null) {
      if (firstBlockTime === null) firstBlockTime = ev.block_time;
      if (lastBlockTime === null || ev.block_time > lastBlockTime) {
        lastBlockTime = ev.block_time;
      }
    }
    if (ev.event === 'CreateEvent') {
      const vq = Number(ev.virtual_quote_reserves);
      const vt = Number(ev.virtual_token_reserves);
      const rt = Number(ev.real_token_reserves);
      const st: MintState = {
        mint: ev.mint,
        createSlot: ev.slot,
        complete: false,
        vq,
        vt,
        rq: 0,
        rt,
        price: vt > 0 ? vq / vt : 0,
        peakRq: 0,
        lastSlot: ev.slot,
        flow: [],
        headShort: 0,
        headMed: 0,
        sumShort: 0,
        sumMed: 0,
        sumBuyMed: 0,
        sumSellMed: 0,
        lastExitSlot: -1_000_000,
        entriesCount: 0,
      };
      mints.set(ev.mint, st);
    } else if (ev.event === 'TradeEvent') {
      const st = mints.get(ev.mint);
      if (!st) continue;
      const vq = Number(ev.virtual_quote_reserves);
      const vt = Number(ev.virtual_token_reserves);
      const rq = Number(ev.real_quote_reserves);
      const rt = Number(ev.real_token_reserves);
      st.vq = vq;
      st.vt = vt;
      st.rq = rq;
      st.rt = rt;
      st.price = vt > 0 ? vq / vt : st.price;
      if (rq > st.peakRq) st.peakRq = rq;
      st.lastSlot = ev.slot;
      const solAmt = Number(ev.quote_amount) / LAMPORTS_PER_SOL;
      addFlow(st, ev.slot, ev.is_buy, solAmt);
      touchedMints.add(ev.mint);
    } else if (ev.event === 'CompleteEvent') {
      const st = mints.get(ev.mint);
      if (st) st.complete = true;
    }
  }

  // 3. Apply authoritative marks (includes our own curve offset for held mints)
  for (const mk of batch.marks) {
    const st = mints.get(mk.mint);
    if (!st) continue;
    const vq = Number(mk.virtual_quote_reserves);
    const vt = Number(mk.virtual_token_reserves);
    const rq = Number(mk.real_quote_reserves);
    const rt = Number(mk.real_token_reserves);
    st.vq = vq;
    st.vt = vt;
    st.rq = rq;
    st.rt = rt;
    if (vt > 0) st.price = vq / vt;
    if (rq > st.peakRq) st.peakRq = rq;
    st.lastSlot = mk.slot;
  }

  // Compute available cash after accounting for in-flight orders
  let cash = BigInt(batch.account.cash_lamports);
  const pendingBuyMints = new Set<string>();
  const pendingSellMints = new Set<string>();
  for (const pb of pendingBuys.values()) {
    cash -= pb.quoteLamports + txFeeLamports;
    pendingBuyMints.add(pb.mint);
  }
  for (const psell of pendingSells.values()) {
    cash -= txFeeLamports;
    pendingSellMints.add(psell.mint);
  }
  const cashBuffer = txFeeLamports * 40n;

  const orders: Order[] = [];

  // 4. Evaluate EXITS for all currently held positions
  const heldMints = Array.from(acctPosMap.keys()).sort();
  for (const mint of heldMints) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (pendingSellMints.has(mint)) continue;
    const ap = acctPosMap.get(mint)!;
    const st = mints.get(mint);
    if (!st || st.complete) continue;
    const ps = positions.get(mint);
    if (!ps) continue;

    if (st.price > ps.peakPrice) ps.peakPrice = st.price;
    const entry = ps.entryPrice > 0 ? ps.entryPrice : st.price;
    const ret = entry > 0 ? st.price / entry - 1 : 0;
    const peakRet = entry > 0 ? ps.peakPrice / entry - 1 : 0;
    const dropFromPeak = ps.peakPrice > 0 ? 1 - st.price / ps.peakPrice : 0;
    const heldSlots = slot - ps.openedSlot;

    let shouldSell = false;
    if (ps.isFallback) {
      if (
        heldSlots >= CFG.fallbackHoldSlots ||
        ret <= CFG.fallbackStopLoss ||
        ret >= CFG.fallbackTakeProfit
      ) {
        shouldSell = true;
      }
    } else {
      if (ret <= CFG.stopLoss) {
        shouldSell = true;
      } else if (ret >= CFG.takeProfit) {
        shouldSell = true;
      } else if (peakRet >= CFG.trailActivate && dropFromPeak >= CFG.trailDrop) {
        shouldSell = true;
      } else if (heldSlots >= CFG.maxHoldSlots) {
        shouldSell = true;
      }
    }

    if (shouldSell && cash >= txFeeLamports) {
      const cid = nextClientId('s');
      orders.push({
        side: 'sell',
        client_id: cid,
        mint,
        token_amount: ap.token_amount,
        max_slippage_bps: CFG.sellMaxSlippageBps,
      });
      pendingSells.set(cid, {
        clientId: cid,
        mint,
        tokenAmount: BigInt(ap.token_amount),
        decidedSlot: slot,
      });
      pendingSellMints.add(mint);
      cash -= txFeeLamports;
    }
  }

  // Count distinct open mints (held U pending buys)
  const openMints = new Set<string>(acctPosMap.keys());
  for (const m of pendingBuyMints) openMints.add(m);

  const effectiveBps = BigInt(Math.min(CFG.orderReserveBps, maxOrderBps));

  // 5. Evaluate SECOND-BATCH scale-ins for active primary entries
  const scaleCandidates = Array.from(positions.values())
    .filter((ps) => !ps.isFallback && ps.batchesSent < CFG.maxBatches)
    .sort((a, b) => (a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0));

  for (const ps of scaleCandidates) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (pendingSellMints.has(ps.mint)) continue;
    const st = mints.get(ps.mint);
    if (!st || st.complete) continue;
    if (slot - ps.firstBuyDecidedSlot > CFG.secondBatchMaxDelaySlots) continue;
    if (slot === ps.firstBuyDecidedSlot) continue; // next batch(es), cap is per reply
    if (ps.firstDecisionPrice <= 0) continue;
    const jump = st.price / ps.firstDecisionPrice - 1;
    if (jump > CFG.secondBatchMaxJump || jump < CFG.secondBatchMinJump) continue;

    const maxByReserve = (BigInt(Math.floor(st.rq)) * effectiveBps) / 10000n;
    const avail = cash - cashBuffer - txFeeLamports;
    let buyAmt = maxByReserve < avail ? maxByReserve : avail;
    if (buyAmt > CFG.maxBatchLamports) buyAmt = CFG.maxBatchLamports;
    if (buyAmt < CFG.minPrimaryBuyLamports) continue;

    const cid = nextClientId('b');
    orders.push({
      side: 'buy',
      client_id: cid,
      mint: ps.mint,
      quote_lamports: buyAmt.toString(),
      max_slippage_bps: CFG.buyMaxSlippageBps,
    });
    pendingBuys.set(cid, {
      clientId: cid,
      mint: ps.mint,
      quoteLamports: buyAmt,
      decidedSlot: slot,
      isFallback: false,
    });
    pendingBuyMints.add(ps.mint);
    ps.batchesSent += 1;
    cash -= buyAmt + txFeeLamports;
  }

  // 6. Evaluate NEW PRIMARY ENTRIES on touched mints
  if (openMints.size < maxOpenPositions && orders.length < maxOrdersPerBatch && cash > cashBuffer + CFG.minPrimaryBuyLamports + txFeeLamports) {
    const candidates: { mint: string; score: number; st: MintState }[] = [];
    for (const mint of touchedMints) {
      if (openMints.has(mint)) continue;
      if (positions.has(mint)) continue;
      const st = mints.get(mint);
      if (!st || st.complete) continue;
      const age = slot - st.createSlot;
      if (age > CFG.maxAgeSlots) continue;
      if (slot - st.lastExitSlot < CFG.reentryCooldownSlots) continue;
      if (st.entriesCount >= CFG.maxEntriesPerMint) continue;

      const rqSol = st.rq / LAMPORTS_PER_SOL;
      if (rqSol < CFG.minRqSol || rqSol > CFG.maxRqSol) continue;
      if (st.peakRq > 0 && st.rq < st.peakRq * CFG.minRqToPeakRatio) continue;

      pruneFlow(st, slot);
      if (st.sumMed <= CFG.minMedFlowSol) continue;
      if (st.sumShort >= CFG.maxShortFlowSol) continue;
      const totVolMed = st.sumBuyMed + st.sumSellMed;
      if (totVolMed <= 0 || st.sumBuyMed / totVolMed < CFG.minBuyRatioMed) continue;

      // Score by medium-term inflow strength
      candidates.push({ mint, score: st.sumMed, st });
    }

    candidates.sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      return a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0;
    });

    for (const cand of candidates) {
      if (openMints.size >= maxOpenPositions || orders.length >= maxOrdersPerBatch) break;
      const st = cand.st;
      const maxByReserve = (BigInt(Math.floor(st.rq)) * effectiveBps) / 10000n;
      const avail = cash - cashBuffer - txFeeLamports;
      let buyAmt = maxByReserve < avail ? maxByReserve : avail;
      if (buyAmt > CFG.maxBatchLamports) buyAmt = CFG.maxBatchLamports;
      if (buyAmt < CFG.minPrimaryBuyLamports) continue;

      const cid = nextClientId('b');
      orders.push({
        side: 'buy',
        client_id: cid,
        mint: cand.mint,
        quote_lamports: buyAmt.toString(),
        max_slippage_bps: CFG.buyMaxSlippageBps,
      });
      pendingBuys.set(cid, {
        clientId: cid,
        mint: cand.mint,
        quoteLamports: buyAmt,
        decidedSlot: slot,
        isFallback: false,
      });
      pendingBuyMints.add(cand.mint);
      openMints.add(cand.mint);
      st.entriesCount += 1;
      positions.set(cand.mint, {
        mint: cand.mint,
        firstBuyDecidedSlot: slot,
        openedSlot: -1,
        batchesSent: 1,
        firstDecisionPrice: st.price,
        entryPrice: st.price,
        peakPrice: st.price,
        roundTripBoughtLamports: 0n,
        isFallback: false,
      });
      cash -= buyAmt + txFeeLamports;
    }
  }

  // 7. Sparse-window fallback to protect the >=20 distinct coins guardrail
  const elapsedSec =
    firstBlockTime !== null && lastBlockTime !== null
      ? lastBlockTime - firstBlockTime
      : firstSlot !== null
      ? (slot - firstSlot) * 0.22
      : 0;

  // Count distinct coins already qualified or in-flight/open with >= min buy
  const countedMints = new Set<string>(qualifiedMints);
  for (const m of openMints) countedMints.add(m);

  let fallbackLevel = 0;
  if (countedMints.size < CFG.fallbackTargetCoins) {
    if (elapsedSec >= 16500) fallbackLevel = 2; // 4h35m+: aggressive guardrail fill
    else if (elapsedSec >= 13500 && countedMints.size < 16) fallbackLevel = 1; // 3h45m+: mild fallback
    else if (elapsedSec >= 10800 && countedMints.size < 10) fallbackLevel = 1; // 3h+: mild fallback
  }

  if (
    fallbackLevel > 0 &&
    openMints.size < maxOpenPositions &&
    orders.length < maxOrdersPerBatch &&
    cash > cashBuffer + CFG.fallbackBuyLamports + txFeeLamports
  ) {
    const fbCandidates: { mint: string; score: number; st: MintState }[] = [];
    for (const mint of touchedMints) {
      if (countedMints.has(mint)) continue;
      if (openMints.has(mint) || positions.has(mint)) continue;
      const st = mints.get(mint);
      if (!st || st.complete) continue;
      const rqSol = st.rq / LAMPORTS_PER_SOL;
      pruneFlow(st, slot);

      if (fallbackLevel === 1) {
        if (rqSol < 8.0 || rqSol > 80.0) continue;
        if (slot - st.createSlot > 4000) continue;
        if (st.sumMed < 3.0 || st.sumShort >= -0.05) continue;
      } else {
        if (rqSol < 2.0 || rqSol > 82.0) continue;
        if (st.sumMed < 0.0) continue;
      }
      fbCandidates.push({ mint, score: st.sumMed + rqSol * 0.1, st });
    }

    fbCandidates.sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      return a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0;
    });

    for (const cand of fbCandidates) {
      if (
        openMints.size >= maxOpenPositions ||
        orders.length >= maxOrdersPerBatch ||
        countedMints.size >= CFG.fallbackTargetCoins
      ) {
        break;
      }
      const st = cand.st;
      const maxByReserve = (BigInt(Math.floor(st.rq)) * effectiveBps) / 10000n;
      const avail = cash - cashBuffer - txFeeLamports;
      let buyAmt = CFG.fallbackBuyLamports;
      if (maxByReserve < buyAmt) buyAmt = maxByReserve;
      if (avail < buyAmt) buyAmt = avail;
      if (buyAmt < 11_000_000n) continue; // strictly >= 0.01 SOL guardrail

      const cid = nextClientId('f');
      orders.push({
        side: 'buy',
        client_id: cid,
        mint: cand.mint,
        quote_lamports: buyAmt.toString(),
        max_slippage_bps: CFG.buyMaxSlippageBps,
      });
      pendingBuys.set(cid, {
        clientId: cid,
        mint: cand.mint,
        quoteLamports: buyAmt,
        decidedSlot: slot,
        isFallback: true,
      });
      pendingBuyMints.add(cand.mint);
      openMints.add(cand.mint);
      countedMints.add(cand.mint);
      st.entriesCount += 1;
      positions.set(cand.mint, {
        mint: cand.mint,
        firstBuyDecidedSlot: slot,
        openedSlot: -1,
        batchesSent: 1,
        firstDecisionPrice: st.price,
        entryPrice: st.price,
        peakPrice: st.price,
        roundTripBoughtLamports: 0n,
        isFallback: true,
      });
      cash -= buyAmt + txFeeLamports;
    }
  }

  return orders;
}

function processLine(line: string): void {
  if (line.length === 0) return;
  const msg = JSON.parse(line) as HarnessMsg;
  if (msg.type === 'hello') {
    handleHello(msg);
  } else if (msg.type === 'batch') {
    const orders = handleBatch(msg);
    process.stdout.write(`{"type":"reply","seq":${msg.seq},"orders":${JSON.stringify(orders)}}\n`);
  }
}

let buffer = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk: string) => {
  buffer += chunk;
  let nl = buffer.indexOf('\n');
  while (nl !== -1) {
    const line = buffer.slice(0, nl).trim();
    buffer = buffer.slice(nl + 1);
    if (line.length > 0) processLine(line);
    nl = buffer.indexOf('\n');
  }
});
process.stdin.on('end', () => {
  const rest = buffer.trim();
  if (rest.length > 0) processLine(rest);
});
