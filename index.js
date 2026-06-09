/**
 * NEXUS Price Worker
 * ------------------
 * Every SYNC_INTERVAL_SECONDS:
 *  1. Reads all pairs from Supabase
 *  2. Groups by network
 *  3. Calls GeckoTerminal /pools/multi/{addresses} — 1 API call per network
 *  4. Parses price, price_change_24h, volume_24h, liquidity, market_cap
 *  5. UPDATEs (never inserts) the 'pairs' table in Supabase
 *
 * No Redis — the Go backend reads price directly from the 'pairs' table.
 * This avoids exhausting the Redis free-tier connection limit.
 */

import 'dotenv/config';
import { createClient } from '@supabase/supabase-js';
import cron from 'node-cron';

/* ── Config ───────────────────────────────────────────── */
const SUPABASE_URL      = process.env.SUPABASE_URL;
const SUPABASE_KEY      = process.env.SUPABASE_ANON_KEY;
const SYNC_INTERVAL_SEC = parseInt(process.env.SYNC_INTERVAL_SECONDS || '120', 10);
const BATCH_SIZE        = parseInt(process.env.BATCH_SIZE || '30', 10);
const NETWORKS          = (process.env.NETWORKS || 'bsc,base,solana').split(',').map(s => s.trim());
const GECKO_BASE        = 'https://api.geckoterminal.com/api/v2';

/** Map our network names → GeckoTerminal slugs */
const NETWORK_MAP = {
  bsc:      'bsc',
  base:     'base',
  solana:   'solana',
  ethereum: 'eth',
  arbitrum: 'arbitrum',
  polygon:  'polygon_pos',
  avalanche:'avax',
};

/* ── Supabase client ──────────────────────────────────── */
const supabase = createClient(SUPABASE_URL, SUPABASE_KEY);

/* ── Helpers ──────────────────────────────────────────── */
const sleep   = ms => new Promise(r => setTimeout(r, ms));
const parseNum = str => { const n = parseFloat(str); return isNaN(n) ? 0 : n; };
const chunks  = (arr, n) => {
  const r = [];
  for (let i = 0; i < arr.length; i += n) r.push(arr.slice(i, i + n));
  return r;
};

/**
 * Fetch with retry + 429 handling.
 * Returns parsed JSON or null on error/404.
 */
const fetchGecko = async (url, attempt = 1) => {
  try {
    const res = await fetch(url, {
      headers: { Accept: 'application/json', 'User-Agent': 'Nexus-PriceWorker/1.0' },
    });

    if (res.status === 429) {
      const after = parseInt(res.headers.get('Retry-After') || '60', 10);
      const wait  = (isNaN(after) ? 60 : after) * 1000 * attempt;
      console.warn(`[GT] 429 — waiting ${wait / 1000}s (attempt ${attempt})`);
      await sleep(wait);
      return attempt < 4 ? fetchGecko(url, attempt + 1) : null;
    }
    if (res.status === 404) return null;
    if (!res.ok) {
      if (attempt < 4) { await sleep(2000 * attempt); return fetchGecko(url, attempt + 1); }
      console.error(`[GT] HTTP ${res.status} for ${url}`);
      return null;
    }
    return res.json();
  } catch (err) {
    if (attempt < 4) { await sleep(2000 * attempt); return fetchGecko(url, attempt + 1); }
    console.error(`[GT] fetch error: ${err.message}`);
    return null;
  }
};

/* ── DB helpers ───────────────────────────────────────── */

/** Load all pairs that have a pool_address */
const loadPairs = async () => {
  const { data, error } = await supabase
    .from('pairs')
    .select('id, network, pool_address')
    .not('pool_address', 'is', null)
    .neq('pool_address', '');
  if (error) { console.error('[Supabase] loadPairs:', error.message); return []; }
  return data || [];
};

/**
 * UPDATE price columns for a batch of pairs.
 * Uses individual updates to avoid upsert inserting new rows
 * and hitting NOT NULL constraints on other columns.
 */
const savePrices = async (updates) => {
  if (!updates.length) return;
  let errors = 0;
  for (const { id, ...fields } of updates) {
    const { error } = await supabase.from('pairs').update(fields).eq('id', id);
    if (error) {
      errors++;
      if (errors <= 3) console.error(`[Supabase] update ${id}:`, error.message);
    }
  }
  if (errors > 3) console.error(`[Supabase] ... and ${errors - 3} more update errors`);
};

/* ── GeckoTerminal price fetch ────────────────────────── */

/**
 * Fetch prices for up to BATCH_SIZE pools in one API call.
 * Returns { poolAddress → priceStats }
 * NOTE: EVM addresses are lowercased for consistent matching.
 *       Solana addresses are case-sensitive (base58) — preserved as-is.
 */
const fetchBatchPrices = async (geckoNetwork, addresses) => {
  const url  = `${GECKO_BASE}/networks/${geckoNetwork}/pools/multi/${addresses.join(',')}`;
  const data = await fetchGecko(url);
  if (!data?.data) return {};

  const isSolana = geckoNetwork === 'solana';

  const result = {};
  for (const pool of data.data) {
    const a    = pool.attributes;
    const raw  = a.address;
    if (!raw) continue;
    // Solana: preserve case. EVM: lowercase for consistent key matching.
    const addr = isSolana ? raw : raw.toLowerCase();

    result[addr] = {
      // base_token_price_quote_token = price expressed in the pair's quote token (e.g. USDT, WBNB, etc.)
      // This is what should be stored as "price" — matches what GeckoTerminal shows on the pair page.
      // base_token_price_native_currency would give BNB price even on USDT pairs, which is wrong.
      price:            parseNum(a.base_token_price_quote_token ?? a.base_token_price_native_currency),
      price_usd:        parseNum(a.base_token_price_usd),
      price_change_24h: parseNum(a.price_change_percentage?.h24 ?? a.price_percentage_change_h24 ?? 0),
      volume_24h:       parseNum(a.volume_usd?.h24 ?? 0),
      volume_24h_usd:   parseNum(a.volume_usd?.h24 ?? 0),
      liquidity:        parseNum(a.reserve_in_usd ?? 0),
      liquidity_usd:    parseNum(a.reserve_in_usd ?? 0),
      market_cap:       parseNum(a.market_cap_usd ?? a.fdv_usd ?? 0),
      market_cap_usd:   parseNum(a.market_cap_usd ?? a.fdv_usd ?? 0),
      updated_at:       new Date().toISOString(),
    };
  }
  return result;
};

/* ── Main sync ────────────────────────────────────────── */
const syncPrices = async () => {
  const t0 = Date.now();
  console.log(`[PriceWorker] Sync @ ${new Date().toISOString()}`);

  const allPairs = await loadPairs();
  if (!allPairs.length) { console.log('[PriceWorker] No pairs — skip'); return; }

  // Group by network
  const byNet = {};
  for (const p of allPairs) {
    const net = p.network?.toLowerCase();
    if (!net || !NETWORKS.includes(net)) continue;
    (byNet[net] ??= []).push(p);
  }

  const updates    = [];
  let   apiCalls   = 0;
  let   priceCount = 0;

  for (const [network, pairs] of Object.entries(byNet)) {
    const geckoNet = NETWORK_MAP[network];
    if (!geckoNet) { console.warn(`[PriceWorker] No GT mapping for: ${network}`); continue; }

    const batches = chunks(pairs, BATCH_SIZE);
    console.log(`[PriceWorker] ${network}: ${pairs.length} pairs → ${batches.length} batch(es)`);

    for (const batch of batches) {
      // Solana: preserve case. EVM: lowercase for GeckoTerminal URL matching.
      const isSolana = network === 'solana';
      const addrs    = batch.map(p => isSolana ? p.pool_address : p.pool_address.toLowerCase());
      const priceMap = await fetchBatchPrices(geckoNet, addrs);
      apiCalls++;

      for (const pair of batch) {
        const key   = isSolana ? pair.pool_address : pair.pool_address.toLowerCase();
        const stats = priceMap[key];
        if (!stats) continue;
        // Only update if we got a real price
        if (stats.price <= 0 && stats.price_usd <= 0) continue;

        updates.push({
          id: pair.id,
          price:            String(stats.price),
          price_usd:        String(stats.price_usd),
          price_change_24h: String(stats.price_change_24h),
          volume_24h:       String(stats.volume_24h),
          volume_24h_usd:   String(stats.volume_24h_usd),
          liquidity:        String(stats.liquidity),
          liquidity_usd:    String(stats.liquidity_usd),
          // market_cap may be bigint in old schema — send integer
          market_cap:       Math.floor(stats.market_cap),
          market_cap_usd:   Math.floor(stats.market_cap_usd),
          updated_at:       stats.updated_at,
        });
        priceCount++;
      }

      if (batches.length > 1) await sleep(500);
    }

    const nets = Object.keys(byNet);
    if (network !== nets[nets.length - 1]) await sleep(2000);
  }

  // Persist to Supabase in batches of 20
  for (const batch of chunks(updates, 20)) {
    await savePrices(batch);
  }

  const elapsed = ((Date.now() - t0) / 1000).toFixed(1);
  console.log(`[PriceWorker] Done — ${priceCount} prices synced, ${apiCalls} API calls, ${elapsed}s`);
};

/* ── Bootstrap ────────────────────────────────────────── */
(async () => {
  console.log('╔══════════════════════════════════════╗');
  console.log('║  NEXUS Price Worker                  ║');
  console.log(`║  Interval : every ${SYNC_INTERVAL_SEC}s              ║`);
  console.log(`║  Batch    : ${BATCH_SIZE} pools/call              ║`);
  console.log(`║  Networks : ${NETWORKS.join(', ')}       ║`);
  console.log('║  Storage  : Supabase (Go reads DB)   ║');
  console.log('╚══════════════════════════════════════╝');

  // Run immediately on startup
  await syncPrices();

  // Schedule
  const mins  = Math.max(1, Math.round(SYNC_INTERVAL_SEC / 60));
  const cexpr = `*/${mins} * * * *`;
  console.log(`[PriceWorker] Cron: "${cexpr}"`);
  cron.schedule(cexpr, syncPrices);
})();
