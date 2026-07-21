/**
 * UNBOUND Price Worker
 * ------------------
 * Every SYNC_INTERVAL_SECONDS:
 *  1. Reads all pairs from PostgreSQL (direct connection)
 *  2. Groups by network
 *  3. Calls GeckoTerminal /pools/multi/{addresses} — 1 API call per network
 *  4. Parses price, price_change_24h, volume_24h, liquidity, market_cap
 *  5. UPDATEs (never inserts) the 'pairs' table in PostgreSQL
 *
 * Uses direct PostgreSQL connection (pg library) — same as the pair indexer server.
 */

import 'dotenv/config';
import pkg from 'pg';
import cron from 'node-cron';

const { Pool } = pkg;

/* ── Config ───────────────────────────────────────────── */
const SYNC_INTERVAL_SEC = parseInt(process.env.SYNC_INTERVAL_SECONDS || '39', 10);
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

/* ── Database Connection (same as server) ─────────────── */

// Parse DATABASE_URL if provided
if (process.env.DATABASE_URL) {
  try {
    const u = new URL(process.env.DATABASE_URL);
    if (!process.env.DB_HOST) process.env.DB_HOST = u.hostname;
    if (!process.env.DB_PORT) process.env.DB_PORT = u.port || '5432';
    if (!process.env.DB_USER) process.env.DB_USER = u.username;
    if (!process.env.DB_PASSWORD) process.env.DB_PASSWORD = u.password;
    if (!process.env.DB_NAME) process.env.DB_NAME = u.pathname.replace(/^\//, '');
  } catch (_) {}
}

// Fall back to PG* environment variables
if (!process.env.DB_HOST && process.env.PGHOST)         process.env.DB_HOST     = process.env.PGHOST;
if (!process.env.DB_USER && process.env.PGUSER)         process.env.DB_USER     = process.env.PGUSER;
if (!process.env.DB_PASSWORD && process.env.PGPASSWORD) process.env.DB_PASSWORD = process.env.PGPASSWORD;
if (!process.env.DB_NAME && process.env.PGDATABASE)     process.env.DB_NAME     = process.env.PGDATABASE;
if (!process.env.DB_PORT && process.env.PGPORT)         process.env.DB_PORT     = process.env.PGPORT;

// Defaults for local development
if (!process.env.DB_HOST) process.env.DB_HOST = '127.0.0.1';
if (!process.env.DB_PORT) process.env.DB_PORT = '55422';
if (!process.env.DB_USER) process.env.DB_USER = 'postgres';
if (!process.env.DB_PASSWORD) process.env.DB_PASSWORD = 'postgres';
if (!process.env.DB_NAME) process.env.DB_NAME = 'postgres';

// Mandatory check
const REQUIRED_SECRETS = ['DB_HOST', 'DB_USER', 'DB_PASSWORD'];
const missing = REQUIRED_SECRETS.filter(k => !process.env[k]);
if (missing.length > 0) {
  console.error(`[FATAL] Missing required env vars: ${missing.join(', ')}`);
  process.exit(1);
}

// Sanitize host (remove http:// prefix if present)
function sanitizeHost(raw) {
  if (!raw) return raw;
  return raw.trim().replace(/^https?:\/\//, '').replace(/\/$/, '');
}

const dbHost = sanitizeHost(process.env.DB_HOST);
const dbUser = process.env.DB_USER;
const dbPassword = process.env.DB_PASSWORD;
const dbName = process.env.DB_NAME || 'postgres';
const dbPort = parseInt(process.env.DB_PORT || '5432');

console.log(`DB connecting → host=${dbHost} port=${dbPort} user=${dbUser} db=${dbName}`);

const isLocalDb = dbHost === 'helium' || dbHost === 'localhost' || dbHost === '127.0.0.1';
const pool = new Pool({
  host: dbHost,
  port: dbPort,
  user: dbUser,
  password: dbPassword,
  database: dbName,
  ssl: isLocalDb ? false : { rejectUnauthorized: false },
});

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
      headers: { Accept: 'application/json', 'User-Agent': 'UNBOUND-PriceWorker/1.0' },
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

/** Load all pairs that have a pool_address, including current high/low for 24h tracking */
const loadPairs = async () => {
  try {
    const result = await pool.query(
      `SELECT id, network, pool_address, price, price_high_24h, price_low_24h 
       FROM pairs 
       WHERE pool_address IS NOT NULL AND pool_address != ''`
    );
    return result.rows || [];
  } catch (error) {
    console.error('[DB] loadPairs error:', error.message);
    return [];
  }
};

/**
 * Initialize price_history table for tracking 24h high/low.
 * Creates table if it doesn't exist.
 */
const initPriceHistoryTable = async () => {
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS price_history (
        id SERIAL PRIMARY KEY,
        pair_id TEXT NOT NULL,
        price NUMERIC NOT NULL,
        price_usd NUMERIC,
        timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        FOREIGN KEY (pair_id) REFERENCES pairs(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_price_history_pair_timestamp ON price_history(pair_id, timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_price_history_timestamp ON price_history(timestamp);
    `);
    console.log('[DB] price_history table ready ✓');
  } catch (error) {
    console.error('[DB] initPriceHistoryTable error:', error.message);
  }
};

/**
 * Record current price in price_history for 24h tracking
 */
const recordPriceHistory = async (pairId, price, priceUsd) => {
  try {
    await pool.query(
      `INSERT INTO price_history (pair_id, price, price_usd, timestamp) 
       VALUES ($1, $2, $3, NOW())`,
      [pairId, price, priceUsd]
    );
  } catch (error) {
    console.error(`[DB] recordPriceHistory ${pairId}:`, error.message);
  }
};

/**
 * Calculate 24h high and low from price_history
 * Returns { high24h, low24h } or null if insufficient data
 */
const calculate24hHighLow = async (pairId, currentPrice) => {
  try {
    const cutoff = new Date(Date.now() - 24 * 60 * 60 * 1000); // 24 hours ago
    const result = await pool.query(
      `SELECT MAX(price) as high, MIN(price) as low 
       FROM price_history 
       WHERE pair_id = $1 AND timestamp >= $2`,
      [pairId, cutoff]
    );
    
    if (result.rows && result.rows.length > 0) {
      const { high, low } = result.rows[0];
      // Include current price in calculation
      const high24h = Math.max(parseFloat(high) || 0, currentPrice);
      const low24h = low ? Math.min(parseFloat(low), currentPrice) : currentPrice;
      return { high24h, low24h };
    }
    
    // If no history, use current price as both high and low
    return { high24h: currentPrice, low24h: currentPrice };
  } catch (error) {
    console.error(`[DB] calculate24hHighLow ${pairId}:`, error.message);
    return null;
  }
};

/**
 * Clean up price history older than 25 hours (keep a bit extra for safety)
 */
const cleanupOldPriceHistory = async () => {
  try {
    const cutoff = new Date(Date.now() - 25 * 60 * 60 * 1000);
    const result = await pool.query(
      `DELETE FROM price_history WHERE timestamp < $1`,
      [cutoff]
    );
    if (result.rowCount > 0) {
      console.log(`[DB] Cleaned up ${result.rowCount} old price history records`);
    }
  } catch (error) {
    console.error('[DB] cleanupOldPriceHistory error:', error.message);
  }
};

/**
 * UPDATE gecko price columns for a batch of pairs.
 * Uses individual updates to avoid upsert inserting new rows.
 * CRITICAL: Only updates gecko_* columns, never touches exchange prices.
 */
const savePrices = async (updates) => {
  if (!updates.length) return;
  let errors = 0;
  for (const { id, ...fields } of updates) {
    try {
      const setClause = Object.keys(fields)
        .map((key, idx) => `${key} = $${idx + 2}`)
        .join(', ');
      const values = [id, ...Object.values(fields)];
      await pool.query(
        `UPDATE pairs SET ${setClause} WHERE id = $1`,
        values
      );
    } catch (error) {
      errors++;
      if (errors <= 3) console.error(`[DB] update ${id}:`, error.message);
    }
  }
  if (errors > 3) console.error(`[DB] ... and ${errors - 3} more update errors`);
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
      price:            parseNum(a.base_token_price_quote_token ?? a.base_token_price_native_currency),
      price_usd:        parseNum(a.base_token_price_usd),
      price_change_24h: parseNum(a.price_change_percentage?.h24 ?? a.price_percentage_change_h24 ?? 0),
      price_high_24h:   parseNum(a.ohlcv_usd?.h24?.high ?? a.price_h24 ?? 0),
      price_low_24h:    parseNum(a.ohlcv_usd?.h24?.low ?? a.price_l24 ?? 0),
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

        // Record price in history for 24h tracking
        await recordPriceHistory(pair.id, stats.price, stats.price_usd);

        // Calculate 24h high/low from our tracked history
        const highLow = await calculate24hHighLow(pair.id, stats.price);
        
        // Use our calculated values, fallback to GeckoTerminal if our calculation fails
        const priceHigh24h = highLow?.high24h || stats.price_high_24h || stats.price;
        const priceLow24h = highLow?.low24h || stats.price_low_24h || stats.price;

        // CRITICAL: Price-worker ONLY updates gecko_* columns.
        // Exchange prices (price, price_usd, price_change_24h) are NEVER touched by price-worker.
        // Volume is calculated ONLY from fills in our backend.
        updates.push({
          id: pair.id,
          gecko_price:            String(stats.price),
          gecko_price_usd:        String(stats.price_usd),
          gecko_price_change_24h: String(stats.price_change_24h),
          gecko_high_24h:         String(priceHigh24h),
          gecko_low_24h:          String(priceLow24h),
          // volume_24h and volume_24h_usd are NOT updated here - backend only!
          gecko_liquidity:        String(stats.liquidity),
          gecko_liquidity_usd:    String(stats.liquidity_usd),
          gecko_market_cap:       Math.floor(stats.market_cap),
          gecko_market_cap_usd:   Math.floor(stats.market_cap_usd),
          gecko_updated_at:       stats.updated_at,
        });
        priceCount++;
      }

      if (batches.length > 1) await sleep(500);
    }

    const nets = Object.keys(byNet);
    if (network !== nets[nets.length - 1]) await sleep(2000);
  }

  // Persist to DB in batches of 20
  for (const batch of chunks(updates, 20)) {
    await savePrices(batch);
  }

  // Clean up old price history (older than 25 hours)
  await cleanupOldPriceHistory();

  const elapsed = ((Date.now() - t0) / 1000).toFixed(1);
  console.log(`[PriceWorker] Done — ${priceCount} prices synced, ${apiCalls} API calls, ${elapsed}s`);
};

/* ── Bootstrap ────────────────────────────────────────── */
(async () => {
  console.log('╔══════════════════════════════════════╗');
  console.log('║  UNBOUND Price Worker                  ║');
  console.log(`║  Interval : every ${SYNC_INTERVAL_SEC}s              ║`);
  console.log(`║  Batch    : ${BATCH_SIZE} pools/call              ║`);
  console.log(`║  Networks : ${NETWORKS.join(', ')}       ║`);
  console.log('║  Storage  : PostgreSQL (Direct)      ║');
  console.log('║  24h H/L  : Self-tracked             ║');
  console.log('╚══════════════════════════════════════╝');

  // Test database connection
  try {
    await pool.query('SELECT NOW()');
    console.log('[DB] Connected successfully ✓');
  } catch (error) {
    console.error('[DB] Connection failed:', error.message);
    process.exit(1);
  }

  // Initialize price_history table
  await initPriceHistoryTable();

  // Run immediately on startup
  await syncPrices();

  // Schedule
  const mins  = Math.max(1, Math.round(SYNC_INTERVAL_SEC / 60));
  const cexpr = `*/${mins} * * * *`;
  console.log(`[PriceWorker] Cron: "${cexpr}"`);
  cron.schedule(cexpr, syncPrices);
})();
