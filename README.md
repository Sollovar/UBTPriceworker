# UNBOUND Price Worker

Standalone microservice that syncs live price + 24h change for all indexed pairs from GeckoTerminal.

## Why separate from the main server?

The main `server/` handles pair discovery (fetches trending pools, enriches token metadata).
This worker handles price updates on a fast 2-minute cycle.

Running them separately means:
- Each has its own rate limit budget
- If the price worker hits a 429, pair discovery is unaffected
- Can be scaled or restarted independently

## What it does

Every `SYNC_INTERVAL_SECONDS` (default: 120s):
1. Reads all pair IDs + pool addresses from PostgreSQL
2. Groups by network
3. Calls GeckoTerminal's `/pools/multi/{addresses}` endpoint — **1 API call per network** (up to 30 pools each)
4. Parses: `price`, `price_usd`, `price_change_24h`, `volume_24h`, `liquidity`, `market_cap`
5. Upserts updated stats back to the `pairs` table in PostgreSQL

## API call budget

| Worker             | Calls/cycle | Interval | Calls/min |
|--------------------|-------------|----------|-----------|
| server (discovery) | ~60         | 15 min   | 4         |
| price-worker       | 3           | 2 min    | 1.5       |
| **Total**          |             |          | **~5.5**  |

GeckoTerminal free tier allows 30 req/min → plenty of headroom.

## Setup

### Local Development

```bash
cd price-worker
npm install
cp .env.example .env
# Edit .env with your database credentials
npm start
```

### Deploy to Fly.io

#### Step 1: Prerequisites
- Fly.io account
- `flyctl` CLI installed (or use Fly.io dashboard)
- GitHub repository created (https://github.com/Sollovar/UBTPriceworker.git)

#### Step 2: Create Fly.io App (CLI)
```bash
cd price-worker
flyctl launch --name ubtpriceworker --region sin
# When prompted:
#   - Choose: Do not set up a Postgres database
#   - Choose: Do not set up payment method (if free tier)
```

#### Step 3: Set Environment Variables (CLI)
```bash
flyctl secrets set -a ubtpriceworker \
  DB_HOST="direct.your-cluster.flympg.net" \
  DB_PORT="5432" \
  DB_USER="your-user" \
  DB_PASSWORD="your-password" \
  DB_NAME="fly-db" \
  SYNC_INTERVAL_SECONDS="120" \
  BATCH_SIZE="30" \
  NETWORKS="bsc,base,solana"
```

#### Step 4: Deploy (CLI)
```bash
flyctl deploy -a ubtpriceworker
```

#### Step 5: Monitor Logs (CLI)
```bash
flyctl logs -a ubtpriceworker
```

### Deploy via Fly.io Dashboard

1. Go to https://fly.io/dashboard
2. Click "New App"
3. Upload this GitHub repository
4. Set app name to `ubtpriceworker`
5. Add all environment variables (see `.env.example`)
6. Deploy

## Configuration

All configuration via environment variables:

```env
# Database
DB_HOST=direct.your-cluster.flympg.net
DB_PORT=5432
DB_USER=your-user
DB_PASSWORD=your-password
DB_NAME=fly-db

# Sync settings
SYNC_INTERVAL_SECONDS=120  # How often to sync (seconds)
BATCH_SIZE=30               # Pools per API call
NETWORKS=bsc,base,solana    # Networks to sync
```

See `.env.example` for all options.

## Database Integration

This worker reads and updates the `pairs` table in PostgreSQL:
- **Reads**: Pair IDs and pool addresses to sync
- **Writes**: Updates `gecko_price`, `gecko_price_usd`, `gecko_price_change_24h`, `gecko_high_24h`, `gecko_low_24h`, `gecko_liquidity`, `gecko_liquidity_usd`, `gecko_market_cap`, `gecko_market_cap_usd`, `gecko_updated_at` columns

The Go backend reads these columns automatically - no changes needed.

## Monitoring

### Check if Running
```bash
# Via Fly.io CLI
flyctl status -a ubtpriceworker

# Or check logs
flyctl logs -a ubtpriceworker
```

### Expected Log Output
```
[INFO] Starting UNBOUND Price Worker...
[INFO] Connected to database: fly-db
[INFO] Syncing prices for networks: bsc,base,solana
[INFO] Fetching 30 BSC pairs from GeckoTerminal...
[INFO] Updated 30 pairs with latest prices
[INFO] Next sync in 120 seconds...
```

### Troubleshooting

**Database Connection Failed**
- Check environment variables in Fly.io dashboard
- Verify database is running and accessible
- Test connection: `psql postgresql://user:pass@host/db`

**API Rate Limit (429)**
- Increase `SYNC_INTERVAL_SECONDS` to 180+ seconds
- Decrease `BATCH_SIZE` to 20 or less

**No Updates to Database**
- Check logs for errors: `flyctl logs -a ubtpriceworker`
- Verify pairs exist in database: `SELECT COUNT(*) FROM pairs;`
- Check GeckoTerminal API is accessible

## Docker

The application is containerized and ready for Fly.io:
- `Dockerfile` - Multi-stage Node.js build
- `fly.toml` - Fly.io configuration

## GitHub Repository

Push to: https://github.com/Sollovar/UBTPriceworker.git

```bash
git remote add origin https://github.com/Sollovar/UBTPriceworker.git
git branch -M main
git push -u origin main
```

## Go Backend Integration

The Go backend in the main repository automatically reads the price data that this worker updates:

1. Backend API: `https://ubtbackend.fly.dev`
2. Fetches pairs with: `GET /api/v1/pairs`
3. Returns price data updated by this worker
4. Updates every 120 seconds (configurable)

No changes needed to the backend - it already reads the updated columns.

## Performance

- **Sync Time**: ~2-5 seconds per cycle (depends on network)
- **API Calls**: 3 per cycle (1 per network)
- **Database Queries**: ~10-15 per cycle
- **CPU Usage**: Minimal (Node.js idle between cycles)
- **Memory**: ~50-100 MB

## Architecture

```
GeckoTerminal API
        ↓
  (fetch prices)
        ↓
Price Worker (Fly.io)
        ↓
    (parse data)
        ↓
PostgreSQL (Fly.io)
        ↓
  (pairs table)
        ↓
Go Backend (Fly.io)
        ↓
  (serves API)
        ↓
    Frontend
```

## License

Part of UNBOUND DEX system.

## Support

For issues:
1. Check logs: `flyctl logs -a ubtpriceworker`
2. Check database connectivity
3. Verify GeckoTerminal API is accessible
4. Review configuration in Fly.io dashboard
