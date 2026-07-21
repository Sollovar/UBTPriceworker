import 'dotenv/config';
import pkg from 'pg';

const { Pool } = pkg;

const dbHost = process.env.DB_HOST || '127.0.0.1';
const dbPort = parseInt(process.env.DB_PORT || '55432');
const dbUser = process.env.DB_USER || 'postgres';
const dbPassword = process.env.DB_PASSWORD || 'postgres';
const dbName = process.env.DB_NAME || 'postgres';

console.log(`\n🔗 Connecting to PostgreSQL at ${dbHost}:${dbPort}/${dbName}...`);

const pool = new Pool({
  host: dbHost,
  port: dbPort,
  user: dbUser,
  password: dbPassword,
  database: dbName,
  ssl: false,
});

async function checkDatabase() {
  const client = await pool.connect();
  try {
    const result = await client.query(
      `SELECT id, base_symbol, quote_symbol, price_high_24h, price_low_24h, price, updated_at 
       FROM pairs 
       ORDER BY updated_at DESC 
       LIMIT 15`
    );

    console.log('\n📊 Pairs data from database:');
    console.log('='.repeat(140));
    
    if (!result.rows || result.rows.length === 0) {
      console.log('❌ No pairs found in database');
      return;
    }

    result.rows.forEach((pair, idx) => {
      const hasHigh = pair.price_high_24h && parseFloat(pair.price_high_24h) > 0;
      const hasLow = pair.price_low_24h && parseFloat(pair.price_low_24h) > 0;
      const highStatus = hasHigh ? '✅' : '❌';
      const lowStatus = hasLow ? '✅' : '❌';
      
      console.log(`\n[${idx + 1}] ${pair.base_symbol}/${pair.quote_symbol}`);
      console.log(`    ID: ${pair.id}`);
      console.log(`    Price:      ${pair.price}`);
      console.log(`    ${highStatus} 24h High:   ${pair.price_high_24h || 'NULL'}`);
      console.log(`    ${lowStatus} 24h Low:    ${pair.price_low_24h || 'NULL'}`);
      console.log(`    Updated:    ${pair.updated_at}`);
    });
    
    console.log('\n' + '='.repeat(140));
    console.log(`\n📈 Summary:`);
    console.log(`   Total pairs checked: ${result.rows.length}`);
    const withHigh = result.rows.filter(p => p.price_high_24h && parseFloat(p.price_high_24h) > 0).length;
    const withLow = result.rows.filter(p => p.price_low_24h && parseFloat(p.price_low_24h) > 0).length;
    console.log(`   ✅ Pairs with 24h High: ${withHigh}/${result.rows.length}`);
    console.log(`   ✅ Pairs with 24h Low:  ${withLow}/${result.rows.length}`);
    
    if (withHigh === 0 && withLow === 0) {
      console.log('\n⚠️  WARNING: No 24h high/low data found!');
      console.log('   → Price worker may not have synced yet');
      console.log('   → Or it\'s still extracting the data from GeckoTerminal');
      console.log('   → Make sure price-worker is running and has synced at least once');
    } else {
      console.log('\n✅ 24h high/low data is being saved successfully!');
    }
  } catch (err) {
    console.error('❌ Database Error:', err.message);
  } finally {
    client.release();
    await pool.end();
  }
}

checkDatabase();
