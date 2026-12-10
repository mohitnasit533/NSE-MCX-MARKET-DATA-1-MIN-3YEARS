// Read the 1-minute candles in Node.js, or write them out as JSON (first: npm install, in this folder).
//   node read.mjs nse-stocks 2026-12-09                 every symbol of one day
//   node read.mjs nse-stocks 2026-12-09 RELIANCE        one symbol
//   add --json to save the result in the folder export/ instead of printing it
import fs from 'node:fs';
import path from 'node:path';
import { asyncBufferFromFile, parquetReadObjects } from 'hyparquet';
import { compressors } from 'hyparquet-compressors';

const ROOT = path.join(import.meta.dirname, '..', '..');

// Candles of one trading day: [{ symbol, timestamp ('YYYY-MM-DD HH:MM:SS' IST), epoch, open, high, low, close, volume }]
export async function loadDay(market, day, symbol, root = ROOT) {
  const file = await asyncBufferFromFile(path.join(root, market, day.slice(0, 4), `${day}.parquet`));
  const rows = await parquetReadObjects({ file, compressors });
  return rows.filter((r) => !symbol || r.symbol === symbol).map((r) => ({ ...r,
    timestamp: r.timestamp.toISOString().slice(0, 19).replace('T', ' '), // stored as the IST wall clock
    epoch: Number(r.epoch), volume: Number(r.volume) }));
}

if (import.meta.filename === path.resolve(process.argv[1])) {
  const a = process.argv.slice(2).filter((x) => !x.startsWith('--'));
  if (a.length < 2) { console.error('usage: node read.mjs <market> <YYYY-MM-DD> [SYMBOL] [--json]'); process.exit(2); }
  const rows = await loadDay(...a);
  if (process.argv.includes('--json')) {
    const out = path.join(ROOT, 'export', `${a.join('_')}.json`);
    fs.mkdirSync(path.dirname(out), { recursive: true });
    fs.writeFileSync(out, JSON.stringify(rows));
    console.log(`${rows.length} candles -> ${out}`);
  } else {
    console.table(rows.slice(0, 5));
    console.log(`${rows.length} candles, ${new Set(rows.map((r) => r.symbol)).size} symbols (first 5 shown)`);
  }
}
