'use strict';
/* Reads the Terminal's 1-minute candle store through its own candle engine (read-only), so the
   session filter, symbol names and ids are the Terminal's, not a second copy of its rules.
     node dump.js meta                         -> JSON { start, ready: {nse, mcx}, markets: {stocks: n, ...} }
     node dump.js rows   <market> <from> <to>  -> CSV symbol,epoch,open,high,low,close,volume
     node dump.js counts <market> <from> <to>  -> CSV symbol,day,rows   (the check before a push)
   market = stocks | index | mcx; dates are IST YYYY-MM-DD, both included. */
const fs = require('fs'), path = require('path');
const ROOT = process.env.TERMINAL_ROOT || 'E:/dhan-bot-updated';
const ce = require(path.join(ROOT, 'candle-engine.js'));
const IST = 19800, dayOf = (ts) => new Date((ts + IST) * 1000).toISOString().slice(0, 10);

// [key (folder), symbol] of every instrument that has a folder in the store
function keys(market) {
  const dirs = fs.readdirSync(path.join(ce.STORE, market), { withFileTypes: true }).filter((d) => d.isDirectory()).map((d) => d.name);
  if (market !== 'stocks') return dirs.map((k) => [k, k]);
  const name = new Map(ce.universe().map((u) => [String(u.securityId), u.symbol]));
  // a stock that left the list keeps the name saved with its candles
  const saved = (k) => { try { return JSON.parse(fs.readFileSync(path.join(ce.STORE, market, k, 'manifest.json'), 'utf8')).name; } catch { return null; } };
  const out = dirs.map((k) => [k, name.get(k) || saved(k) || k]);
  if (new Set(out.map((x) => x[1])).size !== out.length) throw new Error('two stock folders share one symbol');
  return out;
}

const [cmd, market, from, to] = process.argv.slice(2);
if (cmd === 'meta') {
  const sig = String((JSON.parse(fs.readFileSync(path.join(ce.STORE, '_ready.json'), 'utf8')) || {}).sig || '');
  const day = sig.slice(0, 10), prev = new Date(Date.parse(`${day}T00:00:00Z`) - 864e5).toISOString().slice(0, 10);
  // "<day>-nse" = that day's MCX session was not over when the candles were called ready
  console.log(JSON.stringify({ start: ce.START, ready: { nse: day, mcx: sig.endsWith('-nse') ? prev : day },
    markets: Object.fromEntries(['stocks', 'index', 'mcx'].map((m) => [m, keys(m).length])) }));
} else if (cmd === 'rows' || cmd === 'counts') {
  const out = [];
  const flush = () => { fs.writeSync(1, out.join('')); out.length = 0; };
  for (const [key, symbol] of keys(market).sort((a, b) => (a[1] < b[1] ? -1 : 1))) {
    const cs = ce.read(market, key, { from, to });
    if (cmd === 'rows') for (const c of cs) out.push(`${symbol},${c.timestamp},${c.open},${c.high},${c.low},${c.close},${c.volume ?? 0}\n`);
    else { const n = {}; for (const c of cs) { const d = dayOf(c.timestamp); n[d] = (n[d] || 0) + 1; } for (const d of Object.keys(n)) out.push(`${symbol},${d},${n[d]}\n`); }
    flush();
  }
} else { console.error('usage: node dump.js meta | rows|counts <market> <from> <to>'); process.exit(2); }
