'use strict';
/* Reads the Terminal's data stores (read-only) through its own code, so session filters, symbol names and ids are the
   Terminal's, not a second copy of its rules.
     node dump.js meta                         -> JSON { start, ready: { nse, mcx, idxopt, futures } }
     node dump.js rows   <market> <from> <to>  -> CSV rows (columns: see FIELDS in pipeline.py)
     node dump.js counts <market> <from> <to>  -> CSV key,day,rows   (the check before a push)
   market = stocks | index | mcx | idxopt | futures; dates are IST YYYY-MM-DD, both included. */
const fs = require('fs'), path = require('path');
const ROOT = process.env.TERMINAL_ROOT || 'E:/dhan-bot-updated';
const ce = require(path.join(ROOT, 'candle-engine.js'));
const IST = 19800, dayOf = (ts) => new Date((ts + IST) * 1000).toISOString().slice(0, 10);
const todayIst = () => dayOf(Math.floor(Date.now() / 1000));
const OPT_DIR = path.join(ROOT, 'data', 'index-options');
const OPT = { NIFTY: 'nifty-weekly-1m', BANKNIFTY: 'banknifty-monthly-1m', SENSEX: 'sensex-weekly-1m' };
const FUT_DIR = path.join(ROOT, 'data', 'futures', 'dhan');
const EXCH = { NSE_FNO: 'NSE', BSE_FNO: 'BSE', MCX_COMM: 'MCX' };

// [key (folder), symbol] of every instrument that has a folder in the candle store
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

// every futures contract Dhan's saved instrument list has (live ones; expired ones get no new rows), by file name
function contracts() {
  const F = require(path.join(ROOT, 'scripts', 'research', 'dhan-futures', 'fetch.js'));
  const all = F.liveContracts(fs.readFileSync(path.join(ROOT, '.dhan-instruments-cache.csv'), 'utf8'), '0000-00-00');
  return new Map(all.map((c) => [c.sym.replace(/[^A-Za-z0-9_.-]/g, '_'), c]));
}

// one record per row, oldest day first: { key, day, line }
function* records(market, from, to) {
  if (market === 'idxopt') {
    for (const [sym, dir] of Object.entries(OPT)) {
      for (const f of fs.readdirSync(path.join(OPT_DIR, dir)).filter((x) => /^\d{4}-\d\d-\d\d\.json$/.test(x)).sort()) {
        const day = f.slice(0, 10); if (day < from || day > to) continue;
        const j = JSON.parse(fs.readFileSync(path.join(OPT_DIR, dir, f), 'utf8'));
        // a day with a minute twice in any strike (two strikes mixed: SENSEX 23-25 Sep 2025) is wrong in the source: left out whole
        const legs = ['CALL', 'PUT'].flatMap((s) => Object.values(j[s] || {}));
        if (legs.some((l) => new Set(l.timestamp).size !== l.timestamp.length)) { console.error(`left out ${sym} ${day}: a minute is there twice in the source`); continue; }
        for (const side of ['CALL', 'PUT']) for (const off of Object.keys(j[side] || {}).sort((a, b) => a - b)) {
          const l = j[side][off];
          for (let i = 0; i < l.timestamp.length; i++) {
            if (dayOf(l.timestamp[i]) !== day) throw new Error(`${dir}/${f}: a candle of another day`);
            yield { key: `${sym}|${side}|${off}`, day, line: `${sym},${l.timestamp[i]},${side},${off},${l.strike[i]},${l.spot[i]},${l.open[i]},${l.high[i]},${l.low[i]},${l.close[i]},${l.volume[i] ?? 0},${l.oi[i] ?? 0},${l.iv[i] ?? ''}` };
          }
        }
      }
    }
  } else if (market === 'futures') {
    const cs = contracts();
    for (const f of fs.readdirSync(FUT_DIR).filter((x) => x.endsWith('-FUT.json')).sort()) {
      const sym = f.slice(0, -5), c = cs.get(sym); if (!c) throw new Error(`${f}: not in Dhan's instrument list, exchange unknown`);
      const j = JSON.parse(fs.readFileSync(path.join(FUT_DIR, f), 'utf8'));
      for (let i = 0; i < j.timestamp.length; i++) {
        const day = dayOf(j.timestamp[i]); if (day < from || day > to) continue;
        yield { key: c.sym, day, line: `${c.sym},${j.timestamp[i]},${EXCH[c.seg]},${c.expiry},${j.open[i]},${j.high[i]},${j.low[i]},${j.close[i]},${j.volume[i] ?? 0},${j.oi[i] ?? 0}` };
      }
    }
  } else {
    for (const [key, symbol] of keys(market).sort((a, b) => (a[1] < b[1] ? -1 : 1))) {
      for (const c of ce.read(market, key, { from, to })) yield { key: symbol, day: dayOf(c.timestamp), line: `${symbol},${c.timestamp},${c.open},${c.high},${c.low},${c.close},${c.volume ?? 0}` };
    }
  }
}

function meta() {
  const sig = String((JSON.parse(fs.readFileSync(path.join(ce.STORE, '_ready.json'), 'utf8')) || {}).sig || '');
  const day = sig.slice(0, 10), prev = new Date(Date.parse(`${day}T00:00:00Z`) - 864e5).toISOString().slice(0, 10);
  // index options: fetched day by day, oldest first, one index after the other: ready to the last day all three have
  const optLast = Object.values(OPT).map((d) => fs.readdirSync(path.join(OPT_DIR, d)).filter((x) => /^\d{4}-\d\d-\d\d\.json$/.test(x)).sort().at(-1).slice(0, 10)).sort()[0];
  // futures: every contract is asked to the last finished day; ready to the day every live contract was asked to
  const asked = JSON.parse(fs.readFileSync(path.join(FUT_DIR, '_asked.json'), 'utf8')), today = todayIst();
  const futLast = [...contracts().values()].filter((c) => c.expiry >= today).map((c) => asked[c.sym] || '0000-00-00').sort()[0];
  // "<day>-nse" = that day's MCX session was not over when the candles were called ready
  return { start: ce.START, ready: { nse: day, mcx: sig.endsWith('-nse') ? prev : day, idxopt: optLast, futures: futLast } };
}

const [cmd, market, from, to] = process.argv.slice(2);
if (cmd === 'meta') console.log(JSON.stringify(meta()));
else if (cmd === 'rows' || cmd === 'counts') {
  const out = [], n = new Map();
  const flush = () => { fs.writeSync(1, out.join('')); out.length = 0; };
  for (const r of records(market, from, to)) {
    if (cmd === 'rows') { out.push(r.line + '\n'); if (out.length > 50000) flush(); }
    else { const k = `${r.key},${r.day}`; n.set(k, (n.get(k) || 0) + 1); }
  }
  if (cmd === 'counts') for (const [k, v] of n) out.push(`${k},${v}\n`);
  flush();
} else { console.error('usage: node dump.js meta | rows|counts <market> <from> <to>'); process.exit(2); }
