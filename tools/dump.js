'use strict';
/* Reads the Terminal's data stores (read-only) through its own code, so session filters, symbol names and ids are the
   Terminal's, not a second copy of its rules.
     node dump.js meta                         -> JSON { start, ready: { nse, mcx, idxopt, futures } }
     node dump.js rows   <market> <from> <to>  -> CSV rows (columns: see FIELDS in pipeline.py)
     node dump.js counts <market> <from> <to>  -> CSV key,day,rows   (the check before a push)
   market = stocks | index | mcx | idxopt | futures | stkopt; dates are IST YYYY-MM-DD, both included. */
const fs = require('fs'), path = require('path');
const ROOT = process.env.TERMINAL_ROOT || 'E:/dhan-bot-updated';
const ce = require(path.join(ROOT, 'candle-engine.js'));
const IST = 19800, dayOf = (ts) => new Date((ts + IST) * 1000).toISOString().slice(0, 10);
const todayIst = () => dayOf(Math.floor(Date.now() / 1000));
const OPT_DIR = path.join(ROOT, 'data', 'index-options');
const OPT = { NIFTY: 'nifty-weekly-1m', BANKNIFTY: 'banknifty-monthly-1m', SENSEX: 'sensex-weekly-1m' };
const FUT_DIR = path.join(ROOT, 'data', 'futures', 'dhan');
const EXCH = { NSE_FNO: 'NSE', BSE_FNO: 'BSE', MCX_COMM: 'MCX' };
// stock options: <id>_<day>_<CALL|PUT>_ATM[±n].json, the nearest monthly expiry (Dhan rolling expiryCode 1); next/ = the next
// monthly (roll days, expiryCode 2). _wrong-basis/ is never read.
const STK_DIR = path.join(ROOT, '.dhan-research', 'rolling-stk');
const STK_NAME = /^(\d+)_(\d{4}-\d\d-\d\d)_(CALL|PUT)_ATM([+-]\d+)?\.json$/;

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
  if (market === 'stkopt') {
    const name = new Map(keys('stocks').map(([k, s]) => [k, s]));
    const FH = require(path.join(ROOT, 'lib', 'fno-history')).fnoHistory(), OE = require(path.join(ROOT, 'lib', 'option-expiry'));
    // the monthly expiries on or after the day, as stock-runner.js reads the saved series: [nearest, next]
    const exp = (sym, day) => { const [y, m] = day.split('-').map(Number); const l = (FH.expiriesOn(sym, day) || []).filter((e) => e >= day);
      return l.length > 1 ? l : [OE.calendarMonthly(y, m), OE.calendarMonthly(m === 12 ? y + 1 : y, (m % 12) + 1), OE.calendarMonthly(m >= 11 ? y + 1 : y, ((m + 1) % 12) + 1)].filter((e) => e >= day); };
    for (const [sub, which] of [['', 0], ['next', 1]]) {
      const files = fs.readdirSync(path.join(STK_DIR, sub)).map((f) => [f, STK_NAME.exec(f)]).filter(([, m]) => m && m[2] >= from && m[2] <= to)
        .sort((a, b) => (a[1][2] + a[0] < b[1][2] + b[0] ? -1 : 1));
      for (const [f, [, id, day, side, o]] of files) {
        let l; try { l = JSON.parse(fs.readFileSync(path.join(STK_DIR, sub, f), 'utf8')); } catch (e) { console.error(`left out ${sub}/${f}: ${e.message}`); continue; }
        const ts = l.timestamp || [];
        if (new Set(ts).size !== ts.length || ts.some((t) => dayOf(t) !== day)) { console.error(`left out ${sub}/${f}: a minute twice or of another day`); continue; }
        const sym = name.get(id) || id, off = Number(o || 0), e = exp(sym, day)[which] || '';
        for (let i = 0; i < ts.length; i++) {
          yield { key: `${sym}|${e}|${side}|${off}`, day, line: `${sym},${ts[i]},${id},${e},${side},${off},${l.strike?.[i] ?? ''},${l.spot?.[i] ?? ''},${l.open[i]},${l.high[i]},${l.low[i]},${l.close[i]},${l.volume?.[i] ?? 0},${l.oi?.[i] ?? 0},${l.iv?.[i] ?? ''}` };
        }
      }
    }
  } else if (market === 'idxopt') {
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

// owner 15 Dec 2026: "UPLOAD LIST NEED TO BE COMPLETED BEFORE UPLOAD AND DELETE": { day: open asks } of the stock option Fetcher
// (scripts/research/stock-options-fetch.js fillStep: its todo list, normal and split-basis, the keeper's strikes still to ask, and
// every retry memo line). A day not listed is complete; a final empty (stock-options-empty.json) closes its ask.
// shortcut: the asks are gathered as fillStep gathers them (lines 255-277 there); a new kind of ask there must be added here too.
function openStockDays() {
  const F = require(path.join(ROOT, 'scripts', 'research', 'stock-options-fetch.js')), POL = path.join(ROOT, 'data', 'data-police');
  const rd = (f, d) => { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch { return d; } };
  const ids = Object.fromEntries(ce.universe().map((u) => [u.symbol, u.securityId])), symOf = Object.fromEntries(Object.entries(ids).map(([s, id]) => [String(id), s]));
  const empty = rd(path.join(POL, 'stock-options-empty.json'), {}), retry = rd(path.join(POL, 'stock-options-retry.json'), {});
  const state = rd(path.join(ROOT, 'data', 'data-keeper', 'state.json'), {});
  const keeper = (state.lastDhan || []).map((k) => { const [id, day, side] = String(k).split('_'); return { id, day, side }; });
  const wrong = [[STK_DIR, 'no saved CALL price (wrong-basis refetch)'], [F.NEXT, 'live trades the next expiry (wrong-basis refetch)']].flatMap(([dir, why]) => {
    let names = []; try { names = fs.readdirSync(path.join(dir, '_wrong-basis')); } catch { /* none moved */ }
    return names.map((f) => f.match(/^(\d+)_(\d{4}-\d{2}-\d{2})_(CALL|PUT)_ATM\.json$/)).filter((m) => m && symOf[m[1]]).map((m) => ({ symbol: symOf[m[1]], day: m[2], side: m[3], why }));
  });
  const items = [...keeper, ...(rd(path.join(POL, 'option-requests.json'), {}).items || []), ...wrong];
  const skip = (id, day) => F.beforeAction(symOf[id], day), MW = require(path.join(ROOT, 'lib', 'missing-why'));
  // retry = {}: a day waiting on a retry is counted below, not hidden
  const opts = { from: require(path.join(ROOT, 'lib', 'backtest-window')).FROM, empty, retry: {}, skip, has: (id, d, s, next) => MW.hasPrices(F.fileOf(id, d, s, 0, next ? F.NEXT : STK_DIR)) };
  const out = {}, add = (d) => { out[d] = (out[d] || 0) + 1; };
  for (const g of [...F.todo(items, ids, opts), ...F.todo(items, ids, { ...opts, skip: (id, d) => !skip(id, d) })]) g.days.forEach(add);
  for (const [k, offs] of Object.entries(state.lastOffs || {})) for (const o of offs) {
    if (/^ATM[+-]\d{1,2}$/.test(o) && !empty[`${k}_${o}`] && !MW.hasPrices(path.join(STK_DIR, `${k}_${o}.json`))) add(k.split('_')[1]);
  }
  for (const k of Object.keys(retry)) add(k.split('_')[1]);
  return out;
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
  // stock options: the days before this go at the next month-end prune (scripts/data-prune.js), so they are pushed first
  const t = new Date(), pruneNext = require(path.join(ROOT, 'scripts', 'data-prune.js')).cutoff(Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + 1, 1, 6)).from;
  return { start: ce.START, ready: { nse: day, mcx: sig.endsWith('-nse') ? prev : day, idxopt: optLast, futures: futLast }, pruneNext };
}

const [cmd, market, from, to] = process.argv.slice(2);
if (cmd === 'meta') console.log(JSON.stringify(meta()));
else if (cmd === 'stkopen') console.log(JSON.stringify(openStockDays()));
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
