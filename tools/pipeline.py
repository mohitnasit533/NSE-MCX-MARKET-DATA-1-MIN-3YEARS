"""Owner's pipeline: Terminal candle store -> one Parquet file per market per trading day.

  python -I tools/pipeline.py convert            convert every finished day not converted yet (catches up)
  python -I tools/pipeline.py verify [--all]     row counts per symbol per day against the source + secrets scan
  python -I tools/pipeline.py publish            convert, verify, commit and push the new days (the daily job)

A day file is written once and never changed, so a push only adds files.
"""
import csv, datetime as dt, io, json, os, re, subprocess, sys
import pyarrow as pa, pyarrow.compute as pc, pyarrow.csv as pacsv, pyarrow.parquet as pq

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DUMP = os.path.join(REPO, 'tools', 'dump.js')
FOLDER = {'stocks': 'nse-stocks', 'index': 'nse-index', 'mcx': 'mcx'}
INDEX = os.path.join(REPO, 'index.csv')      # market,date,symbols,rows,bytes: one line per day file
SYMBOLS = os.path.join(REPO, 'symbols.csv')  # market,symbol,first_date,last_date,days,rows
COLUMNS = ['symbol', 'timestamp', 'epoch', 'open', 'high', 'low', 'close', 'volume']
IST = 19800
MAX_FILE = 95 * 2**20   # GitHub refuses files of 100 MB
MAX_PUSH = 1500 * 2**20  # GitHub refuses pushes over 2 GB


def node(*args):
    return subprocess.run(['node', '--max-old-space-size=4000', DUMP, *args], check=True, capture_output=True).stdout


def read_csv(path):
    if not os.path.exists(path): return []
    with open(path, newline='') as f: return list(csv.DictReader(f))


def write_csv(path, rows, fields):
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fields, lineterminator='\n'); w.writeheader(); w.writerows(rows)


def day_path(market, day):
    return os.path.join(REPO, FOLDER[market], day[:4], f'{day}.parquet')


def months(first, last):  # [(from, to)] one pair per calendar month between two days
    out, d = [], dt.date.fromisoformat(first)
    end = dt.date.fromisoformat(last)
    while d <= end:
        nxt = (d.replace(day=1) + dt.timedelta(days=32)).replace(day=1)
        out.append((d.isoformat(), min(end, nxt - dt.timedelta(days=1)).isoformat())); d = nxt
    return out


def convert():
    meta = json.loads(node('meta'))
    index, new = read_csv(INDEX), []
    syms = {(r['market'], r['symbol']): r for r in read_csv(SYMBOLS)}
    types = {'symbol': pa.string(), 'epoch': pa.int64(), 'open': pa.float64(), 'high': pa.float64(), 'low': pa.float64(), 'close': pa.float64(), 'volume': pa.float64()}
    for market in FOLDER:
        ready = meta['ready']['mcx' if market == 'mcx' else 'nse']
        done = max((r['date'] for r in index if r['market'] == market), default='')
        first = (dt.date.fromisoformat(done) + dt.timedelta(days=1)).isoformat() if done else meta['start']
        for a, b in months(first, ready) if first <= ready else []:
            raw = node('rows', market, a, b)
            if not raw: continue
            t = pacsv.read_csv(io.BytesIO(raw), read_options=pacsv.ReadOptions(column_names=list(types)), convert_options=pacsv.ConvertOptions(column_types=types))
            local = pc.add(t['epoch'], IST)  # IST wall clock, kept without a time zone so every language reads the same digits
            t = t.append_column('day', pc.divide(local, 86400)).append_column('timestamp', pc.multiply(local, 1000).cast(pa.timestamp('ms')))
            t = t.set_column(t.schema.get_field_index('volume'), 'volume', pc.round(t['volume']).cast(pa.int64()))
            t = t.sort_by([('day', 'ascending'), ('symbol', 'ascending'), ('epoch', 'ascending')])
            for d in pc.unique(t['day']).to_pylist():
                day = (dt.date(1970, 1, 1) + dt.timedelta(days=d)).isoformat()
                part = t.filter(pc.equal(t['day'], d)).select(COLUMNS)
                per = part.group_by('symbol').aggregate([('epoch', 'count'), ('epoch', 'count_distinct')])
                assert per['epoch_count'].equals(per['epoch_count_distinct']), f'{market} {day}: a minute is there twice'
                path = day_path(market, day)
                assert not os.path.exists(path), f'{path} is already there: day files are never rewritten'
                os.makedirs(os.path.dirname(path), exist_ok=True)
                pq.write_table(part, path + '.tmp', compression='zstd', compression_level=12)
                os.replace(path + '.tmp', path)
                size = os.path.getsize(path)
                assert size < MAX_FILE, f'{path} is {size} bytes: over GitHub\'s file limit'
                index.append({'market': market, 'date': day, 'symbols': per.num_rows, 'rows': part.num_rows, 'bytes': size}); new.append((market, day))
                for s, n in zip(per['symbol'].to_pylist(), per['epoch_count'].to_pylist()):
                    r = syms.setdefault((market, s), {'market': market, 'symbol': s, 'first_date': day, 'last_date': day, 'days': 0, 'rows': 0})
                    r.update(last_date=day, days=int(r['days']) + 1, rows=int(r['rows']) + n)
            print(f'{market} {a}..{b}: {t.num_rows} rows', flush=True)
            # saved after every month: a stopped run carries on where it was
            write_csv(INDEX, sorted(index, key=lambda r: (r['market'], r['date'])), ['market', 'date', 'symbols', 'rows', 'bytes'])
            write_csv(SYMBOLS, sorted(syms.values(), key=lambda r: (r['market'], r['symbol'])), ['market', 'symbol', 'first_date', 'last_date', 'days', 'rows'])
    return new


# Only these may be published; any other file (settings, keys, logs, dotfiles) stops the push.
ALLOWED = re.compile(r'^(README\.md|LICENSE|\.gitignore|index\.csv|symbols\.csv|examples/node/package(-lock)?\.json|[\w/-]+\.(parquet|py|js|mjs|ps1|md))$')
SECRET_TEXT = re.compile(r'eyJ[A-Za-z0-9_-]{20,}[.]|(access[_-]?token|client[_-]?secret|api[_-]?key|password|passwd|totp|\bpin)["\']?\s*[:=]\s*["\']?[A-Za-z0-9+/_-]{6,}|[\w.+-]+@(gmail|yahoo|outlook|hotmail)[.]', re.I)


def secrets_scan():
    """Every file git would publish: an allowed kind, no secret-looking text; data files hold the 8 columns only."""
    files = subprocess.run(['git', '-C', REPO, 'ls-files', '-co', '--exclude-standard'], check=True, capture_output=True, text=True).stdout.split('\n')
    bad = []
    for f in filter(None, files):
        p = os.path.join(REPO, f)
        if not os.path.exists(p): continue
        if not ALLOWED.match(f): bad.append(f'{f}: not a kind of file this repo publishes')
        elif f.endswith('.parquet'):
            if pq.read_schema(p).names != COLUMNS: bad.append(f'{f}: columns are not {COLUMNS}')
        elif os.path.getsize(p) > MAX_FILE: bad.append(f'{f}: too big')
        else:
            m = SECRET_TEXT.search(open(p, encoding='utf8', errors='replace').read())
            if m: bad.append(f'{f}: text looks like a secret or a private address near "{m.group(0)[:12]}"')
    return bad


def verify(days=None):
    """days = [(market, day)] to check, None = every day in index.csv. Returns the list of problems."""
    index = read_csv(INDEX)
    want = {(r['market'], r['date']) for r in index} if days is None else set(days)
    bad = secrets_scan()
    listed = {(r['market'], r['date']): r for r in index}
    for market in FOLDER:
        ds = sorted(d for m, d in want if m == market)
        if not ds: continue
        for a, b in months(ds[0], ds[-1]):
            src = {}
            for line in node('counts', market, a, b).decode().split():
                s, d, n = line.split(','); src.setdefault(d, {})[s] = int(n)
            for d in sorted(set(src) | {x for x in ds if a <= x <= b}):
                if (market, d) not in want:
                    # a full check: every day the source has must have its file
                    if days is None: bad.append(f'{market} {d}: in the source, no file')
                    continue
                path = day_path(market, d)
                if not os.path.exists(path) or (market, d) not in listed: bad.append(f'{market} {d}: file or index.csv line missing'); continue
                got = pq.read_table(path, columns=['symbol'])['symbol'].value_counts().to_pylist()
                got = {x['values']: x['counts'] for x in got}
                if got != src.get(d, {}):
                    diff = [s for s in set(got) | set(src.get(d, {})) if got.get(s) != src.get(d, {}).get(s)]
                    bad.append(f'{market} {d}: {len(diff)} symbols differ from the source, e.g. {sorted(diff)[:3]}')
                if int(listed[(market, d)]['rows']) != sum(got.values()): bad.append(f'{market} {d}: index.csv row count is wrong')
            print(f'checked {market} {a}..{b}', flush=True)
    return bad


def git(*args):
    return subprocess.run(['git', '-C', REPO, *args], check=True, capture_output=True, text=True).stdout


def publish():
    now = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=IST)
    if now.weekday() < 5 and (9, 0) <= (now.hour, now.minute) < (9, 30): return print('09:00-09:30 IST: no heavy work, the next run does it')
    new = convert()
    # also days converted by an earlier run that was stopped before its push
    pending = [f for f in git('ls-files', '-o', '--exclude-standard').split('\n') if f.endswith('.parquet')]
    rev = {v: k for k, v in FOLDER.items()}
    check = set(new) | {(rev[f.split('/')[0]], os.path.basename(f)[:10]) for f in pending if f.split('/')[0] in rev}
    bad = verify(sorted(check))
    if bad: print('NOT PUSHED:\n' + '\n'.join(bad)); sys.exit(1)
    if not pending: return print('nothing new')
    batch, size, batches = [], 0, []
    for f in sorted(pending):
        n = os.path.getsize(os.path.join(REPO, f))
        if batch and size + n > MAX_PUSH: batches.append(batch); batch, size = [], 0
        batch.append(f); size += n
    batches.append(batch)
    for i, b in enumerate(batches):
        for k in range(0, len(b), 200): git('add', '--', *b[k:k + 200])
        if i == len(batches) - 1: git('add', 'index.csv', 'symbols.csv')  # the lists go with the last files
        days = sorted({os.path.basename(f)[:10] for f in b})
        git('commit', '-m', f'Data: {days[0]} to {days[-1]} ({len(b)} day files)')
        git('push', 'origin', 'HEAD')
        print(f'pushed {len(b)} files', flush=True)


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else ''
    if cmd == 'convert': print(f'{len(convert())} day files written')
    elif cmd == 'verify':
        bad = verify(None if '--all' in sys.argv else [])
        print('\n'.join(bad) if bad else 'OK'); sys.exit(1 if bad else 0)
    elif cmd == 'publish': publish()
    else: print(__doc__)
