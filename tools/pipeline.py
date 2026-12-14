"""Owner's pipeline: Terminal candle store -> one Parquet file per market per trading day.

  python -I tools/pipeline.py convert            convert every finished day not converted yet (catches up)
  python -I tools/pipeline.py verify [--all]     row counts per symbol per day against the source + secrets scan
  python -I tools/pipeline.py publish            convert, verify, commit and push the new days (the daily job), then up to
                                                 300 MB of stock option days (stk-upload)
  python -I tools/pipeline.py stk-upload [MB]    stock option days only: next prune's days first, then newest first

A day file is written once and never changed, so a push only adds files.
"""
import csv, datetime as dt, glob, hashlib, io, json, os, re, subprocess, sys
import pyarrow as pa, pyarrow.compute as pc, pyarrow.csv as pacsv, pyarrow.parquet as pq

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DUMP = os.path.join(REPO, 'tools', 'dump.js')
FOLDER = {'stocks': 'nse-stocks', 'index': 'nse-index', 'mcx': 'mcx', 'idxopt': 'nse-index-options', 'futures': 'futures', 'stkopt': 'nse-stock-options'}
READY = {'stocks': 'nse', 'index': 'nse', 'mcx': 'mcx', 'idxopt': 'idxopt', 'futures': 'futures'}
f8, i8, st = pa.float64(), pa.int64(), pa.string()
OHLCV = [('open', f8), ('high', f8), ('low', f8), ('close', f8), ('volume', f8)]
# the columns dump.js writes, in order (volume and oi come as numbers and are saved as int64)
FIELDS = {m: [('symbol', st), ('epoch', i8), *OHLCV] for m in ('stocks', 'index', 'mcx')}
FIELDS['idxopt'] = [('symbol', st), ('epoch', i8), ('side', st), ('atm_offset', pa.int32()), ('strike', f8), ('spot', f8), *OHLCV, ('oi', f8), ('iv', f8)]
FIELDS['stkopt'] = [('symbol', st), ('epoch', i8), ('security_id', pa.int32()), ('expiry', st), ('side', st), ('atm_offset', pa.int32()), ('strike', f8), ('spot', f8), *OHLCV, ('oi', f8), ('iv', f8)]
FIELDS['futures'] = [('symbol', st), ('epoch', i8), ('exchange', st), ('expiry', st), *OHLCV, ('oi', f8)]
KEY = {m: ['symbol'] for m in FOLDER}  # one row per key per minute; the check counts rows per key per day
KEY['idxopt'] = ['symbol', 'side', 'atm_offset']
KEY['stkopt'] = ['symbol', 'expiry', 'side', 'atm_offset']
INDEX = os.path.join(REPO, 'index.csv')      # market,date,symbols,rows,bytes: one line per day file
SYMBOLS = os.path.join(REPO, 'symbols.csv')  # market,symbol,first_date,last_date,days,rows
COLUMNS = {m: ['symbol', 'timestamp'] + [n for n, _ in f[1:]] for m, f in FIELDS.items()}  # timestamp = IST wall clock
IST = 19800
MAX_FILE = 95 * 2**20   # GitHub refuses files of 100 MB
MAX_PUSH = 40 * 2**20  # GitHub cuts a slow push off (HTTP 408 at 121 MB on this line): small pushes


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


def day_files(market, day):  # a day over STK_FILE is split: <day>_part1.parquet, <day>_part2.parquet, ...
    p = day_path(market, day)
    return sorted(glob.glob(p) + glob.glob(p[:-8] + '_part*.parquet'))


def to_table(raw, market):
    types = dict(FIELDS[market])
    t = pacsv.read_csv(io.BytesIO(raw), read_options=pacsv.ReadOptions(column_names=list(types)), convert_options=pacsv.ConvertOptions(column_types=types))
    local = pc.add(t['epoch'], IST)  # IST wall clock, kept without a time zone so every language reads the same digits
    t = t.append_column('day', pc.divide(local, 86400)).append_column('timestamp', pc.multiply(local, 1000).cast(pa.timestamp('ms')))
    for c in ('volume', 'oi'):
        if c in types: t = t.set_column(t.schema.get_field_index(c), c, pc.round(t[c]).cast(pa.int64()))
    return t.sort_by([('day', 'ascending')] + [(k, 'ascending') for k in KEY[market]] + [('epoch', 'ascending')])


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
    for market in READY:  # stock options go by stk_upload
        ready = meta['ready'][READY[market]]
        done = max((r['date'] for r in index if r['market'] == market), default='')
        first = (dt.date.fromisoformat(done) + dt.timedelta(days=1)).isoformat() if done else meta['start']
        for a, b in months(first, ready) if first <= ready else []:
            raw = node('rows', market, a, b)
            if not raw: continue
            t = to_table(raw, market)
            for d in pc.unique(t['day']).to_pylist():
                day = (dt.date(1970, 1, 1) + dt.timedelta(days=d)).isoformat()
                part = t.filter(pc.equal(t['day'], d)).select(COLUMNS[market])
                per = part.group_by(KEY[market]).aggregate([('epoch', 'count'), ('epoch', 'count_distinct')])
                assert per['epoch_count'].equals(per['epoch_count_distinct']), f'{market} {day}: a minute is there twice'
                path = day_path(market, day)
                # a file not in index.csv is from a run stopped mid-month (never pushed): written again
                assert (market, day) not in {(r['market'], r['date']) for r in index}, f'{market} {day}: listed already, day files are never rewritten'
                os.makedirs(os.path.dirname(path), exist_ok=True)
                pq.write_table(part, path + '.tmp', compression='zstd', compression_level=12)
                os.replace(path + '.tmp', path)
                size = os.path.getsize(path)
                assert size < MAX_FILE, f'{path} is {size} bytes: over GitHub\'s file limit'
                bysym = part.group_by('symbol').aggregate([('epoch', 'count')])
                index.append({'market': market, 'date': day, 'symbols': bysym.num_rows, 'rows': part.num_rows, 'bytes': size}); new.append((market, day))
                for s, n in zip(bysym['symbol'].to_pylist(), bysym['epoch_count'].to_pylist()):
                    r = syms.setdefault((market, s), {'market': market, 'symbol': s, 'first_date': day, 'last_date': day, 'days': 0, 'rows': 0})
                    r.update(last_date=day, days=int(r['days']) + 1, rows=int(r['rows']) + n)
            print(f'{market} {a}..{b}: {t.num_rows} rows', flush=True)
            # saved after every month: a stopped run carries on where it was
            write_csv(INDEX, sorted(index, key=lambda r: (r['market'], r['date'])), ['market', 'date', 'symbols', 'rows', 'bytes'])
            write_csv(SYMBOLS, sorted(syms.values(), key=lambda r: (r['market'], r['symbol'])), ['market', 'symbol', 'first_date', 'last_date', 'days', 'rows'])
    return new


# Only these may be published; any other file (settings, keys, logs, dotfiles) stops the push.
ALLOWED = re.compile(r'^(README\.md|LICENSE|\.gitignore|index\.csv|symbols\.csv|nse-stock-options/files\.csv|examples/node/package(-lock)?\.json|[\w/-]+\.(parquet|py|js|mjs|ps1|md))$')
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
            want = next((COLUMNS[m] for m, d in FOLDER.items() if f.startswith(d + '/')), None)
            if pq.read_schema(p).names != want: bad.append(f'{f}: columns are not {want}')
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
        # stock options are read day by day: a month of them is about 500 MB of JSON
        for a, b in [(d, d) for d in ds] if market == 'stkopt' else months(ds[0], ds[-1]):
            src = {}
            for line in node('counts', market, a, b).decode().split():
                s, d, n = line.rsplit(',', 2); src.setdefault(d, {})[s] = int(n)
            for d in sorted(set(src) | {x for x in ds if a <= x <= b}):
                if (market, d) not in want:
                    # a full check: every day the source has must have its file
                    if days is None: bad.append(f'{market} {d}: in the source, no file')
                    continue
                files = day_files(market, d)
                if not files or (market, d) not in listed: bad.append(f'{market} {d}: file or index.csv line missing'); continue
                g = pa.concat_tables([pq.read_table(f, columns=KEY[market]) for f in files]).group_by(KEY[market]).aggregate([([], 'count_all')]).to_pylist()
                got = {'|'.join(str(r[k]) for k in KEY[market]): r['count_all'] for r in g}
                if got != src.get(d, {}):
                    diff = [s for s in set(got) | set(src.get(d, {})) if got.get(s) != src.get(d, {}).get(s)]
                    bad.append(f'{market} {d}: {len(diff)} symbols differ from the source, e.g. {sorted(diff)[:3]}')
                if int(listed[(market, d)]['rows']) != sum(got.values()): bad.append(f'{market} {d}: index.csv row count is wrong')
            print(f'checked {market} {a}..{b}', flush=True)
    return bad


def git(*args):
    return subprocess.run(['git', '-C', REPO, *args], check=True, capture_output=True, text=True).stdout


def hold():
    now = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=IST)
    return now.weekday() < 5 and (9, 0) <= (now.hour, now.minute) < (9, 30)


def publish():
    if hold(): return print('09:00-09:30 IST: no heavy work, the next run does it')
    publish_markets()
    stk_upload()


def publish_markets():
    new = convert()
    # also days converted by an earlier run that was stopped before its push
    # (stock option files left by a stopped stk_upload are not here: stk_convert writes them again)
    pending = [f for f in git('ls-files', '-o', '--exclude-standard').split('\n') if f.endswith('.parquet') and not f.startswith(FOLDER['stkopt'] + '/')]
    rev = {v: k for k, v in FOLDER.items()}
    check = set(new) | {(rev[f.split('/')[0]], os.path.basename(f)[:10]) for f in pending if f.split('/')[0] in rev}
    bad = verify(sorted(check))
    if bad: print('NOT PUSHED:\n' + '\n'.join(bad)); sys.exit(1)
    push()  # commits a stopped or failed run left unpushed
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
        push()
        print(f'pushed {len(b)} files', flush=True)


# ---- stock options (owner, 14 Dec 2026): about 12 GB of JSON, pushed a little every run. A day is converted again only when
# its set of saved files changed (the fetcher still fills old days); files.csv keeps the set each pushed day was made from.
TERMINAL = os.environ.get('TERMINAL_ROOT', 'E:/dhan-bot-updated')
STK = os.path.join(TERMINAL, '.dhan-research', 'rolling-stk')
STK_NAME = re.compile(r'^\d+_(\d{4}-\d\d-\d\d)_(CALL|PUT)_ATM([+-]\d+)?\.json$')
STATE = os.path.join(REPO, FOLDER['stkopt'], 'files.csv')  # date,files,json_bytes,sig
STK_RUN = 300 * 2**20   # converted and pushed per run at most
STK_FILE = 45 * 2**20   # owner: every file under 50 MB


def stk_days():
    """{day: (files, json_bytes, sig)} of the saved stock option files (top folder and next/; never _wrong-basis/)."""
    days = {}
    for sub in ('', 'next'):
        with os.scandir(os.path.join(STK, sub)) as it:
            for e in it:
                m = STK_NAME.match(e.name)
                if m: days.setdefault(m[1], []).append((sub + '/' + e.name, e.stat().st_size))
    return {d: (len(v), sum(n for _, n in v), hashlib.sha1('\n'.join(sorted(f for f, _ in v)).encode()).hexdigest()[:16]) for d, v in days.items()}


def stk_order(todo, prune_next):
    """The days the next month-end prune deletes first (oldest first), then the newest first."""
    return sorted(d for d in todo if d < prune_next) + sorted((d for d in todo if d >= prune_next), reverse=True)


def stk_convert(day, index, syms):
    """Writes the day's file(s) and its index.csv / symbols.csv lines; a day written before is replaced. Returns the bytes."""
    t = to_table(node('rows', 'stkopt', day, day), 'stkopt').select(COLUMNS['stkopt'])
    per = t.group_by(KEY['stkopt']).aggregate([('epoch', 'count'), ('epoch', 'count_distinct')])
    assert per['epoch_count'].equals(per['epoch_count_distinct']), f'stkopt {day}: a minute is there twice'
    old = day_files('stkopt', day)
    if any((r['market'], r['date']) == ('stkopt', day) for r in index):  # the fetcher added files: the day's earlier counts leave symbols.csv
        g = pa.concat_tables([pq.read_table(f, columns=['symbol']) for f in old]).group_by('symbol').aggregate([([], 'count_all')])
        for s, n in zip(g['symbol'].to_pylist(), g['count_all'].to_pylist()):
            r = syms[('stkopt', s)]; r.update(days=int(r['days']) - 1, rows=int(r['rows']) - n)
        index[:] = [r for r in index if (r['market'], r['date']) != ('stkopt', day)]
    for f in old: os.remove(f)  # also a file of a run stopped before its push
    if not t.num_rows: return 0
    path = day_path('stkopt', day); os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(t, path + '.tmp', compression='zstd', compression_level=12)
    n = -(-os.path.getsize(path + '.tmp') // STK_FILE)
    if n == 1: os.replace(path + '.tmp', path)
    else:  # split in row order (sorted by symbol): each part a self-contained file
        os.remove(path + '.tmp'); step = -(-t.num_rows // n)
        for i in range(n):
            p = path[:-8] + f'_part{i + 1}.parquet'
            pq.write_table(t.slice(i * step, step), p + '.tmp', compression='zstd', compression_level=12); os.replace(p + '.tmp', p)
    size = sum(os.path.getsize(f) for f in day_files('stkopt', day))
    assert all(os.path.getsize(f) < 50 * 2**20 for f in day_files('stkopt', day)), f'stkopt {day}: a file is over 50 MB'
    bysym = t.group_by('symbol').aggregate([('epoch', 'count')])
    index.append({'market': 'stkopt', 'date': day, 'symbols': bysym.num_rows, 'rows': t.num_rows, 'bytes': size})
    for s, c in zip(bysym['symbol'].to_pylist(), bysym['epoch_count'].to_pylist()):
        r = syms.setdefault(('stkopt', s), {'market': 'stkopt', 'symbol': s, 'first_date': day, 'last_date': day, 'days': 0, 'rows': 0})
        r.update(first_date=min(r['first_date'], day), last_date=max(r['last_date'], day), days=int(r['days']) + 1, rows=int(r['rows']) + c)
    return size


def stk_status(r):  # owner 15 Dec 2026: "UPLOAD LIST NEED TO BE COMPLETED BEFORE UPLOAD AND DELETE"
    return 'waiting' if int(r['open_asks']) else 'uploaded' if r['uploaded_sig'] == r['sig'] else 'complete'


def stk_upload(budget=STK_RUN):
    """Pushes complete stock option days (no open ask at the Fetcher: dump.js stkopen) whose file set is not pushed yet."""
    meta, open_ = json.loads(node('meta')), json.loads(node('stkopen'))
    state = {r['date']: r for r in read_csv(STATE)}  # a day pruned from the PC keeps its last line
    days = stk_days()
    for d in set(days) | set(open_) | set(state):
        n, b, sig = days.get(d, (0, 0, ''))
        r = state.setdefault(d, {'date': d, 'uploaded_sig': ''})
        if d in days or d in open_: r.update(open_asks=open_.get(d, 0), files=n, json_bytes=b, sig=sig)
        if d not in days and not r['uploaded_sig']: r['sig'] = ''  # asked, no file yet
    todo = stk_order([d for d, r in state.items() if stk_status(r) == 'complete' and d in days], meta['pruneNext'])
    index, syms = read_csv(INDEX), {(r['market'], r['symbol']): r for r in read_csv(SYMBOLS)}
    sent = size = 0; batch = []

    def commit():
        write_csv(INDEX, sorted(index, key=lambda r: (r['market'], r['date'])), ['market', 'date', 'symbols', 'rows', 'bytes'])
        write_csv(SYMBOLS, sorted((r for r in syms.values() if int(r['days']) > 0), key=lambda r: (r['market'], r['symbol'])), ['market', 'symbol', 'first_date', 'last_date', 'days', 'rows'])
        # a failed check stops before files.csv is saved: those days stay 'complete' and are converted again next run
        bad = verify([('stkopt', d) for d in batch])
        if bad: git('checkout', '--', 'index.csv', 'symbols.csv'); print('NOT PUSHED:\n' + '\n'.join(bad)); sys.exit(1)
        for r in state.values(): r['status'] = stk_status(r)
        write_csv(STATE, sorted(state.values(), key=lambda r: r['date']), ['date', 'status', 'open_asks', 'files', 'json_bytes', 'sig', 'uploaded_sig'])
        git('add', '-A', '--', FOLDER['stkopt'], 'index.csv', 'symbols.csv')
        if not git('diff', '--cached', '--name-only'): return
        git('commit', '-q', '-m', f'Stock options: {min(batch)} to {max(batch)} ({len(batch)} days)' if batch else 'Stock options: day status')
        push()
        if batch: print(f'pushed stock options {min(batch)}..{max(batch)} ({len(batch)} days, {size / 2**20:.0f} MB)', flush=True)

    for day in todo:
        if sent >= budget or hold(): break
        n = stk_convert(day, index, syms)
        state[day]['uploaded_sig'] = state[day]['sig']
        batch.append(day); size += n; sent += n
        if size >= MAX_PUSH: commit(); batch, size = [], 0
    commit()  # the last part, or only the day statuses
    per = {}
    for d, r in state.items(): per.setdefault(d[:7], {'complete': 0, 'waiting': 0, 'uploaded': 0})[stk_status(r)] += 1
    print('stock options by month (complete / waiting / uploaded):\n' + '\n'.join(f'{m} {c["complete"]} / {c["waiting"]} / {c["uploaded"]}' for m, c in sorted(per.items())))
    print(f'stock options: {sum(c["uploaded"] for c in per.values())} days in the repo, {sum(c["complete"] for c in per.values())} complete to push, {sum(c["waiting"] for c in per.values())} waiting on the Fetcher, {sent / 2**20:.0f} MB this run', flush=True)


def push(tries=3):
    for _ in range(tries):
        if subprocess.run(['git', '-C', REPO, 'push', '-q', 'origin', 'HEAD'], capture_output=True).returncode == 0: return
    sys.exit('push failed 3 times: the commits stay here and go with the next run')


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else ''
    if cmd == 'convert': print(f'{len(convert())} day files written')
    elif cmd == 'verify':
        bad = verify(None if '--all' in sys.argv else [])
        print('\n'.join(bad) if bad else 'OK'); sys.exit(1 if bad else 0)
    elif cmd == 'publish': publish()
    elif cmd == 'stk-upload': stk_upload(int(sys.argv[2]) * 2**20 if len(sys.argv) > 2 else STK_RUN)
    else: print(__doc__)
