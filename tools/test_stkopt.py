"""Stock option conversion check: python -I tools/test_stkopt.py [day]
One day's Parquet table against its JSON files read here directly: same columns, same rows per file, same prices."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pipeline as P

day = sys.argv[1] if len(sys.argv) > 1 else '2023-12-01'
t = P.to_table(P.node('rows', 'stkopt', day, day), 'stkopt').select(P.COLUMNS['stkopt'])
assert t.column_names == ['symbol', 'timestamp', 'epoch', 'security_id', 'expiry', 'side', 'atm_offset', 'strike', 'spot', 'open', 'high', 'low', 'close', 'volume', 'oi', 'iv'], t.column_names
want = {}
for sub in ('', 'next'):
    for f in os.listdir(os.path.join(P.STK, sub)):
        m = P.STK_NAME.match(f)
        if not m or m[1] != day: continue
        j = json.load(open(os.path.join(P.STK, sub, f)))
        if j.get('timestamp'): want[(int(f.split('_')[0]), m[2], int(m[3] or 0), sub)] = j
rows = t.to_pylist()
got = {}
for r in rows: got.setdefault((r['security_id'], r['side'], r['atm_offset'], r['expiry']), []).append((r['epoch'], r['close']))
assert t.num_rows == sum(len(j['timestamp']) for j in want.values()), (t.num_rows, sum(len(j['timestamp']) for j in want.values()))
exp = {}
for (sid, side, off, sub), j in want.items():  # each file is one expiry's series: next/ the later expiry of the two
    g = [e for (a, b, c, e), v in got.items() if (a, b, c) == (sid, side, off) and v == list(zip(j['timestamp'], j['close']))]
    assert g, (sid, side, off, sub); exp[(sid, side, off, sub)] = g[0]
assert all(exp[k[:3] + ('',)] < e for k, e in exp.items() if k[3] == 'next' and k[:3] + ('',) in exp), 'next/ must be the later expiry'
assert all(str(r['timestamp'])[:10] == day for r in rows[:1000])
print(f'OK {day}: {t.num_rows} rows from {len(want)} files, {len(t.column_names)} columns')
