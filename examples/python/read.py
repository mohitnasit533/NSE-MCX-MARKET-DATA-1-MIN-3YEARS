"""Read the 1-minute candles, or write them out as CSV / JSON (needs: pip install pyarrow pandas).

  python read.py day    nse-stocks 2026-12-09                          every symbol of one day
  python read.py symbol nse-stocks RELIANCE 2026-12-01 2026-12-09      one symbol, a date range
  add --csv or --json to save the result in the folder export/ instead of printing it
"""
import glob, os, sys
import pyarrow.dataset as ds, pyarrow.parquet as pq

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')


def load_day(market, day, root=ROOT):
    """All symbols of one trading day as a pandas DataFrame."""
    return pq.read_table(os.path.join(root, market, day[:4], f'{day}.parquet')).to_pandas()


def load_symbol(market, symbol, start, end, root=ROOT):
    """One symbol between two dates (both included) as a pandas DataFrame."""
    files = [f for f in sorted(glob.glob(os.path.join(root, market, '*', '*.parquet'))) if start <= os.path.basename(f)[:10] <= end]
    if not files: raise SystemExit(f'no day files for {market} between {start} and {end}')
    return ds.dataset(files).to_table(filter=ds.field('symbol') == symbol).to_pandas()


if __name__ == '__main__':
    a = [x for x in sys.argv[1:] if not x.startswith('--')]
    kind = next((x[2:] for x in sys.argv[1:] if x in ('--csv', '--json')), None)
    if a[:1] == ['day'] and len(a) == 3: df = load_day(a[1], a[2])
    elif a[:1] == ['symbol'] and len(a) == 5: df = load_symbol(*a[1:])
    else: raise SystemExit(__doc__)
    if not kind:
        print(df)
        print(f'{len(df)} candles, {df["symbol"].nunique()} symbols')
    else:
        df['timestamp'] = df['timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')  # IST
        out = os.path.normpath(os.path.join(ROOT, 'export', '_'.join(a[1:]) + '.' + kind))
        os.makedirs(os.path.dirname(out), exist_ok=True)
        df.to_csv(out, index=False) if kind == 'csv' else df.to_json(out, orient='records')
        print(f'{len(df)} candles -> {out}')
