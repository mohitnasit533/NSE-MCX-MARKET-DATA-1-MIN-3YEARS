# NSE + MCX 1-minute candles (OHLCV), 3 years

1-minute **candles** (open, high, low, close, volume) for Indian markets, one compressed Parquet file per market per trading day. These are 1-minute candles, not ticks.

| Market | Folder | Symbols | What |
|---|---|---|---|
| NSE stocks | `nse-stocks/` | 279 | every stock in NSE F&O at any time in the window, on the days it was in F&O |
| NSE indices | `nse-index/` | 5 | NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, SENSEX (SENSEX is BSE) |
| MCX futures | `mcx/` | 14 | ALUMINI, COPPER, CRUDEOIL, CRUDEOILM, GOLD, GOLDGUINEA, GOLDM, GOLDPETAL, LEADMINI, NATGASMINI, SILVER, SILVERM, SILVERMIC, ZINCMINI (front-month contract, rolled 5 trading days before expiry) |
| NSE index options | `nse-index-options/` | 3 | NIFTY and SENSEX nearest weekly expiry, BANKNIFTY nearest monthly expiry; CALL and PUT, ATM-4 to ATM+4 (rolling ATM) |
| Futures (all contracts) | `futures/` | 771 contracts | every NSE stock and index future, BSE index futures, and every MCX future, each contract separately, with open interest |

**Date range:** 1 Dec 2023 onwards, the rolling last 36 months. A new trading day is added every day after the market closes. Old days are never removed from this repo.

**Size:** about 1.3 GB (zstd-compressed). Every file is under 3 MB.

**Futures** start later: Dhan only gives the history of contracts still trading, so full coverage starts 30 Sep 2026 (a few long-dated contracts go back to 29 Apr 2026). Every day from now on is added.

## Layout

```
nse-stocks/2026/2026-12-10.parquet     all stocks, one trading day
nse-index/2026/2026-12-10.parquet      all indices, one trading day
mcx/2026/2026-12-10.parquet            all MCX futures, one trading day
index.csv                              one line per day file: market, date, symbols, rows, bytes
symbols.csv                            one line per symbol: market, symbol, first_date, last_date, days, rows
```

A day file is written once and never changed.

## Columns

| Column | Type | Meaning |
|---|---|---|
| `symbol` | string | NSE / MCX trading symbol, e.g. `RELIANCE`, `NIFTY`, `GOLD` |
| `timestamp` | timestamp (ms, no zone) | the minute's start, **IST wall clock** (09:15 = the first NSE minute) |
| `epoch` | int64 | the same minute in Unix seconds (UTC) |
| `open`, `high`, `low`, `close` | double | prices in rupees |
| `volume` | int64 | traded quantity in that minute (for indices: as reported by the broker feed) |

Rows are sorted by symbol, then time.

### Index options: extra columns

| Column | Type | Meaning |
|---|---|---|
| `side` | string | `CALL` or `PUT` |
| `atm_offset` | int32 | strikes away from the at-the-money strike, -4 to +4 (0 = ATM) |
| `strike` | double | the strike this minute's candle belongs to (the ATM moves with the index, so it can change minute to minute) |
| `spot` | double | the index level that minute |
| `oi` | int64 | open interest |
| `iv` | double | implied volatility, % |

Rows are sorted by symbol, side, atm_offset, then time. To follow one fixed strike through the day, filter on `strike`, not `atm_offset`.

### Futures: extra columns

| Column | Type | Meaning |
|---|---|---|
| `symbol` | string | the contract, e.g. `NIFTY-Dec2026-FUT`, `RELIANCE-Jan2027-FUT`, `GOLD-05Feb2027-FUT` |
| `exchange` | string | `NSE`, `BSE` or `MCX` |
| `expiry` | string | the contract's expiry date, `YYYY-MM-DD` |
| `oi` | int64 | open interest |

## Sessions

| Market | Minutes |
|---|---|
| NSE stocks | 09:15 to 15:29 IST; from 3 Aug 2026 to 15:14 (the closing auction runs 15:15 to 15:35) |
| NSE indices | 09:15 to 15:29 IST |
| Index options, NSE/BSE futures | 09:15 to 15:44 IST, as the broker sends them (the minutes after 15:29 are post-close) |
| MCX | 09:00 to 23:29 IST, or to 23:54 when US daylight saving time is off |

## How to load

### Python (`pip install pyarrow pandas`)

```python
import pandas as pd
day = pd.read_parquet("nse-stocks/2026/2026-12-10.parquet")            # every stock, one day
rel = day[day.symbol == "RELIANCE"]
```

The ready script [examples/python/read.py](examples/python/read.py) also reads one symbol over a date range, and saves CSV or JSON:

```
python examples/python/read.py day    nse-stocks 2026-12-10
python examples/python/read.py symbol nse-stocks RELIANCE 2026-12-01 2026-12-10
python examples/python/read.py symbol nse-stocks RELIANCE 2026-12-01 2026-12-10 --csv
python examples/python/read.py symbol nse-index-options NIFTY 2026-12-01 2026-12-09
python examples/python/read.py symbol futures NIFTY-Dec2026-FUT 2026-12-01 2026-12-10 --csv
python examples/python/read.py day    mcx 2026-12-10 --json
```

### Node.js

```
cd examples/node && npm install
node read.mjs nse-stocks 2026-12-10 RELIANCE
node read.mjs nse-index 2026-12-10 --json
```

### Anything else

Parquet opens in DuckDB (`SELECT * FROM 'nse-stocks/2026/*.parquet' WHERE symbol = 'TCS'`), Polars, Spark, R (`arrow`), Excel Power Query, C++ (Apache Arrow), Rust (`parquet` crate) and most data tools.

## Checks

Before every push, each new day file is compared with the source store: the number of candles per symbol per day must match exactly. No minute appears twice. Every file in the repo is checked to be of an allowed kind, with no login details in it.

## Known gaps

- **Stocks are listed only on the days they were in NSE F&O.** A stock that joined F&O later starts later; one that left stops (see `symbols.csv`).
- Special sessions (2 Mar 2024, 18 May 2024, Muhurat 8 Nov 2026) are short days: the index file holds NIFTY only, and there is no stock file.
- Some MCX contracts trade thinly, so a minute with no trade has no candle.
- A stock merged or delisted in the window has candles only while it traded.
- **SENSEX options on 23, 24 and 25 Sep 2025 are left out:** the source had two rows for many minutes (two strikes mixed). NIFTY and BANKNIFTY are there on those days.
- **Not included yet:** stock options and MCX options. Stock option minutes are still being collected; they will be added when complete.

## Licence

The data is not free to use: see [LICENSE](LICENSE). Evaluation is allowed; any other use needs a paid licence. The example code is free to use.
