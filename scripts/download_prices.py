"""
Backup data path for Databricks Free Edition (which blocks most outside websites).

Run this on your own computer:
    pip install yfinance pandas
    python scripts/download_prices.py

It writes data/prices.csv (date, ticker, close). Upload that file to the
Databricks volume /Volumes/workspace/sp500_volatility/raw/ and set
DATA_SOURCE = "volume" in notebooks/01_ingest_prices.py.
"""
from pathlib import Path

import pandas as pd
import yfinance as yf

YEARS_OF_HISTORY = 3
BENCHMARK = "^GSPC"
BATCH_SIZE = 100
DATA_DIR = Path(__file__).resolve().parent.parent / "data"

companies = pd.read_csv(DATA_DIR / "sp500_constituents.csv")
tickers = companies["Symbol"].str.replace(".", "-", regex=False).tolist() + [BENCHMARK]

frames = []
for i in range(0, len(tickers), BATCH_SIZE):
    batch = tickers[i:i + BATCH_SIZE]
    raw = yf.download(batch, period=f"{YEARS_OF_HISTORY}y", interval="1d",
                      auto_adjust=True, progress=False, threads=True)
    long = raw["Close"].stack().reset_index()
    long.columns = ["date", "ticker", "close"]
    frames.append(long)
    print(f"Batch {i // BATCH_SIZE + 1}: {long['ticker'].nunique()} tickers")

prices = pd.concat(frames, ignore_index=True).dropna()
out = DATA_DIR / "prices.csv"
prices.to_csv(out, index=False)
print(f"Saved {len(prices):,} rows for {prices['ticker'].nunique()} tickers to {out}")
