# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest S&P 500 prices
# MAGIC
# MAGIC **Goal:** get roughly 3 years of daily adjusted closing prices for every S&P 500 company, plus the S&P 500 index itself, and save them as Delta tables.
# MAGIC
# MAGIC **Output tables**
# MAGIC | Table | What's in it |
# MAGIC |---|---|
# MAGIC | `companies` | One row per company: ticker, name, GICS sector, sub-industry |
# MAGIC | `prices_daily` | One row per ticker per trading day: date, ticker, adjusted close |
# MAGIC
# MAGIC *Adjusted close* = the closing price corrected for stock splits and dividends. Without the adjustment, a 4-for-1 split would look like a 75% crash and blow up the volatility numbers.

# COMMAND ----------

# MAGIC %pip install yfinance --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# ---------- Config ----------
CATALOG = "workspace"          # default catalog on Databricks Free Edition
SCHEMA = "sp500_volatility"
YEARS_OF_HISTORY = 3
BENCHMARK = "^GSPC"            # S&P 500 index, used later to calculate beta

# "yfinance" = download directly in Databricks
# "volume"   = read prices.csv you uploaded (use this if Free Edition blocks Yahoo, see README)
DATA_SOURCE = "yfinance"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")
spark.sql("CREATE VOLUME IF NOT EXISTS raw")
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Get the list of S&P 500 companies
# MAGIC Pulled from a maintained open dataset (sourced from Wikipedia's S&P 500 list). A copy is also saved in this repo under `data/` as a backup.

# COMMAND ----------

import pandas as pd

CONSTITUENTS_URL = "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv"

for source in [CONSTITUENTS_URL,                          # live list
               "../data/sp500_constituents.csv",          # copy in this repo (when run from a Git folder)
               f"{VOLUME_PATH}/sp500_constituents.csv"]:  # copy you uploaded to the volume
    try:
        companies_pdf = pd.read_csv(source)
        print(f"Loaded company list from {source}")
        break
    except Exception:
        continue

companies_pdf = companies_pdf.rename(columns={
    "Symbol": "ticker",
    "Security": "company",
    "GICS Sector": "sector",
    "GICS Sub-Industry": "sub_industry",
})[["ticker", "company", "sector", "sub_industry"]]

# Yahoo Finance writes class shares with a dash (BRK-B), the list uses a dot (BRK.B)
companies_pdf["ticker"] = companies_pdf["ticker"].str.replace(".", "-", regex=False)

print(f"{len(companies_pdf)} companies across {companies_pdf['sector'].nunique()} sectors")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Get daily prices from Yahoo Finance
# MAGIC Downloads in batches of 100 tickers so one bad ticker or a timeout doesn't kill the whole run.
# MAGIC Raw Yahoo data comes back **wide** (one column per ticker); it gets reshaped to **long** (one row per ticker per day), which is the shape SQL works best with.

# COMMAND ----------

tickers = companies_pdf["ticker"].tolist() + [BENCHMARK]

if DATA_SOURCE == "yfinance":
    import yfinance as yf

    BATCH_SIZE = 100
    frames = []
    for i in range(0, len(tickers), BATCH_SIZE):
        batch = tickers[i:i + BATCH_SIZE]
        raw = yf.download(
            batch,
            period=f"{YEARS_OF_HISTORY}y",
            interval="1d",
            auto_adjust=True,      # returns split- and dividend-adjusted prices
            progress=False,
            threads=True,
        )
        closes = raw["Close"]                                   # wide: one column per ticker
        long = closes.stack().reset_index()                     # long: date, ticker, close
        long.columns = ["date", "ticker", "close"]
        frames.append(long)
        print(f"Batch {i // BATCH_SIZE + 1}: {long['ticker'].nunique()} tickers downloaded")
    prices_pdf = pd.concat(frames, ignore_index=True)
else:
    # prices.csv made by scripts/download_prices.py and uploaded to the volume
    prices_pdf = pd.read_csv(f"{VOLUME_PATH}/prices.csv")

prices_pdf = prices_pdf.dropna()
if prices_pdf.empty:
    raise RuntimeError(
        "No prices came back. Databricks Free Edition blocks most outside websites, "
        "so Yahoo is probably blocked. Run scripts/download_prices.py on your laptop, "
        f"upload prices.csv to {VOLUME_PATH}, and set DATA_SOURCE = 'volume'."
    )
prices_pdf["date"] = pd.to_datetime(prices_pdf["date"]).dt.date

missing = sorted(set(tickers) - set(prices_pdf["ticker"]))
print(f"\n{prices_pdf['ticker'].nunique()} tickers, {len(prices_pdf):,} rows")
print(f"Missing tickers ({len(missing)}): {missing}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Save as Delta tables

# COMMAND ----------

spark.createDataFrame(companies_pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("companies")
spark.createDataFrame(prices_pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("prices_daily")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check: date range and row counts
# MAGIC SELECT
# MAGIC   COUNT(DISTINCT ticker) AS tickers,
# MAGIC   MIN(date)              AS first_date,
# MAGIC   MAX(date)              AS last_date,
# MAGIC   COUNT(*)               AS total_rows
# MAGIC FROM prices_daily
