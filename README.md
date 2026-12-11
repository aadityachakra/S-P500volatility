# S&P 500 Volatility Analysis

Calculates risk metrics for every company in the S&P 500 and compares volatility across the 11 GICS sectors, built on **Databricks** with **PySpark, Spark SQL, Delta Lake, and an AI/BI dashboard**.

<!-- RESULTS: add dashboard screenshots + 3-4 key findings here after running.
## Results
![Sector volatility](dashboard/screenshots/sector_volatility.png)
- Finding 1
- Finding 2
-->

## What it does

1. **Ingests** ~3 years of daily split- and dividend-adjusted prices for all ~500 S&P 500 constituents plus the S&P 500 index (`^GSPC`) from Yahoo Finance, and stores them as Delta tables.
2. **Calculates per-stock risk metrics** in Spark SQL: annualized volatility over 3 lookback windows, downside volatility, beta, correlation to the market, max drawdown, and return per unit of risk.
3. **Aggregates to the sector level**: median volatility, dispersion within each sector, beta, and whether each sector's volatility is rising or falling.
4. **Visualizes** everything in a Databricks dashboard: sector rankings, volatility over time, and a risk vs. return scatter of every stock.

## Pipeline

```
Yahoo Finance ──► 01_ingest_prices ──► companies, prices_daily
                                              │
                  02_volatility_metrics ◄─────┘
                          │
                          ├──► daily_returns
                          ├──► rolling_volatility      (21-day, every day)
                          └──► stock_volatility        (1 row per company)
                                      │
                  03_sector_analysis ◄┘
                          ├──► sector_volatility
                          └──► sector_rolling_volatility ──► Dashboard
```

## Metrics

| Metric | How it's calculated |
|---|---|
| Daily log return | `ln(close_t / close_t-1)` |
| Annualized volatility | `stddev(daily log returns) × √252` over 3y, 1y, and 3m windows |
| Rolling volatility | Same formula over a trailing 21-trading-day window |
| Volatility trend | `vol_3m / vol_1y` (above 1 means volatility is rising) |
| Downside volatility | `√(mean(min(r, 0)²) × 252)`, so only losing days count |
| Beta | `cov(stock, S&P 500) / var(S&P 500)`, last 1 year of daily returns |
| Max drawdown | Largest drop from a running peak price, `min(close / running_max − 1)` |
| Return per unit of vol | `1y return / 1y volatility` (simple Sharpe-style ratio, no risk-free rate) |

### Design choices
- **Log returns** sum across time, so the 1-year return is just the sum of daily log returns, which keeps the SQL simple.
- **√252 annualization** assumes daily returns are independent, so variance scales with time and volatility with the square root of time.
- **Medians for sector stats** stop a few extreme stocks from skewing a whole sector.
- **Stocks with under ~1 year of history** (recent IPOs and spinoffs) are excluded from the rankings.

## Repo structure

```
notebooks/
  01_ingest_prices.py        # pull company list + prices, write Delta tables
  02_volatility_metrics.py   # per-stock risk metrics (Spark SQL)
  03_sector_analysis.py      # sector rollups + time series
dashboard/
  dashboard_queries.sql      # one query per dashboard widget
scripts/
  download_prices.py         # backup: download prices locally if Databricks blocks Yahoo
data/
  sp500_constituents.csv     # S&P 500 company list with GICS sectors
```

## How to run

1. In Databricks, go to **Workspace → Create → Git folder** and paste this repo's URL (or import the three notebooks).
2. Run the notebooks in order: `01` → `02` → `03`.
3. Build the dashboard: **Dashboards → Create dashboard**, then add each query from `dashboard/dashboard_queries.sql` as a dataset.

**On Databricks Free Edition:** serverless compute can only reach a limited set of websites, so the Yahoo download may fail. If it does:
```bash
pip install yfinance pandas
python scripts/download_prices.py
```
Then upload `data/prices.csv` to the volume `/Volumes/workspace/sp500_volatility/raw/` and set `DATA_SOURCE = "volume"` in notebook 01.

## Limitations
- Uses **today's** S&P 500 list for the whole history, so companies that left the index aren't included (survivorship bias).
- Historical (realized) volatility only, not forward-looking implied volatility from options.
- Free Yahoo Finance data can occasionally have gaps or bad ticks.

## Data sources
- Prices: Yahoo Finance via [`yfinance`](https://github.com/ranaroussi/yfinance)
- Constituents and sectors: [datasets/s-and-p-500-companies](https://github.com/datasets/s-and-p-500-companies)
