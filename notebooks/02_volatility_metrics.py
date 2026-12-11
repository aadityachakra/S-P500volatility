# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Volatility metrics per stock
# MAGIC
# MAGIC **Goal:** turn raw prices into risk numbers for every S&P 500 company, all in Spark SQL.
# MAGIC
# MAGIC **Output tables**
# MAGIC | Table | What's in it |
# MAGIC |---|---|
# MAGIC | `daily_returns` | Daily log return for each ticker |
# MAGIC | `rolling_volatility` | 21-day rolling annualized volatility for each ticker, every day (for the time-series charts) |
# MAGIC | `stock_volatility` | One row per company with all the risk metrics |
# MAGIC
# MAGIC ### The key ideas
# MAGIC - **Log return** = `ln(today's price / yesterday's price)`. Basically the % move for the day. Log returns are used because they add up cleanly over time (the sum of daily log returns = the log return for the whole period).
# MAGIC - **Volatility** = the standard deviation of daily returns, meaning how much the stock swings around its average day.
# MAGIC - **Annualizing:** daily volatility × √252. There are ~252 trading days in a year, and if daily moves are independent, variance grows with time, so standard deviation grows with the **square root** of time. That turns a daily number into a yearly one you can compare with anything else.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "sp500_volatility"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Daily log returns
# MAGIC `LAG(close)` grabs the previous day's price for the same ticker, so each row can be compared to the day before it.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE daily_returns AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     date,
# MAGIC     ticker,
# MAGIC     close,
# MAGIC     LN(close / LAG(close) OVER (PARTITION BY ticker ORDER BY date)) AS log_return
# MAGIC   FROM prices_daily
# MAGIC )
# MAGIC WHERE log_return IS NOT NULL   -- the first day of each ticker has no "yesterday"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: 21-day rolling volatility
# MAGIC 21 trading days ≈ 1 month. For each day, take the standard deviation of the last 21 daily returns and annualize it. This is what makes the "volatility over time" chart, so you can see spikes like earnings season or market selloffs.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rolling_volatility AS
# MAGIC SELECT date, ticker, vol_21d
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     date,
# MAGIC     ticker,
# MAGIC     STDDEV_SAMP(log_return) OVER w * SQRT(252) AS vol_21d,
# MAGIC     COUNT(log_return)       OVER w             AS n_days
# MAGIC   FROM daily_returns
# MAGIC   WINDOW w AS (PARTITION BY ticker ORDER BY date ROWS BETWEEN 20 PRECEDING AND CURRENT ROW)
# MAGIC )
# MAGIC WHERE n_days = 21   -- skip the first 20 days where there isn't a full window yet

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: One row of risk metrics per company
# MAGIC
# MAGIC | Metric | Plain English |
# MAGIC |---|---|
# MAGIC | `vol_3y`, `vol_1y`, `vol_3m` | Annualized volatility over the last 3 years, 1 year, 3 months |
# MAGIC | `vol_trend` | `vol_3m / vol_1y`. Above 1 = the stock has been swinging more lately than usual |
# MAGIC | `downside_vol_1y` | Volatility counting only the **down** days. Investors care more about losses than upside swings |
# MAGIC | `beta_1y` | How much the stock moves when the S&P 500 moves. Beta 1.5 = tends to move 1.5% when the index moves 1% |
# MAGIC | `max_drawdown_3y` | Worst peak-to-bottom drop in the last 3 years |
# MAGIC | `return_1y` | Total return over the last year |
# MAGIC | `return_per_vol_1y` | Return ÷ volatility: how much return you got for each unit of risk (a simple Sharpe-style ratio, ignoring the risk-free rate) |
# MAGIC
# MAGIC Companies with less than ~1 year of trading history (recent IPOs/spinoffs) are excluded so their numbers don't distort the sector averages.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE stock_volatility AS
# MAGIC WITH
# MAGIC as_of AS (
# MAGIC   SELECT MAX(date) AS as_of_date FROM daily_returns
# MAGIC ),
# MAGIC stock_returns AS (
# MAGIC   SELECT r.*, a.as_of_date
# MAGIC   FROM daily_returns r CROSS JOIN as_of a
# MAGIC   WHERE r.ticker <> '^GSPC'
# MAGIC ),
# MAGIC market_returns AS (
# MAGIC   SELECT date, log_return AS market_return
# MAGIC   FROM daily_returns
# MAGIC   WHERE ticker = '^GSPC'
# MAGIC ),
# MAGIC -- volatility over different look-back windows
# MAGIC vol AS (
# MAGIC   SELECT
# MAGIC     ticker,
# MAGIC     COUNT(*)                                                                            AS trading_days,
# MAGIC     STDDEV_SAMP(log_return) * SQRT(252)                                                 AS vol_3y,
# MAGIC     STDDEV_SAMP(CASE WHEN date > as_of_date - INTERVAL 1 YEAR  THEN log_return END) * SQRT(252) AS vol_1y,
# MAGIC     STDDEV_SAMP(CASE WHEN date > as_of_date - INTERVAL 3 MONTH THEN log_return END) * SQRT(252) AS vol_3m,
# MAGIC     -- downside volatility: treat up days as 0, so only losses count
# MAGIC     SQRT(AVG(CASE WHEN date > as_of_date - INTERVAL 1 YEAR THEN POW(LEAST(log_return, 0), 2) END) * 252) AS downside_vol_1y,
# MAGIC     -- log returns add up, so the 1y log return is just the sum of the daily ones
# MAGIC     SUM(CASE WHEN date > as_of_date - INTERVAL 1 YEAR THEN log_return END)              AS log_return_1y
# MAGIC   FROM stock_returns
# MAGIC   GROUP BY ticker
# MAGIC ),
# MAGIC -- beta = covariance(stock, market) / variance(market), last 1 year
# MAGIC beta AS (
# MAGIC   SELECT
# MAGIC     s.ticker,
# MAGIC     COVAR_SAMP(s.log_return, m.market_return) / VAR_SAMP(m.market_return) AS beta_1y,
# MAGIC     CORR(s.log_return, m.market_return)                                   AS corr_to_market_1y
# MAGIC   FROM stock_returns s
# MAGIC   JOIN market_returns m ON s.date = m.date
# MAGIC   WHERE s.date > s.as_of_date - INTERVAL 1 YEAR
# MAGIC   GROUP BY s.ticker
# MAGIC ),
# MAGIC -- max drawdown: compare each day's price to the highest price seen so far
# MAGIC drawdown AS (
# MAGIC   SELECT ticker, MIN(drawdown) AS max_drawdown_3y
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       ticker,
# MAGIC       close / MAX(close) OVER (PARTITION BY ticker ORDER BY date
# MAGIC                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - 1 AS drawdown
# MAGIC     FROM stock_returns
# MAGIC   )
# MAGIC   GROUP BY ticker
# MAGIC )
# MAGIC SELECT
# MAGIC   c.ticker,
# MAGIC   c.company,
# MAGIC   c.sector,
# MAGIC   c.sub_industry,
# MAGIC   v.trading_days,
# MAGIC   ROUND(v.vol_3y, 4)                          AS vol_3y,
# MAGIC   ROUND(v.vol_1y, 4)                          AS vol_1y,
# MAGIC   ROUND(v.vol_3m, 4)                          AS vol_3m,
# MAGIC   ROUND(v.vol_3m / v.vol_1y, 3)               AS vol_trend,
# MAGIC   ROUND(v.downside_vol_1y, 4)                 AS downside_vol_1y,
# MAGIC   ROUND(b.beta_1y, 3)                         AS beta_1y,
# MAGIC   ROUND(b.corr_to_market_1y, 3)               AS corr_to_market_1y,
# MAGIC   ROUND(d.max_drawdown_3y, 4)                 AS max_drawdown_3y,
# MAGIC   ROUND(EXP(v.log_return_1y) - 1, 4)          AS return_1y,
# MAGIC   ROUND((EXP(v.log_return_1y) - 1) / v.vol_1y, 3) AS return_per_vol_1y
# MAGIC FROM companies c
# MAGIC JOIN vol      v ON c.ticker = v.ticker
# MAGIC JOIN beta     b ON c.ticker = b.ticker
# MAGIC JOIN drawdown d ON c.ticker = d.ticker
# MAGIC WHERE v.trading_days >= 240   -- at least ~1 year of history

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick look

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 10 most volatile stocks over the last year
# MAGIC SELECT ticker, company, sector, vol_1y, beta_1y, max_drawdown_3y, return_1y
# MAGIC FROM stock_volatility
# MAGIC ORDER BY vol_1y DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 10 least volatile stocks over the last year
# MAGIC SELECT ticker, company, sector, vol_1y, beta_1y, max_drawdown_3y, return_1y
# MAGIC FROM stock_volatility
# MAGIC ORDER BY vol_1y ASC
# MAGIC LIMIT 10
