# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Sector comparison
# MAGIC
# MAGIC **Goal:** roll the per-stock numbers up to the 11 GICS sectors so you can compare which parts of the market are riskiest, and how that has changed over time.
# MAGIC
# MAGIC **Output tables**
# MAGIC | Table | What's in it |
# MAGIC |---|---|
# MAGIC | `sector_volatility` | One row per sector with summary risk stats |
# MAGIC | `sector_rolling_volatility` | Median 21-day volatility per sector per day, plus the S&P 500 index (for the time-series chart) |
# MAGIC
# MAGIC **Why median instead of average?** A couple of extremely volatile stocks can drag a sector's average way up. The median is the "typical" stock in the sector and isn't thrown off by outliers.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "sp500_volatility"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Sector summary

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sector_volatility AS
# MAGIC SELECT
# MAGIC   sector,
# MAGIC   COUNT(*)                                AS companies,
# MAGIC   ROUND(MEDIAN(vol_1y), 4)                AS median_vol_1y,
# MAGIC   ROUND(AVG(vol_1y), 4)                   AS avg_vol_1y,
# MAGIC   ROUND(MIN(vol_1y), 4)                   AS min_vol_1y,
# MAGIC   ROUND(MAX(vol_1y), 4)                   AS max_vol_1y,
# MAGIC   ROUND(STDDEV_SAMP(vol_1y), 4)           AS vol_dispersion,      -- how different stocks inside the sector are from each other
# MAGIC   ROUND(MEDIAN(vol_3m), 4)                AS median_vol_3m,
# MAGIC   ROUND(MEDIAN(vol_trend), 3)             AS median_vol_trend,    -- > 1 = sector getting more volatile lately
# MAGIC   ROUND(MEDIAN(downside_vol_1y), 4)       AS median_downside_vol_1y,
# MAGIC   ROUND(MEDIAN(beta_1y), 3)               AS median_beta_1y,
# MAGIC   ROUND(MEDIAN(max_drawdown_3y), 4)       AS median_max_drawdown_3y,
# MAGIC   ROUND(MEDIAN(return_1y), 4)             AS median_return_1y,
# MAGIC   ROUND(MEDIAN(return_per_vol_1y), 3)     AS median_return_per_vol_1y
# MAGIC FROM stock_volatility
# MAGIC GROUP BY sector

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM sector_volatility ORDER BY median_vol_1y DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Sector volatility over time
# MAGIC Median 21-day rolling volatility for each sector, every trading day, with the S&P 500 index added as its own line for comparison.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sector_rolling_volatility AS
# MAGIC SELECT
# MAGIC   r.date,
# MAGIC   c.sector,
# MAGIC   ROUND(MEDIAN(r.vol_21d), 4) AS median_vol_21d
# MAGIC FROM rolling_volatility r
# MAGIC JOIN stock_volatility c ON r.ticker = c.ticker
# MAGIC GROUP BY r.date, c.sector
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT date, 'S&P 500 Index' AS sector, ROUND(vol_21d, 4) AS median_vol_21d
# MAGIC FROM rolling_volatility
# MAGIC WHERE ticker = '^GSPC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Diversification check
# MAGIC The typical single stock is much more volatile than the index made of those same stocks. That gap is diversification: stocks don't all move together, so a lot of their individual swings cancel out.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   ROUND((SELECT MEDIAN(vol_1y) FROM stock_volatility), 4)                         AS median_stock_vol_1y,
# MAGIC   ROUND((SELECT STDDEV_SAMP(log_return) * SQRT(252)
# MAGIC          FROM daily_returns
# MAGIC          WHERE ticker = '^GSPC'
# MAGIC            AND date > (SELECT MAX(date) FROM daily_returns) - INTERVAL 1 YEAR), 4)  AS index_vol_1y,
# MAGIC   ROUND((SELECT MEDIAN(corr_to_market_1y) FROM stock_volatility), 3)              AS median_corr_to_market

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Which sectors are heating up?
# MAGIC Sectors where the last 3 months have been more volatile than the last year.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT sector, median_vol_3m, median_vol_1y, median_vol_trend
# MAGIC FROM sector_volatility
# MAGIC ORDER BY median_vol_trend DESC
