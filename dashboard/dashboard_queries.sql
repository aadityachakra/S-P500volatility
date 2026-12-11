-- =====================================================================
-- Databricks AI/BI dashboard: S&P 500 Volatility by Sector
-- Each query below is one dataset in the dashboard. In Databricks:
-- Dashboards > Create dashboard > Data tab > "Create from SQL",
-- paste a query, then add a visualization on the Canvas tab.
-- All tables live in workspace.sp500_volatility.
-- =====================================================================


-- 1. KPI counters (Counter widgets): headline numbers
SELECT
  (SELECT COUNT(*) FROM workspace.sp500_volatility.stock_volatility)                AS companies_analyzed,
  (SELECT ROUND(MEDIAN(vol_1y) * 100, 1) FROM workspace.sp500_volatility.stock_volatility) AS median_stock_vol_pct,
  (SELECT ROUND(STDDEV_SAMP(log_return) * SQRT(252) * 100, 1)
     FROM workspace.sp500_volatility.daily_returns
    WHERE ticker = '^GSPC'
      AND date > (SELECT MAX(date) FROM workspace.sp500_volatility.daily_returns) - INTERVAL 1 YEAR) AS index_vol_pct,
  (SELECT MAX(date) FROM workspace.sp500_volatility.daily_returns)                  AS data_as_of;


-- 2. Bar chart: median 1-year volatility by sector
--    X = sector, Y = median_vol_pct, sort descending
SELECT sector, ROUND(median_vol_1y * 100, 1) AS median_vol_pct, companies
FROM workspace.sp500_volatility.sector_volatility
ORDER BY median_vol_1y DESC;


-- 3. Line chart: sector volatility over time
--    X = date, Y = vol_pct, group by sector (filter widget on sector recommended)
SELECT date, sector, ROUND(median_vol_21d * 100, 1) AS vol_pct
FROM workspace.sp500_volatility.sector_rolling_volatility
ORDER BY date;


-- 4. Scatter: risk vs return for every stock
--    X = vol_pct, Y = return_pct, color = sector, tooltip = ticker/company
SELECT ticker, company, sector,
       ROUND(vol_1y * 100, 1)    AS vol_pct,
       ROUND(return_1y * 100, 1) AS return_pct,
       beta_1y
FROM workspace.sp500_volatility.stock_volatility;


-- 5. Box plot / dispersion: spread of volatility inside each sector
--    X = sector, Y = vol_pct (box plot widget)
SELECT sector, ticker, ROUND(vol_1y * 100, 1) AS vol_pct
FROM workspace.sp500_volatility.stock_volatility;


-- 6. Bar chart: median beta by sector (reference line at 1.0 = moves with the market)
SELECT sector, median_beta_1y
FROM workspace.sp500_volatility.sector_volatility
ORDER BY median_beta_1y DESC;


-- 7. Bar chart: volatility trend, which sectors are heating up
--    vol_trend > 1 means the last 3 months were choppier than the last year
SELECT sector, median_vol_trend,
       ROUND(median_vol_3m * 100, 1) AS vol_3m_pct,
       ROUND(median_vol_1y * 100, 1) AS vol_1y_pct
FROM workspace.sp500_volatility.sector_volatility
ORDER BY median_vol_trend DESC;


-- 8. Table: 15 most volatile stocks
SELECT ticker, company, sector,
       ROUND(vol_1y * 100, 1)          AS vol_1y_pct,
       ROUND(downside_vol_1y * 100, 1) AS downside_vol_pct,
       beta_1y,
       ROUND(max_drawdown_3y * 100, 1) AS max_drawdown_pct,
       ROUND(return_1y * 100, 1)       AS return_1y_pct
FROM workspace.sp500_volatility.stock_volatility
ORDER BY vol_1y DESC
LIMIT 15;


-- 9. Table: 15 least volatile stocks
SELECT ticker, company, sector,
       ROUND(vol_1y * 100, 1)          AS vol_1y_pct,
       beta_1y,
       ROUND(max_drawdown_3y * 100, 1) AS max_drawdown_pct,
       ROUND(return_1y * 100, 1)       AS return_1y_pct
FROM workspace.sp500_volatility.stock_volatility
ORDER BY vol_1y ASC
LIMIT 15;
