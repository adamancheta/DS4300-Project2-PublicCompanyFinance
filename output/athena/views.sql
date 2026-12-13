-- BQ1 - Sector revenue growth (3-yr CAGR) vs. profitability, ranked by growth
CREATE OR REPLACE VIEW gold.v_bq1_sector_growth_vs_margin AS
SELECT gics_sector, n_companies, n_with_revenue_growth,
       median_revenue_cagr_3y, growth_rank, median_net_margin, margin_rank,
       aggregate_net_margin, total_revenue_usd_bn
FROM gold.sector_summary
ORDER BY growth_rank;

-- BQ1 - Are faster growers more profitable? Net margin by revenue-growth quartile
CREATE OR REPLACE VIEW gold.v_bq1_growth_quartile_margin AS
SELECT growth_quartile,
       COUNT(*) AS n_companies,
       ROUND(MIN(revenue_cagr_3y), 4) AS min_cagr,
       ROUND(MAX(revenue_cagr_3y), 4) AS max_cagr,
       ROUND(AVG(net_margin), 4) AS avg_net_margin,
       ROUND(SUM(CAST(net_income AS DOUBLE)) / SUM(CAST(revenue AS DOUBLE)), 4) AS aggregate_net_margin
FROM (SELECT revenue_cagr_3y, net_margin, revenue, net_income,
             NTILE(4) OVER (ORDER BY revenue_cagr_3y) AS growth_quartile
      FROM gold.company_fundamentals
      WHERE revenue_cagr_3y IS NOT NULL AND net_margin IS NOT NULL) q
GROUP BY growth_quartile
ORDER BY growth_quartile;

-- BQ1 - Fastest-growing S&P 500 companies (revenue >= $1bn)
CREATE OR REPLACE VIEW gold.v_bq1_top_revenue_growers AS
SELECT ticker, security, gics_sector, fiscal_year,
       ROUND(CAST(revenue AS DOUBLE) / 1e9, 2) AS revenue_bn,
       ROUND(CAST(revenue_3y_prior AS DOUBLE) / 1e9, 2) AS revenue_3y_prior_bn,
       revenue_cagr_3y, net_margin
FROM gold.company_fundamentals
WHERE revenue_cagr_3y IS NOT NULL AND revenue >= 1000000000
ORDER BY revenue_cagr_3y DESC
LIMIT 15;

-- BQ2 - Change in leverage (liabilities / assets) by sector over five years
CREATE OR REPLACE VIEW gold.v_bq2_sector_leverage_change AS
SELECT gics_sector, n_with_leverage_change,
       median_leverage_5y_prior, median_leverage, median_leverage_change_5y,
       share_more_leveraged
FROM gold.sector_summary
ORDER BY median_leverage_change_5y DESC;

-- BQ2 - Companies whose leverage rose the most over five years
CREATE OR REPLACE VIEW gold.v_bq2_top_leverage_increases AS
SELECT ticker, security, gics_sector, fiscal_year,
       leverage_5y_prior, leverage, leverage_change_5y,
       ROUND(CAST(total_assets AS DOUBLE) / 1e9, 2) AS total_assets_bn
FROM gold.company_fundamentals
WHERE leverage_change_5y IS NOT NULL
ORDER BY leverage_change_5y DESC
LIMIT 15;
