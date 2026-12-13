# Athena query results

## bq1_sector_growth_vs_margin

BQ1 - Sector revenue growth (3-yr CAGR) vs. profitability, ranked by growth

```sql
SELECT gics_sector, n_companies, n_with_revenue_growth,
       median_revenue_cagr_3y, growth_rank, median_net_margin, margin_rank,
       aggregate_net_margin, total_revenue_usd_bn
FROM gold.sector_summary
ORDER BY growth_rank
```

| gics_sector | n_companies | n_with_revenue_growth | median_revenue_cagr_3y | growth_rank | median_net_margin | margin_rank | aggregate_net_margin | total_revenue_usd_bn |
|---|---|---|---|---|---|---|---|---|
| Information Technology | 41 | 40 | 0.0982 | 1 | 0.1533 | 3 | 0.2413 | 822.0 |
| Financials | 72 | 59 | 0.0953 | 2 | 0.1803 | 2 | 0.2129 | 2117.8 |
| Real Estate | 30 | 29 | 0.0761 | 3 | 0.2141 | 1 | 0.1757 | 169.4 |
| Consumer Discretionary | 40 | 39 | 0.0668 | 4 | 0.0943 | 9 | 0.079 | 2030.6 |
| Industrials | 66 | 63 | 0.0563 | 5 | 0.1087 | 8 | 0.1015 | 1449.1 |
| Health Care | 50 | 48 | 0.0553 | 6 | 0.1292 | 5 | 0.0683 | 2602.4 |
| Consumer Staples | 20 | 19 | 0.0392 | 7 | 0.0755 | 11 | 0.0509 | 1534.1 |
| Communication Services | 15 | 12 | 0.0353 | 8 | 0.1245 | 6 | 0.2151 | 1249.5 |
| Utilities | 29 | 28 | 0.0341 | 9 | 0.137 | 4 | 0.1343 | 457.8 |
| Materials | 22 | 21 | -0.0006 | 10 | 0.0861 | 10 | 0.076 | 400.2 |
| Energy | 20 | 19 | -0.0357 | 11 | 0.1107 | 7 | 0.0743 | 898.9 |

## bq1_growth_quartile_margin

BQ1 - Are faster growers more profitable? Net margin by revenue-growth quartile

```sql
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
ORDER BY growth_quartile
```

| growth_quartile | n_companies | min_cagr | max_cagr | avg_net_margin | aggregate_net_margin |
|---|---|---|---|---|---|
| 1 | 95 | -0.5344 | 0.0123 | 0.0707 | 0.0724 |
| 2 | 94 | 0.0134 | 0.0562 | 0.1374 | 0.1089 |
| 3 | 94 | 0.0562 | 0.1077 | 0.1555 | 0.0955 |
| 4 | 94 | 0.1083 | 1.0005 | 0.5019 | 0.1809 |

## bq1_top_revenue_growers

BQ1 - Fastest-growing S&P 500 companies (revenue >= $1bn)

```sql
SELECT ticker, security, gics_sector, fiscal_year,
       ROUND(CAST(revenue AS DOUBLE) / 1e9, 2) AS revenue_bn,
       ROUND(CAST(revenue_3y_prior AS DOUBLE) / 1e9, 2) AS revenue_3y_prior_bn,
       revenue_cagr_3y, net_margin
FROM gold.company_fundamentals
WHERE revenue_cagr_3y IS NOT NULL AND revenue >= 1000000000
ORDER BY revenue_cagr_3y DESC
LIMIT 15
```

| ticker | security | gics_sector | fiscal_year | revenue_bn | revenue_3y_prior_bn | revenue_cagr_3y | net_margin |
|---|---|---|---|---|---|---|---|
| NVDA | Nvidia | Information Technology | 2026 | 215.94 | 26.97 | 1.0005 | 0.556 |
| KKR | KKR & Co. | Financials | 2025 | 19.46 | 5.7 | 0.5055 | 0.1218 |
| HOOD | Robinhood Markets | Financials | 2025 | 4.47 | 1.36 | 0.4879 | 0.421 |
| LVS | Las Vegas Sands | Consumer Discretionary | 2025 | 13.02 | 4.11 | 0.4686 | 0.125 |
| PLTR | Palantir Technologies | Information Technology | 2025 | 4.48 | 1.91 | 0.3292 | 0.3631 |
| AXON | Axon Enterprise | Industrials | 2025 | 2.78 | 1.19 | 0.3279 | 0.0448 |
| LLY | Lilly (Eli) | Health Care | 2025 | 65.18 | 28.54 | 0.3169 | 0.3167 |
| COIN | Coinbase | Financials | 2025 | 7.18 | 3.19 | 0.31 | 0.1755 |
| FIX | Comfort Systems USA | Industrials | 2025 | 9.1 | 4.14 | 0.3003 | 0.1123 |
| CCL | Carnival Corporation | Consumer Discretionary | 2025 | 26.62 | 12.17 | 0.2982 | 0.1037 |
| CRWD | CrowdStrike | Information Technology | 2026 | 4.81 | 2.24 | 0.2901 | -0.0338 |
| DASH | DoorDash | Consumer Discretionary | 2025 | 13.72 | 6.58 | 0.2773 | 0.0682 |
| PODD | Insulet Corporation | Health Care | 2025 | 2.71 | 1.31 | 0.2754 | 0.0912 |
| ACGL | Arch Capital Group | Financials | 2025 | 19.93 | 9.61 | 0.2751 | 0.2207 |
| ANET | Arista Networks | Information Technology | 2025 | 9.01 | 4.38 | 0.2715 | 0.3899 |

## bq2_sector_leverage_change

BQ2 - Change in leverage (liabilities / assets) by sector over five years

```sql
SELECT gics_sector, n_with_leverage_change,
       median_leverage_5y_prior, median_leverage, median_leverage_change_5y,
       share_more_leveraged
FROM gold.sector_summary
ORDER BY median_leverage_change_5y DESC
```

| gics_sector | n_with_leverage_change | median_leverage_5y_prior | median_leverage | median_leverage_change_5y | share_more_leveraged |
|---|---|---|---|---|---|
| Consumer Discretionary | 39 | 0.7413 | 0.7623 | 0.0237 | 0.5385 |
| Utilities | 28 | 0.7233 | 0.7291 | 0.015 | 0.6071 |
| Financials | 70 | 0.8059 | 0.7882 | 0.0037 | 0.6143 |
| Real Estate | 30 | 0.5113 | 0.5105 | -0.0027 | 0.4667 |
| Health Care | 48 | 0.6074 | 0.5669 | -0.0053 | 0.4792 |
| Consumer Staples | 19 | 0.7182 | 0.6626 | -0.0173 | 0.4211 |
| Industrials | 64 | 0.6378 | 0.6042 | -0.0199 | 0.4063 |
| Communication Services | 12 | 0.6735 | 0.7027 | -0.0214 | 0.4167 |
| Information Technology | 40 | 0.5252 | 0.4765 | -0.0422 | 0.425 |
| Energy | 20 | 0.6206 | 0.535 | -0.0522 | 0.25 |
| Materials | 20 | 0.557 | 0.5422 | -0.0712 | 0.2 |

## bq2_top_leverage_increases

BQ2 - Companies whose leverage rose the most over five years

```sql
SELECT ticker, security, gics_sector, fiscal_year,
       leverage_5y_prior, leverage, leverage_change_5y,
       ROUND(CAST(total_assets AS DOUBLE) / 1e9, 2) AS total_assets_bn
FROM gold.company_fundamentals
WHERE leverage_change_5y IS NOT NULL
ORDER BY leverage_change_5y DESC
LIMIT 15
```

| ticker | security | gics_sector | fiscal_year | leverage_5y_prior | leverage | leverage_change_5y | total_assets_bn |
|---|---|---|---|---|---|---|---|
| VRSN | Verisign | Information Technology | 2025 | 1.7868 | 2.6247 | 0.8379 | 1.33 |
| BKNG | Booking Holdings | Consumer Discretionary | 2025 | 0.7763 | 1.1906 | 0.4143 | 29.26 |
| ECHO | EchoStar | Communication Services | 2025 | 0.49 | 0.8649 | 0.3749 | 43.02 |
| MSCI | MSCI | Financials | 2025 | 1.1056 | 1.4655 | 0.3599 | 5.7 |
| KKR | KKR & Co. | Financials | 2025 | 0.4888 | 0.801 | 0.3122 | 410.14 |
| VRSK | Verisk Analytics | Industrials | 2025 | 0.6432 | 0.95 | 0.3068 | 6.2 |
| CCI | Crown Castle | Real Estate | 2025 | 0.756 | 1.0519 | 0.2959 | 31.52 |
| PSA | Public Storage | Real Estate | 2025 | 0.2742 | 0.5377 | 0.2636 | 20.21 |
| TRGP | Targa Resources | Energy | 2025 | 0.6282 | 0.8732 | 0.245 | 25.22 |
| AXON | Axon Enterprise | Industrials | 2025 | 0.2931 | 0.5368 | 0.2437 | 7.0 |
| HLT | Hilton Worldwide | Consumer Discretionary | 2025 | 1.0887 | 1.3187 | 0.23 | 16.77 |
| DASH | DoorDash | Consumer Discretionary | 2025 | 0.2602 | 0.489 | 0.2288 | 19.66 |
| MGM | MGM Resorts | Consumer Discretionary | 2025 | 0.6937 | 0.9208 | 0.2272 | 41.37 |
| LOW | Lowe's | Consumer Discretionary | 2025 | 0.9693 | 1.1832 | 0.2139 | 54.14 |
| META | Meta Platforms | Communication Services | 2025 | 0.1947 | 0.4065 | 0.2117 | 366.02 |
