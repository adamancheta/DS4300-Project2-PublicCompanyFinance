# Record trace: source system -> bronze -> silver -> gold

## MMM - 3M

**1. Source - PostgreSQL `sp500_constituents`** (CIK stored without leading zeros)

| `Symbol` | `Security` | `GICS Sector` | `CIK` |
|---|---|---|---|
| MMM | 3M | Industrials | 66740 |

**2. Source - PostgreSQL `fsds_sub` (latest 10-K) and `fsds_num` (revenue line)**

| `adsh` | `cik` | `name` | `form` | `period` | `fy` | `filed` |
|---|---|---|---|---|---|---|
| 0000066740-26-000014 | 66740 | 3M CO | 10-K | 20251231 | 2025 | 20260203 |

| `tag` | `ddate` | `qtrs` | `uom` | `value` |
|---|---|---|---|---|
| Revenues | 20251231 | 4 | USD | 24948000000.0000 |

**3. Source - MongoDB `edgar.companyfacts` document `_id = CIK0000066740`** (3M COMPANY); 125 `Revenues` USD facts; fact used for three years earlier:

| `start` | `end` | `val` | `accn` | `fy` | `fp` | `form` | `filed` | `frame` |
|---|---|---|---|---|---|---|---|---|
| 2022-01-01 | 2022-12-31 | 26161000000 | 0000066740-25-000006 | 2024 | FY | 10-K | 2025-02-05 | CY2022 |

**4. Bronze (S3 raw)**: 1 matching row in `raw/sp500_constituents/`, 1 in `raw/fsds_sub/`, document `CIK0000066740` in `raw/companyfacts/` (file copies match the source exactly).

**5. Silver** - CIK normalized to 10 digits:

| `ticker` | `cik` | `gics_sector` | `is_primary_listing` |
|---|---|---|---|
| MMM | 0000066740 | Industrials | True |

| `adsh` | `cik` | `name_normalized` | `form` | `period` | `fy` |
|---|---|---|---|---|---|
| 0000066740-26-000014 | 0000066740 | 3M CO | 10-K | 2025-12-31 | 2025 |

| `cik` | `concept` | `start_date` | `end_date` | `val` | `accn` | `filed` |
|---|---|---|---|---|---|---|
| 0000066740 | Revenues | 2022-01-01 | 2022-12-31 | 26161000000.000000 | 0000066740-25-000006 | 2025-02-05 |

**6. Gold `company_fundamentals`**

| `cik` | `ticker` | `gics_sector` | `fiscal_year` | `period_end` | `revenue` | `revenue_3y_prior` | `revenue_cagr_3y` | `net_income` | `net_margin` | `leverage` | `leverage_5y_prior` | `leverage_change_5y` |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0000066740 | MMM | Industrials | 2025 | 2025-12-31 | 24948000000.00 | 26161000000.00 | -0.0157 | 3250000000.00 | 0.1303 | 0.8742 | 0.7269 | 0.1473 |

## JPM - JPMorgan Chase

**1. Source - PostgreSQL `sp500_constituents`** (CIK stored without leading zeros)

| `Symbol` | `Security` | `GICS Sector` | `CIK` |
|---|---|---|---|
| JPM | JPMorgan Chase | Financials | 19617 |

**2. Source - PostgreSQL `fsds_sub` (latest 10-K) and `fsds_num` (revenue line)**

| `adsh` | `cik` | `name` | `form` | `period` | `fy` | `filed` |
|---|---|---|---|---|---|---|
| 0001628280-26-008131 | 19617 | JPMORGAN CHASE & CO | 10-K | 20251231 | 2025 | 20260213 |

| `tag` | `ddate` | `qtrs` | `uom` | `value` |
|---|---|---|---|---|
| RevenuesNetOfInterestExpense | 20251231 | 4 | USD | 182447000000.0000 |

**3. Source - MongoDB `edgar.companyfacts` document `_id = CIK0000019617`** (JPMORGAN CHASE & CO); 153 `RevenuesNetOfInterestExpense` USD facts; fact used for three years earlier:

| `start` | `end` | `val` | `accn` | `fy` | `fp` | `form` | `filed` | `frame` |
|---|---|---|---|---|---|---|---|---|
| 2022-01-01 | 2022-12-31 | 128695000000 | 0000019617-25-000270 | 2024 | FY | 10-K | 2025-02-14 | CY2022 |

**4. Bronze (S3 raw)**: 1 matching row in `raw/sp500_constituents/`, 1 in `raw/fsds_sub/`, document `CIK0000019617` in `raw/companyfacts/` (file copies match the source exactly).

**5. Silver** - CIK normalized to 10 digits:

| `ticker` | `cik` | `gics_sector` | `is_primary_listing` |
|---|---|---|---|
| JPM | 0000019617 | Financials | True |

| `adsh` | `cik` | `name_normalized` | `form` | `period` | `fy` |
|---|---|---|---|---|---|
| 0001628280-26-008131 | 0000019617 | JPMORGAN CHASE & CO | 10-K | 2025-12-31 | 2025 |

| `cik` | `concept` | `start_date` | `end_date` | `val` | `accn` | `filed` |
|---|---|---|---|---|---|---|
| 0000019617 | RevenuesNetOfInterestExpense | 2022-01-01 | 2022-12-31 | 128695000000.000000 | 0000019617-25-000270 | 2025-02-14 |

**6. Gold `company_fundamentals`**

| `cik` | `ticker` | `gics_sector` | `fiscal_year` | `period_end` | `revenue` | `revenue_3y_prior` | `revenue_cagr_3y` | `net_income` | `net_margin` | `leverage` | `leverage_5y_prior` | `leverage_change_5y` |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0000019617 | JPM | Financials | 2025 | 2025-12-31 | 182447000000.00 | 128695000000.00 | 0.1234 | 57048000000.00 | 0.3127 | 0.9181 | 0.9175 | 0.0006 |

## NVDA - Nvidia

**1. Source - PostgreSQL `sp500_constituents`** (CIK stored without leading zeros)

| `Symbol` | `Security` | `GICS Sector` | `CIK` |
|---|---|---|---|
| NVDA | Nvidia | Information Technology | 1045810 |

**2. Source - PostgreSQL `fsds_sub` (latest 10-K) and `fsds_num` (revenue line)**

| `adsh` | `cik` | `name` | `form` | `period` | `fy` | `filed` |
|---|---|---|---|---|---|---|
| 0001045810-26-000021 | 1045810 | NVIDIA CORP | 10-K | 20260131 | 2026 | 20260225 |

| `tag` | `ddate` | `qtrs` | `uom` | `value` |
|---|---|---|---|---|
| Revenues | 20260131 | 4 | USD | 215938000000.0000 |

**3. Source - MongoDB `edgar.companyfacts` document `_id = CIK0001045810`** (NVIDIA CORP); 284 `Revenues` USD facts; fact used for three years earlier:

| `start` | `end` | `val` | `accn` | `fy` | `fp` | `form` | `filed` | `frame` |
|---|---|---|---|---|---|---|---|---|
| 2022-01-31 | 2023-01-29 | 26974000000 | 0001045810-25-000023 | 2025 | FY | 10-K | 2025-02-26 | CY2022 |

**4. Bronze (S3 raw)**: 1 matching row in `raw/sp500_constituents/`, 1 in `raw/fsds_sub/`, document `CIK0001045810` in `raw/companyfacts/` (file copies match the source exactly).

**5. Silver** - CIK normalized to 10 digits:

| `ticker` | `cik` | `gics_sector` | `is_primary_listing` |
|---|---|---|---|
| NVDA | 0001045810 | Information Technology | True |

| `adsh` | `cik` | `name_normalized` | `form` | `period` | `fy` |
|---|---|---|---|---|---|
| 0001045810-26-000021 | 0001045810 | NVIDIA CORP | 10-K | 2026-01-31 | 2026 |

| `cik` | `concept` | `start_date` | `end_date` | `val` | `accn` | `filed` |
|---|---|---|---|---|---|---|
| 0001045810 | Revenues | 2022-01-31 | 2023-01-29 | 26974000000.000000 | 0001045810-25-000023 | 2025-02-26 |

**6. Gold `company_fundamentals`**

| `cik` | `ticker` | `gics_sector` | `fiscal_year` | `period_end` | `revenue` | `revenue_3y_prior` | `revenue_cagr_3y` | `net_income` | `net_margin` | `leverage` | `leverage_5y_prior` | `leverage_change_5y` |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0001045810 | NVDA | Information Technology | 2026 | 2026-01-31 | 215938000000.00 | 26974000000.00 | 1.0005 | 120067000000.00 | 0.556 | 0.2394 | 0.4133 | -0.1738 |
