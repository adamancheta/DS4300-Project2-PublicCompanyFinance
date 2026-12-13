# DS4300 Project 2 – ELT Pipeline: Public Company Finance

An end-to-end ELT pipeline (medallion architecture) over SEC financial data, built on
the class lakehouse stack: **Floci** (emulated AWS S3, Glue Data Catalog, and Athena),
**Spark 3.5 + Apache Iceberg**, **PostgreSQL**, and **MongoDB**, all in Docker.

```bash
docker compose up --build          # bootstraps every system and runs the whole pipeline
docker logs -f p2-spark-iceberg    # follow progress; "pipeline finished" at the end
```

The first run downloads about 2.1 GB from SEC and GitHub into `./data`. It is cached, so
later runs make no network requests. On an 8-core / 8 GB Docker host the pipeline itself takes
about 7 minutes once the image is built. When the pipeline finishes, `output/PIPELINE_SUCCESS` exists and the container
stays up as JupyterLab (http://localhost:8888). Rerun the pipeline at any time with:
`docker exec p2-spark-iceberg /home/iceberg/pipeline/run_pipeline.sh`.
For a clean slate, run `docker compose down -v`.

---

## Step 1 – Plan

| # | Dataset | Source | Format | Join key |
|---|---|---|---|---|
| 1 | **SEC Financial Statement Data Sets**, 2026 Q1 (`sub`, `num`, `tag`, `pre`) | https://www.sec.gov/files/dera/data/financial-statement-data-sets/2026q1.zip | 4 linked tab-delimited tables | `cik` (in `sub`); `adsh` links sub↔num↔pre |
| 2 | **EDGAR companyfacts API** | `https://data.sec.gov/api/xbrl/companyfacts/CIK##########.json` | one nested JSON document per company | `cik` |
| 3 | **S&P 500 constituents** (third dataset) | GitHub `datasets/s-and-p-500-companies` → [`data/constituents.csv`](https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv) | CSV: ticker, name, GICS sector and sub-industry, HQ, date added, **CIK**, founded | **`CIK` → `sub.cik` and `companyfacts.cik`** (stored *without* leading zeros) |

The S&P 500 list adds what the SEC data lacks: index membership, a ticker, and a GICS
sector. It also limits the companyfacts API calls to 500 companies (about 2 minutes at
4 requests/second), which follows the "don't spam the sources" rule.

**Business questions.** Each one needs all three datasets:

* **BQ1 – Growth vs. profitability.** Which GICS sectors of the S&P 500 grew revenue
  fastest over the last three fiscal years, and are the fastest growers also the most
  profitable in their latest annual report?
* **BQ2 – Leverage.** Which sectors and companies have become more leveraged? Leverage is
  total liabilities ÷ total assets in the latest 10-K, compared with five years earlier.

The S&P list gives the company universe and sectors. FSDS gives the values in the latest
10-K. Companyfacts gives the 3- and 5-year-earlier history, which a single FSDS quarter
does not contain.

**Pipeline configuration**

```
SEC zip ──► PostgreSQL (fsds_sub/num/tag/pre) ─┐
S&P CSV ──► PostgreSQL (sp500_constituents) ───┼─► Python extract ─► s3://lake/raw/<dataset>/<date>/  (bronze)
EDGAR API ► MongoDB (edgar.companyfacts) ──────┘                         │ Spark
                                                         silver.* Iceberg tables (Glue catalog, s3://warehouse)
                                                                          │ Spark
                                                         gold.* Iceberg tables ─► Athena saved queries
```

| Path | Role |
|---|---|
| `docker-compose.yaml` | floci, sec-postgres, sec-mongo, spark-iceberg (runs the pipeline, then JupyterLab) |
| `init/01-bootstrap-lake.sh` | S3 buckets `lake`, `warehouse`, `athena-results`; Glue databases `silver`, `gold` |
| `pipeline/run_pipeline.sh` | runs the 7 steps in order; log in `output/pipeline.log` |
| `pipeline/fetch_sources.py` | cached downloads (SEC requires a User-Agent; set `SEC_USER_AGENT` to your own contact) |
| `pipeline/load_sources.py` | Step 2: source systems + baseline counts |
| `pipeline/extract_load_bronze.py` | Step 3: bronze + manifests |
| `pipeline/clean_silver.py` | Step 4: silver Iceberg tables |
| `pipeline/integrate_gold.py` | Step 5: gold Iceberg tables + join report |
| `pipeline/validate.py` | Step 6: counts, key checks, record trace |
| `pipeline/serve_athena.py` | Step 7: Glue check, Athena saved queries, results |
| `output/` | all generated documentation (manifests, counts, join report, validation, trace, Athena results) |
| `notebooks/project2-walkthrough.ipynb` | read-only tour of every layer: source systems, bronze objects and manifests, silver and gold tables, validation, and live Athena saved queries (opens in JupyterLab at :8888) |

## Step 2 – Source systems

| Dataset | System | Why |
|---|---|---|
| FSDS `sub`, `num`, `tag`, `pre` | **PostgreSQL** (`sec` DB) | The data is relational and tabular: four tables with fixed columns, linked by keys (`adsh`, `tag`+`version`). Bulk-loaded with `COPY`. |
| S&P 500 constituents | **PostgreSQL** | A small, flat table whose only purpose is to be joined on CIK. Keeping it beside FSDS lets SQL join it directly. |
| companyfacts | **MongoDB** (`edgar.companyfacts`) | Each company is one deeply nested JSON document (taxonomy → concept → unit → array of facts) with a variable set of keys. A document store keeps it exactly as the API returns it. `_id = CIK##########`. The largest document is 8 MB, under the 16 MB BSON limit. |

Source tables store every value as `TEXT`, exactly as published. Typing happens in silver.
Loading is idempotent: a table whose count already matches its file is skipped.
Two quirks we handled:

* Two `num.txt` rows contain a quoted value with an embedded tab
  (`"InvestmentIdentifier=Unfunded equity<TAB>securities;"`), so the files are loaded as
  quoted CSV.
* A few companyfacts values exceed BSON's 64-bit integer limit. They are stored exactly
  as `Decimal128` and written back out as plain JSON numbers on extract.

**Baseline counts** (`output/baseline_counts.json`)

| Source | Rows / documents |
|---|---|
| postgres `fsds_sub` | 6,169 |
| postgres `fsds_num` | 3,690,955 |
| postgres `fsds_tag` | 91,794 |
| postgres `fsds_pre` | 733,134 |
| postgres `sp500_constituents` | 503 |
| mongodb `edgar.companyfacts` | 500 documents |

## Step 3 – Extract and load (bronze)

`extract_load_bronze.py` copies each dataset, with no transformation, to
`s3://lake/raw/<dataset>/<YYYY-MM-DD>/`:

* PostgreSQL tables become **Parquet** files with every column kept as the source string.
  Rows are streamed with a server-side cursor and written in parts of 500k rows.
* MongoDB documents become **gzipped JSON Lines**, one original document per line, 20
  documents per file.
* Each folder gets a **`_manifest.json`**: source system, extract start and finish times,
  file names, per-file row counts, total rows, source rows, and `counts_match`. A copy is
  saved in `output/manifests/`.
* **Idempotent:** the `<date>` prefix is deleted before writing, so a second run on the same
  day replaces that day's files. Tested: the rerun reported
  `objects_replaced_from_earlier_run_today: 11` for companyfacts, with 500 documents and no
  duplicates.
* The job fails if any extracted count differs from the source. All six datasets match
  (`output/bronze_summary.json`).

## Step 4 – Cleaning (silver)

Spark reads the raw files from S3 and writes Iceberg tables to the Glue database `silver`:

| Table | Grain | Notes |
|---|---|---|
| `fsds_sub` | one filing (`adsh`) | dates (`yyyyMMdd` → DATE), booleans, `sic` INT; `fye` padded to `MMDD` (`831` → `0831`); EIN padded to 9 digits |
| `fsds_sub_co_registrants` | filing × co-registrant | child table from the space-separated `aciks` array (exploded) |
| `fsds_num` | one numeric fact | `value` DECIMAL(28,4), `ddate` DATE, `qtrs` INT |
| `fsds_tag` / `fsds_pre` | tag+version / presentation line | typed flags and ints |
| `sp500_constituents` | one ticker | `date_added` DATE; `is_primary_listing` flag |
| `companyfacts_company` | one company | flattened top-level fields |
| `companyfacts_concept` | taxonomy × concept | label and description dictionary (child table) |
| `companyfacts_fact` | one reported fact | nested maps exploded: `facts → taxonomy → concept → units → [facts]`; `val` DECIMAL(38,6); dates; `is_latest_report` flag |

**Key normalization.** The CIK is trimmed, stripped of non-digits, and **left-padded with
zeros to 10 characters** in every table. The S&P list stores `66740`; SEC stores
`0000066740` in API IDs and `66740` in FSDS. Company names are trimmed, whitespace is
collapsed, they are upper-cased, and **diacritical marks are removed** (Unicode NFKD).
Tickers are trimmed and upper-cased.

**Duplicates** (`output/silver_counts.json`)

| Dataset | Check | Result | Action |
|---|---|---|---|
| fsds_num | exact duplicate rows | 1 | removed |
| fsds_num | same natural key, different footnote | 16 rows | kept (values differ only by footnote) |
| fsds_sub / tag / pre | exact duplicates; key uniqueness | 0 / unique | — |
| sp500_constituents | same CIK on several tickers (GOOGL/GOOG, FOXA/FOX, NWSA/NWS) | 3 tickers | **flagged** `is_primary_listing = false`, so CIK joins are 1:1 |
| companyfacts_fact | exact duplicates | 0 | — |
| companyfacts_fact | same period re-reported in later filings (comparatives) | 6.2M of 12.8M rows | **flagged** with `is_latest_report`; restatements are kept |

## Step 5 – Integration (gold)

All joins use the normalized 10-digit `cik`. The latest 10-K per company comes from
`fsds_sub` (form = `10-K`). Values are taken from `fsds_num` for that filing:
consolidated only (no segments, no co-registrant), USD, at the period end, with a
4-quarter duration for income-statement items. Where companies use different tags, the
first available tag in a priority list is used. For example, revenue checks `Revenues`,
then `RevenueFromContractWithCustomerExcludingAssessedTax`, and so on. When a company does
not report `Liabilities`, it is computed as `LiabilitiesAndStockholdersEquity − equity`.
History comes from `companyfacts_fact` (us-gaap, USD, 10-K forms only). The pipeline takes
the value for the period ending exactly 3 years (revenue) or 5 years (assets and
liabilities) before the current period, within ±20 days. It prefers the same tag the
company used in the current 10-K and the most recently filed (restated) value.

**Join failures** (`output/join_report.json`)

| Join | Unmatched | Hypothesis |
|---|---|---|
| S&P 500 (500 CIKs) → any FSDS 2026q1 filing | 5 (e.g. NKE, XOM, FDXF, HONA, VYLR) | No filing accepted between January and March 2026. Recent spin-offs (FedEx Freight, Honeywell Aerospace) and newly listed or re-registered entities have new CIKs that have not filed yet. The S&P list gives XOM a new CIK (0002115436) rather than its historical 34088. NKE's quarterly filing fell outside the quarter. |
| S&P 500 → FSDS **10-K** | 95 | Fiscal year does not end in December, so the quarter holds a 10-Q instead: Sep 23, Jun 22, Oct 13, Mar 8, May 6, Aug 6, Apr 5, Jul 4, Feb 1. Another 5 have no filing, and 2 are December filers whose 10-K came after March. |
| FSDS filers → S&P 500 | 5,255 of 5,750 | Expected: FSDS covers every SEC filer, and only 500 are in the index. |
| S&P 500 ↔ companyfacts | 0 | Companyfacts was downloaded for exactly these CIKs. |
| Gold → 3-year revenue history | 28 of 405 (no CAGR) | Spin-offs and recent IPOs without 3 years of 10-K history (GEV, SOLV, VLTO, CARR, RDDT, Q), or no FSDS revenue tag (16: banks and utilities using company-specific tags). |

**Curated tables (Glue database `gold`)**

* `gold.company_fundamentals`: **one row = one S&P 500 company (CIK, primary ticker) that
  filed a 10-K in 2026 Q1.** It holds the latest-fiscal-year revenue, net income, assets,
  liabilities, and equity from that 10-K, the revenue 3 years earlier and the
  assets/liabilities 5 years earlier from companyfacts, and the derived net margin, 3-year
  revenue CAGR, leverage, and 5-year leverage change. There are 405 rows.
* `gold.sector_summary`: **one row = one GICS sector.** It holds the company count, median
  3-year revenue CAGR and its rank, median and aggregate net margin and rank, total revenue,
  median leverage now and 5 years ago, median change, and the share of companies whose
  leverage rose. There are 11 rows.

## Step 6 – Validation

`output/validation.json` and `output/trace.md`:

* **Counts, raw → clean → curated.**
  * Bronze matches the source for every dataset, and re-reading the bronze files gives the
    same counts.
  * Silver equals bronze except for the 1 removed `fsds_num` duplicate.
  * The 500 companyfacts documents become 500 company rows, 8,875 concepts, and 12,842,683
    facts.
  * The 503 S&P rows (500 primary listings) become 405 gold companies (95 without a 10-K
    in the quarter) and 11 gold sectors.
* **Key checks.** `company_fundamentals.cik`, `ticker`, and `fsds_adsh` are non-null and
  unique. `sector_summary.gics_sector` is non-null and unique. Silver keys `fsds_sub.adsh`,
  `sp500.ticker`, and `companyfacts_company.cik` are unique. The pipeline fails if any check
  fails.
* **Record trace.** `output/trace.md` follows MMM, JPM, and NVDA through every layer: the
  PostgreSQL rows, the MongoDB fact, the bronze file rows, the silver rows with the
  normalized CIK, and the gold row. The gold values equal the source values (e.g. MMM
  revenue 24,948,000,000 from `fsds_num`; revenue three years earlier 26,161,000,000 from
  companyfacts).
* **One command.** The whole pipeline, including bootstrapping and loading the source
  systems, runs as part of `docker compose up`.

## Step 7 – Serve via Athena

Spark writes the gold tables through Glue's Iceberg REST endpoint, so they are registered
in the **Glue Data Catalog** (`aws glue get-tables --database-name gold`).
`serve_athena.py` saves five **Athena named queries**, runs them, and writes the results to
`output/athena/*.csv` and `output/athena/results.md`:

| Saved query | Question |
|---|---|
| `bq1_sector_growth_vs_margin` | Sector median 3-year revenue CAGR and net margin, with ranks |
| `bq1_growth_quartile_margin` | Net margin by revenue-growth quartile |
| `bq1_top_revenue_growers` | Fastest-growing companies with revenue of at least $1bn |
| `bq2_sector_leverage_change` | Sector median leverage now vs. 5 years ago |
| `bq2_top_leverage_increases` | Largest company-level leverage increases |

Floci's Athena runs each statement in a fresh DuckDB session: `CREATE VIEW` returns success,
but the view does not persist. The saved queries are therefore the served objects, and
`output/athena/views.sql` contains the equivalent `CREATE VIEW` statements for real AWS
Athena.

## Answers

See `output/athena/results.md` and the slide deck (`report/DS4300_Project2_Report.pdf`).

* **BQ1.** Information Technology (median 3-year revenue CAGR 9.8%), Financials (9.5%), and
  Real Estate (7.6%) grew fastest. They are also the three most profitable sectors by median
  net margin (15–21%). Energy (−3.6%) and Materials (0.0%) shrank. Across companies, margin
  rises with growth: the bottom growth quartile has a 7.2% aggregate margin and the top
  quartile 18.1%, led by NVDA (100% CAGR, 56% margin). Growth and profitability go together.
* **BQ2.** Only three sectors became more leveraged: Consumer Discretionary (median +2.4
  points), Utilities (+1.5), and Financials (+0.4, where 61% of firms increased).
  Materials (−7.1), Energy (−5.2), and IT (−4.2) cut leverage. The largest company
  increases are VRSN, BKNG, ECHO, MSCI, and KKR. This is consistent with large buybacks
  (VRSN, BKNG, MSCI), the DISH merger (ECHO), and KKR consolidating its insurance business.

## Notes and limits

* Data is fetched with a generic User-Agent. SEC asks for a contact address, so export
  `SEC_USER_AGENT="Your Name your@email"` before `docker compose up`.
* The FSDS quarter is configurable (`FSDS_QUARTER`). 2026q1 is used because most S&P 500
  companies file their annual 10-K between February and March.
* Revenue is missing for 16 gold companies (banks and utilities with company-specific
  revenue tags). They are excluded from growth and margin medians, not imputed.
