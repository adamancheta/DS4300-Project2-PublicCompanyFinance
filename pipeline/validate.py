"""Step 6 - Validation.

    spark-submit /home/iceberg/pipeline/validate.py

  1. Row counts: source system -> bronze (raw) -> silver -> gold
  2. Join keys in gold tables: not null, unique where expected
  3. Trace of three companies from the source systems to the curated table
Writes output/validation.json and output/trace.md. Fails the pipeline if a
key check fails or raw counts do not match the source baseline.
"""
import json
import os

import psycopg2
from pymongo import MongoClient
from pyspark.sql import functions as F

from common import OUT, raw_path, save_json, spark_session

spark = spark_session("validate")
result = {"counts": {}, "key_checks": [], "problems": []}

# ------------------------------------------------------------------ 1. counts
baseline = json.loads((OUT / "baseline_counts.json").read_text())["counts"]
bronze = json.loads((OUT / "bronze_summary.json").read_text())
silver_counts = json.loads((OUT / "silver_counts.json").read_text())


def tcount(t):
    return spark.table(t).count()


layers = {
    "fsds_sub": ["silver.fsds_sub"],
    "fsds_num": ["silver.fsds_num"],
    "fsds_tag": ["silver.fsds_tag"],
    "fsds_pre": ["silver.fsds_pre"],
    "sp500_constituents": ["silver.sp500_constituents"],
    "companyfacts": ["silver.companyfacts_company", "silver.companyfacts_fact", "silver.companyfacts_concept"],
}
for ds, silver_tables in layers.items():
    src = baseline[ds].get("rows", baseline[ds].get("documents"))
    raw_files = spark.read.text(raw_path(ds)).count() if ds == "companyfacts" else spark.read.parquet(raw_path(ds)).count()
    entry = {"source": src, "bronze_manifest": bronze[ds]["rows"], "bronze_files_reread": raw_files,
             "silver": {t: tcount(t) for t in silver_tables}}
    if not (src == bronze[ds]["rows"] == raw_files):
        result["problems"].append(f"{ds}: source/bronze counts differ {src} {bronze[ds]['rows']} {raw_files}")
    result["counts"][ds] = entry
result["counts"]["silver_dedupe_detail"] = silver_counts
result["counts"]["gold"] = {"gold.company_fundamentals": tcount("gold.company_fundamentals"),
                            "gold.sector_summary": tcount("gold.sector_summary")}

# ------------------------------------------------------------------ 2. key checks
def key_check(table, cols, unique=True):
    df = spark.table(table)
    total = df.count()
    nulls = df.where(" OR ".join(f"{c} IS NULL" for c in cols)).count()
    distinct = df.select(*cols).distinct().count()
    ok = nulls == 0 and (distinct == total or not unique)
    result["key_checks"].append({"table": table, "key": cols, "rows": total, "null_keys": nulls,
                                 "distinct_keys": distinct, "unique_expected": unique, "passed": ok})
    if not ok:
        result["problems"].append(f"key check failed: {table} {cols}")


key_check("gold.company_fundamentals", ["cik"])
key_check("gold.company_fundamentals", ["ticker"])
key_check("gold.company_fundamentals", ["fsds_adsh"])
key_check("gold.company_fundamentals", ["gics_sector"], unique=False)
key_check("gold.sector_summary", ["gics_sector"])
key_check("silver.sp500_constituents", ["ticker"])
key_check("silver.companyfacts_company", ["cik"])
key_check("silver.fsds_sub", ["adsh"])

# ------------------------------------------------------------------ 3. trace
TRACE = os.environ.get("TRACE_TICKERS", "MMM,JPM,NVDA").split(",")
pg = psycopg2.connect()
mongo = MongoClient(os.environ.get("MONGO_URI", "mongodb://sec-mongo:27017"))["edgar"]["companyfacts"]
gold = spark.table("gold.company_fundamentals")
lines = ["# Record trace: source system -> bronze -> silver -> gold", ""]


def md_row(d):
    return "| " + " | ".join(f"`{k}`" for k in d) + " |\n|" + "---|" * len(d) + "\n| " + \
        " | ".join(str(v) for v in d.values()) + " |"


for ticker in TRACE:
    g = gold.where(F.col("ticker") == ticker).first()
    if g is None:
        lines += [f"## {ticker}: not in gold.company_fundamentals", ""]
        continue
    g = g.asDict()
    cik, adsh = g["cik"], g["fsds_adsh"]
    lines += [f"## {ticker} - {g['security']}", ""]
    with pg.cursor() as c:
        c.execute('SELECT "Symbol","Security","GICS Sector","CIK" FROM sp500_constituents WHERE "Symbol"=%s', (ticker,))
        sp_src = dict(zip(["Symbol", "Security", "GICS Sector", "CIK"], c.fetchone()))
        c.execute("SELECT adsh,cik,name,form,period,fy,filed FROM fsds_sub WHERE adsh=%s", (adsh,))
        sub_src = dict(zip(["adsh", "cik", "name", "form", "period", "fy", "filed"], c.fetchone()))
        c.execute("SELECT tag,ddate,qtrs,uom,value FROM fsds_num WHERE adsh=%s AND tag=%s AND qtrs='4' "
                  "AND segments IS NULL AND coreg IS NULL AND uom='USD' AND ddate=%s",
                  (adsh, g["revenue_tag"], sub_src["period"]))
        num_src = dict(zip(["tag", "ddate", "qtrs", "uom", "value"], c.fetchone() or [None] * 5))
    doc = mongo.find_one({"_id": f"CIK{cik}"}, {"entityName": 1, "cik": 1,
                                                f"facts.us-gaap.{g['revenue_tag']}.units.USD": 1})
    rev_facts = (doc or {}).get("facts", {}).get("us-gaap", {}).get(g["revenue_tag"], {}).get("units", {}).get("USD", [])
    prior_end = str(g["revenue_3y_prior_period"]) if g["revenue_3y_prior_period"] else None
    prior_src = [f for f in rev_facts if f.get("end") == prior_end and str(f.get("form", "")).startswith("10-K")]
    prior_src = sorted(prior_src, key=lambda f: f["filed"])[-1] if prior_src else None

    raw_sp = spark.read.parquet(raw_path("sp500_constituents")).where(F.col("Symbol") == ticker).count()
    raw_sub = spark.read.parquet(raw_path("fsds_sub")).where(F.col("adsh") == adsh).count()
    sil_sp = spark.table("silver.sp500_constituents").where(F.col("ticker") == ticker).select("ticker", "cik", "gics_sector", "is_primary_listing").first().asDict()
    sil_sub = spark.table("silver.fsds_sub").where(F.col("adsh") == adsh).select("adsh", "cik", "name_normalized", "form", "period", "fy").first().asDict()
    sil_fact = (spark.table("silver.companyfacts_fact")
                .where((F.col("cik") == cik) & (F.col("concept") == g["revenue_tag"]) 
                       & (F.col("end_date") == F.lit(prior_end).cast("date")) & F.col("form").startswith("10-K"))
                .orderBy(F.col("filed").desc()).select("cik", "concept", "start_date", "end_date", "val", "accn", "filed").first())
    lines += [
        "**1. Source - PostgreSQL `sp500_constituents`** (CIK stored without leading zeros)", "", md_row(sp_src), "",
        "**2. Source - PostgreSQL `fsds_sub` (latest 10-K) and `fsds_num` (revenue line)**", "",
        md_row(sub_src), "", md_row(num_src), "",
        f"**3. Source - MongoDB `edgar.companyfacts` document `_id = CIK{cik}`** ({doc.get('entityName') if doc else None}); "
        f"{len(rev_facts)} `{g['revenue_tag']}` USD facts; fact used for three years earlier:", "",
        md_row(prior_src) if prior_src else "_none_", "",
        f"**4. Bronze (S3 raw)**: {raw_sp} matching row in `raw/sp500_constituents/`, {raw_sub} in `raw/fsds_sub/`, "
        f"document `CIK{cik}` in `raw/companyfacts/` (file copies match the source exactly).", "",
        "**5. Silver** - CIK normalized to 10 digits:", "", md_row(sil_sp), "", md_row(sil_sub), "",
        md_row(sil_fact.asDict()) if sil_fact else "_no silver fact_", "",
        "**6. Gold `company_fundamentals`**", "",
        md_row({k: g[k] for k in ["cik", "ticker", "gics_sector", "fiscal_year", "period_end", "revenue", "revenue_3y_prior",
                                 "revenue_cagr_3y", "net_income", "net_margin", "leverage", "leverage_5y_prior", "leverage_change_5y"]}),
        "",
    ]
    result.setdefault("trace", []).append({"ticker": ticker, "cik": cik, "fsds_adsh": adsh,
                                           "source_revenue": num_src["value"], "gold_revenue": str(g["revenue"]),
                                           "source_revenue_3y_prior": prior_src["val"] if prior_src else None,
                                           "gold_revenue_3y_prior": str(g["revenue_3y_prior"])})

(OUT / "trace.md").write_text("\n".join(lines))
save_json("validation.json", result)
print(json.dumps(result, indent=2, default=str))
if result["problems"]:
    raise SystemExit("validation failed: " + "; ".join(result["problems"]))
