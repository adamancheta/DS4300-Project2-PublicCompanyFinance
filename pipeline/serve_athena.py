"""Step 7 - Serve the curated tables through the Glue Data Catalog and Athena.

    python3 /home/iceberg/pipeline/serve_athena.py

  * confirms the gold Iceberg tables are registered in Glue (Spark writes them
    through Glue's Iceberg REST endpoint, so registration happens on write)
  * saves one Athena named (saved) query per business-question query, and
    writes the equivalent CREATE VIEW statements to output/athena/views.sql
  * runs every query and writes the results to output/athena/<name>.csv and
    output/athena/results.md
"""
import csv
import json
import os
import time
from pathlib import Path

import boto3

OUT = Path(os.environ.get("OUTPUT_DIR", "/home/iceberg/output")) / "athena"
RESULTS = "s3://athena-results/"
DB = "gold"
glue = boto3.client("glue")
athena = boto3.client("athena")

QUERIES = {
    "bq1_sector_growth_vs_margin": (
        "BQ1 - Sector revenue growth (3-yr CAGR) vs. profitability, ranked by growth",
        """SELECT gics_sector, n_companies, n_with_revenue_growth,
       median_revenue_cagr_3y, growth_rank, median_net_margin, margin_rank,
       aggregate_net_margin, total_revenue_usd_bn
FROM gold.sector_summary
ORDER BY growth_rank"""),
    "bq1_growth_quartile_margin": (
        "BQ1 - Are faster growers more profitable? Net margin by revenue-growth quartile",
        """SELECT growth_quartile,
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
ORDER BY growth_quartile"""),
    "bq1_top_revenue_growers": (
        "BQ1 - Fastest-growing S&P 500 companies (revenue >= $1bn)",
        """SELECT ticker, security, gics_sector, fiscal_year,
       ROUND(CAST(revenue AS DOUBLE) / 1e9, 2) AS revenue_bn,
       ROUND(CAST(revenue_3y_prior AS DOUBLE) / 1e9, 2) AS revenue_3y_prior_bn,
       revenue_cagr_3y, net_margin
FROM gold.company_fundamentals
WHERE revenue_cagr_3y IS NOT NULL AND revenue >= 1000000000
ORDER BY revenue_cagr_3y DESC
LIMIT 15"""),
    "bq2_sector_leverage_change": (
        "BQ2 - Change in leverage (liabilities / assets) by sector over five years",
        """SELECT gics_sector, n_with_leverage_change,
       median_leverage_5y_prior, median_leverage, median_leverage_change_5y,
       share_more_leveraged
FROM gold.sector_summary
ORDER BY median_leverage_change_5y DESC"""),
    "bq2_top_leverage_increases": (
        "BQ2 - Companies whose leverage rose the most over five years",
        """SELECT ticker, security, gics_sector, fiscal_year,
       leverage_5y_prior, leverage, leverage_change_5y,
       ROUND(CAST(total_assets AS DOUBLE) / 1e9, 2) AS total_assets_bn
FROM gold.company_fundamentals
WHERE leverage_change_5y IS NOT NULL
ORDER BY leverage_change_5y DESC
LIMIT 15"""),
}


def run(sql: str, database: str = DB):
    qid = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": RESULTS})["QueryExecutionId"]
    for _ in range(600):
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] not in ("QUEUED", "RUNNING"):
            break
        time.sleep(1)
    if st["State"] != "SUCCEEDED":
        raise RuntimeError(f"{st['State']}: {st.get('StateChangeReason')}")
    rows, token = [], None
    while True:
        kw = {"QueryExecutionId": qid, **({"NextToken": token} if token else {})}
        page = athena.get_query_results(**kw)
        rows += [[c.get("VarCharValue") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
        token = page.get("NextToken")
        if not token:
            break
    return qid, rows


def save_named_query(name: str, description: str, sql: str):
    existing = athena.list_named_queries().get("NamedQueryIds", [])
    for nq in (athena.batch_get_named_query(NamedQueryIds=existing).get("NamedQueries", []) if existing else []):
        if nq["Name"] == name:
            athena.delete_named_query(NamedQueryId=nq["NamedQueryId"])
    return athena.create_named_query(Name=name, Description=description, Database=DB, QueryString=sql)["NamedQueryId"]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    tables = [t["Name"] for t in glue.get_tables(DatabaseName=DB)["TableList"]]
    print(f"[athena] Glue database '{DB}' tables: {tables}")
    summary = {"glue_tables": {d: [t["Name"] for t in glue.get_tables(DatabaseName=d)["TableList"]]
                               for d in ("silver", "gold")}, "queries": {}}
    md = ["# Athena query results", ""]
    for name, (desc, sql) in QUERIES.items():
        entry = {"description": desc, "named_query_id": save_named_query(name, desc, sql)}
        # Floci's Athena runs each query in a fresh DuckDB session, so CREATE VIEW
        # succeeds but the view does not persist. The saved (named) query is the
        # served artifact here; views.sql holds the equivalent views for real AWS.
        qid, rows = run(sql)
        entry["query_execution_id"] = qid
        entry["rows"] = len(rows) - 1
        with open(OUT / f"{name}.csv", "w", newline="") as f:
            csv.writer(f).writerows(rows)
        md += [f"## {name}", "", desc, "", "```sql", sql, "```", "",
               "| " + " | ".join(rows[0]) + " |", "|" + "---|" * len(rows[0])]
        md += ["| " + " | ".join("" if v is None else v for v in r) + " |" for r in rows[1:]]
        md.append("")
        summary["queries"][name] = entry
        print(f"[athena] {name}: {len(rows) - 1} rows (saved query {entry['named_query_id']})")
    (OUT / "results.md").write_text("\n".join(md))
    (OUT / "views.sql").write_text("\n\n".join(
        f"-- {d}\nCREATE OR REPLACE VIEW {DB}.v_{n} AS\n{q};" for n, (d, q) in QUERIES.items()) + "\n")
    summary["named_queries_registered"] = [
        nq["Name"] for nq in athena.batch_get_named_query(
            NamedQueryIds=athena.list_named_queries()["NamedQueryIds"])["NamedQueries"]]
    (OUT / "athena_summary.json").write_text(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
