"""Step 5 - Silver -> Gold: join the three datasets on the normalized CIK.

    spark-submit /home/iceberg/pipeline/integrate_gold.py

Business questions
  BQ1  Which GICS sectors of the S&P 500 grew revenue fastest over the last three
       fiscal years, and are the fastest growers also the most profitable in
       their latest annual report?
  BQ2  Which sectors (and companies) have become more leveraged - total
       liabilities / total assets in the latest 10-K versus five years earlier?

Sources per question
  S&P 500 constituents   which companies, their ticker and GICS sector
  SEC FSDS (2026q1)      latest 10-K: revenue, net income, assets, liabilities, equity
  EDGAR companyfacts     the same concepts 3 and 5 fiscal years earlier (history)

Gold tables
  gold.company_fundamentals   one row per S&P 500 company (CIK) with a 10-K in the quarter
  gold.sector_summary         one row per GICS sector
Join diagnostics are written to output/join_report.json.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import save_json, spark_session, write_iceberg

spark = spark_session("silver-to-gold")

REVENUE = ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax",
           "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueNet",
           "RevenuesNetOfInterestExpense", "RegulatedAndUnregulatedOperatingRevenue"]
NET_INCOME = ["NetIncomeLoss", "ProfitLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"]
ASSETS = ["Assets"]
LIABILITIES = ["Liabilities"]
LIAB_AND_EQUITY = ["LiabilitiesAndStockholdersEquity"]
EQUITY = ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"]
EQUITY_TOTAL = ["StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", "StockholdersEquity"]
FLOW = {"revenue": REVENUE, "net_income": NET_INCOME}
STOCK = {"assets": ASSETS, "liabilities": LIABILITIES, "liab_and_equity": LIAB_AND_EQUITY,
         "equity": EQUITY, "equity_total": EQUITY_TOTAL}

sp_all = spark.table("silver.sp500_constituents")
sp = sp_all.where("is_primary_listing")
sub = spark.table("silver.fsds_sub")
num = spark.table("silver.fsds_num")
cf_company = spark.table("silver.companyfacts_company")
facts = spark.table("silver.companyfacts_fact")

# ------------------------------------------------------------------ join diagnostics
join = {}
sp_ciks = sp.select("cik").distinct()
fsds_ciks = sub.select("cik").distinct()
tenk = (sub.where(F.col("form") == "10-K")
          .withColumn("rn", F.row_number().over(Window.partitionBy("cik").orderBy(F.col("filed").desc(), F.col("adsh").desc())))
          .where("rn = 1").drop("rn"))
tenk_ciks = tenk.select("cik").distinct()
cf_ciks = cf_company.select("cik").distinct()

join["sp500_distinct_ciks"] = sp_ciks.count()
join["fsds_distinct_filer_ciks"] = fsds_ciks.count()
join["fsds_10k_filer_ciks"] = tenk_ciks.count()
join["companyfacts_ciks"] = cf_ciks.count()
join["sp500_matched_any_fsds_filing"] = sp_ciks.join(fsds_ciks, "cik").count()
join["sp500_without_any_fsds_filing"] = sp_ciks.join(fsds_ciks, "cik", "left_anti").count()
join["sp500_matched_fsds_10k"] = sp_ciks.join(tenk_ciks, "cik").count()
join["sp500_without_fsds_10k"] = sp_ciks.join(tenk_ciks, "cik", "left_anti").count()
join["fsds_filers_not_in_sp500"] = fsds_ciks.join(sp_ciks, "cik", "left_anti").count()
join["sp500_matched_companyfacts"] = sp_ciks.join(cf_ciks, "cik").count()
join["sp500_without_companyfacts"] = sp_ciks.join(cf_ciks, "cik", "left_anti").count()
join["companyfacts_not_in_sp500"] = cf_ciks.join(sp_ciks, "cik", "left_anti").count()
# Why S&P companies have no 10-K in the quarter: their fiscal year end
fye_missing = (sp.join(tenk_ciks, "cik", "left_anti")
                 .join(sub.select("cik", "fiscal_year_end_mmdd", "form").dropDuplicates(["cik"]), "cik", "left")
                 .groupBy(F.coalesce("fiscal_year_end_mmdd", F.lit("no filing in quarter")).alias("fye"))
                 .count().orderBy(F.desc("count")))
join["sp500_without_10k_by_fiscal_year_end"] = {r["fye"]: r["count"] for r in fye_missing.collect()}
join["sp500_without_any_fsds_filing_examples"] = [
    r.asDict() for r in sp.join(fsds_ciks, "cik", "left_anti").select("ticker", "security", "cik").limit(15).collect()]

# ------------------------------------------------------------------ latest 10-K values from FSDS
base = (sp.join(tenk, "cik")
          .select("cik", "ticker", "security", "gics_sector", "gics_sub_industry",
                  F.col("adsh").alias("fsds_adsh"), "sic", "fy", "period", "filed", "fiscal_year_end_mmdd"))


def pick(frame, tags, name, value_col, partition):
    """Choose the highest-priority tag available for each key."""
    prio = F.create_map(*[x for i, t in enumerate(tags) for x in (F.lit(t), F.lit(i))])
    w = Window.partitionBy(*partition).orderBy("prio")
    return (frame.where(F.col("tag").isin(tags)).withColumn("prio", prio[F.col("tag")])
                 .withColumn("rn", F.row_number().over(w)).where("rn = 1")
                 .select(*partition, F.col(value_col).alias(name), F.col("tag").alias(f"{name}_tag")))


n = (num.join(base.select(F.col("fsds_adsh").alias("adsh"), "period"), "adsh")
        .where((F.col("uom") == "USD") & F.col("segments").isNull() & F.col("coreg").isNull()
               & (F.col("ddate") == F.col("period")) & F.col("version").startswith("us-gaap/")))
current = base
for name, tags in FLOW.items():
    current = current.join(pick(n.where("qtrs = 4"), tags, name, "value", ["adsh"])
                           .withColumnRenamed("adsh", "fsds_adsh"), "fsds_adsh", "left")
for name, tags in STOCK.items():
    current = current.join(pick(n.where("qtrs = 0"), tags, name, "value", ["adsh"])
                           .withColumnRenamed("adsh", "fsds_adsh"), "fsds_adsh", "left")
current = (current
           .withColumn("total_liabilities", F.coalesce("liabilities", F.col("liab_and_equity") - F.col("equity_total")))
           .withColumn("liabilities_source", F.when(F.col("liabilities").isNotNull(), "Liabilities")
                       .when(F.col("total_liabilities").isNotNull(), "LiabilitiesAndStockholdersEquity - equity")))

# ------------------------------------------------------------------ history from companyfacts
# Annual-report values only; history() keeps the most recently filed 10-K value
# for the target period, so restated figures win over originally reported ones.
hist = facts.where((F.col("taxonomy") == "us-gaap") & (F.col("unit") == "USD")
                   & F.col("form").startswith("10-K"))
annual_flow = hist.where(F.datediff("end_date", "start_date").between(350, 380))
instant = hist.where(F.col("start_date").isNull())


def history(frame, tags, years, name, same_tag_col=None):
    """Value of the concept for the fiscal period ending `years` before the 10-K period (+/- 20 days)."""
    t = current.select("cik", "period", *( [same_tag_col] if same_tag_col else []))
    j = (frame.where(F.col("concept").isin(tags)).join(t, "cik")
              .where(F.abs(F.datediff("end_date", F.add_months("period", -12 * years))) <= 20))
    prio = F.create_map(*[x for i, tg in enumerate(tags) for x in (F.lit(tg), F.lit(i + 1))])
    rank = prio[F.col("concept")]
    if same_tag_col:  # prefer the concept the company used in the current 10-K
        rank = F.when(F.col("concept") == F.col(same_tag_col), 0).otherwise(rank)
    w = Window.partitionBy("cik").orderBy(rank, F.col("filed").desc())
    return (j.withColumn("rn", F.row_number().over(w)).where("rn = 1")
             .select("cik", F.col("val").alias(name), F.col("end_date").alias(f"{name}_period")))


current = (current
           .join(history(annual_flow, REVENUE, 3, "revenue_3y_prior", "revenue_tag"), "cik", "left")
           .join(history(instant, ASSETS, 5, "assets_5y_prior"), "cik", "left")
           .join(history(instant, LIABILITIES, 5, "liabilities_5y_prior_direct"), "cik", "left")
           .join(history(instant, LIAB_AND_EQUITY, 5, "liab_and_equity_5y_prior"), "cik", "left")
           .join(history(instant, EQUITY_TOTAL, 5, "equity_5y_prior"), "cik", "left"))

dbl = lambda c: F.col(c).cast("double")
gold = (current
        .withColumn("total_liabilities_5y_prior",
                    F.coalesce("liabilities_5y_prior_direct", F.col("liab_and_equity_5y_prior") - F.col("equity_5y_prior")))
        .withColumn("net_margin", F.when(dbl("revenue") > 0, dbl("net_income") / dbl("revenue")))
        .withColumn("revenue_cagr_3y", F.when((dbl("revenue") > 0) & (dbl("revenue_3y_prior") > 0),
                                               F.pow(dbl("revenue") / dbl("revenue_3y_prior"), 1 / 3) - 1))
        .withColumn("leverage", F.when(dbl("assets") > 0, dbl("total_liabilities") / dbl("assets")))
        .withColumn("leverage_5y_prior", F.when(dbl("assets_5y_prior") > 0,
                                                dbl("total_liabilities_5y_prior") / dbl("assets_5y_prior")))
        .withColumn("leverage_change_5y", F.col("leverage") - F.col("leverage_5y_prior"))
        .select("cik", "ticker", "security", "gics_sector", "gics_sub_industry", "sic", "fsds_adsh",
                F.col("fy").alias("fiscal_year"), F.col("period").alias("period_end"), "filed",
                F.col("revenue").cast("decimal(28,2)").alias("revenue"), "revenue_tag",
                F.col("net_income").cast("decimal(28,2)").alias("net_income"), "net_income_tag",
                F.col("assets").cast("decimal(28,2)").alias("total_assets"),
                F.col("total_liabilities").cast("decimal(28,2)").alias("total_liabilities"), "liabilities_source",
                F.col("equity").cast("decimal(28,2)").alias("stockholders_equity"),
                F.col("revenue_3y_prior").cast("decimal(28,2)").alias("revenue_3y_prior"), "revenue_3y_prior_period",
                F.col("assets_5y_prior").cast("decimal(28,2)").alias("total_assets_5y_prior"),
                F.col("total_liabilities_5y_prior").cast("decimal(28,2)").alias("total_liabilities_5y_prior"),
                "assets_5y_prior_period",
                F.round("net_margin", 4).alias("net_margin"), F.round("revenue_cagr_3y", 4).alias("revenue_cagr_3y"),
                F.round("leverage", 4).alias("leverage"), F.round("leverage_5y_prior", 4).alias("leverage_5y_prior"),
                F.round("leverage_change_5y", 4).alias("leverage_change_5y")))
gold.cache()
write_iceberg(gold, "gold.company_fundamentals")

pct = lambda c: F.percentile_approx(c, 0.5, 10000)
sector = (gold.groupBy("gics_sector").agg(
    F.count("*").alias("n_companies"),
    F.sum(dbl("revenue")).alias("total_revenue_usd"),
    F.sum(dbl("net_income")).alias("total_net_income_usd"),
    F.count("revenue_cagr_3y").alias("n_with_revenue_growth"),
    pct("revenue_cagr_3y").alias("median_revenue_cagr_3y"),
    pct("net_margin").alias("median_net_margin"),
    F.count("leverage_change_5y").alias("n_with_leverage_change"),
    pct("leverage").alias("median_leverage"),
    pct("leverage_5y_prior").alias("median_leverage_5y_prior"),
    pct("leverage_change_5y").alias("median_leverage_change_5y"),
    F.avg(F.when(F.col("leverage_change_5y") > 0, 1.0).when(F.col("leverage_change_5y").isNotNull(), 0.0))
     .alias("share_more_leveraged"))
    .withColumn("aggregate_net_margin", F.col("total_net_income_usd") / F.col("total_revenue_usd"))
    .withColumn("growth_rank", F.dense_rank().over(Window.orderBy(F.desc("median_revenue_cagr_3y"))))
    .withColumn("margin_rank", F.dense_rank().over(Window.orderBy(F.desc("median_net_margin"))))
    .select("gics_sector", "n_companies", "n_with_revenue_growth",
            F.round("median_revenue_cagr_3y", 4).alias("median_revenue_cagr_3y"), "growth_rank",
            F.round("median_net_margin", 4).alias("median_net_margin"), "margin_rank",
            F.round("aggregate_net_margin", 4).alias("aggregate_net_margin"),
            F.round(F.col("total_revenue_usd") / 1e9, 1).alias("total_revenue_usd_bn"),
            "n_with_leverage_change",
            F.round("median_leverage", 4).alias("median_leverage"),
            F.round("median_leverage_5y_prior", 4).alias("median_leverage_5y_prior"),
            F.round("median_leverage_change_5y", 4).alias("median_leverage_change_5y"),
            F.round("share_more_leveraged", 4).alias("share_more_leveraged")))
write_iceberg(sector, "gold.sector_summary")

# coverage of the measures inside the gold table
cov = gold.agg(*[F.count(c).alias(c) for c in
                 ["revenue", "net_income", "total_assets", "total_liabilities", "revenue_3y_prior",
                  "total_assets_5y_prior", "total_liabilities_5y_prior", "revenue_cagr_3y", "leverage_change_5y"]]).first()
join["gold_company_fundamentals_rows"] = gold.count()
join["gold_measure_non_null_counts"] = cov.asDict()
join["companies_missing_revenue_examples"] = [r.asDict() for r in gold.where("revenue IS NULL")
                                              .select("ticker", "security", "gics_sector").limit(15).collect()]
join["companies_missing_revenue_3y_prior_examples"] = [r.asDict() for r in gold.where("revenue IS NOT NULL AND revenue_3y_prior IS NULL")
                                                       .select("ticker", "security", "revenue_tag").limit(15).collect()]
join["gold_sector_summary_rows"] = sector.count()
save_json("join_report.json", join)
print("[gold] done:", join)
