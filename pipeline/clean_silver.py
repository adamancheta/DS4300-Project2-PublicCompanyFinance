"""Step 4 - Bronze (raw files in S3) -> Silver (cleaned, typed Iceberg tables).

    spark-submit /home/iceberg/pipeline/clean_silver.py

For every dataset:
  * explicit data types for every attribute
  * nested JSON flattened into columns, arrays exploded into child tables
  * join keys normalized: CIK trimmed + leading zeros restored to 10 digits,
    names trimmed / upper-cased / diacritics removed, tickers upper-cased
  * duplicates checked; exact duplicates removed, business duplicates flagged
Counts are written to output/silver_counts.json.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, LongType, MapType, StringType, StructField, StructType)

from common import blank_to_null, norm_cik, norm_name, raw_path, save_json, spark_session, write_iceberg

spark = spark_session("bronze-to-silver")
counts = {}


def d8(c):  # yyyymmdd text -> DATE
    return F.to_date(blank_to_null(F.col(c)), "yyyyMMdd")


def flag(c):  # '0'/'1' text -> BOOLEAN
    return F.col(c).cast("int").cast("boolean")


def dedupe(df, key_cols, name):
    """Remove exact duplicate rows; return the de-duplicated frame and record counts."""
    raw = df.count()
    out = df.dropDuplicates()
    clean = out.count()
    key_dups = clean - out.select(*key_cols).distinct().count()
    counts[name] = {"raw_rows": raw, "exact_duplicates_removed": raw - clean,
                    "rows_sharing_natural_key_after_dedupe": key_dups, "silver_rows": clean}
    return out


# ---------------------------------------------------------------- FSDS sub
sub_raw = spark.read.parquet(raw_path("fsds_sub"))
sub = sub_raw.select(
    F.trim("adsh").alias("adsh"),
    norm_cik(F.col("cik")).alias("cik"),
    F.col("cik").cast("bigint").alias("cik_int"),
    F.trim("name").alias("name"),
    norm_name(F.col("name")).alias("name_normalized"),
    F.col("sic").cast("int").alias("sic"),
    blank_to_null(F.col("countryba")).alias("country_ba"),
    blank_to_null(F.col("stprba")).alias("state_ba"),
    blank_to_null(F.col("cityba")).alias("city_ba"),
    blank_to_null(F.col("countryinc")).alias("country_inc"),
    blank_to_null(F.col("stprinc")).alias("state_inc"),
    F.lpad(blank_to_null(F.col("ein")), 9, "0").alias("ein"),
    blank_to_null(F.col("former")).alias("former_name"),
    d8("changed").alias("name_changed_date"),
    blank_to_null(F.col("afs")).alias("filer_status"),
    flag("wksi").alias("wksi"),
    F.lpad(blank_to_null(F.col("fye")), 4, "0").alias("fiscal_year_end_mmdd"),
    F.upper(F.trim("form")).alias("form"),
    d8("period").alias("period"),
    F.col("fy").cast("int").alias("fy"),
    F.upper(F.trim("fp")).alias("fp"),
    d8("filed").alias("filed"),
    F.to_timestamp("accepted", "yyyy-MM-dd HH:mm:ss.S").alias("accepted"),
    flag("prevrpt").alias("prevrpt"),
    flag("detail").alias("detail"),
    blank_to_null(F.col("instance")).alias("instance"),
    F.col("nciks").cast("int").alias("nciks"),
    blank_to_null(F.col("aciks")).alias("aciks_raw"),
)
sub = dedupe(sub, ["adsh"], "fsds_sub")
write_iceberg(sub.drop("aciks_raw"), "silver.fsds_sub")

# aciks is a space-separated array of co-registrant CIKs -> child table
aciks = (sub.where(F.col("aciks_raw").isNotNull())
         .select("adsh", F.explode(F.split("aciks_raw", r"\s+")).alias("c"))
         .select("adsh", norm_cik(F.col("c")).alias("co_registrant_cik"))
         .where(F.col("co_registrant_cik").isNotNull()).dropDuplicates())
write_iceberg(aciks, "silver.fsds_sub_co_registrants")
counts["fsds_sub_co_registrants"] = {"silver_rows": aciks.count()}

# ---------------------------------------------------------------- FSDS num
num = spark.read.parquet(raw_path("fsds_num")).select(
    F.trim("adsh").alias("adsh"),
    F.trim("tag").alias("tag"),
    F.trim("version").alias("version"),
    d8("ddate").alias("ddate"),
    F.col("qtrs").cast("int").alias("qtrs"),
    F.trim("uom").alias("uom"),
    blank_to_null(F.col("segments")).alias("segments"),
    blank_to_null(F.col("coreg")).alias("coreg"),
    F.col("value").cast("decimal(28,4)").alias("value"),
    blank_to_null(F.col("footnote")).alias("footnote"),
)
num = dedupe(num, ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg"], "fsds_num")
write_iceberg(num.repartition(8), "silver.fsds_num")

# ---------------------------------------------------------------- FSDS tag
tag = spark.read.parquet(raw_path("fsds_tag")).select(
    F.trim("tag").alias("tag"), F.trim("version").alias("version"),
    flag("custom").alias("custom"), flag("abstract").alias("abstract"),
    blank_to_null(F.col("datatype")).alias("datatype"), blank_to_null(F.col("iord")).alias("iord"),
    blank_to_null(F.col("crdr")).alias("crdr"), F.trim("tlabel").alias("tlabel"),
    F.col("doc").alias("doc"),
)
tag = dedupe(tag, ["tag", "version"], "fsds_tag")
write_iceberg(tag, "silver.fsds_tag")

# ---------------------------------------------------------------- FSDS pre
pre = spark.read.parquet(raw_path("fsds_pre")).select(
    F.trim("adsh").alias("adsh"), F.col("report").cast("int").alias("report"),
    F.col("line").cast("int").alias("line"), F.upper(F.trim("stmt")).alias("stmt"),
    flag("inpth").alias("inpth"), F.trim("rfile").alias("rfile"),
    F.trim("tag").alias("tag"), F.trim("version").alias("version"),
    F.trim("plabel").alias("plabel"), flag("negating").alias("negating"),
)
pre = dedupe(pre, ["adsh", "report", "line"], "fsds_pre")
write_iceberg(pre, "silver.fsds_pre")

# ---------------------------------------------------------------- S&P 500
sp = spark.read.parquet(raw_path("sp500_constituents"))
sp = sp.select(
    F.upper(F.trim("Symbol")).alias("ticker"),
    F.trim("Security").alias("security"),
    norm_name(F.col("Security")).alias("security_normalized"),
    F.trim("`GICS Sector`").alias("gics_sector"),
    F.trim("`GICS Sub-Industry`").alias("gics_sub_industry"),
    F.trim("`Headquarters Location`").alias("headquarters"),
    F.to_date(F.trim("`Date added`"), "yyyy-MM-dd").alias("date_added"),
    norm_cik(F.col("CIK")).alias("cik"),
    F.trim("Founded").alias("founded"),
)
sp = dedupe(sp, ["ticker"], "sp500_constituents")
# Several share classes of one company (GOOGL/GOOG, FOXA/FOX, NWSA/NWS) share a CIK.
# Keep every ticker but flag one primary listing per CIK so CIK joins are 1:1.
w = Window.partitionBy("cik").orderBy("ticker")
sp = (sp.withColumn("listings_for_cik", F.count("*").over(Window.partitionBy("cik")))
        .withColumn("is_primary_listing", F.row_number().over(w) == 1))
write_iceberg(sp, "silver.sp500_constituents")
counts["sp500_constituents"]["tickers_flagged_secondary_share_class"] = sp.where(~F.col("is_primary_listing")).count()
counts["sp500_constituents"]["distinct_ciks"] = sp.select("cik").distinct().count()

# ---------------------------------------------------------------- companyfacts (nested JSON)
# Documents are large (up to ~8 MB each), so nothing here is cached: each pass
# parses the raw lines and streams the exploded rows straight into Iceberg.
fact_schema = ArrayType(StructType([
    StructField("start", StringType()), StructField("end", StringType()),
    StructField("val", StringType()), StructField("accn", StringType()),
    StructField("fy", LongType()), StructField("fp", StringType()),
    StructField("form", StringType()), StructField("filed", StringType()),
    StructField("frame", StringType()),
]))
concept_schema = StructType([
    StructField("label", StringType()), StructField("description", StringType()),
    StructField("units", MapType(StringType(), fact_schema)),
])
doc_schema = StructType([
    StructField("_id", StringType()), StructField("cik", LongType()),
    StructField("entityName", StringType()),
    # taxonomy -> concept -> {label, description, units: unit -> [facts]}
    StructField("facts", MapType(StringType(), MapType(StringType(), concept_schema))),
])
raw_docs = spark.read.text(raw_path("companyfacts"))
counts["companyfacts_documents"] = {"raw_documents": raw_docs.count()}

# Top-level scalar fields -> one row per company (cheap: no need to parse `facts`).
company = raw_docs.select(
    norm_cik(F.get_json_object("value", "$.cik")).alias("cik"),
    F.trim(F.get_json_object("value", "$.entityName")).alias("entity_name"),
)
company = company.withColumn("entity_name_normalized", norm_name(F.col("entity_name")))
company = dedupe(company, ["cik"], "companyfacts_company")
write_iceberg(company, "silver.companyfacts_company")


def concepts():
    docs = raw_docs.select(F.from_json("value", doc_schema).alias("d")).select("d.cik", "d.facts")
    return (docs.select(norm_cik(F.col("cik")).alias("cik"), F.explode("facts").alias("taxonomy", "concepts"))
                .select("cik", "taxonomy", F.explode("concepts").alias("concept", "c")))


# Concept dictionary child table (label/description repeat in every company document).
concept_dim = (concepts().select("taxonomy", "concept", F.col("c.label").alias("label"),
                                 F.col("c.description").alias("description"))
               .groupBy("taxonomy", "concept").agg(F.first("label", True).alias("label"),
                                                   F.first("description", True).alias("description")))
write_iceberg(concept_dim, "silver.companyfacts_concept")
counts["companyfacts_concept"] = {"silver_rows": spark.table("silver.companyfacts_concept").count()}

# Facts child table: explode units -> array of facts.
facts = (concepts().select("cik", "taxonomy", "concept", F.explode("c.units").alias("unit", "arr"))
         .select("cik", "taxonomy", "concept", "unit", F.explode("arr").alias("f"))
         .select("cik", "taxonomy", "concept", "unit",
                 F.to_date("f.start").alias("start_date"), F.to_date("f.end").alias("end_date"),
                 F.col("f.val").cast("decimal(38,6)").alias("val"),
                 F.trim("f.accn").alias("accn"), F.col("f.fy").cast("int").alias("fy"),
                 F.upper(F.trim("f.fp")).alias("fp"), F.upper(F.trim("f.form")).alias("form"),
                 F.to_date("f.filed").alias("filed"), blank_to_null(F.col("f.frame")).alias("frame")))
# Stage the exploded rows once so the duplicate checks do not re-parse the JSON.
write_iceberg(facts, "silver.companyfacts_fact_exploded_stage")
staged = spark.table("silver.companyfacts_fact_exploded_stage")
raw_rows = staged.count()
deduped = staged.dropDuplicates()
# The same period's value is re-reported in every later filing (comparatives).
# Keep them all (restatements are informative) but flag the most recently filed one.
wl = Window.partitionBy("cik", "taxonomy", "concept", "unit", "start_date", "end_date") \
           .orderBy(F.col("filed").desc(), F.col("accn").desc())
deduped = deduped.withColumn("is_latest_report", F.row_number().over(wl) == 1)
write_iceberg(deduped, "silver.companyfacts_fact")
spark.sql("DROP TABLE IF EXISTS silver.companyfacts_fact_exploded_stage")
fact_tbl = spark.table("silver.companyfacts_fact")
clean_rows = fact_tbl.count()
counts["companyfacts_fact"] = {
    "raw_rows": raw_rows, "exact_duplicates_removed": raw_rows - clean_rows, "silver_rows": clean_rows,
    "flagged_superseded_rereports": fact_tbl.where(~F.col("is_latest_report")).count(),
}

save_json("silver_counts.json", counts)
print("[silver] done:", counts)
