"""Helpers shared by the Spark jobs."""
import json
import os
import unicodedata
from pathlib import Path

import boto3
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

BUCKET = os.environ.get("LAKE_BUCKET", "lake")
OUT = Path(os.environ.get("OUTPUT_DIR", "/home/iceberg/output"))


def spark_session(name: str) -> SparkSession:
    spark = SparkSession.builder.appName(name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def latest_load_date(dataset: str) -> str:
    """Most recent raw/<dataset>/<date_loaded>/ folder (or LOAD_DATE if set)."""
    if os.environ.get("LOAD_DATE"):
        return os.environ["LOAD_DATE"]
    s3 = boto3.client("s3")
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    dates = sorted(p["Prefix"].rstrip("/").split("/")[-1] for p in resp.get("CommonPrefixes", []))
    if not dates:
        raise SystemExit(f"no bronze data for {dataset}")
    return dates[-1]


def raw_path(dataset: str) -> str:
    return f"s3a://{BUCKET}/raw/{dataset}/{latest_load_date(dataset)}/"


def norm_cik(c: Column) -> Column:
    """CIK as a 10-character string with leading zeros restored ('320193' -> '0000320193')."""
    digits = F.regexp_replace(F.trim(c.cast("string")), r"[^0-9]", "")
    return F.when(digits == "", None).otherwise(F.lpad(digits, 10, "0"))


def _strip_accents(s):
    if s is None:
        return None
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return " ".join(s.upper().split())


strip_accents_upper = F.udf(_strip_accents, StringType())


def norm_name(c: Column) -> Column:
    """Trim, collapse whitespace, upper-case and remove diacritical marks (e.g. 'Nestlé ' -> 'NESTLE')."""
    return strip_accents_upper(c)


def blank_to_null(c: Column) -> Column:
    t = F.trim(c)
    return F.when(t == "", None).otherwise(t)


def write_iceberg(df, table: str):
    df.writeTo(table).using("iceberg").createOrReplace()


def save_json(name: str, payload: dict):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / name).write_text(json.dumps(payload, indent=2, default=str))
