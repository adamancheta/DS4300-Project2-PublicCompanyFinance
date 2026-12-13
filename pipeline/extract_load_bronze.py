"""Step 3 - Extract every dataset from its source system and land it, untransformed,
in the bronze zone:  s3://lake/raw/<dataset>/<date_loaded>/

  Postgres tables  -> Parquet, every column kept as the source TEXT (no casting,
                      trimming or filtering), split into parts of 500k rows
  Mongo documents  -> gzipped JSON Lines, one original document per line

Each folder gets a _manifest.json (source system, extract time, files, row
counts, and whether they match the source). The manifest is also copied to
output/manifests/.

Safe to rerun: the <date_loaded> prefix is deleted before writing, so running
twice on the same day replaces that day's files instead of duplicating them.
"""
import gzip
import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from bson.decimal128 import Decimal128
from pymongo import MongoClient

BUCKET = os.environ.get("LAKE_BUCKET", "lake")
OUT = Path(os.environ.get("OUTPUT_DIR", "/home/iceberg/output"))
LOAD_DATE = os.environ.get("LOAD_DATE") or datetime.now(timezone.utc).date().isoformat()
PG_TABLES = ["fsds_sub", "fsds_num", "fsds_tag", "fsds_pre", "sp500_constituents"]
CHUNK = 500_000
DOCS_PER_PART = 20

s3 = boto3.client("s3")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def clear_prefix(prefix: str) -> int:
    """Delete everything already loaded for this dataset+date (idempotency)."""
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})
            deleted += len(keys)
    return deleted


def put(key: str, body: bytes):
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)


def write_manifest(prefix: str, manifest: dict):
    put(prefix + "_manifest.json", json.dumps(manifest, indent=2).encode())
    (OUT / "manifests").mkdir(parents=True, exist_ok=True)
    (OUT / "manifests" / f"{manifest['dataset']}_{LOAD_DATE}.json").write_text(json.dumps(manifest, indent=2))


def extract_pg(conn, table: str) -> dict:
    prefix = f"raw/{table}/{LOAD_DATE}/"
    replaced = clear_prefix(prefix)
    started = now()
    with conn.cursor() as c:
        c.execute(f"SELECT count(*) FROM {table}")
        source_rows = c.fetchone()[0]
    files, total = [], 0
    # Server-side (named) cursor streams the table instead of loading it into memory.
    with conn.cursor(name=f"extract_{table}") as cur:
        cur.itersize = CHUNK
        cur.execute(f"SELECT * FROM {table}")
        cols = None
        part = 0
        while True:
            rows = cur.fetchmany(CHUNK)
            if cols is None:
                cols = [d[0] for d in cur.description]
            if not rows:
                break
            arrays = [pa.array([r[i] for r in rows], type=pa.string()) for i in range(len(cols))]
            buf = io.BytesIO()
            pq.write_table(pa.Table.from_arrays(arrays, names=cols), buf, compression="snappy")
            name = f"{table}-part-{part:04d}.parquet"
            put(prefix + name, buf.getvalue())
            files.append({"name": name, "rows": len(rows), "bytes": buf.tell()})
            total += len(rows)
            part += 1
    manifest = {
        "dataset": table, "source_system": f"PostgreSQL sec.public.{table}",
        "format": "parquet (all columns string, as stored in source)",
        "s3_prefix": f"s3://{BUCKET}/{prefix}", "date_loaded": LOAD_DATE,
        "extract_started": started, "extract_finished": now(),
        "files": files, "row_count": total, "source_row_count": source_rows,
        "counts_match": total == source_rows, "objects_replaced_from_earlier_run_today": replaced,
    }
    write_manifest(prefix, manifest)
    print(f"[bronze] {table}: {total:,} rows -> {len(files)} file(s), match={total == source_rows}")
    return manifest


def _restore_number(o):
    """Decimal128 values (integers too large for BSON int64) go back out as plain JSON numbers."""
    if isinstance(o, Decimal128):
        return int(o.to_decimal())
    raise TypeError(f"not JSON serializable: {type(o)}")


def extract_mongo(client) -> dict:
    coll = client["edgar"]["companyfacts"]
    prefix = f"raw/companyfacts/{LOAD_DATE}/"
    replaced = clear_prefix(prefix)
    started = now()
    source_docs = coll.count_documents({})
    files, total, part, buf, n_in_part = [], 0, 0, io.BytesIO(), 0
    gz = gzip.GzipFile(fileobj=buf, mode="wb")

    def flush():
        nonlocal buf, gz, part, n_in_part
        gz.close()
        name = f"companyfacts-part-{part:04d}.jsonl.gz"
        put(prefix + name, buf.getvalue())
        files.append({"name": name, "rows": n_in_part, "bytes": buf.tell()})
        part, n_in_part = part + 1, 0
        buf = io.BytesIO()
        gz = gzip.GzipFile(fileobj=buf, mode="wb")

    for doc in coll.find({}, batch_size=10).sort("_id", 1):
        gz.write(json.dumps(doc, separators=(",", ":"), default=_restore_number).encode() + b"\n")
        total += 1
        n_in_part += 1
        if n_in_part == DOCS_PER_PART:
            flush()
    if n_in_part:
        flush()
    manifest = {
        "dataset": "companyfacts", "source_system": "MongoDB edgar.companyfacts",
        "format": "gzipped JSON Lines (one source document per line)",
        "s3_prefix": f"s3://{BUCKET}/{prefix}", "date_loaded": LOAD_DATE,
        "extract_started": started, "extract_finished": now(),
        "files": files, "row_count": total, "source_row_count": source_docs,
        "counts_match": total == source_docs, "objects_replaced_from_earlier_run_today": replaced,
    }
    write_manifest(prefix, manifest)
    print(f"[bronze] companyfacts: {total} docs -> {len(files)} file(s), match={total == source_docs}")
    return manifest


def main():
    conn = psycopg2.connect()
    manifests = [extract_pg(conn, t) for t in PG_TABLES]
    conn.close()
    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://sec-mongo:27017"))
    manifests.append(extract_mongo(client))
    client.close()
    if not all(m["counts_match"] for m in manifests):
        raise SystemExit("[bronze] row counts do not match the source systems")
    (OUT / "bronze_summary.json").write_text(json.dumps(
        {m["dataset"]: {"rows": m["row_count"], "source_rows": m["source_row_count"],
                        "match": m["counts_match"], "prefix": m["s3_prefix"]} for m in manifests}, indent=2))


if __name__ == "__main__":
    main()
