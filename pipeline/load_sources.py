"""Step 2 - Bootstrap the source systems from the downloaded files.

PostgreSQL (database `sec`)
  fsds_sub, fsds_num, fsds_tag, fsds_pre   SEC Financial Statement Data Sets (one quarter)
  sp500_constituents                       S&P 500 constituents CSV
MongoDB (database `edgar`)
  companyfacts                             one document per company, _id = CIK##########

Values are stored exactly as published (TEXT columns, original JSON documents):
the source system is a faithful copy, and typing happens later in Spark.

Idempotent: a table/collection whose row count already matches its file is
left alone; otherwise it is truncated and reloaded. Baseline counts are written
to output/baseline_counts.json.
"""
import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from bson.decimal128 import Decimal128
from pymongo import MongoClient

DATA = Path(os.environ.get("DATA_DIR", "/home/iceberg/data"))
OUT = Path(os.environ.get("OUTPUT_DIR", "/home/iceberg/output"))
QUARTER = os.environ.get("FSDS_QUARTER", "2026q1")
FSDS = DATA / "fsds" / QUARTER


def header(path: Path, delim: str) -> list[str]:
    with open(path, encoding="utf-8", errors="replace") as f:
        return next(csv.reader(f, delimiter=delim))


def file_rows(path: Path) -> int:
    with open(path, "rb") as f:
        return sum(1 for _ in f) - 1  # minus header


def pg_count(cur, table: str) -> int:
    cur.execute("SELECT to_regclass(%s)", (table,))
    if cur.fetchone()[0] is None:
        return -1
    cur.execute(f"SELECT count(*) FROM {table}")
    return cur.fetchone()[0]


def load_pg_table(conn, table: str, path: Path, delim: str, csv_quoting: bool) -> int:
    cols = header(path, delim)
    expected = file_rows(path)
    with conn.cursor() as cur:
        if pg_count(cur, table) == expected:
            print(f"[sources] postgres {table}: already loaded ({expected:,} rows)")
            return expected
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute(f"CREATE TABLE {table} (" + ", ".join(f'"{c}" TEXT' for c in cols) + ")")
        # FSDS files are tab-delimited with no quoting, so the quote character is
        # set to a byte that never appears (backspace) to keep '"' as data.
        quote = "" if csv_quoting else ", QUOTE E'\\b'"
        delim_sql = "\\t" if delim == "\t" else delim
        sql = (f"COPY {table} FROM STDIN WITH (FORMAT csv, HEADER true, DELIMITER E'{delim_sql}'"
               f"{quote}, NULL '', ENCODING 'UTF8')")
        t0 = time.time()
        with open(path, "rb") as f:
            cur.copy_expert(sql, f)
        conn.commit()
        n = pg_count(cur, table)
        print(f"[sources] postgres {table}: loaded {n:,} rows in {time.time()-t0:.0f}s")
        return n


def _parse_int(s: str):
    i = int(s)
    return i if -(2**63) <= i < 2**63 else Decimal128(s)


def load_mongo(client) -> int:
    coll = client["edgar"]["companyfacts"]
    files = sorted((DATA / "companyfacts").glob("CIK*.json"))
    if coll.estimated_document_count() == len(files) and len(files) > 0:
        print(f"[sources] mongo edgar.companyfacts: already loaded ({len(files)} docs)")
        return len(files)
    coll.drop()
    t0 = time.time()
    batch = []
    for p in files:
        # BSON integers are at most 64-bit; a handful of XBRL values are larger.
        # Those are stored exactly as Decimal128 (extract writes them back as plain numbers).
        doc = json.loads(p.read_bytes(), parse_int=_parse_int)
        doc["_id"] = p.stem  # CIK##########, the natural key of the API
        batch.append(doc)
        if len(batch) == 20:
            coll.insert_many(batch)
            batch = []
    if batch:
        coll.insert_many(batch)
    n = coll.count_documents({})
    print(f"[sources] mongo edgar.companyfacts: loaded {n} docs in {time.time()-t0:.0f}s")
    return n


def main():
    conn = psycopg2.connect()  # PG* environment variables
    counts = {}
    for t in ("sub", "tag", "pre", "num"):
        counts[f"fsds_{t}"] = load_pg_table(conn, f"fsds_{t}", FSDS / f"{t}.txt", "\t", csv_quoting=True)
    counts["sp500_constituents"] = load_pg_table(
        conn, "sp500_constituents", DATA / "sp500" / "constituents.csv", ",", csv_quoting=True)
    conn.close()

    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://sec-mongo:27017"))
    counts["companyfacts"] = load_mongo(client)
    client.close()

    OUT.mkdir(parents=True, exist_ok=True)
    baseline = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "fsds_quarter": QUARTER,
        "counts": {
            "fsds_sub": {"system": "postgres sec.fsds_sub", "rows": counts["fsds_sub"]},
            "fsds_num": {"system": "postgres sec.fsds_num", "rows": counts["fsds_num"]},
            "fsds_tag": {"system": "postgres sec.fsds_tag", "rows": counts["fsds_tag"]},
            "fsds_pre": {"system": "postgres sec.fsds_pre", "rows": counts["fsds_pre"]},
            "sp500_constituents": {"system": "postgres sec.sp500_constituents", "rows": counts["sp500_constituents"]},
            "companyfacts": {"system": "mongodb edgar.companyfacts", "documents": counts["companyfacts"]},
        },
    }
    (OUT / "baseline_counts.json").write_text(json.dumps(baseline, indent=2))
    print("[sources] baseline:", json.dumps(baseline["counts"]))


if __name__ == "__main__":
    main()
