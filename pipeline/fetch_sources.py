"""Step 0 - Download the three public datasets into ./data (git-ignored).

Every download is cached: a file that already exists is never fetched again,
so re-running the pipeline does not re-hit SEC or GitHub ("don't spam the
sources").  SEC requires a descriptive User-Agent and allows at most 10
requests/second; we stay well below that (~4 req/s).

Datasets
  1. SEC Financial Statement Data Sets, one quarter (sub/num/tag/pre .txt)
  2. EDGAR companyfacts API, one JSON per company (S&P 500 companies only)
  3. S&P 500 constituents CSV (github.com/datasets/s-and-p-500-companies)
"""
import csv
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

DATA = Path(os.environ.get("DATA_DIR", "/home/iceberg/data"))
QUARTER = os.environ.get("FSDS_QUARTER", "2026q1")
UA = os.environ.get("SEC_USER_AGENT", "DS4300-Project2 Student Project ds4300.project@example.com")
SP500_URL = os.environ.get(
    "SP500_URL",
    "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv",
)
FSDS_URL = f"https://www.sec.gov/files/dera/data/financial-statement-data-sets/{QUARTER}.zip"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"


def get(url: str, retries: int = 4) -> bytes:
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "identity"})
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise
            wait = 2 ** attempt * 2
            print(f"[fetch] HTTP {e.code} for {url}; retry in {wait}s", flush=True)
            time.sleep(wait)
        except (urllib.error.URLError, TimeoutError) as e:
            wait = 2 ** attempt * 2
            print(f"[fetch] {e} for {url}; retry in {wait}s", flush=True)
            time.sleep(wait)
    raise RuntimeError(f"failed to download {url}")


def fetch_sp500() -> Path:
    out = DATA / "sp500" / "constituents.csv"
    if out.exists():
        print(f"[fetch] cached {out}")
        return out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(get(SP500_URL))
    print(f"[fetch] downloaded {out}")
    return out


def fetch_fsds() -> Path:
    folder = DATA / "fsds" / QUARTER
    if all((folder / f"{t}.txt").exists() for t in ("sub", "num", "tag", "pre")):
        print(f"[fetch] cached {folder}")
        return folder
    folder.mkdir(parents=True, exist_ok=True)
    zpath = DATA / "fsds" / f"{QUARTER}.zip"
    if not zpath.exists():
        print(f"[fetch] downloading {FSDS_URL}", flush=True)
        zpath.write_bytes(get(FSDS_URL))
    with zipfile.ZipFile(zpath) as z:
        z.extractall(folder)
    print(f"[fetch] extracted {zpath} -> {folder}")
    return folder


def fetch_companyfacts(sp500_csv: Path) -> Path:
    folder = DATA / "companyfacts"
    folder.mkdir(parents=True, exist_ok=True)
    with open(sp500_csv, newline="", encoding="utf-8") as f:
        ciks = sorted({int(r["CIK"]) for r in csv.DictReader(f) if r.get("CIK", "").strip()})
    todo = [c for c in ciks if not (folder / f"CIK{c:010d}.json").exists()
            and not (folder / f"CIK{c:010d}.missing").exists()]
    print(f"[fetch] companyfacts: {len(ciks)} CIKs, {len(todo)} to download", flush=True)
    for i, cik in enumerate(todo, 1):
        try:
            body = get(FACTS_URL.format(cik=cik))
            json.loads(body)  # validate before caching
            (folder / f"CIK{cik:010d}.json").write_bytes(body)
        except urllib.error.HTTPError as e:
            if e.code == 404:  # company has no XBRL facts; remember so we don't ask again
                (folder / f"CIK{cik:010d}.missing").write_text("404\n")
            else:
                raise
        if i % 50 == 0:
            print(f"[fetch]   {i}/{len(todo)}", flush=True)
        time.sleep(0.25)
    return folder


if __name__ == "__main__":
    sp = fetch_sp500()
    fetch_fsds()
    fetch_companyfacts(sp)
    print("[fetch] done")
