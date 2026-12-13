"""Builds the final report slide deck (PDF) from the pipeline's output/ files.

    python report/build_report.py            (needs reportlab, matplotlib, pandas)
"""
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import inch
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph, Table, TableStyle

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "output"
DST = ROOT / "report" / "DS4300_Project2_Report.pdf"
FIG = ROOT / "report" / "figures"
FIG.mkdir(parents=True, exist_ok=True)

W, H = 13.333 * inch, 7.5 * inch
NAVY = colors.HexColor("#14213D")
ACCENT = colors.HexColor("#2A6FDB")
ORANGE = colors.HexColor("#E07A1F")
GREY = colors.HexColor("#5B6475")
LIGHT = colors.HexColor("#EEF2F8")

J = lambda n: json.loads((OUT / n).read_text())
baseline = J("baseline_counts.json")["counts"]
bronze = J("bronze_summary.json")
silver = J("silver_counts.json")
join = J("join_report.json")
val = J("validation.json")
ath = J("athena/athena_summary.json")
manifest = json.loads(next((OUT / "manifests").glob("fsds_num_*.json")).read_text())


def rows(name):
    with open(OUT / "athena" / f"{name}.csv", newline="") as f:
        return list(csv.reader(f))


body = ParagraphStyle("b", fontName="Helvetica", fontSize=13, leading=17, textColor=colors.HexColor("#1F2430"))
small = ParagraphStyle("s", parent=body, fontSize=10.5, leading=13.5)
cell = ParagraphStyle("c", parent=body, fontSize=9.5, leading=11.5)
cellb = ParagraphStyle("cb", parent=cell, fontName="Helvetica-Bold", textColor=colors.white)

c = canvas.Canvas(str(DST), pagesize=(W, H))
c.setTitle("DS4300 Project 2 - ELT Pipeline: Public Company Finance")
page = [0]


def slide(title, kicker=None):
    if page[0]:
        c.showPage()
    page[0] += 1
    c.setFillColor(colors.white); c.rect(0, 0, W, H, fill=1, stroke=0)
    c.setFillColor(NAVY); c.rect(0, H - 0.95 * inch, W, 0.95 * inch, fill=1, stroke=0)
    c.setFillColor(ACCENT); c.rect(0, H - 1.0 * inch, W, 0.05 * inch, fill=1, stroke=0)
    c.setFillColor(colors.white); c.setFont("Helvetica-Bold", 24)
    c.drawString(0.55 * inch, H - 0.62 * inch, title)
    if kicker:
        c.setFont("Helvetica", 12); c.setFillColor(colors.HexColor("#AFC3E6"))
        c.drawRightString(W - 0.55 * inch, H - 0.6 * inch, kicker)
    c.setFillColor(GREY); c.setFont("Helvetica", 9)
    c.drawString(0.55 * inch, 0.3 * inch, "DS4300 Project 2 · Public Company Finance ELT")
    c.drawRightString(W - 0.55 * inch, 0.3 * inch, str(page[0]))


import re
AMP = re.compile(r"&(?!amp;|lt;|gt;|#\d+;)")
esc = lambda t: AMP.sub("&amp;", str(t))


def para(text, x, y, w, style=body):
    p = Paragraph(esc(text), style)
    _, h = p.wrap(w, H)
    p.drawOn(c, x, y - h)
    return y - h


def bullets(items, x, y, w, style=body, gap=6):
    for it in items:
        p = Paragraph(esc(it), style, bulletText="•")
        style.leftIndent = 14; style.bulletIndent = 0
        _, h = p.wrap(w, H)
        p.drawOn(c, x, y - h)
        y -= h + gap
    return y


def table(data, x, y, widths, font=9.5, header=True, zebra=True):
    st = ParagraphStyle("t", parent=cell, fontSize=font, leading=font + 2)
    stb = ParagraphStyle("tb", parent=st, fontName="Helvetica-Bold", textColor=colors.white)
    d = [[Paragraph(esc(v), stb if (header and i == 0) else st) for v in r] for i, r in enumerate(data)]
    t = Table(d, colWidths=widths)
    style = [("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
             ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
             ("LINEBELOW", (0, -1), (-1, -1), 0.6, NAVY)]
    if header:
        style.append(("BACKGROUND", (0, 0), (-1, 0), NAVY))
    if zebra:
        for i in range(1 if header else 0, len(d)):
            if i % 2 == 0:
                style.append(("BACKGROUND", (0, i), (-1, i), LIGHT))
    t.setStyle(TableStyle(style))
    _, h = t.wrap(0, 0)
    t.drawOn(c, x, y - h)
    return y - h


def box(x, y, w, h, title, lines, color=ACCENT):
    c.setFillColor(LIGHT); c.setStrokeColor(color); c.setLineWidth(1.2)
    c.roundRect(x, y - h, w, h, 8, fill=1, stroke=1)
    c.setFillColor(color); c.setFont("Helvetica-Bold", 12.5)
    c.drawString(x + 10, y - 20, title)
    yy = y - 28
    for ln in lines:
        yy = para(ln, x + 10, yy, w - 20, small) - 2


def arrow(x1, y1, x2, y2):
    c.setStrokeColor(GREY); c.setFillColor(GREY); c.setLineWidth(1.5)
    c.line(x1, y1, x2, y2)
    import math
    a = math.atan2(y2 - y1, x2 - x1)
    p = c.beginPath(); p.moveTo(x2, y2)
    p.lineTo(x2 - 9 * math.cos(a - 0.4), y2 - 9 * math.sin(a - 0.4))
    p.lineTo(x2 - 9 * math.cos(a + 0.4), y2 - 9 * math.sin(a + 0.4)); p.close()
    c.drawPath(p, fill=1, stroke=0)


fmt = lambda n: f"{n:,}"
pct = lambda v: f"{float(v) * 100:.1f}%"

# ------------------------------------------------------------ charts
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                     "axes.spines.right": False})
sec = rows("bq1_sector_growth_vs_margin")
hdr, data = sec[0], sec[1:]
ix = {k: i for i, k in enumerate(hdr)}
names = [r[ix["gics_sector"]] for r in data][::-1]
g = [float(r[ix["median_revenue_cagr_3y"]]) * 100 for r in data][::-1]
m = [float(r[ix["median_net_margin"]]) * 100 for r in data][::-1]
fig, axes = plt.subplots(1, 2, figsize=(9.6, 4.6), sharey=True)
axes[0].barh(names, g, color=["#C0392B" if v < 0 else "#2A6FDB" for v in g])
axes[0].set_title("Median 3-yr revenue CAGR (%)", fontsize=11, loc="left")
axes[0].axvline(0, color="#555", lw=0.8)
axes[0].set_xlim(min(g) - 3, max(g) + 2.5)
axes[1].set_xlim(0, max(m) + 4)
axes[1].barh(names, m, color="#E07A1F")
axes[1].set_title("Median net margin, latest 10-K (%)", fontsize=11, loc="left")
for ax, vals in ((axes[0], g), (axes[1], m)):
    for y, v in enumerate(vals):
        ax.text(v + (0.3 if v >= 0 else -0.3), y, f"{v:.1f}", va="center", ha="left" if v >= 0 else "right", fontsize=8.5)
    ax.tick_params(axis="y", length=0)
fig.tight_layout(); fig.savefig(FIG / "bq1_sectors.png", dpi=200); plt.close(fig)

q = rows("bq1_growth_quartile_margin")
qi = {k: i for i, k in enumerate(q[0])}
fig, ax = plt.subplots(figsize=(4.6, 3.6))
labels = [f"Q{r[qi['growth_quartile']]}\n{float(r[qi['min_cagr']])*100:.0f}..{float(r[qi['max_cagr']])*100:.0f}%" for r in q[1:]]
vals = [float(r[qi["aggregate_net_margin"]]) * 100 for r in q[1:]]
ax.bar(labels, vals, color=["#9DB7E8", "#6E95DF", "#2A6FDB", "#14213D"])
for i, v in enumerate(vals):
    ax.text(i, v + 0.3, f"{v:.1f}%", ha="center", fontsize=9)
ax.set_title("Aggregate net margin by revenue-growth quartile", fontsize=10.5, loc="left")
ax.set_ylabel("net income ÷ revenue (%)")
fig.tight_layout(); fig.savefig(FIG / "bq1_quartiles.png", dpi=200); plt.close(fig)

lv = rows("bq2_sector_leverage_change")
li = {k: i for i, k in enumerate(lv[0])}
ln = [r[li["gics_sector"]] for r in lv[1:]][::-1]
lc = [float(r[li["median_leverage_change_5y"]]) * 100 for r in lv[1:]][::-1]
fig, ax = plt.subplots(figsize=(6.4, 4.6))
ax.barh(ln, lc, color=["#C0392B" if v > 0 else "#2E8B57" for v in lc])
ax.axvline(0, color="#555", lw=0.8)
ax.set_xlim(min(lc) - 2.2, max(lc) + 1.5)
for y, v in enumerate(lc):
    ax.text(v + (0.15 if v >= 0 else -0.15), y, f"{v:+.1f}", va="center", ha="left" if v >= 0 else "right", fontsize=8.5)
ax.set_title("Median change in liabilities ÷ assets, 5 yrs (pp)", fontsize=10.5, loc="left")
ax.tick_params(axis="y", length=0)
fig.tight_layout(); fig.savefig(FIG / "bq2_sectors.png", dpi=200); plt.close(fig)

# ------------------------------------------------------------ 1 title
page[0] = 1
c.setFillColor(NAVY); c.rect(0, 0, W, H, fill=1, stroke=0)
c.setFillColor(ACCENT); c.rect(0.8 * inch, 3.6 * inch, 1.2 * inch, 0.07 * inch, fill=1, stroke=0)
c.setFillColor(colors.white); c.setFont("Helvetica-Bold", 40)
c.drawString(0.8 * inch, 4.6 * inch, "ELT Time: Public Company Finance")
c.setFont("Helvetica", 20); c.setFillColor(colors.HexColor("#C9D6EE"))
c.drawString(0.8 * inch, 4.0 * inch, "SEC Financial Statements + EDGAR companyfacts + S&P 500 constituents")
c.setFont("Helvetica", 15)
c.drawString(0.8 * inch, 3.0 * inch, "DS 4300 · Project 2 · Fall 2026")
c.drawString(0.8 * inch, 2.6 * inch, "Adam Ancheta")
c.setFont("Helvetica", 12); c.setFillColor(colors.HexColor("#8FA6CF"))
c.drawString(0.8 * inch, 1.2 * inch, "PostgreSQL · MongoDB · S3 · Spark · Apache Iceberg · Glue Data Catalog · Athena  (AWS emulated by Floci, all in Docker)")

# ------------------------------------------------------------ 2 plan
slide("Step 1 · Plan: datasets, join key, business questions", "CIK joins all three")
table([["", "Dataset", "Source", "Format", "Join key"],
       ["1", "SEC Financial Statement Data Sets, 2026 Q1", "sec.gov/files/dera/data/financial-statement-data-sets/2026q1.zip", "4 linked TSV tables (sub, num, tag, pre)", "sub.cik (adsh links sub-num-pre)"],
       ["2", "EDGAR companyfacts API", "data.sec.gov/api/xbrl/companyfacts/CIK##########.json", "1 nested JSON doc per company", "cik"],
       ["3", "<b>S&P 500 constituents</b> (third dataset)", "github.com/datasets/s-and-p-500-companies · data/constituents.csv", "CSV: ticker, GICS sector, HQ, CIK...", "<b>CIK</b> (no leading zeros) -> sub.cik, companyfacts.cik"]],
      0.55 * inch, H - 1.25 * inch, [0.3 * inch, 2.7 * inch, 4.4 * inch, 2.4 * inch, 2.4 * inch], font=10)
box(0.55 * inch, H - 3.35 * inch, 5.95 * inch, 2.15 * inch, "BQ1 · Growth vs. profitability", [
    "Which GICS sectors of the S&P 500 grew revenue fastest over the last three fiscal years, and are the fastest growers also the most profitable in their latest 10-K?",
    "<i>S&P list:</i> universe + sector · <i>FSDS:</i> latest revenue & net income · <i>companyfacts:</i> revenue 3 yrs earlier"])
box(6.75 * inch, H - 3.35 * inch, 6.0 * inch, 2.15 * inch, "BQ2 · Leverage", [
    "Which sectors and companies became more leveraged: total liabilities / total assets in the latest 10-K versus five years earlier?",
    "<i>S&P list:</i> universe + sector · <i>FSDS:</i> latest balance sheet · <i>companyfacts:</i> balance sheet 5 yrs earlier"], ORANGE)
para("<b>Plan:</b> source systems in Docker (PostgreSQL for relational TSV/CSV, MongoDB for JSON documents) -> repeatable Python "
     "extract to <font face='Courier'>s3://lake/raw/&lt;dataset&gt;/&lt;date&gt;/</font> -> Spark cleaning into silver Iceberg tables -> Spark "
     "integration into gold Iceberg tables -> validation -> Glue catalog + Athena saved queries. One <font face='Courier'>docker compose up</font> runs everything.",
     0.55 * inch, H - 5.75 * inch, 12.2 * inch, small)

# ------------------------------------------------------------ 3 architecture
slide("Pipeline architecture", "medallion: bronze -> silver -> gold")
bx = [(0.5, "Sources", ["SEC FSDS zip", "EDGAR API", "S&P 500 CSV"], GREY),
      (2.85, "Source systems", ["PostgreSQL sec: fsds_sub/num/tag/pre, sp500_constituents", "MongoDB edgar.companyfacts"], NAVY),
      (5.35, "Bronze (S3)", ["s3://lake/raw/&lt;dataset&gt;/&lt;date&gt;/", "Parquet (strings) / JSONL.gz", "_manifest.json per load"], colors.HexColor("#9C6B30")),
      (7.85, "Silver (Iceberg)", ["typed, flattened, exploded", "CIK padded to 10 digits", "duplicates removed / flagged"], colors.HexColor("#6C7A89")),
      (10.35, "Gold (Iceberg)", ["company_fundamentals", "sector_summary", "-> Glue catalog -> Athena"], colors.HexColor("#B8860B"))]
for x, t, ls, col in bx:
    box(x * inch, H - 1.6 * inch, 2.25 * inch, 2.4 * inch, t, ls, col)
for x in (2.75, 5.25, 7.75, 10.25):
    arrow(x * inch, H - 2.8 * inch, (x + 0.1) * inch, H - 2.8 * inch)
for i, (lbl, x) in enumerate([("fetch_sources.py + load_sources.py", 1.7), ("extract_load_bronze.py", 4.4),
                              ("clean_silver.py (Spark)", 6.9), ("integrate_gold.py (Spark)", 9.4)]):
    c.setFont("Helvetica-Oblique", 9.5); c.setFillColor(GREY)
    c.drawCentredString((x + 1.05) * inch, H - 4.3 * inch, lbl)
bullets([
    "<b>docker-compose.yaml</b>: floci (S3, Glue, Athena) · sec-postgres · sec-mongo · spark-iceberg. The Spark container runs "
    "<font face='Courier'>init/01-bootstrap-lake.sh</font> then <font face='Courier'>pipeline/run_pipeline.sh</font> (7 steps), then stays up as JupyterLab.",
    "Downloads are cached in <font face='Courier'>./data</font> (git-ignored), so reruns never re-hit SEC; companyfacts is fetched only for the 500 index CIKs at about 4 requests/s.",
    "Every step writes its documentation to <font face='Courier'>./output</font>: baseline counts, manifests, silver counts, join report, validation, trace, Athena results.",
], 0.55 * inch, H - 4.6 * inch, 12.2 * inch, small)

# ------------------------------------------------------------ 4 sources
slide("Step 2 · Source systems and baseline counts")
table([["Dataset", "System", "Why this system", "Baseline"],
       ["FSDS sub / num / tag / pre", "PostgreSQL", "Relational: fixed-column tables linked by keys (adsh, tag+version); bulk COPY; SQL joins", "6,169 / 3,690,955 / 91,794 / 733,134 rows"],
       ["S&P 500 constituents", "PostgreSQL", "Small flat table whose job is to be joined on CIK; lives next to FSDS", "503 rows (500 CIKs)"],
       ["EDGAR companyfacts", "MongoDB", "Deeply nested documents (taxonomy -> concept -> unit -> facts[]) with a variable set of keys; kept exactly as served. _id = CIK##########, largest doc 8 MB (< 16 MB)", "500 documents"]],
      0.55 * inch, H - 1.3 * inch, [2.4 * inch, 1.3 * inch, 5.9 * inch, 2.6 * inch], font=10.5)
bullets([
    "Source tables store values <b>as published</b> (TEXT columns, original JSON). Typing is a silver concern.",
    "Loading is idempotent: a table whose count already equals its file is skipped; otherwise it is dropped and reloaded.",
    "Quirk 1: two num.txt rows hold a quoted value with an embedded tab (<font face='Courier'>\"InvestmentIdentifier=Unfunded equity&lt;TAB&gt;securities;\"</font>), so FSDS is loaded as quoted CSV.",
    "Quirk 2: some XBRL integers exceed BSON's 64-bit limit; they are stored exactly as Decimal128 and written back as plain numbers on extract.",
    "Counts are recorded in <font face='Courier'>output/baseline_counts.json</font> and checked again in Steps 3 and 6.",
], 0.55 * inch, H - 3.2 * inch, 12.2 * inch, body)

# ------------------------------------------------------------ 5 bronze
slide("Step 3 · Extract and load to bronze", "s3://lake/raw/<dataset>/<date_loaded>/")
t = [["Dataset", "Source", "Format in S3", "Files", "Rows extracted", "Source rows", "Match"]]
for ds, b in bronze.items():
    mf = json.loads(next((OUT / "manifests").glob(f"{ds}_*.json")).read_text())
    t.append([ds, mf["source_system"], "Parquet" if "parquet" in mf["format"] else "JSONL.gz", len(mf["files"]),
              fmt(b["rows"]), fmt(b["source_rows"]), "yes" if b["match"] else "NO"])
y = table(t, 0.55 * inch, H - 1.3 * inch, [1.9 * inch, 2.9 * inch, 1.2 * inch, 0.7 * inch, 1.5 * inch, 1.4 * inch, 0.8 * inch], font=10)
bullets([
    "Python (psycopg2 server-side cursor, pymongo) copies each dataset with <b>no transformation</b>: Postgres -> Parquet with all-string columns in 500k-row parts; Mongo -> one original document per JSONL line, 20 per gz file.",
    "<b>Manifest</b> (<font face='Courier'>_manifest.json</font> in every folder, copied to output/manifests): source system, extract start/finish, file names, per-file rows, total vs source rows.",
    "<b>Same-day rerun safety:</b> the &lt;date&gt; prefix is deleted before writing, so a second run replaces rather than duplicates. "
    "Tested: rerun reported <i>objects_replaced_from_earlier_run_today: 11</i> and still 500 docs.",
    "The step fails if any count differs from the source system.",
], 0.55 * inch, y - 0.25 * inch, 7.3 * inch, small)
mf_lines = json.dumps({k: manifest[k] for k in ["dataset", "source_system", "s3_prefix", "extract_started", "extract_finished", "row_count", "source_row_count", "counts_match"]}, indent=1)
mf_lines += "\n files: " + ", ".join(f["name"].replace("fsds_num-", "") for f in manifest["files"][:3]) + ", ..."
c.setFillColor(colors.HexColor("#1E2533")); c.roundRect(8.1 * inch, 0.6 * inch, 4.7 * inch, y - 0.85 * inch, 6, fill=1, stroke=0)
c.setFillColor(colors.HexColor("#D6E2F5")); c.setFont("Courier", 8.2)
yy = y - 0.5 * inch
for ln in mf_lines.split("\n"):
    c.drawString(8.25 * inch, yy, ln[:78]); yy -= 11

# ------------------------------------------------------------ 6 silver
slide("Step 4 · Cleaning into silver Iceberg tables")
sc = silver
t = [["Silver table", "One row =", "Rows", "Cleaning highlights"],
     ["fsds_sub", "filing (adsh)", fmt(sc["fsds_sub"]["silver_rows"]), "yyyyMMdd -> DATE, flags -> BOOLEAN, sic INT, fye padded to MMDD, EIN to 9 digits"],
     ["fsds_sub_co_registrants", "filing x co-registrant", fmt(sc["fsds_sub_co_registrants"]["silver_rows"]), "space-separated aciks array exploded into a child table"],
     ["fsds_num", "numeric fact", fmt(sc["fsds_num"]["silver_rows"]), "value DECIMAL(28,4), ddate DATE, qtrs INT; 1 exact duplicate removed"],
     ["fsds_tag / fsds_pre", "tag+version / pres. line", f"{fmt(sc['fsds_tag']['silver_rows'])} / {fmt(sc['fsds_pre']['silver_rows'])}", "typed flags and ints"],
     ["sp500_constituents", "ticker", fmt(sc["sp500_constituents"]["silver_rows"]), "date_added DATE; 3 secondary share classes flagged (is_primary_listing)"],
     ["companyfacts_company", "company", fmt(sc["companyfacts_company"]["silver_rows"]), "top-level JSON fields flattened"],
     ["companyfacts_concept", "taxonomy x concept", fmt(sc["companyfacts_concept"]["silver_rows"]), "label/description dictionary (child table)"],
     ["companyfacts_fact", "reported fact", fmt(sc["companyfacts_fact"]["silver_rows"]), "maps exploded: facts -> taxonomy -> concept -> units -> [fact]; val DECIMAL(38,6)"]]
y = table(t, 0.55 * inch, H - 1.3 * inch, [2.2 * inch, 2.0 * inch, 1.2 * inch, 6.8 * inch], font=10)
box(0.55 * inch, y - 0.25 * inch, 6.0 * inch, 1.75 * inch, "Join-key normalization", [
    "<b>CIK</b>: trim, strip non-digits, <b>restore leading zeros</b> to 10 chars everywhere (S&P '66740' -> '0000066740').",
    "<b>Names</b>: trim, collapse spaces, upper-case, <b>remove diacritics</b> (NFKD). <b>Tickers</b>: trim + upper-case."])
box(6.75 * inch, y - 0.25 * inch, 6.0 * inch, 1.75 * inch, "Duplicates (output/silver_counts.json)", [
    f"fsds_num: {sc['fsds_num']['exact_duplicates_removed']} exact duplicate <b>removed</b>; {sc['fsds_num']['rows_sharing_natural_key_after_dedupe']} rows share a key but differ by footnote (kept).",
    f"S&P: {sc['sp500_constituents']['tickers_flagged_secondary_share_class']} tickers share a CIK (GOOG, FOX, NWS): <b>flagged</b>, so CIK joins stay 1:1.",
    f"companyfacts: 0 exact duplicates; {fmt(sc['companyfacts_fact']['flagged_superseded_rereports'])} re-reported comparatives <b>flagged</b> (is_latest_report)."], ORANGE)

# ------------------------------------------------------------ 7 integration
slide("Step 5 · Integration on the normalized CIK")
j = join
t = [["Join", "Matched", "Unmatched", "Hypothesized reason"],
     ["S&P 500 CIKs -> any FSDS 2026q1 filing", fmt(j["sp500_matched_any_fsds_filing"]), fmt(j["sp500_without_any_fsds_filing"]),
      "No filing in Jan-Mar 2026: new registrants/spin-offs (FedEx Freight, Honeywell Aerospace, Vylor), XOM listed under a new CIK, NKE's 10-Q fell outside the quarter"],
     ["S&P 500 CIKs -> FSDS <b>10-K</b>", fmt(j["sp500_matched_fsds_10k"]), fmt(j["sp500_without_fsds_10k"]),
      "Non-December fiscal years file a 10-Q in Q1: " + ", ".join(f"{k} {v}" for k, v in list(j["sp500_without_10k_by_fiscal_year_end"].items())[:6]) + " ..."],
     ["FSDS filers -> S&P 500", fmt(j["fsds_distinct_filer_ciks"] - j["fsds_filers_not_in_sp500"]), fmt(j["fsds_filers_not_in_sp500"]),
      "Expected: FSDS covers every SEC filer, only 500 are index members"],
     ["S&P 500 <-> companyfacts", fmt(j["sp500_matched_companyfacts"]), fmt(j["sp500_without_companyfacts"]), "companyfacts was fetched for exactly these CIKs"],
     ["Gold -> revenue 3 yrs earlier", fmt(j["gold_measure_non_null_counts"]["revenue_cagr_3y"]),
      fmt(j["gold_company_fundamentals_rows"] - j["gold_measure_non_null_counts"]["revenue_cagr_3y"]),
      "Spin-offs / IPOs without 3 yrs of 10-Ks (GEV, SOLV, VLTO, RDDT), or banks/utilities using company-specific revenue tags"]]
y = table(t, 0.55 * inch, H - 1.3 * inch, [2.9 * inch, 0.9 * inch, 1.0 * inch, 7.4 * inch], font=10)
bullets([
    "Latest 10-K per CIK from fsds_sub; values from fsds_num for that adsh: consolidated (no segments/co-registrant), USD, ddate = period, qtrs 4 (flows) or 0 (balances). Tag priority handles reporting variety (Revenues -> RevenueFromContractWithCustomer... ; Liabilities else L&SE - equity).",
    "History from companyfacts_fact (us-gaap, USD, 10-K forms): the period ending exactly 3 yrs (revenue) / 5 yrs (assets, liabilities) earlier +/- 20 days, same tag preferred, latest-filed (restated) value.",
], 0.55 * inch, y - 0.2 * inch, 12.2 * inch, small)

# ------------------------------------------------------------ 8 gold
slide("Step 5 · Curated gold tables")
box(0.55 * inch, H - 1.3 * inch, 6.0 * inch, 3.3 * inch, "gold.company_fundamentals", [
    f"<b>One row = one S&P 500 company (CIK, primary ticker) that filed a 10-K in 2026 Q1.</b> {fmt(j['gold_company_fundamentals_rows'])} rows.",
    "Keys: cik, ticker, fsds_adsh · gics_sector, sic, fiscal_year, period_end",
    "From FSDS (latest 10-K): revenue (+tag), net_income, total_assets, total_liabilities (+source), stockholders_equity",
    "From companyfacts: revenue_3y_prior, total_assets_5y_prior, total_liabilities_5y_prior (+period ends)",
    "Derived: net_margin, revenue_cagr_3y = (rev / rev_3y)^(1/3) - 1, leverage = liabilities / assets, leverage_5y_prior, leverage_change_5y",
    "Coverage: " + ", ".join(f"{k} {v}" for k, v in j["gold_measure_non_null_counts"].items() if k in ("revenue", "revenue_cagr_3y", "leverage_change_5y"))])
box(6.75 * inch, H - 1.3 * inch, 6.0 * inch, 3.3 * inch, "gold.sector_summary", [
    f"<b>One row = one GICS sector.</b> {j['gold_sector_summary_rows']} rows.",
    "n_companies, n_with_revenue_growth, median_revenue_cagr_3y + growth_rank",
    "median_net_margin + margin_rank, aggregate_net_margin (sum NI / sum revenue), total_revenue_usd_bn",
    "n_with_leverage_change, median_leverage, median_leverage_5y_prior, median_leverage_change_5y, share_more_leveraged",
    "Both tables are Iceberg (Parquet on s3://warehouse) registered in the Glue database <i>gold</i> by Spark's Glue Iceberg REST catalog."], ORANGE)

# ------------------------------------------------------------ 9 validation
slide("Step 6 · Validation: counts and keys")
vc = val["counts"]
t = [["Dataset", "Source", "Bronze", "Silver", "Gold / note"]]
for ds in ["fsds_sub", "fsds_num", "fsds_tag", "fsds_pre", "sp500_constituents", "companyfacts"]:
    e = vc[ds]
    sil = " · ".join(f"{k.split('.')[-1]} {fmt(v)}" for k, v in e["silver"].items())
    note = {"fsds_num": "1 exact duplicate removed", "sp500_constituents": f"-> {fmt(vc['gold']['gold.company_fundamentals'])} gold companies (95 no 10-K)",
            "companyfacts": "docs exploded into child tables", "fsds_sub": "-> 405 10-Ks used in gold"}.get(ds, "")
    t.append([ds, fmt(e["source"]), fmt(e["bronze_files_reread"]), sil, note])
t.append(["gold.sector_summary", "", "", "", f"{vc['gold']['gold.sector_summary']} sectors"])
y = table(t, 0.55 * inch, H - 1.3 * inch, [2.0 * inch, 1.2 * inch, 1.2 * inch, 4.8 * inch, 3.0 * inch], font=9.5)
k = [["Key check", "Rows", "Nulls", "Distinct", "Unique?", "Pass"]]
for kc in val["key_checks"]:
    k.append([f"{kc['table']}.{','.join(kc['key'])}", fmt(kc["rows"]), kc["null_keys"], fmt(kc["distinct_keys"]),
              "expected" if kc["unique_expected"] else "n/a", "PASS" if kc["passed"] else "FAIL"])
table(k, 0.55 * inch, y - 0.2 * inch, [4.2 * inch, 1.0 * inch, 0.8 * inch, 1.0 * inch, 1.0 * inch, 0.8 * inch], font=9)
para("Bronze counts equal the source baseline for every dataset (re-read from S3, not just the manifest). Silver equals bronze except "
     "documented duplicate removal. The pipeline <b>fails</b> on any count mismatch or key violation. Everything, including source "
     "bootstrapping, runs inside <font face='Courier'>docker compose up</font>.", 9.6 * inch, y - 0.2 * inch, 3.2 * inch, small)

# ------------------------------------------------------------ 10-11 trace
for tr in val.get("trace", [])[:3]:
    pass
slide("Step 6 · By-hand trace of three records", "output/trace.md")
y = H - 1.3 * inch
for tr in val.get("trace", []):
    y = para(f"<b>{tr['ticker']}</b> (CIK {tr['cik']}, 10-K {tr['fsds_adsh']})", 0.55 * inch, y, 12 * inch, body) - 3
    y = table([["Layer", "What we checked", "Value"],
               ["PostgreSQL sp500_constituents", "CIK stored without leading zeros", tr["cik"].lstrip("0")],
               ["PostgreSQL fsds_num (10-K revenue line)", "tag value, qtrs 4, consolidated, USD", f"{float(tr['source_revenue']):,.0f}"],
               ["MongoDB companyfacts (3 yrs earlier)", "fact val for period ending 3 yrs before", f"{float(tr['source_revenue_3y_prior']):,.0f}" if tr["source_revenue_3y_prior"] else "n/a"],
               ["Bronze -> Silver", "same rows; CIK normalized", tr["cik"]],
               ["Gold company_fundamentals", "revenue / revenue_3y_prior", f"{float(tr['gold_revenue']):,.0f} / {float(tr['gold_revenue_3y_prior']):,.0f}" if tr["gold_revenue_3y_prior"] not in (None, "None") else tr["gold_revenue"]]],
              0.55 * inch, y, [3.6 * inch, 4.3 * inch, 4.3 * inch], font=8.8, zebra=False) - 8

# ------------------------------------------------------------ 12 athena
slide("Step 7 · Serving through Glue and Athena")
gt = ath["glue_tables"]
bullets([
    f"<b>Glue Data Catalog</b> (written by Spark's Glue Iceberg REST catalog): silver = {', '.join(gt['silver'])}; <b>gold = {', '.join(gt['gold'])}</b>.",
    "<b>Five Athena saved (named) queries</b> registered and executed by <font face='Courier'>pipeline/serve_athena.py</font>; results in output/athena/*.csv and results.md.",
    "Floci's Athena executes each statement in a fresh DuckDB session, so CREATE VIEW succeeds but does not persist. Saved queries are the served objects; "
    "<font face='Courier'>output/athena/views.sql</font> holds the equivalent views for real AWS.",
], 0.55 * inch, H - 1.3 * inch, 12.2 * inch, small)
t = [["Saved query", "Answers", "Rows", "QueryExecutionId"]]
for name, e in ath["queries"].items():
    t.append([name, e["description"], e["rows"], e["query_execution_id"][:18] + "..."])
table(t, 0.55 * inch, H - 3.0 * inch, [3.0 * inch, 6.2 * inch, 0.7 * inch, 2.3 * inch], font=10)

# ------------------------------------------------------------ 13 BQ1 results
slide("BQ1 · Revenue growth vs. profitability by sector", "saved query bq1_sector_growth_vs_margin")
c.drawImage(str(FIG / "bq1_sectors.png"), 0.4 * inch, 1.0 * inch, width=8.4 * inch, height=8.4 * inch * 4.6 / 9.6)
c.drawImage(str(FIG / "bq1_quartiles.png"), 8.9 * inch, 2.95 * inch, width=4.0 * inch, height=4.0 * inch * 3.6 / 4.6)
top = data[:3]
para(f"<b>Answer:</b> {top[0][0]} ({pct(top[0][ix['median_revenue_cagr_3y']])}), {top[1][0]} ({pct(top[1][ix['median_revenue_cagr_3y']])}) and "
     f"{top[2][0]} ({pct(top[2][ix['median_revenue_cagr_3y']])}) grew fastest. They are also ranked "
     f"{top[0][ix['margin_rank']]}, {top[1][ix['margin_rank']]} and {top[2][ix['margin_rank']]} on median margin. Energy and Materials shrank. "
     f"Across companies, aggregate margin climbs from {float(q[1][qi['aggregate_net_margin']])*100:.1f}% in the slowest-growth quartile "
     f"to {float(q[4][qi['aggregate_net_margin']])*100:.1f}% in the fastest: <b>yes, the growers are the profitable ones.</b>",
     8.9 * inch, 2.8 * inch, 3.95 * inch, small)

# ------------------------------------------------------------ 14 BQ1 table
slide("BQ1 · Fastest-growing S&P 500 companies (revenue ≥ $1bn)")
tg = rows("bq1_top_revenue_growers")
ti = {k: i for i, k in enumerate(tg[0])}
t = [["Ticker", "Company", "Sector", "FY", "Revenue ($bn)", "3 yrs earlier ($bn)", "3-yr CAGR", "Net margin"]]
for r in tg[1:]:
    t.append([r[ti["ticker"]], r[ti["security"]], r[ti["gics_sector"]], r[ti["fiscal_year"]], r[ti["revenue_bn"]],
              r[ti["revenue_3y_prior_bn"]], pct(r[ti["revenue_cagr_3y"]]), pct(r[ti["net_margin"]])])
y = table(t, 0.55 * inch, H - 1.25 * inch, [0.8 * inch, 2.6 * inch, 2.4 * inch, 0.6 * inch, 1.3 * inch, 1.6 * inch, 1.3 * inch, 1.4 * inch], font=9.5)
para("AI-infrastructure and platform names (NVDA, PLTR, ANET), alternative asset managers and brokers (KKR, HOOD, COIN) and post-pandemic "
     "travel recoveries (LVS, CCL) lead. Most combine growth with double-digit margins; CrowdStrike is the notable unprofitable grower.",
     0.55 * inch, y - 0.15 * inch, 12.2 * inch, small)

# ------------------------------------------------------------ 15 BQ2 results
slide("BQ2 · Who became more leveraged?", "saved queries bq2_sector_leverage_change, bq2_top_leverage_increases")
c.drawImage(str(FIG / "bq2_sectors.png"), 0.4 * inch, 1.6 * inch, width=6.2 * inch, height=6.2 * inch * 4.6 / 6.4)
tl = rows("bq2_top_leverage_increases")
tli = {k: i for i, k in enumerate(tl[0])}
t = [["Ticker", "Sector", "Lev. 5y ago", "Lev. now", "Change"]]
for r in tl[1:11]:
    t.append([r[tli["ticker"]], r[tli["gics_sector"]], f"{float(r[tli['leverage_5y_prior']]):.2f}", f"{float(r[tli['leverage']]):.2f}",
              f"{float(r[tli['leverage_change_5y']])*100:+.1f} pp"])
y = table(t, 6.9 * inch, H - 1.25 * inch, [0.8 * inch, 2.4 * inch, 0.95 * inch, 0.85 * inch, 0.9 * inch], font=9.5)
up = [r for r in lv[1:] if float(r[li["median_leverage_change_5y"]]) > 0]
para(f"<b>Answer:</b> only {len(up)} sectors became more leveraged at the median: " +
     ", ".join(f"{r[li['gics_sector']]} ({float(r[li['median_leverage_change_5y']])*100:+.1f} pp)" for r in up) +
     f". Materials, Energy and IT de-levered the most. At the company level, VRSN, BKNG, MSCI and HLT now carry liabilities above assets "
     "(negative equity from buybacks); ECHO and KKR rose with the DISH merger and insurance consolidation.",
     6.9 * inch, y - 0.15 * inch, 5.9 * inch, small)
para("Leverage = total liabilities / total assets. Change in percentage points between the latest 10-K (FSDS) and the balance sheet five years earlier (companyfacts).",
     0.55 * inch, 1.45 * inch, 6.0 * inch, ParagraphStyle("n", parent=small, fontSize=9, textColor=GREY))

# ------------------------------------------------------------ 16 conclusions
slide("Takeaways and limitations")
box(0.55 * inch, H - 1.3 * inch, 6.0 * inch, 3.4 * inch, "What we learned", [
    "<b>BQ1:</b> growth and profitability go together: IT, Financials and Real Estate lead on both; the top growth quartile earns about 2.5x the margin of the bottom quartile.",
    "<b>BQ2:</b> leverage rose only in Consumer Discretionary, Utilities and Financials; commodity sectors used the 2021-2025 cycle to pay down liabilities.",
    "Joining an index list to two SEC sources needs careful key work: CIKs arrive with and without leading zeros, share classes duplicate CIKs, and fiscal calendars decide which filings exist in a quarter."])
box(6.75 * inch, H - 1.3 * inch, 6.0 * inch, 3.4 * inch, "Limitations / next steps", [
    "One FSDS quarter: 95 non-December fiscal-year companies lack a 10-K. Loading all four 2025-26 quarters would cover the full index.",
    "16 banks/utilities use company-specific revenue tags. A wider tag map (or SEC 'frames' API) would close the gap.",
    "Floci's emulated Athena cannot persist views; on real AWS, views.sql creates them directly.",
    "Medians are robust to outliers (e.g. NVDA, negative-equity firms) but hide dispersion within sectors."], ORANGE)

# ------------------------------------------------------------ 17 how to run
slide("Appendix · Reproducing the project")
bullets([
    "<font face='Courier'>docker compose up --build</font> runs: bootstrap (S3 buckets, Glue DBs) -> fetch (cached) -> load Postgres/Mongo -> bronze -> silver -> gold -> validate -> Athena. "
    "Success marker: <font face='Courier'>output/PIPELINE_SUCCESS</font>; log: output/pipeline.log; JupyterLab on :8888.",
    "Rerun any time: <font face='Courier'>docker exec p2-spark-iceberg /home/iceberg/pipeline/run_pipeline.sh</font> (idempotent). Clean slate: <font face='Courier'>docker compose down -v</font>.",
    "Large data is not in git: <font face='Courier'>pipeline/fetch_sources.py</font> downloads it into ./data on first run (set SEC_USER_AGENT to a contact address).",
    "Documentation artifacts: output/baseline_counts.json · output/manifests/ · output/silver_counts.json · output/join_report.json · output/validation.json · output/trace.md · output/athena/.",
    "Stack: Floci nightly (S3, Glue, Athena) · PostgreSQL 16 · MongoDB 7 · Spark 3.5.2 · Iceberg 1.9.2 · PyIceberg 0.12.",
], 0.55 * inch, H - 1.3 * inch, 12.2 * inch, body, gap=10)

c.save()
print("wrote", DST)
