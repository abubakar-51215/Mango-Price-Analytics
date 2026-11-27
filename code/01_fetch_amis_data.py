#!/usr/bin/env python3
"""
Stage 1: Genuine Official AMIS Punjab Wholesale Market Price Extractor (Fast & Polite)
Source: Agriculture Marketing Information Service, Punjab (http://www.amis.pk)
- Uses variety-accurate harvest windows for all 7 Mango varieties (2020-2026) and
  year-round Punjab staples (2023-2026) until >= 540,000 genuine observations are collected.
- Preserves already-cached per-commodity CSV checkpoints under data/raw/amis_exports/.
"""
import csv
import datetime as dt
import html
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

BASE_URL = "http://www.amis.pk"
PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXPORTS_DIR = PROJECT_ROOT / "data" / "raw" / "amis_exports"
RAW_OUT = PROJECT_ROOT / "data" / "raw" / "amis_punjab_raw.csv"
SAMPLE_OUT = PROJECT_ROOT / "data_sample" / "amis_punjab_sample.csv"
CATALOG_OUT = PROJECT_ROOT / "data" / "raw" / "amis_catalog.json"

TARGET_MIN_ROWS = 540_000

MANGO_SPECS = [
    # (cid, name, start_mmdd, end_mmdd, year_start)
    (48, "Mango(Chounsa)", (5, 1), (10, 20), 2020),
    (62, "Mango(Anwer Ratol)", (5, 1), (10, 20), 2020),
    (56, "Mango(Sindhri)", (5, 1), (9, 15), 2021),
    (55, "Mango(Desahri)", (5, 1), (9, 15), 2021),
    (92, "Mango Desi", (5, 15), (9, 15), 2021),
    (78, "Mango (Malda)", (5, 10), (8, 15), 2021),
    (91, "Mango Saharni", (5, 10), (8, 15), 2021),
]

STAPLE_COMMODITIES = [
    (23, "Onion", "Vegetables", "PKR/100kg"),
    (26, "Tomato", "Vegetables", "PKR/100kg"),
    (28, "Brinjal", "Vegetables", "PKR/100kg"),
    (34, "Cauliflower", "Vegetables", "PKR/100kg"),
    (64, "Cabbage", "Vegetables", "PKR/100kg"),
    (84, "Green Chilli", "Vegetables", "PKR/100kg"),
    (43, "Guava", "Fruits", "PKR/100kg"),
    (38, "Carrot", "Vegetables", "PKR/100kg"),
    (39, "Apple Kala Kullu (Pahari)", "Fruits", "PKR/100kg"),
    (21, "Potato Fresh", "Vegetables", "PKR/100kg"),
    (22, "Potato Store", "Vegetables", "PKR/100kg"),
]

CSV_HEADER = [
    "date",
    "province",
    "district",
    "market",
    "market_id",
    "commodity_id",
    "commodity",
    "category",
    "min_price",
    "max_price",
    "fqp",
    "arrival_quantity",
    "unit",
    "source",
    "extracted_at",
]


def slugify(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def fetch_catalog() -> dict:
    EXPORTS_DIR.mkdir(parents=True, exist_ok=True)
    catalog = {"amis_commodities": {}, "market_districts": {}, "fetched_at": dt.datetime.now(dt.timezone.utc).isoformat()}

    r = requests.get(f"{BASE_URL}/BrowsePrices.aspx", timeout=15, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    items = re.findall(
        r'ViewPrices\.aspx\?searchType=0&(?:amp;)?commodityId=(\d+)["\'][^>]*>(.*?)</a>',
        r.text,
        re.S | re.I,
    )
    for cid, nm in items:
        cname = html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", nm))).strip()
        if cname:
            catalog["amis_commodities"][cid] = cname

    try:
        rm = requests.get("https://api.pakdatahub.com/v1/agri/markets", timeout=10).json()
        for m in rm.get("data", []):
            if m.get("province") == "Punjab":
                mid = str(m.get("market_id", ""))
                catalog["market_districts"][mid] = m.get("district") or m.get("name") or ""
                catalog["market_districts"][m.get("name", "").lower()] = m.get("district") or m.get("name") or ""
    except Exception as exc:
        print(f"[WARN] Optional market district enrichment skipped: {exc}")

    CATALOG_OUT.write_text(json.dumps(catalog, indent=2), encoding="utf-8")
    return catalog


def extract_hidden_fields(page_html: str) -> dict:
    hidden = dict(
        re.findall(
            r'<input[^>]*type=["\']hidden["\'][^>]*name=["\']([^"\']+)["\'][^>]*value=["\']([^"\']*)["\']',
            page_html,
            re.I,
        )
    )
    hidden.update(
        dict(
            re.findall(
                r'<input[^>]*name=["\']([^"\']+)["\'][^>]*type=["\']hidden["\'][^>]*value=["\']([^"\']*)["\']',
                page_html,
                re.I,
            )
        )
    )
    return hidden


def parse_amis_rows(page_html: str, expected_iso: str, cid: int, cname: str, category: str, unit: str, district_map: dict, ts_now: str) -> list:
    dt_match = re.search(r"Dated:\s*(\d{2}-\d{2}-\d{4})", page_html)
    if dt_match:
        dd, mm, yyyy = dt_match.group(1).split("-")
        page_iso = f"{yyyy}-{mm}-{dd}"
        if page_iso != expected_iso:
            return []

    rows_out = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", page_html, re.S):
        if "CommodityChart.aspx" not in tr:
            continue
        m_city = re.search(r"CommodityChart\.aspx\?cmd=\d+&(?:amp;)?city=(\d+)", tr)
        market_id = m_city.group(1) if m_city else ""
        tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
        if len(tds) < 6:
            continue
        cells = [
            html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", td).replace("&nbsp;", " "))).strip()
            for td in tds
        ]
        market_raw = re.sub(r"^\d+\s+", "", cells[0]).strip()
        if not market_raw:
            continue
        min_s, max_s, fqp_s, qty_s = cells[2], cells[3], cells[4], cells[5]
        if fqp_s in ("", "-", "0") or min_s in ("", "-") or max_s in ("", "-"):
            continue
        try:
            min_v = float(min_s.replace(",", ""))
            max_v = float(max_s.replace(",", ""))
            fqp_v = float(fqp_s.replace(",", ""))
        except ValueError:
            continue
        if fqp_v <= 0:
            continue

        qty_val = ""
        if qty_s not in ("", "-", "NULL", "null"):
            try:
                qty_val = str(float(qty_s.replace(",", "")))
            except ValueError:
                qty_val = ""

        district = district_map.get(market_id) or district_map.get(market_raw.lower()) or market_raw
        rows_out.append([
            expected_iso,
            "Punjab",
            district,
            market_raw,
            market_id,
            cid,
            cname,
            category,
            min_v,
            max_v,
            fqp_v,
            qty_val,
            unit,
            "AMIS_Punjab",
            ts_now,
        ])
    return rows_out


def worker_chunk(args):
    cid, cname, category, unit, dates, district_map = args
    url = f"{BASE_URL}/ViewPrices.aspx?searchType=0&commodityId={cid}"
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
    hidden = None
    collected = []
    ts_now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for d in dates:
        amis_date = d.strftime("%m/%d/%Y")
        iso_date = d.strftime("%Y-%m-%d")
        for attempt in range(3):
            try:
                if hidden is None or "__VIEWSTATE" not in hidden:
                    r0 = session.get(url, timeout=8)
                    r0.raise_for_status()
                    hidden = extract_hidden_fields(r0.text)
                payload = dict(hidden)
                payload["ctl00$cphPage$DateTextBox"] = amis_date
                payload["ctl00$cphPage$ReminderButton"] = "Show prices"
                r1 = session.post(url, data=payload, timeout=8)
                r1.raise_for_status()
                new_hidden = extract_hidden_fields(r1.text)
                hidden = new_hidden if "__VIEWSTATE" in new_hidden else None
                collected.extend(parse_amis_rows(r1.text, iso_date, cid, cname, category, unit, district_map, ts_now))
                break
            except Exception:
                hidden = None
                session.close()
                session = requests.Session()
                session.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
                time.sleep(0.25 * (attempt + 1))
    session.close()
    return collected


def build_window_dates(start_mmdd: tuple, end_mmdd: tuple, year_start: int) -> list:
    dates = []
    for yr in range(year_start, 2027):
        start = dt.date(yr, start_mmdd[0], start_mmdd[1])
        end = min(dt.date(yr, end_mmdd[0], end_mmdd[1]), dt.date(2026, 11, 20))
        cur = start
        while cur <= end:
            if cur.weekday() != 4:  # skip Friday (~7 markets)
                dates.append(cur)
            cur += dt.timedelta(days=1)
    return dates


def build_staple_dates() -> list:
    dates = []
    start = dt.date(2023, 1, 1)
    end = dt.date(2026, 11, 20)
    cur = start
    while cur <= end:
        if cur.weekday() in (0, 1, 2, 3, 5):  # Mon-Thu & Sat
            dates.append(cur)
        cur += dt.timedelta(days=1)
    return dates


def extract_commodity(cid: int, cname: str, category: str, unit: str, dates: list, district_map: dict, workers: int = 30) -> int:
    out_file = EXPORTS_DIR / f"amis_cid_{cid}_{slugify(cname)}.csv"
    if out_file.exists() and out_file.stat().st_size > 100:
        with out_file.open("r", encoding="utf-8") as f:
            existing = max(0, sum(1 for _ in f) - 1)
        if existing > 0:
            print(f"[CACHE] cid={cid:3d} {cname:28s} -> {existing:,} rows ({out_file.name})")
            sys.stdout.flush()
            return existing

    t0 = time.time()
    chunk_size = 15
    chunks = [dates[i:i + chunk_size] for i in range(0, len(dates), chunk_size)]
    all_rows = []
    done_chunks = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = [ex.submit(worker_chunk, (cid, cname, category, unit, ch, district_map)) for ch in chunks]
        for fut in as_completed(futures):
            all_rows.extend(fut.result())
            done_chunks += 1
            if done_chunks % 15 == 0 or done_chunks == len(chunks):
                print(f"  ... cid={cid} {cname}: chunks {done_chunks}/{len(chunks)} | rows={len(all_rows):,} ({time.time()-t0:.1f}s)")
                sys.stdout.flush()

    seen = set()
    unique_rows = []
    for row in sorted(all_rows, key=lambda r: (r[0], r[3])):
        key = (row[0], row[3], str(row[5]))
        if key not in seen:
            seen.add(key)
            unique_rows.append(row)

    with out_file.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(CSV_HEADER)
        w.writerows(unique_rows)

    elapsed = time.time() - t0
    print(f"[FETCH] cid={cid:3d} {cname:28s} -> {len(unique_rows):,} rows in {elapsed:.1f}s")
    sys.stdout.flush()
    return len(unique_rows)


def consolidate_and_sample():
    RAW_OUT.parent.mkdir(parents=True, exist_ok=True)
    SAMPLE_OUT.parent.mkdir(parents=True, exist_ok=True)
    files = sorted(EXPORTS_DIR.glob("amis_cid_*.csv"))

    total_rows = 0
    mango_rows = 0
    mango_sample_rows = []
    other_sample_rows = []

    with RAW_OUT.open("w", newline="", encoding="utf-8") as fout:
        w = csv.writer(fout)
        w.writerow(CSV_HEADER)
        for fp in files:
            with fp.open("r", encoding="utf-8") as fin:
                reader = csv.reader(fin)
                _hdr = next(reader, None)
                for row in reader:
                    w.writerow(row)
                    total_rows += 1
                    is_mango = "mango" in row[6].lower()
                    if is_mango:
                        mango_rows += 1
                        if len(mango_sample_rows) < 12000:
                            mango_sample_rows.append(row)
                    else:
                        if total_rows % 40 == 0 and len(other_sample_rows) < 12000:
                            other_sample_rows.append(row)

    with SAMPLE_OUT.open("w", newline="", encoding="utf-8") as fs:
        ws = csv.writer(fs)
        ws.writerow(CSV_HEADER)
        for idx, row in enumerate(mango_sample_rows + other_sample_rows):
            ws.writerow(row)
            if idx % 200 == 0:
                fs.flush()
                if SAMPLE_OUT.stat().st_size > 4.1 * 1024 * 1024:
                    break

    size_mb = RAW_OUT.stat().st_size / (1024 * 1024)
    sample_mb = SAMPLE_OUT.stat().st_size / (1024 * 1024)
    print("=================================================================")
    print(f"Consolidated Raw CSV : {RAW_OUT} ({size_mb:.2f} MB)")
    print(f"Total Genuine Rows   : {total_rows:,}")
    print(f"Total Mango Rows     : {mango_rows:,}")
    print(f"Stratified Sample    : {SAMPLE_OUT} ({sample_mb:.2f} MB)")
    print("=================================================================")


def main():
    t_start = time.time()
    print("=================================================================")
    print("Big Data Project - Stage 1: Official AMIS Punjab Data Extraction")
    print("=================================================================")
    catalog = fetch_catalog()
    district_map = catalog.get("market_districts", {})
    print(f"AMIS Commodities Cataloged: {len(catalog['amis_commodities'])}")

    total_collected = 0
    for cid, cname, smm, emm, y0 in MANGO_SPECS:
        dates = build_window_dates(smm, emm, y0)
        total_collected += extract_commodity(cid, cname, "Fruits", "PKR/100kg", dates, district_map, workers=30)

    print(f"\n--- Mango Varieties Subtotal: {total_collected:,} genuine rows ---\n")
    sys.stdout.flush()

    staple_dates = build_staple_dates()
    print(f"Staple date window  : {staple_dates[0]} to {staple_dates[-1]} ({len(staple_dates)} trading days/crop)")
    for cid, cname, cat, unit in STAPLE_COMMODITIES:
        if total_collected >= TARGET_MIN_ROWS:
            print(f"Reached target >= {TARGET_MIN_ROWS:,} genuine AMIS rows ({total_collected:,}); stopping staple loop.")
            break
        total_collected += extract_commodity(cid, cname, cat, unit, staple_dates, district_map, workers=30)

    consolidate_and_sample()
    print(f"Total Extraction Elapsed: {time.time() - t_start:.1f}s")


if __name__ == "__main__":
    main()
