#!/usr/bin/env python3
"""
Stage 7 (Part 1): Apache Kafka Producer for Genuine Wholesale Mandi & Broker Price Events
Supports 3 strictly labeled operational modes (year-round, 24/7):
  1. replay    -> AMIS_DAILY_REPLAY: Replays genuine cleaned AMIS Punjab Mango observations
                  to topic 'mango-replay-demo'.
  2. manual    -> MANUAL_OBSERVED_AUCTION: Publishes a real broker / mandi observed rate or auction lot
                  (via CLI or Streamlit Live Broker Entry) to topic 'amis-official-updates'.
  3. amis_live -> AMIS_OFFICIAL_POLL: Fetches current published rates live from amis.pk
                  and publishes deduplicated updates to topic 'amis-official-updates'.
"""
import argparse
import csv
import datetime as dt
import html
import json
import re
import time
import uuid
from pathlib import Path

import requests
from kafka import KafkaProducer

TOPIC_OFFICIAL = "amis-official-updates"
TOPIC_REPLAY = "mango-replay-demo"
BOOTSTRAP = "127.0.0.1:9092"

MARKET_ALIASES = {
    "ahmadpur": "AhmadPurEast",
    "ahmad pur": "AhmadPurEast",
    "ahmadpur east": "AhmadPurEast",
    "ahmad pur east": "AhmadPurEast",
    "ahmedpur": "AhmadPurEast",
    "ahmedpur east": "AhmadPurEast",
    "ahmadpureast": "AhmadPurEast",
    "bahawalpur": "BahawalPur",
    "bahawal pur": "BahawalPur",
    "rahim yar khan": "RahimYarKhan",
    "rahimyarkhan": "RahimYarKhan",
    "ryk": "RahimYarKhan",
    "multan": "Multan",
    "lahore": "Lahore",
    "faisalabad": "Faisalabad",
    "rawalpindi": "Rawalpindi",
    "sargodha": "Sargodha",
    "khanpur": "Khanpur",
    "muzaffargarh": "Muzaffargarh",
    "dera ghazi khan": "DeraGhaziKhan",
    "dg khan": "DeraGhaziKhan",
    "sahiwal": "Sahiwal",
    "gujranwala": "Gujranwala",
    "sialkot": "Sialkot",
    "liaqatpur": "LiaqatPur",
    "liaqat pur": "LiaqatPur",
    "jalalpur pirwala": "jalalpurpirwala",
    "shujabad": "Shujabad",
}


def resolve_market_name(raw_market: str, project_root: Path | None = None) -> str:
    cleaned = (raw_market or "Multan").strip()
    key = re.sub(r"\s+", " ", cleaned).lower()
    if key in MARKET_ALIASES:
        return MARKET_ALIASES[key]
    compact = re.sub(r"[^a-z0-9]", "", key)
    if compact in MARKET_ALIASES:
        return MARKET_ALIASES[compact]
    if project_root is not None:
        csv_p = project_root / "data" / "processed" / "mango_cleaned.csv"
        if csv_p.exists():
            try:
                with csv_p.open("r", encoding="utf-8") as f:
                    for row in csv.DictReader(f):
                        m = row.get("market", "")
                        if re.sub(r"[^a-z0-9]", "", m.lower()) == compact:
                            return m
            except Exception:
                pass
    return cleaned


def classify_season_year_round(month_num: int) -> str:
    if month_num in (4, 5):
        return "Early Season (Apr-May)"
    if month_num in (6, 7):
        return "Peak Harvest (Jun-Jul)"
    if month_num == 8:
        return "Mid-Late Season (Aug)"
    if month_num in (9, 10):
        return "Late Season (Sep-Oct)"
    return "Off-Season / Live Trade (Nov-Mar)"


def _project_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _latest_historical_mango(project_root: Path) -> dict:
    csv_p = project_root / "data" / "processed" / "mango_cleaned.csv"
    if not csv_p.exists():
        return {}
    best = None
    with csv_p.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            dt_s = row.get("date", "")
            if best is None or dt_s > best["date"]:
                best = {
                    "date": dt_s,
                    "market": row.get("market", ""),
                    "variety": row.get("mango_variety", ""),
                    "fqp_per_kg": round(float(row.get("fqp_per_kg", 0.0)), 2),
                }
    return best or {}


def get_producer(bootstrap_servers: str = BOOTSTRAP) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        acks="all",
        retries=3,
    )


def publish_auction_event(
    market: str,
    variety: str,
    grade: str,
    quantity_kg: float,
    sold_price_pkr: float | None = None,
    rate_per_kg: float | None = None,
    min_rate_kg: float | None = None,
    max_rate_kg: float | None = None,
    broker_tag: str = "Authorized_Mandi_Broker",
    province: str = "Punjab",
    bootstrap_servers: str = BOOTSTRAP,
    topic: str = TOPIC_OFFICIAL,
    event_id: str | None = None,
    local_time: str | None = None,
    source: str = "Broker_Live_Mandi_Update",
) -> dict:
    """Publish a live Broker / Mandi rate update to Kafka topic 'amis-official-updates' (works year-round).

    event_id / local_time are only passed when importing entries made earlier (e.g. on the Vercel page),
    so the original entry time and id are kept.
    """
    canon_mkt = resolve_market_name(market, _project_root())
    qty = max(0.01, float(quantity_kg))
    if rate_per_kg is not None and rate_per_kg > 0:
        price_per_kg = round(float(rate_per_kg), 2)
        total_pkr = round(price_per_kg * qty, 2)
    else:
        total_pkr = round(float(sold_price_pkr or 0.0), 2)
        price_per_kg = round(total_pkr / qty, 2)

    lo_kg = round(float(min_rate_kg), 2) if (min_rate_kg is not None and min_rate_kg > 0) else price_per_kg
    hi_kg = round(float(max_rate_kg), 2) if (max_rate_kg is not None and max_rate_kg > 0) else price_per_kg
    if lo_kg > price_per_kg:
        lo_kg = price_per_kg
    if hi_kg < price_per_kg:
        hi_kg = price_per_kg

    now_local = dt.datetime.now()
    if local_time:
        try:
            now_local = dt.datetime.strptime(local_time[:19], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            pass
    now_iso = now_local.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    today_iso = now_local.strftime("%Y-%m-%d")
    local_time_str = now_local.strftime("%Y-%m-%d %H:%M:%S")

    event = {
        "event_id": event_id or f"AUC-{uuid.uuid4().hex[:10].upper()}",
        "source_mode": "MANUAL_OBSERVED_AUCTION",
        "source": source,
        "broker_tag": broker_tag,
        "source_date": today_iso,
        "local_time_pkt": local_time_str,
        "stream_timestamp": now_iso,
        "province": province,
        "market": canon_mkt,
        "commodity": "Mango",
        "variety": variety,
        "grade": grade,
        "min_price_per_kg": lo_kg,
        "max_price_per_kg": hi_kg,
        "price_per_kg": price_per_kg,
        "quantity_kg": round(qty, 2),
        "sold_price_pkr": total_pkr,
        "unit": "PKR/kg",
    }
    prod = get_producer(bootstrap_servers)
    fut = prod.send(topic, value=event)
    rec = fut.get(timeout=8)
    prod.flush()
    prod.close()
    event["kafka_topic"] = rec.topic
    event["kafka_partition"] = rec.partition
    event["kafka_offset"] = rec.offset
    return event


def run_replay(csv_path: Path, limit: int, interval: float, intraday_ticks: bool, market_filter: str = ""):
    prod = get_producer()
    events = []
    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if market_filter and market_filter.lower() not in row.get("market", "").lower():
                continue
            events.append(row)

    events.sort(key=lambda r: (r["date"], r["market"], r["mango_variety"]))
    if limit > 0 and len(events) > limit:
        events = events[-limit:]

    sent = 0
    for idx, row in enumerate(events, start=1):
        min_kg = float(row["min_price_per_kg"])
        max_kg = float(row["max_price_per_kg"])
        fqp_kg = float(row["fqp_per_kg"])
        qty = None if not row.get("arrival_quantity") else float(row["arrival_quantity"])

        ticks = [("MIN_QUOTE", min_kg), ("FQP_MODAL", fqp_kg), ("MAX_QUOTE", max_kg)] if intraday_ticks else [("FQP_MODAL", fqp_kg)]
        for grade_tag, px in ticks:
            now_local = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ev = {
                "event_id": f"AMIS-{row['date'].replace('-', '')}-{idx:05d}-{grade_tag[:3]}",
                "source_mode": "AMIS_DAILY_REPLAY",
                "source": "AMIS_Punjab",
                "broker_tag": "AMIS_Historical_Replay",
                "source_date": row["date"],
                "local_time_pkt": now_local,
                "stream_timestamp": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "province": row.get("province", "Punjab"),
                "market": row["market"],
                "commodity": row["commodity"],
                "variety": row["mango_variety"],
                "grade": grade_tag,
                "min_price_per_kg": min_kg,
                "max_price_per_kg": max_kg,
                "price_per_kg": round(px, 2),
                "quantity_kg": qty,
                "sold_price_pkr": None,
                "unit": "PKR/kg",
            }
            prod.send(TOPIC_REPLAY, value=ev)
            sent += 1
            if sent % 50 == 0 or interval >= 0.2:
                print(f"[KAFKA REPLAY -> {TOPIC_REPLAY} #{sent:04d}] {ev['source_date']} | {ev['market']:16s} | {ev['variety']:12s} | Rs {ev['price_per_kg']:.2f}/kg ({grade_tag})")
            if interval > 0:
                prod.flush()
                time.sleep(interval)
    prod.flush()
    prod.close()
    print(f"Published {sent:,} genuine AMIS_DAILY_REPLAY events ({len(events)} observations x {3 if intraday_ticks else 1} quote states) to topic '{TOPIC_REPLAY}'.")


def poll_amis_official(commodity_id: int = 48, commodity_label: str = "Mango(Chounsa)", publish_kafka: bool = True) -> dict:
    """Live official AMIS Punjab poll with fingerprint deduplication and year-round status reporting."""
    import hashlib
    project_root = _project_root()
    stream_dir = project_root / "output" / "streaming"
    stream_dir.mkdir(parents=True, exist_ok=True)
    fp_path = stream_dir / "amis_seen_fingerprints.json"
    status_path = stream_dir / "amis_poller_status.json"

    seen_fps = set(json.loads(fp_path.read_text(encoding="utf-8"))) if fp_path.exists() else set()
    prev_status = json.loads(status_path.read_text(encoding="utf-8")) if status_path.exists() else {}
    now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    latest_hist = _latest_historical_mango(project_root)

    url = f"http://www.amis.pk/ViewPrices.aspx?searchType=0&commodityId={commodity_id}"
    obs_date = latest_hist.get("date", dt.datetime.now().strftime("%Y-%m-%d"))
    records = []
    new_records = []
    data_status = "NO_NEW_OFFICIAL_MANGO_REPORT"

    try:
        r = requests.get(url, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
        r.raise_for_status()
        dt_m = re.search(r"Dated:\s*(\d{2}-\d{2}-\d{4})", r.text)
        if dt_m:
            dd, mm, yyyy = dt_m.group(1).split("-")
            obs_date = f"{yyyy}-{mm}-{dd}"

        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S):
            if "CommodityChart.aspx" not in tr:
                continue
            tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
            if len(tds) < 6:
                continue
            cells = [html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", td).replace("&nbsp;", " "))).strip() for td in tds]
            market = resolve_market_name(re.sub(r"^\d+\s+", "", cells[0]).strip(), project_root)
            if cells[4] in ("", "-", "0"):
                continue
            try:
                min_kg = round(float(cells[2].replace(",", "")) / 100.0, 2)
                max_kg = round(float(cells[3].replace(",", "")) / 100.0, 2)
                fqp_kg = round(float(cells[4].replace(",", "")) / 100.0, 2)
            except ValueError:
                continue
            var_nm = commodity_label.replace("Mango(", "").replace(")", "")
            if var_nm.lower() == "chounsa":
                var_nm = "Chaunsa"
            fp_src = f"{obs_date}|{market}|{var_nm}|{fqp_kg:.2f}|{min_kg:.2f}|{max_kg:.2f}"
            fp = hashlib.sha256(fp_src.encode("utf-8")).hexdigest()[:24]
            ev = {
                "event_id": f"LIVE-{obs_date.replace('-', '')}-{commodity_id}-{fp[:8].upper()}",
                "fingerprint": fp,
                "source_mode": "AMIS_OFFICIAL_POLL",
                "source": "AMIS_Punjab_Live",
                "broker_tag": "AMIS_Official_Portal",
                "source_date": obs_date,
                "local_time_pkt": now_str,
                "stream_timestamp": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "province": "Punjab",
                "market": market,
                "commodity": commodity_label,
                "variety": var_nm,
                "grade": "OFFICIAL_FQP",
                "min_price_per_kg": min_kg,
                "max_price_per_kg": max_kg,
                "price_per_kg": fqp_kg,
                "quantity_kg": None,
                "sold_price_pkr": None,
                "unit": "PKR/kg",
            }
            records.append(ev)
            if fp not in seen_fps:
                seen_fps.add(fp)
                new_records.append(ev)

        if len(records) == 0:
            data_status = "NO_NEW_OFFICIAL_MANGO_REPORT"
        elif len(new_records) > 0:
            data_status = "FRESH"
        else:
            data_status = "UNCHANGED"
    except Exception as exc:
        data_status = f"PORTAL_UNREACHABLE ({type(exc).__name__})"

    if publish_kafka and new_records:
        prod = get_producer()
        for ev in new_records:
            prod.send(TOPIC_OFFICIAL, value=ev)
        prod.flush()
        prod.close()
        fp_path.write_text(json.dumps(sorted(seen_fps), indent=2), encoding="utf-8")

    last_new_upd = now_str if new_records else prev_status.get("last_new_update", latest_hist.get("date", obs_date))
    status_payload = {
        "last_checked": now_str,
        "source_date": obs_date if records else latest_hist.get("date", obs_date),
        "portal_date_banner": obs_date,
        "last_new_update": last_new_upd,
        "data_status": data_status,
        "event_type": "Official AMIS Poll",
        "topic_official": TOPIC_OFFICIAL,
        "topic_replay": TOPIC_REPLAY,
        "active_markets_on_portal": len(records),
        "new_published_count": len(new_records),
        "latest_historical_mango": latest_hist,
    }
    status_path.write_text(json.dumps(status_payload, indent=2), encoding="utf-8")
    print(f"[AMIS_OFFICIAL_POLL] Status={data_status} | SourceDate={status_payload['source_date']} | ActivePortal={len(records)} | NewPublished={len(new_records)}")
    return status_payload


def import_browser_entries(json_path: Path, project_root: Path) -> int:
    """Publish entries made on the Vercel page (saved in the browser) to Kafka 'amis-official-updates'.

    The Vercel page has no server, so its entries stay in the browser. Its button
    'Download entries for Kafka' saves them as JSON; this sends each one to Kafka once,
    keeping the original event_id and time. Already imported ids are skipped.
    """
    if not json_path.is_file():
        raise SystemExit(f"File not found: {json_path}")
    raw = json.loads(json_path.read_text(encoding="utf-8"))
    entries = raw.get("entries", raw) if isinstance(raw, dict) else raw
    ledger = project_root / "output" / "streaming" / "imported_browser_ids.txt"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    done = set(ledger.read_text(encoding="utf-8").split()) if ledger.exists() else set()
    sent = 0
    for e in entries:
        eid = str(e.get("event_id") or "")
        if not eid or eid in done or not e.get("market"):
            continue
        local_time = f"{e.get('source_date', '')} {e.get('time', '')}".strip()
        ev = publish_auction_event(
            market=e["market"],
            variety=e.get("variety") or "Chaunsa",
            grade=e.get("grade") or "FQP_MODAL",
            quantity_kg=float(e.get("quantity_kg") or 1.0),
            rate_per_kg=float(e["price_per_kg"]),
            min_rate_kg=e.get("min_price_per_kg"),
            max_rate_kg=e.get("max_price_per_kg"),
            event_id=eid,
            local_time=local_time if len(local_time) >= 19 else None,
            source="Vercel_Page_Entry_Import",
        )
        with ledger.open("a", encoding="utf-8") as fh:
            fh.write(eid + "\n")
        done.add(eid)
        sent += 1
        print(f"[KAFKA <- Vercel entry] {ev['event_id']} | {ev['local_time_pkt']} | {ev['market']} | "
              f"{ev['variety']} | Rs {ev['price_per_kg']:.2f}/kg | partition={ev['kafka_partition']} offset={ev['kafka_offset']}")
    print(f"Imported {sent} new entr{'y' if sent == 1 else 'ies'} to '{TOPIC_OFFICIAL}' "
          f"({len(entries) - sent} skipped: already imported or empty).")
    return sent


def main():
    project_root = _project_root()
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["replay", "manual", "amis_live", "import_json"], default="replay")
    parser.add_argument("--file", default="", help="import_json: JSON file downloaded from the Vercel page")
    parser.add_argument("--csv", default=str(project_root / "data" / "processed" / "mango_cleaned.csv"))
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--intraday-ticks", action="store_true")
    parser.add_argument("--loop", action="store_true", help="Continuously poll official AMIS portal every --poll-interval seconds")
    parser.add_argument("--poll-interval", type=int, default=3600)
    parser.add_argument("--market", default="")
    parser.add_argument("--variety", default="Chaunsa")
    parser.add_argument("--grade", default="Grade A (Broker Peak)")
    parser.add_argument("--qty", type=float, default=400.0)
    parser.add_argument("--rate", type=float, default=None, help="Direct rate in PKR/kg (e.g. 330)")
    parser.add_argument("--sold-pkr", type=float, default=96000.0)
    parser.add_argument("--broker", default="Authorized_Mandi_Broker")
    args = parser.parse_args()

    if args.mode == "replay":
        run_replay(Path(args.csv), args.limit, args.interval, args.intraday_ticks, args.market)
    elif args.mode == "manual":
        ev = publish_auction_event(
            market=args.market or "Multan",
            variety=args.variety,
            grade=args.grade,
            quantity_kg=args.qty,
            sold_price_pkr=args.sold_pkr,
            rate_per_kg=args.rate,
            broker_tag=args.broker,
        )
        print("=================================================================")
        print(f"[KAFKA PRODUCER -> '{TOPIC_OFFICIAL}'] LIVE EVENT PUBLISHED")
        print(f"  Event ID   : {ev['event_id']}")
        print(f"  Timestamp  : {ev['local_time_pkt']}")
        print(f"  Mandi      : {ev['market']} ({ev['variety']} | {ev['grade']})")
        print(f"  Rate       : Rs {ev['price_per_kg']:.2f}/kg (Lot: {ev['quantity_kg']} kg = Rs {ev['sold_price_pkr']:,.2f})")
        print(f"  Kafka Meta : topic={ev['kafka_topic']} | partition={ev['kafka_partition']} | offset={ev['kafka_offset']}")
        print("=================================================================")
        print(json.dumps(ev, indent=2))
    elif args.mode == "import_json":
        import_browser_entries(Path(args.file), project_root)
    else:
        while True:
            poll_amis_official()
            if not args.loop:
                break
            time.sleep(max(30, args.poll_interval))


if __name__ == "__main__":
    main()
