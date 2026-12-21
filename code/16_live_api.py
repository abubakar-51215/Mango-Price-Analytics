#!/usr/bin/env python3
"""
Live Broker API (bridge: Vercel page -> Kafka)

The Vercel dashboard is a static page with no server. This small API runs on the
project laptop (WSL) at http://localhost:8502 and lets that page send each
"Publish auction entry" straight to Kafka topic 'amis-official-updates'.
From there the normal flow takes over:
    Kafka -> Spark Structured Streaming consumer -> HDFS Parquet + MongoDB -> dashboards.

It only listens on 127.0.0.1, so only a browser on this same laptop can reach it.
Nothing is exposed to the internet.

Endpoints
    GET  /api/health   -> {"ok": true, "kafka": true/false}
    POST /api/publish  -> body {event_id, market, variety, price_per_kg, source_date, time, ...}
                          returns the Kafka event with partition and offset.
                          An event_id that was already sent is not sent twice.
"""
import importlib.util
import json
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOST, PORT = "127.0.0.1", 8502
CODE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = CODE_DIR.parent
LEDGER = PROJECT_ROOT / "output" / "streaming" / "imported_browser_ids.txt"
LOG = PROJECT_ROOT / "output" / "streaming" / "live_api_events.jsonl"

ALLOWED_ORIGINS = {
    "https://mangomandi.vercel.app",
    "https://mango-price-analytics.vercel.app",
    "http://localhost:8501",
    "http://127.0.0.1:8501",
    "null",  # page opened as a local file
}

_spec = importlib.util.spec_from_file_location("producer", CODE_DIR / "11_kafka_producer.py")
producer = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(producer)

_lock = threading.Lock()

JSON_OUT = PROJECT_ROOT / "output" / "streaming" / "live_updates.json"


def _write_live_json_forever():
    """Keep output/streaming/live_updates.json equal to MongoDB live_price_events (newest first).

    Refreshed every 3 seconds, and only rewritten when something changed.
    """
    import time
    last = None
    while True:
        try:
            from pymongo import MongoClient
            cli = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=2000)
            docs = list(cli["bigdata_project"]["live_price_events"].find(
                {"kafka_topic": producer.TOPIC_OFFICIAL}, {"_id": 0}).sort("local_time_pkt", -1))
            cli.close()
            text = json.dumps({"topic": producer.TOPIC_OFFICIAL, "database": "bigdata_project.live_price_events",
                               "count": len(docs), "updates": docs}, indent=2, default=str, ensure_ascii=False)
            if text != last:
                tmp = JSON_OUT.with_suffix(".tmp")
                tmp.write_text(text, encoding="utf-8")
                tmp.replace(JSON_OUT)
                last = text
        except Exception:
            pass
        time.sleep(3)


def _sent_ids() -> dict:
    out = {}
    if LOG.exists():
        for line in LOG.read_text(encoding="utf-8").splitlines():
            try:
                d = json.loads(line)
                out[d["event_id"]] = d
            except Exception:
                pass
    if LEDGER.exists():
        for eid in LEDGER.read_text(encoding="utf-8").split():
            out.setdefault(eid, {"event_id": eid})
    return out


def kafka_up() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 9092), timeout=1.5):
            return True
    except OSError:
        return False


def publish(e: dict) -> dict:
    market = str(e.get("market") or "").strip()
    variety = str(e.get("variety") or "Chaunsa").strip()
    rate = float(e.get("price_per_kg") or e.get("rate") or 0)
    if not market or not (20 <= rate <= 2000):
        raise ValueError("market and price_per_kg (20-2000) are required")
    eid = str(e.get("event_id") or "").strip() or None
    with _lock:
        sent = _sent_ids()
        if eid and eid in sent:
            return dict(sent[eid], duplicate=True)
        local_time = f"{e.get('source_date', '')} {e.get('time', '')}".strip()
        ev = producer.publish_auction_event(
            market=market,
            variety=variety,
            grade=e.get("grade") or "FQP_MODAL",
            quantity_kg=float(e.get("quantity_kg") or 1.0),
            rate_per_kg=rate,
            min_rate_kg=e.get("min_price_per_kg"),
            max_rate_kg=e.get("max_price_per_kg"),
            event_id=eid,
            local_time=local_time if len(local_time) >= 19 else None,
            source="Vercel_Live_Screen_Entry",
        )
        LEDGER.parent.mkdir(parents=True, exist_ok=True)
        with LEDGER.open("a", encoding="utf-8") as fh:
            fh.write(ev["event_id"] + "\n")
        with LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(ev) + "\n")
    print(f"[API -> KAFKA] {ev['local_time_pkt']} | {ev['event_id']} | {ev['market']} | {ev['variety']} | "
          f"Rs {ev['price_per_kg']:.2f}/kg | partition={ev['kafka_partition']} offset={ev['kafka_offset']}", flush=True)
    return ev


class Handler(BaseHTTPRequestHandler):
    def _cors(self):
        origin = self.headers.get("Origin", "")
        if origin in ALLOWED_ORIGINS or origin.startswith("http://localhost:") or origin.startswith("http://127.0.0.1:"):
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        # Chrome Private Network Access: a public https page may call localhost only if we allow it.
        self.send_header("Access-Control-Allow-Private-Network", "true")
        self.send_header("Access-Control-Max-Age", "600")

    def _json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        if self.path.split("?")[0].split("#")[0] in ("/", "/index.html"):
            # Same dashboard as Vercel, served from this laptop: no browser
            # local-network permission needed, entries go straight to Kafka.
            body = (PROJECT_ROOT / "dashboard" / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/api/health"):
            self._json(200, {"ok": True, "kafka": kafka_up(), "topic": producer.TOPIC_OFFICIAL})
        else:
            self._json(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        if not self.path.startswith("/api/publish"):
            return self._json(404, {"ok": False, "error": "not found"})
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if n > 20000:
                return self._json(413, {"ok": False, "error": "too large"})
            data = json.loads(self.rfile.read(n) or b"{}")
            ev = publish(data)
            self._json(200, {"ok": True, "event": ev})
        except ValueError as exc:
            self._json(400, {"ok": False, "error": str(exc)})
        except Exception as exc:  # Kafka down etc.
            self._json(503, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})

    def log_message(self, fmt, *args):
        sys.stderr.write("[live-api] " + (fmt % args) + "\n")


if __name__ == "__main__":
    print(f"Live Broker API on http://localhost:{PORT}  (Vercel page -> Kafka '{producer.TOPIC_OFFICIAL}')", flush=True)
    threading.Thread(target=_write_live_json_forever, daemon=True).start()
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
