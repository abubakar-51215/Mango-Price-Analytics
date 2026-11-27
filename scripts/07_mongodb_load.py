#!/usr/bin/env python3
"""
Stage 5 (Part 1): Load Processed Wholesale Mandi Records into MongoDB 8.0.4
Creates 3 indexed collections in 'bigdata_project':
  1. mango_prices       - Individual cleaned Mango observations with nested price/location/temporal docs
  2. market_summaries   - Per-market Mango aggregates with embedded variety breakdown array
  3. commodity_overview - Multi-commodity scale summary across the cleaned 577k+ Punjab AMIS dataset
"""
import json
from pathlib import Path
import pandas as pd
from pymongo import MongoClient, ASCENDING, DESCENDING


def main():
    project_root = Path(__file__).resolve().parent.parent
    mango_csv = project_root / "data" / "processed" / "mango_cleaned.csv"
    raw_csv = project_root / "data" / "raw" / "amis_punjab_raw.csv"
    out_json = project_root / "output" / "metrics" / "07_mongodb_load_summary.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)

    print("=================================================================")
    print("Big Data Project - Stage 5(a): MongoDB 8.0.4 Document Ingestion")
    print("=================================================================")

    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000)
    db = client["bigdata_project"]

    df_m = pd.read_csv(mango_csv)
    df_m["date"] = df_m["date"].astype(str)
    mango_docs = []
    for row in df_m.to_dict(orient="records"):
        qty = None if pd.isna(row.get("arrival_quantity")) else float(row["arrival_quantity"])
        mango_docs.append({
            "location": {
                "province": row["province"],
                "district": row["district"],
                "market": row["market"],
                "market_id": str(row.get("market_id", "")),
            },
            "commodity": {
                "name": row["commodity"],
                "variety": row["mango_variety"],
                "commodity_id": int(row["commodity_id"]),
            },
            "temporal": {
                "date": row["date"],
                "year": int(row["year"]),
                "month": int(row["month"]),
                "season": row["season"],
            },
            "prices": {
                "min_kg": float(row["min_price_per_kg"]),
                "max_kg": float(row["max_price_per_kg"]),
                "fqp_kg": float(row["fqp_per_kg"]),
                "spread_kg": float(row["price_spread_per_kg"]),
                "spread_pct": float(row["spread_pct"]),
                "unit_raw": row["unit"],
                "fqp_raw_100kg": float(row["fqp_raw"]),
            },
            "arrival_quantity": qty,
            "source": row["source"],
        })

    db.mango_prices.drop()
    if mango_docs:
        db.mango_prices.insert_many(mango_docs, ordered=False)
    db.mango_prices.create_index([("commodity.variety", ASCENDING), ("location.market", ASCENDING)])
    db.mango_prices.create_index([("temporal.date", DESCENDING)])

    mkt_docs = []
    for mkt, grp in df_m.groupby("market"):
        varieties = []
        for var, vgrp in grp.groupby("mango_variety"):
            varieties.append({
                "variety": var,
                "observations": int(len(vgrp)),
                "avg_fqp_kg": round(float(vgrp["fqp_per_kg"].mean()), 2),
                "min_kg": round(float(vgrp["min_price_per_kg"].min()), 2),
                "max_kg": round(float(vgrp["max_price_per_kg"].max()), 2),
                "avg_spread_pct": round(float(vgrp["spread_pct"].mean()), 2),
            })
        mkt_docs.append({
            "market": mkt,
            "district": str(grp["district"].iloc[0]),
            "province": "Punjab",
            "total_mango_obs": int(len(grp)),
            "overall_avg_fqp_kg": round(float(grp["fqp_per_kg"].mean()), 2),
            "overall_std_fqp_kg": round(float(grp["fqp_per_kg"].std(ddof=1)) if len(grp) > 1 else 0.0, 2),
            "varieties": sorted(varieties, key=lambda x: -x["observations"]),
        })
    db.market_summaries.drop()
    if mkt_docs:
        db.market_summaries.insert_many(mkt_docs, ordered=False)
    db.market_summaries.create_index([("market", ASCENDING)], unique=True)

    agg_map = {}
    for chunk in pd.read_csv(raw_csv, usecols=["commodity", "category", "market", "min_price", "max_price", "fqp", "unit", "date"], chunksize=100000):
        chunk = chunk.dropna(subset=["min_price", "max_price", "fqp"])
        is_m = chunk["commodity"].astype(str).str.lower().str.contains("mango")
        chunk = chunk[
            (chunk["fqp"] > 0)
            & (chunk["min_price"] >= 500.0)
            & (chunk["max_price"] <= 60000.0)
            & ((chunk["max_price"] / chunk["min_price"]) <= 5.0)
            & (~is_m | (chunk["min_price"] >= 1500.0))
        ]
        for comm, cgrp in chunk.groupby("commodity"):
            entry = agg_map.setdefault(comm, {
                "commodity": comm,
                "category": str(cgrp["category"].iloc[0]),
                "unit": str(cgrp["unit"].iloc[0]),
                "rows": 0,
                "sum_fqp": 0.0,
                "min_date": str(cgrp["date"].min()),
                "max_date": str(cgrp["date"].max()),
                "markets": set(),
            })
            entry["rows"] += int(len(cgrp))
            entry["sum_fqp"] += float(cgrp["fqp"].sum())
            entry["min_date"] = min(entry["min_date"], str(cgrp["date"].min()))
            entry["max_date"] = max(entry["max_date"], str(cgrp["date"].max()))
            entry["markets"].update(cgrp["market"].unique().tolist())

    comm_docs = []
    for comm, d in agg_map.items():
        avg_raw = d["sum_fqp"] / max(1, d["rows"])
        avg_kg = round(avg_raw / 100.0, 2) if d["unit"] == "PKR/100kg" else None
        comm_docs.append({
            "commodity": comm,
            "category": d["category"],
            "unit": d["unit"],
            "is_mango": "mango" in comm.lower(),
            "total_observations": d["rows"],
            "distinct_markets": len(d["markets"]),
            "avg_fqp_per_kg": avg_kg,
            "date_min": d["min_date"],
            "date_max": d["max_date"],
        })
    db.commodity_overview.drop()
    if comm_docs:
        db.commodity_overview.insert_many(comm_docs, ordered=False)

    db.live_price_events.create_index([("stream_timestamp", DESCENDING)])
    db.live_price_events.create_index([("event_id", ASCENDING)])

    summary = {
        "database": "bigdata_project",
        "collections": {
            "mango_prices": db.mango_prices.count_documents({}),
            "market_summaries": db.market_summaries.count_documents({}),
            "commodity_overview": db.commodity_overview.count_documents({}),
        },
        "sample_mango_document": db.mango_prices.find_one({}, {"_id": 0}),
    }
    out_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("MongoDB Database   : bigdata_project")
    for k, v in summary["collections"].items():
        print(f"  - {k:20s}: {v:,} documents")
    print("\nSample Nested Document (mango_prices):")
    print(json.dumps(summary["sample_mango_document"], indent=2))
    print("=================================================================")


if __name__ == "__main__":
    main()
