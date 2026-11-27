#!/usr/bin/env python3
"""
Stage 8 (Prep): Export Pre-Aggregated Analytical Payload for Interactive Dashboard & Visuals
Reads all verified pipeline JSON metrics + cleaned Mango dataset + MongoDB overview,
and builds output/dashboard/dashboard_data.json.
"""
import json
from pathlib import Path
import pandas as pd
from pymongo import MongoClient


def load_json(path: Path, default=None):
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return default if default is not None else {}


def main():
    project_root = Path(__file__).resolve().parent.parent
    metrics_dir = project_root / "output" / "metrics"
    mango_csv = project_root / "data" / "processed" / "mango_cleaned.csv"
    out_path = project_root / "output" / "dashboard" / "dashboard_data.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(mango_csv)
    df["date"] = df["date"].astype(str)
    df = df.dropna(subset=["fqp_per_kg"])

    # 1. Market-level summary (Q1 & Q3)
    mkt_agg = (
        df.groupby(["market", "district"], as_index=False)
        .agg(
            observations=("fqp_per_kg", "count"),
            varieties=("mango_variety", "nunique"),
            avg_fqp_kg=("fqp_per_kg", "mean"),
            std_fqp_kg=("fqp_per_kg", "std"),
            min_kg=("min_price_per_kg", "min"),
            max_kg=("max_price_per_kg", "max"),
            avg_spread_kg=("price_spread_per_kg", "mean"),
            avg_spread_pct=("spread_pct", "mean"),
        )
    )
    mkt_agg["std_fqp_kg"] = mkt_agg["std_fqp_kg"].fillna(0.0)
    mkt_agg["cv_pct"] = (mkt_agg["std_fqp_kg"] / mkt_agg["avg_fqp_kg"]) * 100.0
    for col in ["avg_fqp_kg", "std_fqp_kg", "min_kg", "max_kg", "avg_spread_kg", "avg_spread_pct", "cv_pct"]:
        mkt_agg[col] = mkt_agg[col].round(2)

    # 2. Variety-level summary
    var_agg = (
        df.groupby("mango_variety", as_index=False)
        .agg(
            observations=("fqp_per_kg", "count"),
            markets=("market", "nunique"),
            avg_fqp_kg=("fqp_per_kg", "mean"),
            median_fqp_kg=("fqp_per_kg", "median"),
            std_fqp_kg=("fqp_per_kg", "std"),
            min_kg=("min_price_per_kg", "min"),
            max_kg=("max_price_per_kg", "max"),
            avg_spread_pct=("spread_pct", "mean"),
        )
        .sort_values("avg_fqp_kg", ascending=False)
    )
    for col in ["avg_fqp_kg", "median_fqp_kg", "std_fqp_kg", "min_kg", "max_kg", "avg_spread_pct"]:
        var_agg[col] = var_agg[col].round(2)

    # 3. Monthly & Yearly trend (Q2)
    df["year_month"] = df["date"].str.slice(0, 7)
    monthly_all = (
        df.groupby(["year", "month", "year_month", "season"], as_index=False)
        .agg(
            observations=("fqp_per_kg", "count"),
            markets=("market", "nunique"),
            avg_fqp_kg=("fqp_per_kg", "mean"),
            min_kg=("min_price_per_kg", "min"),
            max_kg=("max_price_per_kg", "max"),
        )
        .sort_values(["year", "month"])
    )
    for col in ["avg_fqp_kg", "min_kg", "max_kg"]:
        monthly_all[col] = monthly_all[col].round(2)

    monthly_var = (
        df.groupby(["year", "month", "year_month", "mango_variety"], as_index=False)
        .agg(observations=("fqp_per_kg", "count"), avg_fqp_kg=("fqp_per_kg", "mean"))
        .sort_values(["year", "month", "mango_variety"])
    )
    monthly_var["avg_fqp_kg"] = monthly_var["avg_fqp_kg"].round(2)

    daily_var = (
        df.groupby(["date", "year", "mango_variety"], as_index=False)
        .agg(
            observations=("fqp_per_kg", "count"),
            markets=("market", "nunique"),
            avg_fqp_kg=("fqp_per_kg", "mean"),
            min_kg=("min_price_per_kg", "min"),
            max_kg=("max_price_per_kg", "max"),
        )
        .sort_values(["date", "mango_variety"])
    )
    for col in ["avg_fqp_kg", "min_kg", "max_kg"]:
        daily_var[col] = daily_var[col].round(2)

    # 4. Heatmap: Month x Variety average PKR/kg
    heat = (
        df.groupby(["mango_variety", "month"], as_index=False)
        .agg(avg_fqp_kg=("fqp_per_kg", "mean"), observations=("fqp_per_kg", "count"))
    )
    heat["avg_fqp_kg"] = heat["avg_fqp_kg"].round(2)

    # 4b. Heatmap: Top 10 Punjab Mandis x Month (May–Oct) average PKR/kg
    top10_mkts_heat = (
        df.groupby("market")["fqp_per_kg"]
        .count()
        .nlargest(10)
        .index.tolist()
    )
    mandi_month_heat = (
        df[df["market"].isin(top10_mkts_heat) & df["month"].between(5, 10)]
        .groupby(["market", "month"], as_index=False)
        .agg(avg_fqp_kg=("fqp_per_kg", "mean"), observations=("fqp_per_kg", "count"))
        .sort_values(["market", "month"])
    )
    mandi_month_heat["avg_fqp_kg"] = mandi_month_heat["avg_fqp_kg"].round(2)

    # 5. Market x Variety summary (for interactive filtering)
    mkt_var = (
        df.groupby(["market", "mango_variety"], as_index=False)
        .agg(
            observations=("fqp_per_kg", "count"),
            avg_fqp_kg=("fqp_per_kg", "mean"),
            std_fqp_kg=("fqp_per_kg", "std"),
            avg_spread_pct=("spread_pct", "mean"),
            min_kg=("min_price_per_kg", "min"),
            max_kg=("max_price_per_kg", "max"),
        )
    )
    mkt_var["std_fqp_kg"] = mkt_var["std_fqp_kg"].fillna(0.0)
    mkt_var["cv_pct"] = ((mkt_var["std_fqp_kg"] / mkt_var["avg_fqp_kg"]) * 100.0).round(2)
    for col in ["avg_fqp_kg", "std_fqp_kg", "avg_spread_pct", "min_kg", "max_kg"]:
        mkt_var[col] = mkt_var[col].round(2)

    # 6. Recent Mango daily observations (for interactive HTML replay & live chart seed)
    recent_mango = (
        df.sort_values(["date", "market", "mango_variety"])
        .tail(1500)[["date", "market", "district", "mango_variety", "min_price_per_kg", "max_price_per_kg", "fqp_per_kg", "price_spread_per_kg"]]
        .to_dict(orient="records")
    )

    # 6b. Harvest season breakdown (for donut / seasonal share chart)
    season_agg = (
        df.groupby("season", as_index=False)
        .agg(
            observations=("fqp_per_kg", "count"),
            avg_fqp_kg=("fqp_per_kg", "mean"),
            markets=("market", "nunique"),
        )
        .sort_values("observations", ascending=False)
    )
    season_agg["avg_fqp_kg"] = season_agg["avg_fqp_kg"].round(2)

    # 7. MongoDB multi-commodity overview & live streaming rates
    try:
        client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=3000)
        comm_overview = list(client["bigdata_project"]["commodity_overview"].find({}, {"_id": 0}).sort("total_observations", -1))
        live_events = list(client["bigdata_project"]["live_price_events"].find({}, {"_id": 0}).sort("stream_timestamp", -1).limit(300))
        latest_rates = list(client["bigdata_project"]["latest_market_rates"].find({}, {"_id": 0}).sort("stream_timestamp", -1).limit(200))
        client.close()
    except Exception:
        comm_overview = []
        live_events = []
        latest_rates = []

    poller_status = load_json(project_root / "output" / "streaming" / "amis_poller_status.json", {})

    payload = {
        "audit": load_json(metrics_dir / "01_dataset_audit.json"),
        "hdfs": load_json(metrics_dir / "02_hdfs_evidence.json"),
        "cleaning": load_json(metrics_dir / "03_cleaning_summary.json"),
        "spark_sql": load_json(metrics_dir / "04_spark_sql_results.json"),
        "mongodb_queries": load_json(metrics_dir / "08_mongodb_results.json"),
        "regression": load_json(metrics_dir / "09_regression_metrics.json"),
        "kmeans": load_json(metrics_dir / "10_kmeans_metrics.json"),
        "streaming": load_json(metrics_dir / "11_streaming_metrics.json"),
        "amis_poller_status": poller_status,
        "latest_market_rates": latest_rates,
        "season_summary": season_agg.to_dict(orient="records"),
        "market_summary": mkt_agg.sort_values("avg_fqp_kg", ascending=False).to_dict(orient="records"),
        "variety_summary": var_agg.to_dict(orient="records"),
        "monthly_all": monthly_all.to_dict(orient="records"),
        "monthly_variety": monthly_var.to_dict(orient="records"),
        "daily_variety": daily_var.to_dict(orient="records"),
        "month_variety_heatmap": heat.to_dict(orient="records"),
        "mandi_month_heatmap": mandi_month_heat.to_dict(orient="records"),
        "market_variety_matrix": mkt_var.to_dict(orient="records"),
        "recent_mango_observations": recent_mango,
        "commodity_overview": comm_overview,
        "live_events": live_events,
    }
    out_path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    print(f"Exported dashboard payload -> {out_path} ({out_path.stat().st_size / 1024:.1f} KB)")


if __name__ == "__main__":
    main()