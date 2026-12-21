#!/usr/bin/env python3
"""
Stage 7 (Part 2): Spark 4.0.1 Structured Streaming Consumer for Dual Kafka Topics
- Consumes JSON events from Apache Kafka (127.0.0.1:9092) topics:
    * amis-official-updates (Broker & Official AMIS live updates — year-round 24/7)
    * mango-replay-demo     (Historical AMIS quote-state replay)
- Validates positive prices, attaches Kafka topic/partition/offset & Spark batch metadata,
  and persists simultaneously to:
    1) HDFS Parquet (/user/$USER/bigdata_project/streaming/events/) with HDFS checkpoints
    2) MongoDB (bigdata_project.live_price_events, latest_market_rates, mango_prices, market_summaries)
    3) Local JSONL, Consumer Heartbeat, & Streaming Metrics JSON
"""
import argparse
import datetime as dt
import json
import os
from pathlib import Path

from pymongo import MongoClient
from pyspark.sql import SparkSession, functions as F, types as T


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


def write_heartbeat(hb_path: Path, payload: dict):
    try:
        hb_path.parent.mkdir(parents=True, exist_ok=True)
        hb_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except Exception:
        pass


def refresh_streaming_metrics(metrics_out: Path, stream_hdfs_out: str, ckpt_hdfs: str, hdfs_cnt: int | None = None):
    try:
        client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=2000)
        mongo_col = client["bigdata_project"]["live_price_events"]
        mongo_cnt = mongo_col.count_documents({})
        latest_doc = mongo_col.find_one({}, {"_id": 0}, sort=[("stream_timestamp", -1)])
        latest_official_doc = mongo_col.find_one(
            {"kafka_topic": "amis-official-updates"},
            {"_id": 0},
            sort=[("stream_timestamp", -1)],
        )
        modes = mongo_col.distinct("source_mode")
        topic_counts = {
            tp: mongo_col.count_documents({"kafka_topic": tp})
            for tp in mongo_col.distinct("kafka_topic")
        }
        grade_breakdown = {
            gr: mongo_col.count_documents({"grade": gr})
            for gr in mongo_col.distinct("grade")
        }
        client.close()

        prev = {}
        if metrics_out.exists():
            try:
                prev = json.loads(metrics_out.read_text(encoding="utf-8"))
            except Exception:
                prev = {}

        persisted_hdfs = int(hdfs_cnt) if hdfs_cnt is not None else max(int(prev.get("hdfs_persisted_events", 0)), int(mongo_cnt))
        metrics = {
            "topics": ["amis-official-updates", "mango-replay-demo"],
            "bootstrap_servers": "127.0.0.1:9092",
            "hdfs_stream_parquet": stream_hdfs_out,
            "hdfs_checkpoint": ckpt_hdfs,
            "hdfs_persisted_events": persisted_hdfs,
            "mongodb_persisted_events": int(mongo_cnt),
            "topic_counts": topic_counts,
            "grade_breakdown": grade_breakdown,
            "source_modes_observed": modes,
            "latest_event": latest_doc,
            "latest_official_update": latest_official_doc,
            "last_metrics_sync": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        metrics_out.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    except Exception:
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["batch_verify", "continuous"], default="batch_verify")
    args = parser.parse_args()

    user = os.environ.get("USER", "ubuntu")
    hdfs_base = f"hdfs://localhost:9000/user/{user}/bigdata_project"
    stream_hdfs_out = f"{hdfs_base}/streaming/events"
    ckpt_hdfs = (
        f"{hdfs_base}/streaming/checkpoints"
        if args.mode == "batch_verify"
        else f"{hdfs_base}/streaming/checkpoints_continuous"
    )

    project_root = Path(__file__).resolve().parent.parent
    jsonl_out = project_root / "output" / "streaming" / "live_events.jsonl"
    hb_out = project_root / "output" / "streaming" / "consumer_heartbeat.json"
    metrics_out = project_root / "output" / "metrics" / "11_streaming_metrics.json"
    jsonl_out.parent.mkdir(parents=True, exist_ok=True)
    metrics_out.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(f"BigDataProject_Stage7_SparkStreaming_{args.mode}")
        .master("local[2]" if args.mode == "continuous" else "local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "2" if args.mode == "continuous" else "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=================================================================")
    print(f"Big Data Project - Stage 7: Spark Structured Streaming ({args.mode})")
    print("Subscribed Kafka Topics: amis-official-updates, mango-replay-demo")
    print("=================================================================", flush=True)

    write_heartbeat(hb_out, {
        "pid": os.getpid(),
        "mode": args.mode,
        "status": "RUNNING",
        "started_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "updated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "topics": ["amis-official-updates", "mango-replay-demo"],
        "hdfs_output": stream_hdfs_out,
        "mongodb_db": "bigdata_project",
    })

    event_schema = T.StructType([
        T.StructField("event_id", T.StringType(), True),
        T.StructField("source_mode", T.StringType(), True),
        T.StructField("source", T.StringType(), True),
        T.StructField("broker_tag", T.StringType(), True),
        T.StructField("source_date", T.StringType(), True),
        T.StructField("local_time_pkt", T.StringType(), True),
        T.StructField("stream_timestamp", T.StringType(), True),
        T.StructField("province", T.StringType(), True),
        T.StructField("market", T.StringType(), True),
        T.StructField("commodity", T.StringType(), True),
        T.StructField("variety", T.StringType(), True),
        T.StructField("grade", T.StringType(), True),
        T.StructField("min_price_per_kg", T.DoubleType(), True),
        T.StructField("max_price_per_kg", T.DoubleType(), True),
        T.StructField("price_per_kg", T.DoubleType(), True),
        T.StructField("quantity_kg", T.DoubleType(), True),
        T.StructField("sold_price_pkr", T.DoubleType(), True),
        T.StructField("unit", T.StringType(), True),
    ])

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "127.0.0.1:9092")
        .option("subscribe", "amis-official-updates,mango-replay-demo")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df
        .select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), event_schema).alias("d"),
            F.col("timestamp").alias("kafka_ingest_ts"),
        )
        .select("kafka_topic", "kafka_partition", "kafka_offset", "d.*", "kafka_ingest_ts")
        .filter(F.col("price_per_kg").isNotNull() & (F.col("price_per_kg") > 0))
    )

    def process_batch(batch_df, batch_id):
        rows = batch_df.collect()
        cnt = len(rows)
        now_pkt = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if cnt == 0:
            write_heartbeat(hb_out, {
                "pid": os.getpid(),
                "mode": args.mode,
                "status": "RUNNING",
                "last_batch_id": int(batch_id),
                "last_batch_count": 0,
                "updated_at": now_pkt,
                "topics": ["amis-official-updates", "mango-replay-demo"],
            })
            return

        print(f"\n[Spark Consumer Micro-Batch #{batch_id} @ {now_pkt}] Consumed {cnt} event(s) from Kafka -> HDFS Parquet & MongoDB", flush=True)

        # 1. Persist validated micro-batch to HDFS Parquet
        batch_df.write.mode("append").parquet(stream_hdfs_out)

        # 2. Persist to MongoDB collections & sync year-round main collections for official/broker updates
        docs = []
        for row in rows:
            d = row.asDict(recursive=True)
            d["kafka_ingest_ts"] = str(d["kafka_ingest_ts"])
            d["spark_batch_id"] = int(batch_id)
            d["spark_processed_at"] = now_pkt
            if not d.get("local_time_pkt"):
                d["local_time_pkt"] = now_pkt
            docs.append(d)

        client = MongoClient("mongodb://127.0.0.1:27017")
        db = client["bigdata_project"]
        col = db["live_price_events"]
        latest_col = db["latest_market_rates"]
        mango_col = db["mango_prices"]
        mkt_sum_col = db["market_summaries"]

        existing_jsonl_ids = set()
        for d in docs:
            already_seen = col.count_documents({"event_id": d["event_id"]}, limit=1) > 0
            col.update_one({"event_id": d["event_id"]}, {"$set": d}, upsert=True)
            if not already_seen:
                existing_jsonl_ids.add(d["event_id"])

            key_q = {"market": d["market"], "variety": d["variety"], "source_mode": d["source_mode"]}
            prev_latest = latest_col.find_one(key_q) or {}
            prev_hi = float(prev_latest.get("highest_price_per_kg") or prev_latest.get("price_per_kg") or 0.0)
            cur_px = float(d["price_per_kg"])
            max_px = max(prev_hi, cur_px, float(d.get("max_price_per_kg") or cur_px))
            upd_doc = dict(d)
            upd_doc["highest_price_per_kg"] = round(max_px, 2)
            upd_doc["previous_price_per_kg"] = prev_latest.get("price_per_kg")
            latest_col.update_one(key_q, {"$set": upd_doc}, upsert=True)

            # Sync genuine live updates (amis-official-updates: Broker & Official Poll) into main MongoDB collections
            if d.get("kafka_topic") == "amis-official-updates" or d.get("source_mode") in ("MANUAL_OBSERVED_AUCTION", "AMIS_OFFICIAL_POLL"):
                s_date = str(d.get("source_date") or now_pkt[:10])
                try:
                    dt_parsed = dt.date.fromisoformat(s_date[:10])
                except Exception:
                    dt_parsed = dt.date.today()
                yr, mo = dt_parsed.year, dt_parsed.month
                lo_kg = float(d.get("min_price_per_kg") or cur_px)
                hi_kg = float(d.get("max_price_per_kg") or cur_px)
                sp_kg = round(max(0.0, hi_kg - lo_kg), 2)
                sp_pct = round((sp_kg / cur_px) * 100.0, 2) if cur_px > 0 else 0.0

                mango_doc = {
                    "event_id": d["event_id"],
                    "is_live_update": True,
                    "source_mode": d["source_mode"],
                    "local_time_pkt": d["local_time_pkt"],
                    "kafka_topic": d["kafka_topic"],
                    "kafka_partition": d["kafka_partition"],
                    "kafka_offset": d["kafka_offset"],
                    "location": {
                        "province": d.get("province") or "Punjab",
                        "district": d["market"],
                        "market": d["market"],
                        "market_id": "LIVE",
                    },
                    "commodity": {
                        "name": f"Mango({d['variety']})",
                        "variety": d["variety"],
                        "commodity_id": 48,
                    },
                    "temporal": {
                        "date": dt_parsed.isoformat(),
                        "year": yr,
                        "month": mo,
                        "season": classify_season_year_round(mo),
                    },
                    "prices": {
                        "min_kg": lo_kg,
                        "max_kg": hi_kg,
                        "fqp_kg": cur_px,
                        "spread_kg": sp_kg,
                        "spread_pct": sp_pct,
                        "unit_raw": "PKR/kg",
                        "fqp_raw_100kg": round(cur_px * 100.0, 2),
                    },
                    "arrival_quantity": d.get("quantity_kg"),
                    "sold_price_pkr": d.get("sold_price_pkr"),
                    "source": d.get("source") or "Broker_Live_Mandi_Update",
                }
                mango_col.update_one({"event_id": d["event_id"]}, {"$set": mango_doc}, upsert=True)

                ms = mkt_sum_col.find_one({"market": d["market"]})
                if ms and not already_seen:
                    old_n = int(ms.get("total_mango_obs", 0))
                    old_avg = float(ms.get("overall_avg_fqp_kg", cur_px))
                    new_n = old_n + 1
                    new_avg = round(((old_avg * old_n) + cur_px) / max(1, new_n), 2)
                    old_hi = max(
                        [float(v.get("max_kg", 0.0)) for v in ms.get("varieties", [])]
                        + [float(ms.get("live_highest_rate_kg", 0.0))]
                    )
                    mkt_sum_col.update_one(
                        {"market": d["market"]},
                        {
                            "$set": {
                                "total_mango_obs": new_n,
                                "overall_avg_fqp_kg": new_avg,
                                "live_last_rate_kg": cur_px,
                                "live_last_variety": d["variety"],
                                "live_highest_rate_kg": round(max(old_hi, hi_kg, cur_px), 2),
                                "live_updated_at": d["local_time_pkt"],
                                "live_last_event_id": d["event_id"],
                            },
                            "$inc": {"live_events_merged": 1},
                        },
                    )
                elif not ms:
                    mkt_sum_col.update_one(
                        {"market": d["market"]},
                        {
                            "$set": {
                                "market": d["market"],
                                "district": d["market"],
                                "province": "Punjab",
                                "total_mango_obs": 1,
                                "overall_avg_fqp_kg": cur_px,
                                "overall_std_fqp_kg": 0.0,
                                "live_last_rate_kg": cur_px,
                                "live_last_variety": d["variety"],
                                "live_highest_rate_kg": round(max(hi_kg, cur_px), 2),
                                "live_updated_at": d["local_time_pkt"],
                                "live_last_event_id": d["event_id"],
                                "live_events_merged": 1,
                                "varieties": [{
                                    "variety": d["variety"],
                                    "observations": 1,
                                    "avg_fqp_kg": cur_px,
                                    "min_kg": lo_kg,
                                    "max_kg": hi_kg,
                                    "avg_spread_pct": sp_pct,
                                }],
                            }
                        },
                        upsert=True,
                    )

        client.close()

        if existing_jsonl_ids:
            with jsonl_out.open("a", encoding="utf-8") as fj:
                for d in docs:
                    if d["event_id"] in existing_jsonl_ids:
                        fj.write(json.dumps(d) + "\n")

        last_d = docs[-1]
        write_heartbeat(hb_out, {
            "pid": os.getpid(),
            "mode": args.mode,
            "status": "RUNNING",
            "last_batch_id": int(batch_id),
            "last_batch_count": cnt,
            "last_event_id": last_d.get("event_id"),
            "last_market": last_d.get("market"),
            "last_variety": last_d.get("variety"),
            "last_price_per_kg": last_d.get("price_per_kg"),
            "last_topic": last_d.get("kafka_topic"),
            "last_partition": last_d.get("kafka_partition"),
            "last_offset": last_d.get("kafka_offset"),
            "updated_at": now_pkt,
            "hdfs_output": stream_hdfs_out,
            "mongodb_db": "bigdata_project",
        })
        refresh_streaming_metrics(metrics_out, stream_hdfs_out, ckpt_hdfs)

        agg = (
            batch_df.groupBy("kafka_topic", "market", "variety", "source_mode")
            .agg(
                F.count("*").alias("events"),
                F.round(F.avg("price_per_kg"), 2).alias("avg_kg"),
                F.round(F.min("price_per_kg"), 2).alias("min_kg"),
                F.round(F.max("price_per_kg"), 2).alias("max_kg"),
            )
            .orderBy(F.desc("events"))
        )
        agg.show(10, truncate=False)

    writer = (
        parsed_df.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", ckpt_hdfs)
    )

    if args.mode == "batch_verify":
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()
        hdfs_cnt = spark.read.parquet(stream_hdfs_out).count()
        refresh_streaming_metrics(metrics_out, stream_hdfs_out, ckpt_hdfs, hdfs_cnt=hdfs_cnt)
        m_data = json.loads(metrics_out.read_text(encoding="utf-8"))
        print(f"HDFS Streaming Events Persisted   : {hdfs_cnt:,}")
        print(f"MongoDB Live Events Persisted     : {m_data.get('mongodb_persisted_events', 0):,}")
        print(f"Saved streaming metrics           -> {metrics_out}")
    else:
        query = writer.trigger(processingTime="2 seconds").start()
        query.awaitTermination()

    print("=================================================================")
    spark.stop()


if __name__ == "__main__":
    main()
