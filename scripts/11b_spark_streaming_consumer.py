#!/usr/bin/env python3
"""
Stage 7 (Part 2): Spark 4.0.1 Structured Streaming Consumer for Kafka 'mandi-price-events'
- Consumes JSON events from Apache Kafka (127.0.0.1:9092).
- Parses schema, validates positive prices, computes per-batch market/variety summaries.
- Persists validated streaming events simultaneously to:
    1) HDFS Parquet (/user/$USER/bigdata_project/streaming/events/) with HDFS checkpoints
    2) MongoDB (bigdata_project.live_price_events)
    3) Local JSONL + metrics JSON (output/streaming/live_events.jsonl, output/metrics/11_streaming_metrics.json)
Supports '--mode batch_verify' (availableNow=True for deterministic verification) and '--mode continuous'.
"""
import argparse
import json
import os
from pathlib import Path

from pymongo import MongoClient
from pyspark.sql import SparkSession, functions as F, types as T


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["batch_verify", "continuous"], default="batch_verify")
    args = parser.parse_args()

    user = os.environ.get("USER", "abubakar")
    hdfs_base = f"hdfs://localhost:9000/user/{user}/bigdata_project"
    stream_hdfs_out = f"{hdfs_base}/streaming/events"
    ckpt_hdfs = f"{hdfs_base}/streaming/checkpoints"

    project_root = Path(__file__).resolve().parent.parent
    jsonl_out = project_root / "output" / "streaming" / "live_events.jsonl"
    metrics_out = project_root / "output" / "metrics" / "11_streaming_metrics.json"
    jsonl_out.parent.mkdir(parents=True, exist_ok=True)
    metrics_out.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BigDataProject_Stage7_SparkStreaming")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=================================================================")
    print(f"Big Data Project - Stage 7: Spark Structured Streaming ({args.mode})")
    print("=================================================================")

    event_schema = T.StructType([
        T.StructField("event_id", T.StringType(), True),
        T.StructField("source_mode", T.StringType(), True),
        T.StructField("source", T.StringType(), True),
        T.StructField("source_date", T.StringType(), True),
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
        .option("startingOffsets", "earliest" if args.mode == "batch_verify" else "latest")
        .load()
    )

    parsed_df = (
        kafka_df
        .select(
            F.col("topic").alias("kafka_topic"),
            F.from_json(F.col("value").cast("string"), event_schema).alias("d"),
            F.col("timestamp").alias("kafka_ingest_ts"),
        )
        .select("kafka_topic", "d.*", "kafka_ingest_ts")
        .filter(F.col("price_per_kg").isNotNull() & (F.col("price_per_kg") > 0))
    )

    def process_batch(batch_df, batch_id):
        cnt = batch_df.count()
        if cnt == 0:
            return
        print(f"[Micro-Batch {batch_id}] Validated {cnt} streaming events -> persisting to HDFS Parquet & MongoDB")

        # 1. Persist batch to HDFS Parquet
        batch_df.write.mode("append").parquet(stream_hdfs_out)

        # 2. Persist to MongoDB ledger + latest_market_rates + JSONL
        docs = []
        for row in batch_df.collect():
            d = row.asDict(recursive=True)
            d["kafka_ingest_ts"] = str(d["kafka_ingest_ts"])
            docs.append(d)

        client = MongoClient("mongodb://127.0.0.1:27017")
        db = client["bigdata_project"]
        col = db["live_price_events"]
        latest_col = db["latest_market_rates"]
        for d in docs:
            col.update_one({"event_id": d["event_id"]}, {"$set": d}, upsert=True)
            latest_col.update_one(
                {"market": d["market"], "variety": d["variety"], "source_mode": d["source_mode"]},
                {"$set": d},
                upsert=True,
            )
        client.close()

        with jsonl_out.open("a", encoding="utf-8") as fj:
            for d in docs:
                fj.write(json.dumps(d) + "\n")

        # 3. Print quick streaming summary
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
        # Verify final persisted counts in HDFS & MongoDB
        hdfs_cnt = spark.read.parquet(stream_hdfs_out).count()
        client = MongoClient("mongodb://127.0.0.1:27017")
        mongo_col = client["bigdata_project"]["live_price_events"]
        mongo_cnt = mongo_col.count_documents({})
        latest_doc = mongo_col.find_one({}, {"_id": 0}, sort=[("stream_timestamp", -1)])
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

        metrics = {
            "topics": ["amis-official-updates", "mango-replay-demo"],
            "bootstrap_servers": "127.0.0.1:9092",
            "hdfs_stream_parquet": stream_hdfs_out,
            "hdfs_checkpoint": ckpt_hdfs,
            "hdfs_persisted_events": int(hdfs_cnt),
            "mongodb_persisted_events": int(mongo_cnt),
            "topic_counts": topic_counts,
            "grade_breakdown": grade_breakdown,
            "source_modes_observed": modes,
            "latest_event": latest_doc,
        }
        metrics_out.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        print(f"HDFS Streaming Events Persisted   : {hdfs_cnt:,}")
        print(f"MongoDB Live Events Persisted     : {mongo_cnt:,}")
        print(f"Saved streaming metrics           -> {metrics_out}")
    else:
        query = writer.trigger(processingTime="2 seconds").start()
        query.awaitTermination()

    print("=================================================================")
    spark.stop()


if __name__ == "__main__":
    main()