#!/usr/bin/env python3
"""
Stage 3: PySpark RDD + DataFrame Cleaning & Feature Engineering
- Reads untouched raw AMIS Punjab CSV directly from Hadoop HDFS.
- Part A: Demonstrates Spark RDD transformations (mapPartitions, filter, map, reduceByKey) & actions.
- Part B: Demonstrates Spark DataFrame schema enforcement, quality audit, deduplication,
  clerical typo filtering (min>=500, max<=60000, max/min<=5.0, Mango min>=1500 PKR/100kg),
  explicit PKR/100kg -> PKR/kg unit normalization, NULL-preserving arrival_quantity, and
  canonical spelling mapping (Mango(Anwer Ratol) -> Anwar Ratol, Chounsa -> Chaunsa, Desahri -> Dusehri).
"""
import csv
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


def main():
    user = os.environ.get("USER", "abubakar")
    hdfs_base = f"hdfs://localhost:9000/user/{user}/bigdata_project"
    raw_hdfs = f"{hdfs_base}/raw/amis_punjab_raw.csv"
    all_out = f"{hdfs_base}/processed/all_commodities"
    mango_out = f"{hdfs_base}/processed/mango_prices"
    hive_flat_out = f"{hdfs_base}/hive_data/mango_prices_flat"

    project_root = Path(__file__).resolve().parent.parent
    local_mango_csv = project_root / "data" / "processed" / "mango_cleaned.csv"
    metrics_out = project_root / "output" / "metrics" / "03_cleaning_summary.json"
    local_mango_csv.parent.mkdir(parents=True, exist_ok=True)
    metrics_out.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BigDataProject_Stage3_Cleaning")
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext

    print("=================================================================")
    print("Big Data Project - Stage 3: PySpark RDD & DataFrame Data Cleaning")
    print("=================================================================")

    # PART A: SPARK RDD API DEMONSTRATION
    print("\n--- [PART A] SPARK RDD API AUDIT & TRANSFORMATIONS ---")
    raw_rdd = sc.textFile(raw_hdfs)
    header_line = raw_rdd.first()
    data_rdd = raw_rdd.filter(lambda ln: ln != header_line and ln.strip() != "")

    def parse_partition(lines):
        reader = csv.reader(lines)
        for row in reader:
            if len(row) >= 13:
                yield row

    parsed_rdd = data_rdd.mapPartitions(parse_partition).cache()
    rdd_total = parsed_rdd.count()
    rdd_mango = parsed_rdd.filter(lambda r: "mango" in r[6].lower()).count()

    top_comm_rdd = (
        parsed_rdd.map(lambda r: (r[6], 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(8, key=lambda x: -x[1])
    )
    top_mkt_rdd = (
        parsed_rdd.filter(lambda r: "mango" in r[6].lower())
        .map(lambda r: (r[3], 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(8, key=lambda x: -x[1])
    )
    parsed_rdd.unpersist()

    print(f"RDD Total Valid CSV Records  : {rdd_total:,}")
    print(f"RDD Filtered Mango Records   : {rdd_mango:,}")
    print("RDD Top Commodities (reduceByKey):")
    for k, v in top_comm_rdd:
        print(f"  {k:28s}: {v:,}")
    print("RDD Top Mango Mandis (reduceByKey):")
    for k, v in top_mkt_rdd:
        print(f"  {k:28s}: {v:,}")

    # PART B: SPARK DATAFRAME API SCHEMA, AUDIT & CLEANING
    print("\n--- [PART B] SPARK DATAFRAME SCHEMA, VERACITY FILTERING & CLEANING ---")
    raw_schema = T.StructType([
        T.StructField("date", T.StringType(), True),
        T.StructField("province", T.StringType(), True),
        T.StructField("district", T.StringType(), True),
        T.StructField("market", T.StringType(), True),
        T.StructField("market_id", T.StringType(), True),
        T.StructField("commodity_id", T.IntegerType(), True),
        T.StructField("commodity", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("min_price", T.DoubleType(), True),
        T.StructField("max_price", T.DoubleType(), True),
        T.StructField("fqp", T.DoubleType(), True),
        T.StructField("arrival_quantity", T.DoubleType(), True),
        T.StructField("unit", T.StringType(), True),
        T.StructField("source", T.StringType(), True),
        T.StructField("extracted_at", T.StringType(), True),
    ])

    df_raw = spark.read.option("header", True).schema(raw_schema).csv(raw_hdfs).cache()
    df_raw.printSchema()
    raw_count = df_raw.count()

    null_qty_count = df_raw.filter(F.col("arrival_quantity").isNull()).count()
    df_dedup = df_raw.dropDuplicates(["date", "market", "commodity_id"])
    dedup_count = df_dedup.count()
    dups_removed = raw_count - dedup_count

    # Filter non-positive + real AMIS clerical-entry price typos
    df_valid = (
        df_dedup
        .withColumn("date", F.to_date(F.col("date"), "yyyy-MM-dd"))
        .withColumn("is_mango_raw", F.lower(F.col("commodity")).contains("mango"))
        .filter(
            F.col("date").isNotNull()
            & F.col("market").isNotNull()
            & F.col("commodity").isNotNull()
            & F.col("fqp").isNotNull() & (F.col("fqp") > 0)
            & F.col("min_price").isNotNull() & (F.col("min_price") >= 500.0)
            & F.col("max_price").isNotNull() & (F.col("max_price") <= 60000.0)
            & (F.col("min_price") <= F.col("max_price"))
            & ((F.col("max_price") / F.col("min_price")) <= 5.0)
            & (~F.col("is_mango_raw") | (F.col("min_price") >= 1500.0))
        )
        .drop("is_mango_raw")
    )

    df_clean = (
        df_valid
        .withColumnRenamed("min_price", "min_price_raw")
        .withColumnRenamed("max_price", "max_price_raw")
        .withColumnRenamed("fqp", "fqp_raw")
        .withColumn("min_price_per_kg", F.when(F.col("unit") == "PKR/100kg", F.round(F.col("min_price_raw") / 100.0, 2)).otherwise(F.lit(None).cast("double")))
        .withColumn("max_price_per_kg", F.when(F.col("unit") == "PKR/100kg", F.round(F.col("max_price_raw") / 100.0, 2)).otherwise(F.lit(None).cast("double")))
        .withColumn("fqp_per_kg", F.when(F.col("unit") == "PKR/100kg", F.round(F.col("fqp_raw") / 100.0, 2)).otherwise(F.lit(None).cast("double")))
        .withColumn("price_spread_per_kg", F.round(F.col("max_price_per_kg") - F.col("min_price_per_kg"), 2))
        .withColumn("spread_pct", F.when(F.col("fqp_per_kg") > 0, F.round((F.col("price_spread_per_kg") / F.col("fqp_per_kg")) * 100.0, 2)).otherwise(F.lit(0.0)))
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("day_of_year", F.dayofyear("date"))
        .withColumn(
            "season",
            F.when(F.col("month").isin(4, 5), "Early Harvest (Apr-May)")
            .when(F.col("month").isin(6, 7), "Peak Harvest (Jun-Jul)")
            .when(F.col("month").isin(8, 9), "Mid-Late Harvest (Aug-Sep)")
            .otherwise("Off-Season / Late (Oct-Mar)")
        )
        .withColumn("is_mango", F.lower(F.col("commodity")).contains("mango"))
        .withColumn(
            "mango_variety",
            F.when(F.lower(F.col("commodity")).contains("chounsa") | F.lower(F.col("commodity")).contains("chaunsa"), "Chaunsa")
            .when(F.lower(F.col("commodity")).contains("ratol"), "Anwar Ratol")
            .when(F.lower(F.col("commodity")).contains("sindhri"), "Sindhri")
            .when(F.lower(F.col("commodity")).contains("desahri") | F.lower(F.col("commodity")).contains("dusehri"), "Dusehri")
            .when(F.lower(F.col("commodity")).contains("desi"), "Mango Desi")
            .when(F.lower(F.col("commodity")).contains("malda"), "Malda")
            .when(F.lower(F.col("commodity")).contains("saharni"), "Saharni")
            .otherwise("Non-Mango")
        )
        .cache()
    )

    clean_count = df_clean.count()
    typos_removed = dedup_count - clean_count
    df_mango = df_clean.filter(F.col("is_mango")).cache()
    mango_clean_count = df_mango.count()
    df_raw.unpersist()

    print(f"Raw DataFrame Rows           : {raw_count:,}")
    print(f"Duplicates Removed           : {dups_removed:,}")
    print(f"Clerical Price Typos Dropped : {typos_removed:,} (e.g. min<500 or max>60000 or max/min>5)")
    print(f"Null Arrival Qty Preserved   : {null_qty_count:,} (kept strictly as SQL NULL)")
    print(f"Cleaned All-Commodity Rows   : {clean_count:,}")
    print(f"Cleaned Mango Subset Rows    : {mango_clean_count:,}")
    print("Canonical Variety Mapping    : Mango(Anwer Ratol)->Anwar Ratol, Mango(Chounsa)->Chaunsa, Mango(Desahri)->Dusehri")

    var_stats = (
        df_mango.groupBy("mango_variety")
        .agg(
            F.count("*").alias("observations"),
            F.countDistinct("market").alias("markets"),
            F.round(F.avg("fqp_per_kg"), 2).alias("avg_fqp_kg"),
            F.round(F.min("min_price_per_kg"), 2).alias("min_kg"),
            F.round(F.max("max_price_per_kg"), 2).alias("max_kg"),
        )
        .orderBy(F.desc("observations"))
    )
    print("\nCleaned Mango Summary by Canonical Variety (PKR/kg):")
    var_stats.show(truncate=False)

    print(f"Writing All-Commodity Parquet -> {all_out}")
    df_clean.coalesce(4).write.mode("overwrite").partitionBy("year").parquet(all_out)

    print(f"Writing Mango-Only Parquet    -> {mango_out}")
    df_mango.coalesce(2).write.mode("overwrite").partitionBy("year").parquet(mango_out)

    print(f"Writing Hive Flat Parquet     -> {hive_flat_out}")
    (
        df_mango
        .select(
            F.col("date").cast("string").alias("obs_date"),
            "province",
            "district",
            "market",
            "commodity",
            "mango_variety",
            "min_price_per_kg",
            "max_price_per_kg",
            "fqp_per_kg",
            "price_spread_per_kg",
            "spread_pct",
            "arrival_quantity",
            "unit",
            "year",
            "month",
            "season",
        )
        .coalesce(1)
        .write.mode("overwrite")
        .parquet(hive_flat_out)
    )

    print(f"Exporting Local Cleaned Mango CSV -> {local_mango_csv}")
    df_mango.orderBy("date", "market", "mango_variety").toPandas().to_csv(local_mango_csv, index=False)

    summary = {
        "raw_rows": int(raw_count),
        "rdd_total_rows": int(rdd_total),
        "rdd_mango_rows": int(rdd_mango),
        "duplicates_removed": int(dups_removed),
        "invalid_anomalies_removed": int(typos_removed),
        "null_arrival_qty_preserved": int(null_qty_count),
        "clean_all_rows": int(clean_count),
        "clean_mango_rows": int(mango_clean_count),
        "unique_markets_all": int(df_clean.select("market").distinct().count()),
        "unique_markets_mango": int(df_mango.select("market").distinct().count()),
        "unique_commodities": int(df_clean.select("commodity").distinct().count()),
        "mango_varieties": [r["mango_variety"] for r in var_stats.collect()],
        "variety_summary": [r.asDict() for r in var_stats.collect()],
        "canonical_mapping": {
            "Mango(Anwer Ratol)": "Anwar Ratol",
            "Mango(Chounsa)": "Chaunsa",
            "Mango(Desahri)": "Dusehri",
        },
        "hdfs_all_parquet": all_out,
        "hdfs_mango_parquet": mango_out,
        "hdfs_hive_flat_parquet": hive_flat_out,
    }
    metrics_out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nCleaning metrics saved to {metrics_out}")
    print("=================================================================")
    spark.stop()


if __name__ == "__main__":
    main()
