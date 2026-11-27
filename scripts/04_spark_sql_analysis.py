#!/usr/bin/env python3
"""
Stage 4 (Part 1): Spark SQL Analytical Queries (Q1, Q2, Q3)
Reads cleaned HDFS Parquet data, executes Q1-Q3 mapped to the 3 analytical questions,
saves formatted CSV/JSON outputs and prints structured tables for verification.
"""
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession


def run_and_save(spark, sql_path: Path, label: str, csv_dir: Path) -> list:
    sql_text = sql_path.read_text(encoding="utf-8")
    print(f"\n--- {label} ({sql_path.name}) ---")
    df = spark.sql(sql_text)
    df.show(25, truncate=False)
    rows = [r.asDict(recursive=True) for r in df.collect()]
    df.toPandas().to_csv(csv_dir / f"{sql_path.stem}.csv", index=False)
    return rows


def main():
    user = os.environ.get("USER", "abubakar")
    hdfs_base = f"hdfs://localhost:9000/user/{user}/bigdata_project"
    project_root = Path(__file__).resolve().parent.parent
    sql_dir = project_root / "queries" / "spark_sql"
    csv_dir = project_root / "output" / "sql_results" / "spark_sql"
    json_out = project_root / "output" / "metrics" / "04_spark_sql_results.json"
    csv_dir.mkdir(parents=True, exist_ok=True)
    json_out.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BigDataProject_Stage4_SparkSQL")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=================================================================")
    print("Big Data Project - Stage 4(a): Spark SQL Analytical Queries Q1-Q3")
    print("=================================================================")

    mango_df = spark.read.parquet(f"{hdfs_base}/processed/mango_prices")
    all_df = spark.read.parquet(f"{hdfs_base}/processed/all_commodities")
    mango_df.createOrReplaceTempView("mango_prices")
    all_df.createOrReplaceTempView("all_mandi_prices")

    q1 = run_and_save(spark, sql_dir / "q1_market_variety_prices.sql", "QUERY 1 (Q1): Highest & Lowest Priced Mandis by Variety", csv_dir)
    q2 = run_and_save(spark, sql_dir / "q2_monthly_yearly_trends.sql", "QUERY 2 (Q2): Monthly & Yearly Seasonal Mango Price Trends", csv_dir)
    q3 = run_and_save(spark, sql_dir / "q3_price_volatility.sql", "QUERY 3 (Q3): Market & Variety Price Volatility Ranking", csv_dir)

    # Also compute concise yearly summary for reporting
    yearly_df = spark.sql("""
        SELECT year, COUNT(*) AS observations, COUNT(DISTINCT market) AS markets,
               ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
               ROUND(MIN(min_price_per_kg), 2) AS min_kg,
               ROUND(MAX(max_price_per_kg), 2) AS max_kg
        FROM mango_prices
        GROUP BY year
        ORDER BY year ASC
    """)
    print("\n--- Yearly Mango Price Summary ---")
    yearly_df.show(truncate=False)

    payload = {
        "q1_market_variety_extremes": q1,
        "q2_monthly_yearly_trends": q2,
        "q3_volatility_top20": q3,
        "yearly_summary": [r.asDict(recursive=True) for r in yearly_df.collect()],
    }
    json_out.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    print(f"Saved Spark SQL results -> {json_out}")
    print("=================================================================")
    spark.stop()


if __name__ == "__main__":
    main()