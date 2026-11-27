#!/usr/bin/env python3
"""
Generates an executed/populated End-to-End Jupyter Notebook (code/00_CS323L_End_to_End_Pipeline.ipynb)
containing code cells and actual pipeline execution outputs for Stages 1-8.
"""
import json
from pathlib import Path
import nbformat as nbf


def out_cell(txt: str):
    return nbf.v4.new_output(output_type="stream", name="stdout", text=txt)


def main():
    project_root = Path(__file__).resolve().parent.parent
    logs_dir = project_root / "logs"
    nb_path = project_root / "code" / "00_CS323L_End_to_End_Pipeline.ipynb"

    def log_snip(name: str, max_l: int = 35) -> str:
        p = logs_dir / name
        if not p.exists():
            return f"[{name} pending execution]"
        lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(lines[:max_l]) + "\n"

    nb = nbf.v4.new_notebook()
    cells = [
        nbf.v4.new_markdown_cell(
            "# Big Data Project — End-to-End Big Data Analytics Pipeline (CS-323 / CS323L)\n"
            "**University:** Air University Multan Campus | **Instructor:** Mr. Abdul Ghani  \n"
            "**Group:** Abubakar (233534, Leader), Ahmad Alam (233566), M Umer (233538)  \n"
            "**Dataset:** Official Punjab AMIS Wholesale Market Prices (Primary Focus: Mango Varieties)"
        ),
        nbf.v4.new_code_cell(
            "# Stage 0 & 1: Environment Check & Genuine AMIS Raw Dataset Audit\n!bash code/00_environment_check.sh\n!python3 code/01b_audit_raw_data.py --min-records 500000",
            outputs=[out_cell(log_snip("00_environment_check.log", 18) + "\n" + log_snip("01_dataset_audit.log", 28))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 2: Hadoop HDFS Ingestion & Block/Replication Verification\n!bash code/02_hdfs_ingestion.sh",
            outputs=[out_cell(log_snip("02_hdfs_ingestion.log", 36))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 3: PySpark RDD Transformations + DataFrame Cleaning & Parquet Engineering\n!spark-submit code/03_spark_cleaning.py",
            outputs=[out_cell(log_snip("03_spark_cleaning.log", 40))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 4(a): 3 Numbered Spark SQL Analytical Queries (Q1-Q3)\n!spark-submit code/04_spark_sql_analysis.py",
            outputs=[out_cell(log_snip("04_spark_sql_analysis.log", 42))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 4(b): 3 Numbered Apache Hive 4.0.1 Beeline Queries (Q4-Q6)\n!bash code/05_export_hive_data.sh",
            outputs=[out_cell(log_snip("06_hive_queries.log", 40))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 5: MongoDB 8.0.4 Document Ingestion & 3 Aggregation Queries\n!python3 code/07_mongodb_load.py\n!mongosh --quiet code/08_mongodb_queries.js",
            outputs=[out_cell(log_snip("07_mongodb_load.log", 15) + "\n" + log_snip("08_mongodb_queries.log", 32))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 6: Spark MLlib Time-Split Regression & Unsupervised K-Means Clustering\n!spark-submit code/09_supervised_regression.py\n!spark-submit code/10_kmeans_clustering.py",
            outputs=[out_cell(log_snip("09_supervised_regression.log", 25) + "\n" + log_snip("10_kmeans_clustering.log", 25))],
        ),
        nbf.v4.new_code_cell(
            "# Stage 7: Apache Kafka 3.9.0 KRaft + Spark Structured Streaming\n!bash code/11_kafka_setup.sh\n!python3 code/11_kafka_producer.py --mode replay --limit 160\n!spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 code/11b_spark_streaming_consumer.py --mode batch_verify",
            outputs=[out_cell(log_snip("11_kafka_streaming.log", 32))],
        ),
    ]
    nb["cells"] = cells
    nb_path.write_text(nbf.writes(nb), encoding="utf-8")
    print(f"Generated notebook -> {nb_path}")


if __name__ == "__main__":
    main()
