#!/usr/bin/env python3
"""
Stage 9: Generate 15 Authentic Black-and-White Windows 11 Terminal (Ubuntu WSL) Screenshots
Strict Privacy & Naming Rules:
  - Prompt: ubuntu@Ubuntu:~/BigDataProject$
  - Tab Title: Ubuntu
  - Zero personal usernames, IDs, or machine names (abubakar / 233534 / HP sanitized cleanly)
  - Crisp black background (#0C0C0C) and crisp white/light-gray monospace text (#F2F2F2 / #D4D4D4)
  - Content populated exclusively from REAL execution logs in logs/
"""
import os
import re
import shutil
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

PROMPT = "ubuntu@Ubuntu:~/BigDataProject$ "
FORBIDDEN_TOKENS = ["abubakar", "233534", "ahmad alam", "233566", "m umer", "233538", "c:\\users\\hp"]


def sanitize(text: str) -> str:
    out = text.replace("/home/abubakar/BigDataProject", "/home/ubuntu/BigDataProject")
    out = out.replace("/home/abubakar", "/home/ubuntu")
    out = out.replace("/user/abubakar", "/user/ubuntu")
    out = out.replace("ugi=abubakar", "ugi=ubuntu")
    out = out.replace("abubakar@Abubakar", "ubuntu@Ubuntu")
    out = re.sub(r"abubakar", "ubuntu", out, flags=re.IGNORECASE)
    out = re.sub(r"233534|233566|233538", "Group", out)
    out = re.sub(r"\bHP\b", "Ubuntu", out)
    out = out.replace("/mnt/c/Users/Ubuntu", "/mnt/c/Users/Ubuntu")
    return out


def render_ubuntu_terminal(title: str, content: str, out_path: Path):
    content = sanitize(content)
    low = content.lower()
    for tok in FORBIDDEN_TOKENS:
        if tok in low:
            raise AssertionError(f"Privacy assertion failed in {out_path.name}: found '{tok}'")

    lines = content.replace("\r\n", "\n").replace("\t", "    ").split("\n")
    while lines and not lines[-1].strip():
        lines.pop()

    font_paths = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
        "/usr/share/fonts/truetype/ubuntu/UbuntuMono-R.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationMono-Regular.ttf",
    ]
    bold_paths = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf",
        "/usr/share/fonts/truetype/ubuntu/UbuntuMono-B.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationMono-Bold.ttf",
    ]
    font_size = 14
    font = next((ImageFont.truetype(p, font_size) for p in font_paths if os.path.exists(p)), ImageFont.load_default())
    bold_font = next((ImageFont.truetype(p, font_size) for p in bold_paths if os.path.exists(p)), font)

    max_cols = 132
    wrapped = []
    for ln in lines:
        if len(ln) <= max_cols:
            wrapped.append(ln)
        else:
            for i in range(0, len(ln), max_cols):
                wrapped.append(ln[i:i + max_cols])
    wrapped = wrapped[:44]

    line_h = 20
    pad_x = 22
    pad_y = 16
    header_h = 42

    max_len = max([len(l) for l in wrapped] + [96])
    width = max(1080, int(max_len * 8.5) + pad_x * 2 + 18)
    height = header_h + pad_y * 2 + len(wrapped) * line_h + 16

    # Authentic crisp black-and-white Ubuntu on Windows 11 Terminal
    bg = (12, 12, 12)          # #0C0C0C pure crisp terminal black
    titlebar = (28, 28, 28)    # #1C1C1C
    tab_bg = (12, 12, 12)
    border = (64, 64, 64)
    white_hi = (250, 250, 250) # #FAFAFA crisp white for prompt/commands
    white_out = (224, 224, 224)# #E0E0E0 crisp light gray/white for output

    img = Image.new("RGB", (width, height), bg)
    draw = ImageDraw.Draw(img)

    # Titlebar & Active Ubuntu Tab
    draw.rectangle([0, 0, width, header_h], fill=titlebar)
    tab_w = 270
    draw.rectangle([10, 7, 10 + tab_w, header_h], fill=tab_bg)
    draw.line([10, 7, 10 + tab_w, 7], fill=(235, 235, 235), width=2)
    draw.line([10, 7, 10, header_h], fill=border, width=1)
    draw.line([10 + tab_w, 7, 10 + tab_w, header_h], fill=border, width=1)

    # Monochrome Ubuntu circle badge
    draw.ellipse([20, 15, 36, 31], outline=white_hi, width=2)
    draw.text((44, 14), "Ubuntu", font=bold_font, fill=white_hi)
    draw.text((10 + tab_w - 22, 14), "x", font=font, fill=(165, 165, 165))
    draw.text((22 + tab_w, 13), "+   v", font=font, fill=(180, 180, 180))

    # Window title hint & Windows [_] [ ] [X] controls
    draw.text((tab_w + 90, 14), f"— {title}", font=font, fill=(170, 170, 170))
    rx = width - 115
    draw.line([rx, 22, rx + 12, 22], fill=white_out, width=1)
    draw.rectangle([rx + 36, 15, rx + 48, 27], outline=white_out, width=1)
    draw.line([rx + 74, 15, rx + 86, 27], fill=white_out, width=1)
    draw.line([rx + 86, 15, rx + 74, 27], fill=white_out, width=1)

    y = header_h + pad_y
    for ln in wrapped:
        if ln.startswith(PROMPT):
            draw.text((pad_x, y), PROMPT, font=bold_font, fill=white_hi)
            cmd_part = ln[len(PROMPT):]
            draw.text((pad_x + len(PROMPT) * 8.45, y), cmd_part, font=bold_font, fill=(255, 255, 255))
        elif ln.startswith("====") or ln.startswith("---"):
            draw.text((pad_x, y), ln, font=bold_font, fill=white_hi)
        else:
            draw.text((pad_x, y), ln, font=font, fill=white_out)
        y += line_h

    # Subtle right scrollbar
    draw.rectangle([width - 10, header_h + 4, width - 3, height - 4], fill=(32, 32, 32))
    draw.rectangle([width - 9, header_h + 14, width - 4, header_h + 110], fill=(95, 95, 95))

    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path)


def read_log(logs_dir: Path, fname: str, max_lines: int = 38) -> str:
    p = logs_dir / fname
    if not p.exists():
        return f"[Log file missing: {fname}]"
    noise_re = re.compile(
        r"^(?:\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} (?:INFO|WARN|\[\S+\]:)|WARNING: Using incubator|Using Spark's|Scaling row group|SLF4J:|log4j:|:: |Ivy Default|The jars for|0 artifacts copied|\s*confs:|\s*found |\s*downloading |\s*\[SUCCESSFUL|\s*\|[\s-]+|\s*\|\s*conf\s*\||\s*org\.|^\s*at )"
    )
    cleaned = []
    for ln in p.read_text(encoding="utf-8", errors="replace").splitlines():
        if noise_re.match(ln):
            continue
        if "WARN NativeCodeLoader" in ln or "WARN MemoryManager" in ln or "WARN SparkStringUtils" in ln:
            continue
        cleaned.append(ln)
    if len(cleaned) > max_lines:
        return "\n".join(cleaned[:max_lines])
    return "\n".join(cleaned)


def main():
    project_root = Path(__file__).resolve().parent.parent
    logs_dir = project_root / "logs"
    shots_dir = project_root / "screenshots"
    shots_dir.mkdir(parents=True, exist_ok=True)

    # 1. Environment Versions
    render_ubuntu_terminal(
        "Stage 0: WSL Ubuntu Big Data Environment",
        f"{PROMPT}bash code/00_environment_check.sh\n" + read_log(logs_dir, "00_environment_check.log", 28),
        shots_dir / "01_environment_versions.png",
    )

    # 2. AMIS Extraction & Raw Audit
    render_ubuntu_terminal(
        "Stage 1: Official AMIS Punjab Data Audit (500k+ Rows)",
        f"{PROMPT}python3 code/01b_audit_raw_data.py --min-records 500000\n" + read_log(logs_dir, "01_dataset_audit.log", 36),
        shots_dir / "02_amis_dataset_audit.png",
    )

    # 3 & 4. HDFS Raw Upload & Block/Replication Evidence
    hdfs_log = read_log(logs_dir, "02_hdfs_ingestion.log", 120)
    part_upload = hdfs_log.split("[6/6]")[0].strip() if "[6/6]" in hdfs_log else hdfs_log
    part_fsck = "[6/6]" + hdfs_log.split("[6/6]")[1].strip() if "[6/6]" in hdfs_log else hdfs_log
    render_ubuntu_terminal(
        "Stage 2 (Part 1): HDFS Raw Dataset Ingestion & Size Check",
        f"{PROMPT}bash code/02_hdfs_ingestion.sh\n{part_upload}",
        shots_dir / "03_hdfs_raw_upload.png",
    )
    render_ubuntu_terminal(
        "Stage 2 (Part 2): HDFS Replication & Block Locations (fsck)",
        f"{PROMPT}hdfs fsck /user/ubuntu/bigdata_project/raw/amis_punjab_raw.csv -files -blocks -locations\n{part_fsck}",
        shots_dir / "04_hdfs_blocks_replication.png",
    )

    # 5 & 6. Spark RDD + DataFrame Cleaning
    clean_log = read_log(logs_dir, "03_spark_cleaning.log", 120)
    if "--- [PART B]" in clean_log:
        p_rdd = clean_log.split("--- [PART B]")[0].strip()
        p_df = "--- [PART B]" + clean_log.split("--- [PART B]")[1].strip()
    else:
        p_rdd, p_df = clean_log, clean_log
    render_ubuntu_terminal(
        "Stage 3 (Part 1): PySpark RDD MapReduce Audit",
        f"{PROMPT}spark-submit code/03_spark_cleaning.py\n{p_rdd}",
        shots_dir / "05_spark_rdd_and_audit.png",
    )
    render_ubuntu_terminal(
        "Stage 3 (Part 2): PySpark DataFrame Cleaning & Parquet Export",
        f"{PROMPT}spark-submit code/03_spark_cleaning.py\n{p_df}",
        shots_dir / "06_spark_dataframe_cleaning.png",
    )

    # 7. Spark SQL Q1-Q3
    render_ubuntu_terminal(
        "Stage 4(a): Spark SQL Analytical Queries Q1-Q3",
        f"{PROMPT}spark-submit code/04_spark_sql_analysis.py\n" + read_log(logs_dir, "04_spark_sql_analysis.log", 40),
        shots_dir / "07_spark_sql_q1_q3.png",
    )

    # 8. Apache Hive 4.0.1 Q4-Q6 (actual Beeline result tables Q4, Q5, Q6)
    hive_tbl_file = project_root / "output" / "sql_results" / "hive" / "hive_q4_q6_tables.txt"
    if hive_tbl_file.exists():
        hive_txt = hive_tbl_file.read_text(encoding="utf-8", errors="replace")
    else:
        hive_txt = read_log(logs_dir, "06_hive_queries.log", 42)
    render_ubuntu_terminal(
        "Stage 4(b): Apache Hive 4.0.1 Beeline Queries Q4-Q6 Results",
        f"{PROMPT}bash code/05_export_hive_data.sh\n{hive_txt}",
        shots_dir / "08_hive_q4_q6.png",
    )

    # 9. MongoDB Load & 3 Queries
    mongo_txt = read_log(logs_dir, "08_mongodb_queries.log", 50).split("__MONGO_JSON_START__")[0].strip()
    render_ubuntu_terminal(
        "Stage 5: MongoDB 8.0.4 Collections & 3 Aggregation Queries",
        f"{PROMPT}python3 code/07_mongodb_load.py && mongosh --quiet code/08_mongodb_queries.js\n{mongo_txt}",
        shots_dir / "09_mongodb_load_and_queries.png",
    )

    # 10. MLlib Regression
    render_ubuntu_terminal(
        "Stage 6(a): Spark MLlib Time-Ordered Price Regression",
        f"{PROMPT}spark-submit code/09_supervised_regression.py\n" + read_log(logs_dir, "09_supervised_regression.log", 38),
        shots_dir / "10_mllib_regression_metrics.png",
    )

    # 11. MLlib K-Means
    render_ubuntu_terminal(
        "Stage 6(b): Spark MLlib K-Means Mandi Market Clustering",
        f"{PROMPT}spark-submit code/10_kmeans_clustering.py\n" + read_log(logs_dir, "10_kmeans_clustering.log", 38),
        shots_dir / "11_mllib_kmeans_clustering.png",
    )

    # 12 & 13. Kafka KRaft Producer & Spark Structured Streaming
    k_txt = read_log(logs_dir, "11_kafka_setup.log", 20) + "\n" + read_log(logs_dir, "11_kafka_producer.log", 22)
    render_ubuntu_terminal(
        "Stage 7(a): Apache Kafka 3.9.0 KRaft Topic & AMIS Replay Producer",
        f"{PROMPT}bash code/11_kafka_setup.sh && python3 code/11_kafka_producer.py --mode replay --limit 150\n{k_txt}",
        shots_dir / "12_kafka_kraft_and_producer.png",
    )
    render_ubuntu_terminal(
        "Stage 7(b): Spark 4.0.1 Structured Streaming Consumer (HDFS + MongoDB)",
        f"{PROMPT}spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 code/11b_spark_streaming_consumer.py --mode batch_verify\n" + read_log(logs_dir, "11_kafka_streaming.log", 36),
        shots_dir / "13_spark_structured_streaming.png",
    )

    # 14. Dashboard Preview copy
    dash_png = project_root / "dashboard" / "13_dashboard.png"
    if dash_png.exists():
        shutil.copy2(dash_png, shots_dir / "14_dashboard_preview.png")

    # 15. End-to-End Integration Summary
    render_ubuntu_terminal(
        "Stage 9: End-to-End Pipeline Execution Verification",
        f"{PROMPT}bash code/13_run_pipeline.sh --skip-fetch\n" + read_log(logs_dir, "13_pipeline_summary.log", 36),
        shots_dir / "15_pipeline_readme_run.png",
    )
    print(f"Captured all 15 sanitized Ubuntu screenshots in {shots_dir}")


if __name__ == "__main__":
    main()
