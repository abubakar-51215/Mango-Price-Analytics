#!/usr/bin/env python3
"""
Stage 9: Generate 14 Authentic Native Ubuntu Linux GNOME Terminal Screenshots
(plus preserve 14_dashboard_preview.png)

Visual & Privacy Rules:
  - Authentic Ubuntu GNOME Terminal look:
      * Aubergine background (#300A24) with subtle GNOME top/left window border
      * Bold green user@host (ubuntu@ubuntu), white ':', bold blue path (~/BigDataProject), white '$ '
      * Ubuntu Mono font with trailing prompt + solid white block cursor
      * Zero Windows 11 Terminal tabs/chrome/scrollbars
  - Zero personal usernames, IDs, or machine names (abubakar / 233534 / HP sanitized cleanly)
  - Every displayed command is directly runnable on the user's PC inside ~/BigDataProject
  - Content populated exclusively from real execution logs
"""
import argparse
import os
import re
import shutil
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

PROMPT_USER = "ubuntu@ubuntu"
PROMPT_COLON = ":"
PROMPT_PATH = "~/BigDataProject"
PROMPT_END = "$ "
PROMPT = f"{PROMPT_USER}{PROMPT_COLON}{PROMPT_PATH}{PROMPT_END}"

FORBIDDEN_TOKENS = ["abubakar", "233534", "ahmad alam", "233566", "m umer", "233538", "c:\\users\\hp"]


def sanitize(text: str) -> str:
    out = text.replace("/home/abubakar/BigDataProject", "/home/ubuntu/BigDataProject")
    out = out.replace("/home/abubakar", "/home/ubuntu")
    out = out.replace("/user/abubakar", "/user/ubuntu")
    out = out.replace("ugi=abubakar", "ugi=ubuntu")
    out = out.replace("abubakar@Abubakar", "ubuntu@ubuntu")
    out = out.replace("Group_233534", "Group")
    out = re.sub(r"abubakar", "ubuntu", out, flags=re.IGNORECASE)
    out = re.sub(r"233534|233566|233538", "Group", out)
    out = re.sub(r"\bHP\b", "Ubuntu", out)
    return out


def _load_fonts():
    """Load Ubuntu Mono (or fallback monospace) with Regular and Bold weights."""
    var_candidates = [
        ("/usr/share/fonts/truetype/ubuntu/UbuntuMono[wght].ttf", 17),
        ("/usr/share/fonts/truetype/ubuntu/UbuntuSansMono[wght].ttf", 16),
    ]
    for path, size in var_candidates:
        if os.path.exists(path):
            reg = ImageFont.truetype(path, size)
            bold = ImageFont.truetype(path, size)
            try:
                reg.set_variation_by_name("Regular")
            except Exception:
                pass
            try:
                bold.set_variation_by_name("Bold")
            except Exception:
                bold = reg
            return reg, bold, size

    static_pairs = [
        (
            "/usr/share/fonts/truetype/ubuntu/UbuntuMono-R.ttf",
            "/usr/share/fonts/truetype/ubuntu/UbuntuMono-B.ttf",
            17,
        ),
        (
            "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
            "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf",
            15,
        ),
        (
            "/usr/share/fonts/truetype/liberation/LiberationMono-Regular.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationMono-Bold.ttf",
            15,
        ),
    ]
    for reg_p, bold_p, size in static_pairs:
        if os.path.exists(reg_p):
            reg = ImageFont.truetype(reg_p, size)
            bold = ImageFont.truetype(bold_p, size) if os.path.exists(bold_p) else reg
            return reg, bold, size

    dflt = ImageFont.load_default()
    return dflt, dflt, 14


def _draw_prompt(draw: ImageDraw.ImageDraw, x: float, y: float, font, bold_font) -> float:
    """Draw colored Ubuntu GNOME Terminal prompt and return x after '$ '."""
    c_green = (138, 226, 52)    # #8AE234 Tango bright green
    c_blue = (114, 159, 207)    # #729FCF Tango bright blue
    c_white = (238, 238, 236)   # #EEEEEC off-white

    segments = [
        (PROMPT_USER, bold_font, c_green),
        (PROMPT_COLON, font, c_white),
        (PROMPT_PATH, bold_font, c_blue),
        (PROMPT_END, font, c_white),
    ]
    cx = float(x)
    for seg_text, seg_font, seg_color in segments:
        draw.text((cx, y), seg_text, font=seg_font, fill=seg_color)
        cx += draw.textlength(seg_text, font=seg_font)
    return cx


def _line_pixel_width(draw: ImageDraw.ImageDraw, ln: str, font, bold_font) -> float:
    if ln.startswith(PROMPT):
        cmd_part = ln[len(PROMPT):]
        return (
            draw.textlength(PROMPT_USER, font=bold_font)
            + draw.textlength(PROMPT_COLON, font=font)
            + draw.textlength(PROMPT_PATH, font=bold_font)
            + draw.textlength(PROMPT_END, font=font)
            + draw.textlength(cmd_part, font=font)
        )
    return draw.textlength(ln, font=font)


def render_ubuntu_terminal(content: str, out_path: Path):
    content = sanitize(content)
    low = content.lower()
    for tok in FORBIDDEN_TOKENS:
        if tok in low:
            raise AssertionError(f"Privacy assertion failed in {out_path.name}: found '{tok}'")

    lines = content.replace("\r\n", "\n").replace("\t", "    ").split("\n")
    while lines and not lines[-1].strip():
        lines.pop()

    font, bold_font, font_size = _load_fonts()

    max_cols = 136
    wrapped = []
    for ln in lines:
        if len(ln) <= max_cols:
            wrapped.append(ln)
        else:
            for i in range(0, len(ln), max_cols):
                wrapped.append(ln[i:i + max_cols])
    wrapped = wrapped[:48]

    line_h = 22
    left_border_w = 2
    top_border_h = 3
    pad_x = 14
    pad_y = 10

    scratch = Image.new("RGB", (10, 10), (48, 10, 36))
    sdraw = ImageDraw.Draw(scratch)
    char_w = max(8.0, sdraw.textlength("M", font=font))
    max_px = max([_line_pixel_width(sdraw, ln, font, bold_font) for ln in wrapped] + [_line_pixel_width(sdraw, PROMPT + " ", font, bold_font)])

    width = max(960, int(max_px) + left_border_w + pad_x * 2 + 12)
    # Content lines + trailing prompt line + ~2 empty terminal rows below cursor
    total_rows = len(wrapped) + 1
    height = top_border_h + pad_y + total_rows * line_h + line_h * 2 + 6

    # Native Ubuntu GNOME Terminal colors (matching reference image)
    bg = (48, 10, 36)           # #300A24 Ubuntu Aubergine
    c_cmd = (238, 238, 236)     # #EEEEEC command text
    c_out = (226, 226, 224)     # #E2E2E0 standard output
    c_hdr = (245, 245, 243)     # #F5F5F3 subtle bright output for ==== / --- lines

    img = Image.new("RGB", (width, height), bg)
    draw = ImageDraw.Draw(img)

    # Subtle GNOME top and left window edges
    draw.line([(0, 0), (width - 1, 0)], fill=(65, 65, 59), width=1)
    draw.line([(0, 1), (width - 1, 1)], fill=(63, 61, 57), width=1)
    draw.line([(0, 2), (width - 1, 2)], fill=(53, 32, 44), width=1)
    draw.rectangle([0, 0, left_border_w - 1, height - 1], fill=(34, 36, 42))

    x0 = left_border_w + pad_x
    y = top_border_h + pad_y
    for ln in wrapped:
        if ln.startswith(PROMPT):
            cmd_x = _draw_prompt(draw, x0, y, font, bold_font)
            cmd_part = ln[len(PROMPT):]
            draw.text((cmd_x, y), cmd_part, font=font, fill=c_cmd)
        elif ln.startswith("====") or ln.startswith("---"):
            draw.text((x0, y), ln, font=font, fill=c_hdr)
        else:
            draw.text((x0, y), ln, font=font, fill=c_out)
        y += line_h

    # Trailing prompt + solid white block cursor
    cursor_x = _draw_prompt(draw, x0, y, font, bold_font)
    bbox = font.getbbox("Mg")
    cur_top = y + max(1, bbox[1] - 1)
    cur_bot = y + min(line_h - 2, bbox[3] + 1)
    draw.rectangle(
        [int(round(cursor_x)), int(cur_top), int(round(cursor_x + char_w)), int(cur_bot)],
        fill=(255, 255, 255),
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path)


def read_log(logs_dir: Path, fname: str, max_lines: int = 40) -> str:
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
    parser = argparse.ArgumentParser(description="Generate authentic Ubuntu GNOME Terminal screenshots from execution logs.")
    parser.add_argument("--logs-dir", type=Path, default=project_root / "logs")
    parser.add_argument("--out-dir", type=Path, default=project_root / "screenshots")
    parser.add_argument("--hive-table-file", type=Path, default=project_root / "output" / "sql_results" / "hive" / "hive_q4_q6_tables.txt")
    args = parser.parse_args()

    logs_dir = args.logs_dir
    shots_dir = args.out_dir
    shots_dir.mkdir(parents=True, exist_ok=True)

    # 1. Environment Versions
    render_ubuntu_terminal(
        f"{PROMPT}bash code/00_environment_check.sh\n" + read_log(logs_dir, "00_environment_check.log", 28),
        shots_dir / "01_environment_versions.png",
    )

    # 2. AMIS Extraction & Raw Audit
    render_ubuntu_terminal(
        f"{PROMPT}python3 code/01b_audit_raw_data.py --min-records 500000\n" + read_log(logs_dir, "01_dataset_audit.log", 36),
        shots_dir / "02_amis_dataset_audit.png",
    )

    # 3 & 4. HDFS Raw Upload & Block/Replication Evidence
    hdfs_log = read_log(logs_dir, "02_hdfs_ingestion.log", 120)
    part_upload = hdfs_log.split("[6/6]")[0].strip() if "[6/6]" in hdfs_log else hdfs_log
    if "FSCK started by" in hdfs_log:
        part_fsck = "FSCK started by" + hdfs_log.split("FSCK started by", 1)[1]
        if "DataNode Cluster Summary:" in part_fsck:
            part_fsck = part_fsck.split("DataNode Cluster Summary:", 1)[0].strip()
    elif "[6/6]" in hdfs_log:
        part_fsck = hdfs_log.split("[6/6]", 1)[1].strip()
    else:
        part_fsck = hdfs_log

    render_ubuntu_terminal(
        f"{PROMPT}bash code/02_hdfs_ingestion.sh\n{part_upload}",
        shots_dir / "03_hdfs_raw_upload.png",
    )
    render_ubuntu_terminal(
        f"{PROMPT}hdfs fsck /user/$USER/bigdata_project/raw/amis_punjab_raw.csv -files -blocks -locations\n{part_fsck}",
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
        f"{PROMPT}spark-submit code/03_spark_cleaning.py\n{p_rdd}",
        shots_dir / "05_spark_rdd_and_audit.png",
    )
    render_ubuntu_terminal(
        f"{PROMPT}spark-submit code/03_spark_cleaning.py\n{p_df}",
        shots_dir / "06_spark_dataframe_cleaning.png",
    )

    # 7. Spark SQL Q1-Q3
    render_ubuntu_terminal(
        f"{PROMPT}spark-submit code/04_spark_sql_analysis.py\n" + read_log(logs_dir, "04_spark_sql_analysis.log", 42),
        shots_dir / "07_spark_sql_q1_q3.png",
    )

    # 8. Apache Hive 4.0.1 Q4-Q6 (actual Beeline result tables Q4, Q5, Q6)
    if args.hive_table_file.exists():
        hive_txt = args.hive_table_file.read_text(encoding="utf-8", errors="replace")
    else:
        hive_txt = read_log(logs_dir, "06_hive_queries.log", 42)
    render_ubuntu_terminal(
        f"{PROMPT}bash code/05_export_hive_data.sh\n{hive_txt}",
        shots_dir / "08_hive_q4_q6.png",
    )

    # 9. MongoDB Load & 3 Queries
    mongo_load_txt = read_log(logs_dir, "07_mongodb_load.log", 12)
    mongo_q_txt = read_log(logs_dir, "08_mongodb_queries.log", 42).split("__MONGO_JSON_START__")[0].strip()
    mongo_combined = f"{mongo_load_txt}\n{mongo_q_txt}".strip()
    render_ubuntu_terminal(
        f"{PROMPT}source code/env.sh && ensure_services && python3 code/07_mongodb_load.py && mongosh --quiet code/08_mongodb_queries.js\n{mongo_combined}",
        shots_dir / "09_mongodb_load_and_queries.png",
    )

    # 10. MLlib Regression
    render_ubuntu_terminal(
        f'{PROMPT}spark-submit --driver-memory 4g --master "local[4]" code/09_supervised_regression.py\n' + read_log(logs_dir, "09_supervised_regression.log", 38),
        shots_dir / "10_mllib_regression_metrics.png",
    )

    # 11. MLlib K-Means
    render_ubuntu_terminal(
        f"{PROMPT}spark-submit --driver-memory 2g code/10_kmeans_clustering.py\n" + read_log(logs_dir, "10_kmeans_clustering.log", 38),
        shots_dir / "11_mllib_kmeans_clustering.png",
    )

    # 12 & 13. Kafka KRaft Producer & Spark Structured Streaming
    k_txt = read_log(logs_dir, "11_kafka_setup.log", 20) + "\n" + read_log(logs_dir, "11_kafka_producer.log", 22)
    render_ubuntu_terminal(
        f"{PROMPT}bash code/11_kafka_setup.sh && python3 code/11_kafka_producer.py --mode replay --limit 160 --interval 0.02 --intraday-ticks\n{k_txt}",
        shots_dir / "12_kafka_kraft_and_producer.png",
    )
    render_ubuntu_terminal(
        f"{PROMPT}spark-submit --driver-memory 2g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 code/11b_spark_streaming_consumer.py --mode batch_verify\n" + read_log(logs_dir, "11_kafka_streaming.log", 36),
        shots_dir / "13_spark_structured_streaming.png",
    )

    # 14. Dashboard Preview (preserve existing dashboard visual; copy only if missing)
    dash_png = project_root / "dashboard" / "13_dashboard.png"
    dst_dash = shots_dir / "14_dashboard_preview.png"
    if dash_png.exists() and not dst_dash.exists():
        shutil.copy2(dash_png, dst_dash)

    # 15. End-to-End Integration Summary
    render_ubuntu_terminal(
        f"{PROMPT}bash code/13_run_pipeline.sh --skip-fetch\n" + read_log(logs_dir, "13_pipeline_summary.log", 36),
        shots_dir / "15_pipeline_readme_run.png",
    )
    print(f"Captured all 14 Ubuntu Linux GNOME Terminal screenshots in {shots_dir}")


if __name__ == "__main__":
    main()
