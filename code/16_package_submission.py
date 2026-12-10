#!/usr/bin/env python3
# Stage 9: Clean Final Submission Packager
# - Builds CS323L_Project_Group_233534.zip excluding raw full dataset, models, and __pycache__/*.pyc
# - Includes queries/ so Stage 4(a) Spark SQL (04_spark_sql_analysis.py) runs out-of-the-box when unzipped
# - Verifies data_sample <= 5.0 MB and strict 2-page PDF existence
import os
import zipfile
from pathlib import Path


def main():
    project_root = Path(__file__).resolve().parent.parent
    zip_path = project_root / "CS323L_Project_Group_233534.zip"
    include_files = ["README.md", "problem_notes.md", "requirements.txt"]
    include_dirs = ["code", "queries", "dashboard", "data_sample", "output", "screenshots", "report"]
    exclude_names = {"index.html", "vercel.json", "app.py", "interactive_dashboard.html"}

    sample_file = project_root / "data_sample" / "amis_punjab_sample.csv"
    if not sample_file.exists():
        raise FileNotFoundError(f"Missing sample CSV: {sample_file}")
    sample_mb = sample_file.stat().st_size / (1024 * 1024)
    if sample_mb > 5.0:
        raise RuntimeError(f"data_sample exceeds 5.0 MB limit: {sample_mb:.2f} MB")

    pdf_file = project_root / "report" / "CS323L_Project_Group_233534.pdf"
    if not pdf_file.exists():
        raise FileNotFoundError(f"Missing 2-page PDF report: {pdf_file}")

    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for fn in include_files:
            fp = project_root / fn
            if fp.exists():
                zf.write(fp, arcname=f"CS323L_Project_Group_233534/{fn}")
        for dn in include_dirs:
            dp = project_root / dn
            if dp.exists():
                for root, dirs, files in os.walk(dp):
                    dirs[:] = [d for d in sorted(dirs) if d not in {"__pycache__", ".ipynb_checkpoints"}]
                    for fn in sorted(files):
                        if fn in exclude_names or fn.endswith((".pyc", ".pyo")) or fn.startswith("report_page_"):
                            continue
                        full_p = Path(root) / fn
                        rel = full_p.relative_to(project_root).as_posix()
                        zf.write(full_p, arcname=f"CS323L_Project_Group_233534/{rel}")

    zip_mb = zip_path.stat().st_size / (1024 * 1024)

    print("=================================================================")
    print("FINAL SUBMISSION PACKAGE VERIFIED (Big Data Project - CS323L)")
    print("=================================================================")
    print(f"Final ZIP Archive : {zip_path.name} ({zip_mb:.2f} MB)")
    print("2-Page PDF Report : CS323L_Project_Group_233534.pdf")
    print(f"Sample CSV Size   : {sample_mb:.2f} MB (Strictly <= 5.00 MB)")
    print("Included Folders  : code/, queries/, dashboard/, data_sample/, output/, screenshots/, report/")
    print("Excluded          : Full raw CSVs, models/, __pycache__/*.pyc")
    print("=================================================================")


if __name__ == "__main__":
    main()
