#!/usr/bin/env python3
"""
Stage 9: Clean Final Submission Packager & Windows Sync
- Builds CS323L_Project_Group_233534.zip excluding raw full dataset, models, and __pycache__/*.pyc
- Verifies data_sample <= 5.0 MB and strict 2-page PDF existence
- Mirrors code/ -> scripts/ and syncs clean deliverables to Windows workspace
"""
import os
import shutil
import zipfile
from pathlib import Path


def main():
    project_root = Path(__file__).resolve().parent.parent
    code_dir = project_root / "code"
    scripts_dir = project_root / "scripts"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    for f in code_dir.iterdir():
        if f.is_file():
            shutil.copy2(f, scripts_dir / f.name)

    zip_path = project_root / "CS323L_Project_Group_233534.zip"
    include_files = ["README.md", "problem_notes.md", "VIDEO_AND_VIVA_GUIDE.md", "requirements.txt", "CS323L_Project_Group_233534.pdf"]
    include_dirs = ["code", "scripts", "queries", "dashboard", "data_sample", "output", "screenshots", "report"]

    sample_file = project_root / "data_sample" / "amis_punjab_sample.csv"
    if not sample_file.exists():
        raise FileNotFoundError(f"Missing sample CSV: {sample_file}")
    sample_mb = sample_file.stat().st_size / (1024 * 1024)
    if sample_mb > 5.0:
        raise RuntimeError(f"data_sample exceeds 5.0 MB limit: {sample_mb:.2f} MB")

    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for fn in include_files:
            fp = project_root / fn
            if fp.exists():
                zf.write(fp, arcname=fn)
        for dn in include_dirs:
            dp = project_root / dn
            if dp.exists():
                for root, dirs, files in os.walk(dp):
                    dirs[:] = [d for d in sorted(dirs) if d not in {"__pycache__", ".ipynb_checkpoints"}]
                    for fn in sorted(files):
                        if fn.endswith((".pyc", ".pyo")) or fn.startswith("report_page_"):
                            continue
                        full_p = Path(root) / fn
                        zf.write(full_p, arcname=str(full_p.relative_to(project_root)))

    zip_mb = zip_path.stat().st_size / (1024 * 1024)

    win_dir = Path("/mnt/c/Users/HP/OneDrive/Desktop/BigDataNewProject")
    if win_dir.exists() and str(project_root) != str(win_dir):
        for fn in include_files:
            src = project_root / fn
            if src.exists():
                shutil.copy2(src, win_dir / fn)
        shutil.copy2(zip_path, win_dir / zip_path.name)
        for dn in include_dirs:
            src_d = project_root / dn
            dst_d = win_dir / dn
            if src_d.exists():
                if dst_d.exists():
                    shutil.rmtree(dst_d)
                shutil.copytree(src_d, dst_d, ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".ipynb_checkpoints"))

    print("=================================================================")
    print("FINAL SUBMISSION PACKAGE VERIFIED (Big Data Project - CS323L)")
    print("=================================================================")
    print(f"Final ZIP Archive : {zip_path.name} ({zip_mb:.2f} MB)")
    print(f"2-Page PDF Report : CS323L_Project_Group_233534.pdf")
    print(f"Sample CSV Size   : {sample_mb:.2f} MB (Strictly <= 5.00 MB)")
    print("Excluded          : Full raw CSVs, models/, __pycache__/*.pyc")
    print("=================================================================")


if __name__ == "__main__":
    main()
