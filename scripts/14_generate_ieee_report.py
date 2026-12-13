#!/usr/bin/env python3
"""Builds the 2-page CS-323 / CS323L Guideline-Compliant Report (Word .docx).
PDF export is done through MS Word (14b_export_pdf_word.ps1).
Layout: A4, 2.0 cm margins all sides, single column, Times New Roman 11 pt body,
12 pt section headings, 14 pt title, 1.0 line spacing, 3-column author header, Table I (5Vs), Table II (MLlib)."""
from pathlib import Path
from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml.ns import qn
from docx.shared import Cm, Pt

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "report"
OUT_DIR.mkdir(exist_ok=True)
FIG1 = OUT_DIR / "fig1_pipeline.png"
FIG2 = OUT_DIR / "fig2_variety_trends.png"
FIG3 = OUT_DIR / "fig3_ml_holdout.png"
DOCX = OUT_DIR / "CS323L_Project_Group_233534.docx"
FONT = "Times New Roman"


def set_font(run, size=11, bold=False, italic=False):
    run.font.name = FONT
    run._element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
    run.font.size = Pt(size)
    run.bold = bold
    run.italic = italic


def add_p(doc, runs, align=WD_ALIGN_PARAGRAPH.JUSTIFY, before=0, after=1.3, keep_next=False):
    p = doc.add_paragraph()
    p.alignment = align
    pf = p.paragraph_format
    pf.space_before = Pt(before)
    pf.space_after = Pt(after)
    pf.line_spacing = 1.0
    pf.keep_with_next = keep_next
    for txt, sz, b, it in runs:
        set_font(p.add_run(txt), sz, b, it)
    return p


def h_sec(doc, title):
    return add_p(doc, [(title, 12, True, False)], align=WD_ALIGN_PARAGRAPH.LEFT, before=3.5, after=0.8, keep_next=True)


def build():
    doc = Document()
    s0 = doc.sections[0]
    s0.page_width, s0.page_height = Cm(21.0), Cm(29.7)
    for m in ("left_margin", "right_margin", "top_margin", "bottom_margin"):
        setattr(s0, m, Cm(2.0))

    add_p(doc, [("Big Data Project: Mango Price Analytics for Punjab Wholesale Markets", 14, True, False)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0, after=1.0)
    add_p(doc, [("CS-323 / CS323L Big Data Analytics (BSCS-B) · Track: Approved AMIS Mandi · Instructor: Mr. Abdul Ghani", 10, False, True)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0, after=2.0)

    atbl = doc.add_table(rows=1, cols=3)
    atbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    for cell, (name, reg) in zip(atbl.rows[0].cells, [("Abubakar (Leader)", "233534"), ("Ahmad Alam", "233566"), ("M Umer", "233538")]):
        p0 = cell.paragraphs[0]
        p0.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p0.paragraph_format.space_after = Pt(0)
        set_font(p0.add_run(name), 11, bold=True)
        for line, it in ((f"Reg. No. {reg}", False), ("Dept. of Computer Science", True), ("Air University Multan Campus", True)):
            p = cell.add_paragraph()
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            p.paragraph_format.space_after = Pt(0)
            set_font(p.add_run(line), 10, italic=it)

    h_sec(doc, "2. Problem and Dataset")
    add_p(doc, [
        ("Problem & Questions. ", 11, True, False),
        ("Punjab mango wholesale rates vary widely by mandi and month, but AMIS bulletins [1] report one market per webpage, blocking cross-market comparison. We answer: ", 11, False, False),
        ("(Q1)", 11, True, False), (" which mandis and varieties pay highest/lowest averages; ", 11, False, False),
        ("(Q2)", 11, True, False), (" how rates evolve across months, seasons, and years; and ", 11, False, False),
        ("(Q3)", 11, True, False), (" which markets and varieties fluctuate most.", 11, False, False),
    ], after=1.2)
    add_p(doc, [
        ("Dataset. ", 11, True, False),
        ("A Python scraper pulled AMIS Punjab rates (May 2020–Nov 2026): 577,909 raw rows (72.61 MB) across 124 mandis and 13 crops. Seven mango varieties (Chaunsa, Sindhri, Anwar Ratol, Dusehri, Desi, Malda, Saharni) give 126,580 rows; six year-round vegetables (tomato, onion, brinjal, green chilli, cabbage, cauliflower) were kept to pass 500,000 real rows without duplication.", 11, False, False),
    ], after=1.0)

    add_p(doc, [("TABLE I. Big Data 5Vs Characterization of the AMIS Punjab Dataset", 9.5, True, False)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0.5, after=0.5, keep_next=True)
    five_vs = [
        ("5V Dimension", "Dataset Evidence & Project Description"),
        ("Volume", "577,909 genuine raw AMIS rows (72.61 MB CSV) across 124 mandis and 13 crops stored in HDFS."),
        ("Velocity", "Daily/weekly AMIS bulletins combined with dual-topic Kafka KRaft & Spark Structured Streaming."),
        ("Variety", "13 crops (7 mango varieties + 6 vegetables) in CSV, Parquet, MongoDB JSON, and quote states."),
        ("Veracity", "6-check audit & Spark cleaning dropped 187 price typos (577,722 clean rows), kept 513,389 NULLs."),
        ("Value", "Multi-mandi price discovery, seasonal timing, volatility risk ranking, and 2026 ML forecasting."),
    ]
    t1 = doc.add_table(rows=len(five_vs), cols=2)
    t1.alignment = WD_TABLE_ALIGNMENT.CENTER
    for r, row in enumerate(five_vs):
        for c, val in enumerate(row):
            p = t1.rows[r].cells[c].paragraphs[0]
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT
            p.paragraph_format.space_before, p.paragraph_format.space_after = Pt(0.4), Pt(0.4)
            set_font(p.add_run(val), 9.5, bold=(r == 0 or c == 0))

    h_sec(doc, "3. System Architecture")
    pf1 = add_p(doc, [], align=WD_ALIGN_PARAGRAPH.CENTER, before=0.5, after=0.5, keep_next=True)
    pf1.add_run().add_picture(str(FIG1), width=Cm(8.8))
    add_p(doc, [("Fig. 1. End-to-end data flow of the Big Data analytics pipeline.", 9.0, False, True)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0, after=1.0)
    add_p(doc, [("Raw CSV lands in HDFS [2]; Spark [3] cleans it to Parquet for Spark SQL, Hive [4], MongoDB [4], and Spark MLlib [3], while Kafka [4] with Spark Streaming feeds a Streamlit and HTML dashboard (WSL2 Ubuntu: Hadoop 3.4.2, Spark 4.0.1, Hive 4.0.1, MongoDB 8.0.4, Kafka 3.9).", 11, False, False)])

    h_sec(doc, "4. Implementation")
    add_p(doc, [
        ("Storage & Cleaning. ", 11, True, False),
        ("HDFS holds the raw CSV in 1 block (replication 1). A Spark RDD pass (", 11, False, False),
        ("mapPartitions, filter, reduceByKey", 11, False, True),
        (") counted rows per crop and mandi; DataFrames converted PKR/100kg to Rs/kg, fixed spellings ("Anwer Ratol" → "Anwar Ratol"), dropped 187 typos (min < Rs 5/kg or max > 5x min), and kept missing quantities as NULL. Funnel: 124 AMIS mandis (13 crops, 577,722 clean rows) → 122 mango mandis (126,543 rows) → 117 mandis (≥20 obs) for K-Means.", 11, False, False),
    ])
    add_p(doc, [
        ("Six Queries (Spark SQL & HiveQL). ", 11, True, False),
        ("On cleaned Parquet tables, Spark SQL ran ", 11, False, False),
        ("Q1", 11, True, False), (" (mandi/variety extremes → Question 1), ", 11, False, False),
        ("Q2", 11, True, False), (" (monthly/yearly trends → Question 2), and ", 11, False, False),
        ("Q3", 11, True, False), (" (market/variety volatility → Question 3). Hive Beeline ran ", 11, False, False),
        ("Q4", 11, True, False), (" (price premiums → Question 1), ", 11, False, False),
        ("Q5", 11, True, False), (" (seasonal variety comparison → Question 2), and ", 11, False, False),
        ("Q6", 11, True, False), (" (spread & StdDev volatility → Question 3), saving CSVs.", 11, False, False),
    ])
    add_p(doc, [
        ("NoSQL (MongoDB). ", 11, True, False),
        ("Document storage fits nested ", 11, False, False),
        ("location, commodity, temporal", 11, False, True),
        (", and ", 11, False, False), ("prices", 11, False, True),
        (" fields plus 88.8% NULL quantities without sparse relational joins. Three collections (", 11, False, False),
        ("mango_prices, market_summaries, commodity_overview", 11, False, True),
        (") ran three aggregation pipelines.", 11, False, False),
    ])
    add_p(doc, [
        ("MLlib & Streaming. ", 11, True, False),
        ("Supervised: Linear Regression (LR) and 45-tree Random Forest (RF, depth 10) predict FQP from prior lag and 7-report rolling mean/std (train < 2025-12-22, test ≥ 2025-12-22). Unsupervised: K-Means on 117 mandis (80/20 split: 95 train, 22 test) picked k by training silhouette. Streaming: Dual-topic Kafka (", 11, False, False),
        ("amis-official-updates", 11, False, True), (" polls/auctions; ", 11, False, False),
        ("mango-replay-demo", 11, False, True), (" replay) feeds Spark Streaming to HDFS and MongoDB.", 11, False, False),
    ])

    h_sec(doc, "5. Results and Visual Insights")
    add_p(doc, [
        ("Q1 (Q1 & Q4): ", 11, True, False),
        ("With ≥30 reports, Farooqabad averaged highest (Rs 224.62/kg, +54.75% premium) and Ahmadpur East lowest (Rs 96.03/kg); distant northern mandis (Narowal, Shakargarh) outprice southern districts. Chaunsa was dearest (Rs 168.60/kg) and Desi cheapest (Rs 78.54/kg). ", 11, False, False),
        ("Q2 (Q2 & Q5): ", 11, True, False),
        ("Rates dip in June–July supply peak (Rs 137–140/kg), rise in Sept–Oct (Rs 165–204/kg), and more than doubled from Rs 93.73/kg (2021) to Rs 205.02/kg (2026) (Fig. 2). ", 11, False, False),
        ("Q3 (Q3 & Q6): ", 11, True, False),
        ("Yazman was most unstable (CV 48.2%); Desi hit CV 61% in Mian Channu.", 11, False, False),
    ], after=1.0)

    add_p(doc, [("TABLE II. Held-Out Test Evaluation of Supervised MLlib Models", 9.5, True, False)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0.5, after=0.5, keep_next=True)
    ml_rows = [
        ("Model (Held-Out Test Data, Errors in Rs/kg)", "R²", "MAE (Rs/kg)", "RMSE (Rs/kg)"),
        ("Linear Regression, mango subset (n = 17,358)", "0.905", "10.81", "21.16"),
        ("Random Forest, mango subset (n = 17,358)", "0.697", "24.13", "37.85"),
        ("Linear Regression, all 13 crops (n = 115,355)", "0.956", "6.90", "13.95"),
    ]
    t2 = doc.add_table(rows=len(ml_rows), cols=4)
    t2.alignment = WD_TABLE_ALIGNMENT.CENTER
    for r, row in enumerate(ml_rows):
        for c, val in enumerate(row):
            p = t2.rows[r].cells[c].paragraphs[0]
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT if c == 0 else WD_ALIGN_PARAGRAPH.CENTER
            p.paragraph_format.space_before, p.paragraph_format.space_after = Pt(0.4), Pt(0.4)
            set_font(p.add_run(val), 9.5, bold=(r == 0))

    add_p(doc, [
        ("MLlib & Streaming Interpretation. ", 11, True, False),
        ("On 2026 mango data, LR beat RF (R² 0.905 vs. 0.697) because trees cannot extrapolate above training ceilings (~Rs 250/kg, Fig. 3), while lag-based LR tracks inflation. K-Means (k = 2, train Sil 0.458, held-out test Sil 0.349) separated 73 hubs (Lahore, Faisalabad: Rs 147.51/kg) from 44 producing mandis (Rs 138.79/kg) with slight overlap. ", 11, False, False),
        ("Streaming (Stage 7): ", 11, True, False),
        ("160 reports × 3 quotes (MIN, FQP, MAX) = 480 events persisted at 100% parity (480/480, 0 dropped) to HDFS and MongoDB; live ", 11, False, False),
        ("amis.pk", 11, False, True), (" polling on ", 11, False, False), ("amis-official-updates", 11, False, True),
        (" confirmed off-season status (0 new reports after 2026-10-20).", 11, False, False),
    ], after=1.0)

    ft = doc.add_table(rows=1, cols=2)
    ft.alignment = WD_TABLE_ALIGNMENT.CENTER
    for idx, (fig_p, cap) in enumerate([
        (FIG2, "Fig. 2. Annual mango prices of four varieties: all rose steeply after 2021; Chaunsa & Anwar Ratol passed Rs 260/kg in 2026."),
        (FIG3, "Fig. 3. Predicted vs. actual 2026 prices: Linear Regression tracks upward growth; Random Forest flattens near Rs 250/kg."),
    ]):
        cell = ft.rows[0].cells[idx]
        p = cell.paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.add_run().add_picture(str(fig_p), width=Cm(6.9))
        cp = cell.add_paragraph()
        cp.alignment = WD_ALIGN_PARAGRAPH.CENTER
        cp.paragraph_format.space_before, cp.paragraph_format.space_after = Pt(0), Pt(1.0)
        set_font(cp.add_run(cap), 9.0, italic=True)

    h_sec(doc, "6. Challenges and Lessons Learned")
    add_p(doc, [("Hive Beeline failed until HADOOP_USER_NAME was unset and local joins enabled. The Spark-Kafka package had to match Spark's Scala 2.13 build, and Random Forest needed --driver-memory 4g to prevent OOM. Off-season polling used SHA-256 deduplication and off-season flags so dashboards never show unverified mango trades.", 11, False, False)])

    h_sec(doc, "7. Conclusion, Future Work and Declaration")
    add_p(doc, [
        ("Conclusion & Future Work. ", 11, True, False),
        ("The pipeline turns scattered bulletins into price discovery, seasonal timing, and risk intelligence for Punjab growers. Future work will add Sindh and KP mandis with live auction feeds.", 11, False, False),
    ])
    add_p(doc, [
        ("Declaration: ", 11, True, False),
        (""This project is our own work, completed only by the student / group members named above." ", 11, False, False),
        ("AI Disclosure: ", 11, True, False),
        ("AI assistants (Claude and Gemini) helped scaffold scripts, dashboards, and formatting; all data collection, execution, and verification were done by the team. Signed: /s/ Abubakar (233534), /s/ Ahmad Alam (233566), /s/ M Umer (233538).", 11, False, False),
    ])

    h_sec(doc, "References")
    refs = (
        "[1] AMIS Govt. of Punjab, "Daily wholesale market rates," http://www.amis.pk  "
        "[2] Apache Hadoop 3.4.2, https://hadoop.apache.org  "
        "[3] M. Zaharia et al., "Apache Spark & MLlib," Commun. ACM, 59(11), 2016.  "
        "[4] Apache Hive 4.0, MongoDB 8.0 & Apache Kafka 3.9 docs."
    )
    add_p(doc, [(refs, 9.5, False, False)], after=0)
    doc.save(DOCX)


if __name__ == "__main__":
    build()
