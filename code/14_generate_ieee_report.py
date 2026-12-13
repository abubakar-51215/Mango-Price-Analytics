#!/usr/bin/env python3
"""Builds the 2-page CS-323 / CS323L Guideline-Compliant Report (Word .docx).
PDF export is done through MS Word (14b_export_pdf_word.ps1).
Layout: A4, 2.0 cm margins all sides, single column, Times New Roman 11 pt body,
12 pt section headings, 14 pt title, 1.0 line spacing."""
from pathlib import Path
from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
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


def add_p(doc, runs, align=WD_ALIGN_PARAGRAPH.JUSTIFY, before=0, after=1.8, keep_next=False):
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
    return add_p(doc, [(title, 12, True, False)], align=WD_ALIGN_PARAGRAPH.LEFT, before=4.0, after=1.0, keep_next=True)


def build():
    doc = Document()
    s0 = doc.sections[0]
    s0.page_width, s0.page_height = Cm(21.0), Cm(29.7)
    for m in ("left_margin", "right_margin", "top_margin", "bottom_margin"):
        setattr(s0, m, Cm(2.0))

    add_p(doc, [("Big Data Project: Mango Price Analytics for Punjab Wholesale Markets", 14, True, False)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0, after=2.5)

    h_sec(doc, "1. Title and Identification")
    add_p(doc, [
        ("Track: ", 11, True, False), ("Approved AMIS Mandi Dataset (written instructor approval)  |  ", 11, False, False),
        ("Course: ", 11, True, False), ("CS-323 / CS323L Big Data Analytics (BSCS-B)  |  ", 11, False, False),
        ("Instructor: ", 11, True, False), ("Mr. Abdul Ghani  |  ", 11, False, False),
        ("Institution: ", 11, True, False), ("Dept. of Computer Science, Air University Multan Campus.", 11, False, False),
    ], after=1.0)
    add_p(doc, [
        ("Group Members: ", 11, True, False),
        ("Abubakar (Leader, Reg. No. 233534)  |  Ahmad Alam (Reg. No. 233566)  |  M Umer (Reg. No. 233538).", 11, False, False),
    ], after=1.5)

    h_sec(doc, "2. Problem and Dataset")
    add_p(doc, [
        ("Problem & Analytical Questions. ", 11, True, False),
        ("Mango wholesale rates vary sharply across Punjab mandis and months, yet official AMIS bulletins [1] list one market and day per webpage, preventing market comparison and risk analysis. We answer: ", 11, False, False),
        ("(Q1)", 11, True, False), (" which mandis and varieties pay highest and lowest average prices; ", 11, False, False),
        ("(Q2)", 11, True, False), (" how rates evolve across months, seasons, and years; and ", 11, False, False),
        ("(Q3)", 11, True, False), (" which markets and varieties fluctuate most.", 11, False, False),
    ])
    add_p(doc, [
        ("Dataset & 5Vs. ", 11, True, False),
        ("A Python scraper pulled AMIS Punjab bulletins (May 2020\u2013Nov 2026): ", 11, False, False),
        ("577,909 raw records (72.61 MB)", 11, True, False),
        (" across 124 markets and 13 crops. Seven mango varieties (Chaunsa, Sindhri, Anwar Ratol, Dusehri, Desi, Malda, Saharni) total 126,580 rows; because mango trades only May\u2013Oct, six year-round vegetables (tomato, onion, brinjal, green chilli, cabbage, cauliflower) were kept to pass 500,000 real rows without duplication. ", 11, False, False),
        ("5Vs: ", 11, True, False),
        ("Volume (577,909 rows, 72.61 MB), Velocity (daily bulletins + Kafka streaming), Variety (13 crops; CSV, Parquet, MongoDB JSON), Veracity (187 typos dropped, 513,389 NULL quantities kept), and Value (multi-mandi price intelligence).", 11, False, False),
    ])

    h_sec(doc, "3. System Architecture")
    p_f1 = add_p(doc, [], align=WD_ALIGN_PARAGRAPH.CENTER, before=0.5, after=0.5, keep_next=True)
    p_f1.add_run().add_picture(str(FIG1), width=Cm(9.6))
    add_p(doc, [("Fig. 1. End-to-end data flow of the Big Data analytics pipeline.", 9.5, False, True)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0, after=1.5)
    add_p(doc, [("Raw CSV lands in HDFS [2]; Spark [3] cleans it to Parquet for Spark SQL, Hive [4], MongoDB [5], and Spark MLlib [6], while Kafka [7] with Spark Structured Streaming feeds a Streamlit and HTML dashboard. All stages ran on WSL2 Ubuntu (Hadoop 3.4.2, Spark 4.0.1, Hive 4.0.1, MongoDB 8.0.4, Kafka 3.9 KRaft).", 11, False, False)])

    h_sec(doc, "4. Implementation")
    add_p(doc, [
        ("Storage & Cleaning. ", 11, True, False),
        ("HDFS stores the raw CSV in 1 block (replication 1). A Spark RDD pass (", 11, False, False),
        ("mapPartitions, filter, reduceByKey", 11, False, True),
        (") counted rows per crop and mandi, while DataFrames normalized PKR/100kg to Rs/kg, fixed spellings (\"Anwer Ratol\" \u2192 \"Anwar Ratol\"), dropped 187 price typos (min < Rs\u00a05/kg or max > 5x min), and kept missing quantities as NULL. Funnel: 124 AMIS mandis (13 crops, 577,722 clean rows) \u2192 122 mango mandis (126,543 rows) \u2192 117 mandis (\u226520 obs) for K-Means.", 11, False, False),
    ])
    add_p(doc, [
        ("Six Queries (Spark SQL & HiveQL). ", 11, True, False),
        ("On cleaned Parquet tables, Spark SQL ran ", 11, False, False),
        ("Q1", 11, True, False), (" (mandi/variety extremes \u2192 Question 1), ", 11, False, False),
        ("Q2", 11, True, False), (" (monthly/yearly trends \u2192 Question 2), and ", 11, False, False),
        ("Q3", 11, True, False), (" (market/variety volatility \u2192 Question 3). Hive Beeline ran ", 11, False, False),
        ("Q4", 11, True, False), (" (price premiums \u2192 Question 1), ", 11, False, False),
        ("Q5", 11, True, False), (" (seasonal variety comparison \u2192 Question 2), and ", 11, False, False),
        ("Q6", 11, True, False), (" (spread & StdDev volatility \u2192 Question 3), saving CSV outputs.", 11, False, False),
    ])
    add_p(doc, [
        ("NoSQL (MongoDB). ", 11, True, False),
        ("A document store fits nested ", 11, False, False),
        ("location, commodity, temporal", 11, False, True),
        (", and ", 11, False, False), ("prices", 11, False, True),
        (" fields plus 88.8% NULL quantities without sparse relational joins. Three collections (", 11, False, False),
        ("mango_prices, market_summaries, commodity_overview", 11, False, True),
        (") ran three aggregation pipelines.", 11, False, False),
    ])
    add_p(doc, [
        ("MLlib & Streaming. ", 11, True, False),
        ("Supervised: Linear Regression (LR) and 45-tree Random Forest (RF, depth 10) predict modal FQP from prior lag and 7-report rolling mean/std (train < 2025-12-22, test \u2265 2025-12-22). Unsupervised: K-Means on 117 mandis (80/20 split: 95 train, 22 test) picked k via training silhouette. Streaming: Dual-topic Kafka (", 11, False, False),
        ("amis-official-updates", 11, False, True), (" live polls/auctions; ", 11, False, False),
        ("mango-replay-demo", 11, False, True), (" quote replay) feeds Spark Streaming to HDFS and MongoDB.", 11, False, False),
    ])

    h_sec(doc, "5. Results and Visual Insights")
    add_p(doc, [
        ("Q1 (Q1 & Q4): ", 11, True, False),
        ("With \u226530 reports, Farooqabad averaged highest (Rs\u00a0224.62/kg, +54.75% premium) and Ahmadpur East lowest (Rs\u00a096.03/kg); distant northern mandis (Narowal, Shakargarh) outprice southern districts. Chaunsa was dearest (Rs\u00a0168.60/kg) and Desi cheapest (Rs\u00a078.54/kg). ", 11, False, False),
        ("Q2 (Q2 & Q5): ", 11, True, False),
        ("Rates dip in June\u2013July peak supply (Rs\u00a0137\u2013140/kg), climb in Sept\u2013Oct (Rs\u00a0165\u2013204/kg), and more than doubled from Rs\u00a093.73/kg (2021) to Rs\u00a0205.02/kg (2026) (Fig. 2). ", 11, False, False),
        ("Q3 (Q3 & Q6): ", 11, True, False),
        ("Yazman was most unstable (CV 48.2%); Desi hit CV 61% in Mian Channu.", 11, False, False),
    ], after=1.5)

    add_p(doc, [("TABLE I. Held-Out Test Evaluation of Supervised MLlib Models", 9.5, True, False)],
          align=WD_ALIGN_PARAGRAPH.CENTER, before=0.5, after=0.5, keep_next=True)
    rows = [
        ("Model (Held-Out Test Data, Errors in Rs/kg)", "R\u00b2", "MAE (Rs/kg)", "RMSE (Rs/kg)"),
        ("Linear Regression, mango subset (n = 17,358)", "0.905", "10.81", "21.16"),
        ("Random Forest, mango subset (n = 17,358)", "0.697", "24.13", "37.85"),
        ("Linear Regression, all 13 crops (n = 115,355)", "0.956", "6.90", "13.95"),
    ]
    tbl = doc.add_table(rows=len(rows), cols=4)
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    for r, row in enumerate(rows):
        for c, val in enumerate(row):
            p = tbl.rows[r].cells[c].paragraphs[0]
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT if c == 0 else WD_ALIGN_PARAGRAPH.CENTER
            p.paragraph_format.space_before, p.paragraph_format.space_after = Pt(0.5), Pt(0.5)
            set_font(p.add_run(val), 9.5, bold=(r == 0))

    add_p(doc, [
        ("MLlib & Streaming Interpretation. ", 11, True, False),
        ("On 2026 mango data, LR beat RF (R\u00b2 0.905 vs. 0.697) because trees cannot extrapolate above training ceilings (~Rs\u00a0250/kg, Fig. 3), while lag-based LR tracks inflation. K-Means (k = 2, train Sil 0.458, held-out test Sil 0.349) separated 73 hubs (Lahore, Faisalabad: Rs\u00a0147.51/kg) from 44 producing mandis (Rs\u00a0138.79/kg) with slight overlap. ", 11, False, False),
        ("Streaming (Stage 7): ", 11, True, False),
        ("160 reports \u00d7 3 quotes (MIN, FQP, MAX) = 480 events persisted at 100% parity (480/480, 0 dropped) to HDFS and MongoDB; live ", 11, False, False),
        ("amis.pk", 11, False, True), (" polling on ", 11, False, False), ("amis-official-updates", 11, False, True),
        (" confirmed off-season status (0 new reports after 2026-10-20).", 11, False, False),
    ], after=1.5)

    ft = doc.add_table(rows=1, cols=2)
    ft.alignment = WD_TABLE_ALIGNMENT.CENTER
    for idx, (fig_p, cap) in enumerate([
        (FIG2, "Fig. 2. Annual mango prices of four varieties: all climbed steeply after 2021; Chaunsa and Anwar Ratol passed Rs\u00a0260/kg in 2026."),
        (FIG3, "Fig. 3. Predicted vs. actual 2026 prices: Linear Regression tracks upward growth, while Random Forest flattens near Rs\u00a0250/kg."),
    ]):
        cell = ft.rows[0].cells[idx]
        p = cell.paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.add_run().add_picture(str(fig_p), width=Cm(7.3))
        cp = cell.add_paragraph()
        cp.alignment = WD_ALIGN_PARAGRAPH.CENTER
        cp.paragraph_format.space_before, cp.paragraph_format.space_after = Pt(0), Pt(1.5)
        set_font(cp.add_run(cap), 9.5, italic=True)

    h_sec(doc, "6. Challenges and Lessons Learned")
    add_p(doc, [("Hive Beeline failed until HADOOP_USER_NAME was unset and local joins enabled. The Spark-Kafka package had to match Spark's Scala 2.13 build, and Random Forest needed --driver-memory 4g to prevent OOM. Off-season polling used SHA-256 deduplication and explicit off-season status flags so dashboards never display unverified mango trades.", 11, False, False)])

    h_sec(doc, "7. Conclusion, Future Work and Declaration")
    add_p(doc, [
        ("Conclusion & Future Work. ", 11, True, False),
        ("The pipeline turns scattered daily bulletins into price discovery, seasonal timing, and risk intelligence for Punjab growers and traders. Future work will integrate Sindh and KP mandis with live auction feeds.", 11, False, False),
    ])
    add_p(doc, [
        ("Declaration: ", 11, True, False),
        ("\"This project is our own work, completed only by the student / group members named above.\" ", 11, False, False),
        ("AI Disclosure: ", 11, True, False),
        ("AI assistants (Claude and Gemini) helped scaffold pipeline scripts, dashboard layouts, and report formatting; all data collection, execution, and verification were done by the team. Signed: /s/ Abubakar (233534), /s/ Ahmad Alam (233566), /s/ M Umer (233538).", 11, False, False),
    ])

    h_sec(doc, "References")
    refs = (
        "[1] AMIS Govt. of Punjab, \"Daily wholesale market rates,\" http://www.amis.pk  "
        "[2] Apache Software Foundation, \"Hadoop 3.4.2,\" https://hadoop.apache.org  "
        "[3] M. Zaharia et al., \"Apache Spark,\" Commun. ACM, 59(11):56\u201365, 2016.  "
        "[4] A. Thusoo et al., \"Hive,\" Proc. VLDB Endow., 2(2):1626\u20131629, 2009.  "
        "[5] MongoDB Inc., \"MongoDB 8.0 manual,\" https://www.mongodb.com/docs  "
        "[6] X. Meng et al., \"MLlib,\" J. Mach. Learn. Res., 17(34):1\u20137, 2016.  "
        "[7] J. Kreps et al., \"Kafka,\" Proc. NetDB, 2011."
    )
    add_p(doc, [(refs, 10.0, False, False)], after=0)
    doc.save(DOCX)


if __name__ == "__main__":
    build()
