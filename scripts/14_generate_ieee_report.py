#!/usr/bin/env python3
"""Builds the 2-page IEEE-style report (Word .docx). PDF export is done through MS Word.
Layout: A4, 2 cm margins, two columns, Times New Roman 11 pt body."""
import json
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "report"
OUT_DIR.mkdir(exist_ok=True)
FIG = OUT_DIR / "fig1_pipeline.png"
FIG2 = OUT_DIR / "fig2_variety_trends.png"
FIG3 = OUT_DIR / "fig3_ml_holdout.png"
DOCX = OUT_DIR / "CS323L_Project_Group_233534.docx"

FONT = "Times New Roman"
BODY = 11


# ---------------------------------------------------------------- figures
def make_figure():
    plt.rcParams["font.family"] = "Times New Roman"
    fig, ax = plt.subplots(figsize=(3.3, 1.35), dpi=300)
    ax.set_xlim(0, 4)
    ax.set_ylim(0, 2)
    ax.axis("off")
    top = ["AMIS Punjab\nscraper", "HDFS\n(raw CSV)", "Spark cleaning\n(RDD + DF)", "HDFS\n(Parquet)"]
    bottom = ["Streamlit\ndashboard", "Kafka +\nSpark Streaming", "Spark MLlib\nLR, RF, K-Means", "Spark SQL,\nHive, MongoDB"]
    w, h = 0.86, 0.62
    for row, labels, y in ((0, top, 1.3), (1, bottom, 0.32)):
        for i, t in enumerate(labels):
            x = 0.07 + i * 1.0
            ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.06",
                                        fc="#f2f2f2", ec="black", lw=0.6))
            ax.text(x + w / 2, y + h / 2, t, ha="center", va="center", fontsize=5.2)
    arrow = dict(arrowstyle="-|>", lw=0.6, color="black", mutation_scale=6)
    for i in range(3):  # top row left -> right
        ax.annotate("", xy=(0.07 + (i + 1) * 1.0, 1.61), xytext=(0.07 + i * 1.0 + w, 1.61), arrowprops=arrow)
    ax.annotate("", xy=(3.5, 0.94), xytext=(3.5, 1.3), arrowprops=arrow)  # down on the right
    for i in (3, 2, 1):  # bottom row right -> left
        ax.annotate("", xy=(0.07 + (i - 1) * 1.0 + w, 0.63), xytext=(0.07 + i * 1.0, 0.63), arrowprops=arrow)
    fig.savefig(FIG, bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)


def make_chart_trends():
    plt.rcParams["font.family"] = "Times New Roman"
    dash_path = ROOT / "output" / "dashboard" / "dashboard_data.json"
    dash = json.loads(dash_path.read_text(encoding="utf-8"))
    agg = defaultdict(lambda: [0.0, 0])
    for row in dash["monthly_variety"]:
        v = row["mango_variety"]
        if v in ("Chaunsa", "Anwar Ratol", "Sindhri", "Dusehri"):
            n = int(row["observations"])
            agg[(v, int(row["year"]))][0] += float(row["avg_fqp_kg"]) * n
            agg[(v, int(row["year"]))][1] += n

    series_cfg = [
        ("Chaunsa", "#b45309", "o"),
        ("Anwar Ratol", "#065f46", "s"),
        ("Sindhri", "#0369a1", "^"),
        ("Dusehri", "#9f1239", "D"),
    ]
    fig, ax = plt.subplots(figsize=(3.2, 1.34), dpi=300)
    for var, color, marker in series_cfg:
        years = sorted(y for (vv, y) in agg if vv == var)
        vals = [agg[(var, y)][0] / agg[(var, y)][1] for y in years]
        ax.plot(years, vals, color=color, marker=marker, lw=1.3, ms=3.5, label=var)

    ax.set_xlabel("Harvest Year", fontsize=7.0, labelpad=2)
    ax.set_ylabel("Mean FQP (Rs/kg)", fontsize=7.0, labelpad=2)
    ax.tick_params(labelsize=6.5, length=2.5, pad=2)
    ax.set_xticks(range(2020, 2027))
    ax.grid(True, linestyle="--", linewidth=0.4, alpha=0.5)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.legend(loc="upper left", frameon=False, fontsize=6.2, handlelength=1.6, labelspacing=0.2)
    fig.savefig(FIG2, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def make_chart_ml():
    plt.rcParams["font.family"] = "Times New Roman"
    reg_path = ROOT / "output" / "metrics" / "09_regression_metrics.json"
    samples = json.loads(reg_path.read_text(encoding="utf-8"))["mango_test_predictions_sample"]
    actual = [r["actual_fqp_kg"] for r in samples]
    pred_rf = [r["predicted_rf_kg"] for r in samples]
    pred_lr = [r["predicted_lr_kg"] for r in samples]

    fig, ax = plt.subplots(figsize=(3.2, 1.34), dpi=300)
    ax.scatter(actual, pred_rf, c="#d97706", alpha=0.55, s=7, edgecolors="none", label="Random Forest (R\u00b2=0.697)")
    ax.scatter(actual, pred_lr, c="#065f46", alpha=0.65, s=7, edgecolors="none", label="Linear Reg. (R\u00b2=0.905)")
    lo = min(min(actual), min(pred_lr), min(pred_rf)) - 10
    hi = max(max(actual), max(pred_lr), max(pred_rf)) + 10
    ax.plot([lo, hi], [lo, hi], "k--", lw=0.9, label="Ideal y = x")
    ax.set_xlim(lo, hi)
    ax.set_ylim(lo, hi)
    ax.set_xlabel("Actual FQP (Rs/kg)", fontsize=7.0, labelpad=2)
    ax.set_ylabel("Predicted FQP (Rs/kg)", fontsize=7.0, labelpad=2)
    ax.tick_params(labelsize=6.5, length=2.5, pad=2)
    ax.grid(True, linestyle="--", linewidth=0.4, alpha=0.5)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.legend(loc="upper left", frameon=False, fontsize=6.0, handletextpad=0.3, labelspacing=0.2)
    fig.savefig(FIG3, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


# ---------------------------------------------------------------- docx helpers
def set_font(run, size=BODY, bold=False, italic=False, small_caps=False):
    run.text = run.text.replace("Rs ", "Rs\u00a0").replace("k = 2", "k\u00a0=\u00a02")
    run.font.name = FONT
    run._element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
    run.font.size = Pt(size)
    run.bold = bold
    run.italic = italic
    run.font.small_caps = small_caps


def para(doc, text="", size=BODY, align=WD_ALIGN_PARAGRAPH.JUSTIFY, indent=True,
         before=0, after=0, bold=False, italic=False):
    p = doc.add_paragraph()
    p.alignment = align
    pf = p.paragraph_format
    pf.space_before = Pt(before)
    pf.space_after = Pt(after)
    pf.line_spacing = 1.0
    if indent:
        pf.first_line_indent = Cm(0.35)
    if text:
        set_font(p.add_run(text), size, bold, italic)
    return p


def rich(doc, parts, size=BODY, indent=True, after=0):
    """parts: list of (text, style) where style in '', 'b', 'i', 'bi'."""
    p = para(doc, indent=indent, size=size, after=after)
    for text, st in parts:
        set_font(p.add_run(text), size, bold="b" in st, italic="i" in st)
    return p


def h1(doc, text):
    p = para(doc, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, before=6, after=2)
    p.paragraph_format.keep_with_next = True
    set_font(p.add_run(text), BODY, small_caps=True)


def h2(doc, text):
    p = para(doc, align=WD_ALIGN_PARAGRAPH.LEFT, indent=False, before=3, after=1)
    p.paragraph_format.keep_with_next = True
    set_font(p.add_run(text), BODY, italic=True)


def set_columns(section, num, space_cm=0.5):
    sectPr = section._sectPr
    cols = sectPr.find(qn("w:cols"))
    if cols is None:
        cols = OxmlElement("w:cols")
        sectPr.append(cols)
    cols.set(qn("w:num"), str(num))
    cols.set(qn("w:space"), str(int(space_cm * 567)))


def cell_border(cell, **edges):
    tcPr = cell._tc.get_or_add_tcPr()
    borders = OxmlElement("w:tcBorders")
    for edge, val in edges.items():
        el = OxmlElement(f"w:{edge}")
        el.set(qn("w:val"), val)
        el.set(qn("w:sz"), "6")
        el.set(qn("w:color"), "000000")
        borders.append(el)
    tcPr.append(borders)


# ---------------------------------------------------------------- content
def build():
    make_figure()
    make_chart_trends()
    make_chart_ml()
    doc = Document()
    st = doc.styles["Normal"]
    st.font.name = FONT
    st.font.size = Pt(BODY)
    st.element.rPr.rFonts.set(qn("w:eastAsia"), FONT)

    s0 = doc.sections[0]
    s0.page_width, s0.page_height = Cm(21.0), Cm(29.7)
    for m in ("left_margin", "right_margin", "top_margin", "bottom_margin"):
        setattr(s0, m, Cm(2.0))

    # ---- title + authors (single column)
    para(doc, "Big Data Project: Mango Price Analytics for Punjab Wholesale Markets",
         size=14, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, after=2, bold=True)
    para(doc, "CS-323 / CS323L Big Data Analytics (BSCS-B) \u00b7 Track: Approved AMIS Mandi \u00b7 Instructor: Mr. Abdul Ghani",
         size=9.5, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, after=4, italic=True)

    tbl = doc.add_table(rows=1, cols=3)
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    authors = [("Abubakar (Leader)", "233534"), ("Ahmad Alam", "233566"), ("M Umer", "233538")]
    for cell, (name, reg) in zip(tbl.rows[0].cells, authors):
        cell.paragraphs[0].alignment = WD_ALIGN_PARAGRAPH.CENTER
        set_font(cell.paragraphs[0].add_run(name), BODY)
        for line in (f"Reg. No. {reg}", "Dept. of Computer Science", "Air University Multan Campus"):
            p = cell.add_paragraph()
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            p.paragraph_format.space_after = Pt(0)
            set_font(p.add_run(line), 10, italic=(line != f"Reg. No. {reg}"))
        for p in cell.paragraphs:
            p.paragraph_format.space_after = Pt(0)
    para(doc, "", size=4, indent=False)

    s1 = doc.add_section(WD_SECTION.CONTINUOUS)
    set_columns(s1, 2)

    # ---- abstract
    rich(doc, [("Abstract", "bi"), ("\u2014Mango prices in Punjab change a lot from one mandi to another and "
         "from one month to the next, but the official figures are spread over thousands of daily bulletins. "
         "We collected 577,909 records from the AMIS Punjab portal and built a pipeline on Hadoop, Spark, Hive, "
         "MongoDB and Kafka to clean, query, model and stream them. After cleaning, 126,543 mango records from "
         "122 markets were kept. A linear regression model trained only on past prices predicted unseen 2026 "
         "mango prices with an R\u00b2 of 0.905, and K-Means separated the markets into two groups.", "b")],
         indent=False, after=3, size=10)
    rich(doc, [("Index Terms", "bi"), ("\u2014Big data, Hadoop, Spark, Kafka, MongoDB, agricultural prices.", "b")],
         indent=False, size=10)

    # ---- I
    h1(doc, "I. Introduction")
    para(doc, "Pakistan is a major mango producer and most of the crop moves through Punjab\u2019s wholesale "
              "markets. Daily rates appear on the AMIS website [1], but each page covers one day and one "
              "mandi, so growers cannot easily compare markets or spot seasonal shifts. We answer three "
              "questions: (Q1) which mandis pay the highest and lowest average mango prices, (Q2) how rates "
              "move across months and years, and (Q3) which markets and varieties fluctuate most.")

    # ---- II
    h1(doc, "II. Dataset")
    para(doc, "A Python scraper pulled AMIS Punjab rates from May 2020 to November 2026: 577,909 raw rows "
              "(72.61 MB) across 124 markets. Seven mango varieties (Chaunsa, Sindhri, Anwar Ratol, Dusehri, "
              "Desi, Malda and Saharni) total 126,580 rows. Since mango trades only from May to October, we "
              "kept six year-round vegetables (tomato, onion, brinjal, green chilli, cabbage and cauliflower) "
              "so the dataset passed 500,000 real rows without duplication.")
    para(doc, "5Vs: Volume (577,909 rows, 72.61 MB), Velocity (daily bulletins + Kafka streaming), Variety "
              "(13 crops, CSV/Parquet/MongoDB JSON), Veracity (187 typos dropped, 513,389 NULL quantities "
              "preserved), and Value (multi-mandi price intelligence).")

    # ---- III
    h1(doc, "III. System Architecture")
    para(doc, "Fig. 1 shows the pipeline. Raw CSV lands in HDFS [2], Spark [3] cleans it to Parquet, and the "
              "clean tables feed Spark SQL, Hive [4], MongoDB [5] and Spark MLlib [6], while Kafka [7] handles "
              "streaming for a Streamlit dashboard. Everything ran on WSL2 Ubuntu with Hadoop 3.4.2, Spark "
              "4.0.1, Hive 4.0.1, MongoDB 8.0 and Kafka 3.9 (KRaft).")
    p = para(doc, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, before=2)
    p.add_run().add_picture(str(FIG), width=Cm(7.8))
    para(doc, "Fig. 1.  Data flow of the project pipeline.", size=9, align=WD_ALIGN_PARAGRAPH.CENTER,
         indent=False, after=2)

    # ---- IV
    h1(doc, "IV. Implementation")
    h2(doc, "A. Storage and Cleaning")
    para(doc, "HDFS holds the raw file in one block (replication 1). An RDD pass counted rows per crop, while "
              "DataFrames converted prices to Rs/kg, fixed spelling (\u201cAnwer Ratol\u201d to \u201cAnwar "
              "Ratol\u201d), dropped 187 invalid price rows (e.g., min below Rs 5/kg or max over 5x min), and "
              "kept missing quantities as NULL. Cleaning left 577,722 rows (126,543 mango).")
    h2(doc, "B. Queries")
    para(doc, "Q1 to Q3 ran in Spark SQL on Parquet tables, and three Hive queries via Beeline checked market "
              "premiums, seasonal leaders and volatility, saving all outputs as CSV.")
    h2(doc, "C. MongoDB")
    para(doc, "Each report maps cleanly to a MongoDB document with nested location, commodity, date and price "
              "fields and nullable quantity. Three collections (mango_prices, market_summaries and "
              "commodity_overview) were queried with aggregation pipelines.")
    h2(doc, "D. Machine Learning")
    para(doc, "Regression predicts FQP from the prior report and the mean and spread of the previous seven "
              "reports, avoiding future leakage. Data before 22 December 2025 trained Linear Regression and a "
              "45-tree Random Forest (depth 10); later data tested them. For clustering, 117 markets were "
              "described by mean price, std, spread, count and CV, split 80/20, and K-Means selected k by "
              "training silhouette before checking the 22 held-out markets.")
    h2(doc, "E. Streaming")
    para(doc, "Kafka uses two topics: amis-official-updates (deduplicated live AMIS polls and dashboard "
              "auctions) and mango-replay-demo (160 real reports at three quotes each). Spark Structured "
              "Streaming writes both to HDFS and MongoDB (480 test events stored).")

    # ---- V
    h1(doc, "V. Results and Visual Insights")
    para(doc, "Q1: Among markets with at least 30 reports, Farooqabad had the highest average mango price "
              "(Rs 224.62/kg) and Ahmadpur East the lowest (Rs 96.03/kg). Markets far from the growing belt, "
              "such as Narowal and Shakargarh, pay clearly more than the southern producing districts. Chaunsa "
              "was the dearest variety on average (Rs 168.60/kg) and Desi the cheapest (Rs 78.54/kg).")
    para(doc, "Q2: Prices fall in June and July when supply peaks (Rs 137 to 140/kg) and climb again in "
              "September and October as the season ends (Rs 165 and Rs 204/kg). Fig. 2 shows how the yearly "
              "average more than doubled, from Rs 93.73/kg in 2021 to Rs 205.02/kg in 2026.")
    p2 = para(doc, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, before=2)
    p2.paragraph_format.keep_with_next = True
    p2.add_run().add_picture(str(FIG2), width=Cm(7.6))
    para(doc, "Fig. 2.  Annual wholesale prices of four major mango varieties (2020\u20132026). All four climbed "
              "steeply after 2021, with Chaunsa and Anwar Ratol passing Rs 260/kg in 2026.",
         size=9, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, after=3)

    para(doc, "Q3: Yazman was the most unstable market with a CV of 48.2%. Desi mango showed the largest swings "
              "in several markets and reached a CV of 61% in Mian Channu. Table I lists the model results.")

    cap = para(doc, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, before=3)
    set_font(cap.add_run("Table I"), 9, small_caps=True)
    cap.paragraph_format.keep_with_next = True
    cap2 = para(doc, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, after=2)
    set_font(cap2.add_run("Model Results on Test Data (Errors in Rs/kg)"), 9, small_caps=True)
    cap2.paragraph_format.keep_with_next = True

    rows = [("Model", "R\u00b2", "MAE", "RMSE"),
            ("Linear Regression, mango", "0.905", "10.81", "21.16"),
            ("Random Forest, mango", "0.697", "24.13", "37.85"),
            ("Linear Regression, all crops", "0.956", "6.90", "13.95")]
    t = doc.add_table(rows=len(rows), cols=4)
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    t.autofit = False
    widths = (Cm(4.2), Cm(1.3), Cm(1.3), Cm(1.4))
    grid = t._tbl.tblGrid
    for gc, w in zip(grid.findall(qn("w:gridCol")), widths):
        gc.set(qn("w:w"), str(int(w.twips)))
    for r, row in enumerate(rows):
        for c, val in enumerate(row):
            cell = t.cell(r, c)
            cell.width = widths[c]
            p = cell.paragraphs[0]
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT if c == 0 else WD_ALIGN_PARAGRAPH.CENTER
            p.paragraph_format.space_after = Pt(0)
            p.paragraph_format.keep_with_next = r < len(rows) - 1
            set_font(p.add_run(val), 9, bold=(r == 0))
            edges = {}
            if r == 0:
                edges.update(top="single", bottom="single")
            if r == len(rows) - 1:
                edges.update(bottom="single")
            if edges:
                cell_border(cell, **edges)

    para(doc, "Linear regression beat the random forest on 2026 mango prices (Fig. 3). A tree cannot predict "
              "above the prices it saw in training, while a linear model on lag features tracks the upward "
              "shift. K-Means gave the best training silhouette (0.458) at k = 2: 73 larger hub markets such "
              "as Lahore and Faisalabad (Rs 147.51/kg) and 44 producing-belt markets (Rs 138.79/kg). On the "
              "held-out markets the silhouette was 0.349, so the groups are real but overlap slightly.",
         before=3)
    p3 = para(doc, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, before=2)
    p3.paragraph_format.keep_with_next = True
    p3.add_run().add_picture(str(FIG3), width=Cm(7.6))
    para(doc, "Fig. 3.  Predicted vs. actual 2026 mango prices. Linear Regression follows the upward shift, "
              "while Random Forest flattens near Rs 250/kg.",
         size=9, align=WD_ALIGN_PARAGRAPH.CENTER, indent=False, after=3)

    # ---- VI
    h1(doc, "VI. Challenges")
    para(doc, "Hive Beeline kept failing until we unset HADOOP_USER_NAME and switched to local joins. The Kafka "
              "connector had to match the Scala 2.13 build of Spark, and the random forest ran out of memory "
              "until the driver got 4 GB. Off-season polling also needed care, because AMIS publishes no mango "
              "rates after October and we did not want the dashboard to show trades that never happened.")

    # ---- VII
    h1(doc, "VII. Conclusion and Declaration")
    para(doc, "The pipeline turns scattered daily bulletins into answers a grower or trader can use: which "
              "market pays more, when to sell and how risky a market is. In future we want to add markets "
              "from Sindh and Khyber Pakhtunkhwa and live auction feeds.")
    para(doc, "Declaration: \u201cThis project is our own work, completed only by the student group members "
              "named above.\u201d AI coding assistance scaffolded scripts and layouts; all execution and "
              "verification were done by the team. Signed: /s/ Abubakar (233534), /s/ Ahmad Alam (233566), "
              "/s/ M Umer (233538).", size=10)

    # ---- references
    h1(doc, "References")
    refs = [
        "Agriculture Marketing Information Service, Govt. of Punjab, \u201cDaily wholesale market rates.\u201d "
        "[Online]. Available: http://www.amis.pk",
        "The Apache Software Foundation, \u201cApache Hadoop 3.4.2 documentation.\u201d [Online]. "
        "Available: https://hadoop.apache.org",
        "M. Zaharia et al., \u201cApache Spark: A unified engine for big data processing,\u201d "
        "Commun. ACM, vol. 59, no. 11, pp. 56\u201365, 2016.",
        "A. Thusoo et al., \u201cHive: A warehousing solution over a map-reduce framework,\u201d "
        "Proc. VLDB Endow., vol. 2, no. 2, pp. 1626\u20131629, 2009.",
        "MongoDB Inc., \u201cMongoDB 8.0 manual.\u201d [Online]. Available: https://www.mongodb.com/docs",
        "X. Meng et al., \u201cMLlib: Machine learning in Apache Spark,\u201d J. Mach. Learn. Res., "
        "vol. 17, no. 34, pp. 1\u20137, 2016.",
        "J. Kreps, N. Narkhede, and J. Rao, \u201cKafka: A distributed messaging system for log "
        "processing,\u201d in Proc. NetDB, 2011, pp. 1\u20137.",
    ]
    for i, r in enumerate(refs, 1):
        p = para(doc, indent=False, size=9, align=WD_ALIGN_PARAGRAPH.LEFT)
        p.paragraph_format.left_indent = Cm(0.6)
        p.paragraph_format.first_line_indent = Cm(-0.6)
        set_font(p.add_run(f"[{i}]\t{r}"), 9)
        p.paragraph_format.tab_stops.add_tab_stop(Cm(0.6))

    doc.save(DOCX)
    print(f"Saved {DOCX}")


if __name__ == "__main__":
    build()
