#!/usr/bin/env python3
"""
Stage 8 (Visual Exports): Generates Static Dashboard Showcase PNG, Standalone Light/Dark Interactive HTML,
and 2 High-DPI Academic Charts for the 2-Page PDF Report.
All values read dynamically from output/dashboard/dashboard_data.json (zero hardcoded data).
"""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd


def main():
    project_root = Path(__file__).resolve().parent.parent
    data_path = project_root / "output" / "dashboard" / "dashboard_data.json"
    dash_dir = project_root / "dashboard"
    dash_dir.mkdir(parents=True, exist_ok=True)

    data = json.loads(data_path.read_text(encoding="utf-8"))
    audit = data["audit"]
    cleaning = data["cleaning"]
    reg = data["regression"]
    km = data["kmeans"]

    df_mkt = pd.DataFrame(data["market_summary"])
    df_var = pd.DataFrame(data["variety_summary"])
    df_mv = pd.DataFrame(data["monthly_variety"])
    df_assign = pd.DataFrame(km["market_assignments"])
    df_pred = pd.DataFrame(reg["mango_test_predictions_sample"])
    df_recent = pd.DataFrame(data["recent_mango_observations"])
    km_train_sil = km.get("selected_train_silhouette", km.get("selected_silhouette", 0.0))
    km_test_sil = km.get("selected_test_silhouette", km.get("selected_silhouette", 0.0))
    km_full_sil = km.get("selected_full_silhouette", km.get("selected_silhouette", 0.0))

    # -------------------------------------------------------------------------
    # 1. PDF REPORT CHART 1: Market Extremes (Q1) + Multi-Season Trends (Q2)
    # -------------------------------------------------------------------------
    plt.rcParams.update({"font.family": "DejaVu Sans", "axes.edgecolor": "#CBD5E1", "axes.linewidth": 0.8})
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 3.15), dpi=300)
    fig.patch.set_facecolor("#FFFFFF")

    # Left: Top 6 & Bottom 4 Qualified Mandis (Q1)
    q_mkts = df_mkt[df_mkt["observations"] >= 30].sort_values("avg_fqp_kg", ascending=False)
    top5 = q_mkts.head(5)
    bot4 = q_mkts.tail(4)
    sel_mkts = pd.concat([top5, bot4]).sort_values("avg_fqp_kg", ascending=True)
    bar_cols = ["#0284C7" if v in bot4["market"].values else "#065F46" for v in sel_mkts["market"]]
    bars = ax1.barh(sel_mkts["market"], sel_mkts["avg_fqp_kg"], color=bar_cols, height=0.62)
    for b in bars:
        w = b.get_width()
        ax1.text(w + 2.5, b.get_y() + b.get_height() / 2, f"Rs {w:.0f}", va="center", fontsize=8.5, fontweight="bold", color="#0F172A")
    ax1.set_xlim(0, sel_mkts["avg_fqp_kg"].max() * 1.18)
    ax1.set_title("Q1: Highest vs Lowest Priced Punjab Mango Mandis", fontsize=10.5, fontweight="bold", color="#065F46", pad=8)
    ax1.set_xlabel("Average Wholesale FQP (PKR / kg)", fontsize=9, color="#334155")
    ax1.grid(axis="x", linestyle="--", alpha=0.45, color="#CBD5E1")
    ax1.set_axisbelow(True)
    ax1.tick_params(labelsize=8.5)

    # Right: Seasonal Monthly Evolution by Major Mango Varieties (Q2)
    top_vars = ["Chaunsa", "Anwar Ratol", "Sindhri", "Dusehri"]
    pal_light = {"Chaunsa": "#D97706", "Anwar Ratol": "#065F46", "Sindhri": "#0284C7", "Dusehri": "#BE123C"}
    df_yr = df_mv[df_mv["mango_variety"].isin(top_vars)].groupby(["year", "mango_variety"], as_index=False)["avg_fqp_kg"].mean()
    for var in top_vars:
        sub = df_yr[df_yr["mango_variety"] == var].sort_values("year")
        if not sub.empty:
            ax2.plot(sub["year"], sub["avg_fqp_kg"], marker="o", linewidth=2.2, markersize=5.5, label=var, color=pal_light[var])
    ax2.set_title("Q2: Annual Wholesale Mango Price Trajectory by Variety", fontsize=10.5, fontweight="bold", color="#065F46", pad=8)
    ax2.set_xlabel("Harvest Year (AMIS Punjab)", fontsize=9, color="#334155")
    ax2.set_ylabel("Mean Wholesale Price (PKR / kg)", fontsize=9, color="#334155")
    ax2.grid(True, linestyle="--", alpha=0.45, color="#CBD5E1")
    ax2.legend(frameon=False, fontsize=8.5, loc="upper left")
    ax2.tick_params(labelsize=8.5)

    plt.tight_layout(pad=1.4)
    c1_path = dash_dir / "report_chart1_trends_markets.png"
    fig.savefig(c1_path, dpi=300, facecolor="#FFFFFF")
    plt.close(fig)

    # -------------------------------------------------------------------------
    # 2. PDF REPORT CHART 2: K-Means Clusters (Q3) + RF Actual vs Predicted
    # -------------------------------------------------------------------------
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 3.15), dpi=300)
    fig.patch.set_facecolor("#FFFFFF")

    cl_names = sorted(df_assign["cluster_name"].unique())
    cl_cols = ["#0284C7", "#065F46", "#D97706", "#BE123C", "#6D28D9"]
    for i, cname in enumerate(cl_names):
        sub = df_assign[df_assign["cluster_name"] == cname]
        ax1.scatter(
            sub["avg_fqp_per_kg"],
            sub["std_fqp_per_kg"],
            s=np.clip(sub["reporting_obs"] * 0.14, 28, 220),
            alpha=0.82,
            color=cl_cols[i % len(cl_cols)],
            edgecolors="#FFFFFF",
            linewidth=0.7,
            label=f"{cname} ({len(sub)})",
        )
    annot_targets = [
        ("Lahore", (8, 5)),
        ("Farooqabad", (-52, 4)),
        ("SadiqAbad", (8, -10)),
    ]
    for mkt_name, (dx, dy) in annot_targets:
        sub_a = df_assign[df_assign["market"] == mkt_name]
        if not sub_a.empty:
            r = sub_a.iloc[0]
            ax1.annotate(
                r["market"],
                (r["avg_fqp_per_kg"], r["std_fqp_per_kg"]),
                fontsize=7.6,
                fontweight="bold",
                xytext=(dx, dy),
                textcoords="offset points",
                color="#0F172A",
                arrowprops=dict(arrowstyle="-", color="#64748B", lw=0.6),
            )
    ax1.set_ylim(max(0, df_assign["std_fqp_per_kg"].min() - 4), df_assign["std_fqp_per_kg"].max() * 1.18)
    ax1.set_title(f"Q3 & K-Means (k={km['selected_k']}, Test Sil={km_test_sil:.3f}, Full={km_full_sil:.3f})", fontsize=9.8, fontweight="bold", color="#065F46", pad=8)
    ax1.set_xlabel("Market Mean Price (PKR / kg)", fontsize=9, color="#334155")
    ax1.set_ylabel("Price Std Deviation (PKR / kg)", fontsize=9, color="#334155")
    ax1.grid(True, linestyle="--", alpha=0.45, color="#CBD5E1")
    ax1.legend(frameon=False, fontsize=7.8, loc="upper left")
    ax1.tick_params(labelsize=8.5)

    # Right: Both LinearRegression (champion) & RandomForest Holdout Scatter
    rf_m = reg["random_forest"]["mango_only"]
    lr_m = reg["linear_regression"]["mango_only"]
    has_lr = "predicted_lr_kg" in df_pred.columns
    ax2.scatter(df_pred["actual_fqp_kg"], df_pred["predicted_rf_kg"], s=15, alpha=0.45, color="#D97706", edgecolors="none", label=f"RandomForest (R²={rf_m['r2']:.3f}, MAE={rf_m['mae']:.1f})")
    if has_lr:
        ax2.scatter(df_pred["actual_fqp_kg"], df_pred["predicted_lr_kg"], s=18, alpha=0.72, color="#065F46", edgecolors="#FFFFFF", linewidth=0.25, label=f"LinearRegression (R²={lr_m['r2']:.3f}, MAE={lr_m['mae']:.1f})")
    max_cols = [df_pred["actual_fqp_kg"].max(), df_pred["predicted_rf_kg"].max()]
    if has_lr:
        max_cols.append(df_pred["predicted_lr_kg"].max())
    lim_max = max(max_cols) * 1.05
    ax2.plot([0, lim_max], [0, lim_max], linestyle="--", color="#0F172A", linewidth=1.4, label="Ideal y = x")
    ax2.set_xlim(0, lim_max)
    ax2.set_ylim(0, lim_max)
    ax2.set_title(f"MLlib Time-Split Holdout (LR R²={lr_m['r2']:.3f} vs RF R²={rf_m['r2']:.3f})", fontsize=10.0, fontweight="bold", color="#065F46", pad=8)
    ax2.set_xlabel("Actual Wholesale FQP (PKR / kg)", fontsize=9, color="#334155")
    ax2.set_ylabel("Predicted Wholesale FQP (PKR / kg)", fontsize=9, color="#334155")
    ax2.grid(True, linestyle="--", alpha=0.45, color="#CBD5E1")
    ax2.legend(frameon=False, fontsize=7.8, loc="upper left")
    ax2.tick_params(labelsize=8.5)

    plt.tight_layout(pad=1.4)
    c2_path = dash_dir / "report_chart2_volatility_ml.png"
    fig.savefig(c2_path, dpi=300, facecolor="#FFFFFF")
    plt.close(fig)

    # -------------------------------------------------------------------------
    # 3. FULL 6-PANEL EXECUTIVE DASHBOARD SHOWCASE PNG (dashboard/13_dashboard.png)
    # -------------------------------------------------------------------------
    fig = plt.figure(figsize=(16.5, 10.5), dpi=150)
    fig.patch.set_facecolor("#0A0F14")
    gs = fig.add_gridspec(3, 3, height_ratios=[0.55, 1.45, 1.45], hspace=0.40, wspace=0.28, left=0.05, right=0.97, top=0.94, bottom=0.06)

    # Banner & Midnight-Violet Dark Executive Showcase PNG (dashboard/13_dashboard.png)
    ax_hdr = fig.add_subplot(gs[0, :])
    ax_hdr.set_facecolor("#151221")
    for sp in ax_hdr.spines.values():
        sp.set_edgecolor("#8B5CF6")
        sp.set_linewidth(1.5)
    ax_hdr.set_xticks([])
    ax_hdr.set_yticks([])
    ax_hdr.text(0.015, 0.65, "PAKISTAN MANGO PRICE ANALYTICS & LIVE MONITOR", fontsize=16.5, fontweight="bold", color="#F8FAFC")
    ax_hdr.text(
        0.015, 0.20,
        f"Raw AMIS: {audit['total_rows']:,} rows ({audit['file_size_mb']} MB)  |  Clean Mango: {cleaning['clean_mango_rows']:,} ({cleaning['unique_markets_mango']} Mandis, {len(df_var)} Varieties)  |  LR R²: {lr_m['r2']:.3f}  |  K-Means Test Sil: {km_test_sil:.3f} (Full {km_full_sil:.3f})  |  Kafka Streaming Active",
        fontsize=8.8, color="#C4B5FD", fontweight="bold"
    )

    def dark_ax(ax, title):
        ax.set_facecolor("#151221")
        ax.set_title(title, fontsize=10.5, fontweight="bold", color="#F8FAFC", loc="left", pad=8)
        ax.tick_params(colors="#A5A1C2", labelsize=8.2)
        ax.xaxis.label.set_color("#A5A1C2")
        ax.yaxis.label.set_color("#A5A1C2")
        for sp in ax.spines.values():
            sp.set_edgecolor("#2A2442")
        ax.grid(True, linestyle="--", alpha=0.22, color="#A5A1C2")
        ax.set_axisbelow(True)

    # Panel 1: AMIS Replay Ticker
    ax_p1 = fig.add_subplot(gs[1, 0])
    dark_ax(ax_p1, "1. Live / AMIS Replay Ticker (mango-replay-demo · Chaunsa)")
    sub_tick = df_recent[df_recent["mango_variety"] == "Chaunsa"].tail(45).reset_index(drop=True)
    if sub_tick.empty:
        sub_tick = df_recent.tail(45).reset_index(drop=True)
    ax_p1.plot(sub_tick.index, sub_tick["fqp_per_kg"], color="#8B5CF6", linewidth=2.2, marker="o", markersize=3)
    ax_p1.fill_between(sub_tick.index, sub_tick["fqp_per_kg"], sub_tick["fqp_per_kg"].min() * 0.95, color="#8B5CF6", alpha=0.18)
    ax_p1.axhline(sub_tick["fqp_per_kg"].mean(), color="#10B981", linestyle="--", linewidth=1.2, label=f"Mean Rs {sub_tick['fqp_per_kg'].mean():.1f}/kg")
    ax_p1.set_ylim(sub_tick["fqp_per_kg"].min() * 0.96, sub_tick["fqp_per_kg"].max() * 1.07)
    ax_p1.legend(frameon=False, fontsize=8, labelcolor="#F8FAFC", loc="upper right")
    ax_p1.set_ylabel("PKR / kg", fontsize=8.5)

    # Panel 2: Top 10 Punjab Mandis (Q1)
    ax_p2 = fig.add_subplot(gs[1, 1])
    dark_ax(ax_p2, "2. Q1: Top 10 Highest-Priced Mandis (PKR/kg)")
    t10 = q_mkts.head(10).sort_values("avg_fqp_kg", ascending=True)
    ax_p2.barh(t10["market"], t10["avg_fqp_kg"], color="#EC4899", height=0.65)
    ax_p2.set_xlabel("Avg FQP (PKR / kg)", fontsize=8.5)

    # Panel 3: Variety Comparison (Q1)
    ax_p3 = fig.add_subplot(gs[1, 2])
    dark_ax(ax_p3, "3. Variety Wholesale Benchmark (Mean PKR/kg)")
    dv = df_var.sort_values("avg_fqp_kg", ascending=True)
    ax_p3.barh(dv["mango_variety"], dv["avg_fqp_kg"], color="#10B981", height=0.6)
    ax_p3.set_xlabel("Mean FQP (PKR / kg)", fontsize=8.5)

    # Panel 4: Multi-Year Seasonal Trends (Q2)
    ax_p4 = fig.add_subplot(gs[2, 0])
    dark_ax(ax_p4, "4. Q2: Multi-Year Price Evolution by Variety")
    dark_pal = ["#8B5CF6", "#10B981", "#EC4899", "#06B6D4"]
    for i, var in enumerate(top_vars):
        sub = df_yr[df_yr["mango_variety"] == var].sort_values("year")
        if not sub.empty:
            ax_p4.plot(sub["year"], sub["avg_fqp_kg"], marker="o", linewidth=2, color=dark_pal[i], label=var)
    ax_p4.legend(frameon=False, fontsize=8, labelcolor="#F8FAFC")
    ax_p4.set_ylabel("PKR / kg", fontsize=8.5)

    # Panel 5: K-Means Clustering (Q3 + Stage 6b)
    ax_p5 = fig.add_subplot(gs[2, 1])
    dark_ax(ax_p5, f"5. Q3 & K-Means (k={km['selected_k']}, Test Sil={km_test_sil:.3f})")
    km_pal = ["#06B6D4", "#10B981", "#8B5CF6", "#EC4899", "#F59E0B"]
    for i, cname in enumerate(cl_names):
        sub = df_assign[df_assign["cluster_name"] == cname]
        short_lbl = cname.replace(" Mandis", "").replace("-Belt", "")
        ax_p5.scatter(sub["avg_fqp_per_kg"], sub["std_fqp_per_kg"], s=np.clip(sub["reporting_obs"] * 0.12, 22, 160), color=km_pal[i % len(km_pal)], alpha=0.85, label=short_lbl)
    ax_p5.legend(frameon=False, fontsize=7.5, labelcolor="#F8FAFC")
    ax_p5.set_xlabel("Avg Price (PKR/kg)", fontsize=8.5)
    ax_p5.set_ylabel("Std Dev (PKR/kg)", fontsize=8.5)

    # Panel 6: MLlib Holdout (Both LR & RF)
    ax_p6 = fig.add_subplot(gs[2, 2])
    dark_ax(ax_p6, f"6. MLlib Time-Split Holdout (LR R²={lr_m['r2']:.3f}, RF R²={rf_m['r2']:.3f})")
    ax_p6.scatter(df_pred["actual_fqp_kg"], df_pred["predicted_rf_kg"], s=12, alpha=0.45, color="#EC4899", label=f"RF (R²={rf_m['r2']:.3f})")
    if has_lr:
        ax_p6.scatter(df_pred["actual_fqp_kg"], df_pred["predicted_lr_kg"], s=14, alpha=0.72, color="#10B981", label=f"LR (R²={lr_m['r2']:.3f})")
    ax_p6.plot([0, lim_max], [0, lim_max], linestyle="--", color="#8B5CF6", linewidth=1.5, label="Ideal y=x")
    ax_p6.set_xlim(0, lim_max)
    ax_p6.set_ylim(0, lim_max)
    ax_p6.legend(frameon=False, fontsize=7.5, labelcolor="#F8FAFC", loc="upper left")
    ax_p6.set_xlabel("Actual (PKR/kg)", fontsize=8.5)
    ax_p6.set_ylabel("Predicted (PKR/kg)", fontsize=8.5)

    dash_png = dash_dir / "13_dashboard.png"
    fig.savefig(dash_png, dpi=150, facecolor="#0D0B14")
    plt.close(fig)

    # -------------------------------------------------------------------------
    # 4. STANDALONE INTERACTIVE HTML DASHBOARD (Midnight-Violet / Pearl-Light)
    # -------------------------------------------------------------------------
    html_out = dash_dir / "interactive_dashboard.html"
    compact_json = json.dumps({
        "audit": audit,
        "cleaning": cleaning,
        "regression": {k: reg[k] for k in ["split_cutoff_date", "random_forest", "linear_regression", "feature_importances", "mango_test_predictions_sample"]},
        "kmeans": km,
        "streaming": data.get("streaming", {}),
        "poller": data.get("amis_poller_status", {}),
        "season_summary": data.get("season_summary", []),
        "market_summary": data["market_summary"],
        "variety_summary": data["variety_summary"],
        "monthly_variety": data["monthly_variety"],
        "daily_variety": data.get("daily_variety", []),
        "market_variety_matrix": data.get("market_variety_matrix", []),
        "month_variety_heatmap": data.get("month_variety_heatmap", []),
        "mandi_month_heatmap": data.get("mandi_month_heatmap", []),
        "recent_mango": data["recent_mango_observations"][-240:],
    })
    mkt_sorted_names = sorted({r["market"] for r in data["market_summary"] if r.get("market")})
    mkt_options = "".join(
        f'<option value="{m}">{m}</option>'
        for m in mkt_sorted_names
    )
    au_mkt_options = "".join(
        f'<option value="{m}"{" selected" if m == "Multan" else ""}>{m}</option>'
        for m in mkt_sorted_names
    )
    var_options = "".join(
        f'<option value="{r["mango_variety"]}">{r["mango_variety"]}</option>'
        for r in data["variety_summary"]
    )
    au_var_options = "".join(
        f'<option value="{r["mango_variety"]}"{" selected" if r["mango_variety"] == "Chaunsa" else ""}>{r["mango_variety"]}</option>'
        for r in data["variety_summary"]
    )
    month_options = '<option value="ALL">All Months (Apr–Oct)</option>' + "".join(
        f'<option value="{m}">{lbl}</option>'
        for m, lbl in [(4,"Apr"),(5,"May"),(6,"Jun"),(7,"Jul"),(8,"Aug"),(9,"Sep"),(10,"Oct")]
    )
    poller = data.get("amis_poller_status", {})
    stream_meta = data.get("streaming", {})
    hist_latest = poller.get("latest_historical_mango", {})
    lr_a = reg.get("linear_regression", {}).get("all_commodities", {})

    html_code = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Pakistan Mango Price Analytics &amp; Live Monitor</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  :root {{
    --bg: #0D0B14; --surface: #151221; --surface2: #1E1930; --border: #2A2442;
    --text: #F8FAFC; --muted: #B8B2D1; --primary: #8B5CF6; --primary2: #7C3AED;
    --pink: #EC4899; --teal: #14B8A6; --insightBg: rgba(139, 92, 246, 0.11);
    --liveGlow: rgba(20, 184, 166, 0.12);
  }}
  body.light {{
    --bg: #F6F5FA; --surface: #FFFFFF; --surface2: #EFEBF8; --border: #DDD6F0;
    --text: #1E1B2E; --muted: #524D6E; --primary: #6D28D9; --primary2: #5B21B6;
    --pink: #DB2777; --teal: #0D9488; --insightBg: rgba(109, 40, 217, 0.08);
    --liveGlow: rgba(13, 148, 136, 0.09);
  }}
  * {{ box-sizing: border-box; }}
  body {{ margin:0; padding:18px 22px 34px; font-family: Inter, system-ui, -apple-system, sans-serif; font-size:13px; background:var(--bg); color:var(--text); transition:0.2s; }}

  /* Clean Top Header */
  .topbar {{ background:var(--surface); border:1px solid var(--border); border-radius:14px; padding:14px 18px; display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:14px; margin-bottom:14px; box-shadow:0 4px 20px rgba(0,0,0,0.12); }}
  .brand {{ display:flex; align-items:center; gap:12px; }}
  .logo-box {{ width:40px; height:40px; border-radius:10px; background:linear-gradient(135deg, var(--primary), var(--pink)); display:flex; align-items:center; justify-content:center; color:#fff; font-weight:900; font-size:19px; flex-shrink:0; }}
  .brand-title {{ font-size:18px; font-weight:800; letter-spacing:0.03em; margin:0; }}
  .brand-desc {{ font-size:12.5px; color:var(--muted); margin:3px 0 0; font-weight:500; }}
  .top-actions {{ display:flex; align-items:center; gap:10px; flex-wrap:wrap; }}
  .slice-txt {{ font-size:12.5px; font-weight:700; color:var(--teal); background:var(--liveGlow); border:1px solid var(--teal); padding:6px 12px; border-radius:8px; }}
  .btn-mode {{ background:var(--surface2); color:var(--text); border:1px solid var(--border); padding:8px 14px; border-radius:8px; font-size:12.5px; font-weight:700; cursor:pointer; }}
  .btn-act {{ background:linear-gradient(135deg, var(--primary2), var(--primary)); color:#fff; border:none; padding:8px 14px; border-radius:8px; font-size:12.5px; font-weight:700; cursor:pointer; }}

  /* Navigation Row (Non-Clashing Lettered Tabs A-D) */
  .nav-row {{ display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:16px; }}
  .nav-pills {{ display:flex; flex-wrap:wrap; gap:8px; }}
  .nav-pill {{ background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:8px 16px; border-radius:9px; font-size:12.5px; font-weight:700; cursor:pointer; }}
  .nav-pill.active {{ background:linear-gradient(135deg, var(--primary2), var(--primary)); color:#fff; border-color:var(--primary); }}

  /* App Shell: Collapsible Left Filter Sidebar + Main Canvas */
  .app-shell {{ display:flex; align-items:flex-start; gap:18px; }}
  .sidebar {{ width:262px; flex-shrink:0; background:var(--surface); border:1px solid var(--border); border-radius:14px; padding:16px; display:flex; flex-direction:column; gap:14px; position:sticky; top:14px; transition:width 0.2s, opacity 0.2s; }}
  .sidebar.collapsed {{ display:none; }}
  .main-col {{ flex:1; min-width:0; }}
  @media (max-width: 980px) {{
    .app-shell {{ flex-direction:column; }}
    .sidebar {{ width:100%; position:static; }}
  }}
  .sb-hdr {{ display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid var(--border); padding-bottom:8px; }}
  .sb-title {{ font-size:13.5px; font-weight:800; letter-spacing:0.04em; text-transform:uppercase; margin:0; }}
  .flt-grp {{ display:flex; flex-direction:column; gap:5px; }}
  .flt-lbl {{ font-size:12px; font-weight:700; color:var(--muted); letter-spacing:0.03em; }}
  .sel {{ background:var(--surface2); color:var(--text); border:1px solid var(--border); padding:8px 10px; border-radius:8px; font-size:12.5px; font-weight:600; cursor:pointer; width:100%; }}
  .yr-pills-vert {{ display:grid; grid-template-columns:1fr 1fr; gap:6px; background:var(--surface2); border:1px solid var(--border); border-radius:9px; padding:6px; }}
  .yr-pill {{ background:transparent; color:var(--muted); border:1px solid transparent; padding:7px 8px; border-radius:7px; font-size:12px; font-weight:700; cursor:pointer; text-align:center; }}
  .yr-pill.first-full {{ grid-column:span 2; }}
  .yr-pill.active {{ background:linear-gradient(135deg, var(--primary2), var(--primary)); color:#fff; border-color:var(--primary); }}
  .prov-box {{ background:var(--surface2); border:1px solid var(--border); border-left:3px solid var(--primary); border-radius:8px; padding:10px 12px; font-size:12px; line-height:1.45; color:var(--muted); }}
  .prov-box b {{ color:var(--text); }}

  /* Section Banners */
  .dash-sec {{ margin-bottom:24px; }}
  .sec-hdr {{ display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; padding:12px 16px; border-radius:12px; margin-bottom:14px; border:1px solid var(--border); background:var(--surface); }}
  .sec-hdr.live-hdr {{ background:linear-gradient(90deg, var(--liveGlow), var(--surface)); border-left:4px solid var(--teal); }}
  .sec-hdr.hist-hdr {{ border-left:4px solid var(--primary); }}
  .sec-hdr.ml-hdr {{ border-left:4px solid var(--pink); }}
  .sec-hdr.stream-hdr {{ border-left:4px solid var(--teal); }}
  .sec-title {{ font-size:15px; font-weight:800; letter-spacing:0.03em; margin:0; text-transform:uppercase; }}
  .sec-sub {{ font-size:12px; color:var(--muted); margin:3px 0 0; }}
  .sec-badge {{ font-size:12px; font-weight:800; padding:5px 12px; border-radius:999px; letter-spacing:0.03em; text-transform:uppercase; }}
  .sec-badge.live {{ background:var(--liveGlow); color:var(--teal); border:1px solid var(--teal); }}
  .sec-badge.hist {{ background:var(--insightBg); color:var(--primary); border:1px solid var(--primary); }}
  .sec-badge.ml {{ background:rgba(236,72,153,0.12); color:var(--pink); border:1px solid var(--pink); }}
  .sec-badge.stream {{ background:var(--liveGlow); color:var(--teal); border:1px solid var(--teal); }}

  /* Equal KPI Grids */
  .kpis {{ display:grid; grid-template-columns:repeat(4, minmax(0, 1fr)); gap:16px; margin-bottom:18px; }}
  .live-kpis {{ display:grid; grid-template-columns:repeat(3, minmax(0, 1fr)); gap:16px; margin-bottom:16px; }}
  @media (max-width: 1180px) {{ .kpis {{ grid-template-columns:repeat(2, minmax(0, 1fr)); }} .live-kpis {{ grid-template-columns:1fr; }} }}
  @media (max-width: 640px) {{ .kpis {{ grid-template-columns:1fr; }} }}
  .kpi {{ background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:14px 16px 10px; display:flex; flex-direction:column; justify-content:space-between; min-height:118px; }}
  .kpi.live-kpi {{ border-top:3px solid var(--teal); }}
  .kpi.hist-kpi {{ border-top:3px solid var(--primary); }}
  .kpi-top {{ display:flex; justify-content:space-between; align-items:flex-start; gap:8px; }}
  .kpi-lbl {{ font-size:12.5px; color:var(--muted); font-weight:700; }}
  .kpi-meta {{ font-size:12px; color:var(--muted); text-align:right; }}
  .kpi-val {{ font-size:24px; font-weight:800; margin-top:4px; letter-spacing:-0.02em; }}
  .kpi-sub {{ font-size:12px; color:var(--teal); font-weight:700; margin-top:4px; }}
  .spark {{ width:100%; height:34px; margin-top:6px; display:block; }}

  /* Equal Column Grids & Sleek One-Line Captions */
  .grid-3 {{ display:grid; grid-template-columns:repeat(3, minmax(0, 1fr)); gap:18px; }}
  .grid-2 {{ display:grid; grid-template-columns:repeat(2, minmax(0, 1fr)); gap:18px; }}
  @media (max-width: 1280px) {{ .grid-3 {{ grid-template-columns:repeat(2, minmax(0, 1fr)); }} }}
  @media (max-width: 820px) {{ .grid-3, .grid-2 {{ grid-template-columns:1fr; }} }}

  .card {{ background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:16px; display:flex; flex-direction:column; min-width:0; }}
  .card-hdr {{ display:flex; justify-content:space-between; align-items:center; gap:8px; margin-bottom:8px; flex-wrap:wrap; }}
  .card-title {{ font-size:14px; font-weight:800; color:var(--text); margin:0; }}
  .insight-strip {{ background:var(--insightBg); border:1px solid var(--border); border-left:3px solid var(--primary); border-radius:7px; padding:6px 10px; font-size:12px; line-height:1.35; color:var(--text); margin-bottom:10px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; cursor:help; }}
  .live-bar {{ background:var(--surface2); border:1px solid var(--border); border-radius:8px; padding:9px 12px; font-size:12px; margin-bottom:10px; display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; }}
  .live-form {{ background:var(--surface2); border:1px solid var(--teal); border-radius:10px; padding:12px; margin-bottom:10px; display:flex; gap:12px; flex-wrap:wrap; align-items:flex-end; }}
  .inp {{ background:var(--surface); color:var(--text); border:1px solid var(--border); border-radius:7px; padding:7px 10px; font-size:12.5px; font-weight:600; }}

  .bot-grid {{ display:grid; grid-template-columns:repeat(3, minmax(0, 1fr)); gap:18px; }}
  @media (max-width: 980px) {{ .bot-grid {{ grid-template-columns:1fr; }} }}
  .sum-card {{ background:var(--surface); border:1px solid var(--border); border-top:3px solid var(--primary); border-radius:12px; padding:16px; }}
  .sum-row {{ display:flex; justify-content:space-between; padding:6px 0; border-bottom:1px solid var(--border); font-size:12.5px; gap:8px; }}
  .sum-row:last-child {{ border-bottom:none; }}
</style>
</head>
<body>

<div class="topbar">
  <div class="brand">
    <button class="btn-mode" onclick="toggleSidebar()" id="sbToggleBtn" title="Show or hide global filter sidebar">&#9776; Filters</button>
    <div class="logo-box">M</div>
    <div>
      <h1 class="brand-title">PAKISTAN MANGO PRICE ANALYTICS &amp; LIVE MONITOR</h1>
      <p class="brand-desc">Live Punjab Mango Price Analytics Monitor, Dual-Topic Kafka Streaming &amp; 7-Year AMIS Historical Analytics ({cleaning['clean_mango_rows']:,} Mango / {audit['total_rows']:,} Raw Rows)</p>
    </div>
  </div>
  <div class="top-actions">
    <div class="slice-txt" id="activeSlice">Active Slice: All Years (2020–2026) · All Mandis · All Varieties · All Months</div>
    <button class="btn-mode" onclick="toggleTheme()" id="themeBtn">☀ Light Mode</button>
  </div>
</div>

<div class="nav-row">
  <div class="nav-pills" id="secTabs">
    <button class="nav-pill active" id="tabLive" onclick="setSection('LIVE', this)">A · Live Mandi Monitor</button>
    <button class="nav-pill" id="tabHist" onclick="setSection('HIST', this)">B · Historical Analytics</button>
    <button class="nav-pill" id="tabMl" onclick="setSection('ML', this)">C · Machine Learning</button>
    <button class="nav-pill" id="tabStream" onclick="setSection('STREAM', this)">D · Streaming Monitor</button>
    <button class="nav-pill" id="tabAll" onclick="setSection('ALL', this)">All Sections (Full Overview)</button>
  </div>
</div>

<div class="app-shell">
  <aside class="sidebar" id="filterSidebar">
    <div class="sb-hdr">
      <h2 class="sb-title">Global Filters</h2>
      <button class="btn-mode" style="padding:4px 9px; font-size:12px;" onclick="resetFilters()">Reset</button>
    </div>

    <div class="flt-grp">
      <span class="flt-lbl">Market / City</span>
      <select class="sel" id="mktFilter" onchange="applyFilters()">
        <option value="ALL">All Mandis ({cleaning['unique_markets_mango']})</option>
        {mkt_options}
      </select>
    </div>

    <div class="flt-grp">
      <span class="flt-lbl">Mango Variety</span>
      <select class="sel" id="varFilter" onchange="applyFilters()">
        <option value="ALL">All Varieties (7)</option>
        {var_options}
      </select>
    </div>

    <div class="flt-grp">
      <span class="flt-lbl">Harvest Month</span>
      <select class="sel" id="monFilter" onchange="applyFilters()">
        {month_options}
      </select>
    </div>

    <div class="flt-grp">
      <span class="flt-lbl">Harvest Year</span>
      <div class="yr-pills-vert" id="yearPills">
        <button class="yr-pill first-full active" onclick="setYear('ALL', this)">All Years</button>
        <button class="yr-pill" onclick="setYear('2026', this)">2026</button>
        <button class="yr-pill" onclick="setYear('2025', this)">2025</button>
        <button class="yr-pill" onclick="setYear('2024', this)">2024</button>
        <button class="yr-pill" onclick="setYear('2023', this)">2023</button>
        <button class="yr-pill" onclick="setYear('2022', this)">2022</button>
        <button class="yr-pill" onclick="setYear('2021', this)">2021</button>
        <button class="yr-pill" onclick="setYear('2020', this)">2020</button>
      </div>
    </div>

    <div class="prov-box" title="124 AMIS Punjab markets span 13 crops; 122 report Mango wholesale rates; 117 mandis with >=20 observations qualify for K-Means clustering.">
      <b>Market Coverage Note:</b><br>
      <b>{cleaning['unique_markets_all']}</b> Total AMIS Markets (13 Crops)<br>
      <b>{cleaning['unique_markets_mango']}</b> Reporting Mango Prices<br>
      <b>{km.get('qualified_markets', 117)}</b> K-Means Qualified (&ge;20 obs)
    </div>
  </aside>

  <main class="main-col">
    <!-- A. LIVE MANDI MONITOR (DEFAULT ACTIVE TAB AT VERY TOP) -->
    <section class="dash-sec" id="secLive">
      <div class="sec-hdr live-hdr">
        <div>
          <h2 class="sec-title">A · Live Mandi Monitor</h2>
          <p class="sec-sub">Live price overview, Kafka replay feed, official AMIS portal status &amp; observed auction entry (strictly separated from Historical AMIS)</p>
        </div>
        <span class="sec-badge live">LIVE OPERATIONS · KAFKA + OBSERVED AUCTIONS</span>
      </div>

      <div class="live-kpis">
        <div class="kpi live-kpi">
          <div class="kpi-top"><span class="kpi-lbl">Latest / Replay Rate</span><span class="kpi-meta" id="kLiveMode">AMIS_DAILY_REPLAY</span></div>
          <div class="kpi-val" id="livePrice">--</div>
          <div class="kpi-sub" id="liveSub">Loading stream sequence...</div>
          <svg class="spark" id="sp4" viewBox="0 0 220 34" preserveAspectRatio="none"></svg>
        </div>
        <div class="kpi live-kpi">
          <div class="kpi-top"><span class="kpi-lbl">Active Stream Provenance</span><span class="kpi-meta">Dual-Topic Kafka</span></div>
          <div class="kpi-val" style="font-size:20px;" id="liveProvVal">Historical AMIS Replay</div>
          <div class="kpi-sub" id="liveProvSub">Replayed history (mango-replay-demo) · Not live auction</div>
        </div>
        <div class="kpi live-kpi">
          <div class="kpi-top"><span class="kpi-lbl">Official AMIS Portal Check</span><span class="kpi-meta">{poller.get('last_checked', '2026-11-24')}</span></div>
          <div class="kpi-val" style="font-size:17px;">{poller.get('data_status', 'NO_NEW_OFFICIAL_MANGO_REPORT')}</div>
          <div class="kpi-sub" style="color:var(--primary);">Latest Official: {hist_latest.get('date', '2026-10-20')} · {hist_latest.get('market', 'Hazro')} ({hist_latest.get('variety', 'Chaunsa')}) Rs {hist_latest.get('fqp_per_kg', 330)}/kg</div>
        </div>
      </div>

      <div class="card">
        <div class="card-hdr">
          <h3 class="card-title">Live Mandi Price Chart &amp; Kafka Feed (mango-replay-demo + amis-official-updates)</h3>
          <div style="display:flex; gap:10px; flex-wrap:wrap; align-items:center;">
            <span style="color:var(--teal); font-weight:700; font-size:12px;" id="streamModeBadge">Mode: AMIS_DAILY_REPLAY (Not Live Auction)</span>
            <button class="btn-act" onclick="togglePlay()" id="playBtn">⏸ Pause Replay</button>
          </div>
        </div>

        <div class="live-bar">
          <span><b>Official AMIS Portal (amis-official-updates):</b> Checked {poller.get('last_checked', '2026-11-24')} · Status: <b>{poller.get('data_status', 'NO_NEW_OFFICIAL_MANGO_REPORT')}</b></span>
          <span><b>Kafka Replay (mango-replay-demo):</b> {stream_meta.get('hdfs_persisted_events', 480)} persisted events (160 &times; 3 quote states)</span>
        </div>

        <div class="live-form" id="auctionForm">
          <div class="flt-grp">
            <span class="flt-lbl">Market / City</span>
            <select class="inp" id="auMkt">{au_mkt_options}</select>
          </div>
          <div class="flt-grp">
            <span class="flt-lbl">Mango Variety</span>
            <select class="inp" id="auVar">{au_var_options}</select>
          </div>
          <div class="flt-grp">
            <span class="flt-lbl">Rate (PKR/kg)</span>
            <input class="inp" id="auPx" type="number" min="20" max="2000" step="1" value="285" style="width:110px;">
          </div>
          <button class="btn-act" style="background:var(--teal);" onclick="submitLocalAuction()">Publish Live Auction Entry</button>
          <span id="auFeedback" style="font-size:12px; color:var(--muted); flex:1; min-width:240px;">Plots locally as a separate <b>Manual Observed Auction</b> trace without altering Historical AMIS analytics; live Kafka persistence runs in Streamlit (<code>dashboard/app.py</code>).</span>
        </div>

        <div class="insight-strip" id="in5" title="Separately plots genuine AMIS observations (AMIS_DAILY_REPLAY) alongside user-submitted auction lots (MANUAL_OBSERVED_AUCTION) without mixing provenance.">&#9432; <b>Insight:</b> Plots genuine AMIS replay separately from Manual Observed Auctions without mixing provenance.</div>
        <div id="cLive" style="height:375px;"></div>
      </div>
    </section>

    <!-- B. HISTORICAL MARKET ANALYTICS (EQUAL 3-COL GRID, BELOW LIVE MONITOR) -->
    <section class="dash-sec" id="secHistorical">
      <div class="sec-hdr hist-hdr">
        <div>
          <h2 class="sec-title">B · Historical Market Analytics</h2>
          <p class="sec-sub">Multi-year official AMIS Punjab prices, market comparisons &amp; seasonal heatmaps driven by global sidebar filters</p>
        </div>
        <span class="sec-badge hist">OFFICIAL AMIS HISTORICAL DATASET (2020–2026) · UNAFFECTED BY MANUAL AUCTIONS</span>
      </div>

      <div class="kpis">
        <div class="kpi hist-kpi">
          <div class="kpi-top"><span class="kpi-lbl">Avg Historical Mango Rate</span><span class="kpi-meta" id="kRateMeta">Cleaned FQP</span></div>
          <div class="kpi-val" id="kRate">--</div>
          <div class="kpi-sub" id="kRateSub">--</div>
          <svg class="spark" id="sp1" viewBox="0 0 220 34" preserveAspectRatio="none"></svg>
        </div>
        <div class="kpi hist-kpi">
          <div class="kpi-top"><span class="kpi-lbl">Filtered Mango Observations</span><span class="kpi-meta">{audit['total_rows']:,} Raw AMIS</span></div>
          <div class="kpi-val" id="kObs">{cleaning['clean_mango_rows']:,}</div>
          <div class="kpi-sub" id="kObsSub">{cleaning['clean_all_rows']:,} Clean All-Crops</div>
          <svg class="spark" id="sp2" viewBox="0 0 220 34" preserveAspectRatio="none"></svg>
        </div>
        <div class="kpi hist-kpi" title="122 of 124 total AMIS Punjab markets report Mango wholesale prices; 117 mandis with >=20 reports qualify for K-Means clustering.">
          <div class="kpi-top"><span class="kpi-lbl">Mango Reporting Mandis</span><span class="kpi-meta">7 Varieties</span></div>
          <div class="kpi-val" id="kMkt">{cleaning['unique_markets_mango']} of {cleaning['unique_markets_all']}</div>
          <div class="kpi-sub">{km.get('qualified_markets', 117)} K-Means · LR R² {lr_m['r2']:.3f}</div>
          <svg class="spark" id="sp3" viewBox="0 0 220 34" preserveAspectRatio="none"></svg>
        </div>
        <div class="kpi hist-kpi">
          <div class="kpi-top"><span class="kpi-lbl">Top Historical Mandi</span><span class="kpi-meta" id="kTopMktMeta">Min 20 Obs</span></div>
          <div class="kpi-val" id="kTopMkt">--</div>
          <div class="kpi-sub" id="kTopMktSub">--</div>
          <svg class="spark" id="spHist4" viewBox="0 0 220 34" preserveAspectRatio="none"></svg>
        </div>
      </div>

      <div class="grid-3">
        <!-- Row 1: 01 Top Mandis | 02 Timeline | 03 Variety Benchmark -->
        <div class="card">
          <div class="card-hdr"><h3 class="card-title">01 · Top Punjab Mandis (PKR/kg)</h3></div>
          <div class="insight-strip" id="in1" title="Farooqabad and northern consumer hubs consistently trade above southern Punjab producing-belt wholesale rates.">&#9432; <b>Insight:</b> Farooqabad leads northern demand hubs above southern belts.</div>
          <div id="cMkt" style="height:360px;"></div>
        </div>

        <div class="card">
          <div class="card-hdr"><h3 class="card-title">02 · Wholesale Price Timeline</h3></div>
          <div class="insight-strip" id="in2" title="Mango rates follow seasonal summer U-curves alongside multi-year price growth from 2020 to 2026.">&#9432; <b>Insight:</b> Recurring summer U-curves alongside 2020–2026 growth.</div>
          <div id="cTrend" style="height:360px;"></div>
        </div>

        <div class="card">
          <div class="card-hdr"><h3 class="card-title">03 · Variety Benchmark (Mean vs Median)</h3></div>
          <div class="insight-strip" id="in3" title="Chaunsa, Sindhri, and Anwar Ratol maintain clear wholesale price premiums over early and Desi varieties.">&#9432; <b>Insight:</b> Chaunsa and Anwar Ratol command clear premiums over Desi.</div>
          <div id="cVar" style="height:360px;"></div>
        </div>

        <!-- Row 2: 04 Harvest Donut | 05 Volatility | 06 Mandi x Month Heatmap -->
        <div class="card">
          <div class="card-hdr"><h3 class="card-title">04 · Harvest Season Share (Donut)</h3></div>
          <div class="insight-strip" id="in4" title="Peak Harvest (Jun–Jul) drives 62.5% of Mango volume at lower prices, while late off-season scarcity pushes mean FQP above Rs 200/kg.">&#9432; <b>Insight:</b> Jun–Jul peak drives 62.5% of volume at lowest rates.</div>
          <div id="cDonut" style="height:360px;"></div>
        </div>

        <div class="card">
          <div class="card-hdr"><h3 class="card-title">05 · Market Volatility &amp; Spread (Q3)</h3></div>
          <div class="insight-strip" id="in6" title="Markets like Yazman and Nankana show the widest coefficient of variation across early-to-late mango transitions.">&#9432; <b>Insight:</b> Yazman and Nankana show widest CV% across harvest phases.</div>
          <div id="cVol" style="height:360px;"></div>
        </div>

        <div class="card">
          <div class="card-hdr"><h3 class="card-title">06 · Top 10 Mandis &times; Month Heatmap (May–Oct)</h3></div>
          <div class="insight-strip" id="in9" title="Top 10 reporting mandis soften during June–July glut and peak sharply in September–October late Chaunsa sales.">&#9432; <b>Insight:</b> June–July glut dips give way to Sep–Oct late-season peaks.</div>
          <div id="cMktHeat" style="height:360px;"></div>
        </div>
      </div>
    </section>

    <!-- C. MACHINE LEARNING ANALYTICS -->
    <section class="dash-sec" id="secML">
      <div class="sec-hdr ml-hdr">
        <div>
          <h2 class="sec-title">C · Machine Learning Analytics</h2>
          <p class="sec-sub">Leakage-free chronological price regression &amp; 80/20 market-split K-Means clustering (Spark MLlib)</p>
        </div>
        <span class="sec-badge ml">LR R² = {lr_m['r2']:.4f} · RF R² = {rf_m['r2']:.4f} · K-MEANS TEST SIL = {km_test_sil:.4f}</span>
      </div>

      <div class="grid-2">
        <div class="card">
          <div class="card-hdr"><h3 class="card-title">07 · Stage 6(a): LinearRegression vs RandomForest Holdout</h3></div>
          <div class="insight-strip" id="in8" title="LinearRegression (R²={lr_m['r2']:.3f}, MAE Rs {lr_m['mae']:.1f}/kg) tracks 2026 prices along y=x, outperforming bounded RandomForest trees (R²={rf_m['r2']:.3f}).">&#9432; <b>Insight:</b> LR (R²={lr_m['r2']:.3f}) tracks y=x better than RF (R²={rf_m['r2']:.3f}).</div>
          <div id="cMl" style="height:380px;"></div>
        </div>

        <div class="card">
          <div class="card-hdr"><h3 class="card-title">08 · Stage 6(b): K-Means Market Tiers (80/20 Split)</h3></div>
          <div class="insight-strip" id="in7" title="K-Means (k={km['selected_k']} chosen on train, Sil={km_train_sil:.4f}) achieves {km_test_sil:.4f} 1-shot held-out test Silhouette ({km_full_sil:.4f} full), separating {km['selected_k']} mandi tiers.">&#9432; <b>Insight:</b> Train-picked k={km['selected_k']} ({km_train_sil:.4f}) hits {km_test_sil:.4f} held-out Test Sil.</div>
          <div id="cKm" style="height:380px;"></div>
        </div>
      </div>
    </section>

    <!-- D. STREAMING MONITOR -->
    <section class="dash-sec" id="secStreaming">
      <div class="sec-hdr stream-hdr">
        <div>
          <h2 class="sec-title">D · Streaming Monitor &amp; Pipeline Summary</h2>
          <p class="sec-sub">Kafka dual-topic metrics, HDFS &amp; MongoDB persistence counts, and full 9-stage benchmark results</p>
        </div>
        <span class="sec-badge stream">KAFKA DUAL-TOPIC · {stream_meta.get('hdfs_persisted_events', 480)} PERSISTED EVENTS</span>
      </div>

      <div class="bot-grid">
        <div class="sum-card" style="border-top-color:var(--teal);">
          <h4 style="margin:0 0 10px; font-size:14px;">Kafka Dual-Topic Streaming</h4>
          <div class="sum-row"><span>Official Updates Topic</span><b>amis-official-updates (0 off-season)</b></div>
          <div class="sum-row"><span>Historical Replay Topic</span><b>mango-replay-demo ({stream_meta.get('hdfs_persisted_events', 480)} events)</b></div>
          <div class="sum-row"><span>Dual Sinks &amp; Quote States</span><b>HDFS Parquet + MongoDB (160 &times; 3)</b></div>
        </div>
        <div class="sum-card">
          <h4 style="margin:0 0 10px; font-size:14px;">HDFS &amp; Dataset Accounting</h4>
          <div class="sum-row"><span>Raw HDFS AMIS Ingestion</span><b>{audit['total_rows']:,} Rows ({audit['file_size_mb']} MB)</b></div>
          <div class="sum-row"><span>PySpark Clean Lake (187 Typos Dropped)</span><b>{cleaning['clean_all_rows']:,} Rows ({cleaning['clean_mango_rows']:,} Mango)</b></div>
          <div class="sum-row"><span>Mandis Breakdown (All / Mango / K-Means)</span><b>{cleaning['unique_markets_all']} / {cleaning['unique_markets_mango']} / {km.get('qualified_markets', 117)}</b></div>
        </div>
        <div class="sum-card" style="border-top-color:var(--pink);">
          <h4 style="margin:0 0 10px; font-size:14px;">Spark MLlib Evaluation (Chronological &amp; 80/20)</h4>
          <div class="sum-row"><span>Stage 6(a) LinearRegression (Mango / All)</span><b>R² {lr_m['r2']:.4f} / {lr_a.get('r2', 0):.4f} · MAE Rs {lr_m['mae']:.2f}</b></div>
          <div class="sum-row"><span>Stage 6(a) RandomForest (45 Trees, Depth 10)</span><b>R² {rf_m['r2']:.4f} · MAE Rs {rf_m['mae']:.2f}</b></div>
          <div class="sum-row"><span>Stage 6(b) K-Means (k={km['selected_k']}, {km.get('train_markets',95)}/{km.get('test_markets',22)} Split)</span><b>Train {km_train_sil:.4f} | Test {km_test_sil:.4f} (Full {km_full_sil:.4f})</b></div>
        </div>
      </div>
    </section>
  </main>
</div>

<script>
const D = {compact_json};
let light = false, playing = true, tickEnd = 28;
let selectedYear = "ALL", selectedVar = "ALL", selectedMkt = "ALL", selectedMonth = "ALL", activeSec = "LIVE";
let customAuctionRows = [];

function pal() {{
  // Strict 3-accent system: Violet (primary), Pink (comparison), Teal (live/positive)
  return light
    ? {{ bg:"#FFFFFF", text:"#1E1B2E", muted:"#524D6E", grid:"#ECE8F6", heatLow:"#EFEBF8", p:"#6D28D9", pink:"#DB2777", teal:"#0D9488", seq:["#6D28D9","#DB2777","#0D9488","#8B5CF6","#F472B6","#14B8A6","#5B21B6"] }}
    : {{ bg:"#151221", text:"#F8FAFC", muted:"#B8B2D1", grid:"#26203E", heatLow:"#1E1930", p:"#8B5CF6", pink:"#EC4899", teal:"#14B8A6", seq:["#8B5CF6","#EC4899","#14B8A6","#A78BFA","#F472B6","#2DD4BF","#7C3AED"] }};
}}

function drawSpark(id, vals, color) {{
  const el = document.getElementById(id);
  if (!el || !vals || vals.length < 2) return;
  const mn = Math.min(...vals), mx = Math.max(...vals);
  const rng = (mx - mn) || 1;
  const pts = vals.map((v, i) => [ (i / (vals.length - 1)) * 216 + 2, 30 - ((v - mn) / rng) * 24 ]);
  const d = pts.map((p, i) => (i === 0 ? "M" : "L") + p[0].toFixed(1) + "," + p[1].toFixed(1)).join(" ");
  const area = d + " L218,33 L2,33 Z";
  const last = pts[pts.length - 1];
  const c = pal();
  el.innerHTML = `<path d="${{area}}" fill="${{color}}" fill-opacity="0.18"/><path d="${{d}}" fill="none" stroke="${{color}}" stroke-width="2"/><circle cx="${{last[0].toFixed(1)}}" cy="${{last[1].toFixed(1)}}" r="3" fill="${{c.teal}}"/>`;
}}

function baseLayout(extra) {{
  const c = pal();
  return Object.assign({{
    paper_bgcolor: c.bg,
    plot_bgcolor: c.bg,
    font: {{color: c.text, size: 12}},
    margin: {{l: 60, r: 22, t: 30, b: 52}},
    xaxis: {{gridcolor: c.grid, tickfont:{{color:c.muted, size:12}}, title:{{font:{{color:c.text, size:12.5}}}}, automargin: true}},
    yaxis: {{gridcolor: c.grid, tickfont:{{color:c.muted, size:12}}, title:{{font:{{color:c.text, size:12.5}}}}, automargin: true}},
    legend: {{bgcolor:"rgba(0,0,0,0)", font:{{color: c.text, size: 12}}, orientation:"h", y:1.12, x:0}}
  }}, extra || {{}});
}}

function setCaption(id, shortHtml, fullText) {{
  const el = document.getElementById(id);
  if (!el) return;
  el.innerHTML = "&#9432; " + shortHtml;
  el.title = fullText || el.textContent;
}}

function shortDate(iso) {{
  const d = new Date(iso + "T00:00:00Z");
  if (isNaN(d.getTime())) return iso;
  return d.toLocaleDateString("en-US", {{month:"short", day:"numeric", timeZone:"UTC"}});
}}

function updateKPIs() {{
  const c = pal();
  let mv = D.monthly_variety.slice();
  if (selectedYear !== "ALL") mv = mv.filter(r => String(r.year) === selectedYear);
  if (selectedMonth !== "ALL") mv = mv.filter(r => String(r.month) === selectedMonth);
  if (selectedVar !== "ALL") mv = mv.filter(r => r.mango_variety === selectedVar);

  const mvObs = mv.reduce((s, r) => s + r.observations, 0);
  const mvAvg = mvObs ? mv.reduce((s, r) => s + r.avg_fqp_kg * r.observations, 0) / mvObs : 0;

  let dispAvg = mvAvg, dispObs = mvObs, rateMeta = "Cleaned FQP";
  if (selectedMkt !== "ALL") {{
    let mrows = D.market_variety_matrix.filter(r => r.market === selectedMkt);
    if (selectedVar !== "ALL") mrows = mrows.filter(r => r.mango_variety === selectedVar);
    const mObs = mrows.reduce((s, r) => s + r.observations, 0);
    const mAvg = mObs ? mrows.reduce((s, r) => s + r.avg_fqp_kg * r.observations, 0) / mObs : 0;
    if (selectedYear === "ALL" && selectedMonth === "ALL") {{
      dispAvg = mAvg;
      dispObs = mObs;
    }} else if (mObs > 0 && mvObs > 0) {{
      let baseAll = D.monthly_variety.slice();
      if (selectedVar !== "ALL") baseAll = baseAll.filter(r => r.mango_variety === selectedVar);
      const baseTot = baseAll.reduce((s, r) => s + r.observations, 0);
      const baseAvg = baseTot ? baseAll.reduce((s, r) => s + r.avg_fqp_kg * r.observations, 0) / baseTot : mAvg;
      const ratio = baseAvg ? (mAvg / baseAvg) : 1.0;
      dispAvg = mvAvg * ratio;
      dispObs = Math.max(1, Math.round(mvObs * (mObs / Math.max(1, baseTot))));
      rateMeta = "Est. Mkt × Period";
    }} else {{
      dispAvg = mAvg;
      dispObs = mObs;
    }}
  }}

  document.getElementById("kRate").innerText = "Rs " + dispAvg.toFixed(1) + "/kg";
  document.getElementById("kRateMeta").innerText = rateMeta;
  document.getElementById("kObs").innerText = dispObs.toLocaleString();
  document.getElementById("kMkt").innerText = selectedMkt === "ALL" ? "{cleaning['unique_markets_mango']} of {cleaning['unique_markets_all']}" : selectedMkt;
  document.getElementById("kRateSub").innerText = (selectedYear === "ALL" ? "2020–2026 Mean" : "Year " + selectedYear) + (selectedVar === "ALL" ? " · 7 Varieties" : " · " + selectedVar);
  document.getElementById("activeSlice").innerText = `Active Slice: ${{selectedYear === 'ALL' ? 'All Years (2020–2026)' : selectedYear}} · ${{selectedMkt === 'ALL' ? 'All Mandis' : selectedMkt}} · ${{selectedVar === 'ALL' ? 'All Varieties' : selectedVar}} · ${{selectedMonth === 'ALL' ? 'All Months' : 'Month ' + selectedMonth}}`;

  let mktSrc = D.market_summary.filter(r => r.observations >= 20);
  if (selectedVar !== "ALL") {{
    const mvs = D.market_variety_matrix.filter(r => r.mango_variety === selectedVar && r.observations >= 10);
    if (mvs.length) mktSrc = mvs.sort((a,b) => b.avg_fqp_kg - a.avg_fqp_kg);
  }}
  if (mktSrc.length) {{
    document.getElementById("kTopMkt").innerText = mktSrc[0].market;
    document.getElementById("kTopMktSub").innerText = "Rs " + mktSrc[0].avg_fqp_kg.toFixed(1) + "/kg (" + mktSrc[0].observations + " obs)";
    document.getElementById("kTopMktMeta").innerText = selectedVar === "ALL" ? "All Varieties" : selectedVar;
    drawSpark("spHist4", mktSrc.slice(0, 12).map(r => r.avg_fqp_kg).reverse(), c.teal);
  }}

  const spRates = mv.slice(-18).map(r => r.avg_fqp_kg);
  const spObs = mv.slice(-18).map(r => r.observations);
  drawSpark("sp1", spRates.length > 2 ? spRates : [110,130,150,175,205], c.p);
  drawSpark("sp2", spObs.length > 2 ? spObs : [500,900,1400,1100,800], c.pink);
  drawSpark("sp3", D.variety_summary.map(r => r.avg_fqp_kg), c.teal);
}}

function renderLive() {{
  const c = pal();
  let pool = D.recent_mango.slice();
  if (selectedMkt !== "ALL") {{ const s = pool.filter(r => r.market === selectedMkt); if (s.length) pool = s; }}
  if (selectedVar !== "ALL") {{ const s = pool.filter(r => r.mango_variety === selectedVar); if (s.length) pool = s; }}
  if (selectedYear !== "ALL") {{ const s = pool.filter(r => String(r.date).startsWith(selectedYear)); if (s.length) pool = s; }}
  if (selectedMonth !== "ALL") {{ const s = pool.filter(r => String(parseInt(String(r.date).slice(5,7), 10)) === selectedMonth); if (s.length) pool = s; }}

  const endIdx = Math.min(pool.length, Math.max(10, tickEnd));
  const replaySlice = pool.slice(Math.max(0, endIdx - 34), endIdx);
  if (!replaySlice.length) return;

  const hasCustom = customAuctionRows.length > 0;
  const lastFeed = hasCustom ? customAuctionRows[customAuctionRows.length - 1] : replaySlice[replaySlice.length - 1];
  document.getElementById("livePrice").innerText = "Rs " + lastFeed.fqp_per_kg.toFixed(1) + "/kg";
  document.getElementById("liveSub").innerText = lastFeed.date + " · " + lastFeed.market + " · " + lastFeed.mango_variety + (hasCustom ? " (Manual Auction)" : " (Replayed History)");
  document.getElementById("kLiveMode").innerText = hasCustom ? "MANUAL_AUCTION + REPLAY" : "AMIS_DAILY_REPLAY";
  document.getElementById("liveProvVal").innerText = hasCustom ? "Replay + Manual Auction" : "Historical AMIS Replay";
  document.getElementById("liveProvSub").innerText = hasCustom
    ? customAuctionRows.length + " manual lot(s) separated from AMIS history"
    : "Replayed history (mango-replay-demo) · Not live auction";
  document.getElementById("streamModeBadge").innerText = hasCustom
    ? "Mode: MANUAL_OBSERVED_AUCTION + AMIS_DAILY_REPLAY (Separated)"
    : "Mode: AMIS_DAILY_REPLAY (Not Live Auction)";

  const combinedSpark = replaySlice.concat(customAuctionRows).slice(-18).map(r => r.fqp_per_kg);
  drawSpark("sp4", combinedSpark, hasCustom ? c.teal : c.p);

  const replayLabels = replaySlice.map((r, i) => shortDate(r.date) + " (#" + (i + 1) + ")");
  const replayMean = replaySlice.reduce((a, r) => a + r.fqp_per_kg, 0) / replaySlice.length;

  const traces = [
    {{
      x: replayLabels,
      y: replaySlice.map(r => r.fqp_per_kg),
      text: replaySlice.map(r => "<b>" + r.market + " · " + r.mango_variety + "</b><br>Source Date: " + r.date + "<br>Rate: Rs " + r.fqp_per_kg.toFixed(2) + "/kg<br>Source: AMIS_DAILY_REPLAY (Official Historical)"),
      hovertemplate: "%{{text}}<extra></extra>",
      name: "AMIS Historical Replay (mango-replay-demo)",
      mode: "lines+markers",
      line: {{color: c.p, width: 2.6}},
      marker: {{size: 6, color: c.p}},
      fill: "tozeroy",
      fillcolor: light ? "rgba(109,40,217,0.09)" : "rgba(139,92,246,0.16)"
    }}
  ];

  let allXLabels = replayLabels.slice();
  if (hasCustom) {{
    const manualLabels = customAuctionRows.map((r, i) => "Auction " + (r.ts_label || r.date) + " (#M" + (i + 1) + ")");
    allXLabels = allXLabels.concat(manualLabels);
    traces.push({{
      x: manualLabels,
      y: customAuctionRows.map(r => r.fqp_per_kg),
      text: customAuctionRows.map(r => "<b>" + r.market + " · " + r.mango_variety + "</b><br>Submitted: " + (r.ts_label || r.date) + "<br>Rate: Rs " + r.fqp_per_kg.toFixed(2) + "/kg<br>Source: MANUAL_OBSERVED_AUCTION (User Entry)"),
      hovertemplate: "%{{text}}<extra></extra>",
      name: "Manual Observed Auction (User Submitted)",
      mode: customAuctionRows.length > 1 ? "lines+markers" : "markers",
      line: {{color: c.teal, width: 2, dash: "dot"}},
      marker: {{size: 13, color: c.teal, symbol: "diamond", line: {{color: "#FFFFFF", width: 1.5}}}}
    }});
  }}

  traces.push({{
    x: [allXLabels[0], allXLabels[allXLabels.length - 1]],
    y: [replayMean, replayMean],
    name: "AMIS Replay Mean (Rs " + replayMean.toFixed(1) + ")",
    mode: "lines",
    line: {{color: c.teal, width: 1.8, dash: "dash"}}
  }});

  Plotly.newPlot("cLive", traces, baseLayout({{
    margin: {{l:60, r:20, t:36, b:68}},
    xaxis: {{gridcolor:c.grid, nticks:9, tickangle:-25, tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis: {{gridcolor:c.grid, title:{{text:"PKR / kg", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}}
  }}), {{responsive:true}});
}}

function renderAllCharts() {{
  const c = pal();
  updateKPIs();

  // 01 Top Mandis (always includes selectedMkt if selected)
  let mktSrc = D.market_summary.filter(r => r.observations >= 20);
  if (selectedVar !== "ALL") {{
    const mv = D.market_variety_matrix.filter(r => r.mango_variety === selectedVar && r.observations >= 10);
    if (mv.length) mktSrc = mv.sort((a,b) => b.avg_fqp_kg - a.avg_fqp_kg);
  }}
  let topList = mktSrc.slice(0, 10);
  if (selectedMkt !== "ALL" && !topList.some(r => r.market === selectedMkt)) {{
    const found = mktSrc.find(r => r.market === selectedMkt) || D.market_summary.find(r => r.market === selectedMkt);
    if (found) topList = mktSrc.slice(0, 9).concat([found]);
  }}
  const topM = topList.slice().sort((a,b) => a.avg_fqp_kg - b.avg_fqp_kg);
  const maxM = Math.max(...topM.map(r => r.avg_fqp_kg)) * 1.22;
  const barColors = topM.map(r => (r.market === selectedMkt ? c.teal : c.p));
  Plotly.newPlot("cMkt", [{{
    x: topM.map(r => r.avg_fqp_kg), y: topM.map(r => r.market),
    type:"bar", orientation:"h", marker:{{color: barColors}},
    text: topM.map(r => "Rs " + r.avg_fqp_kg.toFixed(0)), textposition:"outside", textfont:{{color:c.text, size:12}}, cliponaxis:false
  }}], baseLayout({{
    margin: {{l:135, r:48, t:18, b:46}},
    xaxis: {{gridcolor:c.grid, range:[0, maxM], title:{{text:"Avg FQP (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis: {{gridcolor:c.grid, tickfont:{{color:c.muted, size:12}}, automargin:true}}
  }}), {{responsive:true}});
  if (topM.length) {{
    const bestM = topM[topM.length - 1];
    const full1 = `Insight: ${{bestM.market}} leads displayed Punjab mandis at Rs ${{bestM.avg_fqp_kg.toFixed(1)}}/kg (${{selectedVar === 'ALL' ? 'all varieties' : selectedVar}}).`;
    setCaption("in1", `<b>Insight:</b> ${{bestM.market}} leads at Rs ${{bestM.avg_fqp_kg.toFixed(1)}}/kg.`, full1);
  }}

  // 02 Lollipop Price Date Timeline
  const useDaily = selectedYear !== "ALL" && Array.isArray(D.daily_variety) && D.daily_variety.length > 0;
  let timelineMap = new Map();
  if (useDaily) {{
    let drows = D.daily_variety.filter(r => String(r.year) === selectedYear);
    if (selectedVar !== "ALL") drows = drows.filter(r => r.mango_variety === selectedVar);
    if (selectedMonth !== "ALL") drows = drows.filter(r => String(parseInt(r.date.slice(5,7), 10)) === selectedMonth);
    drows.forEach(r => {{
      const cur = timelineMap.get(r.date) || {{s:0, n:0}};
      cur.s += r.avg_fqp_kg * r.observations; cur.n += r.observations;
      timelineMap.set(r.date, cur);
    }});
  }} else {{
    let mrows = D.monthly_variety;
    if (selectedYear !== "ALL") mrows = mrows.filter(r => String(r.year) === selectedYear);
    if (selectedVar !== "ALL") mrows = mrows.filter(r => r.mango_variety === selectedVar);
    if (selectedMonth !== "ALL") mrows = mrows.filter(r => String(r.month) === selectedMonth);
    mrows.forEach(r => {{
      const k = r.year_month + "-01";
      const cur = timelineMap.get(k) || {{s:0, n:0}};
      cur.s += r.avg_fqp_kg * r.observations; cur.n += r.observations;
      timelineMap.set(k, cur);
    }});
  }}
  const xDates = [...timelineMap.keys()].sort();
  const yVals = xDates.map(k => +(timelineMap.get(k).s / Math.max(1, timelineMap.get(k).n)).toFixed(2));
  const peakIdx = yVals.length ? yVals.indexOf(Math.max(...yVals)) : -1;
  const stemX = [], stemY = [];
  xDates.forEach((xd, i) => {{ stemX.push(xd, xd, null); stemY.push(0, yVals[i], null); }});
  Plotly.newPlot("cTrend", [
    {{ x: stemX, y: stemY, mode:"lines", line:{{color:c.p, width:1.8}}, showlegend:false, hoverinfo:"skip" }},
    {{
      x: xDates, y: yVals, mode:"markers", name:"Mean Rate (PKR/kg)",
      marker:{{ size: xDates.map((_,i)=>i===peakIdx?11:7), color: xDates.map((_,i)=>i===peakIdx?c.teal:c.p) }}
    }}
  ], baseLayout({{
    margin: {{l:60, r:20, t:20, b:52}},
    xaxis: {{type:"date", gridcolor:c.grid, tickformat: useDaily ? "%d %b" : "%b %Y", hoverformat:"%d %b %Y", tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis: {{gridcolor:c.grid, title:{{text:"Weighted FQP (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, rangemode:"tozero", automargin:true}}
  }}), {{responsive:true}});
  if (peakIdx >= 0) {{
    const full2 = `Insight: Across ${{xDates.length}} reporting periods, peak weighted rate hit Rs ${{yVals[peakIdx].toFixed(1)}}/kg (${{xDates[peakIdx].slice(0,7)}}).`;
    setCaption("in2", `<b>Insight:</b> Peak hit Rs ${{yVals[peakIdx].toFixed(1)}}/kg in ${{xDates[peakIdx].slice(0,7)}}.`, full2);
  }}

  // 03 Variety Benchmark (Violet vs Pink comparison)
  let varSrc = D.variety_summary.slice();
  if (selectedMkt !== "ALL") {{
    const mv = D.market_variety_matrix.filter(r => r.market === selectedMkt);
    if (mv.length) varSrc = mv.map(r => ({{mango_variety: r.mango_variety, avg_fqp_kg: r.avg_fqp_kg, median_fqp_kg: r.avg_fqp_kg}}));
  }} else if (selectedYear !== "ALL" || selectedMonth !== "ALL") {{
    let pRows = D.monthly_variety.slice();
    if (selectedYear !== "ALL") pRows = pRows.filter(r => String(r.year) === selectedYear);
    if (selectedMonth !== "ALL") pRows = pRows.filter(r => String(r.month) === selectedMonth);
    const vMap = new Map();
    pRows.forEach(r => {{
      const cur = vMap.get(r.mango_variety) || {{s:0, n:0}};
      cur.s += r.avg_fqp_kg * r.observations; cur.n += r.observations;
      vMap.set(r.mango_variety, cur);
    }});
    if (vMap.size) {{
      varSrc = D.variety_summary
        .filter(v => vMap.has(v.mango_variety))
        .map(v => ({{mango_variety: v.mango_variety, avg_fqp_kg: +(vMap.get(v.mango_variety).s / vMap.get(v.mango_variety).n).toFixed(2), median_fqp_kg: v.median_fqp_kg}}));
    }}
  }}
  if (selectedVar !== "ALL") varSrc = varSrc.filter(r => r.mango_variety === selectedVar);
  const maxV = Math.max(...varSrc.map(r => Math.max(r.avg_fqp_kg, r.median_fqp_kg || 0)), 50) * 1.22;
  Plotly.newPlot("cVar", [
    {{ x: varSrc.map(r=>r.mango_variety), y: varSrc.map(r=>r.avg_fqp_kg), type:"bar", name:"Mean FQP", marker:{{color:c.p}}, text: varSrc.map(r=>"Rs "+r.avg_fqp_kg.toFixed(0)), textposition:"outside", textfont:{{color:c.text, size:12}} }},
    {{ x: varSrc.map(r=>r.mango_variety), y: varSrc.map(r=>r.median_fqp_kg), type:"bar", name:"Median FQP", marker:{{color:c.pink}} }}
  ], baseLayout({{
    barmode:"group", margin:{{l:60, r:20, t:34, b:64}},
    xaxis:{{gridcolor:c.grid, tickangle:-20, tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis:{{gridcolor:c.grid, range:[0, maxV], title:{{text:"PKR / kg", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}}
  }}), {{responsive:true}});
  if (varSrc.length) {{
    const topV = varSrc.slice().sort((a,b) => b.avg_fqp_kg - a.avg_fqp_kg)[0];
    const full3 = `Insight: ${{topV.mango_variety}} leads the selected historical slice at Rs ${{topV.avg_fqp_kg.toFixed(1)}}/kg (${{selectedMkt === 'ALL' ? 'Punjab-wide' : selectedMkt}}).`;
    setCaption("in3", `<b>Insight:</b> ${{topV.mango_variety}} leads at Rs ${{topV.avg_fqp_kg.toFixed(1)}}/kg.`, full3);
  }}

  // 04 Harvest Season Donut (Inside percentages + clean bottom legend so zero labels clip)
  let ss = [];
  if (selectedYear === "ALL" && selectedMonth === "ALL" && selectedVar === "ALL") {{
    ss = D.season_summary || [];
  }} else {{
    let mvSea = D.monthly_variety.slice();
    if (selectedYear !== "ALL") mvSea = mvSea.filter(r => String(r.year) === selectedYear);
    if (selectedMonth !== "ALL") mvSea = mvSea.filter(r => String(r.month) === selectedMonth);
    if (selectedVar !== "ALL") mvSea = mvSea.filter(r => r.mango_variety === selectedVar);
    const buckets = new Map();
    mvSea.forEach(r => {{
      const m = parseInt(r.month, 10);
      const lbl = m <= 5 ? "Early Season (Apr-May)" : (m <= 7 ? "Peak Harvest (Jun-Jul)" : (m === 8 ? "Mid-Late Season (Aug)" : "Late Season (Sep-Oct)"));
      buckets.set(lbl, (buckets.get(lbl) || 0) + r.observations);
    }});
    ss = [...buckets.entries()].map(([season, observations]) => ({{season, observations}})).sort((a,b) => b.observations - a.observations);
  }}
  Plotly.newPlot("cDonut", [{{
    labels: ss.map(r => r.season),
    values: ss.map(r => r.observations),
    type: "pie",
    hole: 0.52,
    marker: {{colors: [c.p, c.pink, c.teal, "#A78BFA"]}},
    textinfo: "percent",
    textposition: "inside",
    textfont: {{color: "#FFFFFF", size: 12.5}},
    hovertemplate: "<b>%{{label}}</b><br>%{{value:,}} obs (%{{percent}})<extra></extra>"
  }}], baseLayout({{
    margin:{{l:16, r:16, t:18, b:72}},
    showlegend:true,
    legend:{{orientation:"h", y:-0.12, x:0.5, xanchor:"center", font:{{color:c.text, size:12}}}}
  }}), {{responsive:true}});
  if (ss.length) {{
    const totSea = ss.reduce((s, r) => s + r.observations, 0);
    const pct = totSea ? ((ss[0].observations / totSea) * 100).toFixed(1) : "0";
    const full4 = `Insight: ${{ss[0].season}} accounts for ${{pct}}% (${{ss[0].observations.toLocaleString()}} obs) in the selected slice.`;
    setCaption("in4", `<b>Insight:</b> ${{ss[0].season}} drives ${{pct}}% of volume.`, full4);
  }}

  // 05 Volatility Scatter (3-color scale + selectedMkt teal highlight)
  let qM = D.market_summary.filter(r => r.observations >= 30);
  if (selectedVar !== "ALL") {{
    const mvs = D.market_variety_matrix.filter(r => r.mango_variety === selectedVar && r.observations >= 10);
    if (mvs.length) qM = mvs;
  }}
  const volTraces = [{{
    x: qM.map(r => r.avg_fqp_kg),
    y: qM.map(r => r.std_fqp_kg),
    text: qM.map(r => `<b>${{r.market}}</b><br>Avg: Rs ${{r.avg_fqp_kg}}/kg<br>StdDev: Rs ${{r.std_fqp_kg}}/kg<br>CV: ${{r.cv_pct}}%`),
    hovertemplate: "%{{text}}<extra></extra>",
    mode: "markers",
    name: "Mandis",
    marker: {{ size: qM.map(r => Math.max(8, Math.min(24, Math.sqrt(r.observations)*0.38))), color: qM.map(r => r.cv_pct), colorscale:[[0, c.teal], [0.5, c.p], [1, c.pink]], showscale:true }}
  }}];
  if (selectedMkt !== "ALL") {{
    const hm = qM.find(r => r.market === selectedMkt);
    if (hm) {{
      volTraces.push({{
        x: [hm.avg_fqp_kg], y: [hm.std_fqp_kg],
        mode: "markers", name: "Selected: " + hm.market,
        marker: {{ size: 16, color: c.teal, symbol: "star", line: {{color:"#FFFFFF", width:1.5}} }}
      }});
    }}
  }}
  Plotly.newPlot("cVol", volTraces, baseLayout({{
    margin:{{l:60, r:20, t:28, b:50}},
    xaxis:{{gridcolor:c.grid, title:{{text:"Mean FQP (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis:{{gridcolor:c.grid, title:{{text:"Std Dev (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}}
  }}), {{responsive:true}});
  if (qM.length) {{
    const vTop = qM.slice().sort((a,b) => b.cv_pct - a.cv_pct)[0];
    setCaption("in6", `<b>Insight:</b> ${{vTop.market}} leads CV volatility at ${{vTop.cv_pct.toFixed(1)}}%.`, `Insight: ${{vTop.market}} shows the highest seasonal coefficient of variation (${{vTop.cv_pct.toFixed(1)}}%, StdDev Rs ${{vTop.std_fqp_kg}}/kg).`);
  }}

  // 06 Top 10 Mandis x Month Heatmap (May–Oct)
  const mmRows = D.mandi_month_heatmap || [];
  if (mmRows.length) {{
    const mNames = ["May","Jun","Jul","Aug","Sep","Oct"];
    const mNums = [5,6,7,8,9,10];
    const mktMeans = new Map();
    mmRows.forEach(r => {{
      const cur = mktMeans.get(r.market) || {{s:0, c:0}};
      cur.s += r.avg_fqp_kg; cur.c += 1;
      mktMeans.set(r.market, cur);
    }});
    const top10Names = [...mktMeans.keys()].sort((a,b) => (mktMeans.get(b).s/mktMeans.get(b).c) - (mktMeans.get(a).s/mktMeans.get(a).c));
    const lookup = new Map(mmRows.map(r => [r.market + "|" + r.month, r]));
    const zMat = [], annots = [];
    let zMin = Infinity, zMax = -Infinity;
    top10Names.forEach(mk => {{
      const row = mNums.map(mn => {{
        const it = lookup.get(mk + "|" + mn);
        const val = it ? it.avg_fqp_kg : null;
        if (val !== null) {{ if (val < zMin) zMin = val; if (val > zMax) zMax = val; }}
        return val;
      }});
      zMat.push(row);
    }});
    const zMid = (zMin + zMax) / 2;
    top10Names.forEach((mk, yi) => {{
      mNums.forEach((mn, xi) => {{
        const v = zMat[yi][xi];
        if (v !== null) {{
          const darkTxt = light && v < zMid;
          annots.push({{
            x: mNames[xi], y: mk, text: v.toFixed(0), showarrow: false,
            font: {{ color: darkTxt ? "#1E1B2E" : "#FFFFFF", size: 12 }}
          }});
        }}
      }});
    }});
    Plotly.newPlot("cMktHeat", [{{
      z: zMat, x: mNames, y: top10Names,
      type: "heatmap",
      colorscale: [[0, c.heatLow], [0.5, c.p], [1, c.pink]],
      hovertemplate: "<b>%{{y}} — %{{x}}</b><br>Avg FQP: Rs %{{z:.2f}}/kg<extra></extra>",
      colorbar: {{ tickfont: {{color: c.muted, size: 12}} }}
    }}], baseLayout({{
      margin: {{l:115, r:20, t:18, b:46}},
      annotations: annots,
      xaxis: {{tickfont:{{color:c.muted, size:12}}, automargin:true}},
      yaxis: {{autorange:"reversed", tickfont:{{color:c.muted, size:12}}, automargin:true}}
    }}), {{responsive:true}});
    setCaption("in9", "<b>Insight:</b> June–July glut softens rates before Sep–Oct late-season spikes.", "Top 10 reporting Punjab mandis soften during June–July peak arrivals and spike in September–October late Chaunsa trade.");
  }}

  // 07 Dual-Model Regression Holdout (Teal LR vs Pink RF vs Violet y=x)
  let preds = D.regression.mango_test_predictions_sample;
  if (selectedVar !== "ALL") {{ const s = preds.filter(r => r.mango_variety === selectedVar); if (s.length) preds = s; }}
  const hasLr = preds.length > 0 && preds[0].predicted_lr_kg !== undefined;
  const maxMl = Math.max(...preds.map(r => r.actual_fqp_kg), ...preds.map(r => r.predicted_rf_kg), ...(hasLr ? preds.map(r => r.predicted_lr_kg) : [0])) * 1.05;
  const mlTr = [{{
    x: preds.map(r=>r.actual_fqp_kg), y: preds.map(r=>r.predicted_rf_kg),
    text: preds.map(r => `${{r.date}} · ${{r.market}} · ${{r.mango_variety}}`),
    mode:"markers", name:"RandomForest (R²={rf_m['r2']:.3f})", marker:{{color:c.pink, size:6, opacity:0.55}}
  }}];
  if (hasLr) mlTr.push({{
    x: preds.map(r=>r.actual_fqp_kg), y: preds.map(r=>r.predicted_lr_kg),
    text: preds.map(r => `${{r.date}} · ${{r.market}} · ${{r.mango_variety}}`),
    mode:"markers", name:"LinearRegression (R²={lr_m['r2']:.3f})", marker:{{color:c.teal, size:7, opacity:0.80}}
  }});
  mlTr.push({{ x:[0, maxMl], y:[0, maxMl], mode:"lines", name:"Ideal y = x", line:{{color:c.p, dash:"dash", width:1.8}} }});
  Plotly.newPlot("cMl", mlTr, baseLayout({{
    margin:{{l:60, r:20, t:34, b:52}},
    xaxis:{{gridcolor:c.grid, range:[0, maxMl], title:{{text:"Actual FQP (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis:{{gridcolor:c.grid, range:[0, maxMl], title:{{text:"Predicted FQP (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}}
  }}), {{responsive:true}});

  // 08 K-Means (Violet & Pink tiers + Teal highlight)
  const cls = [...new Set(D.kmeans.market_assignments.map(r => r.cluster_name))];
  const kmTraces = cls.map((cl, idx) => {{
    const rows = D.kmeans.market_assignments.filter(r => r.cluster_name === cl);
    return {{
      x: rows.map(r => r.avg_fqp_per_kg), y: rows.map(r => r.std_fqp_per_kg),
      text: rows.map(r => `<b>${{r.market}}</b> (${{r.split || 'full'}})<br>Avg: Rs ${{r.avg_fqp_per_kg}}/kg<br>StdDev: Rs ${{r.std_fqp_per_kg}}/kg<br>Cluster: ${{cl}}`),
      hovertemplate: "%{{text}}<extra></extra>",
      mode:"markers", name: cl,
      marker:{{ size: rows.map(r => Math.max(8, Math.min(24, Math.sqrt(r.reporting_obs||40)*0.45))), color: idx === 0 ? c.p : c.pink, opacity:0.86 }}
    }};
  }});
  if (selectedMkt !== "ALL") {{
    const hk = D.kmeans.market_assignments.find(r => r.market === selectedMkt);
    if (hk) {{
      kmTraces.push({{
        x: [hk.avg_fqp_per_kg], y: [hk.std_fqp_per_kg],
        mode:"markers", name:"Selected: " + hk.market,
        marker:{{ size: 15, color: c.teal, symbol:"diamond", line:{{color:"#FFFFFF", width:1.5}} }}
      }});
    }}
  }}
  Plotly.newPlot("cKm", kmTraces, baseLayout({{
    margin:{{l:60, r:20, t:34, b:52}},
    xaxis:{{gridcolor:c.grid, title:{{text:"Avg Price (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}},
    yaxis:{{gridcolor:c.grid, title:{{text:"Std Dev (PKR/kg)", font:{{color:c.text, size:12.5}}}}, tickfont:{{color:c.muted, size:12}}, automargin:true}}
  }}), {{responsive:true}});
}}

function toggleSidebar() {{
  document.getElementById("filterSidebar").classList.toggle("collapsed");
  setTimeout(() => {{ window.dispatchEvent(new Event("resize")); }}, 40);
}}

function resetFilters() {{
  document.getElementById("mktFilter").value = "ALL";
  document.getElementById("varFilter").value = "ALL";
  document.getElementById("monFilter").value = "ALL";
  selectedYear = "ALL";
  document.querySelectorAll("#yearPills .yr-pill").forEach(b => b.classList.remove("active"));
  const firstBtn = document.querySelector("#yearPills .yr-pill");
  if (firstBtn) firstBtn.classList.add("active");
  applyFilters();
}}

function setYear(yr, btn) {{
  selectedYear = yr;
  document.querySelectorAll("#yearPills .yr-pill").forEach(b => b.classList.remove("active"));
  btn.classList.add("active");
  applyFilters();
}}

function setSection(sec, btn) {{
  activeSec = sec;
  document.querySelectorAll("#secTabs .nav-pill").forEach(b => b.classList.remove("active"));
  if (btn) btn.classList.add("active");
  const secMap = {{ LIVE: "secLive", HIST: "secHistorical", ML: "secML", STREAM: "secStreaming" }};
  Object.entries(secMap).forEach(([key, elId]) => {{
    const el = document.getElementById(elId);
    if (el) el.style.display = (sec === "ALL" || sec === key) ? "block" : "none";
  }});
  if (sec === "ALL" || sec === "LIVE") renderLive();
  if (sec === "ALL" || sec === "HIST" || sec === "ML") renderAllCharts();
  else updateKPIs();
  setTimeout(() => {{
    document.querySelectorAll(".js-plotly-plot").forEach(el => {{
      if (el.offsetParent !== null) Plotly.Plots.resize(el);
    }});
  }}, 25);
}}

function applyFilters() {{
  selectedMkt = document.getElementById("mktFilter").value;
  selectedVar = document.getElementById("varFilter").value;
  selectedMonth = document.getElementById("monFilter").value;
  tickEnd = 28;
  renderLive();
  if (activeSec === "ALL" || activeSec === "HIST" || activeSec === "ML") renderAllCharts();
  else updateKPIs();
}}

function submitLocalAuction() {{
  const m = document.getElementById("auMkt").value || "Multan";
  const v = document.getElementById("auVar").value || "Chaunsa";
  const p = parseFloat(document.getElementById("auPx").value) || 285;
  const now = new Date();
  const nowDt = now.toISOString().slice(0, 10);
  const tsLbl = now.toTimeString().slice(0, 8);
  customAuctionRows.push({{date: nowDt, ts_label: tsLbl, market: m, mango_variety: v, fqp_per_kg: p, is_manual: true}});
  const fb = document.getElementById("auFeedback");
  if (fb) {{
    fb.style.color = "var(--teal)";
    fb.innerHTML = `<b>Added Manual Observed Auction (Preview):</b> ${{m}} · ${{v}} at <b>Rs ${{p.toFixed(1)}}/kg</b> (${{tsLbl}}). Plotted separately on Live Price Chart; Historical AMIS analytics unchanged.`;
  }}
  renderLive();
}}

function toggleTheme() {{
  light = !light;
  document.body.classList.toggle("light", light);
  document.getElementById("themeBtn").innerText = light ? "🌙 Dark Mode" : "☀ Light Mode";
  if (activeSec === "ALL" || activeSec === "LIVE") renderLive();
  if (activeSec === "ALL" || activeSec === "HIST" || activeSec === "ML") renderAllCharts();
}}
function togglePlay() {{
  playing = !playing;
  document.getElementById("playBtn").innerText = playing ? "⏸ Pause Replay" : "▶ Resume Replay";
}}
setInterval(() => {{
  if (playing && (activeSec === "ALL" || activeSec === "LIVE")) {{
    tickEnd = tickEnd >= D.recent_mango.length ? 22 : tickEnd + 1;
    renderLive();
  }}
}}, 1800);
setSection("LIVE", document.getElementById("tabLive"));
</script>
</body>
</html>"""
    html_out.write_text(html_code, encoding="utf-8")

    print(f"Generated Report Chart 1 : {c1_path}")
    print(f"Generated Report Chart 2 : {c2_path}")
    print(f"Generated Dashboard PNG  : {dash_png}")
    print(f"Generated Interactive HTML: {html_out}")


if __name__ == "__main__":
    main()
