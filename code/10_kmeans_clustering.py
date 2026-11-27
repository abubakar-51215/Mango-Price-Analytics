#!/usr/bin/env python3
"""
Stage 6 (Model B): Spark MLlib Unsupervised K-Means Market Clustering
Groups Punjab wholesale mandis by Mango price level, volatility, spread, and coverage.
Sweeps k = 2..6 with StandardScaler, evaluates Silhouette score, labels clusters cleanly.
"""
import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F


def main():
    user = os.environ.get("USER", "abubakar")
    hdfs_base = f"hdfs://localhost:9000/user/{user}/bigdata_project"
    project_root = Path(__file__).resolve().parent.parent
    model_dir = project_root / "models" / "kmeans_mandi_clusters"
    out_json = project_root / "output" / "metrics" / "10_kmeans_metrics.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BigDataProject_Stage6b_KMeans")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=================================================================")
    print("Big Data Project - Stage 6(b): Spark MLlib K-Means Mandi Clustering")
    print("=================================================================")

    df_m = spark.read.parquet(f"{hdfs_base}/processed/mango_prices").filter(F.col("fqp_per_kg").isNotNull())

    mkt_feat = (
        df_m.groupBy("market", "district")
        .agg(
            F.count("*").alias("reporting_obs"),
            F.countDistinct("mango_variety").alias("varieties_traded"),
            F.round(F.avg("fqp_per_kg"), 2).alias("avg_fqp_per_kg"),
            F.round(F.coalesce(F.stddev_samp("fqp_per_kg"), F.lit(0.0)), 2).alias("std_fqp_per_kg"),
            F.round(F.avg("spread_pct"), 2).alias("avg_spread_pct"),
            F.round(F.min("min_price_per_kg"), 2).alias("min_kg"),
            F.round(F.max("max_price_per_kg"), 2).alias("max_kg"),
        )
        .filter(F.col("reporting_obs") >= 20)
        .withColumn("cv_pct", F.round((F.col("std_fqp_per_kg") / F.col("avg_fqp_per_kg")) * 100.0, 2))
        .cache()
    )

    n_markets = mkt_feat.count()
    train_mkt, test_mkt = mkt_feat.randomSplit([0.8, 0.2], seed=42)
    train_mkt = train_mkt.cache()
    test_mkt = test_mkt.cache()
    n_train = train_mkt.count()
    n_test = test_mkt.count()
    print(f"Qualified Punjab Mango Mandis (>= 20 obs): {n_markets}")
    print(f"80/20 Market Split (seed=42)             : Train={n_train} | Held-Out Test={n_test}")

    feat_cols = ["avg_fqp_per_kg", "std_fqp_per_kg", "avg_spread_pct", "reporting_obs", "cv_pct"]
    assembler = VectorAssembler(inputCols=feat_cols, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="scaled_features", withMean=True, withStd=True)

    # Fit StandardScaler strictly on 80% training markets (zero test leakage)
    prep_train = Pipeline(stages=[assembler, scaler]).fit(train_mkt)
    train_scaled = prep_train.transform(train_mkt).cache()
    test_scaled = prep_train.transform(test_mkt).cache()

    evaluator = ClusteringEvaluator(featuresCol="scaled_features", metricName="silhouette", distanceMeasure="squaredEuclidean")
    sweep = []
    train_models = {}
    # Model selection strictly on training set (22 held-out test markets stay untouched)
    for k in range(2, 7):
        km_tr = KMeans(featuresCol="scaled_features", k=k, seed=42, maxIter=50)
        m_tr = km_tr.fit(train_scaled)
        train_preds = m_tr.transform(train_scaled)
        train_sil = float(evaluator.evaluate(train_preds))
        wssse = float(m_tr.summary.trainingCost)
        sweep.append({
            "k": k,
            "train_silhouette": round(train_sil, 4),
            "silhouette": round(train_sil, 4),
            "wssse": round(wssse, 2),
        })
        train_models[k] = (m_tr, train_sil)
        print(f"  k = {k} -> Train Sil={train_sil:.4f} | Train WSSSE={wssse:.2f}")

    best_entry = max(sweep, key=lambda x: x["train_silhouette"])
    best_k = best_entry["k"]
    best_train_model, best_train_sil = train_models[best_k]

    # Evaluate selected training model ONCE on untouched held-out test markets
    test_preds_once = best_train_model.transform(test_scaled)
    distinct_test = test_preds_once.select("prediction").distinct().count()
    best_test_sil = float(evaluator.evaluate(test_preds_once)) if distinct_test >= 2 else 0.0

    # Separate full-market model exclusively for 117-market dashboard visualization
    prep_full = Pipeline(stages=[assembler, scaler]).fit(mkt_feat)
    full_scaled = prep_full.transform(mkt_feat).cache()
    best_model = KMeans(featuresCol="scaled_features", k=best_k, seed=42, maxIter=50).fit(full_scaled)
    best_preds = best_model.transform(full_scaled)
    best_full_sil = float(evaluator.evaluate(best_preds))

    # Rank cluster IDs by avg_fqp_per_kg so labels match economic interpretation
    test_mkt_set = {r["market"] for r in test_mkt.select("market").collect()}
    pdf = best_preds.select("market", "district", "reporting_obs", "varieties_traded", "avg_fqp_per_kg", "std_fqp_per_kg", "avg_spread_pct", "cv_pct", "prediction").toPandas()
    pdf["split"] = pdf["market"].map(lambda m: "test" if m in test_mkt_set else "train")
    cluster_means = pdf.groupby("prediction")["avg_fqp_per_kg"].mean().sort_values()
    label_templates = {
        2: ["Producing-Belt & Mid-Value Mandis", "High-Price Premium & Regional Hubs"],
        3: ["Low-Price Producing-Belt Mandis", "Mid-Tier Regional Mandis", "High-Price Premium Metros"],
        4: ["Value Producing-Belt Mandis", "Mid-Tier Regional Mandis", "High-Volatility Transit Mandis", "Premium Metro Mandis"],
        5: ["Deep-Value Producing Mandis", "Regional Value Mandis", "Balanced Wholesale Mandis", "Volatile Regional Mandis", "Premium Urban Mandis"],
        6: ["Cluster 1 (Lowest)", "Cluster 2", "Cluster 3", "Cluster 4", "Cluster 5", "Cluster 6 (Highest)"],
    }
    names = label_templates.get(best_k, [f"Cluster {i+1}" for i in range(best_k)])
    cid_to_name = {int(old_cid): names[idx] for idx, old_cid in enumerate(cluster_means.index)}
    pdf["cluster_name"] = pdf["prediction"].map(cid_to_name)

    profiles = []
    for cid, grp in pdf.groupby("prediction"):
        profiles.append({
            "cluster_id": int(cid),
            "cluster_name": cid_to_name[int(cid)],
            "market_count": int(len(grp)),
            "avg_fqp_per_kg": round(float(grp["avg_fqp_per_kg"].mean()), 2),
            "avg_std_per_kg": round(float(grp["std_fqp_per_kg"].mean()), 2),
            "avg_spread_pct": round(float(grp["avg_spread_pct"].mean()), 2),
            "avg_reporting_obs": round(float(grp["reporting_obs"].mean()), 1),
            "sample_markets": grp.sort_values("reporting_obs", ascending=False)["market"].head(6).tolist(),
        })
    profiles = sorted(profiles, key=lambda x: x["avg_fqp_per_kg"])

    print(f"\nSelected on Train k = {best_k} (Train Sil = {best_train_sil:.4f}) -> Evaluated ONCE on Held-Out Test Sil = {best_test_sil:.4f} (Full 117-market ref = {best_full_sil:.4f})")
    print("\nCluster Profiles (all 117 mandis for dashboard view, sorted by avg price):")
    for p in profiles:
        print(f"  [{p['cluster_name']}] Markets={p['market_count']} | Avg={p['avg_fqp_per_kg']} PKR/kg | Std={p['avg_std_per_kg']} | Spread={p['avg_spread_pct']}% | Examples: {', '.join(p['sample_markets'][:4])}")

    best_model.write().overwrite().save(str(model_dir))
    out_payload = {
        "qualified_markets": int(n_markets),
        "train_markets": int(n_train),
        "test_markets": int(n_test),
        "split_ratio": "80/20 (seed=42)",
        "selection_method": "Max training Silhouette over k=2..6 (22 held-out test markets untouched during selection)",
        "features": feat_cols,
        "k_sweep": sweep,
        "selected_k": int(best_k),
        "selected_train_silhouette": round(best_train_sil, 4),
        "selected_test_silhouette": round(best_test_sil, 4),
        "selected_full_silhouette": round(best_full_sil, 4),
        "selected_silhouette": round(best_test_sil, 4),
        "cluster_profiles": profiles,
        "market_assignments": pdf.sort_values("avg_fqp_per_kg", ascending=False).to_dict(orient="records"),
    }
    out_json.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
    print(f"\nSaved K-Means model -> {model_dir}")
    print(f"Saved metrics       -> {out_json}")
    print("=================================================================")
    spark.stop()


if __name__ == "__main__":
    main()