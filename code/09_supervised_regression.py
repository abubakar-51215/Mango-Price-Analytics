#!/usr/bin/env python3
"""
Stage 6 (Model A): Spark MLlib Supervised Wholesale Price Prediction
- Leakage-free backward temporal lag & rolling 7-day statistics via Spark Window functions.
- Strict chronological Train / Test split (earlier ~80% dates -> Train, strictly future ~20% -> Test).
- Compares RandomForestRegressor vs LinearRegression on both All-Commodity and Mango-Only test slices.
- Reports RMSE, MAE, R2, feature importances, and saves sample predictions for dashboard & report.
"""
import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, Window, functions as F


def evaluate_model(df_pred, label_col="fqp_per_kg", pred_col="prediction") -> dict:
    if df_pred.count() == 0:
        return {"count": 0, "rmse": None, "mae": None, "r2": None}
    ev_rmse = RegressionEvaluator(labelCol=label_col, predictionCol=pred_col, metricName="rmse")
    ev_mae = RegressionEvaluator(labelCol=label_col, predictionCol=pred_col, metricName="mae")
    ev_r2 = RegressionEvaluator(labelCol=label_col, predictionCol=pred_col, metricName="r2")
    return {
        "count": int(df_pred.count()),
        "rmse": round(float(ev_rmse.evaluate(df_pred)), 4),
        "mae": round(float(ev_mae.evaluate(df_pred)), 4),
        "r2": round(float(ev_r2.evaluate(df_pred)), 4),
    }


def main():
    user = os.environ.get("USER", "abubakar")
    hdfs_base = f"hdfs://localhost:9000/user/{user}/bigdata_project"
    project_root = Path(__file__).resolve().parent.parent
    model_dir = project_root / "models" / "rf_price_regressor"
    out_json = project_root / "output" / "metrics" / "09_regression_metrics.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BigDataProject_Stage6a_Regression")
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=================================================================")
    print("Big Data Project - Stage 6(a): Spark MLlib Price Prediction")
    print("=================================================================")

    df = spark.read.parquet(f"{hdfs_base}/processed/all_commodities").filter(F.col("fqp_per_kg").isNotNull())

    # Strictly backward-looking lag features per (market, commodity_id):
    # lag(1) + previous 7 trading observations (7-observation backward rolling window)
    w = Window.partitionBy("market", "commodity_id").orderBy("date")
    w_roll7 = Window.partitionBy("market", "commodity_id").orderBy("date").rowsBetween(-7, -1)

    df_feat = (
        df
        .withColumn("prev_fqp_per_kg", F.lag("fqp_per_kg", 1).over(w))
        .withColumn("prev_spread_pct", F.lag("spread_pct", 1).over(w))
        .withColumn("rolling_7d_avg_fqp", F.avg("fqp_per_kg").over(w_roll7))
        .withColumn("rolling_7d_std_fqp", F.coalesce(F.stddev_samp("fqp_per_kg").over(w_roll7), F.lit(0.0)))
        .withColumn("is_mango_num", F.when(F.col("is_mango"), 1.0).otherwise(0.0))
        .filter(F.col("prev_fqp_per_kg").isNotNull() & F.col("rolling_7d_avg_fqp").isNotNull())
        .cache()
    )

    total_rows = df_feat.count()
    # Strict chronological 80/20 date cutoff (zero future data leakage!)
    cutoff_row = df_feat.select(F.expr("percentile_approx(unix_timestamp(date), 0.80)").alias("cut_ts")).first()
    cutoff_date = (
        df_feat.filter(F.unix_timestamp("date") <= cutoff_row["cut_ts"])
        .agg(F.max("date").alias("dt"))
        .first()["dt"]
    )

    train_df = df_feat.filter(F.col("date") < F.lit(cutoff_date)).cache()
    test_df = df_feat.filter(F.col("date") >= F.lit(cutoff_date)).withColumn("_rid", F.monotonically_increasing_id()).cache()
    train_n = train_df.count()
    test_n = test_df.count()

    print(f"Total Modeling Rows (with valid lag) : {total_rows:,}")
    print(f"Strict Chronological Split Cutoff    : {cutoff_date}")
    print(f"Training Set (date < cutoff)         : {train_n:,} rows")
    print(f"Held-Out Future Test Set (>= cutoff) : {test_n:,} rows")
    print(f"Held-Out Mango Test Subset           : {test_df.filter(F.col('is_mango')).count():,} rows")

    idx_market = StringIndexer(inputCol="market", outputCol="market_idx", handleInvalid="keep")
    idx_comm = StringIndexer(inputCol="commodity", outputCol="comm_idx", handleInvalid="keep")
    idx_cat = StringIndexer(inputCol="category", outputCol="cat_idx", handleInvalid="keep")
    ohe = OneHotEncoder(
        inputCols=["market_idx", "comm_idx", "cat_idx"],
        outputCols=["market_ohe", "comm_ohe", "cat_ohe"],
        handleInvalid="keep",
    )

    num_cols = [
        "prev_fqp_per_kg",
        "rolling_7d_avg_fqp",
        "rolling_7d_std_fqp",
        "prev_spread_pct",
        "month",
        "day_of_year",
        "day_of_week",
        "is_mango_num",
    ]
    assembler = VectorAssembler(
        inputCols=num_cols + ["market_ohe", "comm_ohe", "cat_ohe"],
        outputCol="features",
        handleInvalid="skip",
    )

    # Model 1: Linear Regression Baseline
    lr = LinearRegression(featuresCol="features", labelCol="fqp_per_kg", maxIter=40, regParam=0.5)
    pipe_lr = Pipeline(stages=[idx_market, idx_comm, idx_cat, ohe, assembler, lr])
    model_lr = pipe_lr.fit(train_df)
    pred_lr = model_lr.transform(test_df).cache()
    lr_all = evaluate_model(pred_lr)
    lr_mango = evaluate_model(pred_lr.filter(F.col("is_mango")))

    # Model 2: Random Forest Regressor
    rf = RandomForestRegressor(
        featuresCol="features",
        labelCol="fqp_per_kg",
        numTrees=45,
        maxDepth=10,
        minInstancesPerNode=10,
        seed=42,
    )
    pipe_rf = Pipeline(stages=[idx_market, idx_comm, idx_cat, ohe, assembler, rf])
    model_rf = pipe_rf.fit(train_df)
    pred_rf = model_rf.transform(test_df).cache()
    rf_all = evaluate_model(pred_rf)
    rf_mango = evaluate_model(pred_rf.filter(F.col("is_mango")))

    # Extract top feature importances from RandomForest
    rf_stage = model_rf.stages[-1]
    fi = rf_stage.featureImportances.toArray()
    # Map first len(num_cols) explicit numerical features + grouped OHE sum
    feat_imp = {}
    for i, cname in enumerate(num_cols):
        feat_imp[cname] = round(float(fi[i]), 4)
    feat_imp["categorical_market_commodity_ohe"] = round(float(sum(fi[len(num_cols):])), 4)
    feat_imp_sorted = dict(sorted(feat_imp.items(), key=lambda x: -x[1]))

    print("\n--- Held-Out Future Test Evaluation (All Commodities) ---")
    print(f"Linear Regression : RMSE={lr_all['rmse']} PKR/kg | MAE={lr_all['mae']} | R2={lr_all['r2']}")
    print(f"Random Forest     : RMSE={rf_all['rmse']} PKR/kg | MAE={rf_all['mae']} | R2={rf_all['r2']}")

    print("\n--- Held-Out Future Test Evaluation (Mango Varieties Subset) ---")
    print(f"Linear Regression : RMSE={lr_mango['rmse']} PKR/kg | MAE={lr_mango['mae']} | R2={lr_mango['r2']} (n={lr_mango['count']:,})")
    print(f"Random Forest     : RMSE={rf_mango['rmse']} PKR/kg | MAE={rf_mango['mae']} | R2={rf_mango['r2']} (n={rf_mango['count']:,})")

    print("\nRandom Forest Feature Importances:")
    for k, v in feat_imp_sorted.items():
        print(f"  {k:36s}: {v:.4f}")

    # Save sample Mango predictions from BOTH LinearRegression and RandomForest for dashboard scatter plot
    lr_mango_preds = (
        pred_lr.filter(F.col("is_mango"))
        .select(
            "_rid",
            F.round("prediction", 2).alias("predicted_lr_kg"),
            F.round(F.abs(F.col("fqp_per_kg") - F.col("prediction")), 2).alias("abs_error_lr_kg"),
        )
    )
    rf_mango_preds = (
        pred_rf.filter(F.col("is_mango"))
        .select(
            "_rid",
            F.col("date").cast("string").alias("date"),
            "market",
            "mango_variety",
            F.round("fqp_per_kg", 2).alias("actual_fqp_kg"),
            F.round("prediction", 2).alias("predicted_rf_kg"),
            F.round(F.abs(F.col("fqp_per_kg") - F.col("prediction")), 2).alias("abs_error_rf_kg"),
        )
    )
    mango_samples = (
        rf_mango_preds.join(lr_mango_preds, on="_rid", how="inner")
        .withColumn("abs_error_kg", F.col("abs_error_lr_kg"))
        .drop("_rid")
        .orderBy(F.desc("date"))
        .limit(600)
        .toPandas()
        .to_dict(orient="records")
    )

    model_rf.write().overwrite().save(str(model_dir))

    metrics_payload = {
        "split_cutoff_date": str(cutoff_date),
        "total_modeling_rows": int(total_rows),
        "train_rows": int(train_n),
        "test_rows_all": int(test_n),
        "linear_regression": {"all_commodities": lr_all, "mango_only": lr_mango},
        "random_forest": {"all_commodities": rf_all, "mango_only": rf_mango, "numTrees": 45, "maxDepth": 10},
        "feature_importances": feat_imp_sorted,
        "mango_test_predictions_sample": mango_samples,
    }
    out_json.write_text(json.dumps(metrics_payload, indent=2), encoding="utf-8")
    print(f"\nSaved RF model -> {model_dir}")
    print(f"Saved metrics  -> {out_json}")
    print("=================================================================")
    spark.stop()


if __name__ == "__main__":
    main()