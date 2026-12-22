"""C1/C2 stage (a), part 1 — evaluation records + Baseline V2 predictions (protocol v1.1 §4.1, §10.4a).
LABEL-FREE: the label column of the evaluation sets is never selected here.
  T1 = split 'test' of every month; V2 = frozen task11 prediction artifact (joined by record_id, must be 1:1).
  T2 = split 'train' of 2014-09 (fit primary, full train sensitivity); V2 = frozen 2014-08 regional models applied with
       regional_lr_core 0.2.0 exactly as in src/models/baseline_v2/predict_logreg.py (region without a model -> UNKNOWN).
argv: hsb_v1 v2_pred_uri v2_model_aug_uri core_path core_sha256 out_uri report_json"""
import sys, json, time, hashlib
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

hsb, v2_pred_uri, v2_model_uri, core_path, core_sha, out, report = sys.argv[1:8]
assert hashlib.sha256(Path(core_path).read_bytes()).hexdigest() == core_sha
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "America/New_York")
spark.sparkContext.addPyFile(core_path)
t0 = time.time()
res = {"task": "C stage a1 (label-free)", "argv": sys.argv[1:7]}

v = spark.read.parquet(hsb)
assert "label" in v.columns
cols = ["record_id", "pickup_month", "train_subset", "region_id", "gi", "gj", "timeband",
        F.round("pickup_latitude", 4).cast("float").alias("lat4"), F.round("pickup_longitude", 4).cast("float").alias("lon4"),
        "hour", "dow"]
t1 = v.where(F.col("split") == "test").select(*cols).withColumn("tier", F.lit("T1"))
t2 = v.where((F.col("split") == "train") & (F.col("pickup_month") == "2014-09")).select(*cols, "pickup_latitude", "pickup_longitude").withColumn("tier", F.lit("T2"))

# ---- T1: frozen V2 test predictions
v2p = spark.read.parquet(v2_pred_uri).select("record_id", F.col("prediction").cast("int").alias("v2"))
t1j = t1.join(v2p, "record_id", "left")

# ---- T2: frozen August models applied to September records (same logic as predict_logreg.predict_region)
models = (spark.read.parquet(v2_model_uri).select("region_id", "training_method", "fit_status", "majority_label", "model_json"))
OUT_SCHEMA = "record_id string, v2 int, v2_method string"
def predict_region(test_pdf, model_pdf):
    import numpy as np, pandas as pd
    from threadpoolctl import threadpool_limits
    import regional_lr_core as lr
    assert len(model_pdf) <= 1
    n = len(test_pdf)
    if n == 0:
        return pd.DataFrame(columns=["record_id", "v2", "v2_method"])
    X = test_pdf[["pickup_latitude", "pickup_longitude"]].to_numpy(dtype=np.float64)
    if model_pdf.empty:
        method = "NO_TRAIN_DATA"; pred = np.full(n, lr.UNKNOWN, dtype=np.int32)
    else:
        row = model_pdf.iloc[0]; method = str(row["training_method"])
        if method == "LR":
            assert row["fit_status"] == "SUCCESS"
            model = json.loads(row["model_json"]); assert model["status"] == "SUCCESS"
            with threadpool_limits(limits=1):
                pred = lr.predict_global(X, model)
        elif method in {"SINGLE_CLASS", "BELOW_SUPPORT", "INSUFFICIENT_CLASS_SUPPORT", "FIT_FAILURE"}:
            pred = np.full(n, int(row["majority_label"]), dtype=np.int32)
        else:
            raise ValueError(method)
    return pd.DataFrame({"record_id": test_pdf["record_id"].values, "v2": np.asarray(pred, dtype=np.int32), "v2_method": method})
t2p = (t2.select("record_id", "region_id", "pickup_latitude", "pickup_longitude").groupBy("region_id")
         .cogroup(models.groupBy("region_id")).applyInPandas(predict_region, schema=OUT_SCHEMA))
t2j = t2.drop("pickup_latitude", "pickup_longitude").join(t2p, "record_id", "left")

allr = t1j.withColumn("v2_method", F.lit("ARTIFACT")).unionByName(t2j)
allr.repartition("tier", "pickup_month").write.mode("overwrite").partitionBy("tier", "pickup_month").parquet(out)

s = spark.read.parquet(out)
chk = s.groupBy("tier", "pickup_month").agg(
    F.count("*").alias("records"), F.countDistinct("record_id").alias("unique"),
    F.sum(F.col("v2").isNull().cast("long")).alias("v2_missing"),
    F.sum((F.col("v2") == -1).cast("long")).alias("v2_unknown"),
    F.sum((F.col("v2") == -2).cast("long")).alias("v2_tie")).collect()
res["per_partition"] = sorted([r.asDict() for r in chk], key=lambda r: (r["tier"], r["pickup_month"]))
res["t2_v2_methods"] = {r["v2_method"]: r["count"] for r in s.where("tier='T2'").groupBy("v2_method").count().collect()}
res["acceptance"] = {
    "one_row_per_record": all(r["records"] == r["unique"] for r in res["per_partition"]),
    "no_missing_v2": all(r["v2_missing"] == 0 for r in res["per_partition"]),
    "t1_records": sum(r["records"] for r in res["per_partition"] if r["tier"] == "T1"),
    "t2_records": sum(r["records"] for r in res["per_partition"] if r["tier"] == "T2")}
res["acceptance"]["pass"] = (res["acceptance"]["one_row_per_record"] and res["acceptance"]["no_missing_v2"]
                             and res["acceptance"]["t1_records"] == 18597103 and res["acceptance"]["t2_records"] == 12397980)
res["elapsed_s"] = round(time.time() - t0, 1)
Path(report).write_text(json.dumps(res, indent=1))
print("C_A1_RESULT", json.dumps(res["acceptance"]), res["elapsed_s"], flush=True)
spark.stop()
