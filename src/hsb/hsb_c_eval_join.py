"""C1/C2 stage (b), part 1 — join evaluation labels to the frozen prediction table (protocol v1.1 §10.4b).
Only called by hsb_c_evaluate.py AFTER the access file has been set to RUNNING. Computes no metric.
Checks: every prediction row gets exactly one label; record counts per tier match the manifest.
argv: hsb_v1 preds_uri out_uri report_json"""
import sys, json, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

hsb, preds, out, report = sys.argv[1:5]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
t0 = time.time()
lab = (spark.read.parquet(hsb).where((F.col("split") == "test") | ((F.col("split") == "train") & (F.col("pickup_month") == "2014-09")))
       .select("record_id", F.col("label").cast("tinyint").alias("label"), F.col("split")))
# T1 files carry train_subset as all-null (type null) and lack a3pool; read each tier separately and align (deviation D6)
p1 = spark.read.parquet(preds + "/T1_*.parquet").withColumn("train_subset", F.col("train_subset").cast("string"))
p2 = spark.read.parquet(preds + "/T2_*.parquet").withColumn("train_subset", F.col("train_subset").cast("string"))
p = p1.unionByName(p2, allowMissingColumns=True)
j = p.join(lab, "record_id", "left")
j.drop("record_id").repartition("tier", "pickup_month").write.mode("overwrite").partitionBy("tier", "pickup_month").parquet(out)
s = spark.read.parquet(out)
c = {r["tier"]: r.asDict() for r in s.groupBy("tier").agg(
        F.count("*").alias("rows"), F.sum(F.col("label").isNull().cast("long")).alias("missing_label"),
        F.sum(((F.col("tier") == "T1") & (F.col("split") != "test")).cast("long")).alias("t1_not_test"),
        F.sum(((F.col("tier") == "T2") & (F.col("split") != "train")).cast("long")).alias("t2_not_train")).collect()}
res = {"task": "C stage b1 label join", "counts": c, "pred_rows": p.count()}
res["pass"] = (c["T1"]["rows"] == 18597103 and c["T2"]["rows"] == 12397980 and res["pred_rows"] == 18597103 + 12397980
               and all(v["missing_label"] == 0 and v["t1_not_test"] == 0 and v["t2_not_train"] == 0 for v in c.values()))
res["elapsed_s"] = round(time.time() - t0, 1)
Path(report).write_text(json.dumps(res, indent=1))
print("C_B1_RESULT", res["pass"], res["elapsed_s"], flush=True)
spark.stop()
