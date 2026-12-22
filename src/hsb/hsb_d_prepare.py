"""D0 — benchmark inputs (Spark). Train split only (test never read).
Writes the HSB count-job input (gi, gj, label) as CSV text at 25/50/75/100 % (deterministic hash sample on record_id),
the same rows as Parquet (for Spark-on-Parquet and local scaling), month-prefix inputs for data scaling,
and September fit records split into 24 replay files for the streaming benchmark.
argv: hsb_v1 out_root report_json"""
import sys, json, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
hsb, out, report = sys.argv[1:4]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
t0 = time.time(); res = {"task": "D0 prepare", "rows": {}}
v = spark.read.parquet(hsb).where(F.col("split") == "train") \
    .withColumn("h", F.pmod(F.xxhash64("record_id"), F.lit(100)))
base = v.select("pickup_month", "gi", "gj", F.col("label").cast("int").alias("label"), "h").cache()
for p in (25, 50, 75, 100):
    d = base.where(F.col("h") < p).select("gi", "gj", "label")
    d.write.mode("overwrite").option("header", False).csv(f"{out}/csv_p{p}")
    d.write.mode("overwrite").parquet(f"{out}/pq_p{p}")
    res["rows"][f"p{p}"] = spark.read.parquet(f"{out}/pq_p{p}").count()
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
for i in range(1, 7):
    d = base.where(F.col("pickup_month").isin(MONTHS[:i])).select("gi", "gj", "label")
    d.write.mode("overwrite").parquet(f"{out}/pq_m{i}")
    res["rows"][f"m{i}"] = spark.read.parquet(f"{out}/pq_m{i}").count()
s = (spark.read.parquet(hsb).where((F.col("split") == "train") & (F.col("pickup_month") == "2014-09") & (F.col("train_subset") == "fit"))
     .select("record_id", "gi", "gj", F.col("label").cast("int").alias("label"))
     .withColumn("part", F.pmod(F.xxhash64("record_id"), F.lit(24))))
s.drop("record_id").repartition(24, "part").write.mode("overwrite").partitionBy("part").parquet(f"{out}/stream_src")
res["rows"]["stream_src"] = s.count()
res["elapsed_s"] = round(time.time() - t0, 1)
Path(report).write_text(json.dumps(res, indent=1))
print("D0_DONE", json.dumps(res), flush=True)
spark.stop()
