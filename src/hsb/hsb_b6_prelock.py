"""B6 pre-lock (protocol v1.1 §4.2, §9.1, §10.1):
(1) duplicate_group_id overlap between val-A and val-B (val_half hashes record_id) — validation rows only, no label used;
(2) hsb_v1 fingerprint = row count + order-independent sum of xxhash64 over all columns (no metric computed).
argv: hsb_v1 report_json fingerprint_json"""
import sys, json, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
hsb, report, fp_out = sys.argv[1:4]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
t0 = time.time()
v = spark.read.parquet(hsb).where((F.col("split") == "train") & (F.col("train_subset") == "validation"))
g = v.groupBy("pickup_month", "duplicate_group_id").agg(F.countDistinct("val_half").alias("halves"), F.count("*").alias("rows"))
per = g.groupBy("pickup_month").agg(F.count("*").alias("groups"), F.sum((F.col("halves") > 1).cast("long")).alias("groups_in_both"),
                                     F.sum(F.when(F.col("halves") > 1, F.col("rows")).otherwise(0)).alias("rows_in_shared_groups"),
                                     F.sum("rows").alias("rows")).collect()
res = {"task": "B6 pre-lock dgid val-A/val-B", "per_month": sorted([r.asDict() for r in per], key=lambda r: r["pickup_month"])}
res["total"] = {k: sum(r[k] for r in res["per_month"]) for k in ("groups", "groups_in_both", "rows_in_shared_groups", "rows")}
res["total"]["share_rows_pct"] = 100 * res["total"]["rows_in_shared_groups"] / res["total"]["rows"]
full = spark.read.parquet(hsb)
cols = sorted(full.columns)
fp = full.select(F.count("*").alias("rows"), F.sum(F.xxhash64(*[F.col(c) for c in cols]).cast("decimal(38,0)")).alias("checksum")).first()
fpd = {"path": hsb, "rows": int(fp["rows"]), "xxhash64_sum": str(fp["checksum"]), "columns": cols}
Path(fp_out).write_text(json.dumps(fpd, indent=1)); res["hsb_v1_fingerprint"] = fpd
res["elapsed_s"] = round(time.time() - t0, 1)
Path(report).write_text(json.dumps(res, indent=1))
print("B6_PRELOCK", json.dumps(res["total"]), flush=True)
spark.stop()
