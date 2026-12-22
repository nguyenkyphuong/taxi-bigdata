"""B3 — HSB training = distributed aggregation (Spark on YARN + Hive). Protocol docs/hsb_protocol.md v1.0 §3.2, §4.1, §9.
Stage 1 (full-data pass): base = hsb_v1[split='train'] groupBy(month, train_subset, val_half, gi, gj, hour_weekend, label).count()
Stage 2 (cube): per count source S -> groupBy(scheme, level, a=gi>>k, b=gj>>k, t).pivot(label) for k=0..6,
        scheme none (t=-1) | tb10 (5 day-parts x weekend) | hw48 (hour x weekend).
        Sources: dev_<m> = fit of m; t1_<m> = train of m; t2 = train 04..08 pooled; t2aug = train 08.
Official test rows are NOT read (filter split='train' before any action). Stage 1 rolls up exactly to stage 2 (sums are additive).
"""
import sys, json, time
from pyspark.sql import SparkSession, functions as F, Window

hsb, out, checks_json = sys.argv[1], sys.argv[2], sys.argv[3]
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "America/New_York")
res = {"task": "B3", "stages": {}}
def timed(name, fn):
    t = time.time(); v = fn(); res["stages"][name] = round(time.time() - t, 2); print(name, res["stages"][name], "s", flush=True); return v

v1 = spark.read.parquet(hsb).where(F.col("split") == "train")   # test excluded before any action
# ---------- stage 1: base counts (the full-data MapReduce-style job)
base = v1.groupBy("pickup_month", "train_subset", "val_half", "gi", "gj", "hour_weekend", "label").count()
timed("stage1_base_count_write", lambda: base.write.mode("overwrite").partitionBy("pickup_month").parquet(f"{out}/base_counts"))
base = spark.read.parquet(f"{out}/base_counts").cache()
nb = timed("stage1_reload_cache", lambda: base.count())
res["base_rows"] = nb

# ---------- stage 2: cubes per source
def source_df(name):
    if name.startswith("dev_"): return base.where((F.col("pickup_month") == name[4:]) & (F.col("train_subset") == "fit"))
    if name.startswith("t1_"):  return base.where(F.col("pickup_month") == name[3:])
    if name == "t2":            return base.where(F.col("pickup_month").isin(MONTHS[:5]))
    if name == "t2aug":         return base.where(F.col("pickup_month") == "2014-08")
SOURCES = [f"dev_{m}" for m in MONTHS] + [f"t1_{m}" for m in MONTHS] + ["t2", "t2aug"]
hw = F.col("hour_weekend"); hr = hw % 24; wk = (hw / 24).cast("int")
band = F.when(hr < 6, 0).when(hr < 10, 1).when(hr < 16, 2).when(hr < 20, 3).otherwise(4)
schemes = F.array(F.struct(F.lit("none").alias("scheme"), F.lit(-1).alias("t")),
                  F.struct(F.lit("tb10").alias("scheme"), (band + 5 * wk).cast("int").alias("t")),
                  F.struct(F.lit("hw48").alias("scheme"), hw.cast("int").alias("t")))
levels = F.array(*[F.struct(F.lit(k).alias("level"), F.shiftright("gi", k).alias("a"), F.shiftright("gj", k).alias("b")) for k in range(7)])
parts = []
for s in SOURCES:
    d = (source_df(s).withColumn("L", F.explode(levels)).withColumn("S", F.explode(schemes))
         .groupBy(F.col("S.scheme").alias("scheme"), F.col("L.level").alias("level"), F.col("L.a").alias("a"), F.col("L.b").alias("b"), F.col("S.t").alias("t"))
         .pivot("label", [0, 1, 2]).agg(F.sum("count")).na.fill(0)
         .withColumnRenamed("0", "n0").withColumnRenamed("1", "n1").withColumnRenamed("2", "n2")
         .withColumn("source", F.lit(s)))
    parts.append(d)
cube = parts[0]
for p in parts[1:]: cube = cube.unionByName(p)
timed("stage2_cube_write", lambda: cube.repartition("source").write.mode("overwrite").partitionBy("source", "scheme").parquet(f"{out}/hsb_counts"))
cube = spark.read.parquet(f"{out}/hsb_counts")

# ---------- acceptance 1: sum per (source, scheme, level) == rows of source
src_rows = {s: source_df(s).agg(F.sum("count")).collect()[0][0] for s in SOURCES}
sums = cube.groupBy("source", "scheme", "level").agg(F.sum(F.col("n0") + F.col("n1") + F.col("n2")).alias("n")).collect()
bad = [r.asDict() for r in sums if r["n"] != src_rows[r["source"]]]
res["source_rows"] = src_rows; res["sum_check_groups"] = len(sums); res["sum_check_failures"] = bad
res["cube_rows_by_source"] = {r["source"]: r["count"] for r in cube.groupBy("source").count().collect()}

# ---------- Hive tables (external, on HDFS)
spark.sql("CREATE DATABASE IF NOT EXISTS taxi_bigdata")
for tbl, loc in [("hsb_v1", hsb), ("hsb_base_counts", f"{out}/base_counts"), ("hsb_counts", f"{out}/hsb_counts")]:
    spark.sql(f"DROP TABLE IF EXISTS taxi_bigdata.{tbl}")
    spark.sql(f"CREATE TABLE taxi_bigdata.{tbl} USING parquet LOCATION '{loc}'")
    spark.sql(f"MSCK REPAIR TABLE taxi_bigdata.{tbl}")
# ---------- acceptance 2: Hive SQL recount directly from hsb_v1 on 1000 sampled keys (dev_2014-04, scheme none, all levels)
keys = (cube.where("source='dev_2014-04' AND scheme='none'").select("level", "a", "b", "n0", "n1", "n2")
        .orderBy(F.xxhash64("level", "a", "b")).limit(1000))
keys.createOrReplaceTempView("sample_keys")
sql = """
WITH k AS (SELECT * FROM sample_keys),
v AS (SELECT gi, gj, label FROM taxi_bigdata.hsb_v1 WHERE pickup_month='2014-04' AND split='train' AND train_subset='fit')
SELECT k.level, k.a, k.b, k.n0, k.n1, k.n2,
       SUM(CASE WHEN v.label=0 THEN 1 ELSE 0 END) h0, SUM(CASE WHEN v.label=1 THEN 1 ELSE 0 END) h1, SUM(CASE WHEN v.label=2 THEN 1 ELSE 0 END) h2
FROM k JOIN v ON shiftright(v.gi, k.level) = k.a AND shiftright(v.gj, k.level) = k.b
GROUP BY k.level, k.a, k.b, k.n0, k.n1, k.n2"""
chk = timed("hive_sql_crosscheck", lambda: spark.sql(sql).collect())
res["hive_crosscheck_keys"] = len(chk)
res["hive_crosscheck_mismatch"] = sum(1 for r in chk if (r.n0, r.n1, r.n2) != (r.h0, r.h1, r.h2))
# ---------- acceptance 3: order-independent checksum (compare across reruns)
res["cube_checksum"] = cube.select(F.sum(F.xxhash64("source", "scheme", "level", "a", "b", "t", "n0", "n1", "n2").cast("decimal(38,0)"))).collect()[0][0]
res["cube_checksum"] = str(res["cube_checksum"])
res["acceptance"] = {"sum_per_level_equals_source_rows": not bad,
                     "hive_sql_equals_spark_1000_keys": res["hive_crosscheck_keys"] == 1000 and res["hive_crosscheck_mismatch"] == 0}
json.dump(res, open(checks_json, "w"), indent=1, default=str)
print("B3_ACCEPTANCE", json.dumps(res["acceptance"]), flush=True)
spark.stop()
