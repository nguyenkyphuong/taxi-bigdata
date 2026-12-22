"""B2 — Build HSB dataset v1 (Spark on YARN). Protocol: docs/hsb_protocol.md v1.0 §2, §4.2.
Input : task10 (fingerprint f6cb238a...) + processed/task6.pickup_datetime (join 1:1 on record_id), read from Drive.
Output: HDFS <out>/pickup_month=*/split=*/ parquet; checks JSON at <checks_json>.
No feature is derived from the label. Split columns are copied unchanged from task10.
"""
import sys, json, time
from pyspark.sql import SparkSession, functions as F

out, checks_json = sys.argv[1], sys.argv[2]
R = "file:///content/drive/MyDrive/taxi-bigdata"
MONTHS = ["2014-04", "2014-05", "2014-06", "2014-07", "2014-08", "2014-09"]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "America/New_York")   # task6 INT96 = true instant (NYC local parsed -> UTC); B2 check 1 showed UTC hours = raw + 4 h
t0 = time.time()
res = {"task": "B2", "protocol": "docs/hsb_protocol.md v1.0", "session_timezone": "America/New_York", "months": {}}

t10_all = spark.read.parquet(f"{R}/data/features/task10/payload")
t6_all = spark.read.parquet(f"{R}/data/processed/task6/payload/accepted")
res["task6_columns_used"] = ["record_id", "pickup_datetime", "pickup_datetime_raw", "pickup_month"]

for i, m in enumerate(MONTHS):
    tm = time.time()
    t10 = t10_all.where(F.col("pickup_month") == m)
    t6 = (t6_all.where(F.col("pickup_month") == m)
          .select("record_id", "pickup_datetime", "pickup_datetime_raw"))
    d = t10.join(t6, "record_id", "left")
    gi = F.split("region_id", "_").getItem(0).cast("int")
    gj = F.split("region_id", "_").getItem(1).cast("int")
    hr = F.hour("pickup_datetime")
    # raw-string hour for timezone check: first H:MM in the raw string, +12 for PM (except 12 PM), 12 AM -> 0
    rh = F.regexp_extract("pickup_datetime_raw", r"(\d{1,2}):\d{2}", 1).cast("int")
    pm = F.upper("pickup_datetime_raw").contains("PM"); am = F.upper("pickup_datetime_raw").contains("AM")
    raw_hour = F.when(pm & (rh < 12), rh + 12).when(am & (rh == 12), 0).otherwise(rh)
    dow = ((F.dayofweek("pickup_datetime") + 5) % 7)          # Mon=0 ... Sun=6
    band = (F.when(hr < 6, 0).when(hr < 10, 1).when(hr < 16, 2).when(hr < 20, 3).otherwise(4))
    weekend = (dow >= 5).cast("int")
    d = (d.withColumn("gi", gi).withColumn("gj", gj)
          .withColumn("hour", hr.cast("tinyint")).withColumn("dow", dow.cast("tinyint"))
          .withColumn("timeband", (band + 5 * weekend).cast("tinyint"))
          .withColumn("hour_weekend", (hr + 24 * weekend).cast("tinyint"))
          .withColumn("val_half", F.when(F.col("train_subset") == "validation",
                       F.when(F.pmod(F.xxhash64(F.concat(F.col("record_id"), F.lit("#2026"))), F.lit(2)) == 0, "A").otherwise("B")))
          .withColumn("_raw_hour", raw_hour))
    d = d.persist()
    chk = d.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("pickup_datetime").isNull().cast("long")).alias("missing_timestamp"),
        F.sum((F.concat_ws("_", F.col("gi").cast("string"), F.col("gj").cast("string")) != F.col("region_id")).cast("long")).alias("region_parse_mismatch"),
        F.sum((F.col("_raw_hour") != F.col("hour")).cast("long")).alias("hour_vs_raw_mismatch"),
        F.sum(F.col("_raw_hour").isNull().cast("long")).alias("raw_hour_unparsed"),
        F.sum((F.col("split") == "train").cast("long")).alias("train"),
        F.sum((F.col("split") == "test").cast("long")).alias("test"),
        F.sum((F.col("train_subset") == "fit").cast("long")).alias("fit"),
        F.sum((F.col("train_subset") == "validation").cast("long")).alias("validation"),
        F.sum((F.col("val_half") == "A").cast("long")).alias("val_A"),
        F.sum((F.col("val_half") == "B").cast("long")).alias("val_B"),
    ).collect()[0].asDict()
    # P0-style float HALF_UP agreement (informational: region_id is built from raw strings with Decimal)
    hu = lambda c: (F.signum(c) * F.floor(F.abs(c) * 1000 + 0.5)).cast("int")
    chk["float_halfup_disagree"] = d.where((hu(F.col("pickup_latitude")) != F.col("gi")) | (hu(F.col("pickup_longitude")) != F.col("gj"))).count()
    chk["hour_histogram"] = [r["count"] for r in d.groupBy("hour").count().orderBy("hour").collect()]
    chk["hour_mismatch_examples"] = [r.asDict() for r in d.where(F.col("_raw_hour") != F.col("hour"))
                                     .select("pickup_datetime_raw", F.col("pickup_datetime").cast("string").alias("ts"), "hour").limit(5).collect()]
    (d.drop("_raw_hour", "pickup_datetime_raw", "pickup_month")
       .repartition(16).write.mode("overwrite").parquet(f"{out}/pickup_month={m}"))
    d.unpersist()
    chk["seconds"] = round(time.time() - tm, 1)
    res["months"][m] = chk
    print(m, json.dumps({k: v for k, v in chk.items() if k != "hour_mismatch_examples"}), flush=True)

tot = {k: sum(res["months"][m][k] for m in MONTHS) for k in
       ["rows", "missing_timestamp", "region_parse_mismatch", "hour_vs_raw_mismatch", "raw_hour_unparsed",
        "train", "test", "fit", "validation", "val_A", "val_B", "float_halfup_disagree"]}
res["totals"] = tot
res["acceptance"] = {
    "rows_equal_task10_92982150": tot["rows"] == 92982150,
    "train_74385047_test_18597103": tot["train"] == 74385047 and tot["test"] == 18597103,
    "fit_59514545_validation_14870502": tot["fit"] == 59514545 and tot["validation"] == 14870502,
    "missing_timestamp_0": tot["missing_timestamp"] == 0,
    "region_id_equals_gi_gj": tot["region_parse_mismatch"] == 0,
}
res["elapsed_s"] = round(time.time() - t0, 1)
json.dump(res, open(checks_json, "w"), indent=1, default=str)
print("B2_ACCEPTANCE", json.dumps(res["acceptance"]), "elapsed", res["elapsed_s"], flush=True)
spark.stop()
