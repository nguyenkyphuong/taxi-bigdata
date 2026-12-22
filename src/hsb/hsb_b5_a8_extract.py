"""A8 input extract (Spark): train split only (test never read). Columns for the LightGBM comparator.
fold = pmod(xxhash64(duplicate_group_id), 5) for out-of-fold count features (grouped by duplicate group)."""
import sys
from pyspark.sql import SparkSession, functions as F
hsb, out = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
v = spark.read.parquet(hsb).where(F.col("split") == "train")
(v.select("pickup_month", "gi", "gj",
          F.round("pickup_latitude", 4).cast("float").alias("lat4"), F.round("pickup_longitude", 4).cast("float").alias("lon4"),
          "hour", "dow", F.col("label").cast("tinyint").alias("label"), "train_subset", "val_half",
          F.pmod(F.xxhash64("duplicate_group_id"), F.lit(5)).cast("tinyint").alias("fold"))
   .repartition("pickup_month").write.mode("overwrite").partitionBy("pickup_month").parquet(out))
print("A8_EXTRACT_DONE", spark.read.parquet(out).count(), flush=True)
spark.stop()
