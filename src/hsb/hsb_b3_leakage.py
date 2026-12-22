"""B3 leakage checks (protocol §9.1). Uses only ids and split columns (no labels of test rows are read)."""
import sys, json
from pyspark.sql import SparkSession, functions as F
hsb, checks_json = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
v = spark.read.parquet(hsb).select("pickup_month", "split", "train_subset", "record_id", "duplicate_group_id").cache()
role = F.concat_ws("/", "split", F.coalesce("train_subset", F.lit("-")))
res = {"task": "B3_leakage"}
res["rows"] = v.count()
res["record_id_duplicated_anywhere"] = v.groupBy("record_id").count().where("count>1").count()   # 0 => all count/score pairs disjoint by record_id
g = v.groupBy("pickup_month", "duplicate_group_id").agg(F.countDistinct("split").alias("ns"), F.countDistinct(role).alias("nr"))
res["dgid_same_month_across_train_test"] = g.where("ns>1").count()         # T1
res["dgid_same_month_across_fit_validation_or_test"] = g.where("nr>1").count()  # Dev (+T1)
gm = v.where("split='train'").groupBy("duplicate_group_id").agg(F.collect_set("pickup_month").alias("ms"))
res["dgid_train_spanning_months"] = gm.where(F.size("ms") > 1).count()
res["dgid_shared_train_04_08_vs_train_09"] = gm.where(F.array_contains("ms", "2014-09") & (F.size("ms") > 1)).count()  # T2 (report)
res["acceptance"] = {"record_id_disjoint_all_pairs": res["record_id_duplicated_anywhere"] == 0,
                     "dgid_disjoint_T1": res["dgid_same_month_across_train_test"] == 0,
                     "dgid_disjoint_Dev": res["dgid_same_month_across_fit_validation_or_test"] == 0}
json.dump(res, open(checks_json, "w"), indent=1)
print("LEAKAGE", json.dumps(res), flush=True)
spark.stop()
