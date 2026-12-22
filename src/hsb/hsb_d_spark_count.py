"""D1/D2 Spark version of the same HSB count job (scheme none, levels 0..6).
argv: input fmt(csv|parquet) output report_json [master-label]. Output text 'k,a,b,label\tcount' identical to the MR job."""
import sys, json, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
inp, fmt, out, report = sys.argv[1:5]
spark = SparkSession.builder.getOrCreate()
t0 = time.time()
if fmt == "checksum":   # checksum of an existing text output (e.g. the MapReduce result), same formula as below
    chk = spark.read.text(inp).select(F.sum(F.xxhash64("value").cast("decimal(38,0)")).alias("s"), F.count("*").alias("n")).first()
    Path(report).write_text(json.dumps({"input": inp, "out_lines": int(chk["n"]), "checksum": str(chk["s"])})); spark.stop(); sys.exit(0)
d = (spark.read.csv(inp, schema="gi int, gj int, label int") if fmt == "csv" else spark.read.parquet(inp))
lv = F.explode(F.array(*[F.struct(F.lit(k).alias("k"), F.shiftright("gi", k).alias("a"), F.shiftright("gj", k).alias("b")) for k in range(7)]))
c = d.select(lv.alias("L"), "label").groupBy("L.k", "L.a", "L.b", "label").count()
c.select(F.concat_ws("\t", F.concat_ws(",", "k", "a", "b", "label"), F.col("count").cast("string"))).write.mode("overwrite").text(out)
el = time.time() - t0
chk = spark.read.text(out).select(F.sum(F.xxhash64("value").cast("decimal(38,0)")).alias("s"), F.count("*").alias("n")).first()
res = {"input": inp, "fmt": fmt, "job_seconds": round(el, 3), "out_lines": int(chk["n"]), "checksum": str(chk["s"]),
       "master": spark.sparkContext.master, "default_parallelism": spark.sparkContext.defaultParallelism}
Path(report).write_text(json.dumps(res)); print("D_SPARK_COUNT", json.dumps(res), flush=True)
spark.stop()
