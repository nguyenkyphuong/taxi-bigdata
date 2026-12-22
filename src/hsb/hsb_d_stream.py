"""D4 — Structured Streaming incremental update of the HSB count cube (Spark on YARN).
A feeder copies September-fit replay files into in_dir; each micro-batch (1 file) is aggregated to levels 0..6 and the
running cube is updated (stateful count, outputMode update). Records per batch: rows, processing seconds, commit time.
Freshness = batch commit time - file arrival time (arrival times written by the feeder).
argv: in_dir out_dir checkpoint n_files timeout_s report_json"""
import sys, json, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
in_dir, out, ckpt, n_files, timeout, report = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), float(sys.argv[5]), sys.argv[6]
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "8")
src = (spark.readStream.schema("gi int, gj int, label int").option("maxFilesPerTrigger", 1).parquet(in_dir)
       .withColumn("file", F.input_file_name()))
lv = F.explode(F.array(*[F.struct(F.lit(k).alias("k"), F.shiftright("gi", k).alias("a"), F.shiftright("gj", k).alias("b")) for k in range(7)]))
batches = []
def sink(df, bid):
    t = time.time()
    files = [r["file"] for r in df.select("file").distinct().collect()]
    n = df.count()
    agg = df.select(lv.alias("L"), "label").groupBy("L.k", "L.a", "L.b", "label").count()
    agg.write.mode("append").parquet(f"{out}/deltas")
    batches.append({"batch": bid, "rows": n, "files": files, "start": t, "commit": time.time()})
q = src.writeStream.foreachBatch(sink).option("checkpointLocation", ckpt).trigger(processingTime="2 seconds").start()
t0 = time.time()
while sum(len(b["files"]) for b in batches) < n_files and time.time() - t0 < timeout:
    time.sleep(1)
q.stop()
cube = spark.read.parquet(f"{out}/deltas").groupBy("k", "a", "b", "label").agg(F.sum("count").alias("n"))
chk = cube.select(F.sum(F.xxhash64("k", "a", "b", "label", "n").cast("decimal(38,0)")).alias("s"), F.sum("n").alias("rows")).first()
ref = (spark.read.parquet(in_dir).select(lv.alias("L"), "label").groupBy("L.k", "L.a", "L.b", "label").agg(F.count("*").alias("n"))
       .select(F.sum(F.xxhash64("k", "a", "b", "label", "n").cast("decimal(38,0)")).alias("s")).first())
res = {"batch_reference_checksum": str(ref["s"]), "batches": batches, "files_done": sum(len(b["files"]) for b in batches), "cube_checksum": str(chk["s"]), "cube_row_sum": int(chk["rows"] or 0),
       "wall_s": round(time.time() - t0, 1)}
Path(report).write_text(json.dumps(res)); print("D_STREAM", res["files_done"], res["wall_s"], flush=True)
spark.stop()
