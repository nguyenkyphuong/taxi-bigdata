"""B4 implementation check (protocol §9.2): HSB inference in Spark SQL (joins level K..0) for a count source,
scored on validation of one month. Writes per-cell probabilities for comparison with the NumPy core.
argv: hsb_v1 hsb_counts source month alpha K out_cells_parquet out_json"""
import sys, json, time
from pyspark.sql import SparkSession, functions as F
hsb, cubep, source, month, alpha, K, out_cells, out_json = sys.argv[1:9]
alpha = float(alpha); K = int(K)
spark = SparkSession.builder.enableHiveSupport().getOrCreate()
t0 = time.time()
cube = spark.read.parquet(cubep).where((F.col("source") == source) & (F.col("scheme") == "none"))
val = spark.read.parquet(hsb).where((F.col("pickup_month") == month) & (F.col("split") == "train") & (F.col("train_subset") == "validation"))
q = val.select("gi", "gj").distinct()
top = cube.where(F.col("level") == K).agg(F.sum("n0").alias("g0"), F.sum("n1").alias("g1"), F.sum("n2").alias("g2"))
g = top.select(((F.col("g0") + 1) / (F.col("g0") + F.col("g1") + F.col("g2") + 3)).alias("p0"),
               ((F.col("g1") + 1) / (F.col("g0") + F.col("g1") + F.col("g2") + 3)).alias("p1"),
               ((F.col("g2") + 1) / (F.col("g0") + F.col("g1") + F.col("g2") + 3)).alias("p2"))
P = q.crossJoin(F.broadcast(g))
for k in range(K, -1, -1):
    ck = cube.where(F.col("level") == k).select(F.col("a").alias(f"a{k}"), F.col("b").alias(f"b{k}"), F.col("n0").alias("c0"), F.col("n1").alias("c1"), F.col("n2").alias("c2"))
    P = (P.withColumn(f"a{k}", F.shiftright("gi", k)).withColumn(f"b{k}", F.shiftright("gj", k))
          .join(ck, [f"a{k}", f"b{k}"], "left").na.fill(0, ["c0", "c1", "c2"])
          .withColumn("_n", F.col("c0") + F.col("c1") + F.col("c2")))
    P = P.select("gi", "gj", *[((F.col(f"c{c}") + alpha * F.col(f"p{c}")) / (F.col("_n") + alpha)).alias(f"p{c}") for c in range(3)])
mx = F.greatest("p0", "p1", "p2")
P = P.withColumn("pred", F.when(((F.col("p0") == mx).cast("int") + (F.col("p1") == mx).cast("int") + (F.col("p2") == mx).cast("int")) > 1, -2)
                         .when(F.col("p0") == mx, 0).when(F.col("p1") == mx, 1).otherwise(2))
P.write.mode("overwrite").parquet(out_cells)
P = spark.read.parquet(out_cells)
r = (val.join(P, ["gi", "gj"]).groupBy("gi", "gj").agg(F.avg((F.col("pred") == F.col("label")).cast("double")).alias("acc"))
       .agg(F.avg("acc").alias("mra"), F.count("*").alias("regions")).collect()[0])
res = {"source": source, "month": month, "alpha": alpha, "K": K, "scope": "full validation (val-A + val-B)",
       "spark_mra_pct": 100 * r["mra"], "regions": r["regions"], "seconds": round(time.time() - t0, 1)}
json.dump(res, open(out_json, "w"), indent=1); print("SPARK_INFER", json.dumps(res), flush=True)
spark.stop()
