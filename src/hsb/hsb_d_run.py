"""D — benchmark runner (Colab kernel; BOOTSTRAP in globals). Protocol v1.1 §11: High-RAM VM, 3 reps/point, median + IQR,
warm-up excluded. Results appended to reports/hsb/d_benchmarks.json after every section.
Use: exec(open(f"{R}/src/hsb/hsb_d_run.py").read(), globals()); run_sections([...])"""
import json, time, os, glob, subprocess, statistics, threading, random, shutil, sys
from pathlib import Path
R = "/content/drive/MyDrive/taxi-bigdata"; REP = f"{R}/reports/hsb"; S = f"{R}/src/hsb"
HB = "/taxi-bigdata/bench"; OUT = f"{REP}/d_benchmarks.json"
RES = json.load(open(OUT)) if os.path.exists(OUT) else {"protocol": "docs/hsb_protocol.md v1.1 §11", "sections": {}}
def save(): json.dump(RES, open(OUT, "w"), indent=1, default=str)
def q(v):
    v = sorted(v); n = len(v)
    return {"runs": v, "median": statistics.median(v), "iqr": (v[int(0.75 * (n - 1) + 0.5)] - v[int(0.25 * (n - 1))]) if n > 1 else 0.0}
def sh(*cmd, check=True, timeout=7200):
    # run_cluster_command has a 120 s default timeout and only knows $HADOOP_HOME/bin; long MR / spark-submit need more
    ns = BOOTSTRAP.ns; prog = cmd[0]
    exe = (shutil.which("spark-submit") or "/usr/local/bin/spark-submit") if prog == "spark-submit" else str(ns["DH_HOME"] / "bin" / prog)
    env = dict(ns["MASTER_ENV"])
    if prog == "spark-submit":   # pip pyspark needs Java >= 17; cluster daemons run on 11
        env["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"; env["PATH"] = env["JAVA_HOME"] + "/bin:" + env.get("PATH", "")
    r = subprocess.run([exe, *map(str, cmd[1:])], env=env, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"Command failed: {cmd[:3]}\n{r.stdout[-2000:]}\n{r.stderr[-3000:]}")
    return r
def submit(script, args, name):
    t = time.time(); r, m = BOOTSTRAP.submit(f"{S}/{script}", args=args, hive=True, name=name, timeout=7200)
    return time.time() - t, r
def jload(p): return json.load(open(p))
STREAM_JAR = (sorted(glob.glob("/opt/hadoop*/share/hadoop/tools/lib/hadoop-streaming-*.jar")) or sorted(glob.glob("/opt/**/hadoop-streaming-*.jar", recursive=True)) or [None])[0]  # never walk / (Drive FUSE)

def sec_prepare():
    w, _ = submit("hsb_d_prepare.py", ["/taxi-bigdata/features/hsb_v1", HB, f"{REP}/d0_prepare.json"], "hsb_d_prepare")
    RES["sections"]["prepare"] = {"wall_s": w, **jload(f"{REP}/d0_prepare.json")}
    for src, dst in ((f"{HB}/stream_src", "/content/hsb_local/stream_src"), ("/taxi-bigdata/models/hsb/hsb_counts", "/content/hsb_local/hsb_counts")):
        if os.path.exists(dst): shutil.rmtree(dst)
        os.makedirs(os.path.dirname(dst), exist_ok=True); sh("hdfs", "dfs", "-get", src, dst)

def mr_once(p, tag):
    out = f"{HB}/mr_out_p{p}"; sh("hdfs", "dfs", "-rm", "-r", "-f", out)
    t = time.time()
    sh("hadoop", "jar", STREAM_JAR, "-D", "mapreduce.job.reduces=6", "-files", f"{S}/hsb_d_mr_mapper.py,{S}/hsb_d_mr_reducer.py",
       "-mapper", "python3 hsb_d_mr_mapper.py", "-combiner", "python3 hsb_d_mr_reducer.py", "-reducer", "python3 hsb_d_mr_reducer.py",
       "-input", f"{HB}/csv_p{p}", "-output", out)
    return time.time() - t

def spark_once(inp, fmt, p, tag):
    rep = f"{REP}/d_spark_{tag}.json"
    w, _ = submit("hsb_d_spark_count.py", [inp, fmt, f"{HB}/sp_out_{tag}", rep], f"hsb_d_spark_{tag}")
    return w, jload(rep)

def sec_mr_vs_spark(reps=3, fracs=(25, 50, 75, 100), mr_reps=1):  # mr_reps<reps: deviation D7 (MR 25 % = 350 s)
    sec = RES["sections"].setdefault("mr_vs_spark", {"stream_jar": STREAM_JAR})
    for p in fracs:
        spark_once(f"{HB}/csv_p{p}", "csv", p, f"warm_{p}")            # warm-up, excluded
        sw, sj, mw = [], [], []
        for i in range(reps):
            w, j = spark_once(f"{HB}/csv_p{p}", "csv", p, f"p{p}_r{i}"); sw.append(w); sj.append(j["job_seconds"])
            if i < mr_reps: mw.append(mr_once(p, f"p{p}_r{i}"))
            sec[f"p{p}"] = {"spark_submit_wall_s": q(sw), "spark_job_s": q(sj), "mr_wall_s": q(mw), "spark_out_lines": j["out_lines"],
                            "spark_checksum": j["checksum"]}
            save()
    # equivalence MR == Spark at 100 % (same text format)
    for p in fracs:
        submit("hsb_d_spark_count.py", [f"{HB}/mr_out_p{p}", "checksum", "-", f"{REP}/d_mr_checksum_p{p}.json"], f"hsb_d_mr_chk_{p}")
        m = jload(f"{REP}/d_mr_checksum_p{p}.json")
        sec[f"p{p}"]["mr_out_lines"] = m["out_lines"]; sec[f"p{p}"]["mr_equals_spark"] = (m["checksum"] == sec[f"p{p}"]["spark_checksum"])
    save()

def sec_data_scaling(reps=3):
    sec = RES["sections"].setdefault("data_scaling", {})
    spark_once(f"{HB}/pq_m1", "parquet", 0, "warm_m")
    for i in range(1, 7):
        v = []
        for r in range(reps):
            w, j = spark_once(f"{HB}/pq_m{i}", "parquet", 0, f"m{i}_r{r}"); v.append(j["job_seconds"])
        sec[f"months_{i}"] = {"rows": RES["sections"]["prepare"]["rows"][f"m{i}"], "spark_job_s": q(v)}
        save()

def sec_core_scaling(reps=3):
    sec = RES["sections"].setdefault("core_scaling", {})
    local = "/content/hsb_local/bench_pq_p100"
    if not os.path.exists(local): sh("hdfs", "dfs", "-get", f"{HB}/pq_p100", local)
    for n in (1, 2, 4, 8):
        v = []
        for r in range(reps + 1):
            rep = f"/content/hsb_local/d_core_{n}_{r}.json"
            sh("spark-submit", "--master", f"local[{n}]", "--driver-memory", "16g", f"{S}/hsb_d_spark_count.py",
               f"file://{local}", "parquet", f"file:///content/hsb_local/core_out_{n}", rep)
            if r > 0: v.append(jload(rep)["job_seconds"])          # r = 0 is warm-up
        sec[f"cores_{n}"] = {"spark_job_s": q(v)}
        save()
    # COST baseline: single-threaded NumPy implementation of the same job
    import numpy as np, pyarrow.dataset as ds
    t = ds.dataset(local, format="parquet").to_table().to_pandas()
    gi, gj, lab = t.gi.to_numpy(np.int64), t.gj.to_numpy(np.int64), t.label.to_numpy(np.int64)
    v = []
    for r in range(reps):
        t0 = time.time(); outn = 0
        for k in range(7):
            key = (((gi >> k) + 100000) * 1000000 + ((gj >> k) + 200000)) * 4 + lab
            u, c = np.unique(key, return_counts=True); outn += len(u)
        v.append(time.time() - t0)
    sec["numpy_single_thread"] = {"seconds": q(v), "rows": int(len(t)), "out_keys": int(outn)}
    save()

def sec_latency(n=10000, threads=8):
    sec = RES["sections"].setdefault("latency", {})
    import urllib.request, numpy as np, pyarrow.dataset as ds
    sys.path.insert(0, S); import hsb_core as hc
    port = 8765
    pr = subprocess.Popen([sys.executable, f"{S}/hsb_d_serve.py", "/content/hsb_local/hsb_counts", "t2", str(port)],
                          stdout=subprocess.PIPE, text=True)
    t0 = time.time(); line = pr.stdout.readline(); sec["server_start_s"] = time.time() - t0; sec["server_ready_line"] = line.strip()
    pts = ds.dataset(f"/content/hsb_local/stream_src", format="parquet", partitioning="hive").to_table(columns=["gi", "gj"]).to_pandas()
    rnd = random.Random(2026); idx = [rnd.randrange(len(pts)) for _ in range(n)]
    Q = [(pts.gi.iat[i] / 1000, pts.gj.iat[i] / 1000) for i in idx]
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def call(lat, lon):
        s = time.perf_counter(); op.open(f"http://127.0.0.1:{port}/predict?lat={lat}&lon={lon}", timeout=10).read(); return (time.perf_counter() - s) * 1000
    cold = call(*Q[0]); lat_ms = [call(a, b) for a, b in Q[1:]]
    pc = lambda v, x: float(np.percentile(v, x))
    sec["single_query_ms"] = {"cold_first_ms": cold, "n": len(lat_ms), "p50": pc(lat_ms, 50), "p95": pc(lat_ms, 95), "p99": pc(lat_ms, 99), "mean": float(np.mean(lat_ms))}
    res = []; lock = threading.Lock()
    def worker(chunk):
        v = [call(a, b) for a, b in chunk]
        with lock: res.extend(v)
    t0 = time.time(); th = [threading.Thread(target=worker, args=(Q[i::threads],)) for i in range(threads)]
    [x.start() for x in th]; [x.join() for x in th]; el = time.time() - t0
    sec["concurrent"] = {"threads": threads, "requests": len(res), "throughput_rps": len(res) / el, "p50": pc(res, 50), "p95": pc(res, 95), "p99": pc(res, 99)}
    pr.terminate()
    # batch scoring throughput (NumPy core, all September-fit pickups, counts t2)
    cube = ds.dataset("/content/hsb_local/hsb_counts", format="parquet", partitioning="hive").to_table(filter=ds.field("source") == "t2").to_pandas()
    cube["scheme"] = cube["scheme"].astype(str)
    allp = ds.dataset(f"/content/hsb_local/stream_src", format="parquet", partitioning="hive").to_table(columns=["gi", "gj"]).to_pandas()
    v = []
    for r in range(3):
        hc.clear_cache(); t0 = time.time(); P = hc.hsb_probs(cube, allp.gi.values, allp.gj.values, 8.0, 6); v.append(time.time() - t0)
    sec["batch_numpy"] = {"pickups": int(len(allp)), "seconds": q(v), "pickups_per_s": len(allp) / statistics.median(v)}
    save()

def sec_streaming(n_files=24, interval=5.0):
    sec = RES["sections"].setdefault("streaming", {})
    ind, out, ck = f"{HB}/stream_in", f"{HB}/stream_out", f"{HB}/stream_ckpt"
    for d in (ind, out, ck): sh("hdfs", "dfs", "-rm", "-r", "-f", d)
    sh("hdfs", "dfs", "-mkdir", "-p", ind, f"{HB}/stream_stage")
    files = sorted(glob.glob("/content/hsb_local/stream_src/part=*/*.parquet"))[:n_files]
    for i, f in enumerate(files): sh("hdfs", "dfs", "-put", "-f", f, f"{HB}/stream_stage/f{i:02d}.parquet")
    rep = f"{REP}/d_stream_raw.json"; box = {}
    th = threading.Thread(target=lambda: box.update(r=submit("hsb_d_stream.py", [ind, out, ck, str(n_files), "900", rep], "hsb_d_stream")))
    th.start(); time.sleep(40)                                          # let the query start
    arr = {}
    for i in range(len(files)):
        sh("hdfs", "dfs", "-mv", f"{HB}/stream_stage/f{i:02d}.parquet", f"{ind}/f{i:02d}.parquet"); arr[f"f{i:02d}.parquet"] = time.time()
        time.sleep(interval)
    th.join()
    raw = jload(rep); fr = []
    for b in raw["batches"]:
        for f in b["files"]:
            nm = f.rsplit("/", 1)[-1]
            if nm in arr: fr.append(b["commit"] - arr[nm])
    rows = sum(b["rows"] for b in raw["batches"]); proc = sum(b["commit"] - b["start"] for b in raw["batches"])
    sec.update({"files": raw["files_done"], "rows": rows, "freshness_s": q(fr) if fr else None,
                "freshness_p95_s": sorted(fr)[int(0.95 * (len(fr) - 1))] if fr else None,
                "processing_rows_per_s": rows / proc if proc else None, "interval_s": interval,
                "equivalent_to_batch": raw["cube_checksum"] == raw["batch_reference_checksum"],
                "cube_row_sum": raw["cube_row_sum"]})
    save()

def run_sections(names):
    for nm in names:
        t = time.time()
        try:
            globals()[f"sec_{nm}"](); RES["sections"].setdefault(nm, {})["section_wall_s"] = time.time() - t; status = "OK"
        except Exception as e:
            RES["sections"].setdefault(nm, {})["error"] = repr(e)[:500]; status = f"ERROR {e!r}"[:300]
        save(); print("D_SECTION", nm, status, round(time.time() - t, 1), flush=True)
