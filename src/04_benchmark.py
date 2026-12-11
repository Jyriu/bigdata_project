"""Étape 4 : comparaison mesurée pandas / DuckDB / Spark (local) sur la même agrégation
(heures > 30 °C par ville), données réelles (x1) puis répliquées x10 et x100.
Chaque mesure tourne dans un sous-processus : médiane de 3 exécutions + pic mémoire (RSS)."""
import os, sys, glob, time, json, datetime, statistics, subprocess, resource

WORK = "/tmp/bench"
SCALES = [int(x) for x in os.environ.get("SCALES", "1,10,100").split(",")]
PANDAS_MAX_SCALE = int(os.environ.get("PANDAS_MAX_SCALE", "10"))  # pandas charge tout en RAM

def run_one(engine, path):
    pattern = f"{path}/*.csv"
    if engine == "pandas":
        import pandas as pd
        def f():
            d = pd.concat(pd.read_csv(p) for p in glob.glob(pattern))
            return (d.temperature_2m > 30).groupby(d.city).sum()
    elif engine == "duckdb":
        import duckdb
        def f():
            return duckdb.sql(f"SELECT city, SUM((temperature_2m > 30)::INT) FROM read_csv('{pattern}') GROUP BY city").fetchall()
    else:
        from pyspark.sql import SparkSession, functions as F
        spark = SparkSession.builder.master("local[*]").appName("bench").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        def f():
            return (spark.read.option("header", True).option("inferSchema", True).csv(f"file://{pattern}")
                    .groupBy("city").agg(F.sum((F.col("temperature_2m") > 30).cast("int"))).collect())
    ts = []
    for _ in range(3):
        t = time.perf_counter(); f(); ts.append(time.perf_counter() - t)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(json.dumps({"s": statistics.median(ts), "rss_mb": rss}))

if len(sys.argv) == 3:
    run_one(sys.argv[1], sys.argv[2]); sys.exit()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import RAW, PROCESSED, BUCKET, s3fs_client
print(f"=== {datetime.datetime.now():%Y-%m-%d %H:%M:%S} | namespace: {os.environ.get('KUBERNETES_NAMESPACE','?')} "
      f"| bucket: {BUCKET} | CPU: {os.cpu_count()} ===")
try:
    print("Limite mémoire du pod :", open("/sys/fs/cgroup/memory.max").read().strip())
except Exception:
    pass

fs = s3fs_client()
os.makedirs(f"{WORK}/x1", exist_ok=True)
for f in fs.glob(f"{RAW}/*.csv"):
    fs.get(f, f"{WORK}/x1/{os.path.basename(f)}")
for k in SCALES:
    if k == 1:
        continue
    d = f"{WORK}/x{k}"; os.makedirs(d, exist_ok=True)
    for src in glob.glob(f"{WORK}/x1/*.csv"):
        lines = open(src).read().splitlines(True)
        with open(f"{d}/{os.path.basename(src)}", "w") as out:
            out.write(lines[0])
            for _ in range(k):
                out.writelines(lines[1:])

rows = []
for k in SCALES:
    size = sum(os.path.getsize(p) for p in glob.glob(f"{WORK}/x{k}/*.csv")) / 1e6
    for engine in ("pandas", "duckdb", "spark"):
        if engine == "pandas" and k > PANDAS_MAX_SCALE:
            print(f"  x{k:<4} {size:7.1f} Mo  {engine:7s} non lancé (chargement intégral en RAM, risque OOM du pod)")
            rows.append({"scale": k, "size_mb": round(size, 1), "engine": engine, "seconds": None, "peak_rss_mb": None})
            continue
        r = subprocess.run([sys.executable, os.path.abspath(__file__), engine, f"{WORK}/x{k}"], capture_output=True, text=True)
        try:
            res = json.loads([l for l in r.stdout.strip().splitlines() if l.startswith("{")][-1])
            line = f"{res['s']:6.2f} s  /  {res['rss_mb']:6.0f} Mo RAM"
        except Exception:
            res, line = {"s": None, "rss_mb": None}, "échec : " + (r.stderr.strip().splitlines() or ["?"])[-1][:80]
        rows.append({"scale": k, "size_mb": round(size, 1), "engine": engine, "seconds": res["s"], "peak_rss_mb": res["rss_mb"]})
        print(f"  x{k:<4} {size:7.1f} Mo  {engine:7s} {line}", flush=True)

import pandas as pd
out = pd.DataFrame(rows)
with fs.open(f"{PROCESSED}/benchmarks/benchmarks.csv", "w") as f:
    out.to_csv(f, index=False)
print(f"\n[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] -> s3://{PROCESSED}/benchmarks/benchmarks.csv")
