"""Étape 3 : vérification INDÉPENDANTE (autre moteur : DuckDB, autre code).
V1 : intégrité des fichiers bruts (SHA-256 recalculé vs metadata.json écrit à l'ingestion)
V2 : recalcul des heures > 30 °C depuis le CSV brut, comparé au Parquet produit par Spark."""
import os, json, hashlib, datetime, duckdb
from config import RAW, PROCESSED, ENDPOINT, BUCKET, THRESHOLD_C, s3fs_client

print(f"=== {datetime.datetime.now():%Y-%m-%d %H:%M:%S} | namespace: {os.environ.get('KUBERNETES_NAMESPACE','?')} "
      f"| bucket: {BUCKET} | DuckDB {duckdb.__version__} ===")

fs = s3fs_client()
ok_hash = True
for p in sorted(fs.glob(f"{RAW}/*.csv")):
    meta = json.loads(fs.cat(p.replace(".csv", ".metadata.json")))
    h = hashlib.sha256(fs.cat(p)).hexdigest()
    ok_hash &= (h == meta["sha256"])
    print(f"V1 sha256 {p.split('/')[-1]:15s} {h[:16]}...  {'PASS' if h == meta['sha256'] else 'FAIL'}")

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""CREATE SECRET s3 (TYPE S3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
    SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN","")}',
    ENDPOINT '{ENDPOINT}', URL_STYLE 'path', REGION 'us-east-1')""")

# Méthode volontairement différente de Spark : au passage d'année on est en hiver (Paris = UTC+1)
duck = con.execute(f"""
WITH t AS (
  SELECT DISTINCT city, time_utc, temperature_2m,
         year(CAST(time_utc AS TIMESTAMP) + INTERVAL 1 HOUR) AS year
  FROM read_csv('s3://{RAW}/*.csv', header=true)
  WHERE temperature_2m IS NOT NULL AND temperature_2m BETWEEN -40 AND 50
)
SELECT city, year, SUM(CASE WHEN temperature_2m > {THRESHOLD_C} THEN 1 ELSE 0 END) AS hours_above_30C
FROM t WHERE year IN (2024, 2025)
GROUP BY ALL ORDER BY year, hours_above_30C DESC""").df()

spark_res = con.execute(f"""SELECT city, year::INT AS year, hours_above_30C
    FROM read_parquet('s3://{PROCESSED}/hot_hours/*/*.parquet', hive_partitioning=true)""").df()

m = duck.merge(spark_res, on=["city", "year"], suffixes=("_duckdb", "_spark"))
m["statut"] = (m["hours_above_30C_duckdb"] == m["hours_above_30C_spark"]).map({True: "PASS", False: "FAIL"})
print("\nV2 recalcul DuckDB (CSV brut) vs Spark (Parquet) :")
print(m.to_string(index=False))
ok = ok_hash and (m["statut"] == "PASS").all() and len(m) == 10
print(f"\nVÉRIFICATION : {(m['statut']=='PASS').sum()}/{len(m)} résultats identiques, SHA-256 {'OK' if ok_hash else 'KO'}"
      f" -> {'OK' if ok else 'ÉCART À ANALYSER'}")
