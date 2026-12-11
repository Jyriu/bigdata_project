"""Étape 2 (Spark) : nettoyage + contrôles qualité + agrégation.
Sortie : s3://$BUCKET/bigdata_project/processed/hot_hours/ (Parquet) + quality_report/ (CSV)."""
import os, time, datetime
from pyspark.sql import SparkSession, functions as F, Window
from config import RAW, PROCESSED, ENDPOINT, BUCKET, THRESHOLD_C

b = (SparkSession.builder.appName("bigdata_project_meteo").master(os.environ.get("SPARK_MASTER", "local[*]"))
     .config("spark.sql.session.timeZone", "UTC")
     .config("spark.executor.instances", os.environ.get("SPARK_EXECUTORS", "1"))
     .config("spark.executor.cores", "1")
     .config("spark.executor.memory", "1g")
     .config("spark.kubernetes.executor.request.cores", "500m")
     .config("spark.kubernetes.executor.limit.cores", "1")
     .config("spark.hadoop.fs.s3a.endpoint", f"https://{ENDPOINT}")
     .config("spark.hadoop.fs.s3a.path.style.access", "true")
     .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
     .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"]))
if os.environ.get("AWS_SESSION_TOKEN"):
    b = (b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
          .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                  "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"))
spark = b.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
print(f"=== {datetime.datetime.now():%Y-%m-%d %H:%M:%S} | namespace: {os.environ.get('KUBERNETES_NAMESPACE','?')} "
      f"| bucket: {BUCKET} | Spark {spark.version} ===")

raw = spark.read.option("header", True).csv(f"s3a://{RAW}/*.csv")
n_raw = raw.count()
df = (raw.withColumn("ts_utc", F.to_timestamp("time_utc", "yyyy-MM-dd'T'HH:mm"))
         .withColumn("temperature_2m", F.col("temperature_2m").cast("double"))
         .withColumn("precipitation", F.col("precipitation").cast("double"))
         .withColumn("wind_speed_10m", F.col("wind_speed_10m").cast("double")))

# --- Contrôles qualité (comptés sur les données réelles) ---
q = {"lignes_brutes": n_raw}
q["timestamp_illisible"] = df.filter(F.col("ts_utc").isNull()).count()
q["temperature_nulle"] = df.filter(F.col("temperature_2m").isNull()).count()
q["precipitation_nulle"] = df.filter(F.col("precipitation").isNull()).count()
q["vent_nul"] = df.filter(F.col("wind_speed_10m").isNull()).count()
q["temperature_hors_plage(-40,50)"] = df.filter((F.col("temperature_2m") < -40) | (F.col("temperature_2m") > 50)).count()
q["precipitation_negative"] = df.filter(F.col("precipitation") < 0).count()
q["doublons_ville_heure"] = n_raw - df.dropDuplicates(["city", "ts_utc"]).count()
w = Window.partitionBy("city").orderBy("ts_utc")
gaps = df.withColumn("dt_h", (F.col("ts_utc").cast("long") - F.lag("ts_utc").over(w).cast("long")) / 3600)
q["trous_serie_horaire"] = gaps.filter(F.col("dt_h") > 1).count()
df = df.withColumn("ts_paris", F.from_utc_timestamp("ts_utc", "Europe/Paris"))
q["heures_changeant_annee_UTC_vers_Paris"] = df.filter(F.year("ts_utc") != F.year("ts_paris")).count()

# --- Nettoyage ---
clean = (df.dropDuplicates(["city", "ts_utc"])
           .filter(F.col("ts_utc").isNotNull() & F.col("temperature_2m").isNotNull())
           .filter(F.col("temperature_2m").between(-40, 50))
           .withColumn("year", F.year("ts_paris"))
           .filter(F.col("year").isin(2024, 2025)))
q["lignes_apres_nettoyage"] = clean.count()

# --- Résultat : heures > 30 °C par ville et par année (heure de Paris) ---
result = (clean.groupBy("city", "year")
          .agg(F.sum((F.col("temperature_2m") > THRESHOLD_C).cast("int")).alias("hours_above_30C"),
               F.round(F.max("temperature_2m"), 1).alias("t_max"),
               F.round(F.avg("temperature_2m"), 2).alias("t_mean"),
               F.count("*").alias("n_hours"))
          .orderBy("year", F.desc("hours_above_30C")))
result.write.mode("overwrite").partitionBy("year").parquet(f"s3a://{PROCESSED}/hot_hours/")
spark.createDataFrame(list(q.items()), ["controle", "nb_lignes"]).coalesce(1) \
     .write.mode("overwrite").option("header", True).csv(f"s3a://{PROCESSED}/quality_report/")

print("\n=== CONTRÔLES QUALITÉ ===")
for k, v in q.items():
    print(f"{k:42s} {v}")
print("\n=== RÉSULTAT : heures > 30 °C ===")
result.show(truncate=False)
print(f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] Terminé en {time.time()-t0:.1f} s -> s3a://{PROCESSED}/")
spark.stop()
