"""
etl_spark.py
Wczytuje surowe JSON-y PSE + PVGIS z HDFS, robi resampling 15min→1h,
joinuje po (month, day, hour) i zapisuje wynik do HDFS jako Parquet.

Uruchomienie (wewnątrz kontenera spark-master):
  docker exec spark-master /spark/bin/spark-submit /scripts/etl_spark.py

Wejście:  hdfs://namenode:9000/pv-bigdata/raw/*.json
Wyjście:  hdfs://namenode:9000/pv-bigdata/processed/merged.parquet
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS     = "hdfs://namenode:9000"
HDFS_RAW = f"{HDFS}/pv-bigdata/raw"
HDFS_OUT = f"{HDFS}/pv-bigdata/processed/merged.parquet"

spark = (SparkSession.builder
         .appName("PV-ETL")
         .master("local[*]")
         .config("spark.hadoop.fs.defaultFS", HDFS)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.driver.memory", "512m")
         .config("spark.executor.memory", "512m")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ── [1/4] PSE RCE — ceny 15-minutowe ────────────────────────────────────────
print("=== [1/4] Wczytuję PSE RCE (ceny 15-min) z HDFS ===")

df_rce = (spark.read
          .option("multiline", "true")
          .json(f"{HDFS_RAW}/pse_rce.json")
          .select(F.explode("value").alias("r"))
          .select(
              F.col("r.dtime").alias("dtime"),
              F.col("r.rce_pln").cast("double").alias("rce_pln"),
          )
          .withColumn("ts", F.to_timestamp("dtime", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("ts_h", F.date_trunc("hour", "ts"))
          .groupBy("ts_h")
          .agg(F.mean("rce_pln").alias("rce_pln"))
          .withColumn("month", F.month("ts_h"))
          .withColumn("day",   F.dayofmonth("ts_h"))
          .withColumn("hour",  F.hour("ts_h")))

print(f"    RCE po resamplu: {df_rce.count()} rekordów godzinowych")

# ── [2/4] PSE Generacja — PV/wiatr/popyt 15-minutowy ───────────────────────
print("=== [2/4] Wczytuję PSE Generacja (PV/wiatr 15-min) z HDFS ===")

df_gen = (spark.read
          .option("multiline", "true")
          .json(f"{HDFS_RAW}/pse_generacja.json")
          .select(F.explode("value").alias("r"))
          .select(
              F.col("r.dtime").alias("dtime"),
              F.col("r.pv").cast("double").alias("pv"),
              F.col("r.wi").cast("double").alias("wi"),
              F.col("r.demand").cast("double").alias("demand"),
          )
          .withColumn("ts", F.to_timestamp("dtime", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("ts_h", F.date_trunc("hour", "ts"))
          .groupBy("ts_h")
          .agg(
              F.mean("pv").alias("pv_mw"),
              F.mean("wi").alias("wi_mw"),
              F.mean("demand").alias("demand_mw"),
          )
          .withColumn("month", F.month("ts_h"))
          .withColumn("day",   F.dayofmonth("ts_h"))
          .withColumn("hour",  F.hour("ts_h")))

print(f"    Generacja po resamplu: {df_gen.count()} rekordów godzinowych")

# ── [3/4] PVGIS — nasłonecznienie + temperatura (lipiec 2023) ───────────────
print("=== [3/4] Wczytuję PVGIS (nasłonecznienie, temp) z HDFS ===")

# Spark wypłaszcza struct po explode; pola z nawiasami (np. "G(i)") wymagają withColumnRenamed
pvgis_flat = (spark.read
              .option("multiline", "true")
              .json(f"{HDFS_RAW}/pvgis_warszawa.json")
              .select(F.explode("outputs.hourly").alias("r"))
              .select("r.*"))

# Zmień nazwy pól z niedozwolonymi znakami
for src, dst in [("G(i)", "irradiance_wm2"), ("P", "pv_prod_w"),
                 ("T2m", "temp_c"), ("H_sun", "sun_h"), ("WS10m", "wind_ms")]:
    if src in pvgis_flat.columns:
        pvgis_flat = pvgis_flat.withColumnRenamed(src, dst)

df_pv = (pvgis_flat
         .withColumn("ts", F.to_timestamp("time", "yyyyMMdd:HHmm"))
         .withColumn("ts_h", F.date_trunc("hour", "ts"))
         .withColumn("month", F.month("ts_h"))
         .withColumn("day",   F.dayofmonth("ts_h"))
         .withColumn("hour",  F.hour("ts_h"))
         .filter(F.col("month") == 7)   # tylko lipiec = matchujemy z PSE
         .select("month", "day", "hour",
                 "irradiance_wm2", "pv_prod_w", "temp_c", "sun_h"))

print(f"    PVGIS lipiec: {df_pv.count()} rekordów godzinowych")

# ── [4/4] Join PSE + PVGIS po (month, day, hour) ────────────────────────────
print("=== [4/4] Join PSE + PVGIS po (month, day, hour) ===")

join_keys = ["month", "day", "hour"]

df_merged = (df_rce
             .join(df_gen.drop("ts_h"), on=join_keys)
             .join(df_pv, on=join_keys)
             .select(
                 F.col("ts_h").alias("timestamp"),
                 "month", "day", "hour",
                 "rce_pln",        # PLN/MWh
                 "irradiance_wm2", # W/m²
                 "temp_c",         # °C
                 "pv_prod_w",      # W (1 kWp, PVGIS)
                 "pv_mw",          # MW (generacja PL, PSE)
                 "wi_mw",          # MW
                 "demand_mw",      # MW
                 "sun_h",
             )
             .orderBy("timestamp"))

count = df_merged.count()
print(f"\n    Wynikowy DataFrame: {count} rekordów  (oczekiwane ~744 = 31 dni × 24 h)")
df_merged.show(5, truncate=False)

# ── Zapis do HDFS (Parquet, tryb nadpisania) ─────────────────────────────────
print(f"\nZapisuję wynik do HDFS: {HDFS_OUT}")
df_merged.write.mode("overwrite").parquet(HDFS_OUT)

print("Zapisano pomyślnie.")
print(f"Weryfikacja: docker exec namenode hdfs dfs -ls /pv-bigdata/processed/")

spark.stop()
