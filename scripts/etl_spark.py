"""
etl_spark.py
Wczytuje surowe JSON-y PSE + PVGIS, robi resampling 15min->1h,
joinuje po (month, day, hour) i zapisuje data/processed/merged.parquet
"""

import json
import os
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW  = os.path.join(BASE, "data", "raw")
OUT  = os.path.join(BASE, "data", "processed")
os.makedirs(OUT, exist_ok=True)

spark = (SparkSession.builder
         .appName("PV-ETL")
         .master("local[*]")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

print("=== [1/4] Wczytuję PSE RCE (ceny 15-min) ===")
with open(os.path.join(RAW, "pse_rce.json")) as f:
    rce_raw = json.load(f)["value"]

df_rce = spark.createDataFrame(
    pd.DataFrame(rce_raw)[["dtime", "rce_pln"]]
)
df_rce = (df_rce
          .withColumn("ts", F.to_timestamp("dtime", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("ts_h", F.date_trunc("hour", "ts"))
          .groupBy("ts_h")
          .agg(F.mean("rce_pln").alias("rce_pln"))
          .withColumn("month", F.month("ts_h"))
          .withColumn("day",   F.dayofmonth("ts_h"))
          .withColumn("hour",  F.hour("ts_h")))

print(f"    RCE po resamplu: {df_rce.count()} rekordów godzinowych")

print("=== [2/4] Wczytuję PSE Generacja (PV/wiatr 15-min) ===")
with open(os.path.join(RAW, "pse_generacja.json")) as f:
    gen_raw = json.load(f)["value"]

df_gen = spark.createDataFrame(
    pd.DataFrame(gen_raw)[["dtime", "pv", "wi", "demand"]]
)
df_gen = (df_gen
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

print("=== [3/4] Wczytuję PVGIS (nasłonecznienie, temp, lipiec 2023) ===")
with open(os.path.join(RAW, "pvgis_warszawa.json")) as f:
    pvgis_raw = json.load(f)["outputs"]["hourly"]

df_pv = spark.createDataFrame(pd.DataFrame(pvgis_raw))
# format "20230101:0010" -> timestamp -> zaokrąglenie do pełnej godziny
df_pv = (df_pv
         .withColumn("ts", F.to_timestamp("time", "yyyyMMdd:HHmm"))
         .withColumn("ts_h", F.date_trunc("hour", "ts"))
         .withColumn("month", F.month("ts_h"))
         .withColumn("day",   F.dayofmonth("ts_h"))
         .withColumn("hour",  F.hour("ts_h"))
         .withColumnRenamed("G(i)", "irradiance_wm2")
         .withColumnRenamed("P",    "pv_prod_w")
         .withColumnRenamed("T2m",  "temp_c")
         .withColumnRenamed("H_sun","sun_h")
         .withColumnRenamed("WS10m","wind_ms")
         .filter(F.col("month") == 7)          # tylko lipiec = matchujemy z PSE
         .select("month", "day", "hour",
                 "irradiance_wm2", "pv_prod_w", "temp_c", "sun_h"))

print(f"    PVGIS lipiec: {df_pv.count()} rekordów godzinowych")

print("=== [4/4] Join PSE + PVGIS po (month, day, hour) ===")
join_keys = ["month", "day", "hour"]

df_pse = df_rce.join(
    df_gen.drop("ts_h"),       # ts_h zostawiamy tylko z RCE (lipiec 2024)
    on=join_keys
)

df_merged = (df_pse
             .join(df_pv, on=join_keys)
             .select(
                 F.col("ts_h").alias("timestamp"),
                 "month", "day", "hour",
                 "rce_pln",          # PLN/MWh
                 "irradiance_wm2",   # W/m²
                 "temp_c",           # °C
                 "pv_prod_w",        # W (1 kWp, PVGIS)
                 "pv_mw",            # MW (real PL generation, PSE)
                 "wi_mw",            # MW
                 "demand_mw",        # MW
                 "sun_h",
             )
             .orderBy("timestamp"))

count = df_merged.count()
print(f"\n    Wynikowy DataFrame: {count} rekordów  (oczekiwane ~744 = 31 dni × 24 h)")
df_merged.show(5, truncate=False)

out_path = os.path.join(OUT, "merged.parquet")
df_merged.write.mode("overwrite").parquet(out_path)
print(f"\nZapisano: {out_path}")
print("  Czytanie w pandas:  pd.read_parquet('data/processed/merged.parquet')")

spark.stop()
