# INFRA.md — Infrastruktura projektu pv-bigdata

## 1. Wersje narzędzi

| Narzędzie  | Wersja  | Źródło                                    |
|------------|---------|-------------------------------------------|
| Hadoop     | 3.2.1   | obraz bde2020/hadoop-namenode             |
| Spark      | 3.0.0   | obraz bde2020/spark-master                |
| MongoDB    | 7.0     | obraz mongo:7.0                           |
| Java       | 8       | OpenJDK 8 (wbudowany w obrazy bde2020)    |
| Docker     | —       | Docker Desktop z integracją WSL 2 (Ubuntu)|
| Python     | 3.x     | python3 w obrazie bde2020/spark-master    |

---

## 2. Kontenery

| Kontener     | Obraz                                            | Wersja         | Rola                          | Porty (host→kontener)              |
|--------------|--------------------------------------------------|----------------|-------------------------------|------------------------------------|
| namenode     | bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8  | Hadoop 3.2.1   | HDFS NameNode (metadata)      | 9870→9870 (Web UI), 9000→9000 (RPC)|
| datanode1    | bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8  | Hadoop 3.2.1   | HDFS DataNode #1 (dane)       | — (wewnętrzny 9864)                |
| datanode2    | bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8  | Hadoop 3.2.1   | HDFS DataNode #2 (dane)       | — (wewnętrzny 9864)                |
| spark-master | bde2020/spark-master:3.0.0-hadoop3.2             | Spark 3.0.0    | Spark Standalone Master       | 8080→8080 (Web UI), 7077→7077 (RPC)|
| spark-worker | bde2020/spark-worker:3.0.0-hadoop3.2             | Spark 3.0.0    | Spark Worker (1 GB, 2 rdzenie)| — (wewnętrzny 8081)                |
| mongodb      | mongo:7.0                                        | MongoDB 7.0    | Baza dokumentowa              | 27017→27017                        |

Łącznie: **6 kontenerów** w jednej sieci Docker bridge (`bigdata-net`).

---

## 3. Schemat sieci

```
                        sieć Docker: bigdata-net
  ┌─────────────────────────────────────────────────────────────┐
  │                                                             │
  │   ┌──────────┐   HDFS RPC    ┌───────────┐                 │
  │   │ namenode │◄──────────────┤ datanode1 │                 │
  │   │  :9000   │               └───────────┘                 │
  │   │  :9870   │   HDFS RPC    ┌───────────┐                 │
  │   └──────────┘◄──────────────┤ datanode2 │                 │
  │        ▲                     └───────────┘                 │
  │        │ hdfs://namenode:9000                               │
  │   ┌────┴─────────┐  spark://  ┌─────────────┐              │
  │   │ spark-master │◄───────────┤ spark-worker│              │
  │   │  :7077/:8080 │            │  1G / 2core │              │
  │   └──────────────┘            └─────────────┘              │
  │                                                             │
  │   ┌─────────┐                                              │
  │   │ mongodb │                                              │
  │   │  :27017 │                                              │
  │   └─────────┘                                              │
  └─────────────────────────────────────────────────────────────┘
         │              │              │
      :9870          :8080          :27017
   (NameNode UI)  (Spark UI)     (MongoDB)
      host (WSL)
```

---

## 4. Dane w HDFS

Struktura katalogów (`hdfs://namenode:9000/pv-bigdata/`):

```
/pv-bigdata/
├── raw/                         ← surowe dane wejściowe (replikacja=2)
│   ├── pse_generacja.json       1.78 MB
│   ├── pse_rce.json             915.42 KB
│   └── pvgis_warszawa.json      1.28 MB
└── processed/
    └── merged.parquet/          ← wynik ETL (4 partycje Snappy)
        ├── _SUCCESS
        ├── part-00000-*.snappy.parquet   12.79 KB
        ├── part-00001-*.snappy.parquet   12.66 KB
        ├── part-00002-*.snappy.parquet   12.68 KB
        └── part-00003-*.snappy.parquet   12.55 KB
```

Live DataNodes: **2**, Dead DataNodes: 0 (potwierdzono `hdfs dfsadmin -report`).

---

## 5. Zrzuty ekranu

### Spark Master UI (localhost:8080)
![Spark Master UI](img/spark_master_ui.png)
Spark 3.0.0, 1 Alive Worker, 2 rdzenie, 1024 MiB pamięci.

### NameNode Web UI — Overview (localhost:9870)
![NameNode Overview](img/namenode_overview.png)
Hadoop 3.2.1, NameNode `namenode:9000` aktywny.

### NameNode Web UI — Summary (Live Nodes: 2)
![NameNode Summary](img/namenode_summary.png)
2 Live Nodes, 0 Dead Nodes, DFS Used: 8.15 MB.

### HDFS — katalog /pv-bigdata
![HDFS /pv-bigdata](img/hdfs_pv_bigdata_dir.png)
Katalogi `raw/` i `processed/`.

### HDFS — wynik ETL /pv-bigdata/processed/merged.parquet
![HDFS processed](img/hdfs_processed_parquet.png)
4 pliki Parquet (Snappy) + `_SUCCESS`.

### HDFS — dane wejściowe /pv-bigdata/raw
![HDFS raw](img/hdfs_raw_files.png)
3 pliki JSON, replikacja=2.

---

## 6. Uruchomienie od zera

```bash
# Wymagania: Docker Desktop z WSL 2, git

# 1. Uruchom cały stos (pobierze obrazy ~2 GB przy pierwszym uruchomieniu)
docker compose up -d

# 2. Poczekaj ~30 s, sprawdź status
docker compose ps
# Wszystkie kontenery powinny mieć status "Up (healthy)"

# 3. Zweryfikuj HDFS (powinny być 2 Live datanodes)
docker exec namenode hdfs dfsadmin -report

# 4. Wgraj surowe dane z data/raw/ do HDFS
python3 scripts/migrate_to_hdfs.py

# 5. Uruchom ETL (Spark czyta z HDFS, zapisuje Parquet do HDFS)
docker exec spark-master bash -c \
  "PYSPARK_PYTHON=python3 /spark/bin/spark-submit /scripts/etl_spark.py"

# 6. Sprawdź wynik
docker exec namenode hdfs dfs -ls /pv-bigdata/processed/

# 7. (opcjonalnie) Załaduj dane do MongoDB
python3 scripts/load_to_mongo.py

# Web UI
# NameNode:     http://localhost:9870
# Spark Master: http://localhost:8080
```

### Wyłączenie

```bash
# Zatrzymaj kontenery (zachowuje dane w wolumenach)
docker compose down

# Zatrzymaj i usuń wszystkie dane (wolumeny HDFS i MongoDB)
docker compose down -v
```

---

## 7. Dlaczego Docker, nie VM

- **Jeden plik konfiguracji** (`docker-compose.yml`) zastępuje ręczne stawianie 6 maszyn.
- **Reprodukowalność**: każdy członek zespołu odtwarza identyczne środowisko jedną komendą.
- **Zużycie zasobów**: kontenery współdzielą kernel hosta — łączne użycie RAM to ~3–4 GB vs. ~8–12 GB dla 6 maszyn wirtualnych.
- **Izolacja sieciowa**: sieć `bigdata-net` odwzorowuje rzeczywisty klaster (kontenery adresują się nazwami, nie `localhost`).
