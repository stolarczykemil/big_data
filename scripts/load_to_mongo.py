"""
Ładuje dane z data/raw/ do MongoDB (baza: pv_bigdata).

Formaty:
  pse_rce.json       → kolekcja "rce"       : data["value"]
  pse_generacja.json → kolekcja "generacja" : data["value"]
  pvgis_warszawa.json→ kolekcja "pvgis"     : data["outputs"]["hourly"]
"""

import json
import os
import sys
from pathlib import Path

from pymongo import MongoClient

# localhost:27017 działa z WSL (port zmapowany); mongodb:27017 wewnątrz Docker sieci
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = "pv_bigdata"
RAW_DIR = Path(__file__).parent.parent / "data" / "raw"

SOURCES = [
    {
        "file": RAW_DIR / "pse_rce.json",
        "collection": "rce",
        "extractor": lambda d: d["value"],
    },
    {
        "file": RAW_DIR / "pse_generacja.json",
        "collection": "generacja",
        "extractor": lambda d: d["value"],
    },
    {
        "file": RAW_DIR / "pvgis_warszawa.json",
        "collection": "pvgis",
        "extractor": lambda d: d["outputs"]["hourly"],
    },
]


def load_source(db, source: dict) -> int:
    path = source["file"]
    col_name = source["collection"]
    extractor = source["extractor"]

    if not path.exists():
        print(f"  BRAK PLIKU: {path}")
        return 0

    with open(path, encoding="utf-8") as fh:
        raw = json.load(fh)

    records = extractor(raw)
    if not records:
        print(f"  UWAGA: {path.name} — brak rekordów po ekstrakcji")
        return 0

    col = db[col_name]
    col.drop()
    result = col.insert_many(records)
    return len(result.inserted_ids)


def main():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    try:
        client.admin.command("ping")
    except Exception as e:
        print(f"Nie można połączyć z MongoDB: {e}")
        sys.exit(1)

    db = client[DB_NAME]
    print(f"Połączono z {MONGO_URI}, baza: {DB_NAME}\n")

    for source in SOURCES:
        name = source["collection"]
        print(f"Ładuję {source['file'].name} → kolekcja '{name}' ...")
        n = load_source(db, source)
        print(f"  wstawiono {n} dokumentów\n")

    print("Gotowe.")


if __name__ == "__main__":
    main()
