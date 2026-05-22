#!/usr/bin/env python3
"""
fetch_pvgis.py — pobieranie danych pogodowych i produkcji PV z PVGIS
================================================================================
PVGIS = Photovoltaic Geographical Information System (Komisja Europejska, JRC).
Dostarcza godzinowe dane: nasloneczenie (G(i)), temperatura (T2m), oraz
znormalizowana produkcja P dla instalacji 1 kWp (z katami i stratami).

API: endpoint `seriescalc`, BEZ logowania, parametryzacja przez URL.
Wazne: PVGIS publikuje dane z opoznieniem -> uzywamy danych historycznych
(rok 2023 jest pewny i kompletny).

UZYCIE:
    python3 fetch_pvgis.py --year 2023 --lat 52.229 --lon 21.012
    python3 fetch_pvgis.py --year 2023 --outdir ../data/raw

Domyslnie: Warszawa (52.229, 21.012), rok 2023, 1 kWp, straty 14%, opt. katy.
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime

import requests

PVGIS_BASE = "https://re.jrc.ec.europa.eu/api/seriescalc"


def fetch_pvgis(lat, lon, year, peakpower=1.0, loss=14.0, max_retries=4):
    """
    Pobiera godzinowe szeregi czasowe z PVGIS dla podanej lokalizacji i roku.
    pvcalculation=1 wlacza estymacje produkcji PV (kolumna 'P').
    Zwraca pelna odpowiedz JSON z PVGIS.
    """
    params = {
        "lat": lat,
        "lon": lon,
        "startyear": year,
        "endyear": year,
        "pvcalculation": 1,      # wlacz obliczenia produkcji PV
        "peakpower": peakpower,  # moc instalacji [kWp]
        "loss": loss,            # straty systemowe [%]
        "optimalangles": 1,      # automatyczne optymalne katy
        "outputformat": "json",
    }

    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(PVGIS_BASE, params=params, timeout=60)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as e:
            if attempt == max_retries:
                print(f"  [BLAD] proba {attempt}: {e}", file=sys.stderr)
                raise
            wait = 2 ** attempt
            print(f"  [retry] proba {attempt} nieudana, czekam {wait}s...")
            time.sleep(wait)


def save_raw(payload, outdir, filename, meta):
    """Zapisuje surowa odpowiedz PVGIS jako JSON do Data Lake."""
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, filename)
    payload["_meta"] = meta
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
    size_kb = os.path.getsize(path) / 1024
    n = len(payload.get("outputs", {}).get("hourly", []))
    print(f"  -> zapisano {path} ({n} rekordow godzinowych, {size_kb:.0f} KB)")
    return path


def main():
    p = argparse.ArgumentParser(description="Pobieranie danych z PVGIS")
    p.add_argument("--year", type=int, default=2023, help="rok danych")
    p.add_argument("--lat", type=float, default=52.229, help="szerokosc geogr.")
    p.add_argument("--lon", type=float, default=21.012, help="dlugosc geogr.")
    p.add_argument("--peakpower", type=float, default=1.0, help="moc instalacji kWp")
    p.add_argument("--loss", type=float, default=14.0, help="straty systemowe %%")
    p.add_argument("--outdir", default="data/raw", help="katalog na surowe dane")
    args = p.parse_args()

    print(f"=== Pobieranie PVGIS: Warszawa ({args.lat}, {args.lon}), rok {args.year} ===\n")
    print(f"[seriescalc] nasloneczenie + temperatura + produkcja PV ({args.peakpower} kWp)")

    try:
        payload = fetch_pvgis(args.lat, args.lon, args.year, args.peakpower, args.loss)
    except Exception as e:
        print(f"  [BLAD] nie udalo sie pobrac PVGIS: {e}", file=sys.stderr)
        sys.exit(1)

    # Wykryj i wypisz pola godzinowe (pomoc dla porannej zmiany przy ETL)
    hourly = payload.get("outputs", {}).get("hourly", [])
    if hourly:
        print(f"  pola godzinowe: {list(hourly[0].keys())}")
        print(f"  (G(i)=nasloneczenie W/m2, T2m=temp degC, P=produkcja W dla {args.peakpower} kWp)")
    else:
        print("  [UWAGA] brak danych godzinowych — sprawdz rok i lokalizacje!")

    meta = {
        "source": "PVGIS seriescalc (JRC, Komisja Europejska)",
        "url": PVGIS_BASE,
        "location": {"lat": args.lat, "lon": args.lon},
        "year": args.year,
        "peakpower_kwp": args.peakpower,
        "loss_pct": args.loss,
        "fetched_at": datetime.now().isoformat(timespec="seconds"),
        "record_count": len(hourly),
    }
    save_raw(payload, args.outdir, "pvgis_warszawa.json", meta)
    print("\n=== GOTOWE. Dane PVGIS w:", args.outdir, "===")


if __name__ == "__main__":
    main()
