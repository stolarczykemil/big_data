#!/usr/bin/env python3
"""
fetch_pse.py — pobieranie danych z API PSE (Polskie Sieci Elektroenergetyczne)
================================================================================
Pobiera dwa zbiory danych do Data Lake (data/raw/):
  1) RCE  (rynkowa cena energii)        endpoint: rce-pln       [co 15 min]
  2) Generacja PV + wiatr               endpoint: his-wlk-cal   [co godzine]

API PSE: standard OData, BEZ logowania. Filtrowanie po polu `business_date`.
Paginacja: odpowiedz zawiera pole `nextLink` z URL do kolejnej strony.

UZYCIE:
    python3 fetch_pse.py --start 2024-06-01 --end 2024-06-30
    python3 fetch_pse.py --start 2024-06-01 --end 2024-06-30 --outdir ../data/raw

Domyslnie pobiera czerwiec 2024 (miesiac z dobra produkcja PV -> wyrazny efekt
spadku cen w poludnie, idealny do pokazania korelacji pogoda<->cena).
"""

import argparse
import json
import os
import sys
import time
from datetime import date, datetime

import requests

API_BASE = "https://api.raporty.pse.pl/api"

# Endpointy PSE wykorzystywane w projekcie
ENDPOINTS = {
    "rce-pln": {
        "desc": "Rynkowa Cena Energii (RCE) w PLN/MWh, rozdzielczosc 15 min",
        "filename": "pse_rce.json",
    },
    "his-wlk-cal": {
        "desc": "Raporty dobowe KSE: generacja PV, wiatr, zapotrzebowanie",
        "filename": "pse_generacja.json",
    },
}


def fetch_endpoint(endpoint: str, start: str, end: str, max_retries: int = 4):
    """
    Pobiera wszystkie rekordy z danego endpointu PSE w zakresie dat.
    Obsluguje paginacje (nextLink) oraz proste ponawianie przy bledach sieci.
    Zwraca liste rekordow (lista slownikow).
    """
    # Filtr OData: business_date w zakresie [start, end]
    flt = f"business_date ge '{start}' and business_date le '{end}'"
    url = f"{API_BASE}/{endpoint}"
    params = {"$filter": flt}

    all_rows = []
    page = 0

    while url:
        page += 1
        # Ponawianie przy bledach (API bywa chwilowo przeciazone)
        for attempt in range(1, max_retries + 1):
            try:
                resp = requests.get(url, params=params, timeout=30)
                resp.raise_for_status()
                break
            except requests.RequestException as e:
                if attempt == max_retries:
                    print(f"  [BLAD] strona {page}, proba {attempt}: {e}", file=sys.stderr)
                    raise
                wait = 2 ** attempt
                print(f"  [retry] strona {page}, proba {attempt} nieudana, czekam {wait}s...")
                time.sleep(wait)

        payload = resp.json()
        rows = payload.get("value", [])
        all_rows.extend(rows)
        print(f"  strona {page}: +{len(rows)} rekordow (razem {len(all_rows)})")

        # Paginacja OData: kolejny URL jest gotowy w nextLink (juz z parametrami)
        url = payload.get("nextLink")
        params = None  # nextLink ma juz wszystko w sobie
        if url:
            time.sleep(0.3)  # delikatnosc wobec API

    return all_rows


def save_raw(rows, outdir, filename, meta):
    """Zapisuje surowe dane jako JSON do Data Lake wraz z metadanymi pobrania."""
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, filename)
    out = {
        "_meta": meta,
        "value": rows,
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    size_kb = os.path.getsize(path) / 1024
    print(f"  -> zapisano {path} ({len(rows)} rekordow, {size_kb:.0f} KB)")
    return path


def detect_fields(rows, label):
    """Wypisuje wykryte pola — pomaga porannej zmianie napisac ETL."""
    if not rows:
        print(f"  [UWAGA] {label}: brak rekordow! Sprawdz zakres dat.")
        return
    keys = list(rows[0].keys())
    print(f"  pola w {label}: {keys}")


def main():
    p = argparse.ArgumentParser(description="Pobieranie danych z API PSE")
    p.add_argument("--start", default="2024-06-01", help="data poczatkowa YYYY-MM-DD")
    p.add_argument("--end", default="2024-06-30", help="data koncowa YYYY-MM-DD")
    p.add_argument("--outdir", default="data/raw", help="katalog na surowe dane")
    args = p.parse_args()

    # Walidacja dat
    try:
        datetime.strptime(args.start, "%Y-%m-%d")
        datetime.strptime(args.end, "%Y-%m-%d")
    except ValueError:
        print("BLAD: daty musza byc w formacie YYYY-MM-DD", file=sys.stderr)
        sys.exit(1)

    print(f"=== Pobieranie danych PSE: {args.start} .. {args.end} ===\n")

    for endpoint, info in ENDPOINTS.items():
        print(f"[{endpoint}] {info['desc']}")
        try:
            rows = fetch_endpoint(endpoint, args.start, args.end)
        except Exception as e:
            print(f"  [POMINIETO] nie udalo sie pobrac {endpoint}: {e}\n", file=sys.stderr)
            continue

        detect_fields(rows, endpoint)
        meta = {
            "source": f"PSE API / {endpoint}",
            "url": f"{API_BASE}/{endpoint}",
            "filter": f"business_date {args.start}..{args.end}",
            "fetched_at": datetime.now().isoformat(timespec="seconds"),
            "record_count": len(rows),
        }
        save_raw(rows, args.outdir, info["filename"], meta)
        print()

    print("=== GOTOWE. Surowe dane leza w:", args.outdir, "===")


if __name__ == "__main__":
    main()
