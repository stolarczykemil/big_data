#!/usr/bin/env bash
# ============================================================
# PV-BIGDATA — setup srodowiska (zmiana nocna)
# Uzycie:  bash setup_noc.sh
# Wymaga:  Linux, python3 3.9+, git
# ============================================================
set -e

echo "=== [1/4] Struktura projektu + repo git ==="
mkdir -p scripts data/raw
git init -q 2>/dev/null || true

echo "=== [2/4] Wirtualne srodowisko ==="
python3 -m venv .venv
source .venv/bin/activate

echo "=== [3/4] Zaleznosci (requests, pandas) ==="
pip install --quiet --upgrade pip
pip install --quiet requests pandas
echo "    zainstalowano: $(pip show requests | grep Version)"

echo "=== [4/4] Pobieranie danych ==="
echo "--- PSE: RCE + generacja PV (czerwiec 2024) ---"
python3 scripts/fetch_pse.py --start 2024-06-01 --end 2024-06-30 --outdir data/raw
echo ""
echo "--- PVGIS: pogoda + produkcja PV Warszawa (2023) ---"
python3 scripts/fetch_pvgis.py --year 2023 --outdir data/raw

echo ""
echo "=== GOTOWE ==="
echo "Surowe dane w: data/raw/"
ls -lh data/raw/
