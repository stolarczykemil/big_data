# PV-BigData — analiza cen energii a fotowoltaika

Projekt Big Data: zwiazek miedzy pogoda (nasloneczenie, temperatura) a hurtowymi
cenami energii (RCE), z uwzglednieniem produkcji PV.

Stos: **Spark (tryb local) + pliki na dysku jako Data Lake**. Bez pelnego klastra
Hadoop — patrz sekcja "Infrastruktura" w raporcie.

## Struktura
```
pv-bigdata/
  scripts/
    fetch_pse.py      # pobiera RCE + generacje z API PSE
    fetch_pvgis.py    # pobiera pogode + produkcje PV z PVGIS
  data/raw/           # Data Lake — surowe JSON-y
  setup_noc.sh        # jedna komenda: srodowisko + pobranie danych
  requirements.txt
```

## Uruchomienie (od zera)
```bash
bash setup_noc.sh
```
Robi wszystko: venv, instalacja zaleznosci, pobranie danych PSE i PVGIS do `data/raw/`.

## Uruchomienie pojedynczych krokow
```bash
source .venv/bin/activate
python3 scripts/fetch_pse.py   --start 2024-07-01 --end 2024-07-31 --outdir data/raw
python3 scripts/fetch_pvgis.py --year 2023 --outdir data/raw
```

## Zrodla danych
| Zrodlo | Endpoint | Co | Rozdzielczosc |
|--------|----------|-----|---------------|
| PSE    | `rce-pln`      | rynkowa cena energii (PLN/MWh) | 15 min |
| PSE    | `his-wlk-cal`  | generacja PV, wiatr            | godzina |
| PVGIS  | `seriescalc`   | nasloneczenie, temp, produkcja PV (1 kWp) | godzina |

---

## STATUS — sztafeta

### Zmiana NOCNA (osoba 1) — fundament + dane + MongoDB
- [x] Srodowisko: `.venv` + requests 2.34, pandas 2.3, **pyspark 4.1.2**, matplotlib 3.10
      (UWAGA: pyspark 4.x zamiast 3.5 z komentarzy setup_noc.sh — dziala z Java 21)
- [x] Skrypty pobierajace PSE + PVGIS (zweryfikowane na zywym API)
- [x] Pobrane dane do `data/raw/` (3 pliki JSON, lacznie ~2.6 MB)
- [x] **MongoDB w Dockerze** (`pv-mongo`, port 27017) — dziala
- [x] **`scripts/load_to_mongo.py`** — wczytuje wszystkie 3 zrodla do bazy `pv_bigdata`
- [x] **Dane zaladowane i zweryfikowane** (count_documents + przykladowe dokumenty)
- [ ] `git add . && git commit -m "noc: srodowisko + skrypty + dane + mongo"` *(czeka na decyzje)*

**Co dziala:**
- venv aktywuje sie i ma wszystkie paczki (w tym pymongo 4.17)
- `fetch_pse.py` i `fetch_pvgis.py` dzialaja
- 3 pliki w `data/raw/` z poprawnymi rekordami (patrz tabela ponizej)
- MongoDB: baza `pv_bigdata`, 3 kolekcje zaladowane i gotowe:

| Kolekcja | Dokumenty | Zakres dat | Klucz czasu | Wartosci kluczowe |
|----------|-----------|------------|-------------|-------------------|
| `rce` | 2 976 | 2024-07-01 – 2024-07-31 (31 dni) | `dtime` | `rce_pln` (PLN/MWh, 15-min) |
| `generacja` | 2 976 | 2024-07-01 – 2024-07-31 (31 dni) | `dtime` | `pv`, `wi`, `demand` (MW, 15-min) |
| `pvgis` | 8 760 | caly rok 2023 | `time` | `P` (W), `G(i)` (W/m2), `T2m` (degC) |

> **Dlaczego lipiec 2024, nie czerwiec?** PSE wdrozilo nowe API (endpoint `rce-pln` / `his-wlk-cal`)
> **14.06.2024** wraz z reforma rynku energii. Wczesniejsze dane nie istnieja pod tym endpointem.
> Czerwiec 2024 ma tylko 17 pelnych dni (14-30.06), co dawalo 1632 rekordy zamiast ~2880.
> Lipiec 2024 to pierwszy pelny miesiac po migracji: 31 dni × 96 kwadransow = 2976 rekordow.

> **Reddit jako 3. zrodlo**: wymaga zatwierdzenia wg nowej polityki Reddita (maj 2026)
> — zaplanowane na raport koncowy, NIE blokuje ETL ani analizy.

**Co NIE dziala / pulapki dla rana:**
- **Daty sie NIE pokrywaja**: PSE = lipiec **2024**, PVGIS = caly **2023**.
  Powod: PVGIS-SARAH3 konczy sie na 2023 (`startyear` max=2023, error 400 dla 2024).
  Powod 2: PSE pod endpointami `rce-pln` / `his-wlk-cal` w 2023 zwraca 0 rekordow
  (RCE wszedl 14.06.2024 wraz z reforma rynku). Wczesniej byl RDB pod innym endpointem.
  **Rozwiazanie ETL**: join po `(month, day, hour)` ignorujac rok — PVGIS jako
  "rok meteorologicznie typowy". Ustalone z autorem.
- **`his-wlk-cal` jest 15-min, NIE godzinowy** mimo komentarza w skrypcie/README.
  1633 rekordy / 17 dni = ~96/dzien. Resample 15min->1h trzeba zrobic dla obu PSE.
- **PVGIS `time` format jest niestandardowy**: `"20230101:0010"` (YYYYMMDD:HHmm),
  minuta `10` bo PVGIS centruje na srodku godziny. W Spark:
  `to_timestamp(time, 'yyyyMMdd:HHmm')` i potem `date_trunc('hour', ...)`.

### Dane w `data/raw/` (do uzytku przez ETL)

| Plik | Rec | Klucz czasu | Wartosci kluczowe |
|------|-----|-------------|-------------------|
| `pse_rce.json` | 2976 | `dtime` (`"2024-07-01 00:15:00"`) | `rce_pln` (PLN/MWh, 15-min) |
| `pse_generacja.json` | 2976 | `dtime` (j.w.) | `pv` (MW), `wi` (MW), `demand` (MW), 15-min |
| `pvgis_warszawa.json` | 8760 | `time` (`"20230101:0010"`) | `P` (W, 1 kWp), `G(i)` (W/m2), `T2m` (degC), `H_sun`, `WS10m` |

Pelna lista pol — patrz `python3 -c "import json; print(list(json.load(open('data/raw/pse_rce.json'))['value'][0].keys()))"`.

### Zmiana RANO #1 — ETL (PySpark)
- [ ] Napisac `scripts/etl_spark.py` (PySpark local)
- [ ] Wczytac dane — mozna z `data/raw/*.json` LUB z MongoDB (`pv_bigdata.*`)
      (uwaga na strukture: PSE ma top-level `value`, PVGIS ma `outputs.hourly`)
- [ ] Sparsowac timestampy (rozne formaty PSE vs PVGIS — patrz wyzej)
- [ ] Resampling 15min -> godzina dla **obu** plikow PSE (`rce_pln`, `pv`, `demand`)
- [ ] Join PSE+PVGIS po `(month, day, hour)` — rozne lata, nie po pelnym timestampie
- [ ] Zapisac `data/processed/merged.parquet`

### Zmiana RANO #2 — analiza
- [ ] Korelacja: cena RCE vs nasloneczenie, cena vs produkcja PV
- [ ] 2-3 wykresy (PNG) + krotki opis wnioskow

### Zmiana WIECZOR — raport
- [ ] Zlozyc raport: tematyka, problemy, infrastruktura, diagram potoku,
      pierwsza analiza + wykresy, wnioski, dalsze kierunki
