# INSTRUKCJE — kamień 4 (raport końcowy do 3.06.2026)

## Kontekst

Dostaliśmy 6/10 na kamieniu 3. Komentarz prowadzącego dzieli się na **cztery
obszary poprawek** i dokładnie po tym podzieliliśmy pracę. Każda osoba bierze
jeden obszar i pracuje samodzielnie. Spotkanie podsumowujące w weekend
przed obroną (8.06 lub 12.06).

## Co zostaje z poprzedniego raportu

- Analiza i wnioski (r = −0,50, krzywa kaczki) — **zostają**, komisja ich nie
  zakwestionowała.
- Dane: PSE lipiec 2024 + PVGIS 2023 — **zostają** jako podstawa.
- 2 źródła zamiast 3 — **dopuszczalne**, ale jeśli wniosek do Reddita przejdzie
  w tygodniu, dorzucamy.

## Harmonogram tygodnia

| Dzień        | Co się dzieje                                                   |
|--------------|-----------------------------------------------------------------|
| Pon-Wt       | Osoba 1 stawia Hadoopa. Osoba 2 zaczyna pisać architekturę. Osoba 3 robi statystyki. |
| Śr-Czw       | Osoba 1 kończy infra. Osoba 2 dopina diagram. Osoba 3 kończy statystyki. Osoba 4 wchodzi z testami stabilności. |
| Pt           | Wszyscy oddają swoje sekcje do repo. Osoba 2 składa raport.     |
| Sob-Niedz    | Wzajemne czytanie, drobne poprawki, **spotkanie**: każdy w 5 min opowiada resztę, pytamy się nawzajem o szczegóły (przygotowanie do obrony). |
| Wt 3.06      | Oddanie raportu.                                                |

## Zasady wspólne

- Branch per osoba (`infra/`, `arch/`, `stats/`, `validation/`), merge przez PR.
- Każdy commit z sensownym opisem, nie „update".
- Jeśli ktoś się blokuje >2h na jednym problemie — pisze na grupę, nie siedzi w cichu.
- **Każdy musi rozumieć całość**, nie tylko swoją część. Na obronie zapytają każdego o cokolwiek.

---

# 🔧 OSOBA 1 — Infrastruktura (Hadoop w Dockerze)

## Twoja misja
Postawić **realny ekosystem Hadoop w Dockerze**: HDFS + Spark + MongoDB + opcjonalnie
HBase. Cały potok ma realnie działać przez HDFS — Spark czyta z `hdfs://...`,
nie z dysku lokalnego. Udokumentować wersje, liczbę kontenerów, sposób uruchomienia.

## Czemu to ważne
Komentarz prowadzącego wprost: *„brak informacji na ilu maszynach/kontenerach
jest realizowane środowisko ani w jaki sposób cluster jest zarządzany".*
Bez tego raport końcowy znów zarobi punktów karnych — to twoja sekcja jest
fundamentem oceny infrastrukturalnej.

## Co masz dostarczyć (kryteria "skończone")
1. `docker-compose.yml` w repo, który wstaje jedną komendą (`docker compose up -d`).
2. Działający HDFS (NameNode + min. 2 DataNode jako osobne kontenery).
3. Spark, który czyta dane z `hdfs://` i zapisuje wynik z powrotem do HDFS.
4. MongoDB w tym samym compose (zastępuje obecne ręczne `docker run`).
5. (Bonus) HBase z dwoma kolumnami: cena + generacja PV.
6. Plik `INFRA.md` z: wersjami wszystkich narzędzi, liczbą kontenerów,
   schematem sieciowym, komendami uruchomienia i wyłączenia, znanymi problemami.
7. Skrypt `migrate_to_hdfs.py`, który bierze obecne `data/raw/*.json` i wrzuca do HDFS.
8. ETL (`etl_spark.py`) zaktualizowany: input z HDFS, output do HDFS (Parquet).

## Krok po kroku

### Krok 1 (poniedziałek rano) — gotowy stack zamiast pisania od zera
NIE pisz Dockerfile'ów ręcznie. Weź gotowy obraz. Sprawdzone opcje:
- `apache/hadoop` (oficjalny obraz Apache)
- `bde2020/hadoop-namenode`, `bde2020/hadoop-datanode` (Big Data Europe — popularny w nauce)
- `bitnami/spark` do Sparka

Najszybsza droga: znajdź gotowy `docker-compose.yml` na GitHubie (szukaj
„hadoop spark docker compose"), sklonuj, dostosuj, opisz. To NIE jest oszustwo —
to klocek do złożenia, a wartością jest złożenie i opis, nie pisanie kontenerów od zera.

### Krok 2 (poniedziałek po południu) — sprawdź że HDFS żyje
- `docker compose up -d` wstaje bez błędów
- `docker exec namenode hdfs dfsadmin -report` pokazuje min. 2 DataNody jako "Live"
- Wejście na NameNode UI (port 9870) w przeglądarce pokazuje status
- Zrób screen do `INFRA.md`

### Krok 3 (wtorek) — wgranie danych do HDFS
- `docker exec namenode hdfs dfs -mkdir -p /pv-bigdata/raw`
- Przekopiuj `data/raw/*.json` do kontenera, potem do HDFS przez `hdfs dfs -put`
- Sprawdź: `hdfs dfs -ls /pv-bigdata/raw` — widać 3 pliki
- Napisz to jako skrypt `migrate_to_hdfs.py`, żeby było odtwarzalne

### Krok 4 (wtorek/środa) — Spark czyta z HDFS
- Zaktualizuj `etl_spark.py`: zamiast ścieżek lokalnych użyj `hdfs://namenode:9000/pv-bigdata/raw/...`
- Wynik zapisuj do `hdfs://namenode:9000/pv-bigdata/processed/merged.parquet`
- Odpal, sprawdź że plik Parquet jest w HDFS (`hdfs dfs -ls /pv-bigdata/processed`)

### Krok 5 (środa) — MongoDB do compose
- Przenieś istniejący kontener MongoDB do `docker-compose.yml`
- Zaktualizuj `load_to_mongo.py` jeśli trzeba (port może się zmienić)

### Krok 6 (czwartek) — opcjonalnie HBase
Jeśli wszystko powyższe działa i masz czas: dorzuć HBase. To jeden serwis więcej
w compose + napisać prosty skrypt wrzucający szeregi czasowe do HBase. Jeśli się
nie zmieści w czwartek — zostaw, pierwsze 5 kroków jest ważniejsze niż HBase.

### Krok 7 (czwartek wieczór) — `INFRA.md`
Co musi tam być:
- Tabela: kontener | obraz | wersja | rola | port
- Diagram sieci między kontenerami (może być prosty ASCII)
- Sekcja "Uruchomienie od zera" (kroki dla nowej osoby)
- Sekcja "Znane problemy" (co cię męczyło i jak rozwiązałeś)
- Dlaczego Docker a nie VM (krócej, łatwiej reprodukowalne, jeden plik konfiguracji)

## Czego potrzebujesz od innych
- Osoba 3 powie ci, czy ETL po zmianie na HDFS daje te same wyniki co wcześniej
  (powinien — same dane, inna ścieżka)
- Osoba 4 będzie potrzebowała działającego pipeline do testów stabilności

## Pułapki, na które uważaj
- **Pamięć Dockera**: Hadoop ssie RAM. Sprawdź `docker stats` — jeśli masz
  <8 GB wolnego, ogranicz heap NameNode i Spark executor.
- **Adresowanie kontenerów**: w sieci Dockera `localhost` to nie host, tylko sam
  kontener. Spark do HDFS musi adresować `hdfs://namenode:9000`, nie `localhost`.
- **Permissions HDFS**: domyślnie HDFS ma użytkownika `root` lub `hadoop`. Jak
  Spark pisze jako inny user, dostajesz `Permission denied`. Najprościej:
  `hdfs dfs -chmod -R 777 /pv-bigdata` (na potrzeby projektu OK, prod nie).

## Termin
- Krok 1-2 (HDFS działa): **wtorek wieczór**
- Krok 3-5 (cały pipeline na HDFS): **środa wieczór**
- Krok 6-7 (HBase + dokumentacja): **piątek**

---

# 📐 OSOBA 2 — Architektura i diagram potoku

## Twoja misja
Napisać **rozszerzoną sekcję architektury** w raporcie końcowym i narysować
**diagram potoku danych**. Skoordynować z Osobą 1, żeby opis był zgodny
z tym, co realnie postawiła. Złożyć finalny raport ze wszystkich sekcji.

## Czemu to ważne
Komentarz prowadzącego: *„Bardzo pobieżnie opisana architektura, brak wykresu
architektury, brak opisania wersji narzędzi."* To trzy konkretne braki, które
musisz pokryć.

## Co masz dostarczyć
1. **Diagram architektury** (PNG/SVG do wklejenia w raport). Pokazuje:
   API PSE/PVGIS → skrypty ingestion → HDFS → Spark ETL → wynik (Parquet w HDFS
   + MongoDB + opcjonalnie HBase) → analiza statystyczna (matplotlib).
2. **Sekcja "Architektura i infrastruktura"** w raporcie (~1.5 strony):
   - Tabela wersji wszystkich narzędzi (od Osoby 1)
   - Tabela kontenerów (od Osoby 1)
   - Opis przepływu danych krok po kroku
   - Uzasadnienie wyboru (czemu Docker a nie VM, czemu MongoDB obok HDFS)
3. **Zaktualizowana sekcja "Proces ETL"**: konkretne kroki, nie ogólniki.
4. **Złożony raport końcowy** w LaTeX/Word/Markdown — zbierasz sekcje od
   wszystkich, formatujesz, czytasz całość pod kątem spójności.

## Krok po kroku

### Krok 1 (poniedziałek) — diagram
Narzędzie: draw.io (darmowe, online, eksport do PNG), albo Mermaid jeśli wolisz
kod. Pokaż:
- 3 źródła danych po lewej (PSE RCE, PSE Generacja, PVGIS) — różne kolory
- Strzałki ingestion przez skrypty Python
- Środek: HDFS jako Data Lake (z folderami raw/ i processed/)
- Apache Spark jako silnik ETL
- Po prawej: trzy "konsumenci" (MongoDB do dokumentów, opcjonalnie HBase do
  szeregów, matplotlib do wykresów)
- Cała architektura w ramce „Docker — N kontenerów"
- Wersje narzędzi w legendzie

Pierwszą wersję zrób dziś na podstawie tego, co już wiemy. Zaktualizujesz
szczegóły, gdy Osoba 1 da ci finalne wersje.

### Krok 2 (wtorek-środa) — pisanie sekcji architektury
Pisz na bieżąco, gdy Osoba 1 dostarcza informacje. Struktura:
1. Omówienie wysokopoziomowe (3-4 zdania + diagram)
2. Komponenty: dla każdego (HDFS, Spark, MongoDB) — wersja, rola w potoku,
   konfiguracja, ile kontenerów
3. Sieć i orkiestracja: Docker Compose, dlaczego ta forma
4. Przepływ danych krok po kroku (od API do wyniku)
5. Decyzje projektowe i ich uzasadnienie

**Pisz konkretnie, nie ogólnikami.** Zamiast „dane trafiają do HDFS" — „Skrypt
fetch_pse.py odpytuje API, zapisuje JSON do `/pv-bigdata/raw/pse_rce.json` w HDFS
przez komendę `hdfs dfs -put`. Rozmiar pliku: X MB, replikacja: Y."

### Krok 3 (czwartek) — aktualizacja opisu ETL
Komentarz prowadzącego nie czepiał się ETL bezpośrednio, ale przy okazji
rozbudowy sekcji architektury — dopisz, że ETL działa **na HDFS**, nie na plikach
lokalnych (to istotna różnica względem poprzedniego raportu). Krok po kroku
z odniesieniem do diagramu.

### Krok 4 (piątek) — składanie raportu
Zbierasz od wszystkich:
- Osoba 1: tabela wersji, opis kontenerów, zrzuty `INFRA.md`
- Osoba 3: sekcja analizy danych i statystyki, wykresy
- Osoba 4: sekcja walidacji/stabilności + wnioski techniczne

Sklejasz w jeden dokument, ujednolicasz styl, czytasz całość. Struktura raportu
końcowego — patrz sekcja na końcu tego dokumentu.

### Krok 5 (weekend) — czytanie i poprawki
Każdy czyta raport. Ty zbierasz komentarze i wprowadzasz.

## Czego potrzebujesz od innych
- Osoba 1: wersje narzędzi, liczba kontenerów, opis sieci, `INFRA.md`
- Osoba 3 i 4: ich gotowe sekcje do złożenia

## Pułapki
- **Nie wymyślaj infrastruktury.** Jeśli Osoba 1 postawiła 2 DataNody, pisz
  „2 DataNody", nie „3-6". Komentarz prowadzącego pokazał, że łapią rozbieżności.
- **Diagram > tekst.** Komisja czyta szybko. Czytelny diagram tłumaczy więcej
  niż akapit opisu. Niech będzie czytelny i podpisany.
- **Nie zostawiaj składania na ostatnią chwilę.** Piątek wieczór nie jest dobry
  na pierwszy raz, gdy widzisz wszystkie sekcje razem.

## Termin
- Pierwszy szkic diagramu: **poniedziałek wieczór**
- Pierwsza wersja sekcji architektury: **środa**
- Pełen zlepiony raport: **piątek wieczór**

---

# 📊 OSOBA 3 — Analiza danych i statystyka

## Twoja misja
Uzupełnić raport o **rzetelną analizę danych**: rozkłady statystyczne,
braki w danych, uzasadnienie wyboru cech, przykładowe rekordy. Komentarz
prowadzącego uderza tu mocno — to twoja sekcja musi nadrobić.

## Czemu to ważne
Trzy konkretne zarzuty: *„nie ma napisane w jaki sposób zostały wybrane kluczowe
cechy, dlaczego akurat te? Ani kluczowe cechy, ani w sumie żadne inne, nie są
zbadane — jaki jest ich rozkład statystyczny? Czy mamy braki w danych?
Brak pokazanych przykładowych danych."*

## Co masz dostarczyć
1. **Sekcja "Eksploracyjna analiza danych" (EDA)** w raporcie (~2 strony):
   - Tabela przykładowych rekordów (10-15 wierszy z gotowego zbioru analitycznego)
   - Statystyki opisowe dla każdej cechy (tabela: średnia, mediana, std, min, Q1,
     Q3, max, count, missing)
   - Analiza braków: ile, gdzie, dlaczego, jak obsłużone
   - Histogramy/wykresy rozkładu dla każdej cechy
   - Uzasadnienie wyboru cech (czemu te, a nie inne)
2. **Notebook lub skrypt** `eda.py` w repo, który generuje wszystkie te wykresy
   i tabelki — żeby była powtarzalność.
3. **Aktualizacja wykresów** korelacji (te z poprzedniego raportu) — zostają,
   ale dodaj do nich opis metodologii.

## Krok po kroku

### Krok 1 (poniedziałek) — pobranie aktualnego zbioru analitycznego
Pracujesz na pliku Parquet, który Spark wypluwa (`merged.parquet`, 744 rekordy).
Jeśli go nie masz lokalnie — z repo lub od Osoby 1. NIE musisz czekać na Hadoopa,
możesz pracować na obecnej wersji Parqueta — gdy Osoba 1 zmieni źródło danych
na HDFS, Parquet powinien wyjść identyczny.

```python
import pandas as pd
df = pd.read_parquet('data/processed/merged.parquet')
```

### Krok 2 (poniedziałek-wtorek) — statystyki opisowe
Dla każdej kolumny (`rce_pln`, `irradiance_wm2`, `temp_c`, `pv_mw`, `demand_mw`):
```python
df.describe()
df.isnull().sum()
```
Przygotuj tabelę do raportu (LaTeX/Markdown). Dla każdej cechy napisz 1-2 zdania
interpretacji: co znaczy wartość mediany, co znaczy rozstęp, czy są outliery.

### Krok 3 (wtorek) — analiza braków
- Ile rekordów ma brakujące wartości w którejś kolumnie?
- Czy są wzorce (np. wszystkie braki w nocy)?
- Jak ETL je obsłużył (dropuje, imputuje, zostawia)?
- Czy to wpływa na wyniki analizy?

To jest **krytyczna sekcja** — komentarz wprost pytał o braki.

### Krok 4 (wtorek-środa) — histogramy i rozkłady
Dla każdej cechy: histogram + box plot. Krótki komentarz: rozkład normalny?
prawoskośny? bimodalny? Czemu (np. cena RCE ma długi prawy ogon — bo czasem
są skoki cenowe wieczorem)?

Użyj `matplotlib` lub `seaborn`, zapisz jako PNG.

### Krok 5 (środa) — uzasadnienie wyboru cech
Napisz wprost (1 akapit), DLACZEGO te a nie inne cechy:
- `rce_pln` — zmienna celu, cena, którą chcemy wyjaśnić
- `irradiance_wm2` (nasłonecznienie) i `pv_mw` (gen. PV) — kluczowe hipotezy:
  dużo słońca → dużo prądu z PV → niska cena
- `temp_c` — zmienna kontrolna; w lecie temperatura koreluje z popytem (klimatyzacja)
- `demand_mw` — zmienna kontrolna; popyt sam w sobie wpływa na cenę

Wymień też cechy, które ODRZUCIŁEŚ i czemu (np. wiatr `wi` — uwzględnijcie
w wnioskach jako kierunek na przyszłość, bo komentarz prowadzącego wytknął
„ignorujemy farmy wiatrowe").

### Krok 6 (środa wieczór) — przykładowe dane
Komentarz: „brak pokazanych przykładowych danych". Wklej do raportu tabelę
10-15 wierszy z gotowego zbioru analitycznego (wybierz losowo lub
chronologicznie). Niech widać: datę, godzinę, cenę, nasłonecznienie, PV, temp, popyt.

### Krok 7 (czwartek) — przekazanie Osobie 2
Twoja sekcja gotowa, wysyłasz Osobie 2 do złożenia raportu. Wszystkie wykresy
jako PNG, tabele w Markdown lub LaTeX (cokolwiek wolicie).

## Czego potrzebujesz od innych
- Osoba 1: jak ETL na HDFS daje wynik, sprawdź czy Parquet jest identyczny.
  Jeśli inny — wytropcie czemu razem.

## Pułapki
- **Nie wymyślaj statystyk.** Wszystko z `pandas`, kod w repo.
- **Brak danych nie znaczy, że nie ma o czym pisać.** Jeśli ETL czyści NaN-y,
  napisz to (ile usunął, czemu). Komentarz prowadzącego mówi o braki — to
  znaczy, że spodziewa się rzetelnej dyskusji, nie zerowych braków.
- **Wykresy podpisuj.** Każdy musi mieć tytuł, etykiety osi, jednostki.

## Termin
- Statystyki + braki: **wtorek wieczór**
- Histogramy + uzasadnienie cech + przykładowe dane: **czwartek po południu**

---

# 🧪 OSOBA 4 — Walidacja, stabilność i wnioski techniczne

## Twoja misja
Sprawdzić **stabilność i powtarzalność** całego pipeline'u, opisać to w raporcie,
napisać **rozszerzone wnioski techniczne** o doborze stosu.

## Czemu to ważne
Komentarze prowadzącego:
- *„'Zbudowany przez nas potok danych sprawdza się w praktyce i działa stabilnie' —
  w jaki sposób została sprawdzona stabilność potoku? Czy działał nieprzerwanie
  przez X czasu? Jeżeli tak, to warto to opisać."*
- *„Jaki wniosek płynie z wybranego zestawu narzędzi? Czy integracja między nimi
  nie stanowiła problemu? Czy Spark bez problemu radził sobie ze wszystkimi
  rodzajami danych?"*

To są dwa konkretne braki, które ty musisz pokryć.

## Co masz dostarczyć
1. **Skrypt testowy** `test_pipeline_stability.sh` lub `.py` — odpala cały
   pipeline N razy, mierzy czasy, sprawdza poprawność wyników.
2. **Tabela wyników testu** w raporcie: każdy run, czas, status, hash wyniku.
3. **Sekcja "Walidacja i stabilność"** w raporcie (~1 strona).
4. **Rozszerzona sekcja "Wnioski techniczne i dobór narzędzi"** w raporcie
   (~1 strona) — co działało, co nie, jakie były tarcia integracyjne.

## Krok po kroku

### Krok 1 (wtorek-środa) — wejście w gotowe środowisko
Czekasz, aż Osoba 1 ma działający pipeline na HDFS. Twoje zadanie wymaga
działającego stosu — nie blokuj się na pisaniu testów, zanim jest co testować.

Co możesz robić wcześniej, równolegle: zbieraj notatki od Osoby 1 i 3
o problemach, na które natrafiły. To materiał na wnioski techniczne.

### Krok 2 (środa-czwartek) — projekt testu stabilności
Plan: odpalić pełen pipeline (od pobrania danych do wynikowego Parqueta)
**5 razy z rzędu**. Dla każdego runa zmierz:
- Czas wykonania (od `docker compose up` do zapisania Parqueta)
- Czy wszystkie kontenery dotrwały (nie padały, nie restartowały się)
- Hash wynikowego Parqueta (`md5sum merged.parquet`) — powinien być identyczny
- Liczba rekordów w wyniku — też identyczna
- Zużycie RAM (`docker stats` w trakcie)

Zapisz wyniki do tabeli.

### Krok 3 (czwartek) — analiza wyników
- Czy czasy były stabilne (mała wariancja)?
- Czy wyniki były powtarzalne (te same hashe)?
- Czy coś padało albo dziwnie się zachowywało?
- Jeśli były niestabilności — opisz je, nie ukrywaj. To wartość.

### Krok 4 (czwartek-piątek) — wnioski techniczne
Napisz uczciwie i szczegółowo. Punkty do poruszenia:
- **HDFS jako Data Lake**: czy się sprawdza dla naszej skali? Czy nie jest overkill?
  (Tu ważne: nasze dane są małe; HDFS to demonstracja zdolności, nie konieczność)
- **Spark na małych danych**: czy efekty Sparka jak partitioning, lazy evaluation
  były widoczne? Czy `pandas` na 744 wierszach nie byłby szybszy?
- **JSON o zmiennej strukturze**: PSE ma jedne pola, PVGIS inne. Jak Spark sobie
  z tym poradził? Czy musieliście definiować schemat?
- **Integracja Spark ↔ MongoDB**: jeśli używaliście konektora `mongo-spark`,
  jakie były problemy? Wersje? Sterowniki?
- **Format czasu**: PVGIS ma `20230101:0010`, PSE ma `2024-06-14 00:15:00`.
  Jak rozwiązaliście?
- **Co byście zmienili, gdybyście robili to od nowa?** (Komisja to lubi —
  pokazuje refleksję)

### Krok 5 (piątek) — przekazanie Osobie 2
Sekcja walidacji + sekcja wniosków technicznych → Osoba 2 wkłada do raportu.

## Czego potrzebujesz od innych
- Osoba 1: działający pipeline, dostęp do kontenerów, notatki o problemach
- Osoba 3: charakter danych (czy są NaN-y, jak duża wariancja w wynikach)

## Pułapki
- **Stabilność = powtarzalność, nie tylko "nie padło".** Jeśli pipeline daje
  inny wynik za każdym razem, to nie jest stabilny, nawet jeśli nie pada.
- **Nie pisz „działa stabilnie" bez dowodu.** Komentarz prowadzącego dokładnie
  tego się czepił. Daj liczby: 5 runów, czasy 12-14 sekund, identyczny hash.
- **Wnioski techniczne to nie pochwała własna.** Pisz też o tym, co poszło źle.
  To buduje wiarygodność raportu bardziej niż „wszystko świetnie".

## Termin
- Test stabilności odpalony: **czwartek wieczór**
- Sekcje gotowe do raportu: **piątek wieczór**

---

# 📝 Struktura raportu końcowego (dla Osoby 2)

Propozycja, można dopasować:

1. **Streszczenie** (~3-5 zdań)
2. **Wprowadzenie / omówienie tematyki** (zostaje z poprzedniego raportu, lekko poprawione)
3. **Architektura i infrastruktura** ← Osoba 2
   - Diagram potoku
   - Tabela wersji narzędzi
   - Tabela kontenerów
   - Opis przepływu
4. **Proces ETL** ← Osoba 2 (+ aktualizacja co zmieniło Osoba 1)
5. **Dane: pobieranie, charakterystyka, EDA** ← Osoba 3
   - Źródła
   - Przykładowe rekordy
   - Statystyki opisowe
   - Braki danych
   - Uzasadnienie wyboru cech
6. **Analiza korelacyjna** (zostaje z poprzedniego raportu — Osoba 3 może odświeżyć)
7. **Walidacja i stabilność pipeline'u** ← Osoba 4
8. **Wnioski** — podzielone na:
   - Wnioski merytoryczne (zostają z poprzedniego: krzywa kaczki, r = −0,50)
   - Wnioski techniczne ← Osoba 4 (dobór narzędzi, tarcia integracyjne)
   - Ograniczenia (uczciwie)
   - Kierunki rozwoju (Reddit, lepsza pogoda 2024, farmy wiatrowe, HBase)

Łącznie ~6-8 stron. Dokładny limit — sprawdźcie w wymaganiach kursu.
