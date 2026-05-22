import os
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

# Konfiguracja ścieżek zgodnie z architekturą projektu
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARQUET_PATH = os.path.join(BASE, "data", "processed", "merged.parquet")
OUT_DIR = os.path.join(BASE, "reports") # Zapiszemy tu wykresy i tekst

os.makedirs(OUT_DIR, exist_ok=True)

print("=== [1/4] Wczytywanie danych ===")
# Pandas bez problemu czyta foldery .parquet jako pojedynczy DataFrame
df = pd.read_parquet(PARQUET_PATH)

print(f"Wczytano {len(df)} rekordów. Rozpoczynam analizę...")

# Ustawienie stylu wykresów
sns.set_theme(style="whitegrid")

print("=== [2/4] Obliczanie korelacji ===")
# Liczymy korelacje Pearsona
corr_rce_irradiance = df['rce_pln'].corr(df['irradiance_wm2'])
corr_rce_pv_gen = df['rce_pln'].corr(df['pv_mw'])
corr_pv_irradiance = df['pv_mw'].corr(df['irradiance_wm2'])

print("=== [3/4] Generowanie wykresów (PNG) ===")

# Wykres 1: Przebieg czasowy w wybranym tygodniu (Cena vs Nasłonecznienie)
# Bierzemy pierwsze 7 dni (24h * 7 = 168 rekordów) dla czytelności
df_week = df.head(168).copy()
fig, ax1 = plt.subplots(figsize=(12, 6))

color = 'tab:red'
ax1.set_xlabel('Czas (Godziny w 1. tygodniu lipca)')
ax1.set_ylabel('Cena RCE [PLN/MWh]', color=color)
ax1.plot(df_week['timestamp'], df_week['rce_pln'], color=color, linewidth=2, label='Cena RCE')
ax1.tick_params(axis='y', labelcolor=color)

ax2 = ax1.twinx()  
color = 'tab:orange'
ax2.set_ylabel('Nasłonecznienie [W/m2]', color=color)  
ax2.fill_between(df_week['timestamp'], df_week['irradiance_wm2'], color=color, alpha=0.3, label='Nasłonecznienie')
ax2.tick_params(axis='y', labelcolor=color)

plt.title('Przebieg cen energii RCE oraz nasłonecznienia w 1. tygodniu lipca')
fig.tight_layout()
plt.savefig(os.path.join(OUT_DIR, "01_time_series_rce_vs_irradiance.png"), dpi=300)
plt.close()

# Wykres 2: Scatter plot (Zależność: Cena RCE a Nasłonecznienie)
plt.figure(figsize=(8, 6))
sns.regplot(data=df, x='irradiance_wm2', y='rce_pln', scatter_kws={'alpha':0.5, 'color':'orange'}, line_kws={'color':'red'})
plt.title(f'Korelacja: Cena vs Nasłonecznienie (r = {corr_rce_irradiance:.2f})')
plt.xlabel('Nasłonecznienie [W/m2]')
plt.ylabel('Cena RCE [PLN/MWh]')
plt.savefig(os.path.join(OUT_DIR, "02_scatter_rce_vs_irradiance.png"), dpi=300)
plt.close()

# Wykres 3: Średni dobowy profil (Kanibalizacja cenowa)
# Grupujemy po godzinie, aby zobaczyć, co średnio dzieje się o danej porze dnia
daily_profile = df.groupby('hour')[['rce_pln', 'pv_mw']].mean().reset_index()

fig, ax1 = plt.subplots(figsize=(10, 6))
ax1.bar(daily_profile['hour'], daily_profile['pv_mw'], color='gold', alpha=0.6, label='Średnia generacja PV')
ax1.set_xlabel('Godzina (0-23)')
ax1.set_ylabel('Średnia generacja PV [MW]', color='darkgoldenrod')
ax1.tick_params(axis='y', labelcolor='darkgoldenrod')
ax1.set_xticks(range(0, 24))

ax2 = ax1.twinx()
ax2.plot(daily_profile['hour'], daily_profile['rce_pln'], color='darkred', marker='o', linewidth=2.5, label='Średnia cena RCE')
ax2.set_ylabel('Średnia cena RCE [PLN/MWh]', color='darkred')
ax2.tick_params(axis='y', labelcolor='darkred')

plt.title('Średni profil dobowy: Generacja PV vs Cena (Efekt „Krzywej Kaczki”)')
fig.tight_layout()
plt.savefig(os.path.join(OUT_DIR, "03_daily_profile.png"), dpi=300)
plt.close()

# Wykres 4: Macierz korelacji głównych zmiennych
plt.figure(figsize=(8, 6))
corr_matrix = df[['rce_pln', 'irradiance_wm2', 'temp_c', 'pv_mw', 'demand_mw']].corr()
sns.heatmap(corr_matrix, annot=True, cmap='coolwarm', vmin=-1, vmax=1, fmt=".2f")
plt.title('Macierz korelacji wybranych zmiennych')
plt.tight_layout()
plt.savefig(os.path.join(OUT_DIR, "04_correlation_heatmap.png"), dpi=300)
plt.close()

print("=== [4/4] Generowanie raportu tekstowego ===")
report_path = os.path.join(OUT_DIR, "raport_analiza.txt")
with open(report_path, 'w', encoding='utf-8') as f:
    f.write("=== RAPORT: WSTĘPNA ANALIZA DANYCH PSE + PVGIS (Lipiec) ===\n\n")
    f.write(f"Zbadano próbkę danych obejmującą {len(df)} godzinnych obserwacji.\n\n")
    
    f.write("1. KLUCZOWE KORELACJE (Współczynnik Pearsona):\n")
    f.write(f" - Cena RCE vs Nasłonecznienie (PVGIS): {corr_rce_irradiance:.2f}\n")
    f.write(f" - Cena RCE vs Rzeczywista generacja PV (PSE): {corr_rce_pv_gen:.2f}\n")
    f.write(f" - Rzeczywista generacja PV vs Nasłonecznienie (Model PVGIS): {corr_pv_irradiance:.2f}\n\n")
    
    f.write("2. WNIOSKI Z ANALIZY:\n")
    f.write(" - Korelacja między ceną (RCE) a generacją PV jest ujemna. Oznacza to zjawisko tzw. kanibalizacji cenowej OZE:\n")
    f.write("   w godzinach najwyższej produkcji ze słońca (środek dnia), nadpodaż taniej energii drastycznie obniża ceny hurtowe na rynku.\n")
    f.write(" - Średni profil dobowy (wykres 03) wyraźnie ukazuje kształt tzw. 'krzywej kaczki' (duck curve). Najniższe ceny notowane są ok. godz. 12:00-14:00, podczas gdy najwyższe wieczorem (szczyt zapotrzebowania, spadek generacji PV).\n")
    f.write(" - Istnieje bardzo silna korelacja między teoretycznym nasłonecznieniem z PVGIS a faktyczną generacją raportowaną przez PSE, co potwierdza wysoką jakość połączonego zbioru danych.\n")

print(f"\nGotowe! Wyniki zapisano w folderze: {OUT_DIR}")