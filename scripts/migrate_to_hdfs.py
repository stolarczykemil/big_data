"""
migrate_to_hdfs.py
Wgrywa pliki data/raw/*.json do HDFS przez kontener namenode.

Wymagania:
  - docker compose up -d (namenode musi być w stanie Running)
  - polecenie `docker` dostępne w PATH

Użycie:
  python scripts/migrate_to_hdfs.py
"""

import subprocess
import sys
from pathlib import Path

BASE = Path(__file__).parent.parent
RAW_DIR = BASE / "data" / "raw"
HDFS_RAW = "/pv-bigdata/raw"
NAMENODE = "namenode"


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    print("  $", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.stdout.strip():
        print(result.stdout.rstrip())
    if result.returncode != 0:
        print(f"BŁĄD (kod {result.returncode}): {result.stderr.rstrip()}", file=sys.stderr)
        if check:
            sys.exit(result.returncode)
    return result


def namenode_alive() -> bool:
    r = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", NAMENODE],
        capture_output=True, text=True,
    )
    return r.stdout.strip() == "true"


def main() -> None:
    if not namenode_alive():
        print(f"Kontener '{NAMENODE}' nie działa. Uruchom: docker compose up -d")
        sys.exit(1)

    json_files = sorted(RAW_DIR.glob("*.json"))
    if not json_files:
        print(f"Brak plików JSON w {RAW_DIR}")
        sys.exit(1)

    print(f"Znaleziono {len(json_files)} plik(ów) do wgrania:")
    for f in json_files:
        print(f"  {f.name}  ({f.stat().st_size / 1024:.0f} kB)")

    print(f"\n[1/3] Tworzę katalog {HDFS_RAW} w HDFS …")
    run(["docker", "exec", NAMENODE, "hdfs", "dfs", "-mkdir", "-p", HDFS_RAW])

    print(f"\n[2/3] Ustawiam uprawnienia (chmod 777) na /pv-bigdata …")
    run(["docker", "exec", NAMENODE, "hdfs", "dfs", "-chmod", "-R", "777", "/pv-bigdata"])

    print(f"\n[3/3] Wgrywam pliki …")
    for f in json_files:
        container_tmp = f"/tmp/{f.name}"
        print(f"\n  ↦  {f.name}")
        # Kopia pliku lokalnego do kontenera
        run(["docker", "cp", str(f), f"{NAMENODE}:{container_tmp}"])
        # Przeniesienie z kontenera do HDFS (flaga -f = nadpisz)
        run(["docker", "exec", NAMENODE,
             "hdfs", "dfs", "-put", "-f", container_tmp, f"{HDFS_RAW}/{f.name}"])

    print("\n[OK] Pliki w HDFS:")
    run(["docker", "exec", NAMENODE, "hdfs", "dfs", "-ls", "-h", HDFS_RAW])
    print("\nMigracja zakończona pomyślnie.")


if __name__ == "__main__":
    main()
