import os
from pathlib import Path
import duckdb
import pandas as pd
from deltalake import DeltaTable


def print_section(title: str) -> None:
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def inspect_duckdb_metadata(catalog_path: Path) -> None:
    print_section("1. DUCKDB METADATEN-KATALOG")
    if not catalog_path.exists():
        print(f"Katalog nicht gefunden: {catalog_path}")
        return

    con = duckdb.connect(str(catalog_path), read_only=True)
    tables = [
        row[0]
        for row in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY table_name"
        ).fetchall()
    ]

    if not tables:
        print("Keine Tabellen im Katalog vorhanden.")
        con.close()
        return

    for tbl in tables:
        print(f"\n--- Tabelle: {tbl} ---")
        df = con.execute(f"SELECT * FROM {tbl}").df()
        if df.empty:
            print("(leer)")
        else:
            print(df.to_string(index=False))

    con.close()


def inspect_delta_tables(bronze_root: Path) -> None:
    print_section("2. DELTALAKE TABELLEN, LOGS & DATEN (BRONZE)")
    if not bronze_root.exists():
        print(f"Bronze-Ordner nicht gefunden: {bronze_root}")
        return

    table_dirs = sorted([p for p in bronze_root.iterdir() if p.is_dir()])
    if not table_dirs:
        print("Keine Bronze-Tabellenordner gefunden.")
        return

    for tdir in table_dirs:
        print(f"\n>>> Bronze-Ordner: {tdir} <<<")
        if not DeltaTable.is_deltatable(str(tdir)):
            print("Kein gültiges Delta-Table-Verzeichnis.")
            continue

        dt = DeltaTable(str(tdir))

        # Aktuelle Version & Dateien
        print(f"Aktuelle Delta-Version: {dt.version()}")
        print(f"Aktive Parquet-Dateien: {dt.file_uris()}")

        # Schema aus Delta-Metadaten
        print("\n[Schema aus DeltaTable]")
        for field in dt.schema().fields:
            print(f"  - {field.name}: {field.type} (nullable={field.nullable})")

        # Commit-Historie aus _delta_log
        print("\n[Delta Commit-Historie]")
        try:
            history = dt.history()
            for entry in history:
                version = entry.get("version")
                ts = entry.get("timestamp")
                op = entry.get("operation")
                params = entry.get("operationParameters")
                print(f"  v{version} | ts={ts} | op={op} | params={params}")
        except Exception as exc:
            print(f"  Historie nicht lesbar: {exc}")

        # Log-Dateien im _delta_log Ordner auflisten
        delta_log_dir = tdir / "_delta_log"
        if delta_log_dir.exists():
            log_files = sorted([p.name for p in delta_log_dir.iterdir()])
            print(f"\n[_delta_log Dateien ({len(log_files)})]: {log_files}")

        # Daten selbst auslesen (via DuckDB über Arrow-Dataset, um DeprecationWarning zu vermeiden)
        print("\n[Aktuelle Daten in der Tabelle]")
        arrow_ds = dt.to_pyarrow_dataset()
        df_data = duckdb.arrow(arrow_ds).df()
        print(f"Zeilen gesamt: {len(df_data)}, Spalten: {len(df_data.columns)}")
        if not df_data.empty:
            print(df_data.to_string(index=False))


def inspect_raw_files(files_dir: Path) -> None:
    print_section("3. AUSGANGSDATEIEN IN /files")
    if not files_dir.exists():
        print(f"Ordner nicht gefunden: {files_dir}")
        return

    files = sorted(files_dir.glob("*.parquet"))
    for fp in files:
        df = pd.read_parquet(fp)
        min_ts = df["_ingested_at"].min() if "_ingested_at" in df.columns else None
        max_ts = df["_ingested_at"].max() if "_ingested_at" in df.columns else None
        print(
            f"  - {fp.name}: {len(df)} Zeilen, Spalten={list(df.columns)} | "
            f"_ingested_at=[{min_ts} .. {max_ts}]"
        )


def run_inspection(
    platform_root: Path = Path("data_platform"),
    files_dir: Path = Path("files"),
) -> None:
    inspect_raw_files(files_dir)
    inspect_duckdb_metadata(platform_root / "metadata" / "platform_catalog.duckdb")
    inspect_delta_tables(platform_root / "bronze")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "inspect" else Path.cwd()
    os.chdir(root_directory)

    run_inspection()