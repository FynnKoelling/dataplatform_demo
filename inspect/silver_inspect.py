import os
from pathlib import Path
import duckdb
from deltalake import DeltaTable


def print_section(title: str) -> None:
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def read_delta_df(table_dir: Path):
    """Liest eine Delta-Tabelle über Arrow/DuckDB ohne DeprecationWarning."""
    dt = DeltaTable(str(table_dir))
    return duckdb.arrow(dt.to_pyarrow_dataset()).df(), dt.version()


def inspect_silver_tables(silver_root: Path) -> None:
    print_section("1. SILVER DATA VAULT 2.0 TABELLEN (DELTALAKE)")
    if not silver_root.exists():
        print(f"Silver-Ordner nicht gefunden: {silver_root}")
        return

    sections = [
        ("HUBS", silver_root / "hubs"),
        ("LINKS", silver_root / "links"),
        ("SATELLITES", silver_root / "satellites"),
    ]

    for label, section_dir in sections:
        print(f"\n--- {label} ---")
        if not section_dir.exists():
            print("(Ordner nicht vorhanden)")
            continue

        table_dirs = sorted([p for p in section_dir.iterdir() if p.is_dir()])
        if not table_dirs:
            print("(keine Tabellen vorhanden)")
            continue

        for tdir in table_dirs:
            print(f"\n>>> {tdir.name} ({tdir}) <<<")
            if not DeltaTable.is_deltatable(str(tdir)):
                print("Kein gültiges Delta-Table-Verzeichnis.")
                continue

            df, version = read_delta_df(tdir)
            print(f"Delta-Version: v{version} | Zeilen: {len(df)} | Spalten: {list(df.columns)}")
            if not df.empty:
                print(df.to_string(index=False))


def inspect_silver_lineage(catalog_path: Path) -> None:
    print_section("2. SILVER LINEAGE IN DUCKDB")
    if not catalog_path.exists():
        print(f"Katalog nicht gefunden: {catalog_path}")
        return

    con = duckdb.connect(str(catalog_path), read_only=True)
    tables = {
        row[0]
        for row in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
    }

    if "column_lineage" not in tables:
        print("Tabelle 'column_lineage' nicht gefunden.")
        con.close()
        return

    df_lineage = con.execute(
        """
        SELECT
            source_table,
            source_column,
            target_table,
            target_column,
            transform_file
        FROM column_lineage
        WHERE target_layer = 'silver_dv2'
        ORDER BY target_table, target_column, source_column
        """
    ).df()
    con.close()

    if df_lineage.empty:
        print("(keine Silver-Lineage-Einträge vorhanden)")
    else:
        print(df_lineage.to_string(index=False))


def run_silver_inspection(
    platform_root: Path = Path("data_platform"),
) -> None:
    inspect_silver_tables(platform_root / "silver")
    inspect_silver_lineage(platform_root / "metadata" / "platform_catalog.duckdb")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "inspect" else Path.cwd()
    os.chdir(root_directory)

    run_silver_inspection()