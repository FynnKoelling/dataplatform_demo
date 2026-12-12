import os
from pathlib import Path
import duckdb
from deltalake import DeltaTable


def print_section(title: str) -> None:
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def read_gold_delta(table_dir: Path):
    """Liest eine Gold-Delta-Tabelle über Arrow/DuckDB aus."""
    dt = DeltaTable(str(table_dir))
    return duckdb.arrow(dt.to_pyarrow_dataset()).df(), dt.version()


def inspect_gold_tables(gold_root: Path) -> None:
    print_section("1. GOLD KIMBALL TABELLEN (DELTALAKE)")
    if not gold_root.exists():
        print(f"Gold-Ordner nicht gefunden: {gold_root}")
        return

    entities = ("dim_customer", "dim_product", "fact_sales")
    for entity in entities:
        tdir = gold_root / entity
        print(f"\n>>> {entity} ({tdir}) <<<")
        if not tdir.exists():
            print("(Ordner nicht vorhanden)")
            continue
        if not DeltaTable.is_deltatable(str(tdir)):
            print("Kein gültiges Delta-Table-Verzeichnis.")
            continue

        df, version = read_gold_delta(tdir)
        print(f"Delta-Version: v{version} | Zeilen: {len(df)} | Spalten: {list(df.columns)}")
        if not df.empty:
            print(df.to_string(index=False))


def inspect_gold_lineage(catalog_path: Path) -> None:
    print_section("2. GOLD LINEAGE IN DUCKDB")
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
            source_layer,
            source_table,
            source_column,
            target_table,
            target_column,
            transform_file
        FROM column_lineage
        WHERE target_layer = 'gold_kimball'
        ORDER BY target_table, target_column, source_table, source_column
        """
    ).df()
    con.close()

    if df_lineage.empty:
        print("(keine Gold-Lineage-Einträge vorhanden)")
    else:
        print(df_lineage.to_string(index=False))


def run_gold_inspection(
    platform_root: Path = Path("data_platform"),
) -> None:
    inspect_gold_tables(platform_root / "gold")
    inspect_gold_lineage(platform_root / "metadata" / "platform_catalog.duckdb")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "inspect" else Path.cwd()
    os.chdir(root_directory)

    run_gold_inspection()
