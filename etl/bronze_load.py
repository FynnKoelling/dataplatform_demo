import os
from pathlib import Path
import uuid
import duckdb
import pandas as pd
from deltalake import DeltaTable, write_deltalake


def init_catalog(con: duckdb.DuckDBPyConnection) -> None:
    """Legt Tabellen für simulierte Ingestion-Runs, Schemata und Lineage an."""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS ingestion_runs (
            run_id VARCHAR,
            target_layer VARCHAR,
            source_file VARCHAR,
            batch_id VARCHAR,
            started_at TIMESTAMP WITH TIME ZONE,
            rows_written INTEGER
        );

        CREATE TABLE IF NOT EXISTS table_schemas (
            layer VARCHAR,
            table_name VARCHAR,
            column_name VARCHAR,
            data_type VARCHAR
        );

        CREATE TABLE IF NOT EXISTS column_lineage (
            source_layer VARCHAR,
            source_table VARCHAR,
            source_column VARCHAR,
            target_layer VARCHAR,
            target_table VARCHAR,
            target_column VARCHAR,
            transform_file VARCHAR
        );
        """
    )


def detect_entity(filename: str) -> str | None:
    """Ordnet einen Dateinamen einer Bronze-Entität zu."""
    name = filename.lower()
    if "customer" in name:
        return "customers"
    if "product" in name:
        return "products"
    if "order" in name:
        return "orders"
    return None


def update_metadata_for_table(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    df: pd.DataFrame,
) -> None:
    """Aktualisiert Schema-Snapshot und Basis-Lineage für die Bronze-Tabelle."""
    con.execute(
        "DELETE FROM table_schemas WHERE layer = 'bronze' AND table_name = ?",
        [table_name],
    )
    for col, dtype in df.dtypes.items():
        con.execute(
            "INSERT INTO table_schemas VALUES ('bronze', ?, ?, ?)",
            [table_name, str(col), str(dtype)],
        )

    con.execute(
        "DELETE FROM column_lineage WHERE source_layer = 'bronze' AND source_table = ?",
        [table_name],
    )
    for col in df.columns:
        con.execute(
            "INSERT INTO column_lineage VALUES ('bronze', ?, ?, 'bronze', ?, ?, 'etl/bronze_load.py')",
            [table_name, str(col), table_name, str(col)],
        )


def run_bronze_etl(
    files_dir: Path = Path("files"),
    bronze_root: Path = Path("data_platform/bronze"),
    catalog_path: Path = Path("data_platform/metadata/platform_catalog.duckdb"),
) -> None:
    """Lädt Parquet-Dateien chronologisch nach _ingested_at als eigene Runs in Bronze."""

    con = duckdb.connect(str(catalog_path))
    init_catalog(con)

    # Dateien zuerst lesen, um nach _ingested_at sortieren zu können
    staged_items: list[tuple[pd.Timestamp, str, Path, pd.DataFrame]] = []
    for fp in sorted(files_dir.glob("*.parquet")):
        entity = detect_entity(fp.name)
        if not entity:
            continue

        df = pd.read_parquet(fp)
        if "_ingested_at" in df.columns and not df["_ingested_at"].isna().all():
            ts_series = pd.to_datetime(df["_ingested_at"], utc=True)
            sim_ts = ts_series.min()
            df["_ingested_at"] = ts_series
        else:
            sim_ts = pd.Timestamp.now(tz="UTC")
            df["_ingested_at"] = sim_ts

        staged_items.append((sim_ts, entity, fp, df))

    # Chronologisch nach simuliertem Ingestion-Zeitpunkt abarbeiten
    staged_items.sort(key=lambda item: item[0])

    total_rows = 0
    for idx, (sim_ts, entity, fp, df) in enumerate(staged_items, start=1):
        run_id = f"sim_run_{idx:02d}_{uuid.uuid4().hex[:6]}"
        batch_id = str(df["_batch_id"].iloc[0]) if "_batch_id" in df.columns else f"batch_{idx:02d}"

        df = df.copy()
        df["_source_file"] = fp.name
        df["_etl_run_id"] = run_id
        df["_etl_loaded_at"] = sim_ts

        target_dir = bronze_root / entity
        table_name = f"bronze_{entity}"
        schema_mode = "merge" if DeltaTable.is_deltatable(str(target_dir)) else None

        write_deltalake(
            str(target_dir),
            df,
            mode="append",
            schema_mode=schema_mode,
        )

        # Aktuellen Stand der Delta-Tabelle für Schema & Lineage auslesen
        current_df = DeltaTable(str(target_dir)).to_pandas(engine="datafusion")
        update_metadata_for_table(con, table_name, current_df)

        con.execute(
            "INSERT INTO ingestion_runs VALUES (?, 'bronze', ?, ?, ?, ?)",
            [run_id, fp.name, batch_id, sim_ts.to_pydatetime(), len(df)],
        )

        total_rows += len(df)
        print(f"[{sim_ts.isoformat()}] {run_id} | {fp.name} -> {table_name} ({len(df)} Zeilen)")

    con.close()
    print(f"Bronze-Simulation abgeschlossen: {len(staged_items)} Runs, {total_rows} Zeilen gesamt.")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "etl" else Path.cwd()
    os.chdir(root_directory)

    run_bronze_etl()
