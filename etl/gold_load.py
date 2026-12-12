import os
from pathlib import Path
import duckdb
from deltalake import DeltaTable, write_deltalake


def register_silver_views(con: duckdb.DuckDBPyConnection, silver_root: Path) -> None:
    """Registriert Silver Hubs, Link und Satellites als DuckDB-Views via Arrow."""
    silver_tables = {
        "hub_customer": silver_root / "hubs" / "hub_customer",
        "hub_product": silver_root / "hubs" / "hub_product",
        "hub_order": silver_root / "hubs" / "hub_order",
        "link_order_item": silver_root / "links" / "link_order_item",
        "sat_customer_profile": silver_root / "satellites" / "sat_customer_profile",
        "sat_product_details": silver_root / "satellites" / "sat_product_details",
        "sat_order_status": silver_root / "satellites" / "sat_order_status",
    }

    for view_name, path in silver_tables.items():
        dt = DeltaTable(str(path))
        con.register(f"_arrow_{view_name}", dt.to_pyarrow_dataset())
        con.execute(f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM _arrow_{view_name};")


def save_gold_delta(df, target_dir: Path) -> None:
    """Schreibt eine Gold-Kimball-Tabelle als Delta-Tabelle."""
    target_dir.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(target_dir), df, mode="overwrite")


def add_gold_lineage(
    con: duckdb.DuckDBPyConnection,
    rows: list[tuple[str, str, str, str, str]],
) -> None:
    """Aktualisiert die Lineage-Einträge mit target_layer = 'gold_kimball'."""
    target_tables = sorted({r[3] for r in rows})
    for tbl in target_tables:
        con.execute(
            "DELETE FROM column_lineage WHERE target_layer = 'gold_kimball' AND target_table = ?",
            [tbl],
        )

    con.executemany(
        """
        INSERT INTO column_lineage
        (source_layer, source_table, source_column, target_layer, target_table, target_column, transform_file)
        VALUES ('silver_dv2', ?, ?, 'gold_kimball', ?, ?, 'etl/gold_load.py')
        """,
        rows,
    )


def run_gold_load(
    silver_root: Path = Path("data_platform/silver"),
    gold_root: Path = Path("data_platform/gold"),
    catalog_path: Path = Path("data_platform/metadata/platform_catalog.duckdb"),
) -> None:
    """Erzeugt dim_customer, dim_product und fact_sales aus Silver Data Vault 2.0."""
    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(catalog_path))

    con.execute(
        """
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

    register_silver_views(con, silver_root)

    # 1. DIM_CUSTOMER (aktueller Stand pro Kunde über load_dts DESC)
    dim_customer_df = con.execute(
        """
        WITH ranked_sat AS (
            SELECT
                s.customer_hk,
                s.full_name,
                s.email,
                s.city,
                s.segment,
                s.load_dts,
                ROW_NUMBER() OVER (
                    PARTITION BY s.customer_hk
                    ORDER BY s.load_dts DESC
                ) AS rn
            FROM sat_customer_profile s
        )
        SELECT
            h.customer_hk AS customer_sk,
            h.customer_id,
            r.full_name,
            r.email,
            r.city,
            r.segment,
            r.load_dts AS valid_from_dts
        FROM hub_customer h
        LEFT JOIN ranked_sat r
            ON h.customer_hk = r.customer_hk
           AND r.rn = 1
        ORDER BY h.customer_id;
        """
    ).df()
    save_gold_delta(dim_customer_df, gold_root / "dim_customer")

    # 2. DIM_PRODUCT (aktueller Stand pro Produkt über load_dts DESC)
    dim_product_df = con.execute(
        """
        WITH ranked_sat AS (
            SELECT
                s.product_hk,
                s.product_name,
                s.category,
                s.unit_price,
                s.load_dts,
                ROW_NUMBER() OVER (
                    PARTITION BY s.product_hk
                    ORDER BY s.load_dts DESC
                ) AS rn
            FROM sat_product_details s
        )
        SELECT
            h.product_hk AS product_sk,
            h.product_id,
            r.product_name,
            r.category,
            r.unit_price,
            r.load_dts AS valid_from_dts
        FROM hub_product h
        LEFT JOIN ranked_sat r
            ON h.product_hk = r.product_hk
           AND r.rn = 1
        ORDER BY h.product_id;
        """
    ).df()
    save_gold_delta(dim_product_df, gold_root / "dim_product")
    con.register("dim_product", dim_product_df)

    # 3. FACT_SALES (Bestellpositionen verknüpft mit Dimensionen & Kennzahl total_amount)
    fact_sales_df = con.execute(
        """
        WITH latest_order AS (
            SELECT
                order_hk,
                quantity,
                order_status,
                order_date,
                ROW_NUMBER() OVER (
                    PARTITION BY order_hk
                    ORDER BY load_dts DESC
                ) AS rn
            FROM sat_order_status
        )
        SELECT
            l.order_item_lk AS sales_sk,
            ho.order_id,
            hc.customer_hk AS customer_sk,
            hp.product_hk AS product_sk,
            lo.order_date,
            lo.order_status,
            lo.quantity,
            dp.unit_price,
            CAST(lo.quantity * dp.unit_price AS DOUBLE) AS total_amount
        FROM link_order_item l
        JOIN hub_order ho ON l.order_hk = ho.order_hk
        JOIN hub_customer hc ON l.customer_hk = hc.customer_hk
        JOIN hub_product hp ON l.product_hk = hp.product_hk
        LEFT JOIN latest_order lo ON l.order_hk = lo.order_hk AND lo.rn = 1
        LEFT JOIN dim_product dp ON hp.product_hk = dp.product_sk
        ORDER BY lo.order_date, ho.order_id;
        """
    ).df()
    save_gold_delta(fact_sales_df, gold_root / "fact_sales")

    # 4. LINEAGE IN DUCKDB ERGÄNZEN (silver_dv2 -> gold_kimball)
    lineage_rows = [
        # dim_customer
        ("hub_customer", "customer_hk", "dim_customer", "customer_sk"),
        ("hub_customer", "customer_id", "dim_customer", "customer_id"),
        ("sat_customer_profile", "full_name", "dim_customer", "full_name"),
        ("sat_customer_profile", "email", "dim_customer", "email"),
        ("sat_customer_profile", "city", "dim_customer", "city"),
        ("sat_customer_profile", "segment", "dim_customer", "segment"),
        ("sat_customer_profile", "load_dts", "dim_customer", "valid_from_dts"),
        # dim_product
        ("hub_product", "product_hk", "dim_product", "product_sk"),
        ("hub_product", "product_id", "dim_product", "product_id"),
        ("sat_product_details", "product_name", "dim_product", "product_name"),
        ("sat_product_details", "category", "dim_product", "category"),
        ("sat_product_details", "unit_price", "dim_product", "unit_price"),
        ("sat_product_details", "load_dts", "dim_product", "valid_from_dts"),
        # fact_sales
        ("link_order_item", "order_item_lk", "fact_sales", "sales_sk"),
        ("hub_order", "order_id", "fact_sales", "order_id"),
        ("hub_customer", "customer_hk", "fact_sales", "customer_sk"),
        ("hub_product", "product_hk", "fact_sales", "product_sk"),
        ("sat_order_status", "order_date", "fact_sales", "order_date"),
        ("sat_order_status", "order_status", "fact_sales", "order_status"),
        ("sat_order_status", "quantity", "fact_sales", "quantity"),
        ("sat_product_details", "unit_price", "fact_sales", "unit_price"),
        ("sat_order_status", "quantity", "fact_sales", "total_amount"),
        ("sat_product_details", "unit_price", "fact_sales", "total_amount"),
    ]
    add_gold_lineage(con, lineage_rows)

    con.close()
    print("Gold Kimball ETL abgeschlossen (dim_customer, dim_product, fact_sales + Lineage).")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "etl" else Path.cwd()
    os.chdir(root_directory)

    run_gold_load()