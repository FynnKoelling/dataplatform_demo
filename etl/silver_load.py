import os
from pathlib import Path
import duckdb
from deltalake import write_deltalake


def read_bronze_to_duckdb(con: duckdb.DuckDBPyConnection, bronze_root: Path) -> None:
    """Registriert die Bronze-Delta-Tabellen als Views in DuckDB."""
    for entity in ("customers", "products", "orders"):
        table_path = bronze_root / entity
        con.execute(f"DROP VIEW IF EXISTS bronze_{entity};")
        con.execute(
            f"""
            CREATE VIEW bronze_{entity} AS
            SELECT * FROM read_parquet('{table_path}/*.parquet');
            """
        )


def save_delta(df, target_dir: Path) -> None:
    """Schreibt einen DataFrame als Delta-Tabelle in Silver."""
    target_dir.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(target_dir), df, mode="overwrite")


def add_lineage(
    con: duckdb.DuckDBPyConnection,
    rows: list[tuple[str, str, str, str, str, str, str]],
) -> None:
    """Ersetzt bestehende Silver-Lineage-Einträge für die erzeugten Zieltabellen."""
    target_tables = sorted({r[4] for r in rows})
    for tbl in target_tables:
        con.execute(
            "DELETE FROM column_lineage WHERE target_layer = 'silver_dv2' AND target_table = ?",
            [tbl],
        )
    con.executemany(
        """
        INSERT INTO column_lineage
        (source_layer, source_table, source_column, target_layer, target_table, target_column, transform_file)
        VALUES (?, ?, ?, 'silver_dv2', ?, ?, 'etl/silver_load.py')
        """,
        rows,
    )


def run_silver_etl(
    bronze_root: Path = Path("data_platform/bronze"),
    silver_root: Path = Path("data_platform/silver"),
    catalog_path: Path = Path("data_platform/metadata/platform_catalog.duckdb"),
) -> None:
    """Erzeugt Data Vault 2.0 Hubs, Link und Satellites aus Bronze."""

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

    read_bronze_to_duckdb(con, bronze_root)

    # 1. HUBS (eindeutige Business Keys + HashKey + frühester Ingestion-Stand)
    hub_customer_df = con.execute(
        """
        SELECT
            md5(upper(trim(customer_id))) AS customer_hk,
            customer_id,
            min(_ingested_at) AS load_dts,
            min(_source_file) AS record_source
        FROM bronze_customers
        GROUP BY 1, 2
        ORDER BY customer_id;
        """
    ).df()
    save_delta(hub_customer_df, silver_root / "hubs" / "hub_customer")

    hub_product_df = con.execute(
        """
        SELECT
            md5(upper(trim(product_id))) AS product_hk,
            product_id,
            min(_ingested_at) AS load_dts,
            min(_source_file) AS record_source
        FROM bronze_products
        GROUP BY 1, 2
        ORDER BY product_id;
        """
    ).df()
    save_delta(hub_product_df, silver_root / "hubs" / "hub_product")

    hub_order_df = con.execute(
        """
        SELECT
            md5(upper(trim(order_id))) AS order_hk,
            order_id,
            min(_ingested_at) AS load_dts,
            min(_source_file) AS record_source
        FROM bronze_orders
        GROUP BY 1, 2
        ORDER BY order_id;
        """
    ).df()
    save_delta(hub_order_df, silver_root / "hubs" / "hub_order")

    # 2. LINK (Beziehung zwischen Bestellung, Kunde und Produkt)
    link_order_item_df = con.execute(
        """
        SELECT DISTINCT
            md5(
                concat_ws('|',
                    upper(trim(order_id)),
                    upper(trim(customer_id)),
                    upper(trim(product_id))
                )
            ) AS order_item_lk,
            md5(upper(trim(order_id))) AS order_hk,
            md5(upper(trim(customer_id))) AS customer_hk,
            md5(upper(trim(product_id))) AS product_hk,
            _ingested_at AS load_dts,
            _source_file AS record_source
        FROM bronze_orders
        ORDER BY load_dts, order_item_lk;
        """
    ).df()
    save_delta(link_order_item_df, silver_root / "links" / "link_order_item")

    # 3. SATELLITES (nur neuere Stände + echte HashDiff-Änderungen)
    sat_customer_df = con.execute(
        """
        WITH ranked AS (
            SELECT
                md5(upper(trim(customer_id))) AS customer_hk,
                _ingested_at AS load_dts,
                md5(
                    concat_ws('|',
                        coalesce(full_name, ''),
                        coalesce(email, ''),
                        coalesce(city, ''),
                        coalesce(segment, '')
                    )
                ) AS hashdiff,
                full_name,
                email,
                city,
                segment,
                _source_file AS record_source,
                lag(
                    md5(
                        concat_ws('|',
                            coalesce(full_name, ''),
                            coalesce(email, ''),
                            coalesce(city, ''),
                            coalesce(segment, '')
                        )
                    )
                ) OVER (
                    PARTITION BY md5(upper(trim(customer_id)))
                    ORDER BY _ingested_at ASC
                ) AS prev_hashdiff,
                lag(_ingested_at) OVER (
                    PARTITION BY md5(upper(trim(customer_id)))
                    ORDER BY _ingested_at ASC
                ) AS prev_load_dts
            FROM bronze_customers
        )
        SELECT
            customer_hk,
            load_dts,
            hashdiff,
            full_name,
            email,
            city,
            segment,
            record_source
        FROM ranked
        WHERE prev_load_dts IS NULL
           OR (load_dts > prev_load_dts AND hashdiff <> prev_hashdiff)
        ORDER BY customer_hk, load_dts;
        """
    ).df()
    save_delta(sat_customer_df, silver_root / "satellites" / "sat_customer_profile")

    sat_product_df = con.execute(
        """
        WITH ranked AS (
            SELECT
                md5(upper(trim(product_id))) AS product_hk,
                _ingested_at AS load_dts,
                md5(
                    concat_ws('|',
                        coalesce(product_name, ''),
                        coalesce(category, ''),
                        coalesce(cast(unit_price AS VARCHAR), '')
                    )
                ) AS hashdiff,
                product_name,
                category,
                unit_price,
                _source_file AS record_source,
                lag(
                    md5(
                        concat_ws('|',
                            coalesce(product_name, ''),
                            coalesce(category, ''),
                            coalesce(cast(unit_price AS VARCHAR), '')
                        )
                    )
                ) OVER (
                    PARTITION BY md5(upper(trim(product_id)))
                    ORDER BY _ingested_at ASC
                ) AS prev_hashdiff,
                lag(_ingested_at) OVER (
                    PARTITION BY md5(upper(trim(product_id)))
                    ORDER BY _ingested_at ASC
                ) AS prev_load_dts
            FROM bronze_products
        )
        SELECT
            product_hk,
            load_dts,
            hashdiff,
            product_name,
            category,
            unit_price,
            record_source
        FROM ranked
        WHERE prev_load_dts IS NULL
           OR (load_dts > prev_load_dts AND hashdiff <> prev_hashdiff)
        ORDER BY product_hk, load_dts;
        """
    ).df()
    save_delta(sat_product_df, silver_root / "satellites" / "sat_product_details")

    sat_order_df = con.execute(
        """
        SELECT
            md5(upper(trim(order_id))) AS order_hk,
            _ingested_at AS load_dts,
            md5(
                concat_ws('|',
                    coalesce(cast(quantity AS VARCHAR), ''),
                    coalesce(order_status, ''),
                    coalesce(cast(order_date AS VARCHAR), '')
                )
            ) AS hashdiff,
            quantity,
            order_status,
            order_date,
            _source_file AS record_source
        FROM bronze_orders
        ORDER BY order_hk, load_dts;
        """
    ).df()
    save_delta(sat_order_df, silver_root / "satellites" / "sat_order_status")

    # 4. LINEAGE IN DUCKDB ERGÄNZEN
    lineage_rows = [
        # hub_customer
        ("bronze", "bronze_customers", "customer_id", "hub_customer", "customer_hk"),
        ("bronze", "bronze_customers", "customer_id", "hub_customer", "customer_id"),
        ("bronze", "bronze_customers", "_ingested_at", "hub_customer", "load_dts"),
        # hub_product
        ("bronze", "bronze_products", "product_id", "hub_product", "product_hk"),
        ("bronze", "bronze_products", "product_id", "hub_product", "product_id"),
        ("bronze", "bronze_products", "_ingested_at", "hub_product", "load_dts"),
        # hub_order
        ("bronze", "bronze_orders", "order_id", "hub_order", "order_hk"),
        ("bronze", "bronze_orders", "order_id", "hub_order", "order_id"),
        ("bronze", "bronze_orders", "_ingested_at", "hub_order", "load_dts"),
        # link_order_item
        ("bronze", "bronze_orders", "order_id", "link_order_item", "order_hk"),
        ("bronze", "bronze_orders", "customer_id", "link_order_item", "customer_hk"),
        ("bronze", "bronze_orders", "product_id", "link_order_item", "product_hk"),
        ("bronze", "bronze_orders", "_ingested_at", "link_order_item", "load_dts"),
        # sat_customer_profile
        ("bronze", "bronze_customers", "customer_id", "sat_customer_profile", "customer_hk"),
        ("bronze", "bronze_customers", "_ingested_at", "sat_customer_profile", "load_dts"),
        ("bronze", "bronze_customers", "full_name", "sat_customer_profile", "hashdiff"),
        ("bronze", "bronze_customers", "email", "sat_customer_profile", "hashdiff"),
        ("bronze", "bronze_customers", "city", "sat_customer_profile", "hashdiff"),
        ("bronze", "bronze_customers", "segment", "sat_customer_profile", "hashdiff"),
        ("bronze", "bronze_customers", "full_name", "sat_customer_profile", "full_name"),
        ("bronze", "bronze_customers", "email", "sat_customer_profile", "email"),
        ("bronze", "bronze_customers", "city", "sat_customer_profile", "city"),
        ("bronze", "bronze_customers", "segment", "sat_customer_profile", "segment"),
        # sat_product_details
        ("bronze", "bronze_products", "product_id", "sat_product_details", "product_hk"),
        ("bronze", "bronze_products", "_ingested_at", "sat_product_details", "load_dts"),
        ("bronze", "bronze_products", "product_name", "sat_product_details", "hashdiff"),
        ("bronze", "bronze_products", "category", "sat_product_details", "hashdiff"),
        ("bronze", "bronze_products", "unit_price", "sat_product_details", "hashdiff"),
        ("bronze", "bronze_products", "product_name", "sat_product_details", "product_name"),
        ("bronze", "bronze_products", "category", "sat_product_details", "category"),
        ("bronze", "bronze_products", "unit_price", "sat_product_details", "unit_price"),
        # sat_order_status
        ("bronze", "bronze_orders", "order_id", "sat_order_status", "order_hk"),
        ("bronze", "bronze_orders", "_ingested_at", "sat_order_status", "load_dts"),
        ("bronze", "bronze_orders", "quantity", "sat_order_status", "hashdiff"),
        ("bronze", "bronze_orders", "order_status", "sat_order_status", "hashdiff"),
        ("bronze", "bronze_orders", "order_date", "sat_order_status", "hashdiff"),
        ("bronze", "bronze_orders", "quantity", "sat_order_status", "quantity"),
        ("bronze", "bronze_orders", "order_status", "sat_order_status", "order_status"),
        ("bronze", "bronze_orders", "order_date", "sat_order_status", "order_date"),
    ]
    add_lineage(con, lineage_rows)

    con.close()
    print("Silver Data Vault 2.0 ETL abgeschlossen (Hubs, Link, Satellites + Lineage).")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "etl" else Path.cwd()
    os.chdir(root_directory)

    run_silver_etl()