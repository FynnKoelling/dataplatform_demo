import os
import pandas as pd


def generate_bronze_files() -> None:
    """Erzeugt statische Bronze-Parquet-Dateien mit realistischen Namen via Pandas."""
    output_dir = os.getcwd()

    # 1. Kunden: regulärer Export (2026-11-10)
    customers_current = pd.DataFrame(
        [
            {
                "customer_id": "CUST-01",
                "full_name": "Clara Weber",
                "email": "clara.weber@example.de",
                "city": "Düsseldorf",
                "segment": "VIP",
                "_ingested_at": pd.Timestamp("2026-11-10 09:15:00", tz="UTC"),
                "_source_system": "crm_export",
                "_batch_id": "batch_002",
            },
            {
                "customer_id": "CUST-02",
                "full_name": "Jonas Becker",
                "email": "jonas.becker@example.de",
                "city": "Köln",
                "segment": "Standard",
                "_ingested_at": pd.Timestamp("2026-11-10 09:15:00", tz="UTC"),
                "_source_system": "crm_export",
                "_batch_id": "batch_002",
            },
            {
                "customer_id": "CUST-03",
                "full_name": "Mina Al-Mansoor",
                "email": "mina.mansoor@example.de",
                "city": "Hamburg",
                "segment": "Plus",
                "_ingested_at": pd.Timestamp("2026-11-10 09:15:00", tz="UTC"),
                "_source_system": "crm_export",
                "_batch_id": "batch_002",
            },
        ]
    )

    # 2. Kunden: verspäteter/älterer Export mit älterem _ingested_at (2026-10-01)
    customers_late_old_snapshot = pd.DataFrame(
        [
            {
                "customer_id": "CUST-01",
                "full_name": "Clara Weber",
                "email": "clara.alt@example.de",
                "city": "Berlin",
                "segment": "Standard",
                "_ingested_at": pd.Timestamp("2026-10-01 07:00:00", tz="UTC"),
                "_source_system": "crm_legacy_dump",
                "_batch_id": "batch_000",
            },
            {
                "customer_id": "CUST-02",
                "full_name": "Jonas Becker",
                "email": "jonas.becker@example.de",
                "city": "Bonn",
                "segment": "Standard",
                "_ingested_at": pd.Timestamp("2026-10-01 07:00:00", tz="UTC"),
                "_source_system": "crm_legacy_dump",
                "_batch_id": "batch_000",
            },
        ]
    )

    # 3. Produkte: Initial-/Basis-Export (2026-11-08)
    products_full = pd.DataFrame(
        [
            {
                "product_id": "PROD-10",
                "product_name": "Mechanical Keyboard TKL",
                "category": "Hardware",
                "unit_price": 129.00,
                "_ingested_at": pd.Timestamp("2026-11-08 11:00:00", tz="UTC"),
                "_source_system": "pim_feed",
                "_batch_id": "batch_001",
            },
            {
                "product_id": "PROD-20",
                "product_name": "USB-C Dock 7-in-1",
                "category": "Accessories",
                "unit_price": 59.00,
                "_ingested_at": pd.Timestamp("2026-11-08 11:00:00", tz="UTC"),
                "_source_system": "pim_feed",
                "_batch_id": "batch_001",
            },
            {
                "product_id": "PROD-30",
                "product_name": "Desk Mat Felt",
                "category": "Accessories",
                "unit_price": 29.00,
                "_ingested_at": pd.Timestamp("2026-11-08 11:00:00", tz="UTC"),
                "_source_system": "pim_feed",
                "_batch_id": "batch_001",
            },
        ]
    )

    # 4. Produkte: inkrementeller Export mit späterem _ingested_at (2026-11-15)
    products_inc = pd.DataFrame(
        [
            {
                "product_id": "PROD-10",
                "product_name": "Mechanical Keyboard TKL",
                "category": "Hardware",
                "unit_price": 139.00,
                "_ingested_at": pd.Timestamp("2026-11-15 16:30:00", tz="UTC"),
                "_source_system": "pim_delta_feed",
                "_batch_id": "batch_003",
            },
            {
                "product_id": "PROD-40",
                "product_name": "Monitor Arm Single",
                "category": "Hardware",
                "unit_price": 79.00,
                "_ingested_at": pd.Timestamp("2026-11-15 16:30:00", tz="UTC"),
                "_source_system": "pim_delta_feed",
                "_batch_id": "batch_003",
            },
        ]
    )

    # 5. Bestellungen (2026-11-16)
    orders_batch = pd.DataFrame(
        [
            {
                "order_id": "ORD-1001",
                "customer_id": "CUST-01",
                "product_id": "PROD-10",
                "quantity": 1,
                "order_status": "PAID",
                "order_date": pd.Timestamp("2026-11-11").date(),
                "_ingested_at": pd.Timestamp("2026-11-11 18:05:00", tz="UTC"),
                "_source_system": "shop_orders",
                "_batch_id": "batch_004",
            },
            {
                "order_id": "ORD-1002",
                "customer_id": "CUST-02",
                "product_id": "PROD-30",
                "quantity": 2,
                "order_status": "SHIPPED",
                "order_date": pd.Timestamp("2026-11-12").date(),
                "_ingested_at": pd.Timestamp("2026-11-12 08:45:00", tz="UTC"),
                "_source_system": "shop_orders",
                "_batch_id": "batch_004",
            },
            {
                "order_id": "ORD-1003",
                "customer_id": "CUST-03",
                "product_id": "PROD-40",
                "quantity": 1,
                "order_status": "PAID",
                "order_date": pd.Timestamp("2026-11-16").date(),
                "_ingested_at": pd.Timestamp("2026-11-16 10:12:00", tz="UTC"),
                "_source_system": "shop_orders",
                "_batch_id": "batch_004",
            },
        ]
    )

    datasets = {
        "crm_customers_20261110_091500.parquet": customers_current,
        "crm_customers_20261001_070000_reupload.parquet": customers_late_old_snapshot,
        "pim_products_full_20261108_110000.parquet": products_full,
        "pim_products_inc_20261115_163000.parquet": products_inc,
        "shop_orders_20261116_101200.parquet": orders_batch,
    }

    for filename, df in datasets.items():
        df_out = df.copy()
        df_out["_source_file"] = filename
        target_path = output_dir + "/" + filename
        df_out.to_parquet(target_path, index=False)

if __name__ == "__main__":
    generate_bronze_files()
