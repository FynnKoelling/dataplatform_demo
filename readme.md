# Modern Data Platform Demo

**Live App:** [https://dataplatformdemo-fynnkoelling.streamlit.app/](https://dataplatformdemo-fynnkoelling.streamlit.app/)

An interactive Streamlit walkthrough demonstrating an end-to-end lakehouse architecture combining **Medallion Layers (Bronze / Silver / Gold)**, **Data Vault 2.0**, **Kimball Dimensional Modeling**, **Delta Lake**, **Column-Level Lineage**, and **AI-assisted Schema-Change Impact Analysis**.

## Overview

The demo guides users through four core stages of the platform:

1. **Bronze Layer (Raw Ingestion):** Ingests raw source records into Delta Lake / Parquet tables enriched with technical ingestion metadata (`_ingested_at`, `_source_file`).
2. **Silver Layer (Data Vault 2.0):** Models core business entities and relationships into decoupled **Hubs** (`hub_*`), **Links** (`link_*`), and **Satellites** (`sat_*`) using MD5 hashkeys (`*_hk`), local `hashdiff` change detection, and insert-only `load_dts` historization.
3. **Gold Layer (Kimball Dimensional Modeling):** Builds an analytics-ready Star Schema with **Dimensions** (`dim_*` using surrogate keys `*_sk` and SCD Type 1 / Type 2 historization) and **Facts** (`fact_*`).
4. **Column Lineage & Impact Analysis:** Tracks column-level dependencies across all layers in a metadata store, exposed via a **FastMCP** server and analyzed by a **LangGraph** schema-change impact agent.

## Project Structure

    .
    ├── app.py
    ├── .streamlit/
    │   └── config.toml
    ├── etl/
    │   ├── bronze_load.py
    │   ├── silver_load.py
    │   ├── gold_load.py
    │   ├── reset_platform.py
    │   └── run_etl.py
    ├── mcp/
    │   └── mcp_server.py
    ├── agent/
    │   └── impact_graph.py
    ├── data_platform/
    │   ├── bronze/
    │   ├── silver/
    │   ├── gold/
    │   └── metadata/
    ├── files/
    │   └── bronze_generate.py
    ├── inspect/
    │   ├── bronze_inspect.py
    │   ├── silver_inspect.py
    │   └── gold_inspect.py
    └── requirements.txt

## Running Locally

    pip install -r requirements.txt
    python etl/run_etl.py
    streamlit run app.py

## Architecture & Data Pipelines

The ETL scripts in `etl/` build the local Delta Lake layers (`data_platform/`) using DuckDB, PyArrow, and `deltalake`, while logging column-level lineage into the metadata store.

`app.py` connects to these Delta tables and metadata artifacts to render interactive lineage graphs, inspect historical records across layers, and run schema-change impact analyses.