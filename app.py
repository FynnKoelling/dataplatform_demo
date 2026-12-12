import streamlit as st
from agent.impact_graph import SCENARIOS, run_impact_analysis

st.set_page_config(
    page_title="Lakehouse Architecture & Deterministic Impact Analysis",
    layout="wide",
)

st.title("Lakehouse Architecture & Deterministic Impact Analysis")
st.caption(
    "A visual overview of the Parquet/Delta Lakehouse layers, end-to-end lineage, and "
    "rule-based LangGraph impact workflow—followed directly by scenario templates."
)
st.info(
    "**What is this demo about?**\n\n"
    "When schemas change in upstream source tables, downstream models, hashdiffs, and "
    "calculated metrics can break silently. This app combines a lightweight lakehouse built on "
    "**Parquet + Delta Log**, **DuckDB** metadata, **Data Vault 2.0** (Silver), and "
    "**Kimball** (Gold) with a deterministic **LangGraph** workflow and **FastMCP** tools—"
    "with no LLM calls or external API keys required.\n\n"
    "**How this page is organized:**\n"
    "Instead of a step-by-step walkthrough, the top section presents the visual diagrams for "
    "the **lakehouse structure**, **Bronze-to-Gold lineage**, and **LangGraph execution flow**. "
    "Right below, you can pick a **predefined change scenario template** to inspect its "
    "deterministic downstream impact immediately."
)

st.title("Data Platform")

with st.container(border=True):
    st.markdown("#### Open Table Format & Metadata Catalog", text_alignment="center")

col_bronze, col_silver, col_gold = st.columns([0.4, 1.1, 0.55], border=True)

with col_bronze:
    st.markdown("#### Bronze Layer", text_alignment="center")
    for tbl in ["bronze_customers", "bronze_orders", "bronze_products"]:
        st.mermaid_chart(f"flowchart LR\n    {tbl}", width="stretch")

with col_silver:
    st.markdown("#### Silver Layer — Data Vault 2.0", text_alignment="center")
    silver_er_compact = """
    erDiagram
        hub_customer {}
        hub_product {}
        hub_order {}
        link_order_item {}
        sat_customer_profile {}
        sat_product_details {}
        sat_order_status {}

        hub_customer ||--o{ link_order_item : links
        hub_product ||--o{ link_order_item : links
        hub_order ||--o{ link_order_item : links

        hub_customer ||--o{ sat_customer_profile : describes
        hub_product ||--o{ sat_product_details : describes
        hub_order ||--o{ sat_order_status : describes
    """
    st.mermaid_chart(silver_er_compact, width="stretch")

with col_gold:
    st.markdown("#### Gold Layer — Kimball", text_alignment="center")
    gold_er_compact = """
    erDiagram
        dim_customer {}
        dim_product {}
        fact_sales {}

        dim_customer ||--o{ fact_sales : customer_sk
        dim_product ||--o{ fact_sales : product_sk
    """
    st.mermaid_chart(gold_er_compact, width="stretch")

st.title("Data Lineage")

with st.container(border=True):
    full_lineage_lines = [
        "flowchart LR",
        "    subgraph BRONZE[\"Bronze\"]",
        "        BC[\"bronze_customers\"]",
        "        BP[\"bronze_products\"]",
        "        BO[\"bronze_orders\"]",
        "    end",
        "    subgraph SILVER[\"Silver - Data Vault 2.0\"]",
        "        HC[\"hub_customer\"]",
        "        HP[\"hub_product\"]",
        "        HO[\"hub_order\"]",
        "        LI[\"link_order_item\"]",
        "        SC[\"sat_customer_profile\"]",
        "        SP[\"sat_product_details\"]",
        "        SO[\"sat_order_status\"]",
        "    end",
        "    subgraph GOLD[\"Gold - Kimball\"]",
        "        DC[\"dim_customer\"]",
        "        DP[\"dim_product\"]",
        "        FS[\"fact_sales\"]",
        "    end",
        "    BC -->|customer_id| HC",
        "    BC -->|full_name..segment| SC",
        "    BP -->|product_id| HP",
        "    BP -->|product_name..unit_price| SP",
        "    BO -->|order_id| HO",
        "    BO -->|order_id, customer_id, product_id| LI",
        "    BO -->|order_date..quantity| SO",
        "    HC -->|customer_id, customer_sk| DC",
        "    SC -->|profile attributes| DC",
        "    HP -->|product_id, product_sk| DP",
        "    SP -->|product attributes, unit_price| DP",
        "    LI -->|order_hk, customer_hk, product_hk| FS",
        "    HO -->|order_id| FS",
        "    SO -->|order_date, status, quantity| FS",
        "    HC -->|customer_sk lookup| FS",
        "    HP -->|product_sk lookup| FS",
        "    SP -->|unit_price -> total_amount| FS",
    ]
    st.mermaid_chart("\n".join(full_lineage_lines), width="stretch")

st.title("Langgraph Agent and FastMCP Server")

with st.container(border=True):
    langgraph_mermaid = """
    flowchart LR
        START([START]) --> N1["Init Scenario: Source Table, Source Column, Change Type"]
        N1 --> N2["Recursive Lineage & Targeted File Search (±5 Lines)"]
        N2 --> N3["Assemble Report: Affected Tables, Files & Metrics"]
        N3 --> END([END])

        MCP["MCP Server: DuckDB Lineage + Project Files"]
        N2 -. "trace_column_lineage & find_column_in_file" .-> MCP
        MCP -. "Edges & Code Snippets" .-> N2
    """
    st.mermaid_chart(langgraph_mermaid, width="stretch")


LAYER_SUBGRAPHS = [
        ("bronze", '    subgraph BRONZE["Bronze"]'),
        ("silver_dv2", '    subgraph SILVER["Silver - Data Vault 2.0"]'),
        ("gold_kimball", '    subgraph GOLD["Gold - Kimball"]'),
    ]

TABLE_NODE_IDS = {
    "bronze_customers": "BC",
    "bronze_products": "BP",
    "bronze_orders": "BO",
    "hub_customer": "HC",
    "hub_product": "HP",
    "hub_order": "HO",
    "link_order_item": "LI",
    "sat_customer_profile": "SC",
    "sat_product_details": "SP",
    "sat_order_status": "SO",
    "dim_customer": "DC",
    "dim_product": "DP",
    "fact_sales": "FS",
}

IGNORED_COLS = {"hashdiff", "prev_hashdiff"}


def build_impact_lineage_mermaid(report: dict, scenario_cfg: dict) -> str:
    edges = report.get("edges") or []

    src_root_tbl = (scenario_cfg.get("source_table") or "").strip()
    src_root_col = (scenario_cfg.get("source_column") or "").strip()

    table_layer: dict[str, str] = {}
    cols_by_table: dict[str, list[str]] = {}
    edge_labels_map: dict[tuple[str, str], list[str]] = {}

    def register_table(tbl: str, layer: str) -> None:
        if tbl in TABLE_NODE_IDS and tbl not in table_layer:
            table_layer[tbl] = layer

    def add_column(tbl: str, col: str) -> None:
        col_clean = (col or "").strip()
        if tbl not in TABLE_NODE_IDS or not col_clean or col_clean in IGNORED_COLS:
            return
        cols_by_table.setdefault(tbl, [])
        if col_clean not in cols_by_table[tbl]:
            cols_by_table[tbl].append(col_clean)

    # Startknoten aus dem gewählten Szenario initialisieren
    if src_root_tbl in TABLE_NODE_IDS:
        register_table(src_root_tbl, "bronze")
        add_column(src_root_tbl, src_root_col)

    # Kanten strikt entlang der gelieferten Lineage aufbauen (ohne Self-Loops & ohne hashdiff)
    for e in edges:
        s_layer = (e.get("source_layer") or "").strip() or "bronze"
        s_tbl = (e.get("source_table") or "").strip()
        s_col = (e.get("source_column") or "").strip()
        t_layer = (e.get("target_layer") or "").strip() or "gold_kimball"
        t_tbl = (e.get("target_table") or "").strip()
        t_col = (e.get("target_column") or "").strip()

        if not s_tbl or not t_tbl or s_tbl == t_tbl:
            continue
        if s_tbl not in TABLE_NODE_IDS or t_tbl not in TABLE_NODE_IDS:
            continue
        if t_col in IGNORED_COLS:
            continue

        register_table(s_tbl, s_layer)
        register_table(t_tbl, t_layer)

        add_column(s_tbl, s_col)
        add_column(t_tbl, t_col)

        label = t_col if (t_col and t_col not in IGNORED_COLS) else (
            s_col if (s_col and s_col not in IGNORED_COLS) else ""
        )
        if label:
            edge_labels_map.setdefault((s_tbl, t_tbl), [])
            if label not in edge_labels_map[(s_tbl, t_tbl)]:
                edge_labels_map[(s_tbl, t_tbl)].append(label)

    lines = ["flowchart LR"]

    for layer_key, subgraph_header in LAYER_SUBGRAPHS:
        layer_tables = [
            tbl for tbl in TABLE_NODE_IDS
            if table_layer.get(tbl) == layer_key
        ]
        if not layer_tables:
            continue

        lines.append(subgraph_header)
        for tbl in layer_tables:
            node_id = TABLE_NODE_IDS[tbl]
            cols = cols_by_table.get(tbl) or []
            if cols:
                col_lines = "<br/>".join(f"• {c}" for c in cols)
                box_text = f"{tbl}<br/>{col_lines}"
            else:
                box_text = tbl
            lines.append(f'        {node_id}["{box_text}"]')
        lines.append("    end")

    for (s_tbl, t_tbl), labels in edge_labels_map.items():
        s_id = TABLE_NODE_IDS[s_tbl]
        t_id = TABLE_NODE_IDS[t_tbl]
        if labels:
            lines.append(f"    {s_id} -->|{', '.join(labels)}| {t_id}")
        else:
            lines.append(f"    {s_id} --> {t_id}")

    return "\n".join(lines)

selected_key = st.selectbox(
    "Select a Bronze schema change:",
    options=list(SCENARIOS.keys()),
    format_func=lambda key: SCENARIOS[key]["title"],
)

scenario_cfg = SCENARIOS[selected_key]
st.info(
    f"**Source Table:** `{scenario_cfg['source_table']}` | "
    f"**Source Column:** `{scenario_cfg['source_column']}` | "
    f"**Change Type:** `{scenario_cfg['change_type']}`"
)

if st.button("Impact analysis", type="primary"):
    with st.spinner("Running a deterministic LangGraph workflow using FastMCP..."):
        report = run_impact_analysis(selected_key)

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Lineage Edges", report["edge_count"])
    col2.metric("Affected Target Tables", len(report["affected_tables"]))
    col3.metric("Affected Files", len(report["affected_files"]))
    col4.metric("Code References", len(report["code_hits"]))

    st.divider()

    left, right = st.columns(2)
    with left:
        st.subheader("Affected Tables")
        if report["affected_tables"]:
            for tbl in report["affected_tables"]:
                st.write(f"- `{tbl}`")
        else:
            st.write("No target tables found.")

    with right:
        st.subheader("Affected Files")
        if report["affected_files"]:
            for file_path in report["affected_files"]:
                st.write(f"- `{file_path}`")
        else:
            st.write("No files found.")

    if report["derived_metrics"]:
        st.warning(
            "Review derived Gold metrics as well: "
            + ", ".join(f"`{m}`" for m in report["derived_metrics"])
        )

    st.subheader("Downstream Lineage Path")
    if report["edges"]:
        st.dataframe(report["edges"], width="stretch", hide_index=True)
        st.subheader("Affected Lineage Diagram")
        st.mermaid_chart(build_impact_lineage_mermaid(report, scenario_cfg), width="stretch")
    else:
        st.write("No lineage edges found.")

    st.subheader("Code References with Context")
    if report["code_hits"]:
        for hit in report["code_hits"]:
            label = f"`{hit['file']}` · Line `{hit['line']}` · Column: `{hit['matched_token']}`"
            with st.expander(label, expanded=False):
                st.code(hit.get("context") or hit["snippet"], language="python")
    else:
        st.write("No code references found.")


    st.subheader("Affected Lineage Diagram")
    impact_mermaid = build_impact_lineage_mermaid(report, scenario_cfg)
    st.mermaid_chart(impact_mermaid, width="stretch")
