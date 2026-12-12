import os
from pathlib import Path
import streamlit as st
from agent.impact_graph import SCENARIOS, run_impact_analysis

st.set_page_config(
    page_title="Bronze Schema-Change Impact",
    layout="wide",
)

st.title("Bronze Schema-Change Impact (LangGraph + FastMCP)")
st.caption(
    "Rein deterministische Impact-Analyse ohne LLM: Streamlit → LangGraph → FastMCP (`stdio`) → DuckDB Lineage & Code."
)

selected_key = st.selectbox(
    "Wähle eine Bronze-Schema-Änderung:",
    options=list(SCENARIOS.keys()),
    format_func=lambda key: SCENARIOS[key]["title"],
)

scenario_cfg = SCENARIOS[selected_key]
st.info(
    f"**Quelltabelle:** `{scenario_cfg['source_table']}` | "
    f"**Spalte:** `{scenario_cfg['source_column']}` | "
    f"**Änderungstyp:** `{scenario_cfg['change_type']}`"
)

if st.button("Impact analysieren", type="primary"):
    with st.spinner("Führe deterministischen LangGraph-Workflow über FastMCP aus..."):
        report = run_impact_analysis(selected_key)

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Lineage-Kanten", report["edge_count"])
    col2.metric("Betroffene Zieltabellen", len(report["affected_tables"]))
    col3.metric("Betroffene Dateien", len(report["affected_files"]))
    col4.metric("HashDiff betroffen", "Ja" if report["hashdiff_impacted"] else "Nein")

    st.divider()

    left, right = st.columns(2)
    with left:
        st.subheader("Betroffene Tabellen")
        if report["affected_tables"]:
            for tbl in report["affected_tables"]:
                st.write(f"- `{tbl}`")
        else:
            st.write("Keine Zieltabellen gefunden.")

    with right:
        st.subheader("Betroffene Dateien")
        if report["affected_files"]:
            for file_path in report["affected_files"]:
                st.write(f"- `{file_path}`")
        else:
            st.write("Keine Dateien gefunden.")

    if report["derived_metrics"]:
        st.warning(
            "Abgeleitete Gold-Kennzahlen mitprüfen: "
            + ", ".join(f"`{m}`" for m in report["derived_metrics"])
        )

    st.subheader("Downstream Lineage-Pfad")
    if report["edges"]:
        st.dataframe(report["edges"], width="stretch", hide_index=True)
    else:
        st.write("Keine Lineage-Kanten gefunden.")

    st.subheader("Code-Referenzen mit Kontext")
    if report["code_hits"]:
        for hit in report["code_hits"]:
            label = f"`{hit['file']}` · Zeile `{hit['line']}` · Match: `{hit['matched_token']}`"
            with st.expander(label, expanded=False):
                st.code(hit.get("context") or hit["snippet"], language="python")
    else:
        st.write("Keine Code-Referenzen gefunden.")