import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any, TypedDict
from fastmcp import Client
from fastmcp.client.transports import PythonStdioTransport
from langgraph.graph import END, START, StateGraph


SCENARIOS: dict[str, dict] = {
    "rename_unit_price": {
        "title": "bronze_products.unit_price >> price_eur | Rename",
        "source_table": "bronze_products",
        "source_column": "unit_price",
        "change_type": "RENAME",
    },
    "drop_quantity": {
        "title": "bronze_orders.quantity | Delete",
        "source_table": "bronze_orders",
        "source_column": "quantity",
        "change_type": "DROP",
    },
    "change_customer_segment": {
        "title": "bronze_customers.segment | Type Change",
        "source_table": "bronze_customers",
        "source_column": "segment",
        "change_type": "TYPE_CHANGE",
    },
}


class ImpactState(TypedDict, total=False):
    scenario_key: str
    title: str
    source_table: str
    source_column: str
    change_type: str
    edges: list[dict]
    code_hits: list[dict]
    report: dict


def _extract_list(call_result: Any) -> list[dict]:
    if getattr(call_result, "is_error", False):
        raise RuntimeError(f"MCP-Fehler: {call_result}")

    structured = getattr(call_result, "structured_content", None)
    if isinstance(structured, dict) and isinstance(structured.get("result"), list):
        return structured["result"]
    if isinstance(structured, list):
        return structured

    for block in getattr(call_result, "content", []) or []:
        text = getattr(block, "text", None)
        if text:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return parsed
    return []


async def _run_mcp_checks(source_table: str, source_column: str) -> tuple[list[dict], list[dict]]:
    transport = PythonStdioTransport(
        script_path="mcp/mcp_server.py",
        python_cmd=sys.executable,
        cwd=os.getcwd(),
    )

    async with Client(transport) as client:
        # 1. Rekursive Lineage ab Start-Tabelle + Spalte holen
        lineage_res = await client.call_tool(
            "trace_column_lineage",
            {"source_table": source_table, "source_column": source_column},
        )
        edges = _extract_list(lineage_res)

        # 2. Gezielte Suchaufträge: (Spalte, transform_file) aus den Edges sammeln
        search_pairs: list[tuple[str, str]] = []
        seen_pairs: set[tuple[str, str]] = set()

        for edge in edges:
            t_file = (edge.get("transform_file") or "").strip()
            if not t_file:
                continue
            for col in (edge.get("source_column"), edge.get("target_column")):
                col_clean = (col or "").strip()
                if not col_clean or col_clean == "hashdiff":
                    continue
                pair = (col_clean, t_file)
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    search_pairs.append(pair)

        # 3. Für jedes Paar gezielt in genau dieser Datei suchen (±5 Zeilen)
        all_hits: list[dict] = []
        seen_hits: set[tuple[str, int, str]] = set()

        for col_name, file_path in search_pairs:
            code_res = await client.call_tool(
                "find_column_in_file",
                {"column_name": col_name, "file_path": file_path, "context_lines": 5},
            )
            for hit in _extract_list(code_res):
                hit_key = (hit["file"], hit["line"], col_name)
                if hit_key not in seen_hits:
                    seen_hits.add(hit_key)
                    all_hits.append(
                        {
                            **hit,
                            "matched_token": col_name,
                        }
                    )

        return edges, all_hits


def _run_coro(coro):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    raise RuntimeError("Aktiver Event-Loop erkannt.")


def init_scenario(state: ImpactState) -> ImpactState:
    cfg = SCENARIOS[state["scenario_key"]]
    return {
        "title": cfg["title"],
        "source_table": cfg["source_table"],
        "source_column": cfg["source_column"],
        "change_type": cfg["change_type"],
    }


def fetch_lineage_and_code(state: ImpactState) -> ImpactState:
    edges, hits = _run_coro(_run_mcp_checks(state["source_table"], state["source_column"]))
    return {"edges": edges, "code_hits": hits}


def assemble_report(state: ImpactState) -> ImpactState:
    edges = state.get("edges", [])
    hits = state.get("code_hits", [])

    affected_tables = sorted({e["target_table"] for e in edges if e.get("target_table")})
    affected_files = sorted(
        {e["transform_file"] for e in edges if e.get("transform_file")}
        | {h["file"] for h in hits if h.get("file")}
    )
    derived_metrics = sorted(
        {
            f"{e['target_table']}.{e['target_column']}"
            for e in edges
            if e.get("target_layer") == "gold_kimball" and e.get("target_column") == "total_amount"
        }
    )

    return {
        "report": {
            "title": state["title"],
            "change_type": state["change_type"],
            "edge_count": len(edges),
            "affected_tables": affected_tables,
            "affected_files": affected_files,
            "hashdiff_impacted": False,
            "derived_metrics": derived_metrics,
            "edges": edges,
            "code_hits": hits,
        }
    }


def build_impact_graph():
    g = StateGraph(ImpactState)
    g.add_node("init_scenario", init_scenario)
    g.add_node("fetch_lineage_and_code", fetch_lineage_and_code)
    g.add_node("assemble_report", assemble_report)

    g.add_edge(START, "init_scenario")
    g.add_edge("init_scenario", "fetch_lineage_and_code")
    g.add_edge("fetch_lineage_and_code", "assemble_report")
    g.add_edge("assemble_report", END)
    return g.compile()


impact_graph = build_impact_graph()


def run_impact_analysis(scenario_key: str) -> dict:
    return impact_graph.invoke({"scenario_key": scenario_key})["report"]
