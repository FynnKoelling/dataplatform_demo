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
        "title": "bronze_products.unit_price -> price_eur (Umbenennung)",
        "source_table": "bronze_products",
        "source_column": "unit_price",
        "change_type": "RENAME",
    },
    "drop_quantity": {
        "title": "bronze_orders.quantity entfernen",
        "source_table": "bronze_orders",
        "source_column": "quantity",
        "change_type": "DROP",
    },
    "change_customer_segment": {
        "title": "bronze_customers.segment Typänderung",
        "source_table": "bronze_customers",
        "source_column": "segment",
        "change_type": "TYPE_CHANGE",
    },
}

GENERIC_TOKENS = {
    "hashdiff",
    "prev_hashdiff",
    "load_dts",
    "valid_from_dts",
    "valid_to_dts",
}


class ImpactState(TypedDict, total=False):
    scenario_key: str
    scenario_title: str
    source_table: str
    source_column: str
    change_type: str
    lineage_edges: list[dict]
    code_hits: list[dict]
    report: dict


def _extract_rows(call_result: Any) -> list[dict]:
    if getattr(call_result, "is_error", False):
        raise RuntimeError(f"MCP-Tool meldete einen Fehler: {call_result}")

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


def _collect_search_tokens(source_column: str, edges: list[dict]) -> list[str]:
    specific_tokens: set[str] = {source_column}
    generic_tokens: set[str] = set()

    for edge in edges:
        for col in (edge.get("source_column"), edge.get("target_column")):
            if not col:
                continue
            if col in GENERIC_TOKENS:
                generic_tokens.add(col)
            else:
                specific_tokens.add(col)

    # Generische Tokens nur als Fallback mitnehmen, falls kaum spezifische Tokens existieren
    if len(specific_tokens) <= 1:
        return sorted(specific_tokens | generic_tokens)
    return sorted(specific_tokens)


def _score_code_hit(
    hit: dict,
    token: str,
    source_table: str,
    source_column: str,
    transform_files: set[str],
    affected_tables: set[str],
) -> tuple[int, str]:
    """
    Liefert einen Sortierschlüssel (höherer Score = relevanter).
    Höhere Werte werden zuerst sortiert.
    """
    file_path = hit.get("file", "")
    context_text = f"{hit.get('context', '')}\n{hit.get('snippet', '')}".lower()
    score = 0

    if file_path in transform_files:
        score += 100
    elif file_path.startswith("etl/"):
        score += 40
    elif file_path.startswith(("scripts/", "inspect/")):
        score += 10

    if token == source_column:
        score += 50
    elif token not in GENERIC_TOKENS:
        score += 25
    else:
        score -= 20

    if source_table.lower() in context_text:
        score += 30

    matched_tables = [tbl for tbl in affected_tables if tbl.lower() in context_text]
    if matched_tables:
        score += 25
    elif token in GENERIC_TOKENS:
        # Generischer Token (z. B. hashdiff) ohne Bezug zu betroffener Tabelle/Quelle
        score -= 60

    return score, f"{file_path}:{hit.get('line', 0):05d}"


async def _fetch_from_mcp(source_table: str, source_column: str) -> tuple[list[dict], list[dict]]:
    transport = PythonStdioTransport(
        script_path="mcp/mcp_server.py",
        python_cmd=sys.executable,
        cwd=os.getcwd(),
    )

    async with Client(transport) as client:
        lineage_res = await client.call_tool(
            "get_downstream_lineage",
            {"source_table": source_table, "source_column": source_column},
        )
        edges = _extract_rows(lineage_res)

        transform_files = {e["transform_file"] for e in edges if e.get("transform_file")}
        affected_tables = {source_table} | {
            tbl
            for e in edges
            for tbl in (e.get("source_table"), e.get("target_table"))
            if tbl
        }

        tokens = _collect_search_tokens(source_column, edges)

        best_by_location: dict[tuple[str, int], dict] = {}
        for token in tokens:
            code_res = await client.call_tool(
                "find_code_references",
                {"needle": token},
            )
            for raw_hit in _extract_rows(code_res):
                loc_key = (raw_hit["file"], raw_hit["line"])
                enriched = {
                    **raw_hit,
                    "matched_token": token,
                    "in_transform_file": raw_hit["file"] in transform_files,
                }
                score, _ = _score_code_hit(
                    enriched,
                    token=token,
                    source_table=source_table,
                    source_column=source_column,
                    transform_files=transform_files,
                    affected_tables=affected_tables,
                )
                enriched["relevance_score"] = score

                existing = best_by_location.get(loc_key)
                if existing is None or score > existing["relevance_score"]:
                    best_by_location[loc_key] = enriched

        ranked_hits = sorted(
            best_by_location.values(),
            key=lambda h: (
                -h["relevance_score"],
                0 if h["in_transform_file"] else 1,
                h["file"],
                h["line"],
            ),
        )
        return edges, ranked_hits


def _run_async(coro):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    raise RuntimeError("Event-Loop läuft bereits; bitte run_impact_analysis_async verwenden.")


def init_scenario(state: ImpactState) -> ImpactState:
    key = state["scenario_key"]
    if key not in SCENARIOS:
        raise ValueError(f"Unbekanntes Szenario: {key}")
    cfg = SCENARIOS[key]
    return {
        "scenario_title": cfg["title"],
        "source_table": cfg["source_table"],
        "source_column": cfg["source_column"],
        "change_type": cfg["change_type"],
    }


def collect_lineage_and_code(state: ImpactState) -> ImpactState:
    edges, hits = _run_async(_fetch_from_mcp(state["source_table"], state["source_column"]))
    return {
        "lineage_edges": edges,
        "code_hits": hits,
    }


def build_report(state: ImpactState) -> ImpactState:
    edges = state.get("lineage_edges", [])
    hits = state.get("code_hits", [])

    affected_tables = sorted({e["target_table"] for e in edges})
    affected_files = sorted(
        {e["transform_file"] for e in edges if e.get("transform_file")}
        | {h["file"] for h in hits if h.get("in_transform_file") and h.get("file")}
    )
    hashdiff_impacted = any(e.get("target_column") == "hashdiff" for e in edges)
    derived_metrics = sorted(
        {
            f"{e['target_table']}.{e['target_column']}"
            for e in edges
            if e.get("target_layer") == "gold_kimball" and e.get("target_column") == "total_amount"
        }
    )

    return {
        "report": {
            "title": state["scenario_title"],
            "change_type": state["change_type"],
            "edge_count": len(edges),
            "affected_tables": affected_tables,
            "affected_files": affected_files,
            "hashdiff_impacted": hashdiff_impacted,
            "derived_metrics": derived_metrics,
            "edges": edges,
            "code_hits": hits,
        }
    }


def build_graph():
    builder = StateGraph(ImpactState)
    builder.add_node("init_scenario", init_scenario)
    builder.add_node("collect_lineage_and_code", collect_lineage_and_code)
    builder.add_node("build_report", build_report)

    builder.add_edge(START, "init_scenario")
    builder.add_edge("init_scenario", "collect_lineage_and_code")
    builder.add_edge("collect_lineage_and_code", "build_report")
    builder.add_edge("build_report", END)
    return builder.compile()


impact_graph = build_graph()


def run_impact_analysis(scenario_key: str) -> dict:
    result = impact_graph.invoke({"scenario_key": scenario_key})
    return result["report"]


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "agent" else Path.cwd()
    os.chdir(root_directory)

    report = run_impact_analysis("rename_unit_price")

    print(json.dumps(report, indent=2, ensure_ascii=False))
