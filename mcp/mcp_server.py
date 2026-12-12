from pathlib import Path
import duckdb
from fastmcp import FastMCP

mcp = FastMCP("ImpactAnalysisMCP")

DB_PATH = Path("data_platform/metadata/platform_catalog.duckdb")
PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _connect_db() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(DB_PATH), read_only=True)


@mcp.tool()
def trace_column_lineage(source_table: str, source_column: str) -> list[dict]:
    """
    Löst die Column Lineage rekursiv über alle Layer auf.
    Ignoriert Self-Loops und hashdiff-Einträge.
    """
    visited_states: set[tuple[str, str]] = set()
    seen_edges: set[tuple[str, str, str, str, str, str, str]] = set()
    results: list[dict] = []

    def _walk(tbl: str, col: str) -> None:
        state = (tbl, col)
        if state in visited_states:
            return
        visited_states.add(state)

        with _connect_db() as con:
            rows = con.execute(
                """
                SELECT DISTINCT
                    source_layer,
                    source_table,
                    source_column,
                    target_layer,
                    target_table,
                    target_column,
                    transform_file
                FROM column_lineage
                WHERE source_table = ?
                  AND source_column = ?
                  AND target_column != 'hashdiff'
                  AND NOT (source_table = target_table AND source_column = target_column)
                ORDER BY target_layer, target_table, target_column
                """,
                [tbl, col],
            ).fetchall()

        for r in rows:
            edge_key = (r[0], r[1], r[2], r[3], r[4], r[5], r[6] or "")
            if edge_key not in seen_edges:
                seen_edges.add(edge_key)
                results.append(
                    {
                        "source_layer": r[0],
                        "source_table": r[1],
                        "source_column": r[2],
                        "target_layer": r[3],
                        "target_table": r[4],
                        "target_column": r[5],
                        "transform_file": r[6],
                    }
                )
            # Rekursiv weiterverfolgen (LayerB.TabelleB.SpalteB -> LayerC...)
            if r[4] and r[5] and r[5] != "hashdiff":
                _walk(r[4], r[5])

    _walk(source_table, source_column)
    return results


@mcp.tool()
def find_column_in_file(column_name: str, file_path: str, context_lines: int = 5) -> list[dict]:
    """
    Sucht gezielt nach `column_name` in `file_path` und liefert Treffer
    inklusive `context_lines` Zeilen davor und danach.
    """
    target_file = (PROJECT_ROOT / file_path).resolve()
    if PROJECT_ROOT not in target_file.parents and target_file != PROJECT_ROOT:
        raise ValueError(f"Ungültiger Dateipfad: {file_path}")
    if not target_file.exists() or not target_file.is_file():
        return []

    lines = target_file.read_text(encoding="utf-8").splitlines()
    needle = column_name.lower()
    hits: list[dict] = []

    for idx, line in enumerate(lines, start=1):
        if needle in line.lower():
            start_idx = max(0, idx - 1 - context_lines)
            end_idx = min(len(lines), idx + context_lines)
            snippet_lines = [
                f"{ln_no:4d}: {lines[ln_no - 1]}"
                for ln_no in range(start_idx + 1, end_idx + 1)
            ]
            hits.append(
                {
                    "file": file_path,
                    "line": idx,
                    "column_name": column_name,
                    "snippet": line.strip(),
                    "context": "\n".join(snippet_lines),
                }
            )

    return hits


if __name__ == "__main__":
    mcp.run()
