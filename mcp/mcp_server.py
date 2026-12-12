import logging
import os
import sys
from pathlib import Path
import duckdb
from fastmcp import FastMCP

logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(levelname)s: %(message)s")
logger = logging.getLogger("lineage_mcp_server")

SEARCH_FOLDERS = ["etl"]

mcp = FastMCP("DataPlatformLineageServer")


def _get_connection() -> duckdb.DuckDBPyConnection:
    return duckdb.connect("data_platform/metadata/platform_catalog.duckdb", read_only=True)


@mcp.tool
def get_downstream_lineage(source_table: str, source_column: str) -> list[dict]:
    """Liefert alle direkten und indirekten Downstream-Lineage-Kanten ab einer Bronze-Spalte."""
    sql = """
    WITH RECURSIVE chain AS (
        SELECT
            source_layer,
            source_table,
            source_column,
            target_layer,
            target_table,
            target_column,
            transform_file,
            1 AS depth
        FROM column_lineage
        WHERE source_table = ? AND source_column = ?

        UNION ALL

        SELECT
            c.source_layer,
            c.source_table,
            c.source_column,
            cl.target_layer,
            cl.target_table,
            cl.target_column,
            cl.transform_file,
            c.depth + 1
        FROM chain c
        JOIN column_lineage cl
          ON cl.source_table = c.target_table
         AND cl.source_column = c.target_column
        WHERE c.depth < 10
    )
    SELECT DISTINCT
        source_layer,
        source_table,
        source_column,
        target_layer,
        target_table,
        target_column,
        transform_file,
        depth
    FROM chain
    ORDER BY depth, target_layer, target_table, target_column
    """
    with _get_connection() as con:
        rows = con.execute(sql, [source_table, source_column]).fetchall()
        columns = [desc[0] for desc in con.description]

    logger.info("Lineage abgefragt für %s.%s (%d Kanten)", source_table, source_column, len(rows))
    return [dict(zip(columns, row)) for row in rows]


@mcp.tool
def find_code_references(needle: str, context_lines: int = 3) -> list[dict]:
    """Sucht deterministisch nach einem Spalten- oder Tabellennamen inklusive Code-Kontext."""
    if not needle or not needle.strip():
        return []

    radius = max(0, min(context_lines, 10))
    hits: list[dict] = []

    for folder in SEARCH_FOLDERS:
        folder_path = Path.cwd() / folder
        if not folder_path.exists():
            continue
        for py_file in sorted(folder_path.glob("*.py")):
            lines = py_file.read_text(encoding="utf-8").splitlines()
            total = len(lines)
            for idx, line in enumerate(lines):
                if needle in line:
                    start_idx = max(0, idx - radius)
                    end_idx = min(total, idx + radius + 1)
                    snippet_block = "\n".join(
                        f"{n + 1:>4}: {lines[n]}" for n in range(start_idx, end_idx)
                    )
                    hits.append(
                        {
                            "file": f"{folder}/{py_file.name}",
                            "line": idx + 1,
                            "snippet": line.strip(),
                            "context": snippet_block,
                        }
                    )

    logger.info("Code-Suche für '%s': %d Treffer", needle, len(hits))
    return hits


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "mcp" else Path.cwd()
    os.chdir(root_directory)

    mcp.run(transport="stdio")