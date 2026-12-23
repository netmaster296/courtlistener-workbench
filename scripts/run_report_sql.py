# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Run DuckDB analytics reports in warehouse/reports/sql/ against the warehouse.

Loads `warehouse/views.sql` (generating views in memory directly from the active
warehouse root if `views.sql` is absent or points elsewhere) and executes each
statement in the target `.sql` report file, printing results as Markdown tables.

Usage:
    python scripts/run_report_sql.py most_cited_precedents
    python scripts/run_report_sql.py inter_circuit_citations --max-rows 50
    python scripts/run_report_sql.py --all
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

try:
    from scripts.build_manifest import render_views_sql
    from scripts.schema_defs import get_root
except ImportError:
    from build_manifest import render_views_sql
    from schema_defs import get_root

RESULT_TYPES = {"SELECT", "EXPLAIN", "PRAGMA", "CALL"}


def find_sql(root: Path, name: str) -> Path:
    """Resolve a report name or explicit path to its `.sql` file."""
    candidate = Path(name)
    if candidate.is_file():
        return candidate
    stem = name[:-4] if name.lower().endswith(".sql") else name
    repo_sql_dir = Path(__file__).resolve().parents[1] / "warehouse" / "reports" / "sql"
    for folder in (root / "warehouse" / "reports" / "sql", repo_sql_dir):
        path = folder / f"{stem}.sql"
        if path.is_file():
            return path
    raise SystemExit(f"No report SQL named {name!r} found under {root / 'warehouse' / 'reports' / 'sql'}")


def format_markdown_table(columns: list[str], rows: list[tuple], max_rows: int = 200) -> str:
    """Format query result rows as a GitHub-Flavored Markdown table."""
    lines = [
        "| " + " | ".join(columns) + " |",
        "|" + "---|" * len(columns),
    ]
    shown = rows if max_rows <= 0 else rows[:max_rows]
    for row in shown:
        cells = ["" if v is None else str(v).replace("|", "/") for v in row]
        lines.append("| " + " | ".join(cells) + " |")
    if len(shown) < len(rows):
        lines.append(f"... {len(rows) - len(shown)} more rows (use --max-rows 0 to print all)")
    lines.append(f"({len(rows)} rows)")
    return "\n".join(lines)


def execute_report(
    root: Path,
    sql_path: Path,
    max_rows: int = 200,
    dry_run: bool = False,
    views_file: Path | None = None,
) -> list[tuple[list[str], list[tuple]]]:
    """Load warehouse views and run all SQL statements in `sql_path`."""
    warehouse_dir = root / "warehouse"
    (warehouse_dir / "tmp").mkdir(parents=True, exist_ok=True)
    report_sql = sql_path.read_text(encoding="utf-8-sig")

    if views_file and views_file.is_file():
        views_sql = views_file.read_text(encoding="utf-8-sig")
    else:
        views_sql = render_views_sql(warehouse_dir, remote_base_url=None)

    if dry_run:
        print(views_sql)
        print(report_sql)
        return []

    results: list[tuple[list[str], list[tuple]]] = []
    con = duckdb.connect()
    try:
        con.execute(f"PRAGMA temp_directory='{(warehouse_dir / 'tmp').as_posix()}'")
        for stmt in duckdb.extract_statements(views_sql):
            if stmt.query.strip():
                con.execute(stmt.query)

        statements = duckdb.extract_statements(report_sql)
        for idx, stmt in enumerate(statements, 1):
            kind = getattr(stmt.type, "name", str(stmt.type))
            con.execute(stmt.query)
            if kind in RESULT_TYPES and con.description:
                cols = [d[0] for d in con.description]
                rows = con.fetchall()
                results.append((cols, rows))
                preview = " ".join(stmt.query.strip().split())[:100]
                print(f"\n-- {sql_path.name} [{idx}/{len(statements)}]: {preview}")
                print(format_markdown_table(cols, rows, max_rows=max_rows))
    finally:
        con.close()
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("report", nargs="?", default=None, help="Report name (e.g. most_cited_precedents) or path")
    parser.add_argument("--root", type=Path, default=None, help="Warehouse root (default: CLW_ROOT or repo root)")
    parser.add_argument("--all", action="store_true", help="Run all SQL reports under warehouse/reports/sql/")
    parser.add_argument("--views", type=Path, default=None, help="Explicit views.sql path (e.g. remote httpfs views)")
    parser.add_argument("--max-rows", type=int, default=200, help="Maximum rows printed per result (0 = all)")
    parser.add_argument("--dry-run", action="store_true", help="Print resolved views + report SQL and exit")
    args = parser.parse_args(argv)

    root = get_root(args.root)
    if args.all:
        sql_dir = Path(__file__).resolve().parents[1] / "warehouse" / "reports" / "sql"
        paths = sorted(sql_dir.glob("*.sql"))
    elif args.report:
        paths = [find_sql(root, args.report)]
    else:
        parser.error("Provide a report name/path or pass --all.")

    for path in paths:
        try:
            execute_report(root, path, max_rows=args.max_rows, dry_run=args.dry_run, views_file=args.views)
        except duckdb.Error as exc:
            print(f"-- {path.name} failed: {exc}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
