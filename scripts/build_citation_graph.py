# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Build the directed judicial citation graph, court citation matrix, and PageRank authority scores.

Produces three Zstd-compressed Parquet tables under `warehouse/graph/`:
- `citation_edges.parquet`: enriched directed edges (citing -> cited opinion, cluster, court, year)
- `court_citations.parquet`: aggregated court-to-court citation flows
- `opinion_authority.parquet`: in-degree, out-degree, weighted degrees, and iterative PageRank

Also writes graph convergence & summary diagnostics to `warehouse/qc/citation_graph.md`.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb

try:
    from scripts.build_warehouse import table_parquet_read_expr
    from scripts.schema_defs import get_root
except ImportError:
    from build_warehouse import table_parquet_read_expr
    from schema_defs import get_root


@dataclass(frozen=True)
class CitationGraphStats:
    """Summary metrics and PageRank convergence diagnostics."""

    edge_count: int
    unique_directed_edges: int
    node_count: int
    dangling_node_count: int
    court_pair_count: int
    damping: float
    iterations: int
    converged: bool
    l1_delta: float
    pagerank_sum: float


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def build_citation_graph(
    root: Path,
    damping: float = 0.85,
    max_iter: int = 100,
    tol: float = 1e-9,
    memory_limit: str | None = None,
    threads: int | None = None,
) -> CitationGraphStats:
    """Compute citation edges, court-to-court citation matrix, and iterative PageRank."""
    if not (0.0 < damping < 1.0):
        raise ValueError(f"damping must be in (0, 1); got {damping}")

    core_dir = root / "warehouse" / "core"
    graph_dir = root / "warehouse" / "graph"
    qc_dir = root / "warehouse" / "qc"
    tmp_dir = root / "warehouse" / "tmp"
    for d in (graph_dir, qc_dir, tmp_dir):
        d.mkdir(parents=True, exist_ok=True)

    cmap_expr = table_parquet_read_expr(core_dir, "citation_map")
    if not cmap_expr:
        raise FileNotFoundError(
            f"Missing core citation_map Parquet under {core_dir}. Run scripts/build_warehouse.py first."
        )

    opinions_expr = table_parquet_read_expr(core_dir, "opinions")
    clusters_expr = table_parquet_read_expr(core_dir, "clusters")
    dockets_expr = table_parquet_read_expr(core_dir, "dockets")
    courts_expr = table_parquet_read_expr(core_dir, "courts")

    con = duckdb.connect()
    try:
        con.execute(f"PRAGMA temp_directory='{_sql_path(tmp_dir)}'")
        if memory_limit:
            con.execute(f"SET memory_limit='{memory_limit}'")
        if threads:
            con.execute(f"SET threads={int(threads)}")

        # 1. Materialize opinion metadata lookup (gracefully degrades if upstream layers omitted).
        if opinions_expr:
            if clusters_expr and dockets_expr:
                con.execute(
                    f"""
                    CREATE TEMP TABLE _op_meta AS
                    SELECT
                        op.id::BIGINT AS opinion_id,
                        op.cluster_id::BIGINT AS cluster_id,
                        cl.docket_id::BIGINT AS docket_id,
                        COALESCE(cl.court_id, d.court_id)::VARCHAR AS court_id,
                        cl.decision_year::INTEGER AS decision_year,
                        cl.case_name::VARCHAR AS case_name,
                        cl.precedential_status::VARCHAR AS precedential_status
                    FROM {opinions_expr} op
                    LEFT JOIN {clusters_expr} cl ON op.cluster_id = cl.id
                    LEFT JOIN {dockets_expr} d ON cl.docket_id = d.id
                    """
                )
            elif clusters_expr:
                con.execute(
                    f"""
                    CREATE TEMP TABLE _op_meta AS
                    SELECT
                        op.id::BIGINT AS opinion_id,
                        op.cluster_id::BIGINT AS cluster_id,
                        cl.docket_id::BIGINT AS docket_id,
                        cl.court_id::VARCHAR AS court_id,
                        cl.decision_year::INTEGER AS decision_year,
                        cl.case_name::VARCHAR AS case_name,
                        cl.precedential_status::VARCHAR AS precedential_status
                    FROM {opinions_expr} op
                    LEFT JOIN {clusters_expr} cl ON op.cluster_id = cl.id
                    """
                )
            else:
                con.execute(
                    f"""
                    CREATE TEMP TABLE _op_meta AS
                    SELECT
                        op.id::BIGINT AS opinion_id,
                        op.cluster_id::BIGINT AS cluster_id,
                        NULL::BIGINT AS docket_id,
                        NULL::VARCHAR AS court_id,
                        NULL::INTEGER AS decision_year,
                        NULL::VARCHAR AS case_name,
                        NULL::VARCHAR AS precedential_status
                    FROM {opinions_expr} op
                    """
                )
        else:
            con.execute(
                f"""
                CREATE TEMP TABLE _op_meta AS
                SELECT DISTINCT
                    opinion_id::BIGINT AS opinion_id,
                    NULL::BIGINT AS cluster_id,
                    NULL::BIGINT AS docket_id,
                    NULL::VARCHAR AS court_id,
                    NULL::INTEGER AS decision_year,
                    NULL::VARCHAR AS case_name,
                    NULL::VARCHAR AS precedential_status
                FROM (
                    SELECT citing_opinion_id AS opinion_id FROM {cmap_expr}
                    UNION
                    SELECT cited_opinion_id AS opinion_id FROM {cmap_expr}
                ) u
                WHERE opinion_id IS NOT NULL
                """
            )

        # 2. Directed citation_edges.parquet
        edges_path = graph_dir / "citation_edges.parquet"
        con.execute(
            f"""
            CREATE TEMP TABLE _edges AS
            SELECT
                cm.id::BIGINT AS citation_map_id,
                cm.citing_opinion_id::BIGINT AS citing_opinion_id,
                cm.cited_opinion_id::BIGINT AS cited_opinion_id,
                COALESCE(cm.depth, 1)::INTEGER AS depth,
                src.cluster_id AS citing_cluster_id,
                dst.cluster_id AS cited_cluster_id,
                src.docket_id AS citing_docket_id,
                dst.docket_id AS cited_docket_id,
                src.court_id AS citing_court_id,
                dst.court_id AS cited_court_id,
                src.decision_year AS citing_decision_year,
                dst.decision_year AS cited_decision_year,
                CASE
                    WHEN src.court_id IS NOT NULL AND dst.court_id IS NOT NULL
                    THEN src.court_id <> dst.court_id
                    ELSE NULL
                END AS is_cross_court,
                (cm.citing_opinion_id = cm.cited_opinion_id) AS is_self_citation
            FROM {cmap_expr} cm
            LEFT JOIN _op_meta src ON cm.citing_opinion_id = src.opinion_id
            LEFT JOIN _op_meta dst ON cm.cited_opinion_id = dst.opinion_id
            """
        )
        con.execute(f"COPY _edges TO '{_sql_path(edges_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        edge_count = int(con.execute("SELECT COUNT(*) FROM _edges").fetchone()[0])

        # 3. Court-to-court citation matrix (court_citations.parquet)
        court_cit_path = graph_dir / "court_citations.parquet"
        if courts_expr:
            courts_join = f"""
                LEFT JOIN (SELECT id, short_name, jurisdiction FROM {courts_expr}) cf ON e.citing_court_id = cf.id
                LEFT JOIN (SELECT id, short_name, jurisdiction FROM {courts_expr}) ct ON e.cited_court_id = ct.id
            """
            citing_name_expr = "cf.short_name::VARCHAR"
            cited_name_expr = "ct.short_name::VARCHAR"
            citing_jur_expr = "cf.jurisdiction::VARCHAR"
            cited_jur_expr = "ct.jurisdiction::VARCHAR"
        else:
            courts_join = ""
            citing_name_expr = "NULL::VARCHAR"
            cited_name_expr = "NULL::VARCHAR"
            citing_jur_expr = "NULL::VARCHAR"
            cited_jur_expr = "NULL::VARCHAR"

        con.execute(
            f"""
            CREATE TEMP TABLE _court_citations AS
            SELECT
                e.citing_court_id,
                e.cited_court_id,
                {citing_name_expr} AS citing_court_name,
                {cited_name_expr} AS cited_court_name,
                {citing_jur_expr} AS citing_jurisdiction,
                {cited_jur_expr} AS cited_jurisdiction,
                COUNT(*)::BIGINT AS edge_count,
                SUM(e.depth)::BIGINT AS total_depth,
                COUNT(DISTINCT e.citing_opinion_id)::BIGINT AS distinct_citing_opinions,
                COUNT(DISTINCT e.cited_opinion_id)::BIGINT AS distinct_cited_opinions,
                (e.citing_court_id = e.cited_court_id) AS is_self_court
            FROM _edges e
            {courts_join}
            WHERE e.citing_court_id IS NOT NULL AND e.cited_court_id IS NOT NULL
            GROUP BY 1, 2, 3, 4, 5, 6
            ORDER BY edge_count DESC, citing_court_id ASC, cited_court_id ASC
            """
        )
        con.execute(f"COPY _court_citations TO '{_sql_path(court_cit_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        court_pair_count = int(con.execute("SELECT COUNT(*) FROM _court_citations").fetchone()[0])

        # 4. Deduplicated directed graph for PageRank + degree metrics
        con.execute(
            """
            CREATE TEMP TABLE _pr_edges AS
            SELECT
                citing_opinion_id AS src,
                cited_opinion_id AS dst,
                SUM(depth)::BIGINT AS edge_depth
            FROM _edges
            WHERE citing_opinion_id IS NOT NULL
              AND cited_opinion_id IS NOT NULL
              AND citing_opinion_id <> cited_opinion_id
            GROUP BY 1, 2
            """
        )
        unique_directed_edges = int(con.execute("SELECT COUNT(*) FROM _pr_edges").fetchone()[0])

        con.execute(
            """
            CREATE TEMP TABLE _nodes AS
            SELECT
                m.opinion_id,
                COALESCE(in_d.in_degree, 0)::BIGINT AS in_degree,
                COALESCE(out_d.out_degree, 0)::BIGINT AS out_degree,
                COALESCE(in_d.weighted_in_degree, 0)::BIGINT AS weighted_in_degree,
                COALESCE(out_d.weighted_out_degree, 0)::BIGINT AS weighted_out_degree
            FROM _op_meta m
            LEFT JOIN (
                SELECT dst AS opinion_id, COUNT(*)::BIGINT AS in_degree, SUM(edge_depth)::BIGINT AS weighted_in_degree
                FROM _pr_edges GROUP BY 1
            ) in_d ON m.opinion_id = in_d.opinion_id
            LEFT JOIN (
                SELECT src AS opinion_id, COUNT(*)::BIGINT AS out_degree, SUM(edge_depth)::BIGINT AS weighted_out_degree
                FROM _pr_edges GROUP BY 1
            ) out_d ON m.opinion_id = out_d.opinion_id
            """
        )
        node_count = int(con.execute("SELECT COUNT(*) FROM _nodes").fetchone()[0])
        dangling_count = int(con.execute("SELECT COUNT(*) FROM _nodes WHERE out_degree = 0").fetchone()[0])

        # Iterative damped PageRank with exact uniform redistribution of dangling-node mass.
        iterations = 0
        l1_delta = 0.0
        converged = True
        if node_count > 0:
            init_pr = 1.0 / float(node_count)
            con.execute(
                f"CREATE TEMP TABLE _pr_curr AS SELECT opinion_id, {init_pr:.17g}::DOUBLE AS pr FROM _nodes"
            )
            converged = False
            for step in range(1, max_iter + 1):
                iterations = step
                dangling_mass = float(
                    con.execute(
                        """
                        SELECT COALESCE(SUM(c.pr), 0.0)
                        FROM _pr_curr c
                        JOIN _nodes n ON c.opinion_id = n.opinion_id
                        WHERE n.out_degree = 0
                        """
                    ).fetchone()[0]
                )
                base_mass = ((1.0 - damping) + damping * dangling_mass) / float(node_count)
                con.execute("DROP TABLE IF EXISTS _pr_next")
                con.execute(
                    f"""
                    CREATE TEMP TABLE _pr_next AS
                    WITH contrib AS (
                        SELECT
                            e.dst AS opinion_id,
                            SUM(c.pr / n.out_degree::DOUBLE) AS incoming
                        FROM _pr_edges e
                        JOIN _pr_curr c ON e.src = c.opinion_id
                        JOIN _nodes n ON e.src = n.opinion_id
                        GROUP BY 1
                    )
                    SELECT
                        n.opinion_id,
                        ({base_mass:.17g}::DOUBLE + {damping:.17g}::DOUBLE * COALESCE(ct.incoming, 0.0)) AS pr
                    FROM _nodes n
                    LEFT JOIN contrib ct ON n.opinion_id = ct.opinion_id
                    """
                )
                l1_delta = float(
                    con.execute(
                        """
                        SELECT COALESCE(SUM(ABS(nx.pr - cu.pr)), 0.0)
                        FROM _pr_next nx
                        JOIN _pr_curr cu ON nx.opinion_id = cu.opinion_id
                        """
                    ).fetchone()[0]
                )
                con.execute("DROP TABLE _pr_curr")
                con.execute("ALTER TABLE _pr_next RENAME TO _pr_curr")
                if l1_delta < tol:
                    converged = True
                    break
        else:
            con.execute("CREATE TEMP TABLE _pr_curr (opinion_id BIGINT, pr DOUBLE)")

        pagerank_sum = float(con.execute("SELECT COALESCE(SUM(pr), 0.0) FROM _pr_curr").fetchone()[0])

        # 5. Materialize opinion_authority.parquet
        auth_path = graph_dir / "opinion_authority.parquet"
        con.execute(
            """
            CREATE TEMP TABLE _opinion_authority AS
            SELECT
                n.opinion_id,
                m.cluster_id,
                m.docket_id,
                m.court_id,
                m.decision_year,
                m.case_name,
                m.precedential_status,
                n.in_degree,
                n.out_degree,
                n.weighted_in_degree,
                n.weighted_out_degree,
                p.pr::DOUBLE AS pagerank,
                RANK() OVER (ORDER BY p.pr DESC, n.in_degree DESC, n.opinion_id ASC)::BIGINT AS pagerank_rank
            FROM _nodes n
            JOIN _op_meta m ON n.opinion_id = m.opinion_id
            JOIN _pr_curr p ON n.opinion_id = p.opinion_id
            ORDER BY pagerank_rank ASC, n.opinion_id ASC
            """
        )
        con.execute(f"COPY _opinion_authority TO '{_sql_path(auth_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")

        top_rows = con.execute(
            """
            SELECT pagerank_rank, opinion_id, court_id, decision_year, case_name, in_degree, out_degree, pagerank
            FROM _opinion_authority
            ORDER BY pagerank_rank ASC, opinion_id ASC
            LIMIT 15
            """
        ).fetchall()
    finally:
        con.close()

    stats = CitationGraphStats(
        edge_count=edge_count,
        unique_directed_edges=unique_directed_edges,
        node_count=node_count,
        dangling_node_count=dangling_count,
        court_pair_count=court_pair_count,
        damping=damping,
        iterations=iterations,
        converged=converged,
        l1_delta=l1_delta,
        pagerank_sum=pagerank_sum,
    )
    _write_graph_qc(qc_dir / "citation_graph.md", stats, top_rows)
    return stats


def _write_graph_qc(md_path: Path, stats: CitationGraphStats, top_rows: list[tuple]) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines = [
        "# Citation Graph & PageRank Authority Audit",
        "",
        f"- **Built at (UTC):** `{ts}`",
        f"- **Directed edges (`citation_edges.parquet`):** {stats.edge_count:,} ({stats.unique_directed_edges:,} unique non-self pairs)",
        f"- **Opinion nodes (`opinion_authority.parquet`):** {stats.node_count:,} ({stats.dangling_node_count:,} dangling nodes with `out_degree = 0`)",
        f"- **Court-to-court pairs (`court_citations.parquet`):** {stats.court_pair_count:,}",
        f"- **PageRank parameters:** damping = `{stats.damping}`, iterations = `{stats.iterations}`, converged = `{stats.converged}`",
        f"- **Convergence diagnostics:** final L1 delta = `{stats.l1_delta:.3e}`, probability mass sum = `{stats.pagerank_sum:.12f}`",
        "",
        "## Top opinions by PageRank authority",
        "",
        "| Rank | Opinion ID | Court | Year | Case name | In-degree | Out-degree | PageRank |",
        "|---:|---:|---|---:|---|---:|---:|---:|",
    ]
    for r in top_rows:
        rank, op_id, court_id, year, case_name, in_d, out_d, pr = r
        lines.append(
            f"| {rank} | {op_id} | {court_id or ''} | {'' if year is None else year} | "
            f"{(case_name or '').replace('|', '/')} | {in_d:,} | {out_d:,} | {pr:.8f} |"
        )
    lines.append("")
    md_path.write_text("\n".join(lines), encoding="utf-8", newline="\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=None, help="Warehouse root (default: CLW_ROOT or repo root)")
    parser.add_argument("--damping", type=float, default=0.85, help="PageRank damping factor (default: 0.85)")
    parser.add_argument("--max-iter", type=int, default=100, help="Maximum PageRank power iterations")
    parser.add_argument("--tol", type=float, default=1e-9, help="L1 convergence tolerance")
    parser.add_argument("--memory-limit", default=None, help="DuckDB memory limit (e.g. '8GB')")
    parser.add_argument("--threads", type=int, default=None, help="DuckDB worker threads")
    args = parser.parse_args(argv)

    root = get_root(args.root)
    stats = build_citation_graph(
        root=root,
        damping=args.damping,
        max_iter=args.max_iter,
        tol=args.tol,
        memory_limit=args.memory_limit,
        threads=args.threads,
    )
    print(
        f"Citation graph built: nodes={stats.node_count:,} edges={stats.edge_count:,} "
        f"court_pairs={stats.court_pair_count:,} pagerank_iters={stats.iterations} "
        f"l1_delta={stats.l1_delta:.3e} sum={stats.pagerank_sum:.12f}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
