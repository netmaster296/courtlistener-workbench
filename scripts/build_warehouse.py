# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Streaming DuckDB 2.0 + PyArrow 26 ETL for CourtListener bulk-data exports.

Converts PostgreSQL-exported `.csv.bz2` (or `.csv.gz` / `.csv`) bulk files into
typed, Zstd-compressed Parquet tables under `warehouse/core/`, while reconciling
Free Law Project's live-export foreign-key orphans into
`warehouse/quarantine/*_orphans.parquet` and writing `warehouse/qc/integrity_audit.md`.
"""

from __future__ import annotations

import argparse
import json
import shutil
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import duckdb

try:
    from scripts.schema_defs import (
        CLUSTERS_NARRATIVE_COLUMNS,
        OPINIONS_FULL_TEXT_COLUMNS,
        SLUG_TO_WAREHOUSE_TABLE,
        TABLE_CSV_COLUMNS,
        get_root,
        open_arrow_csv_stream,
        pg_bool_sql,
    )
except ImportError:
    from schema_defs import (
        CLUSTERS_NARRATIVE_COLUMNS,
        OPINIONS_FULL_TEXT_COLUMNS,
        SLUG_TO_WAREHOUSE_TABLE,
        TABLE_CSV_COLUMNS,
        get_root,
        open_arrow_csv_stream,
        pg_bool_sql,
    )

BUILD_ORDER: tuple[str, ...] = (
    "courts",
    "courthouses",
    "court-appeals-to",
    "dockets",
    "opinion-clusters",
    "opinions",
    "citations",
    "citation-map",
)


@dataclass
class TableAudit:
    """Referential-integrity and row-count accounting for one ingested table."""

    table: str
    source_file: str
    raw_rows: int
    valid_rows: int
    quarantined_rows: int
    orphan_rate_pct: float
    partition_scheme: str
    core_output: str
    quarantine_output: str
    fk_checked: str
    reason_counts: dict[str, int] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)


def locate_raw_file(raw_dir: Path, slug: str, snapshot_date: str | None = None) -> Path | None:
    """Locate a bulk CSV file for `slug` under `raw_dir` (exact date or latest)."""
    if not raw_dir.exists():
        return None
    suffixes = (".csv.bz2", ".csv.gz", ".csv")
    if snapshot_date:
        for suf in suffixes:
            candidate = raw_dir / f"{slug}-{snapshot_date}{suf}"
            if candidate.is_file():
                return candidate
    matches: list[Path] = []
    for suf in suffixes:
        matches.extend(raw_dir.glob(f"{slug}-*{suf}"))
        exact = raw_dir / f"{slug}{suf}"
        if exact.is_file():
            matches.append(exact)
    if not matches:
        return None
    # Prefer latest filename lexicographically (YYYY-MM-DD sorts ascending), then .csv.bz2
    matches.sort(key=lambda p: (p.name, p.stat().st_size))
    return matches[-1]


def resolve_raw_dir(root: Path, raw_dir_arg: Path | None, snapshot_date: str | None) -> Path:
    """Resolve raw input directory (explicit path, raw/<snapshot>, or latest raw/* subdir)."""
    if raw_dir_arg is not None:
        return raw_dir_arg.resolve()
    base_raw = root / "raw"
    if snapshot_date and (base_raw / snapshot_date).is_dir():
        return base_raw / snapshot_date
    if base_raw.is_dir():
        dated_dirs = sorted(p for p in base_raw.iterdir() if p.is_dir())
        if dated_dirs:
            return dated_dirs[-1]
    return base_raw


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def table_parquet_read_expr(core_dir: Path, table_name: str) -> str | None:
    """Return a DuckDB `read_parquet(...)` SQL fragment for a materialized core table."""
    single_file = core_dir / f"{table_name}.parquet"
    part_dir = core_dir / table_name
    if part_dir.is_dir() and any(part_dir.rglob("*.parquet")):
        glob_str = _sql_path(part_dir / "**" / "*.parquet")
        return f"read_parquet('{glob_str}', hive_partitioning=true, union_by_name=true)"
    if single_file.is_file():
        return f"read_parquet('{_sql_path(single_file)}')"
    return None


def _clear_target(core_dir: Path, table_name: str) -> None:
    """Remove any prior single file or partitioned directory for `table_name`."""
    single_file = core_dir / f"{table_name}.parquet"
    part_dir = core_dir / table_name
    if single_file.is_file():
        single_file.unlink()
    if part_dir.is_dir():
        shutil.rmtree(part_dir)


def _write_parquet(
    con: duckdb.DuckDBPyConnection,
    query: str,
    core_dir: Path,
    table_name: str,
    partition_col: str | None,
    row_count: int,
) -> tuple[str, str]:
    """Write query output as Zstd Parquet (single file or Hive-partitioned directory)."""
    _clear_target(core_dir, table_name)
    if partition_col and row_count > 0:
        out_dir = core_dir / table_name
        out_dir.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"COPY ({query}) TO '{_sql_path(out_dir)}' "
            f"(FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY ({partition_col}), OVERWRITE_OR_IGNORE true)"
        )
        return f"warehouse/core/{table_name}/", f"hive:{partition_col}"

    out_file = core_dir / f"{table_name}.parquet"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    con.execute(
        f"COPY ({query}) TO '{_sql_path(out_file)}' "
        f"(FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    scheme = f"single (empty {partition_col})" if partition_col else "single"
    return f"warehouse/core/{table_name}.parquet", scheme


def _stage_csv(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    include_columns: tuple[str, ...] | list[str],
    select_sql: str,
    stage_name: str,
    large_strings: bool = False,
) -> int:
    """Stream a raw CSV through PyArrow into a DuckDB temporary typed table in one pass."""
    con.execute(f"DROP TABLE IF EXISTS {stage_name}")
    with open_arrow_csv_stream(raw_path, include_columns=include_columns, large_strings=large_strings) as rbr:
        con.register("_raw_stream", rbr)
        try:
            con.execute(f"CREATE TEMP TABLE {stage_name} AS SELECT {select_sql} FROM _raw_stream")
        finally:
            con.unregister("_raw_stream")
    return int(con.execute(f"SELECT COUNT(*) FROM {stage_name}").fetchone()[0])


def _reason_counts(con: duckdb.DuckDBPyConnection, query_with_reason: str) -> dict[str, int]:
    rows = con.execute(
        f"SELECT quarantine_reason, COUNT(*)::BIGINT AS n "
        f"FROM ({query_with_reason}) q GROUP BY 1 ORDER BY 2 DESC, 1 ASC"
    ).fetchall()
    return {str(r[0]): int(r[1]) for r in rows}


def _build_courts(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
) -> TableAudit:
    select_sql = f"""
        trim(id)::VARCHAR AS id,
        TRY_CAST(pacer_court_id AS SMALLINT) AS pacer_court_id,
        {pg_bool_sql("pacer_has_rss_feed")} AS pacer_has_rss_feed,
        pacer_rss_entry_types::VARCHAR AS pacer_rss_entry_types,
        TRY_CAST(date_last_pacer_contact AS TIMESTAMPTZ) AS date_last_pacer_contact,
        fjc_court_id::VARCHAR AS fjc_court_id,
        TRY_CAST(date_modified AS TIMESTAMPTZ) AS date_modified,
        {pg_bool_sql("in_use")} AS in_use,
        {pg_bool_sql("has_opinion_scraper")} AS has_opinion_scraper,
        {pg_bool_sql("has_oral_argument_scraper")} AS has_oral_argument_scraper,
        TRY_CAST(position AS DOUBLE) AS position,
        citation_string::VARCHAR AS citation_string,
        short_name::VARCHAR AS short_name,
        full_name::VARCHAR AS full_name,
        url::VARCHAR AS url,
        TRY_CAST(start_date AS DATE) AS start_date,
        TRY_CAST(end_date AS DATE) AS end_date,
        jurisdiction::VARCHAR AS jurisdiction,
        notes::VARCHAR AS notes,
        NULLIF(trim(parent_court_id), '')::VARCHAR AS parent_court_id
    """
    raw_rows = _stage_csv(con, raw_path, TABLE_CSV_COLUMNS["courts"], select_sql, "_stage_courts")

    valid_query = "SELECT * FROM _stage_courts WHERE id IS NOT NULL AND id <> ''"
    orphan_query = """
        SELECT *, 'missing_id'::VARCHAR AS quarantine_reason
        FROM _stage_courts
        WHERE id IS NULL OR id = ''
    """
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "courts", None, valid_rows)
    q_path = quarantine_dir / "courts_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")

    # Non-destructive self-FK audit on parent_court_id
    dangling_parents = int(
        con.execute(
            """
            SELECT COUNT(*) FROM _stage_courts c
            WHERE c.id IS NOT NULL AND c.id <> ''
              AND c.parent_court_id IS NOT NULL
              AND c.parent_court_id NOT IN (SELECT id FROM _stage_courts WHERE id IS NOT NULL AND id <> '')
            """
        ).fetchone()[0]
    )
    notes: list[str] = []
    if dangling_parents > 0:
        notes.append(f"Detected {dangling_parents} court row(s) with non-matching parent_court_id (kept in core).")
    con.execute("DROP TABLE IF EXISTS _stage_courts")

    return TableAudit(
        table="courts",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/courts_orphans.parquet",
        fk_checked="primary key id NOT NULL; self-FK parent_court_id audited",
        reason_counts=reasons,
        notes=notes,
    )


def _build_courthouses(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
) -> TableAudit:
    select_sql = f"""
        TRY_CAST(id AS BIGINT) AS id,
        {pg_bool_sql("court_seat")} AS court_seat,
        building_name::VARCHAR AS building_name,
        address1::VARCHAR AS address1,
        address2::VARCHAR AS address2,
        city::VARCHAR AS city,
        county::VARCHAR AS county,
        state::VARCHAR AS state,
        zip_code::VARCHAR AS zip_code,
        country_code::VARCHAR AS country_code,
        NULLIF(trim(court_id), '')::VARCHAR AS court_id
    """
    raw_rows = _stage_csv(con, raw_path, TABLE_CSV_COLUMNS["courthouses"], select_sql, "_stage_courthouses")
    courts_expr = table_parquet_read_expr(core_dir, "courts")

    if courts_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_courthouses AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN s.court_id IS NULL OR c.id IS NULL THEN 'missing_court_id'
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_courthouses s
            LEFT JOIN (SELECT id FROM {courts_expr}) c ON s.court_id = c.id
            """
        )
        fk_desc = "court_id -> courts.id"
    else:
        con.execute(
            """
            CREATE TEMP TABLE _eval_courthouses AS
            SELECT
                s.*,
                CASE WHEN s.id IS NULL THEN 'missing_id' ELSE NULL END::VARCHAR AS quarantine_reason
            FROM _stage_courthouses s
            """
        )
        fk_desc = "skipped (courts not present); id NOT NULL"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_courthouses WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_courthouses WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "courthouses", None, valid_rows)
    q_path = quarantine_dir / "courthouses_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_courthouses; DROP TABLE IF EXISTS _stage_courthouses")

    return TableAudit(
        table="courthouses",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/courthouses_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
    )


def _build_court_appeals_to(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
) -> TableAudit:
    select_sql = """
        TRY_CAST(id AS BIGINT) AS id,
        NULLIF(trim(from_court_id), '')::VARCHAR AS from_court_id,
        NULLIF(trim(to_court_id), '')::VARCHAR AS to_court_id
    """
    raw_rows = _stage_csv(con, raw_path, TABLE_CSV_COLUMNS["court-appeals-to"], select_sql, "_stage_cat")
    courts_expr = table_parquet_read_expr(core_dir, "courts")

    if courts_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_cat AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN (s.from_court_id IS NULL OR cf.id IS NULL)
                     AND (s.to_court_id IS NULL OR ct.id IS NULL) THEN 'missing_both_court_ids'
                    WHEN s.from_court_id IS NULL OR cf.id IS NULL THEN 'missing_from_court_id'
                    WHEN s.to_court_id IS NULL OR ct.id IS NULL THEN 'missing_to_court_id'
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_cat s
            LEFT JOIN (SELECT id FROM {courts_expr}) cf ON s.from_court_id = cf.id
            LEFT JOIN (SELECT id FROM {courts_expr}) ct ON s.to_court_id = ct.id
            """
        )
        fk_desc = "from_court_id -> courts.id, to_court_id -> courts.id"
    else:
        con.execute(
            """
            CREATE TEMP TABLE _eval_cat AS
            SELECT s.*, CASE WHEN s.id IS NULL THEN 'missing_id' ELSE NULL END::VARCHAR AS quarantine_reason
            FROM _stage_cat s
            """
        )
        fk_desc = "skipped (courts not present)"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_cat WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_cat WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "court_appeals_to", None, valid_rows)
    q_path = quarantine_dir / "court_appeals_to_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_cat; DROP TABLE IF EXISTS _stage_cat")

    return TableAudit(
        table="court_appeals_to",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/court_appeals_to_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
    )


def _build_dockets(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
    partition_mode: str,
) -> TableAudit:
    include_cols = (
        "id",
        "date_created",
        "date_modified",
        "source",
        "appeal_from_str",
        "assigned_to_str",
        "referred_to_str",
        "panel_str",
        "date_cert_granted",
        "date_cert_denied",
        "date_argued",
        "date_filed",
        "date_terminated",
        "date_last_filing",
        "case_name_short",
        "case_name",
        "case_name_full",
        "slug",
        "docket_number",
        "docket_number_core",
        "pacer_case_id",
        "cause",
        "nature_of_suit",
        "jury_demand",
        "jurisdiction_type",
        "mdl_status",
        "view_count",
        "date_blocked",
        "blocked",
        "appeal_from_id",
        "assigned_to_id",
        "court_id",
        "idb_data_id",
        "originating_court_information_id",
        "referred_to_id",
        "federal_dn_case_type",
        "federal_dn_office_code",
        "parent_docket_id",
        "docket_number_raw",
        "docket_number_source",
    )
    select_sql = f"""
        TRY_CAST(id AS BIGINT) AS id,
        NULLIF(trim(court_id), '')::VARCHAR AS court_id,
        TRY_CAST(date_created AS TIMESTAMPTZ) AS date_created,
        TRY_CAST(date_modified AS TIMESTAMPTZ) AS date_modified,
        TRY_CAST(source AS SMALLINT) AS source,
        TRY_CAST(date_filed AS DATE) AS date_filed,
        TRY_CAST(date_terminated AS DATE) AS date_terminated,
        TRY_CAST(date_last_filing AS DATE) AS date_last_filing,
        TRY_CAST(date_argued AS DATE) AS date_argued,
        TRY_CAST(date_cert_granted AS DATE) AS date_cert_granted,
        TRY_CAST(date_cert_denied AS DATE) AS date_cert_denied,
        EXTRACT(YEAR FROM TRY_CAST(date_filed AS DATE))::INTEGER AS filing_year,
        case_name_short::VARCHAR AS case_name_short,
        case_name::VARCHAR AS case_name,
        case_name_full::VARCHAR AS case_name_full,
        slug::VARCHAR AS slug,
        docket_number::VARCHAR AS docket_number,
        docket_number_core::VARCHAR AS docket_number_core,
        docket_number_raw::VARCHAR AS docket_number_raw,
        TRY_CAST(docket_number_source AS SMALLINT) AS docket_number_source,
        pacer_case_id::VARCHAR AS pacer_case_id,
        cause::VARCHAR AS cause,
        nature_of_suit::VARCHAR AS nature_of_suit,
        jury_demand::VARCHAR AS jury_demand,
        jurisdiction_type::VARCHAR AS jurisdiction_type,
        mdl_status::VARCHAR AS mdl_status,
        TRY_CAST(view_count AS INTEGER) AS view_count,
        TRY_CAST(date_blocked AS DATE) AS date_blocked,
        {pg_bool_sql("blocked")} AS blocked,
        NULLIF(trim(appeal_from_id), '')::VARCHAR AS appeal_from_id,
        appeal_from_str::VARCHAR AS appeal_from_str,
        TRY_CAST(assigned_to_id AS BIGINT) AS assigned_to_id,
        assigned_to_str::VARCHAR AS assigned_to_str,
        TRY_CAST(referred_to_id AS BIGINT) AS referred_to_id,
        referred_to_str::VARCHAR AS referred_to_str,
        panel_str::VARCHAR AS panel_str,
        TRY_CAST(idb_data_id AS BIGINT) AS idb_data_id,
        TRY_CAST(originating_court_information_id AS BIGINT) AS originating_court_information_id,
        federal_dn_case_type::VARCHAR AS federal_dn_case_type,
        federal_dn_office_code::VARCHAR AS federal_dn_office_code,
        TRY_CAST(parent_docket_id AS BIGINT) AS parent_docket_id
    """
    raw_rows = _stage_csv(con, raw_path, include_cols, select_sql, "_stage_dockets")
    courts_expr = table_parquet_read_expr(core_dir, "courts")

    if courts_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_dockets AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN s.court_id IS NULL OR c.id IS NULL THEN 'missing_court_id'
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_dockets s
            LEFT JOIN (SELECT id FROM {courts_expr}) c ON s.court_id = c.id
            """
        )
        fk_desc = "court_id -> courts.id"
    else:
        con.execute(
            """
            CREATE TEMP TABLE _eval_dockets AS
            SELECT s.*, CASE WHEN s.id IS NULL THEN 'missing_id' ELSE NULL END::VARCHAR AS quarantine_reason
            FROM _stage_dockets s
            """
        )
        fk_desc = "skipped (courts not present); id NOT NULL"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_dockets WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_dockets WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    part_col = "court_id" if partition_mode == "hive" else None
    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "dockets", part_col, valid_rows)
    q_path = quarantine_dir / "dockets_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_dockets; DROP TABLE IF EXISTS _stage_dockets")

    return TableAudit(
        table="dockets",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/dockets_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
    )


def _build_clusters(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
    partition_mode: str,
    include_full_text: bool,
) -> TableAudit:
    all_cols = TABLE_CSV_COLUMNS["opinion-clusters"]
    if include_full_text:
        include_cols = all_cols
    else:
        include_cols = tuple(c for c in all_cols if c not in CLUSTERS_NARRATIVE_COLUMNS)

    extra_text_sql = ""
    if include_full_text:
        extra_text_sql = """,
        procedural_history::VARCHAR AS procedural_history,
        attorneys::VARCHAR AS attorneys,
        syllabus::VARCHAR AS syllabus,
        headnotes::VARCHAR AS headnotes,
        summary::VARCHAR AS summary,
        history::VARCHAR AS history,
        arguments::VARCHAR AS arguments,
        headmatter::VARCHAR AS headmatter
        """

    select_sql = f"""
        TRY_CAST(id AS BIGINT) AS id,
        TRY_CAST(docket_id AS BIGINT) AS docket_id,
        TRY_CAST(date_created AS TIMESTAMPTZ) AS date_created,
        TRY_CAST(date_modified AS TIMESTAMPTZ) AS date_modified,
        judges::VARCHAR AS judges,
        TRY_CAST(date_filed AS DATE) AS date_filed,
        EXTRACT(YEAR FROM TRY_CAST(date_filed AS DATE))::INTEGER AS decision_year,
        {pg_bool_sql("date_filed_is_approximate")} AS date_filed_is_approximate,
        slug::VARCHAR AS slug,
        case_name_short::VARCHAR AS case_name_short,
        case_name::VARCHAR AS case_name,
        case_name_full::VARCHAR AS case_name_full,
        scdb_id::VARCHAR AS scdb_id,
        TRY_CAST(scdb_decision_direction AS INTEGER) AS scdb_decision_direction,
        TRY_CAST(scdb_votes_majority AS INTEGER) AS scdb_votes_majority,
        TRY_CAST(scdb_votes_minority AS INTEGER) AS scdb_votes_minority,
        source::VARCHAR AS source,
        nature_of_suit::VARCHAR AS nature_of_suit,
        posture::VARCHAR AS posture,
        disposition::VARCHAR AS disposition,
        other_dates::VARCHAR AS other_dates,
        cross_reference::VARCHAR AS cross_reference,
        correction::VARCHAR AS correction,
        TRY_CAST(citation_count AS INTEGER) AS citation_count,
        precedential_status::VARCHAR AS precedential_status,
        TRY_CAST(date_blocked AS DATE) AS date_blocked,
        {pg_bool_sql("blocked")} AS blocked,
        filepath_json_harvard::VARCHAR AS filepath_json_harvard,
        filepath_pdf_harvard::VARCHAR AS filepath_pdf_harvard
        {extra_text_sql}
    """
    raw_rows = _stage_csv(
        con,
        raw_path,
        include_cols,
        select_sql,
        "_stage_clusters",
        large_strings=include_full_text,
    )
    dockets_expr = table_parquet_read_expr(core_dir, "dockets")

    if dockets_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_clusters AS
            SELECT
                s.*,
                d.court_id::VARCHAR AS court_id,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN s.docket_id IS NULL OR d.id IS NULL THEN 'missing_docket_id'
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_clusters s
            LEFT JOIN (SELECT id, court_id FROM {dockets_expr}) d ON s.docket_id = d.id
            """
        )
        fk_desc = "docket_id -> dockets.id (also enriches court_id)"
    else:
        con.execute(
            """
            CREATE TEMP TABLE _eval_clusters AS
            SELECT
                s.*,
                NULL::VARCHAR AS court_id,
                CASE WHEN s.id IS NULL THEN 'missing_id' ELSE NULL END::VARCHAR AS quarantine_reason
            FROM _stage_clusters s
            """
        )
        fk_desc = "skipped (dockets not present); id NOT NULL"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_clusters WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_clusters WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    part_col = "decision_year" if partition_mode == "hive" else None
    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "clusters", part_col, valid_rows)
    q_path = quarantine_dir / "clusters_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_clusters; DROP TABLE IF EXISTS _stage_clusters")

    notes = []
    if not include_full_text:
        notes.append(
            f"Metadata-only profile skipped {len(CLUSTERS_NARRATIVE_COLUMNS)} unstructured narrative columns."
        )

    return TableAudit(
        table="clusters",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/clusters_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
        notes=notes,
    )


def _build_opinions(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
    include_full_text: bool,
) -> TableAudit:
    all_cols = TABLE_CSV_COLUMNS["opinions"]
    if include_full_text:
        include_cols = all_cols
    else:
        include_cols = tuple(c for c in all_cols if c not in OPINIONS_FULL_TEXT_COLUMNS)

    extra_text_sql = ""
    if include_full_text:
        extra_text_sql = """,
        plain_text::VARCHAR AS plain_text,
        html_with_citations::VARCHAR AS html_with_citations,
        (plain_text IS NOT NULL AND length(plain_text) > 0) AS has_plain_text,
        (html_with_citations IS NOT NULL AND length(html_with_citations) > 0) AS has_html_with_citations,
        COALESCE(length(plain_text), length(html_with_citations), 0)::BIGINT AS text_char_count
        """

    select_sql = f"""
        TRY_CAST(id AS BIGINT) AS id,
        TRY_CAST(cluster_id AS BIGINT) AS cluster_id,
        TRY_CAST(author_id AS BIGINT) AS author_id,
        author_str::VARCHAR AS author_str,
        {pg_bool_sql("per_curiam")} AS per_curiam,
        joined_by_str::VARCHAR AS joined_by_str,
        type::VARCHAR AS type,
        sha1::VARCHAR AS sha1,
        TRY_CAST(page_count AS INTEGER) AS page_count,
        download_url::VARCHAR AS download_url,
        local_path::VARCHAR AS local_path,
        {pg_bool_sql("extracted_by_ocr")} AS extracted_by_ocr,
        TRY_CAST(date_created AS TIMESTAMPTZ) AS date_created,
        TRY_CAST(date_modified AS TIMESTAMPTZ) AS date_modified
        {extra_text_sql}
    """
    raw_rows = _stage_csv(
        con,
        raw_path,
        include_cols,
        select_sql,
        "_stage_opinions",
        large_strings=include_full_text,
    )
    clusters_expr = table_parquet_read_expr(core_dir, "clusters")

    if clusters_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_opinions AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN s.cluster_id IS NULL OR cl.id IS NULL THEN 'missing_cluster_id'
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_opinions s
            LEFT JOIN (SELECT id FROM {clusters_expr}) cl ON s.cluster_id = cl.id
            """
        )
        fk_desc = "cluster_id -> clusters.id"
    else:
        con.execute(
            """
            CREATE TEMP TABLE _eval_opinions AS
            SELECT s.*, CASE WHEN s.id IS NULL THEN 'missing_id' ELSE NULL END::VARCHAR AS quarantine_reason
            FROM _stage_opinions s
            """
        )
        fk_desc = "skipped (clusters not present); id NOT NULL"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_opinions WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_opinions WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "opinions", None, valid_rows)
    q_path = quarantine_dir / "opinions_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_opinions; DROP TABLE IF EXISTS _stage_opinions")

    notes = []
    if not include_full_text:
        notes.append(
            f"Metadata-only profile skipped {len(OPINIONS_FULL_TEXT_COLUMNS)} raw full-text/HTML/XML columns at CSV parse time."
        )

    return TableAudit(
        table="opinions",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/opinions_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
        notes=notes,
    )


def _build_citations(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
) -> TableAudit:
    select_sql = """
        TRY_CAST(id AS BIGINT) AS id,
        volume::VARCHAR AS volume,
        reporter::VARCHAR AS reporter,
        page::VARCHAR AS page,
        TRY_CAST(type AS SMALLINT) AS type,
        TRY_CAST(cluster_id AS BIGINT) AS cluster_id,
        NULLIF(
            trim(concat_ws(' ', NULLIF(trim(volume), ''), NULLIF(trim(reporter), ''), NULLIF(trim(page), ''))),
            ''
        )::VARCHAR AS citation_string,
        TRY_CAST(date_created AS TIMESTAMPTZ) AS date_created,
        TRY_CAST(date_modified AS TIMESTAMPTZ) AS date_modified
    """
    raw_rows = _stage_csv(con, raw_path, TABLE_CSV_COLUMNS["citations"], select_sql, "_stage_citations")
    clusters_expr = table_parquet_read_expr(core_dir, "clusters")

    if clusters_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_citations AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN s.cluster_id IS NULL OR cl.id IS NULL THEN 'missing_cluster_id'
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_citations s
            LEFT JOIN (SELECT id FROM {clusters_expr}) cl ON s.cluster_id = cl.id
            """
        )
        fk_desc = "cluster_id -> clusters.id"
    else:
        con.execute(
            """
            CREATE TEMP TABLE _eval_citations AS
            SELECT s.*, CASE WHEN s.id IS NULL THEN 'missing_id' ELSE NULL END::VARCHAR AS quarantine_reason
            FROM _stage_citations s
            """
        )
        fk_desc = "skipped (clusters not present); id NOT NULL"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_citations WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_citations WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "citations", None, valid_rows)
    q_path = quarantine_dir / "citations_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_citations; DROP TABLE IF EXISTS _stage_citations")

    return TableAudit(
        table="citations",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/citations_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
    )


def _build_citation_map(
    con: duckdb.DuckDBPyConnection,
    raw_path: Path,
    core_dir: Path,
    quarantine_dir: Path,
    quarantine_self_citations: bool,
) -> TableAudit:
    select_sql = """
        TRY_CAST(id AS BIGINT) AS id,
        COALESCE(TRY_CAST(depth AS INTEGER), 1) AS depth,
        TRY_CAST(cited_opinion_id AS BIGINT) AS cited_opinion_id,
        TRY_CAST(citing_opinion_id AS BIGINT) AS citing_opinion_id
    """
    raw_rows = _stage_csv(con, raw_path, TABLE_CSV_COLUMNS["citation-map"], select_sql, "_stage_cmap")
    opinions_expr = table_parquet_read_expr(core_dir, "opinions")
    self_clause = (
        "WHEN s.citing_opinion_id = s.cited_opinion_id THEN 'self_citation'"
        if quarantine_self_citations
        else ""
    )

    if opinions_expr:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_cmap AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN (s.citing_opinion_id IS NULL OR op_src.id IS NULL)
                     AND (s.cited_opinion_id IS NULL OR op_dst.id IS NULL) THEN 'missing_both_opinion_ids'
                    WHEN s.citing_opinion_id IS NULL OR op_src.id IS NULL THEN 'missing_citing_opinion_id'
                    WHEN s.cited_opinion_id IS NULL OR op_dst.id IS NULL THEN 'missing_cited_opinion_id'
                    {self_clause}
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_cmap s
            LEFT JOIN (SELECT id FROM {opinions_expr}) op_src ON s.citing_opinion_id = op_src.id
            LEFT JOIN (SELECT id FROM {opinions_expr}) op_dst ON s.cited_opinion_id = op_dst.id
            """
        )
        fk_desc = "citing_opinion_id -> opinions.id, cited_opinion_id -> opinions.id"
        if quarantine_self_citations:
            fk_desc += " (+ self_citation quarantine)"
    else:
        con.execute(
            f"""
            CREATE TEMP TABLE _eval_cmap AS
            SELECT
                s.*,
                CASE
                    WHEN s.id IS NULL THEN 'missing_id'
                    WHEN s.citing_opinion_id IS NULL AND s.cited_opinion_id IS NULL THEN 'missing_both_opinion_ids'
                    WHEN s.citing_opinion_id IS NULL THEN 'missing_citing_opinion_id'
                    WHEN s.cited_opinion_id IS NULL THEN 'missing_cited_opinion_id'
                    {self_clause}
                    ELSE NULL
                END::VARCHAR AS quarantine_reason
            FROM _stage_cmap s
            """
        )
        fk_desc = "skipped opinion FK (opinions not present); non-null endpoints checked"

    valid_query = "SELECT * EXCLUDE (quarantine_reason) FROM _eval_cmap WHERE quarantine_reason IS NULL"
    orphan_query = "SELECT * FROM _eval_cmap WHERE quarantine_reason IS NOT NULL"
    valid_rows = int(con.execute(f"SELECT COUNT(*) FROM ({valid_query})").fetchone()[0])
    quarantined_rows = raw_rows - valid_rows
    reasons = _reason_counts(con, orphan_query)

    core_rel, scheme = _write_parquet(con, valid_query, core_dir, "citation_map", None, valid_rows)
    q_path = quarantine_dir / "citation_map_orphans.parquet"
    con.execute(f"COPY ({orphan_query}) TO '{_sql_path(q_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute("DROP TABLE IF EXISTS _eval_cmap; DROP TABLE IF EXISTS _stage_cmap")

    return TableAudit(
        table="citation_map",
        source_file=raw_path.name,
        raw_rows=raw_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        orphan_rate_pct=round((100.0 * quarantined_rows / raw_rows) if raw_rows else 0.0, 4),
        partition_scheme=scheme,
        core_output=core_rel,
        quarantine_output="warehouse/quarantine/citation_map_orphans.parquet",
        fk_checked=fk_desc,
        reason_counts=reasons,
    )


def write_integrity_audit(
    qc_dir: Path,
    audits: list[TableAudit],
    raw_dir: Path,
    partition_mode: str,
    include_full_text: bool,
) -> tuple[Path, Path]:
    """Write human-readable Markdown and machine-readable JSON integrity audit logs."""
    qc_dir.mkdir(parents=True, exist_ok=True)
    md_path = qc_dir / "integrity_audit.md"
    json_path = qc_dir / "integrity_audit.json"

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    total_raw = sum(a.raw_rows for a in audits)
    total_valid = sum(a.valid_rows for a in audits)
    total_q = sum(a.quarantined_rows for a in audits)
    overall_rate = (100.0 * total_q / total_raw) if total_raw else 0.0

    lines = [
        "# Referential-Integrity & Warehouse Build Audit",
        "",
        f"- **Built at (UTC):** `{ts}`",
        f"- **Raw input directory:** `{raw_dir.name}`",
        f"- **Partition mode:** `{partition_mode}`",
        f"- **Full-text columns included:** `{include_full_text}`",
        f"- **Total raw rows:** {total_raw:,}",
        f"- **Total core (FK-valid) rows:** {total_valid:,}",
        f"- **Total quarantined rows:** {total_q:,} ({overall_rate:.4f}%)",
        "",
        "## Per-table reconciliation summary",
        "",
        "| Table | Source file | Raw rows | Valid rows | Quarantined | Orphan % | Partition | Foreign key check |",
        "|---|---|---:|---:|---:|---:|---|---|",
    ]
    for a in audits:
        lines.append(
            f"| `{a.table}` | `{a.source_file}` | {a.raw_rows:,} | {a.valid_rows:,} | "
            f"{a.quarantined_rows:,} | {a.orphan_rate_pct:.4f}% | `{a.partition_scheme}` | {a.fk_checked} |"
        )

    lines.extend(["", "## Quarantine breakdown by reason", ""])
    any_reasons = False
    for a in audits:
        if a.reason_counts:
            any_reasons = True
            lines.append(f"### `{a.table}` (`{a.quarantine_output}`)")
            lines.append("")
            lines.append("| Reason | Rows |")
            lines.append("|---|---:|")
            for reason, cnt in a.reason_counts.items():
                lines.append(f"| `{reason}` | {cnt:,} |")
            lines.append("")
    if not any_reasons:
        lines.append("Zero quarantined rows across all built tables.")
        lines.append("")

    notes_present = [a for a in audits if a.notes]
    if notes_present:
        lines.extend(["## Build notes", ""])
        for a in notes_present:
            for note in a.notes:
                lines.append(f"- **`{a.table}`:** {note}")
        lines.append("")

    md_path.write_text("\n".join(lines), encoding="utf-8", newline="\n")

    payload = {
        "built_at_utc": ts,
        "partition_mode": partition_mode,
        "include_full_text": include_full_text,
        "total_raw_rows": total_raw,
        "total_valid_rows": total_valid,
        "total_quarantined_rows": total_q,
        "overall_orphan_rate_pct": round(overall_rate, 4),
        "tables": [asdict(a) for a in audits],
    }
    json_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8", newline="\n")
    return md_path, json_path


def build_warehouse(
    root: Path,
    raw_dir: Path | None = None,
    snapshot_date: str | None = None,
    tables: list[str] | None = None,
    partition_mode: str = "hive",
    include_full_text: bool = False,
    quarantine_self_citations: bool = True,
    memory_limit: str | None = None,
    threads: int | None = None,
) -> list[TableAudit]:
    """Run the full streaming warehouse build in FK dependency order."""
    resolved_raw = resolve_raw_dir(root, raw_dir, snapshot_date)
    core_dir = root / "warehouse" / "core"
    quarantine_dir = root / "warehouse" / "quarantine"
    qc_dir = root / "warehouse" / "qc"
    tmp_dir = root / "warehouse" / "tmp"
    for d in (core_dir, quarantine_dir, qc_dir, tmp_dir):
        d.mkdir(parents=True, exist_ok=True)

    wanted_slugs: set[str] | None = None
    if tables:
        # Allow passing either S3 slugs (opinion-clusters) or warehouse names (clusters)
        reverse_map = {v: k for k, v in SLUG_TO_WAREHOUSE_TABLE.items()}
        wanted_slugs = {reverse_map.get(t, t) for t in tables}

    con = duckdb.connect()
    try:
        con.execute(f"PRAGMA temp_directory='{_sql_path(tmp_dir)}'")
        if memory_limit:
            con.execute(f"SET memory_limit='{memory_limit}'")
        if threads:
            con.execute(f"SET threads={int(threads)}")

        audits: list[TableAudit] = []
        for slug in BUILD_ORDER:
            if wanted_slugs is not None and slug not in wanted_slugs:
                continue
            raw_path = locate_raw_file(resolved_raw, slug, snapshot_date=snapshot_date)
            if raw_path is None:
                continue
            if slug == "courts":
                audit = _build_courts(con, raw_path, core_dir, quarantine_dir)
            elif slug == "courthouses":
                audit = _build_courthouses(con, raw_path, core_dir, quarantine_dir)
            elif slug == "court-appeals-to":
                audit = _build_court_appeals_to(con, raw_path, core_dir, quarantine_dir)
            elif slug == "dockets":
                audit = _build_dockets(con, raw_path, core_dir, quarantine_dir, partition_mode)
            elif slug == "opinion-clusters":
                audit = _build_clusters(
                    con, raw_path, core_dir, quarantine_dir, partition_mode, include_full_text
                )
            elif slug == "opinions":
                audit = _build_opinions(con, raw_path, core_dir, quarantine_dir, include_full_text)
            elif slug == "citations":
                audit = _build_citations(con, raw_path, core_dir, quarantine_dir)
            elif slug == "citation-map":
                audit = _build_citation_map(
                    con, raw_path, core_dir, quarantine_dir, quarantine_self_citations
                )
            else:
                continue
            audits.append(audit)
            print(
                f"  [OK] {audit.table:18s} raw={audit.raw_rows:10,d} "
                f"valid={audit.valid_rows:10,d} quarantined={audit.quarantined_rows:8,d} "
                f"({audit.orphan_rate_pct:.3f}%) -> {audit.core_output}"
            )
    finally:
        con.close()

    if not audits:
        raise FileNotFoundError(
            f"No matching CourtListener CSV files found in {resolved_raw}. "
            "Run scripts/fetch_sources.py first or pass --raw-dir."
        )

    write_integrity_audit(
        qc_dir=qc_dir,
        audits=audits,
        raw_dir=resolved_raw,
        partition_mode=partition_mode,
        include_full_text=include_full_text,
    )
    return audits


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=None, help="Warehouse root (default: CLW_ROOT or repo root)")
    parser.add_argument("--raw-dir", type=Path, default=None, help="Directory holding raw .csv.bz2/.csv files")
    parser.add_argument("--snapshot", default=None, help="Prefer files matching YYYY-MM-DD snapshot date")
    parser.add_argument(
        "--tables",
        default=None,
        help="Comma-separated subset of tables to build (e.g. courts,courthouses,dockets)",
    )
    parser.add_argument(
        "--partition-mode",
        choices=("hive", "single"),
        default="hive",
        help="Partition dockets by court_id and clusters by decision_year ('hive') or write single files ('single')",
    )
    parser.add_argument(
        "--include-full-text",
        action="store_true",
        help="Include raw opinion full-text/HTML and cluster narrative blobs (omitted in lightweight metadata mode)",
    )
    parser.add_argument(
        "--allow-self-citations",
        action="store_true",
        help="Keep citing_opinion_id = cited_opinion_id edges in core citation_map instead of quarantining them",
    )
    parser.add_argument("--memory-limit", default=None, help="DuckDB memory limit (e.g. '8GB')")
    parser.add_argument("--threads", type=int, default=None, help="DuckDB worker threads")
    args = parser.parse_args(argv)

    root = get_root(args.root)
    tables = [t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else None
    audits = build_warehouse(
        root=root,
        raw_dir=args.raw_dir,
        snapshot_date=args.snapshot,
        tables=tables,
        partition_mode=args.partition_mode,
        include_full_text=args.include_full_text,
        quarantine_self_citations=not args.allow_self_citations,
        memory_limit=args.memory_limit,
        threads=args.threads,
    )
    print(f"Built {len(audits)} table(s). Integrity audit written to {root / 'warehouse' / 'qc' / 'integrity_audit.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
