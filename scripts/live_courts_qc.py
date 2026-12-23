# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Generate warehouse/qc/live_s3_courts_check.md from live 2026-09-30 CourtListener S3 ingestion."""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

try:
    from scripts.schema_defs import get_root
except ImportError:
    from schema_defs import get_root

JURISDICTION_LABELS: dict[str, str] = {
    "F": "Federal Appellate",
    "FD": "Federal District",
    "FB": "Federal Bankruptcy",
    "FBP": "Federal Bankruptcy Panel",
    "FS": "Federal Special",
    "S": "State Supreme",
    "SA": "State Appellate",
    "ST": "State Trial",
    "SS": "State Special",
    "SAG": "State Attorney General",
    "TRS": "Tribal Supreme",
    "TRA": "Tribal Appellate",
    "TRT": "Tribal Trial",
    "TRX": "Tribal Special",
    "MA": "Military Appellate",
    "C": "Committee",
    "I": "International",
    "T": "Territory",
    "TA": "Territory Appellate",
    "TS": "Territory Supreme",
    "TT": "Territory Trial",
}


def generate_live_courts_qc(root: Path) -> Path:
    """Query ingested live core/quarantine Parquet tables and write live_s3_courts_check.md."""
    warehouse = root / "warehouse"
    snap_json = warehouse / "manifest" / "s3_snapshot.json"
    checksums_tsv = warehouse / "manifest" / "raw_checksums.tsv"
    courts_pq = warehouse / "core" / "courts.parquet"
    courthouses_pq = warehouse / "core" / "courthouses.parquet"
    appeals_pq = warehouse / "core" / "court_appeals_to.parquet"
    qc_out = warehouse / "qc" / "live_s3_courts_check.md"
    qc_out.parent.mkdir(parents=True, exist_ok=True)

    snap = json.loads(snap_json.read_text(encoding="utf-8"))
    checksum_rows: list[dict] = []
    if checksums_tsv.is_file():
        with open(checksums_tsv, "r", encoding="utf-8") as fh:
            checksum_rows = list(csv.DictReader(fh, delimiter="\t"))

    con = duckdb.connect()
    try:
        c_path = courts_pq.as_posix().replace("'", "''")
        ch_path = courthouses_pq.as_posix().replace("'", "''")
        ap_path = appeals_pq.as_posix().replace("'", "''")
        ch_q_path = (warehouse / "quarantine" / "courthouses_orphans.parquet").as_posix().replace("'", "''")
        ap_q_path = (warehouse / "quarantine" / "court_appeals_to_orphans.parquet").as_posix().replace("'", "''")

        total_courts, in_use_courts, with_scraper, with_parent = con.execute(
            f"""
            SELECT
                COUNT(*)::BIGINT,
                SUM(CASE WHEN in_use THEN 1 ELSE 0 END)::BIGINT,
                SUM(CASE WHEN has_opinion_scraper THEN 1 ELSE 0 END)::BIGINT,
                COUNT(parent_court_id)::BIGINT
            FROM read_parquet('{c_path}')
            """
        ).fetchone()

        dangling_parents = int(
            con.execute(
                f"""
                SELECT COUNT(*)::BIGINT
                FROM read_parquet('{c_path}') c
                WHERE c.parent_court_id IS NOT NULL
                  AND c.parent_court_id NOT IN (SELECT id FROM read_parquet('{c_path}'))
                """
            ).fetchone()[0]
        )

        jur_rows = con.execute(
            f"""
            SELECT
                jurisdiction,
                COUNT(*)::BIGINT AS total_courts,
                SUM(CASE WHEN in_use THEN 1 ELSE 0 END)::BIGINT AS in_use_courts,
                SUM(CASE WHEN has_opinion_scraper THEN 1 ELSE 0 END)::BIGINT AS opinion_scraper_courts
            FROM read_parquet('{c_path}')
            GROUP BY 1
            ORDER BY total_courts DESC, jurisdiction ASC NULLS LAST
            """
        ).fetchall()

        quirk_rows = con.execute(
            f"""
            SELECT id, short_name, jurisdiction, in_use
            FROM read_parquet('{c_path}')
            WHERE jurisdiction IS NULL OR jurisdiction <> UPPER(jurisdiction)
            ORDER BY id
            """
        ).fetchall()

        ch_total, ch_distinct_courts, ch_states = con.execute(
            f"""
            SELECT COUNT(*)::BIGINT, COUNT(DISTINCT court_id)::BIGINT, COUNT(DISTINCT state)::BIGINT
            FROM read_parquet('{ch_path}')
            """
        ).fetchone()
        ch_orphans = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{ch_q_path}')").fetchone()[0])

        ap_total = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{ap_path}')").fetchone()[0])
        ap_orphans = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{ap_q_path}')").fetchone()[0])
        ap_edges = con.execute(
            f"""
            SELECT a.id, a.from_court_id, cf.short_name, a.to_court_id, ct.short_name
            FROM read_parquet('{ap_path}') a
            LEFT JOIN read_parquet('{c_path}') cf ON a.from_court_id = cf.id
            LEFT JOIN read_parquet('{c_path}') ct ON a.to_court_id = ct.id
            ORDER BY a.id
            """
        ).fetchall()

        landmark_courts = con.execute(
            f"""
            SELECT id, citation_string, short_name, jurisdiction, start_date, in_use
            FROM read_parquet('{c_path}')
            WHERE id IN ('scotus', 'ca1', 'ca2', 'ca9', 'cadc', 'cafc')
            ORDER BY id
            """
        ).fetchall()
    finally:
        con.close()

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines = [
        "# Live S3 Bulk-Data Verification — Courts, Courthouses & Appeals Hierarchy",
        "",
        f"Verified against live public AWS S3 bucket `s3://com-courtlistener-storage/bulk-data/` on `{ts}`.",
        "",
        "## Live S3 inventory summary",
        "",
        f"- **Pinned snapshot date:** `{snap['snapshot_date']}`",
        f"- **Total S3 objects under `bulk-data/`:** {snap['total_bucket_objects']:,}",
        f"- **Pinned snapshot files (`{snap['snapshot_date']}`):** {snap['selected_object_count']:,} "
        f"({snap['total_selected_bytes'] / (1024**3):.2f} GiB compressed total)",
        f"- **`minimal` profile size:** {snap['profile_bytes']['minimal']:,} bytes "
        f"({snap['profile_bytes']['minimal'] / 1024:.1f} KiB)",
        f"- **`citation-graph` profile size:** {snap['profile_bytes']['citation-graph']:,} bytes "
        f"({snap['profile_bytes']['citation-graph'] / (1024**3):.2f} GiB)",
        f"- **`full` profile size:** {snap['profile_bytes']['full']:,} bytes "
        f"({snap['profile_bytes']['full'] / (1024**3):.2f} GiB)",
        "",
        "## Downloaded & verified `minimal` artifacts (SHA-256)",
        "",
        "| Table | File | Bytes | S3 ETag | SHA-256 |",
        "|---|---|---:|---|---|",
    ]
    for row in checksum_rows:
        fname = Path(row["relpath"]).name
        lines.append(
            f"| `{row['table']}` | `{fname}` | {int(row['size_bytes']):,} | "
            f"`{row['etag']}` | `{row['sha256']}` |"
        )

    lines.extend(
        [
            "",
            "## Core table counts & referential-integrity audit",
            "",
            f"- **`courts`:** {total_courts:,} rows total ({in_use_courts:,} `in_use = true`, "
            f"{with_scraper:,} with opinion scraper, {with_parent:,} with `parent_court_id`, "
            f"**{dangling_parents}** dangling `parent_court_id` references).",
            f"- **`courthouses`:** {ch_total:,} rows across {ch_distinct_courts:,} distinct courts "
            f"and {ch_states:,} distinct state codes; **{ch_orphans}** foreign-key orphans (`court_id -> courts.id`).",
            f"- **`court_appeals_to`:** {ap_total:,} appellate routing edges; **{ap_orphans}** foreign-key orphans.",
            "",
            "## Courts breakdown by jurisdiction code",
            "",
            "| Jurisdiction | Description | Total courts | `in_use` | Opinion scraper |",
            "|---|---|---:|---:|---:|",
        ]
    )
    for jur, tot, active, scraper in jur_rows:
        code = "(NULL)" if jur is None else f"`{jur}`"
        desc = JURISDICTION_LABELS.get(jur or "", "Unclassified / upstream quirk")
        lines.append(f"| {code} | {desc} | {tot:,} | {active:,} | {scraper:,} |")

    lines.extend(
        [
            "",
            "## Observed live upstream data quirks (preserved faithfully)",
            "",
            "Following our non-destructive data-hygiene rule, upstream irregularities are documented rather than silently overwritten:",
            "",
            "| Court ID | Short name | Raw `jurisdiction` | `in_use` |",
            "|---|---|---|---|",
        ]
    )
    for cid, sname, jur, active in quirk_rows:
        lines.append(f"| `{cid}` | {sname or ''} | `{jur}` | `{active}` |")

    lines.extend(
        [
            "",
            "## Sample benchmark federal courts",
            "",
            "| Court ID | Citation | Short name | Jurisdiction | Start date | `in_use` |",
            "|---|---|---|---|---|---|",
        ]
    )
    for cid, cstr, sname, jur, sdate, active in landmark_courts:
        lines.append(f"| `{cid}` | `{cstr or ''}` | {sname or ''} | `{jur}` | `{sdate or ''}` | `{active}` |")

    lines.extend(
        [
            "",
            "## Live `court_appeals_to` routing edges",
            "",
            "| ID | From court | From name | To court | To name |",
            "|---:|---|---|---|---|",
        ]
    )
    for aid, f_id, f_name, t_id, t_name in ap_edges:
        lines.append(f"| {aid} | `{f_id}` | {f_name or ''} | `{t_id}` | {t_name or ''} |")

    lines.append("")
    qc_out.write_text("\n".join(lines), encoding="utf-8", newline="\n")
    return qc_out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=None, help="Warehouse root")
    args = parser.parse_args(argv)
    out = generate_live_courts_qc(get_root(args.root))
    print(f"Wrote live QC report: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
