# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Comprehensive unittest suite for courtlistener-workbench.

Covers:
1. S3 ListObjectsV2 XML parsing, pagination tokens, snapshot selection, and manifests.
2. Resumable HTTP Range downloading and SHA-256 verification against a local HTTP server.
3. Real-schema `.csv.bz2` streaming ETL for all 8 CourtListener tables (2026-09-30 schemas),
   including backslash escapes, multiline strings, PostgreSQL booleans, metadata-only full-text
   skipping vs `--include-full-text`, and both `hive` and `single` partition modes.
4. Referential-integrity orphan quarantine across every FK edge + `integrity_audit.md` / JSON.
5. Directed citation graph construction (`citation_edges`, `court_citations`) and iterative
   PageRank convergence with dangling-node mass conservation (`SUM(pagerank) == 1.0`).
6. Manifest generation (`files.tsv`, `SHA256SUMS.txt`, local + HTTPS `httpfs` `views.sql`),
   cryptographic SHA-256 verification, and end-to-end execution of all SQL analytics reports.
"""

from __future__ import annotations

import bz2
import csv
import http.server
import io
import json
import socketserver
import tempfile
import threading
import unittest
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from scripts.build_citation_graph import build_citation_graph
from scripts.build_manifest import build_manifest, render_views_sql, verify_sha256sums
from scripts.build_warehouse import build_warehouse
from scripts.discover_s3 import (
    parse_bulk_key,
    parse_s3_list_xml,
    select_snapshot,
    write_snapshot_manifests,
)
from scripts.fetch_sources import download_file_resumable, select_download_targets
from scripts.run_report_sql import execute_report
from scripts.schema_defs import TABLE_CSV_COLUMNS, sha256_file


def _write_pg_csv_bz2(path: Path, columns: tuple[str, ...], rows: list[dict[str, str]]) -> None:
    """Write a PostgreSQL-compatible CSV (`ESCAPE '\\'`) compressed with bzip2."""
    buf = io.StringIO()
    writer = csv.writer(
        buf,
        delimiter=",",
        quotechar='"',
        escapechar="\\",
        doublequote=False,
        quoting=csv.QUOTE_MINIMAL,
        lineterminator="\n",
    )
    writer.writerow(columns)
    for row in rows:
        writer.writerow([row.get(col, "") for col in columns])
    path.parent.mkdir(parents=True, exist_ok=True)
    with bz2.open(path, "wb") as handle:
        handle.write(buf.getvalue().encode("utf-8"))


def _populate_synthetic_corpus(raw_dir: Path, snapshot: str = "2026-09-30") -> None:
    """Create a realistic 8-table `.csv.bz2` corpus using exact 2026-09-30 headers & FK orphans."""
    # 1. courts (3 valid courts + 1 row with dangling parent_court_id + 1 invalid blank id)
    _write_pg_csv_bz2(
        raw_dir / f"courts-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["courts"],
        [
            {
                "id": "scotus",
                "date_modified": "2026-09-01 00:00:00+00",
                "in_use": "t",
                "has_opinion_scraper": "t",
                "has_oral_argument_scraper": "t",
                "position": "1.0",
                "citation_string": "U.S.",
                "short_name": "Supreme Court",
                "full_name": "Supreme Court of the United States",
                "url": "https://www.supremecourt.gov/",
                "start_date": "1789-09-24",
                "jurisdiction": "F",
                "notes": 'Landmark court\nWith "escaped" notes',
                "parent_court_id": "",
            },
            {
                "id": "ca9",
                "date_modified": "2026-09-01 00:00:00+00",
                "in_use": "t",
                "has_opinion_scraper": "t",
                "has_oral_argument_scraper": "f",
                "position": "109.0",
                "citation_string": "9th Cir.",
                "short_name": "Ninth Circuit",
                "full_name": "Court of Appeals for the Ninth Circuit",
                "start_date": "1891-03-03",
                "jurisdiction": "F",
                "parent_court_id": "scotus",
            },
            {
                "id": "ca2",
                "date_modified": "2026-09-01 00:00:00+00",
                "in_use": "t",
                "has_opinion_scraper": "t",
                "has_oral_argument_scraper": "f",
                "position": "102.0",
                "citation_string": "2d Cir.",
                "short_name": "Second Circuit",
                "full_name": "Court of Appeals for the Second Circuit",
                "start_date": "1891-03-03",
                "jurisdiction": "F",
                "parent_court_id": "ghost_parent",  # dangling parent audited non-destructively
            },
            {
                "id": "",  # missing primary key -> quarantined
                "short_name": "Corrupt Empty Court",
                "jurisdiction": "F",
            },
        ],
    )

    # 2. courthouses (2 valid + 1 missing court_id orphan; verify leading-zero zip_code preserved)
    _write_pg_csv_bz2(
        raw_dir / f"courthouses-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["courthouses"],
        [
            {
                "id": "1",
                "court_seat": "t",
                "building_name": "Supreme Court Building",
                "city": "Washington",
                "state": "DC",
                "zip_code": "20543",
                "country_code": "US",
                "court_id": "scotus",
            },
            {
                "id": "2",
                "court_seat": "t",
                "building_name": "Thurgood Marshall Courthouse",
                "city": "New York",
                "state": "NY",
                "zip_code": "00107",
                "country_code": "US",
                "court_id": "ca2",
            },
            {
                "id": "3",
                "court_seat": "f",
                "building_name": "Orphan Courthouse",
                "city": "Nowhere",
                "state": "ZZ",
                "zip_code": "00000",
                "country_code": "US",
                "court_id": "unknown_court",
            },
        ],
    )

    # 3. court-appeals-to (1 valid + 2 orphans: missing_from, missing_both)
    _write_pg_csv_bz2(
        raw_dir / f"court-appeals-to-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["court-appeals-to"],
        [
            {"id": "1", "from_court_id": "ca9", "to_court_id": "scotus"},
            {"id": "2", "from_court_id": "bad_from", "to_court_id": "scotus"},
            {"id": "3", "from_court_id": "bad_from", "to_court_id": "bad_to"},
        ],
    )

    # 4. dockets (4 valid across scotus/ca9/ca2 + 1 orphan court_id)
    _write_pg_csv_bz2(
        raw_dir / f"dockets-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["dockets"],
        [
            {
                "id": "10",
                "date_created": "2020-01-01 00:00:00+00",
                "date_modified": "2020-01-02 00:00:00+00",
                "source": "1",
                "date_filed": "1954-05-17",
                "case_name": "Landmark v. Board",
                "case_name_short": "Landmark",
                "docket_number": "1",
                "view_count": "500",
                "blocked": "f",
                "court_id": "scotus",
                "docket_number_source": "0",
            },
            {
                "id": "20",
                "date_created": "2021-01-01 00:00:00+00",
                "date_modified": "2021-01-02 00:00:00+00",
                "source": "1",
                "date_filed": "2010-06-15",
                "case_name": "Alpha v. Beta",
                "docket_number": "10-100",
                "view_count": "120",
                "blocked": "f",
                "court_id": "ca9",
                "docket_number_source": "0",
            },
            {
                "id": "30",
                "date_created": "2022-01-01 00:00:00+00",
                "date_modified": "2022-01-02 00:00:00+00",
                "source": "1",
                "date_filed": "2018-09-01",
                "case_name": "Gamma v. Delta",
                "docket_number": "18-200",
                "view_count": "80",
                "blocked": "f",
                "court_id": "ca2",
                "docket_number_source": "0",
            },
            {
                "id": "40",
                "date_created": "2024-01-01 00:00:00+00",
                "date_modified": "2024-01-02 00:00:00+00",
                "source": "1",
                "date_filed": "",  # tests NULL filing_year / decision_year partition handling
                "case_name": "Epsilon v. Zeta",
                "docket_number": "24-300",
                "view_count": "10",
                "blocked": "f",
                "court_id": "ca9",
                "docket_number_source": "0",
            },
            {
                "id": "99",
                "date_created": "2025-01-01 00:00:00+00",
                "date_modified": "2025-01-02 00:00:00+00",
                "source": "1",
                "date_filed": "2025-01-01",
                "case_name": "Orphan Docket Case",
                "blocked": "f",
                "court_id": "nonexistent_court",
                "docket_number_source": "0",
            },
        ],
    )

    # 5. opinion-clusters (4 valid including 1 with NULL date_filed + 1 orphan docket_id)
    _write_pg_csv_bz2(
        raw_dir / f"opinion-clusters-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["opinion-clusters"],
        [
            {
                "id": "100",
                "date_created": "2020-01-01 00:00:00+00",
                "date_modified": "2020-01-02 00:00:00+00",
                "judges": "Warren",
                "date_filed": "1954-05-17",
                "date_filed_is_approximate": "f",
                "case_name": "Landmark v. Board",
                "syllabus": "Huge syllabus blob excluded in metadata mode",
                "citation_count": "1000",
                "precedential_status": "Published",
                "blocked": "f",
                "docket_id": "10",
            },
            {
                "id": "200",
                "date_created": "2021-01-01 00:00:00+00",
                "date_modified": "2021-01-02 00:00:00+00",
                "judges": "Kozinski",
                "date_filed": "2010-06-15",
                "date_filed_is_approximate": "f",
                "case_name": "Alpha v. Beta",
                "citation_count": "50",
                "precedential_status": "Published",
                "blocked": "f",
                "docket_id": "20",
            },
            {
                "id": "300",
                "date_created": "2022-01-01 00:00:00+00",
                "date_modified": "2022-01-02 00:00:00+00",
                "judges": "Livingston",
                "date_filed": "2018-09-01",
                "date_filed_is_approximate": "f",
                "case_name": "Gamma v. Delta",
                "citation_count": "25",
                "precedential_status": "Published",
                "blocked": "f",
                "docket_id": "30",
            },
            {
                "id": "400",
                "date_created": "2024-01-01 00:00:00+00",
                "date_modified": "2024-01-02 00:00:00+00",
                "judges": "Per Curiam",
                "date_filed": "",  # NULL decision_year
                "date_filed_is_approximate": "t",
                "case_name": "Epsilon v. Zeta",
                "citation_count": "0",
                "precedential_status": "Unpublished",
                "blocked": "f",
                "docket_id": "40",
            },
            {
                "id": "999",
                "date_created": "2025-01-01 00:00:00+00",
                "date_modified": "2025-01-02 00:00:00+00",
                "date_filed": "2025-01-01",
                "date_filed_is_approximate": "f",
                "case_name": "Orphan Cluster",
                "citation_count": "0",
                "precedential_status": "Published",
                "blocked": "f",
                "docket_id": "99",  # points to quarantined docket -> orphan!
            },
        ],
    )

    # 6. opinions (4 valid + 1 orphan cluster_id)
    _write_pg_csv_bz2(
        raw_dir / f"opinions-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["opinions"],
        [
            {
                "id": "1000",
                "date_created": "2020-01-01 00:00:00+00",
                "date_modified": "2020-01-02 00:00:00+00",
                "author_str": "Warren",
                "per_curiam": "f",
                "type": "010combined",
                "sha1": "aaaa1111",
                "page_count": "15",
                "plain_text": "Full text of Landmark opinion that should be skipped by default.",
                "html_with_citations": "<p>Full HTML text</p>",
                "extracted_by_ocr": "f",
                "cluster_id": "100",
            },
            {
                "id": "2000",
                "date_created": "2021-01-01 00:00:00+00",
                "date_modified": "2021-01-02 00:00:00+00",
                "author_str": "Kozinski",
                "per_curiam": "f",
                "type": "020lead",
                "sha1": "bbbb2222",
                "page_count": "20",
                "plain_text": "Alpha opinion citing Landmark.",
                "extracted_by_ocr": "f",
                "cluster_id": "200",
            },
            {
                "id": "3000",
                "date_created": "2022-01-01 00:00:00+00",
                "date_modified": "2022-01-02 00:00:00+00",
                "author_str": "Livingston",
                "per_curiam": "f",
                "type": "020lead",
                "sha1": "cccc3333",
                "page_count": "12",
                "plain_text": "Gamma opinion citing Landmark and Alpha.",
                "extracted_by_ocr": "t",
                "cluster_id": "300",
            },
            {
                "id": "4000",
                "date_created": "2024-01-01 00:00:00+00",
                "date_modified": "2024-01-02 00:00:00+00",
                "author_str": "",
                "per_curiam": "t",
                "type": "020lead",
                "sha1": "dddd4444",
                "page_count": "4",
                "plain_text": "Epsilon citing Alpha and Gamma.",
                "extracted_by_ocr": "f",
                "cluster_id": "400",
            },
            {
                "id": "9999",
                "date_created": "2025-01-01 00:00:00+00",
                "date_modified": "2025-01-02 00:00:00+00",
                "per_curiam": "f",
                "type": "020lead",
                "extracted_by_ocr": "f",
                "cluster_id": "999",  # points to quarantined cluster -> orphan!
            },
        ],
    )

    # 7. citations (3 valid + 1 orphan cluster_id)
    _write_pg_csv_bz2(
        raw_dir / f"citations-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["citations"],
        [
            {
                "id": "1",
                "volume": "347",
                "reporter": "U.S.",
                "page": "483",
                "type": "1",
                "cluster_id": "100",
                "date_created": "2020-01-01 00:00:00+00",
                "date_modified": "2020-01-02 00:00:00+00",
            },
            {
                "id": "2",
                "volume": "600",
                "reporter": "F.3d",
                "page": "100",
                "type": "1",
                "cluster_id": "200",
                "date_created": "2021-01-01 00:00:00+00",
                "date_modified": "2021-01-02 00:00:00+00",
            },
            {
                "id": "3",
                "volume": "900",
                "reporter": "F.3d",
                "page": "200",
                "type": "1",
                "cluster_id": "300",
                "date_created": "2022-01-01 00:00:00+00",
                "date_modified": "2022-01-02 00:00:00+00",
            },
            {
                "id": "4",
                "volume": "999",
                "reporter": "F.4th",
                "page": "1",
                "type": "1",
                "cluster_id": "999",  # orphan cluster_id
                "date_created": "2025-01-01 00:00:00+00",
                "date_modified": "2025-01-02 00:00:00+00",
            },
        ],
    )

    # 8. citation-map:
    # Valid graph:
    #   2000 (ca9) -> 1000 (scotus), depth 3
    #   3000 (ca2) -> 1000 (scotus), depth 2
    #   3000 (ca2) -> 2000 (ca9), depth 1
    #   4000 (ca9) -> 2000 (ca9), depth 2  (same court!)
    #   4000 (ca9) -> 3000 (ca2), depth 1
    #   Note: 1000 (scotus) has out_degree = 0 (dangling landmark precedent!)
    # Orphans:
    #   501: missing_citing_opinion_id (9999 -> 1000)
    #   502: missing_cited_opinion_id  (2000 -> 8888)
    #   503: missing_both_opinion_ids  (7777 -> 8888)
    #   504: self_citation             (2000 -> 2000)
    _write_pg_csv_bz2(
        raw_dir / f"citation-map-{snapshot}.csv.bz2",
        TABLE_CSV_COLUMNS["citation-map"],
        [
            {"id": "101", "depth": "3", "citing_opinion_id": "2000", "cited_opinion_id": "1000"},
            {"id": "102", "depth": "2", "citing_opinion_id": "3000", "cited_opinion_id": "1000"},
            {"id": "103", "depth": "1", "citing_opinion_id": "3000", "cited_opinion_id": "2000"},
            {"id": "104", "depth": "2", "citing_opinion_id": "4000", "cited_opinion_id": "2000"},
            {"id": "105", "depth": "1", "citing_opinion_id": "4000", "cited_opinion_id": "3000"},
            {"id": "501", "depth": "1", "citing_opinion_id": "9999", "cited_opinion_id": "1000"},
            {"id": "502", "depth": "1", "citing_opinion_id": "2000", "cited_opinion_id": "8888"},
            {"id": "503", "depth": "1", "citing_opinion_id": "7777", "cited_opinion_id": "8888"},
            {"id": "504", "depth": "1", "citing_opinion_id": "2000", "cited_opinion_id": "2000"},
        ],
    )


class TestS3Discovery(unittest.TestCase):
    """Tests for scripts/discover_s3.py XML parsing, snapshot selection, and manifest writing."""

    def test_parse_bulk_key_filters_nested_subdirs(self) -> None:
        self.assertEqual(
            parse_bulk_key("bulk-data/opinion-clusters-2026-09-30.csv.bz2"),
            ("opinion-clusters", "2026-09-30", "csv.bz2"),
        )
        self.assertEqual(
            parse_bulk_key("bulk-data/schema-2026-09-30.sql"),
            ("schema", "2026-09-30", "sql"),
        )
        self.assertEqual(
            parse_bulk_key("bulk-data/eyecite/tests/one-percent.csv.bz2"),
            (None, None, None),
        )

    def test_parse_s3_list_xml_and_select_latest_snapshot(self) -> None:
        page1 = b"""<?xml version="1.0" encoding="UTF-8"?>
        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <IsTruncated>true</IsTruncated>
            <NextContinuationToken>TOKEN_PAGE_2</NextContinuationToken>
            <Contents>
                <Key>bulk-data/courts-2026-06-30.csv.bz2</Key>
                <LastModified>2026-07-01T00:00:00.000Z</LastModified>
                <ETag>"etag_old"</ETag>
                <Size>80000</Size>
            </Contents>
            <Contents>
                <Key>bulk-data/courts-2026-09-30.csv.bz2</Key>
                <LastModified>2026-10-01T00:00:00.000Z</LastModified>
                <ETag>"etag_new"</ETag>
                <Size>81226</Size>
            </Contents>
        </ListBucketResult>"""

        page2 = b"""<?xml version="1.0" encoding="UTF-8"?>
        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <IsTruncated>false</IsTruncated>
            <Contents>
                <Key>bulk-data/citation-map-2026-09-30.csv.bz2</Key>
                <LastModified>2026-10-01T00:00:00.000Z</LastModified>
                <ETag>"etag_cmap"</ETag>
                <Size>533110848</Size>
            </Contents>
            <Contents>
                <Key>bulk-data/randoms/scotus_network.csv</Key>
                <LastModified>2024-04-04T00:00:00.000Z</LastModified>
                <ETag>"etag_rand"</ETag>
                <Size>1234</Size>
            </Contents>
        </ListBucketResult>"""

        r1, tok1 = parse_s3_list_xml(page1)
        r2, tok2 = parse_s3_list_xml(page2)
        self.assertEqual(tok1, "TOKEN_PAGE_2")
        self.assertIsNone(tok2)

        snap_date, selected = select_snapshot(r1 + r2)
        self.assertEqual(snap_date, "2026-09-30")
        self.assertEqual([r.table for r in selected], ["citation-map", "courts"])
        self.assertEqual(selected[1].etag, "etag_new")
        self.assertIn("minimal", selected[1].profiles)
        self.assertNotIn("minimal", selected[0].profiles)
        self.assertIn("citation-graph", selected[0].profiles)

        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td)
            j_path, t_path = write_snapshot_manifests(out_dir, snap_date, selected, len(r1 + r2))
            data = json.loads(j_path.read_text(encoding="utf-8"))
            self.assertEqual(data["snapshot_date"], "2026-09-30")
            self.assertEqual(data["selected_object_count"], 2)
            self.assertEqual(data["profile_bytes"]["minimal"], 81226)
            self.assertEqual(data["profile_bytes"]["citation-graph"], 81226 + 533110848)
            self.assertEqual(len(t_path.read_text(encoding="utf-8").splitlines()), 3)

            targets_min = select_download_targets(data, profile="minimal")
            self.assertEqual([t["table"] for t in targets_min], ["courts"])
            targets_cg = select_download_targets(data, profile="citation-graph")
            self.assertEqual([t["table"] for t in targets_cg], ["courts", "citation-map"])


class TestResumableFetch(unittest.TestCase):
    """Tests HTTP Range resume and SHA-256 verification against a local Range-capable server."""

    def test_resumable_download_and_sha256_verification(self) -> None:
        payload = (b"CourtListener-Range-Test-Line\n" * 4096)
        expected_hash = sha256_file_bytes(payload)

        class RangeHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                rng = self.headers.get("Range")
                if rng and rng.startswith("bytes="):
                    start = int(rng.split("=")[1].split("-")[0])
                    body = payload[start:]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {start}-{len(payload)-1}/{len(payload)}")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                pass

        with socketserver.TCPServer(("127.0.0.1", 0), RangeHandler) as srv:
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                url = f"http://127.0.0.1:{port}/courts-2026-09-30.csv.bz2"
                with tempfile.TemporaryDirectory() as td:
                    dest = Path(td) / "courts-2026-09-30.csv.bz2"
                    # Seed a partial download (first 10,000 bytes) to exercise Range resume!
                    part = dest.with_name(dest.name + ".part")
                    part.write_bytes(payload[:10000])

                    res1 = download_file_resumable(
                        url=url,
                        dest=dest,
                        expected_size=len(payload),
                        expected_sha256=expected_hash,
                    )
                    self.assertEqual(res1["status"], "OK")
                    self.assertEqual(res1["bytes"], len(payload))
                    self.assertEqual(res1["sha256"], expected_hash)
                    self.assertEqual(dest.read_bytes(), payload)
                    self.assertFalse(part.exists())

                    # Second call should SKIP with verified digest
                    res2 = download_file_resumable(
                        url=url,
                        dest=dest,
                        expected_size=len(payload),
                        expected_sha256=expected_hash,
                    )
                    self.assertEqual(res2["status"], "SKIP")
                    self.assertEqual(res2["sha256"], expected_hash)
            finally:
                srv.shutdown()


def sha256_file_bytes(data: bytes) -> str:
    import hashlib

    return hashlib.sha256(data).hexdigest()


class TestEndToEndWarehouseAndGraph(unittest.TestCase):
    """End-to-end pipeline verification: ETL, FK quarantine, PageRank, manifests, views, and SQL reports."""

    def test_full_pipeline_hive_partitioned(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            raw_dir = root / "raw" / "2026-09-30"
            _populate_synthetic_corpus(raw_dir)

            # 1. Run streaming warehouse build (metadata-only default, hive-partitioned)
            audits = build_warehouse(root=root, raw_dir=raw_dir, partition_mode="hive", include_full_text=False)
            audit_by_table = {a.table: a for a in audits}
            self.assertEqual(
                set(audit_by_table.keys()),
                {
                    "courts",
                    "courthouses",
                    "court_appeals_to",
                    "dockets",
                    "clusters",
                    "opinions",
                    "citations",
                    "citation_map",
                },
            )

            # Verify exact raw = valid + quarantined accounting and expected orphan counts
            self.assertEqual((audit_by_table["courts"].raw_rows, audit_by_table["courts"].valid_rows, audit_by_table["courts"].quarantined_rows), (4, 3, 1))
            self.assertEqual((audit_by_table["courthouses"].raw_rows, audit_by_table["courthouses"].valid_rows, audit_by_table["courthouses"].quarantined_rows), (3, 2, 1))
            self.assertEqual((audit_by_table["court_appeals_to"].raw_rows, audit_by_table["court_appeals_to"].valid_rows, audit_by_table["court_appeals_to"].quarantined_rows), (3, 1, 2))
            self.assertEqual((audit_by_table["dockets"].raw_rows, audit_by_table["dockets"].valid_rows, audit_by_table["dockets"].quarantined_rows), (5, 4, 1))
            self.assertEqual((audit_by_table["clusters"].raw_rows, audit_by_table["clusters"].valid_rows, audit_by_table["clusters"].quarantined_rows), (5, 4, 1))
            self.assertEqual((audit_by_table["opinions"].raw_rows, audit_by_table["opinions"].valid_rows, audit_by_table["opinions"].quarantined_rows), (5, 4, 1))
            self.assertEqual((audit_by_table["citations"].raw_rows, audit_by_table["citations"].valid_rows, audit_by_table["citations"].quarantined_rows), (4, 3, 1))
            self.assertEqual((audit_by_table["citation_map"].raw_rows, audit_by_table["citation_map"].valid_rows, audit_by_table["citation_map"].quarantined_rows), (9, 5, 4))

            # Verify granular citation_map quarantine reasons
            self.assertEqual(
                audit_by_table["citation_map"].reason_counts,
                {
                    "missing_both_opinion_ids": 1,
                    "missing_cited_opinion_id": 1,
                    "missing_citing_opinion_id": 1,
                    "self_citation": 1,
                },
            )
            # Verify non-destructive dangling parent_court_id audit note
            self.assertTrue(any("parent_court_id" in n for n in audit_by_table["courts"].notes))

            # Verify integrity_audit.md and integrity_audit.json exist and report quarantine reasons
            qc_md = (root / "warehouse" / "qc" / "integrity_audit.md").read_text(encoding="utf-8")
            self.assertIn("missing_court_id", qc_md)
            self.assertIn("missing_docket_id", qc_md)
            self.assertIn("missing_cluster_id", qc_md)
            self.assertIn("self_citation", qc_md)

            # Verify lightweight metadata mode dropped raw full-text blobs from opinions & clusters
            op_schema = pq.ParquetFile(root / "warehouse" / "core" / "opinions.parquet").schema_arrow
            self.assertNotIn("plain_text", op_schema.names)
            self.assertNotIn("html_with_citations", op_schema.names)
            self.assertIn("sha1", op_schema.names)

            # Verify leading-zero zip_code preserved as string in courthouses
            con = duckdb.connect()
            zips = con.execute(
                f"SELECT zip_code FROM read_parquet('{(root / 'warehouse' / 'core' / 'courthouses.parquet').as_posix()}') ORDER BY id"
            ).fetchall()
            self.assertEqual([z[0] for z in zips], ["20543", "00107"])

            # Verify Hive partitioning on dockets (court_id) and clusters (decision_year including NULL)
            docket_parts = list((root / "warehouse" / "core" / "dockets").rglob("*.parquet"))
            cluster_parts = list((root / "warehouse" / "core" / "clusters").rglob("*.parquet"))
            self.assertGreaterEqual(len(docket_parts), 3)
            self.assertGreaterEqual(len(cluster_parts), 4)

            # 2. Build directed citation graph & PageRank
            stats = build_citation_graph(root=root, damping=0.85, max_iter=100, tol=1e-10)
            self.assertEqual(stats.edge_count, 5)
            self.assertEqual(stats.unique_directed_edges, 5)
            self.assertEqual(stats.node_count, 4)
            self.assertEqual(stats.dangling_node_count, 1)  # opinion 1000 (scotus)
            self.assertTrue(stats.converged)
            self.assertLess(stats.l1_delta, 1e-10)
            self.assertAlmostEqual(stats.pagerank_sum, 1.0, places=9)

            # Verify SCOTUS landmark opinion (1000) has highest PageRank authority and in_degree=2, out_degree=0
            auth_rows = con.execute(
                f"""
                SELECT opinion_id, court_id, in_degree, out_degree, weighted_in_degree, pagerank, pagerank_rank
                FROM read_parquet('{(root / 'warehouse' / 'graph' / 'opinion_authority.parquet').as_posix()}')
                ORDER BY pagerank_rank ASC
                """
            ).fetchall()
            self.assertEqual(auth_rows[0][0], 1000)
            self.assertEqual(auth_rows[0][1], "scotus")
            self.assertEqual(auth_rows[0][2], 2)
            self.assertEqual(auth_rows[0][3], 0)
            self.assertEqual(auth_rows[0][4], 5)  # depths 3 + 2
            self.assertEqual(auth_rows[0][6], 1)
            # Monotonic authority ordering: 1000 > 2000 > 3000 > 4000
            self.assertEqual([r[0] for r in auth_rows], [1000, 2000, 3000, 4000])

            # Verify court-to-court citation matrix includes both cross-court and self-court edges
            cc_rows = con.execute(
                f"""
                SELECT citing_court_id, cited_court_id, edge_count, is_self_court
                FROM read_parquet('{(root / 'warehouse' / 'graph' / 'court_citations.parquet').as_posix()}')
                ORDER BY citing_court_id, cited_court_id
                """
            ).fetchall()
            self.assertIn(("ca9", "scotus", 1, False), cc_rows)
            self.assertIn(("ca9", "ca9", 1, True), cc_rows)
            self.assertIn(("ca2", "scotus", 1, False), cc_rows)

            # 3. Build manifest, SHA256SUMS.txt, and local views.sql + verify checksums
            files_tsv, sums_path, views_path, entries = build_manifest(root=root, include_raw=True)
            self.assertTrue(files_tsv.is_file())
            self.assertTrue(sums_path.is_file())
            self.assertTrue(views_path.is_file())
            self.assertGreater(len(entries), 15)

            checked, errors = verify_sha256sums(root=root)
            self.assertEqual(errors, [])
            self.assertEqual(checked, len(entries))

            # Verify remote HTTPS httpfs views.sql rendering enumerates partition files explicitly
            remote_sql = render_views_sql(
                root / "warehouse",
                remote_base_url="https://data.source.coop/netmaster296/courtlistener-workbench/2026-09-30",
            )
            self.assertIn("INSTALL httpfs;", remote_sql)
            self.assertIn("LOAD httpfs;", remote_sql)
            self.assertIn("https://data.source.coop/netmaster296/courtlistener-workbench/2026-09-30/core/courts.parquet", remote_sql)
            self.assertIn("hive_partitioning=true", remote_sql)
            self.assertNotIn("**/*.parquet", remote_sql)  # plain HTTPS never emits unresolvable globs

            # 4. Execute local views.sql directly in DuckDB
            views_text = views_path.read_text(encoding="utf-8")
            for stmt in duckdb.extract_statements(views_text):
                if stmt.query.strip():
                    con.execute(stmt.query)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM courts").fetchone()[0], 3)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM dockets").fetchone()[0], 4)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM clusters").fetchone()[0], 4)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM opinion_authority").fetchone()[0], 4)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM quarantine_citation_map_orphans").fetchone()[0], 4)
            con.close()

            # 5. Execute all 4 analytical SQL reports via scripts/run_report_sql.py
            repo_sql_dir = Path(__file__).resolve().parents[1] / "warehouse" / "reports" / "sql"
            sql_files = sorted(repo_sql_dir.glob("*.sql"))
            self.assertEqual(len(sql_files), 4)
            for sql_file in sql_files:
                results = execute_report(root=root, sql_path=sql_file, max_rows=50, views_file=views_path)
                self.assertGreaterEqual(len(results), 2, f"{sql_file.name} should return 2 result sets")
                for cols, rows in results:
                    self.assertGreater(len(cols), 0)
                    self.assertGreater(len(rows), 0)

    def test_include_full_text_and_single_partition_mode(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            raw_dir = root / "raw" / "2026-09-30"
            _populate_synthetic_corpus(raw_dir)

            build_warehouse(
                root=root,
                raw_dir=raw_dir,
                partition_mode="single",
                include_full_text=True,
                quarantine_self_citations=False,
            )
            self.assertTrue((root / "warehouse" / "core" / "dockets.parquet").is_file())
            self.assertTrue((root / "warehouse" / "core" / "clusters.parquet").is_file())

            op_schema = pq.ParquetFile(root / "warehouse" / "core" / "opinions.parquet").schema_arrow
            self.assertIn("plain_text", op_schema.names)
            self.assertIn("text_char_count", op_schema.names)
            cl_schema = pq.ParquetFile(root / "warehouse" / "core" / "clusters.parquet").schema_arrow
            self.assertIn("syllabus", cl_schema.names)

            # With quarantine_self_citations=False, self-citation stays in core citation_map (6 valid, 3 orphan)
            cmap_count = pq.ParquetFile(root / "warehouse" / "core" / "citation_map.parquet").metadata.num_rows
            self.assertEqual(cmap_count, 6)


if __name__ == "__main__":
    unittest.main()
