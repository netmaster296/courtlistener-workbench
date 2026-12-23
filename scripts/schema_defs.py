# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Verified 2026-09-30 CourtListener bulk-data schemas, profiles, and CSV streaming.

Every CSV column order and table definition below was verified directly against
Free Law Project's live S3 bucket (s3://com-courtlistener-storage/bulk-data/)
using `schema-2026-09-30.sql`, `load-bulk-data-2026-09-30.sh`, and live `.csv.bz2`
headers on 2026-12-23.
"""

from __future__ import annotations

import bz2
import csv
import gzip
import hashlib
import os
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import pyarrow as pa
import pyarrow.csv as pacsv

S3_BUCKET_URL = "https://com-courtlistener-storage.s3.amazonaws.com"
S3_BULK_PREFIX = "bulk-data/"
DEFAULT_SNAPSHOT_DATE = "2026-09-30"


def get_root(override: str | Path | None = None) -> Path:
    """Resolve repository/warehouse root from explicit arg, CLW_ROOT, or repo parent."""
    if override is not None:
        return Path(override).resolve()
    env_root = os.environ.get("CLW_ROOT")
    if env_root:
        return Path(env_root).resolve()
    return Path(__file__).resolve().parents[1]


# Exact verified 2026-09-30 CSV header column lists per CourtListener bulk-data slug.
TABLE_CSV_COLUMNS: dict[str, tuple[str, ...]] = {
    "courts": (
        "id",
        "pacer_court_id",
        "pacer_has_rss_feed",
        "pacer_rss_entry_types",
        "date_last_pacer_contact",
        "fjc_court_id",
        "date_modified",
        "in_use",
        "has_opinion_scraper",
        "has_oral_argument_scraper",
        "position",
        "citation_string",
        "short_name",
        "full_name",
        "url",
        "start_date",
        "end_date",
        "jurisdiction",
        "notes",
        "parent_court_id",
    ),
    "courthouses": (
        "id",
        "court_seat",
        "building_name",
        "address1",
        "address2",
        "city",
        "county",
        "state",
        "zip_code",
        "country_code",
        "court_id",
    ),
    "court-appeals-to": (
        "id",
        "from_court_id",
        "to_court_id",
    ),
    "dockets": (
        "id",
        "date_created",
        "date_modified",
        "source",
        "appeal_from_str",
        "assigned_to_str",
        "referred_to_str",
        "panel_str",
        "date_last_index",
        "date_cert_granted",
        "date_cert_denied",
        "date_argued",
        "date_reargued",
        "date_reargument_denied",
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
        "appellate_fee_status",
        "appellate_case_type_information",
        "mdl_status",
        "filepath_local",
        "filepath_ia",
        "filepath_ia_json",
        "ia_upload_failure_count",
        "ia_needs_upload",
        "ia_date_first_change",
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
        "federal_dn_judge_initials_assigned",
        "federal_dn_judge_initials_referred",
        "federal_defendant_number",
        "parent_docket_id",
        "docket_number_raw",
        "docket_number_source",
    ),
    "opinion-clusters": (
        "id",
        "date_created",
        "date_modified",
        "judges",
        "date_filed",
        "date_filed_is_approximate",
        "slug",
        "case_name_short",
        "case_name",
        "case_name_full",
        "scdb_id",
        "scdb_decision_direction",
        "scdb_votes_majority",
        "scdb_votes_minority",
        "source",
        "procedural_history",
        "attorneys",
        "nature_of_suit",
        "posture",
        "syllabus",
        "headnotes",
        "summary",
        "disposition",
        "history",
        "other_dates",
        "cross_reference",
        "correction",
        "citation_count",
        "precedential_status",
        "date_blocked",
        "blocked",
        "filepath_json_harvard",
        "filepath_pdf_harvard",
        "docket_id",
        "arguments",
        "headmatter",
    ),
    "opinions": (
        "id",
        "date_created",
        "date_modified",
        "author_str",
        "per_curiam",
        "joined_by_str",
        "type",
        "sha1",
        "page_count",
        "download_url",
        "local_path",
        "plain_text",
        "html",
        "html_lawbox",
        "html_columbia",
        "html_anon_2020",
        "xml_harvard",
        "xml_scan",
        "html_with_citations",
        "extracted_by_ocr",
        "author_id",
        "cluster_id",
    ),
    "citations": (
        "id",
        "volume",
        "reporter",
        "page",
        "type",
        "cluster_id",
        "date_created",
        "date_modified",
    ),
    "citation-map": (
        "id",
        "depth",
        "cited_opinion_id",
        "citing_opinion_id",
    ),
}

# Unstructured full-text / narrative blob columns omitted in lightweight metadata mode.
OPINIONS_FULL_TEXT_COLUMNS: tuple[str, ...] = (
    "plain_text",
    "html",
    "html_lawbox",
    "html_columbia",
    "html_anon_2020",
    "xml_harvard",
    "xml_scan",
    "html_with_citations",
)

CLUSTERS_NARRATIVE_COLUMNS: tuple[str, ...] = (
    "procedural_history",
    "attorneys",
    "syllabus",
    "headnotes",
    "summary",
    "history",
    "arguments",
    "headmatter",
)

# Download profiles mapping profile names -> ordered S3 table slugs.
PROFILES: dict[str, tuple[str, ...]] = {
    "minimal": (
        "courts",
        "courthouses",
        "court-appeals-to",
        "schema",
        "load-bulk-data",
    ),
    "citation-graph": (
        "courts",
        "courthouses",
        "court-appeals-to",
        "schema",
        "load-bulk-data",
        "dockets",
        "opinion-clusters",
        "opinions",
        "citations",
        "citation-map",
    ),
    "full": (
        "courts",
        "courthouses",
        "court-appeals-to",
        "schema",
        "load-bulk-data",
        "dockets",
        "opinion-clusters",
        "opinions",
        "citations",
        "citation-map",
        "parentheticals",
        "unmatched-citations",
        "originating-court-information",
        "fjc-integrated-database",
        "oral-arguments",
        "people-db-people",
        "people-db-positions",
        "people-db-schools",
        "people-db-educations",
        "people-db-political-affiliations",
        "people-db-races",
        "people-db-retention-events",
        "people_db_race",
        "search_opinioncluster_panel",
        "search_opinioncluster_non_participating_judges",
        "search_opinion_joined_by",
        "financial-disclosures",
        "financial-disclosure-investments",
        "financial-disclosures-positions",
        "financial-disclosures-agreements",
        "financial-disclosures-non-investment-income",
        "financial-disclosures-spousal-income",
        "financial-disclosures-reimbursements",
        "financial-disclosures-gifts",
        "financial-disclosures-debts",
    ),
}

# Map S3 bulk slug -> warehouse logical table name.
SLUG_TO_WAREHOUSE_TABLE: dict[str, str] = {
    "courts": "courts",
    "courthouses": "courthouses",
    "court-appeals-to": "court_appeals_to",
    "dockets": "dockets",
    "opinion-clusters": "clusters",
    "opinions": "opinions",
    "citations": "citations",
    "citation-map": "citation_map",
}


@dataclass(frozen=True)
class CsvHeaderInfo:
    """Header columns parsed from a raw CourtListener CSV file."""

    columns: tuple[str, ...]
    compression: str


def detect_compression(path: Path) -> str:
    """Identify compression type from filename suffix."""
    lower = path.name.lower()
    if lower.endswith(".bz2"):
        return "bz2"
    if lower.endswith(".gz"):
        return "gz"
    return "none"


def read_csv_header(path: Path) -> CsvHeaderInfo:
    """Read the CSV header row without decompressing the entire file."""
    comp = detect_compression(path)
    if comp == "bz2":
        opener = lambda p: bz2.open(p, "rt", encoding="utf-8-sig", newline="")
    elif comp == "gz":
        opener = lambda p: gzip.open(p, "rt", encoding="utf-8-sig", newline="")
    else:
        opener = lambda p: open(p, "rt", encoding="utf-8-sig", newline="")

    with opener(path) as handle:
        reader = csv.reader(handle, delimiter=",", quotechar='"', escapechar="\\")
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV file is empty: {path}") from exc
    return CsvHeaderInfo(columns=tuple(header), compression=comp)


@contextmanager
def open_arrow_csv_stream(
    path: Path,
    include_columns: list[str] | tuple[str, ...] | None = None,
    large_strings: bool = False,
    block_size: int = 16 * 1024 * 1024,
) -> Iterator[pa.RecordBatchReader]:
    """Stream a PostgreSQL-exported CSV (plain, .gz, or .bz2) as an Arrow RecordBatchReader.

    All selected columns are typed as UTF-8 strings (`pa.string()` or `pa.large_string()`)
    with empty strings treated as NULL so PyArrow never suffers cross-block type drift
    and DuckDB performs deterministic SQL casts.
    """
    header_info = read_csv_header(path)
    selected = list(include_columns) if include_columns is not None else list(header_info.columns)
    missing = [col for col in selected if col not in header_info.columns]
    if missing:
        raise ValueError(f"{path.name} is missing expected columns: {missing}")

    str_type = pa.large_string() if large_strings else pa.string()
    column_types = {col: str_type for col in selected}

    if header_info.compression == "bz2":
        raw_stream = bz2.open(path, "rb")
    elif header_info.compression == "gz":
        raw_stream = gzip.open(path, "rb")
    else:
        raw_stream = open(path, "rb")

    try:
        csv_reader = pacsv.open_csv(
            raw_stream,
            read_options=pacsv.ReadOptions(block_size=block_size),
            parse_options=pacsv.ParseOptions(
                delimiter=",",
                quote_char='"',
                escape_char="\\",
                newlines_in_values=True,
            ),
            convert_options=pacsv.ConvertOptions(
                column_types=column_types,
                include_columns=selected,
                strings_can_be_null=True,
                null_values=[""],
                auto_dict_encode=False,
            ),
        )
        yield pa.RecordBatchReader.from_batches(csv_reader.schema, csv_reader)
    finally:
        raw_stream.close()


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Compute hex SHA-256 digest of a file using streaming reads."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def pg_bool_sql(column_expr: str) -> str:
    """Return a DuckDB SQL expression parsing PostgreSQL CSV boolean literals."""
    return (
        f"CASE "
        f"WHEN lower(trim({column_expr})) IN ('t', 'true', '1', 'yes') THEN TRUE "
        f"WHEN lower(trim({column_expr})) IN ('f', 'false', '0', 'no') THEN FALSE "
        f"ELSE NULL END"
    )
