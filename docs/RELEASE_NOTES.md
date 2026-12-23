# Release Notes

## v0.1.0 (2026-12-23)

Initial public release of `courtlistener-workbench`, an open-source DuckDB 2.0
and PyArrow 26 warehouse, referential-integrity auditor, and citation-graph
pipeline for Free Law Project's CourtListener bulk data.

### Highlights

- **Live `2026-09-30` S3 bulk-data verification:** `scripts/discover_s3.py`
  inventoried all 1,111 objects under `s3://com-courtlistener-storage/bulk-data/`
  and pinned the 35 `2026-09-30` snapshot artifacts (60.62 GiB / 65.09 GB
  compressed total) in `warehouse/manifest/s3_snapshot.json` and
  `warehouse/manifest/s3_snapshot.tsv`.
- **100% real-schema CSV ingestion:** All 8 core tables (`courts`, `courthouses`,
  `court_appeals_to`, `dockets`, `clusters`, `opinions`, `citations`,
  `citation_map`) are grounded in the live `2026-09-30` PostgreSQL DDL
  (`schema-2026-09-30.sql`), `\COPY` definitions (`load-bulk-data-2026-09-30.sh`),
  and range-verified `.csv.bz2` headers.
- **Streaming `.csv.bz2` ETL without uncompressed disk bloat:** Streams bzip2
  archives through PyArrow 26 C++ CSV parsing (`escape_char='\\'`) into DuckDB
  2.0 Zstd Parquet tables, skipping raw full-text blobs by default unless
  `--include-full-text` is passed.
- **Referential-integrity quarantine:** Reconciles Free Law Project's documented
  live-export cross-table orphan rows into `warehouse/quarantine/*.parquet` with
  explicit `quarantine_reason` labels and `warehouse/qc/integrity_audit.md`.
- **Directed citation graph & PageRank:** Builds `citation_edges.parquet`,
  `court_citations.parquet`, and `opinion_authority.parquet` with exact
  dangling-node mass redistribution and convergence telemetry.
- **Dual local / Source Cooperative `httpfs` views:** `scripts/build_manifest.py`
  emits `files.tsv`, `SHA256SUMS.txt`, and `warehouse/views.sql` supporting both
  local Parquet querying and zero-download remote HTTPS `httpfs` queries.
- **Live S3 courts/courthouses/appeals QC:** Verified live download and ingestion
  of the `2026-09-30` `courts` (3,361 rows), `courthouses` (3,361 rows across
  3,286 distinct courts, 0 orphans), and `court-appeals-to` (8 rows, 0 orphans)
  archives, recorded in `warehouse/qc/live_s3_courts_check.md`.

### What is not distributed in git

Raw `.csv.bz2` downloads (`raw/`) and built `.parquet` files are excluded from
git via `.gitignore`. Run `scripts/discover_s3.py`, `scripts/fetch_sources.py`,
`scripts/build_warehouse.py`, `scripts/build_citation_graph.py`, and
`scripts/build_manifest.py` to reproduce locally for any profile
(`minimal`, `citation-graph`, or `full`).
