# courtlistener-workbench — Architecture & Build Plan

## Purpose

`courtlistener-workbench` turns Free Law Project's raw CourtListener bulk-data
CSV archives (`s3://com-courtlistener-storage/bulk-data/`) into a typed,
referentially audited, Zstd-compressed Apache Parquet warehouse and directed
citation graph queryable in DuckDB 2.0 (locally or zero-download over HTTPS
`httpfs`).

This project follows the engineering principles established in
`netmaster296/variant-workbench`:

1. **Single-file, auditable Python scripts** using Python 3.13 stdlib, DuckDB
   2.0, and PyArrow 26—no heavy orchestrators, no opaque binary stores.
2. **Real upstream schemas, zero guessed columns.** Every column list and type
   cast is grounded directly in the live `2026-09-30` CourtListener S3
   `schema-2026-09-30.sql`, `load-bulk-data-2026-09-30.sh`, and verified CSV
   headers.
3. **Never silently drop or mutate upstream anomalies.** Foreign-key orphans
   produced by Free Law Project's live database exports are separated into typed
   `warehouse/quarantine/*.parquet` tables with explicit `quarantine_reason`
   labels and full quantitative accounting in `warehouse/qc/integrity_audit.md`.
4. **Metadata-first lightweight default.** Raw unstructured opinion text/HTML/XML
   blobs (the bulk of the 55.25 GB compressed `opinions` dump) are skipped at
   parse time unless `--include-full-text` is explicitly requested.
5. **Research use only.** Not legal advice and not an authoritative legal
   citator (see `NOTICE.md`).

---

## Snapshot Pinning (`2026-09-30`)

CourtListener publishes full database table dumps (not incremental deltas) into
the public S3 bucket `https://com-courtlistener-storage.s3.amazonaws.com/` under
the `bulk-data/` prefix, named `<table-slug>-YYYY-MM-DD.<ext>`.

`scripts/discover_s3.py` paginates `ListBucketResult` v2 XML across the entire
`bulk-data/` prefix (1,111 objects as of the `2026-09-30` release), identifies
the latest common snapshot date (or a caller-pinned `--snapshot YYYY-MM-DD`),
and freezes exact S3 keys, HTTPS URLs, byte sizes, ETags, and LastModified
timestamps into:

- `warehouse/manifest/s3_snapshot.json`
- `warehouse/manifest/s3_snapshot.tsv`

### Download Profiles (`scripts/fetch_sources.py`)

| Profile | Included Tables | Exact Compressed Size (`2026-09-30`) | Intended Use |
|---|---|---:|---|
| `minimal` | `courts`, `courthouses`, `court-appeals-to`, `schema`, `load-bulk-data` | 656.8 KiB (672,561 B) | CI, live schema verification, court hierarchy lookup |
| `citation-graph` | `minimal` + `dockets`, `opinion-clusters`, `opinions`, `citations`, `citation-map` | 59.16 GiB (63.53 GB) | Full case-law metadata warehouse + opinion-to-court citation graph & PageRank |
| `full` | All 35 `2026-09-30` bulk-data files (`citation-graph` + `parentheticals`, `unmatched-citations`, `originating-court-information`, `fjc-integrated-database`, `oral-arguments`, `people-db-*`, `search_opinion*`, `financial-disclosure*`) | 60.62 GiB (65.09 GB) | Complete archival research mirror |

Operators who want docket + cluster + citation metadata without downloading the
55.25 GB `opinions` archive can pass `--profile citation-graph --skip-opinions`
(~8.27 GB compressed).

---

## Streaming `.csv.bz2` Ingestion Design

All CourtListener bulk CSVs are produced by PostgreSQL:

```sql
\COPY public.<table> (...) TO STDOUT WITH (FORMAT csv, ENCODING utf8, ESCAPE '\', HEADER)
```

Empirical verification against DuckDB 2.0.0 revealed two critical realities:

1. DuckDB 2.0.0's built-in `read_csv` supports `gzip` and `zstd`, **not**
   `bzip2` (`.csv.bz2`).
2. CourtListener CSVs contain backslash escapes (`ESCAPE '\'`), embedded
   multiline text (`\r\n` / `\n` inside quoted strings), PostgreSQL `'t'`/`'f'`
   booleans, and sparse columns (e.g., `zip_code` or `date_last_pacer_contact`)
   that cause schema-inference drift across streaming blocks if auto-typed.

`scripts/schema_defs.py` and `scripts/build_warehouse.py` solve both without
ever writing an uncompressed `.csv` copy to disk:

1. Stream compressed bytes through Python's stdlib `bz2.open(..., "rb")` (also
   supporting `.gz` and plain `.csv`) directly into PyArrow 26's C++ streaming
   CSV reader (`pyarrow.csv.open_csv`) with:
   - `ParseOptions(delimiter=",", quote_char='"', escape_char="\\", newlines_in_values=True)`
   - Explicit `include_columns` (skipping the 8 raw text/HTML/XML columns of
     `opinions` and 8 narrative blobs of `opinion-clusters` in C++ during
     metadata-only builds)
   - Explicit `column_types={col: pa.string() ...}` (`pa.large_string()` when
     `--include-full-text` is enabled) and `null_values=[""]` so block-level
     type inference can never fail mid-stream and leading zeros (e.g.
     `zip_code`) are preserved.
2. Expose the `pyarrow.RecordBatchReader` zero-copy to DuckDB 2.0 with an
   explicit spill directory (`warehouse/tmp/`), single-pass typing into a
   staging table/Parquet, deterministic SQL casts (`TRY_CAST`, explicit `'t'`/`'f'`
   boolean parsing), and Zstd-compressed Parquet output.

---

## Solving FLP's Cross-Table Live-Export Referential Orphan Issue

Because Free Law Project dumps each PostgreSQL table sequentially from a live
production database (see `freelawproject/courtlistener` Issue #5511), exports
are not cross-table snapshot-isolated:

- A `dockets` row may reference a `court_id` added or renamed after `courts`
  was dumped.
- An `opinion-clusters` row may reference a `docket_id` inserted after `dockets`
  was dumped (or later deleted).
- An `opinions` or `citations` row may reference a missing `cluster_id`.
- A `citation-map` row may reference a `citing_opinion_id` or `cited_opinion_id`
  absent from `opinions` (or cite itself).

Rather than failing on foreign-key constraints or silently dropping records,
`scripts/build_warehouse.py` enforces strict dependency-ordered ingestion and
**explicit two-way reconciliation**:

| Order | Table | Parent FK Checked | Core Output | Quarantine Output | Quarantine Reasons |
|---:|---|---|---|---|---|
| 1 | `courts` | Self-audit `parent_court_id -> courts.id` (non-destructive) | `warehouse/core/courts.parquet` | `warehouse/quarantine/courts_orphans.parquet` (audit rows if missing `id` or invalid self-ref) | `missing_id`, `missing_parent_court_id` |
| 2 | `courthouses` | `court_id -> courts.id` | `warehouse/core/courthouses.parquet` | `warehouse/quarantine/courthouses_orphans.parquet` | `missing_court_id` |
| 3 | `court_appeals_to` | `from_court_id -> courts.id`, `to_court_id -> courts.id` | `warehouse/core/court_appeals_to.parquet` | `warehouse/quarantine/court_appeals_to_orphans.parquet` | `missing_from_court_id`, `missing_to_court_id`, `missing_both_court_ids` |
| 4 | `dockets` | `court_id -> courts.id` | `warehouse/core/dockets/` (or `.parquet`) | `warehouse/quarantine/dockets_orphans.parquet` | `missing_court_id` |
| 5 | `clusters` | `docket_id -> dockets.id` (when `dockets` built) | `warehouse/core/clusters/` (or `.parquet`) | `warehouse/quarantine/clusters_orphans.parquet` | `missing_docket_id` |
| 6 | `opinions` | `cluster_id -> clusters.id` (when `clusters` built) | `warehouse/core/opinions.parquet` | `warehouse/quarantine/opinions_orphans.parquet` | `missing_cluster_id` |
| 7 | `citations` | `cluster_id -> clusters.id` (when `clusters` built) | `warehouse/core/citations.parquet` | `warehouse/quarantine/citations_orphans.parquet` | `missing_cluster_id` |
| 8 | `citation_map` | `citing_opinion_id -> opinions.id`, `cited_opinion_id -> opinions.id` (when `opinions` built) | `warehouse/core/citation_map.parquet` | `warehouse/quarantine/citation_map_orphans.parquet` | `missing_citing_opinion_id`, `missing_cited_opinion_id`, `missing_both_opinion_ids`, `self_citation` (optional) |

Every build writes both `warehouse/qc/integrity_audit.md` and
`warehouse/qc/integrity_audit.json` recording raw rows, valid rows, quarantined
rows, orphan rate (%), and per-reason counts. Every quarantine Parquet file is
always emitted with its full typed schema (even when 0 orphans exist) so
downstream SQL audits never break.

---

## Partitioning Strategy & Remote `httpfs` Queryability

Large case-law tables have natural analytical partition keys:

- `dockets`: Hive-partitioned by `court_id` (`warehouse/core/dockets/court_id=<id>/data_0.parquet`) in `--partition-mode hive` (default).
- `clusters`: Hive-partitioned by `decision_year` (`warehouse/core/clusters/decision_year=<YYYY>/data_0.parquet`, with NULL dates in `decision_year=__HIVE_DEFAULT_PARTITION__/`) in `--partition-mode hive` (default).
- `courts`, `courthouses`, `court_appeals_to`, `opinions` (metadata-only), `citations`, `citation_map`, `quarantine/*`, and `graph/*`: single Zstd-compressed Parquet files for compact HTTP range scans.

Because plain HTTPS servers (including Source Cooperative and Zenodo file URLs)
do not support directory globbing (`**/*.parquet`), `scripts/build_manifest.py`
supports two complementary patterns:

1. `--partition-mode single` creates one Zstd Parquet file per table for simple
   single-URL HTTPS `httpfs` consumption.
2. For `--partition-mode hive`, `scripts/build_manifest.py --remote-base-url <HTTPS_BASE>`
   enumerates every materialized partition file explicitly inside DuckDB
   `read_parquet(['https://.../data_0.parquet', ...], hive_partitioning=true, union_by_name=true)`
   views in `warehouse/views.sql`, enabling zero-download remote predicate
   pushdown over plain HTTPS!

---

## Citation Graph & Iterative PageRank (`scripts/build_citation_graph.py`)

From the reconciled core tables, `build_citation_graph.py` produces three
analytical Parquet tables under `warehouse/graph/`:

1. `citation_edges.parquet`: directed edge list (`citation_map_id`,
   `citing_opinion_id`, `cited_opinion_id`, `depth`, plus resolved
   `citing_cluster_id`, `cited_cluster_id`, `citing_court_id`, `cited_court_id`,
   `citing_decision_year`, `cited_decision_year`, `is_cross_court`,
   `is_self_citation`).
2. `court_citations.parquet`: aggregated court-to-court directed citation
   matrix (`citing_court_id`, `cited_court_id`, `citing_court_name`,
   `cited_court_name`, `citing_jurisdiction`, `cited_jurisdiction`,
   `edge_count`, `total_depth`, `distinct_citing_opinions`,
   `distinct_cited_opinions`, `is_self_court`).
3. `opinion_authority.parquet`: node-level centrality table (`opinion_id`,
   `cluster_id`, `docket_id`, `court_id`, `decision_year`, `case_name`,
   `in_degree`, `out_degree`, `weighted_in_degree`, `weighted_out_degree`,
   `pagerank`, `pagerank_rank`) computed via damped iterative PageRank
   ($d = 0.85$, convergence tolerance $10^{-9}$, exact uniform redistribution of
   dangling-node mass so $\sum_v PR(v) = 1.0$).

---

## Source Cooperative & Zenodo Release Layout

Published binary warehouse releases follow a flat, cryptographically verified
bundle structure (raw `.csv.bz2` archives are never redistributed):

```text
courtlistener-workbench/<snapshot-date>/
  core/
    courts.parquet
    courthouses.parquet
    court_appeals_to.parquet
    dockets/                       # or dockets.parquet in single-file release
    clusters/                      # or clusters.parquet in single-file release
    opinions.parquet               # metadata-only by default (no raw text blobs)
    citations.parquet
    citation_map.parquet
  quarantine/
    *_orphans.parquet
  graph/
    citation_edges.parquet
    court_citations.parquet
    opinion_authority.parquet
  manifest/
    s3_snapshot.json
    s3_snapshot.tsv
    files.tsv
    SHA256SUMS.txt
  qc/
    integrity_audit.md
    integrity_audit.json
    citation_graph.md
    live_s3_courts_check.md
  views.sql                        # pre-configured for Source Cooperative HTTPS httpfs
```

- **Source Cooperative:** host the unpacked `core/`, `quarantine/`, `graph/`,
  `manifest/`, `qc/`, and `views.sql` tree under
  `https://data.source.coop/<account>/courtlistener-workbench/<snapshot-date>/`
  so researchers can query directly via DuckDB `httpfs` with zero local download.
- **Zenodo:** archive per-layer tarballs (`core-metadata.tar`, `graph.tar`,
  `quarantine-qc.tar`) alongside `SHA256SUMS.txt`, `files.tsv`, `NOTICE.md`, and
  `DATA-LICENSE.md` for minting a permanent citable DOI tied to the exact
  upstream CourtListener snapshot date.
