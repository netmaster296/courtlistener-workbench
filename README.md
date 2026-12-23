# courtlistener-workbench

Open-source DuckDB 2.0 + Apache Parquet data warehouse, referential-integrity
auditor, and directed citation-graph pipeline for Free Law Project's
CourtListener bulk data. Research use only.

> **Research use only — not legal advice.** This repository is an open-data
> engineering and empirical legal research workbench. It is not affiliated with
> or endorsed by Free Law Project or CourtListener, does not provide legal
> advice, and must not be used as an authoritative citator or substitute for
> official court records (see [`NOTICE.md`](NOTICE.md)).

Modeled on [`netmaster296/variant-workbench`](https://github.com/netmaster296/variant-workbench),
this repository holds the reproducible ETL scripts, verified 2026 schemas,
analytics SQL reports, pinned live S3 manifests, live QC notes, and automated
test suite. Raw CourtListener `.csv.bz2` archives (`raw/`) and built `.parquet`
tables are never committed to git.

## What this is, and why it exists

Free Law Project publishes complete snapshots of CourtListener's PostgreSQL
database as `.csv.bz2` exports in the public AWS S3 bucket
`s3://com-courtlistener-storage/bulk-data/`. Working with those dumps directly
presents three recurring engineering obstacles:

1. **Non-atomic live exports produce cross-table foreign-key orphans.** Because
   CourtListener dumps tables sequentially from a live production database (see
   `freelawproject/courtlistener#5511`), child rows occasionally reference
   missing parent IDs. `scripts/build_warehouse.py` splits FK-valid rows into
   `warehouse/core/` and isolates orphaned rows into typed
   `warehouse/quarantine/*_orphans.parquet` tables with explicit
   `quarantine_reason` labels and exact counts logged to
   `warehouse/qc/integrity_audit.md`.
2. **DuckDB does not natively read `.csv.bz2`, and `opinions` is 55+ GB of
   nested HTML/XML.** `scripts/build_warehouse.py` streams `.csv.bz2` directly
   through PyArrow 26's C++ CSV parser (`escape_char='\\'`) into DuckDB 2.0
   Zstd Parquet without materializing uncompressed CSVs on disk, and skips the
   eight raw unstructured text/HTML/XML opinion columns by default unless
   `--include-full-text` is passed.
3. **Citation authority requires graph computation across normalized tables.**
   `scripts/build_citation_graph.py` resolves `citation_map` edges across
   `opinions -> clusters -> dockets -> courts` to emit directed
   `citation_edges.parquet`, the court-to-court `court_citations.parquet`
   matrix, and `opinion_authority.parquet` with in/out-degree, weighted degree,
   and damped iterative PageRank (with exact uniform dangling-node mass
   redistribution so $\sum_v PR(v) = 1.0$).

## Verified live S3 snapshot (`2026-09-30`)

Every column name and data type in `scripts/schema_defs.py` was verified
directly against live `2026-09-30` CourtListener S3 objects (`schema-2026-09-30.sql`,
`load-bulk-data-2026-09-30.sh`, and live `.csv.bz2` headers):

- **Total objects under `s3://com-courtlistener-storage/bulk-data/`:** 1,111
- **Pinned `2026-09-30` snapshot:** 35 files (60.62 GiB / 65.09 GB compressed),
  frozen in [`warehouse/manifest/s3_snapshot.tsv`](warehouse/manifest/s3_snapshot.tsv)
  and [`warehouse/manifest/s3_snapshot.json`](warehouse/manifest/s3_snapshot.json)
- **Live ingestion QC verified (`minimal` profile):** 3,361 `courts` (472
  `in_use = true`, 184 with opinion scraper, 0 dangling `parent_court_id`),
  3,361 `courthouses` across 3,286 courts (0 orphans), and 8 `court_appeals_to`
  edges (0 orphans), with SHA-256 digests and live upstream quirks documented
  in [`warehouse/qc/live_s3_courts_check.md`](warehouse/qc/live_s3_courts_check.md).

### Download profiles (`scripts/fetch_sources.py`)

| Profile | Included tables | Compressed size (`2026-09-30`) |
|---|---|---:|
| `minimal` | `courts`, `courthouses`, `court-appeals-to`, `schema`, `load-bulk-data` | 656.8 KiB |
| `citation-graph` | `minimal` + `dockets`, `opinion-clusters`, `opinions`, `citations`, `citation-map` | 59.16 GiB (or 7.70 GiB with `--skip-opinions`) |
| `full` | All 35 `2026-09-30` bulk-data files (incl. `people-db-*`, `financial-disclosure*`, `fjc-integrated-database`, `oral-arguments`, `parentheticals`, `unmatched-citations`) | 60.62 GiB |

## Quickstart

Requires Python 3.13 (tested with `duckdb==2.0.0` and `pyarrow==26.0.1`):

```bash
pip install -r requirements.txt

# 1. Discover latest CourtListener bulk-data snapshot from live S3
python scripts/discover_s3.py

# 2. Download a profile with HTTP Range resume and SHA-256 verification
python scripts/fetch_sources.py --profile minimal
# Or for the full citation graph (~59.16 GiB compressed):
# python scripts/fetch_sources.py --profile citation-graph

# 3. Stream .csv.bz2 -> Zstd Parquet core + quarantine tables + QC audit
python scripts/build_warehouse.py --partition-mode hive

# 4. Build directed citation graph, court citation matrix, and PageRank authority
#    (requires citation_map + opinions/clusters/dockets/courts)
python scripts/build_citation_graph.py

# 5. Generate files.tsv, SHA256SUMS.txt, and DuckDB views.sql, then verify digests
python scripts/build_manifest.py
python scripts/build_manifest.py --verify

# 6. Run ready-to-use legal-research analytics SQL reports
python scripts/run_report_sql.py --all
```

### Zero-download HTTPS querying (`httpfs` / Source Cooperative)

When publishing a built warehouse bundle to Source Cooperative or another HTTPS
object store, generate remote `httpfs` views with explicit Parquet URLs (no
unresolvable HTTPS globs):

```bash
python scripts/build_manifest.py \
  --remote-base-url https://data.source.coop/netmaster296/courtlistener-workbench/2026-09-30
```

Researchers can then query the warehouse directly in DuckDB with zero local
download:

```sql
.read warehouse/views.sql
SELECT court_id, case_name, in_degree, ROUND(pagerank, 6) AS pr
FROM opinion_authority
ORDER BY pagerank DESC
LIMIT 20;
```

## Running tests

```bash
python -m unittest discover -s tests -v
```

The test suite runs completely offline using temporary directories, real
2026-09-30 PostgreSQL CSV schemas, a local HTTP Range test server, synthetic
foreign-key orphans across every table edge, PageRank convergence & mass
conservation assertions, SHA-256 verification, and full execution of all four
analytics SQL reports.

## Repository layout

```text
plan.md                                 architecture, orphan quarantine spec, release layout
scripts/
  schema_defs.py                        verified 2026-09-30 CSV schemas, profiles, Arrow bz2 stream
  discover_s3.py                        live S3 ListObjectsV2 inventory & snapshot pinning
  fetch_sources.py                      resumable HTTP Range downloader with SHA-256 checks
  build_warehouse.py                    DuckDB 2.0 streaming ETL, FK quarantine, QC audit
  build_citation_graph.py               citation_edges, court_citations, iterative PageRank
  build_manifest.py                     files.tsv, SHA256SUMS.txt, local + httpfs views.sql
  run_report_sql.py                     DuckDB SQL report runner with Markdown table output
  live_courts_qc.py                     generates live_s3_courts_check.md from ingested data
warehouse/
  manifest/
    s3_snapshot.json                    pinned live 2026-09-30 S3 inventory (JSON)
    s3_snapshot.tsv                     pinned live 2026-09-30 S3 inventory (TSV)
    files.tsv                           verified live-check file manifest (relative paths)
  qc/
    live_s3_courts_check.md             live 2026-09-30 S3 courts/courthouses/appeals QC note
  reports/sql/
    most_cited_precedents.sql           top precedents overall and ranked within each court
    inter_circuit_citations.sql         inter-court citation flows and self-citation ratios
    orphan_rate_audit.sql               cross-table FK orphan rates and quarantine reasons
    court_volume_over_time.sql          decision & docket volume by court, decade, jurisdiction
tests/
  test_pipeline.py                      full unit & end-to-end integration test suite
docs/RELEASE_NOTES.md                   release summary and artifact policy
LICENSE                                 GNU General Public License v3.0 or later
DATA-LICENSE.md                         CC0 1.0 dedication for project schemas/metrics/docs
NOTICE.md                               Free Law Project attribution, upstream terms, disclaimers
CITATIONS.md                            human-readable citations for this tool and upstream data
CITATION.cff                            machine-readable software citation metadata
```

## Licensing & attribution

- **Code** (`scripts/`, `tests/`, SQL): GNU General Public License v3.0 or later
  ([`LICENSE`](LICENSE)).
- **Project schemas, derived graph definitions, QC logs, and documentation:**
  CC0 1.0 Universal ([`DATA-LICENSE.md`](DATA-LICENSE.md)).
- **Upstream data:** Free Law Project / CourtListener bulk data keep their
  upstream terms and public-domain / attribution rules. Always credit **Free
  Law Project** and **CourtListener**; see [`NOTICE.md`](NOTICE.md) and
  [`CITATIONS.md`](CITATIONS.md).
