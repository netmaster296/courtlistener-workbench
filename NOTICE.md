# Notices: sources, terms and disclaimers

`courtlistener-workbench` is an open-source ETL, data-quality, and citation-graph
pipeline built on Free Law Project's public CourtListener bulk-data exports. This
project's own code is licensed under GPL-3.0-or-later (`LICENSE`) and its own
schemas, derived graph tables, QC reports, and documentation are dedicated under
CC0 1.0 (`DATA-LICENSE.md`). **Upstream source data keep their providers' terms.**

> **Research use only — not legal advice.** This project is an open-data
> engineering and empirical legal research workbench. It does not provide legal
> advice, does not create an attorney-client relationship, and must not be relied
> upon as an authoritative citator or substitute for verified primary court
> records or qualified legal counsel.

## Non-affiliation disclaimer

This project is an independent open-source effort by `netmaster296`. It is **not
affiliated with, sponsored by, or endorsed by** Free Law Project, CourtListener,
RECAP, the Administrative Office of the United States Courts, the Federal
Judicial Center, or Harvard Law School's Caselaw Access Project. "CourtListener",
"Free Law Project", and "RECAP" are trademarks or service marks of Free Law
Project.

## Free Law Project / CourtListener bulk data

- **Provider:** Free Law Project (<https://free.law/>)
- **Dataset:** CourtListener Bulk Data (<https://www.courtlistener.com/help/api/bulk-data/>)
- **Public S3 bucket:** `s3://com-courtlistener-storage/bulk-data/`
  (`https://com-courtlistener-storage.s3.amazonaws.com/?list-type=2&prefix=bulk-data/`)
- **Pinned snapshot verified in this repository:** `2026-09-30`

### Upstream rights and attribution

1. **Primary U.S. government legal texts:** Under U.S. copyright law
   (17 U.S.C. § 105 and the government edicts doctrine, *Georgia v.
   Public.Resource.Org, Inc.*, 590 U.S. 255 (2020)), federal and state judicial
   opinions and court orders are generally not subject to copyright protection in
   the United States.
2. **Free Law Project compilation, database metadata, and enhancements:** Free
   Law Project's website content, database schema, added metadata, curated
   identifiers, citation linkages, and bulk compilations remain subject to Free
   Law Project's published terms and licensing notices
   (<https://free.law/terms/> and <https://www.courtlistener.com/terms/>; FLP
   notes CC BY-ND 4.0 where applicable unless otherwise indicated, and specific
   third-party / commercial replication agreements may apply to enterprise
   redistribution). Check Free Law Project's current terms before redistributing
   bulk derivative datasets.
3. **Attribution:** Any research, publication, or derivative analysis using data
   ingested through this pipeline should prominently attribute **Free Law Project**
   and **CourtListener** and link to <https://www.courtlistener.com/> and
   <https://free.law/>.
4. **Raw full-text exclusion in lightweight metadata mode:** By default,
   `scripts/build_warehouse.py` omits the eight raw unstructured text/HTML/XML
   opinion columns (`plain_text`, `html`, `html_lawbox`, `html_columbia`,
   `html_anon_2020`, `xml_harvard`, `xml_scan`, `html_with_citations`) and
   cluster narrative blobs (`syllabus`, `headnotes`, `summary`, `arguments`,
   `headmatter`) unless `--include-full-text` is explicitly passed. This keeps
   published analytical metadata tables compact and avoids redistributing
   unverified raw OCR/HTML blobs or potentially sealed/redacted text without
   explicit operator opt-in.
5. **Upstream privacy, sealed filings, and takedowns:** CourtListener processes
   takedown requests and marks certain dockets or clusters with `blocked = true`
   and `date_blocked`. Downstream users should respect `blocked` flags and refresh
   against newer snapshots rather than redistributing stale blocked records.

## Live-export referential skew caveat

Free Law Project exports CourtListener bulk CSVs sequentially from a live
production PostgreSQL database without a cross-table atomic lock. As documented
by Free Law Project (see `freelawproject/courtlistener` Issue #5511 and bulk-data
documentation), small numbers of rows in child tables may reference parent IDs
that were inserted after the parent table dump or deleted before the child dump.
`courtlistener-workbench` preserves full transparency by quarantining orphaned
foreign-key rows into `warehouse/quarantine/*.parquet` with explicit
`quarantine_reason` labels and logging exact counts to
`warehouse/qc/integrity_audit.md` rather than silently dropping them.

## Third-party software

This repository relies on open-source software components listed in
`CITATIONS.md`: Python (PSF License), DuckDB (MIT License), and Apache Arrow /
PyArrow (Apache-2.0 License).
