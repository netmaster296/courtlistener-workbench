# Citations

## Citing this project

netmaster296. *courtlistener-workbench: an open-source DuckDB and Parquet
warehouse, referential-integrity auditor, and citation-graph pipeline for
CourtListener bulk data.* 2026.
<https://github.com/netmaster296/courtlistener-workbench>. Code: GPL-3.0-or-later.
Project schemas, derived metrics, and documentation: CC0 1.0.

Machine-readable citation metadata is in `CITATION.cff`.

## Citing upstream data

Every analysis built with this workbench depends on Free Law Project's
CourtListener infrastructure. Please cite Free Law Project and record the exact
S3 bulk-data snapshot date pinned in `warehouse/manifest/s3_snapshot.tsv`.

### Free Law Project / CourtListener

- Free Law Project. *CourtListener Bulk Data* (`s3://com-courtlistener-storage/bulk-data/`,
  snapshot `2026-09-30`). <https://www.courtlistener.com/help/api/bulk-data/>.
- Lissner, Michael, and Brian Carver. *CourtListener: Free Legal Search Engine
  and Open Legal Data Platform.* Free Law Project.
  <https://free.law/>.

### Supreme Court Database (SCDB) fields (when used)

`opinion-clusters` includes upstream `scdb_id`, `scdb_decision_direction`,
`scdb_votes_majority`, and `scdb_votes_minority` metadata populated from the
Washington University Law Supreme Court Database:

- Spaeth, Harold J., Lee Epstein, Andrew D. Martin, Jeffrey A. Segal,
  Theodore J. Ruger, and Sara C. Benesh. *Supreme Court Database.* Washington
  University Law. <http://scdb.wustl.edu/>.

### Harvard Caselaw Access Project (CAP) fields (when used)

`opinion-clusters` and `opinions` include upstream provenance fields
(`filepath_json_harvard`, `filepath_pdf_harvard`, `xml_harvard`) originating from
the Harvard Law School Library Innovation Lab's Caselaw Access Project:

- Library Innovation Lab, Harvard Law School. *Caselaw Access Project.*
  <https://case.law/>.

## Citation-graph methodology

The PageRank authority computation in `scripts/build_citation_graph.py` applies
damped iterative PageRank with uniform dangling-node redistribution to the
directed judicial citation graph:

- Page, Lawrence, Sergey Brin, Rajeev Motwani, and Terry Winograd. *The PageRank
  Citation Ranking: Bringing Order to the Web.* Stanford InfoLab Technical Report
  1999-66, 1999.
- Fowler, James H., Timothy R. Johnson, James F. Spriggs II, Sangick Jeon, and
  Paul J. Wahlbeck. "Network Analysis and the Law: Measuring the Legal Importance
  of Precedents at the U.S. Supreme Court." *Political Analysis* 15(3):324–346,
  2007. doi:[10.1093/pan/mpm011](https://doi.org/10.1093/pan/mpm011).

## Software

| Project | Used for | Licence |
|---|---|---|
| Python 3.13 | CLI scripts, S3 XML discovery, resumable downloads, `bz2` decompression, tests | PSF License |
| DuckDB 2.0 | Streaming SQL transformations, FK reconciliation, PageRank aggregation, Parquet I/O, `httpfs` views | MIT |
| Apache Arrow (PyArrow 26) | Streaming C++ CSV parsing (`escape_char='\\'`), zero-copy Arrow RecordBatch handoff, Parquet metadata | Apache-2.0 |
