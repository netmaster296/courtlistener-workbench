# Live S3 Bulk-Data Verification — Courts, Courthouses & Appeals Hierarchy

Verified against live public AWS S3 bucket `s3://com-courtlistener-storage/bulk-data/` on `2026-12-23T17:27:27Z`.

## Live S3 inventory summary

- **Pinned snapshot date:** `2026-09-30`
- **Total S3 objects under `bulk-data/`:** 1,111
- **Pinned snapshot files (`2026-09-30`):** 35 (60.62 GiB compressed total)
- **`minimal` profile size:** 672,561 bytes (656.8 KiB)
- **`citation-graph` profile size:** 63,525,519,889 bytes (59.16 GiB)
- **`full` profile size:** 65,087,434,101 bytes (60.62 GiB)

## Downloaded & verified `minimal` artifacts (SHA-256)

| Table | File | Bytes | S3 ETag | SHA-256 |
|---|---|---:|---|---|
| `court-appeals-to` | `court-appeals-to-2026-09-30.csv.bz2` | 118 | `a0dd741a7e3a2f95da484a4e8c5be43d` | `7be824ee1063c748507c14c23b7e9aa0e9315d965d5e116521a7b51053a18dde` |
| `courthouses` | `courthouses-2026-09-30.csv.bz2` | 17,268 | `7986edd8f9b0d6bbd13166e640e824d5` | `ba6b39442687d6be453b01e50f1a3e1e2fe28f270eb44305f94364dc8b8ed102` |
| `load-bulk-data` | `load-bulk-data-2026-09-30.sh` | 18,610 | `12ec8449a77db2b26c911c7401426cec` | `3c3a44d9fa23b1bd61a50e9cba8833fc78b13afcc522436b90ba8bb87c0f85b4` |
| `courts` | `courts-2026-09-30.csv.bz2` | 81,226 | `3408dd2c7196d565d2ac2cc06f7f830b` | `f33e4c12e5a1d73574f7ecaafa8676887321dccae3ea29cc91d6a5935508baf3` |
| `schema` | `schema-2026-09-30.sql` | 555,339 | `2490469f496949d8d3e32e85fefd5408` | `c43db7879ecb64a79089db5a12467c4f218b195064e787b943878be947aa061f` |

## Core table counts & referential-integrity audit

- **`courts`:** 3,361 rows total (472 `in_use = true`, 184 with opinion scraper, 2,819 with `parent_court_id`, **0** dangling `parent_court_id` references).
- **`courthouses`:** 3,361 rows across 3,286 distinct courts and 63 distinct state codes; **0** foreign-key orphans (`court_id -> courts.id`).
- **`court_appeals_to`:** 8 appellate routing edges; **0** foreign-key orphans.

## Courts breakdown by jurisdiction code

| Jurisdiction | Description | Total courts | `in_use` | Opinion scraper |
|---|---|---:|---:|---:|
| `ST` | State Trial | 2,618 | 6 | 7 |
| `F` | Federal Appellate | 127 | 14 | 14 |
| `FD` | Federal District | 125 | 105 | 2 |
| `SA` | State Appellate | 111 | 62 | 68 |
| `FB` | Federal Bankruptcy | 95 | 95 | 0 |
| `SS` | State Special | 86 | 28 | 12 |
| `S` | State Supreme | 55 | 53 | 51 |
| `FS` | Federal Special | 42 | 21 | 9 |
| `TRA` | Tribal Appellate | 18 | 18 | 0 |
| `SAG` | State Attorney General | 16 | 15 | 4 |
| `TRT` | Tribal Trial | 14 | 14 | 0 |
| `MA` | Military Appellate | 11 | 11 | 5 |
| `FBP` | Federal Bankruptcy Panel | 8 | 8 | 5 |
| `TRS` | Tribal Supreme | 6 | 6 | 0 |
| `TT` | Territory Trial | 6 | 3 | 1 |
| `C` | Committee | 5 | 1 | 0 |
| `TS` | Territory Supreme | 5 | 5 | 4 |
| `TRX` | Tribal Special | 4 | 4 | 0 |
| `I` | International | 3 | 1 | 0 |
| `T` | Territory | 2 | 0 | 0 |
| `TA` | Territory Appellate | 2 | 2 | 2 |
| `St` | Unclassified / upstream quirk | 1 | 0 | 0 |
| (NULL) | Unclassified / upstream quirk | 1 | 0 | 0 |

## Observed live upstream data quirks (preserved faithfully)

Following our non-destructive data-hygiene rule, upstream irregularities are documented rather than silently overwritten:

| Court ID | Short name | Raw `jurisdiction` | `in_use` |
|---|---|---|---|
| `njcirctsussex` | Sussex County Circuit Court, N.J. | `St` | `False` |
| `ohctapp1` | Court of Appeals of Ohio, First District | `None` | `False` |

## Sample benchmark federal courts

| Court ID | Citation | Short name | Jurisdiction | Start date | `in_use` |
|---|---|---|---|---|---|
| `ca1` | `1st Cir.` | First Circuit | `F` | `1891-03-03` | `True` |
| `ca2` | `2d Cir.` | Second Circuit | `F` | `1891-03-03` | `True` |
| `ca9` | `9th Cir.` | Ninth Circuit | `F` | `1891-03-03` | `True` |
| `cadc` | `D.C. Cir.` | D.C. Circuit | `F` | `1893-02-09` | `True` |
| `cafc` | `Fed. Cir.` | Federal Circuit | `F` | `1982-04-02` | `True` |
| `scotus` | `SCOTUS` | Supreme Court | `F` | `1789-09-24` | `True` |

## Live `court_appeals_to` routing edges

| ID | From court | From name | To court | To name |
|---:|---|---|---|---|
| 1 | `uscfc` | Federal Claims | `cafc` | Federal Circuit |
| 2 | `cavc` | Veterans Claims | `cafc` | Federal Circuit |
| 3 | `cit` | Court of International Trade | `cafc` | Federal Circuit |
| 4 | `ccpa` | Customs and Patent Appeals | `cafc` | Federal Circuit |
| 5 | `mtd` | D. Montana | `com` | Commerce Court |
| 6 | `ttab` | Trademark Trial and Appeal Board | `cafc` | Federal Circuit |
| 7 | `ptab` | Patent Trial and Appeal Board | `cafc` | Federal Circuit |
| 8 | `bpai` | Board of Patent Appeals and Interferences | `cafc` | Federal Circuit |
