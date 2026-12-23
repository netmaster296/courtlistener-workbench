-- SPDX-License-Identifier: GPL-3.0-or-later
-- Cross-table referential-integrity and quarantine rate audit.
-- Requires core views and quarantine_*_orphans views.

WITH summary AS (
    SELECT 'courts' AS table_name, (SELECT COUNT(*) FROM courts) AS valid_rows, (SELECT COUNT(*) FROM quarantine_courts_orphans) AS quarantined_rows
    UNION ALL
    SELECT 'courthouses', (SELECT COUNT(*) FROM courthouses), (SELECT COUNT(*) FROM quarantine_courthouses_orphans)
    UNION ALL
    SELECT 'court_appeals_to', (SELECT COUNT(*) FROM court_appeals_to), (SELECT COUNT(*) FROM quarantine_court_appeals_to_orphans)
    UNION ALL
    SELECT 'dockets', (SELECT COUNT(*) FROM dockets), (SELECT COUNT(*) FROM quarantine_dockets_orphans)
    UNION ALL
    SELECT 'clusters', (SELECT COUNT(*) FROM clusters), (SELECT COUNT(*) FROM quarantine_clusters_orphans)
    UNION ALL
    SELECT 'opinions', (SELECT COUNT(*) FROM opinions), (SELECT COUNT(*) FROM quarantine_opinions_orphans)
    UNION ALL
    SELECT 'citations', (SELECT COUNT(*) FROM citations), (SELECT COUNT(*) FROM quarantine_citations_orphans)
    UNION ALL
    SELECT 'citation_map', (SELECT COUNT(*) FROM citation_map), (SELECT COUNT(*) FROM quarantine_citation_map_orphans)
)
SELECT
    table_name,
    (valid_rows + quarantined_rows)::BIGINT AS raw_rows,
    valid_rows::BIGINT AS valid_rows,
    quarantined_rows::BIGINT AS quarantined_rows,
    ROUND(100.0 * quarantined_rows / NULLIF(valid_rows + quarantined_rows, 0), 4) AS orphan_rate_pct
FROM summary
ORDER BY orphan_rate_pct DESC NULLS LAST, table_name ASC;

WITH all_reasons AS (
    SELECT 'courts' AS table_name, quarantine_reason FROM quarantine_courts_orphans
    UNION ALL
    SELECT 'courthouses', quarantine_reason FROM quarantine_courthouses_orphans
    UNION ALL
    SELECT 'court_appeals_to', quarantine_reason FROM quarantine_court_appeals_to_orphans
    UNION ALL
    SELECT 'dockets', quarantine_reason FROM quarantine_dockets_orphans
    UNION ALL
    SELECT 'clusters', quarantine_reason FROM quarantine_clusters_orphans
    UNION ALL
    SELECT 'opinions', quarantine_reason FROM quarantine_opinions_orphans
    UNION ALL
    SELECT 'citations', quarantine_reason FROM quarantine_citations_orphans
    UNION ALL
    SELECT 'citation_map', quarantine_reason FROM quarantine_citation_map_orphans
)
SELECT
    table_name,
    quarantine_reason,
    COUNT(*)::BIGINT AS quarantined_rows
FROM all_reasons
GROUP BY 1, 2
ORDER BY quarantined_rows DESC, table_name ASC, quarantine_reason ASC;
