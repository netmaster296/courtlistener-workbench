-- SPDX-License-Identifier: GPL-3.0-or-later
-- Decision volume over time by court, decade, and jurisdiction.
-- Requires views: clusters, dockets, courts.

SELECT
    cl.court_id,
    c.short_name AS court_name,
    c.jurisdiction,
    CASE
        WHEN cl.decision_year IS NULL THEN NULL
        ELSE (FLOOR(cl.decision_year / 10.0) * 10)::INTEGER
    END AS decision_decade,
    COUNT(*)::BIGINT AS cluster_count,
    SUM(CASE WHEN cl.precedential_status = 'Published' THEN 1 ELSE 0 END)::BIGINT AS published_count,
    SUM(COALESCE(cl.citation_count, 0))::BIGINT AS upstream_citation_count_sum
FROM clusters cl
LEFT JOIN courts c ON cl.court_id = c.id
GROUP BY 1, 2, 3, 4
ORDER BY decision_decade ASC NULLS LAST, cluster_count DESC, cl.court_id ASC;

SELECT
    c.jurisdiction,
    COUNT(DISTINCT c.id)::BIGINT AS court_count,
    COUNT(DISTINCT d.id)::BIGINT AS docket_count,
    COUNT(DISTINCT cl.id)::BIGINT AS cluster_count,
    MIN(cl.decision_year) AS earliest_decision_year,
    MAX(cl.decision_year) AS latest_decision_year
FROM courts c
LEFT JOIN dockets d ON c.id = d.court_id
LEFT JOIN clusters cl ON d.id = cl.docket_id
GROUP BY 1
ORDER BY cluster_count DESC, docket_count DESC, c.jurisdiction ASC NULLS LAST;
