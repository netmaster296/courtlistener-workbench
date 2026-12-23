-- SPDX-License-Identifier: GPL-3.0-or-later
-- Inter-court and inter-circuit citation flows and self-citation ratios.
-- Requires views: court_citations, courts.

SELECT
    citing_court_id,
    citing_court_name,
    citing_jurisdiction,
    cited_court_id,
    cited_court_name,
    cited_jurisdiction,
    edge_count,
    total_depth,
    distinct_citing_opinions,
    distinct_cited_opinions
FROM court_citations
WHERE NOT is_self_court
ORDER BY edge_count DESC, citing_court_id ASC, cited_court_id ASC
LIMIT 50;

WITH outbound AS (
    SELECT
        citing_court_id AS court_id,
        SUM(edge_count)::BIGINT AS total_outbound_edges,
        SUM(CASE WHEN is_self_court THEN edge_count ELSE 0 END)::BIGINT AS self_citation_edges,
        SUM(CASE WHEN NOT is_self_court THEN edge_count ELSE 0 END)::BIGINT AS external_outbound_edges
    FROM court_citations
    GROUP BY 1
),
inbound AS (
    SELECT
        cited_court_id AS court_id,
        SUM(CASE WHEN NOT is_self_court THEN edge_count ELSE 0 END)::BIGINT AS external_inbound_edges
    FROM court_citations
    GROUP BY 1
)
SELECT
    COALESCE(o.court_id, i.court_id) AS court_id,
    c.short_name AS court_name,
    c.jurisdiction,
    COALESCE(o.total_outbound_edges, 0) AS total_outbound_edges,
    COALESCE(o.self_citation_edges, 0) AS self_citation_edges,
    COALESCE(o.external_outbound_edges, 0) AS external_outbound_edges,
    COALESCE(i.external_inbound_edges, 0) AS external_inbound_edges,
    ROUND(
        100.0 * COALESCE(o.self_citation_edges, 0) / NULLIF(COALESCE(o.total_outbound_edges, 0), 0),
        2
    ) AS self_citation_pct
FROM outbound o
FULL OUTER JOIN inbound i ON o.court_id = i.court_id
LEFT JOIN courts c ON COALESCE(o.court_id, i.court_id) = c.id
ORDER BY external_inbound_edges DESC, total_outbound_edges DESC, court_id ASC;
