-- SPDX-License-Identifier: GPL-3.0-or-later
-- Most-cited precedents overall and ranked within each court.
-- Requires views: opinion_authority, courts, citations.

WITH primary_citation AS (
    SELECT
        cluster_id,
        MIN(citation_string) AS sample_citation
    FROM citations
    WHERE citation_string IS NOT NULL
    GROUP BY cluster_id
)
SELECT
    oa.pagerank_rank,
    oa.opinion_id,
    oa.cluster_id,
    oa.court_id,
    c.short_name AS court_name,
    oa.decision_year,
    oa.case_name,
    pc.sample_citation,
    oa.in_degree,
    oa.weighted_in_degree,
    oa.out_degree,
    ROUND(oa.pagerank, 8) AS pagerank
FROM opinion_authority oa
LEFT JOIN courts c ON oa.court_id = c.id
LEFT JOIN primary_citation pc ON oa.cluster_id = pc.cluster_id
ORDER BY oa.pagerank DESC, oa.in_degree DESC, oa.opinion_id ASC
LIMIT 50;

WITH ranked_by_court AS (
    SELECT
        oa.court_id,
        c.short_name AS court_name,
        c.jurisdiction,
        oa.opinion_id,
        oa.case_name,
        oa.decision_year,
        oa.in_degree,
        ROUND(oa.pagerank, 8) AS pagerank,
        ROW_NUMBER() OVER (
            PARTITION BY oa.court_id
            ORDER BY oa.pagerank DESC, oa.in_degree DESC, oa.opinion_id ASC
        ) AS court_rank
    FROM opinion_authority oa
    LEFT JOIN courts c ON oa.court_id = c.id
    WHERE oa.court_id IS NOT NULL
)
SELECT
    court_id,
    court_name,
    jurisdiction,
    court_rank,
    opinion_id,
    decision_year,
    case_name,
    in_degree,
    pagerank
FROM ranked_by_court
WHERE court_rank <= 5
ORDER BY court_id ASC, court_rank ASC;
