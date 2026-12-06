-- @id: Q15
-- @module: 5 Geographic analysis
-- @title: Country-wise job demand
-- @objective: Rank countries by postings with each country's share of all resolved postings and its AI share.
-- @question: Where is hiring concentrated, and where is it most AI-heavy?
-- @level: intermediate
-- @viz: bar
WITH c AS (
  SELECT country,
         COUNT(*)                                        AS n_postings,
         SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END)      AS n_ai_postings
  FROM ai_job_market.job_postings
  WHERE country IS NOT NULL
  GROUP BY country
)
SELECT
  country,
  n_postings,
  ROUND(CAST(100 AS DOUBLE) * n_postings / SUM(n_postings) OVER (), 2) AS pct_of_resolved_postings,
  n_ai_postings,
  ROUND(CAST(100 AS DOUBLE) * n_ai_postings / n_postings, 1)           AS pct_ai
FROM c
ORDER BY n_postings DESC
LIMIT 15;

-- @id: Q16
-- @module: 5 Geographic analysis
-- @title: Top hiring cities
-- @objective: Rank cities (with their country) by postings and AI postings.
-- @question: Which cities hire the most?
-- @level: basic
-- @viz: bar
SELECT
  city,
  country,
  COUNT(*)                                        AS n_postings,
  SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END)      AS n_ai_postings
FROM ai_job_market.job_postings
WHERE city IS NOT NULL AND country IS NOT NULL
GROUP BY city, country
ORDER BY n_postings DESC
LIMIT 15;

-- @id: Q17
-- @module: 5 Geographic analysis
-- @title: Remote versus onsite overall
-- @objective: Split all postings by work mode.
-- @question: What share of postings is remote, hybrid or onsite?
-- @level: basic
-- @viz: pie
SELECT
  work_mode,
  COUNT(*)                                                             AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (), 2)     AS pct_of_postings
FROM ai_job_market.job_postings
GROUP BY work_mode
ORDER BY n_postings DESC;

-- @id: Q18
-- @module: 5 Geographic analysis
-- @title: Work mode in the ten largest countries
-- @objective: Break work mode down by country with conditional aggregation, restricted to the top countries by a join.
-- @question: Is remote work more common in some countries than others?
-- @level: advanced
-- @viz: stacked_bar
WITH top_c AS (
  SELECT country
  FROM ai_job_market.job_postings
  WHERE country IS NOT NULL
  GROUP BY country
  ORDER BY COUNT(*) DESC
  LIMIT 10
)
SELECT
  p.country,
  COUNT(*)                                                                    AS n_postings,
  SUM(CASE WHEN p.work_mode = 'Remote'  THEN 1 ELSE 0 END)                    AS remote,
  SUM(CASE WHEN p.work_mode = 'Hybrid'  THEN 1 ELSE 0 END)                    AS hybrid,
  SUM(CASE WHEN p.work_mode = 'Onsite'  THEN 1 ELSE 0 END)                    AS onsite,
  SUM(CASE WHEN p.work_mode = 'Unknown' THEN 1 ELSE 0 END)                    AS unknown,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN p.work_mode = 'Remote' THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_remote
FROM ai_job_market.job_postings p
JOIN top_c t ON p.country = t.country
GROUP BY p.country
ORDER BY n_postings DESC;

-- @id: Q19
-- @module: 5 Geographic analysis
-- @title: Role mix in the eight largest countries
-- @objective: Show the distribution of target roles within each of the top countries (window over the group).
-- @question: Which AI/data roles dominate in each country?
-- @level: advanced
-- @viz: heatmap
WITH top_c AS (
  SELECT country
  FROM ai_job_market.job_postings
  WHERE country IS NOT NULL
  GROUP BY country
  ORDER BY COUNT(*) DESC
  LIMIT 8
)
SELECT
  p.country,
  p.role_category,
  COUNT(*)                                                                         AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY p.country), 1) AS pct_within_country_target_roles
FROM ai_job_market.job_postings p
JOIN top_c t ON p.country = t.country
WHERE p.role_category NOT IN ('Non-AI', 'Other AI/Data')
GROUP BY p.country, p.role_category
ORDER BY p.country, n_postings DESC;
