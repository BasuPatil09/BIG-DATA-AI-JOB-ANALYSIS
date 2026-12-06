-- @id: Q22
-- @module: 7 AI technology trends
-- @title: Demand for AI technologies
-- @objective: Count postings per AI technology, overall and within AI jobs only.
-- @question: Which AI technologies are mentioned most, and how concentrated are they in AI jobs?
-- @level: intermediate
-- @viz: bar
SELECT
  s.skill,
  COUNT(*)                                                                      AS n_postings,
  SUM(CASE WHEN s.is_ai_job THEN 1 ELSE 0 END)                                  AS n_in_ai_jobs,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / t.n_with_description, 2)               AS pct_of_postings_with_description,
  CASE WHEN s.skill = 'Artificial Intelligence' THEN 'generic term (includes boilerplate)' ELSE 'specific technology' END AS note
FROM ai_job_market.job_skills s
CROSS JOIN (
  SELECT COUNT(*) AS n_with_description FROM ai_job_market.job_postings WHERE has_description
) t
WHERE s.skill_category = 'ai_technology'
GROUP BY s.skill, t.n_with_description
ORDER BY n_postings DESC;

-- @id: Q23
-- @module: 7 AI technology trends
-- @title: AI technology share by posting month (last 12 months)
-- @objective: Express each technology as a share of the month's postings that have a description (months with enough postings only).
-- @question: Which AI technologies are growing or shrinking in relative demand?
-- @level: advanced
-- @viz: line
-- Read with care: only postings that are still open appear in a snapshot, and company coverage changed over time.
-- Compare SHARES between months; never read counts as market growth.
WITH month_totals AS (
  SELECT posted_month, COUNT(*) AS n_postings_with_description
  FROM ai_job_market.job_postings
  WHERE has_description AND posted_valid AND posted_month >= add_months(trunc(snapshot_date, 'MM'), -11)
  GROUP BY posted_month
  HAVING COUNT(*) >= 1000
),
tech AS (
  SELECT posted_month, skill, COUNT(*) AS n_postings
  FROM ai_job_market.job_skills
  WHERE skill_category = 'ai_technology' AND skill <> 'Artificial Intelligence' AND posted_month IS NOT NULL
  GROUP BY posted_month, skill
)
SELECT
  t.posted_month,
  t.skill,
  t.n_postings,
  m.n_postings_with_description,
  ROUND(CAST(100 AS DOUBLE) * t.n_postings / m.n_postings_with_description, 2) AS pct_of_month_postings
FROM tech t
JOIN month_totals m ON t.posted_month = m.posted_month
ORDER BY t.skill, t.posted_month;

-- @id: Q24
-- @module: 7 AI technology trends
-- @title: AI technologies in the eight largest countries
-- @objective: Compare AI technology demand across the biggest countries as a share of each country's postings.
-- @question: Do countries differ in which AI technologies they ask for?
-- @level: advanced
-- @viz: heatmap
WITH top_c AS (
  SELECT country
  FROM ai_job_market.job_postings
  WHERE country IS NOT NULL AND has_description
  GROUP BY country
  ORDER BY COUNT(*) DESC
  LIMIT 8
),
country_totals AS (
  SELECT p.country, COUNT(*) AS n_country_postings
  FROM ai_job_market.job_postings p
  JOIN top_c t ON p.country = t.country
  WHERE p.has_description
  GROUP BY p.country
)
SELECT
  s.country,
  s.skill,
  COUNT(*)                                                           AS n_postings,
  MAX(c.n_country_postings)                                          AS n_country_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / MAX(c.n_country_postings), 2) AS pct_of_country_postings
FROM ai_job_market.job_skills s
JOIN country_totals c ON s.country = c.country
WHERE s.skill_category = 'ai_technology' AND s.skill <> 'Artificial Intelligence'
GROUP BY s.country, s.skill
ORDER BY s.country, n_postings DESC;

-- @id: Q25
-- @module: 7 AI technology trends
-- @title: AI technologies by target role
-- @objective: Show which AI technologies each target role asks for, as a share of the role's postings.
-- @question: Which technologies matter for which AI/data role?
-- @level: advanced
-- @viz: heatmap
WITH role_totals AS (
  SELECT role_category, COUNT(*) AS n_role_postings
  FROM ai_job_market.job_postings
  WHERE has_description AND role_category NOT IN ('Non-AI', 'Other AI/Data')
  GROUP BY role_category
)
SELECT
  s.role_category,
  s.skill,
  COUNT(*)                                                           AS n_postings,
  MAX(t.n_role_postings)                                             AS n_role_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / MAX(t.n_role_postings), 1)  AS pct_of_role_postings
FROM ai_job_market.job_skills s
JOIN role_totals t ON s.role_category = t.role_category
WHERE s.skill_category = 'ai_technology' AND s.skill <> 'Artificial Intelligence'
GROUP BY s.role_category, s.skill
ORDER BY s.role_category, n_postings DESC;
