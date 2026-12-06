-- @id: Q26
-- @module: 8 Company hiring analysis
-- @title: Top 20 companies by AI postings, with cumulative share
-- @objective: Rank companies by AI postings and accumulate their share with a running-total window.
-- @question: Who hires for AI, and how concentrated is AI hiring among the largest employers?
-- @level: advanced
-- @viz: pareto
WITH comp AS (
  SELECT
    company_id,
    MAX(company_name)                                                                          AS company_name,
    COUNT(*)                                                                                   AS n_postings,
    SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END)                                                 AS n_ai_postings,
    ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN is_remote THEN 1 ELSE 0 END) / COUNT(*), 1)       AS pct_remote,
    COUNT(DISTINCT country)                                                                    AS n_countries
  FROM ai_job_market.job_postings
  GROUP BY company_id
),
ranked AS (
  SELECT
    comp.*,
    RANK() OVER (ORDER BY n_ai_postings DESC)                                                  AS ai_rank,
    SUM(n_ai_postings) OVER (ORDER BY n_ai_postings DESC, company_id
                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)                 AS cum_ai_postings,
    SUM(n_ai_postings) OVER ()                                                                 AS total_ai_postings
  FROM comp
)
SELECT
  ai_rank,
  company_id,
  company_name,
  n_postings,
  n_ai_postings,
  ROUND(CAST(100 AS DOUBLE) * cum_ai_postings / total_ai_postings, 2) AS cum_pct_of_all_ai_postings,
  pct_remote,
  n_countries
FROM ranked
WHERE ai_rank <= 20
ORDER BY ai_rank, company_id;

-- @id: Q27
-- @module: 8 Company hiring analysis
-- @title: Role mix of the ten biggest AI employers
-- @objective: Break the AI postings of the top ten AI-hiring companies down by role category.
-- @question: What kind of AI roles do the biggest AI employers hire for?
-- @level: advanced
-- @viz: stacked_bar
WITH top_c AS (
  SELECT company_id
  FROM ai_job_market.job_postings
  WHERE is_ai_job
  GROUP BY company_id
  ORDER BY COUNT(*) DESC, company_id
  LIMIT 10
)
SELECT
  p.company_id,
  MAX(p.company_name)                                                                           AS company_name,
  p.role_category,
  COUNT(*)                                                                                      AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY p.company_id), 1)      AS pct_of_company_ai_postings
FROM ai_job_market.job_postings p
JOIN top_c t ON p.company_id = t.company_id
WHERE p.is_ai_job
GROUP BY p.company_id, p.role_category
ORDER BY p.company_id, n_postings DESC;

-- @id: Q28
-- @module: 8 Company hiring analysis
-- @title: Salaries at companies with enough salary data
-- @objective: Compare advertised salaries across companies that have a sufficient number of valid salaries.
-- @question: Which companies advertise the highest pay, among those with enough data to say?
-- @level: intermediate
-- @viz: bar
SELECT
  company_id,
  MAX(company_name)                                       AS company_name,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY company_id
HAVING COUNT(*) >= 20
ORDER BY median_salary_usd DESC
LIMIT 15;
