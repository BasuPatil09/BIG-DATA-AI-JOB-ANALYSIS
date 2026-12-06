-- @id: Q01
-- @module: 1 Job market overview
-- @title: Market size KPIs
-- @objective: Measure the size and composition of the postings snapshot.
-- @question: How many postings, companies, job titles, countries and AI-related jobs does the snapshot contain?
-- @level: basic
-- @viz: kpi
SELECT
  COUNT(*)                                                   AS total_postings,
  COUNT(DISTINCT company_id)                                 AS unique_companies,
  COUNT(DISTINCT title_normalized)                           AS unique_job_titles,
  COUNT(DISTINCT country)                                    AS countries,
  SUM(CASE WHEN is_remote THEN 1 ELSE 0 END)                 AS remote_postings,
  COUNT(DISTINCT employment_type_std)                        AS employment_types,
  SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END)                 AS ai_postings,
  SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END)           AS postings_with_valid_salary
FROM ai_job_market.job_postings;

-- @id: Q02
-- @module: 1 Job market overview
-- @title: Data completeness by ATS source
-- @objective: Show how complete each ATS source is, so later results can be read with the right caution.
-- @question: For each source, what share of postings has a description, a valid posting date, a resolved country and a valid salary?
-- @level: intermediate
-- @viz: table
SELECT
  source,
  COUNT(*)                                                                                       AS postings,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN has_description THEN 1 ELSE 0 END) / COUNT(*), 1)     AS pct_with_description,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN posted_valid THEN 1 ELSE 0 END) / COUNT(*), 1)        AS pct_valid_posted_date,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN country IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_country_resolved,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END) / COUNT(*), 1)    AS pct_valid_salary,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END) / COUNT(*), 1)          AS pct_ai_jobs
FROM ai_job_market.job_postings
GROUP BY source
ORDER BY postings DESC;
