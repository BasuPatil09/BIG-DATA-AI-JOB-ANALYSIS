
USE ai_job_market;

DROP VIEW IF EXISTS v_market_overview;
CREATE VIEW v_market_overview AS
SELECT
  COUNT(*)                                          AS total_postings,
  COUNT(DISTINCT company_id)                        AS unique_companies,
  COUNT(DISTINCT title_normalized)                  AS unique_job_titles,
  COUNT(DISTINCT country)                           AS countries,
  SUM(CASE WHEN is_remote = true THEN 1 ELSE 0 END) AS remote_postings,
  COUNT(DISTINCT employment_type_std)               AS employment_types,
  SUM(CASE WHEN is_ai_job = true THEN 1 ELSE 0 END) AS ai_postings
FROM job_postings;

DROP VIEW IF EXISTS v_role_demand;
CREATE VIEW v_role_demand AS
SELECT
  role_category,
  COUNT(*)                                                           AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (), 2)   AS pct_of_postings
FROM job_postings
GROUP BY role_category;

DROP VIEW IF EXISTS v_skill_demand;
CREATE VIEW v_skill_demand AS
SELECT
  skill,
  skill_category,
  COUNT(*) AS n_postings
FROM job_skills
GROUP BY skill, skill_category;

DROP VIEW IF EXISTS v_company_hiring;
CREATE VIEW v_company_hiring AS
SELECT
  company_id,
  MAX(company_name)                                                               AS company_name,
  COUNT(*)                                                                        AS n_postings,
  SUM(CASE WHEN is_ai_job = true THEN 1 ELSE 0 END)                               AS n_ai_postings,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN is_remote = true THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_remote,
  COUNT(DISTINCT country)                                                         AS n_countries
FROM job_postings
GROUP BY company_id;

DROP VIEW IF EXISTS v_location_analytics;
CREATE VIEW v_location_analytics AS
SELECT
  country,
  COUNT(*)                                                                        AS n_postings,
  COUNT(DISTINCT city)                                                            AS n_cities,
  SUM(CASE WHEN is_ai_job = true THEN 1 ELSE 0 END)                               AS n_ai_postings,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN is_remote = true THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_remote,
  SUM(CASE WHEN salary_is_valid = true THEN 1 ELSE 0 END)                         AS n_valid_salaries,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)                           AS median_salary_usd
FROM job_postings
WHERE country IS NOT NULL
GROUP BY country;

DROP VIEW IF EXISTS v_salary_analytics;
CREATE VIEW v_salary_analytics AS
SELECT
  role_category,
  experience_level,
  COUNT(*)                                          AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0) AS median_salary_usd,
  ROUND(MIN(salary_usd_year_mid), 0)                AS min_salary_usd,
  ROUND(MAX(salary_usd_year_mid), 0)                AS max_salary_usd
FROM job_postings
WHERE salary_is_valid = true
GROUP BY role_category, experience_level;
