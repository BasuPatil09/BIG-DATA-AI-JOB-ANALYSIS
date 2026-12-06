-- @id: Q09
-- @module: 4 Salary analysis
-- @title: Salary distribution (25K USD bins)
-- @objective: Build a histogram of annual USD salaries; everything above 500K is collected in the last bin.
-- @question: How are advertised salaries distributed?
-- @level: basic
-- @viz: histogram
SELECT
  LEAST(CAST(FLOOR(salary_usd_year_mid / 25000) * 25000 AS BIGINT), 500000) AS salary_bin_start_usd,
  COUNT(*)                                                                  AS n_postings
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY LEAST(CAST(FLOOR(salary_usd_year_mid / 25000) * 25000 AS BIGINT), 500000)
ORDER BY salary_bin_start_usd;

-- @id: Q10
-- @module: 4 Salary analysis
-- @title: Salary summary and data coverage
-- @objective: Report how many postings carry usable salary data and the key statistics of those salaries.
-- @question: How much salary data is there, and what are the average, median, quartiles, minimum and maximum?
-- @level: intermediate
-- @viz: kpi
SELECT
  COUNT(*)                                                                       AS postings,
  SUM(CASE WHEN salary_status <> 'no_salary' THEN 1 ELSE 0 END)                  AS postings_with_salary_data,
  SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END)                               AS valid_salary_postings,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_of_all_postings,
  ROUND(AVG(salary_usd_year_mid), 0)                                             AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.25), 0)                         AS p25_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)                          AS median_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.75), 0)                         AS p75_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.95), 0)                         AS p95_salary_usd,
  ROUND(MIN(salary_usd_year_mid), 0)                                             AS min_salary_usd,
  ROUND(MAX(salary_usd_year_mid), 0)                                             AS max_salary_usd
FROM ai_job_market.job_postings;

-- @id: Q11
-- @module: 4 Salary analysis
-- @title: Salary by role category
-- @objective: Compare salary levels across role categories, hiding groups below the minimum sample size.
-- @question: Which roles pay the most, and how many salaries support each figure?
-- @level: intermediate
-- @viz: bar
SELECT
  role_category,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.25), 0)  AS p25_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.75), 0)  AS p75_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY role_category
HAVING COUNT(*) >= 30
ORDER BY median_salary_usd DESC;

-- @id: Q12
-- @module: 4 Salary analysis
-- @title: Salary by experience level, AI versus other jobs
-- @objective: Compare salaries by experience level for AI jobs and all other jobs side by side.
-- @question: How much does experience raise pay, and is there an AI premium at each level?
-- @level: intermediate
-- @viz: grouped_bar
SELECT
  experience_level,
  CASE WHEN is_ai_job THEN 'AI job' ELSE 'Other job' END AS job_type,
  COUNT(*)                                               AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                     AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)  AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY experience_level, CASE WHEN is_ai_job THEN 'AI job' ELSE 'Other job' END
HAVING COUNT(*) >= 30
ORDER BY
  CASE experience_level WHEN 'Entry' THEN 1 WHEN 'Junior' THEN 2 WHEN 'Mid' THEN 3 WHEN 'Senior' THEN 4
                        WHEN 'Executive' THEN 5 ELSE 6 END,
  job_type;

-- @id: Q13
-- @module: 4 Salary analysis
-- @title: Salary by country
-- @objective: Compare salaries across countries that have enough valid salary data.
-- @question: How do salaries differ by country (in USD), and how reliable is each figure?
-- @level: intermediate
-- @viz: bar
SELECT
  country,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid AND country IS NOT NULL
GROUP BY country
HAVING COUNT(*) >= 100
ORDER BY n_valid_salaries DESC
LIMIT 20;

-- @id: Q14
-- @module: 4 Salary analysis
-- @title: Salary by employment type
-- @objective: Compare salary levels across employment types with enough data.
-- @question: Do full-time, contract and part-time roles advertise different annual pay?
-- @level: intermediate
-- @viz: bar
SELECT
  employment_type_std,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY employment_type_std
HAVING COUNT(*) >= 30
ORDER BY n_valid_salaries DESC;
