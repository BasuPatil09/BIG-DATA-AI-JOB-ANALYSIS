-- @id: Q03
-- @module: 2 Job role analysis
-- @title: Demand for the nine target roles
-- @objective: Rank the target roles by number of postings and show each role's share.
-- @question: Which AI/data roles are most demanded, and how large is each role relative to the others?
-- @level: intermediate
-- @viz: bar
WITH roles AS (
  SELECT role_category, COUNT(*) AS n_postings
  FROM ai_job_market.job_postings
  WHERE role_category NOT IN ('Non-AI', 'Other AI/Data')
  GROUP BY role_category
)
SELECT
  role_category,
  n_postings,
  ROUND(CAST(100 AS DOUBLE) * n_postings / SUM(n_postings) OVER (), 2) AS pct_of_target_roles,
  RANK() OVER (ORDER BY n_postings DESC)                              AS demand_rank
FROM roles
ORDER BY n_postings DESC;

-- @id: Q04
-- @module: 2 Job role analysis
-- @title: Experience mix of each target role
-- @objective: Cross target roles with experience levels using conditional aggregation.
-- @question: Are AI/data roles mostly senior hires or open to entry and junior candidates?
-- @level: intermediate
-- @viz: stacked_bar
SELECT
  role_category,
  COUNT(*)                                                                   AS total_postings,
  SUM(CASE WHEN experience_level = 'Entry'       THEN 1 ELSE 0 END)          AS entry,
  SUM(CASE WHEN experience_level = 'Junior'      THEN 1 ELSE 0 END)          AS junior,
  SUM(CASE WHEN experience_level = 'Mid'         THEN 1 ELSE 0 END)          AS mid,
  SUM(CASE WHEN experience_level = 'Senior'      THEN 1 ELSE 0 END)          AS senior,
  SUM(CASE WHEN experience_level = 'Executive'   THEN 1 ELSE 0 END)          AS executive,
  SUM(CASE WHEN experience_level = 'Unspecified' THEN 1 ELSE 0 END)          AS unspecified,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN experience_level IN ('Senior', 'Executive') THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_senior_or_executive
FROM ai_job_market.job_postings
WHERE role_category NOT IN ('Non-AI', 'Other AI/Data')
GROUP BY role_category
ORDER BY total_postings DESC;

-- @id: Q05
-- @module: 2 Job role analysis
-- @title: Role share of monthly postings (last 12 months)
-- @objective: Track each target role as a SHARE of that month's postings, using a window over the monthly total.
-- @question: Is the share of any AI/data role rising or falling month by month?
-- @level: advanced
-- @viz: line
-- Read with care: a snapshot only contains postings that are still open, and the newest month is partial, so use
-- shares (not counts) and treat the series as indicative.
WITH monthly AS (
  SELECT
    posted_month,
    role_category,
    COUNT(*)                                          AS n_postings,
    SUM(COUNT(*)) OVER (PARTITION BY posted_month)    AS month_total
  FROM ai_job_market.job_postings
  WHERE posted_valid AND posted_month >= add_months(trunc(snapshot_date, 'MM'), -11)
  GROUP BY posted_month, role_category
)
SELECT
  posted_month,
  role_category,
  n_postings,
  month_total,
  ROUND(CAST(100 AS DOUBLE) * n_postings / month_total, 3) AS pct_of_month_postings
FROM monthly
WHERE role_category NOT IN ('Non-AI', 'Other AI/Data')
ORDER BY posted_month, n_postings DESC;
