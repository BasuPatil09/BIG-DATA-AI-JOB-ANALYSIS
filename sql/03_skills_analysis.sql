-- @id: Q06
-- @module: 3 Technical skills
-- @title: Top 15 technical skills
-- @objective: Rank skills by the number of postings that mention them (each skill counted once per posting).
-- @question: Which technical skills do employers ask for most?
-- @level: intermediate
-- @viz: bar
SELECT
  s.skill,
  s.skill_category,
  COUNT(*)                                                         AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / t.n_with_description, 2)  AS pct_of_postings_with_description
FROM ai_job_market.job_skills s
CROSS JOIN (
  SELECT COUNT(*) AS n_with_description FROM ai_job_market.job_postings WHERE has_description
) t
WHERE s.skill <> 'Artificial Intelligence'
GROUP BY s.skill, s.skill_category, t.n_with_description
ORDER BY n_postings DESC
LIMIT 15;

-- @id: Q07
-- @module: 3 Technical skills
-- @title: Top 5 skills for each target role
-- @objective: Rank skills inside each role with ROW_NUMBER over a partition, joined to role totals.
-- @question: Which skills define each AI/data role?
-- @level: advanced
-- @viz: heatmap
WITH counts AS (
  SELECT role_category, skill, COUNT(*) AS n_postings
  FROM ai_job_market.job_skills
  WHERE role_category NOT IN ('Non-AI', 'Other AI/Data') AND skill <> 'Artificial Intelligence'
  GROUP BY role_category, skill
),
role_totals AS (
  SELECT role_category, COUNT(*) AS n_role_postings
  FROM ai_job_market.job_postings
  WHERE has_description AND role_category NOT IN ('Non-AI', 'Other AI/Data')
  GROUP BY role_category
),
ranked AS (
  SELECT role_category, skill, n_postings,
         ROW_NUMBER() OVER (PARTITION BY role_category ORDER BY n_postings DESC, skill) AS skill_rank
  FROM counts
)
SELECT
  r.role_category,
  r.skill_rank,
  r.skill,
  r.n_postings,
  t.n_role_postings,
  ROUND(CAST(100 AS DOUBLE) * r.n_postings / t.n_role_postings, 1) AS pct_of_role_postings
FROM ranked r
JOIN role_totals t ON r.role_category = t.role_category
WHERE r.skill_rank <= 5
ORDER BY r.role_category, r.skill_rank;

-- @id: Q08
-- @module: 3 Technical skills
-- @title: Top 20 skill combinations
-- @objective: Find skills that appear together in the same posting with a self-join of the skill table.
-- @question: Which pairs of skills are most often required together?
-- @level: advanced
-- @viz: bar
SELECT
  a.skill   AS skill_1,
  b.skill   AS skill_2,
  COUNT(*)  AS n_postings
FROM ai_job_market.job_skills a
JOIN ai_job_market.job_skills b
  ON a.job_key = b.job_key AND a.skill < b.skill
WHERE a.skill <> 'Artificial Intelligence' AND b.skill <> 'Artificial Intelligence'
GROUP BY a.skill, b.skill
ORDER BY n_postings DESC, skill_1, skill_2
LIMIT 20;
