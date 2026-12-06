-- @id: Q20
-- @module: 6 Experience level analysis
-- @title: Experience-level distribution and its basis
-- @objective: Count postings per experience level and show whether the level came from the title or the description.
-- @question: How much demand exists at each level, and how reliable is the classification?
-- @level: intermediate
-- @viz: bar
SELECT
  experience_level,
  experience_source,
  COUNT(*)                                                           AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (), 2)   AS pct_of_postings
FROM ai_job_market.job_postings
GROUP BY experience_level, experience_source
ORDER BY
  CASE experience_level WHEN 'Entry' THEN 1 WHEN 'Junior' THEN 2 WHEN 'Mid' THEN 3 WHEN 'Senior' THEN 4
                        WHEN 'Executive' THEN 5 ELSE 6 END,
  experience_source;

-- @id: Q21
-- @module: 6 Experience level analysis
-- @title: Top 5 skills at each experience level
-- @objective: Rank skills within each experience level and express them as a share of that level's postings.
-- @question: How does the required skill set change from entry to executive level?
-- @level: advanced
-- @viz: heatmap
WITH level_totals AS (
  SELECT experience_level, COUNT(*) AS n_level_postings
  FROM ai_job_market.job_postings
  WHERE has_description AND experience_level <> 'Unspecified'
  GROUP BY experience_level
),
counts AS (
  SELECT experience_level, skill, COUNT(*) AS n_postings
  FROM ai_job_market.job_skills
  WHERE experience_level <> 'Unspecified' AND skill <> 'Artificial Intelligence'
  GROUP BY experience_level, skill
),
ranked AS (
  SELECT experience_level, skill, n_postings,
         ROW_NUMBER() OVER (PARTITION BY experience_level ORDER BY n_postings DESC, skill) AS skill_rank
  FROM counts
)
SELECT
  r.experience_level,
  r.skill_rank,
  r.skill,
  r.n_postings,
  t.n_level_postings,
  ROUND(CAST(100 AS DOUBLE) * r.n_postings / t.n_level_postings, 1) AS pct_of_level_postings
FROM ranked r
JOIN level_totals t ON r.experience_level = t.experience_level
WHERE r.skill_rank <= 5
ORDER BY CASE r.experience_level WHEN 'Entry' THEN 1 WHEN 'Junior' THEN 2 WHEN 'Mid' THEN 3 WHEN 'Senior' THEN 4 ELSE 5 END,
         r.skill_rank;
