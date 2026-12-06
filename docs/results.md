# AI Job Market Intelligence

**Large-scale job-market analytics with Apache Hadoop (HDFS), Apache Spark SQL and Apache Hive**

- **Snapshot:** 2026-11-24, one daily snapshot of the open-apply-jobs dataset
- **Data source:** Hugging Face `edwarddgao/open-apply-jobs`, public ATS job postings (MIT-licensed packaging; the job texts remain the employers' copyright)
- **Engines:** HDFS 3.3.6, Spark 3.5.9 (Spark SQL), Hive 4.0.1, Python 3.12
- **How to read this notebook:** every number and chart is computed from the 28 Spark SQL query results in `reports/query_results/`. The one exception is the raw-snapshot missing-value chart in section B, whose percentages were measured once in Phase 1. Change the data and the findings text updates with it.

**Sections:** A Introduction · B Data overview · C KPIs · D Visualizations · E Analytical findings · F Final summary

## A. Project introduction

### Objective

Build a batch big-data analytics system that turns AI and technology job postings into insight about hiring trends, technical skills, salaries, geographic demand, experience levels and company hiring patterns.

It is a **Big Data Analytics** project: storage in HDFS, distributed processing in Spark, a warehouse catalog in Hive and the analysis itself in **Spark SQL**. Machine-learning models are deliberately out of scope.

### Technology stack

- **Storage:** Apache Hadoop HDFS holds the raw, processed and warehouse data (`/ai-job-analytics/...`).
- **Processing:** Apache Spark / PySpark cleans, deduplicates and enriches the data (skills, locations, roles, salaries) and writes Parquet.
- **Analytics:** Spark SQL runs the 28 analytical queries (CTEs, window functions, joins, ranking).
- **Warehouse:** Apache Hive provides the database `ai_job_market` with external Parquet tables and analytical views.
- **Presentation:** Python, Pandas, Matplotlib, Seaborn and Jupyter. Pandas only receives small query results for charting.

### Architecture

1. The Hugging Face dataset is stored in HDFS `/raw`.
2. Spark cleans, deduplicates and enriches it, and writes Parquet to HDFS `/processed`.
3. The Hive tables and views and the Spark SQL catalog both sit on the same Parquet files.
4. 28 Spark SQL queries produce CSV results, and this notebook turns them into charts and findings.

### Dataset

The data are public postings collected from company career pages on applicant-tracking systems (ATS). Five ATS feeds with job descriptions were used:

- **Greenhouse:** 157,589 raw postings. Descriptions and dates; no structured salary.
- **Ashby:** 65,024 raw postings. Descriptions, dates and salary ranges (pay period not given).
- **Lever:** 43,454 raw postings. Descriptions, dates and salary ranges with pay period.
- **Rippling:** 23,586 raw postings. Titles and locations only (no descriptions, no posting dates).
- **Gem:** 5,451 raw postings. Descriptions and dates; no structured salary.

**Fields:** job title, company token, description (HTML), employment type, department, locations (list), remote flag, posting and update timestamps, salary range, currency and period. Country, experience level, skills and role category are **derived** by the Spark pipeline; they are not in the source. The exact dataset revision is recorded in `data/raw/_manifest.json` for reproducibility.

## B. Data overview

What went into the analysis and how complete it is. The numbers come from the Phase 3 quality report (the Spark pipeline) and from Q02, a Spark SQL completeness query.


<style type="text/css">
#T_fde24 th.col_heading.col1 {
  text-align: right;
}
#T_fde24_row0_col0, #T_fde24_row1_col0, #T_fde24_row2_col0 {
  text-align: left;
}
#T_fde24_row0_col1, #T_fde24_row1_col1, #T_fde24_row2_col1 {
  text-align: right;
}
</style>
<table id="T_fde24">
  <thead>
    <tr>
      <th id="T_fde24_level0_col0" class="col_heading level0 col0" >step</th>
      <th id="T_fde24_level0_col1" class="col_heading level0 col1" >rows</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td id="T_fde24_row0_col0" class="data row0 col0" >Raw postings in HDFS</td>
      <td id="T_fde24_row0_col1" class="data row0 col1" >295,104</td>
    </tr>
    <tr>
      <td id="T_fde24_row1_col0" class="data row1 col0" >Exact duplicates removed (same ATS + id)</td>
      <td id="T_fde24_row1_col1" class="data row1 col1" >-7,525</td>
    </tr>
    <tr>
      <td id="T_fde24_row2_col0" class="data row2 col0" >Postings analysed</td>
      <td id="T_fde24_row2_col1" class="data row2 col1" >287,579</td>
    </tr>
  </tbody>
</table>




    
![png](results_files/results_4_1.png)
    



    
![png](results_files/results_5_0.png)
    



**Reading it.** Salary fields are missing for most postings (the structured salary exists only in two of the five ATS feeds) and
`employment_type` is missing for about six in ten. The 8.0% gap in `description_html` and `posted_at` is one source: Rippling provides neither.



<div class="qcard">
  <div class="q-title">Q02 &middot; Data completeness by ATS source</div>
  <div class="q-meta">Module 1 &middot; Job market overview &middot; intermediate &middot; 5 rows &middot; 1.4 s</div>
  <p><i>Objective:</i> Show how complete each ATS source is, so later results can be read with the right caution.</p>
  <p><i>Business question:</i> For each source, what share of postings has a description, a valid posting date, a resolved country and a valid salary?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  source,
  COUNT(*)                                                                                       AS postings,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN has_description THEN 1 ELSE 0 END) / COUNT(*), 1)     AS pct_with_description,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN posted_valid THEN 1 ELSE 0 END) / COUNT(*), 1)        AS pct_valid_posted_date,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN country IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_country_resolved,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END) / COUNT(*), 1)    AS pct_valid_salary,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END) / COUNT(*), 1)          AS pct_ai_jobs
FROM ai_job_market.job_postings
GROUP BY source
ORDER BY postings DESC</pre></details></div>



<style type="text/css">
#T_65691 th.col_heading.col1 {
  text-align: right;
}
#T_65691 th.col_heading.col2 {
  text-align: right;
}
#T_65691 th.col_heading.col3 {
  text-align: right;
}
#T_65691 th.col_heading.col4 {
  text-align: right;
}
#T_65691 th.col_heading.col5 {
  text-align: right;
}
#T_65691 th.col_heading.col6 {
  text-align: right;
}
#T_65691_row0_col0, #T_65691_row1_col0, #T_65691_row2_col0, #T_65691_row3_col0, #T_65691_row4_col0 {
  text-align: left;
}
#T_65691_row0_col1, #T_65691_row0_col2, #T_65691_row0_col3, #T_65691_row0_col4, #T_65691_row0_col5, #T_65691_row0_col6, #T_65691_row1_col1, #T_65691_row1_col2, #T_65691_row1_col3, #T_65691_row1_col4, #T_65691_row1_col5, #T_65691_row1_col6, #T_65691_row2_col1, #T_65691_row2_col2, #T_65691_row2_col3, #T_65691_row2_col4, #T_65691_row2_col5, #T_65691_row2_col6, #T_65691_row3_col1, #T_65691_row3_col2, #T_65691_row3_col3, #T_65691_row3_col4, #T_65691_row3_col5, #T_65691_row3_col6, #T_65691_row4_col1, #T_65691_row4_col2, #T_65691_row4_col3, #T_65691_row4_col4, #T_65691_row4_col5, #T_65691_row4_col6 {
  text-align: right;
}
</style>
<table id="T_65691">
  <thead>
    <tr>
      <th id="T_65691_level0_col0" class="col_heading level0 col0" >source</th>
      <th id="T_65691_level0_col1" class="col_heading level0 col1" >postings</th>
      <th id="T_65691_level0_col2" class="col_heading level0 col2" >pct_with_description</th>
      <th id="T_65691_level0_col3" class="col_heading level0 col3" >pct_valid_posted_date</th>
      <th id="T_65691_level0_col4" class="col_heading level0 col4" >pct_country_resolved</th>
      <th id="T_65691_level0_col5" class="col_heading level0 col5" >pct_valid_salary</th>
      <th id="T_65691_level0_col6" class="col_heading level0 col6" >pct_ai_jobs</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td id="T_65691_row0_col0" class="data row0 col0" >greenhouse</td>
      <td id="T_65691_row0_col1" class="data row0 col1" >157,589</td>
      <td id="T_65691_row0_col2" class="data row0 col2" >99.9</td>
      <td id="T_65691_row0_col3" class="data row0 col3" >99.9</td>
      <td id="T_65691_row0_col4" class="data row0 col4" >89.4</td>
      <td id="T_65691_row0_col5" class="data row0 col5" >0.0</td>
      <td id="T_65691_row0_col6" class="data row0 col6" >4.9</td>
    </tr>
    <tr>
      <td id="T_65691_row1_col0" class="data row1 col0" >ashby</td>
      <td id="T_65691_row1_col1" class="data row1 col1" >65,024</td>
      <td id="T_65691_row1_col2" class="data row1 col2" >99.9</td>
      <td id="T_65691_row1_col3" class="data row1 col3" >100.0</td>
      <td id="T_65691_row1_col4" class="data row1 col4" >88.7</td>
      <td id="T_65691_row1_col5" class="data row1 col5" >35.8</td>
      <td id="T_65691_row1_col6" class="data row1 col6" >9.4</td>
    </tr>
    <tr>
      <td id="T_65691_row2_col0" class="data row2 col0" >lever</td>
      <td id="T_65691_row2_col1" class="data row2 col1" >43,454</td>
      <td id="T_65691_row2_col2" class="data row2 col2" >98.1</td>
      <td id="T_65691_row2_col3" class="data row2 col3" >98.4</td>
      <td id="T_65691_row2_col4" class="data row2 col4" >92.4</td>
      <td id="T_65691_row2_col5" class="data row2 col5" >36.3</td>
      <td id="T_65691_row2_col6" class="data row2 col6" >4.0</td>
    </tr>
    <tr>
      <td id="T_65691_row3_col0" class="data row3 col0" >rippling</td>
      <td id="T_65691_row3_col1" class="data row3 col1" >16,061</td>
      <td id="T_65691_row3_col2" class="data row3 col2" >0.0</td>
      <td id="T_65691_row3_col3" class="data row3 col3" >0.0</td>
      <td id="T_65691_row3_col4" class="data row3 col4" >96.3</td>
      <td id="T_65691_row3_col5" class="data row3 col5" >0.0</td>
      <td id="T_65691_row3_col6" class="data row3 col6" >1.9</td>
    </tr>
    <tr>
      <td id="T_65691_row4_col0" class="data row4 col0" >gem</td>
      <td id="T_65691_row4_col1" class="data row4 col1" >5,451</td>
      <td id="T_65691_row4_col2" class="data row4 col2" >92.1</td>
      <td id="T_65691_row4_col3" class="data row4 col3" >100.0</td>
      <td id="T_65691_row4_col4" class="data row4 col4" >98.2</td>
      <td id="T_65691_row4_col5" class="data row4 col5" >0.0</td>
      <td id="T_65691_row4_col6" class="data row4 col6" >9.1</td>
    </tr>
  </tbody>
</table>




    
![png](results_files/results_6_2.png)
    



**Duplicate analysis.** 7,525 postings were exact duplicates of another posting from the same ATS (same `id`) and were removed;
    all other sources had none. **Data-quality summary:** the pipeline resolved a country for **93.2%** of postings that
    have location text, parsed **270,695** posting dates as valid, and found **39,098** usable salaries
    (the rest are missing, ambiguous, out of range or in unsupported currencies; the `salary_status` column records why).


## C. Key performance indicators

The headline numbers, calculated from Q01 (overview), Q03 (roles), Q06 (skills) and Q10 (salary).


<div class="qcard">
  <div class="q-title">Q01 &middot; Market size KPIs</div>
  <div class="q-meta">Module 1 &middot; Job market overview &middot; basic &middot; 1 rows &middot; 15.3 s</div>
  <p><i>Objective:</i> Measure the size and composition of the postings snapshot.</p>
  <p><i>Business question:</i> How many postings, companies, job titles, countries and AI-related jobs does the snapshot contain?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  COUNT(*)                                                   AS total_postings,
  COUNT(DISTINCT company_id)                                 AS unique_companies,
  COUNT(DISTINCT title_normalized)                           AS unique_job_titles,
  COUNT(DISTINCT country)                                    AS countries,
  SUM(CASE WHEN is_remote THEN 1 ELSE 0 END)                 AS remote_postings,
  COUNT(DISTINCT employment_type_std)                        AS employment_types,
  SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END)                 AS ai_postings,
  SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END)           AS postings_with_valid_salary
FROM ai_job_market.job_postings</pre></details></div>



<div class="kpis"><div class="kpi"><div class="k-label">Total postings</div><div class="k-value">287,579</div><div class="k-note">analysed after deduplication</div></div><div class="kpi"><div class="k-label">AI-related postings</div><div class="k-value">16,359</div><div class="k-note">5.7% of all postings</div></div><div class="kpi"><div class="k-label">Unique companies</div><div class="k-value">12,020</div><div class="k-note">ATS company boards</div></div><div class="kpi"><div class="k-label">Unique job titles</div><div class="k-value">141,320</div><div class="k-note">normalized title strings</div></div><div class="kpi"><div class="k-label">Countries covered</div><div class="k-value">157</div><div class="k-note">primary location resolved</div></div><div class="kpi"><div class="k-label">Remote postings</div><div class="k-value">61,466</div><div class="k-note">21.4% of all postings</div></div><div class="kpi"><div class="k-label">Most demanded role</div><div class="k-value">AI Engineer</div><div class="k-note">4,907 postings (43.3% of target roles)</div></div><div class="kpi"><div class="k-label">Most demanded skill</div><div class="k-value">Python</div><div class="k-note">in 12.8% of postings with a description</div></div><div class="kpi"><div class="k-label">Median salary (valid records)</div><div class="k-value">$145,000</div><div class="k-note">annual USD; n = 39,098 (13.6% of postings)</div></div></div>


## D. Analytical visualizations

Each block shows a query card (objective, business question and collapsible Spark SQL) and the chart. The full result tables are in `reports/query_results/`, and the charts are also saved as PNG files in `visualizations/`.

### D1. Job roles (Module 2)

Demand for the nine target roles, their experience mix, and how each role's share of postings changes over the last 12 months (Q03 to Q05).


<div class="qcard">
  <div class="q-title">Q03 &middot; Demand for the nine target roles</div>
  <div class="q-meta">Module 2 &middot; Job role analysis &middot; intermediate &middot; 9 rows &middot; 1.3 s</div>
  <p><i>Objective:</i> Rank the target roles by number of postings and show each role&#x27;s share.</p>
  <p><i>Business question:</i> Which AI/data roles are most demanded, and how large is each role relative to the others?</p>
  <details><summary>Spark SQL</summary><pre>WITH roles AS (
  SELECT role_category, COUNT(*) AS n_postings
  FROM ai_job_market.job_postings
  WHERE role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;)
  GROUP BY role_category
)
SELECT
  role_category,
  n_postings,
  ROUND(CAST(100 AS DOUBLE) * n_postings / SUM(n_postings) OVER (), 2) AS pct_of_target_roles,
  RANK() OVER (ORDER BY n_postings DESC)                              AS demand_rank
FROM roles
ORDER BY n_postings DESC</pre></details></div>



    
![png](results_files/results_11_1.png)
    



<div class="qcard">
  <div class="q-title">Q04 &middot; Experience mix of each target role</div>
  <div class="q-meta">Module 2 &middot; Job role analysis &middot; intermediate &middot; 9 rows &middot; 0.7 s</div>
  <p><i>Objective:</i> Cross target roles with experience levels using conditional aggregation.</p>
  <p><i>Business question:</i> Are AI/data roles mostly senior hires or open to entry and junior candidates?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  role_category,
  COUNT(*)                                                                   AS total_postings,
  SUM(CASE WHEN experience_level = &#x27;Entry&#x27;       THEN 1 ELSE 0 END)          AS entry,
  SUM(CASE WHEN experience_level = &#x27;Junior&#x27;      THEN 1 ELSE 0 END)          AS junior,
  SUM(CASE WHEN experience_level = &#x27;Mid&#x27;         THEN 1 ELSE 0 END)          AS mid,
  SUM(CASE WHEN experience_level = &#x27;Senior&#x27;      THEN 1 ELSE 0 END)          AS senior,
  SUM(CASE WHEN experience_level = &#x27;Executive&#x27;   THEN 1 ELSE 0 END)          AS executive,
  SUM(CASE WHEN experience_level = &#x27;Unspecified&#x27; THEN 1 ELSE 0 END)          AS unspecified,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN experience_level IN (&#x27;Senior&#x27;, &#x27;Executive&#x27;) THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_senior_or_executive
FROM ai_job_market.job_postings
WHERE role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;)
GROUP BY role_category
ORDER BY total_postings DESC</pre></details></div>



    
![png](results_files/results_12_1.png)
    



<div class="qcard">
  <div class="q-title">Q05 &middot; Role share of monthly postings (last 12 months)</div>
  <div class="q-meta">Module 2 &middot; Job role analysis &middot; advanced &middot; 102 rows &middot; 0.7 s</div>
  <p><i>Objective:</i> Track each target role as a SHARE of that month&#x27;s postings, using a window over the monthly total.</p>
  <p><i>Business question:</i> Is the share of any AI/data role rising or falling month by month?</p>
  <details><summary>Spark SQL</summary><pre>-- Read with care: a snapshot only contains postings that are still open, and the newest month is partial, so use
-- shares (not counts) and treat the series as indicative.
WITH monthly AS (
  SELECT
    posted_month,
    role_category,
    COUNT(*)                                          AS n_postings,
    SUM(COUNT(*)) OVER (PARTITION BY posted_month)    AS month_total
  FROM ai_job_market.job_postings
  WHERE posted_valid AND posted_month &gt;= add_months(trunc(snapshot_date, &#x27;MM&#x27;), -11)
  GROUP BY posted_month, role_category
)
SELECT
  posted_month,
  role_category,
  n_postings,
  month_total,
  ROUND(CAST(100 AS DOUBLE) * n_postings / month_total, 3) AS pct_of_month_postings
FROM monthly
WHERE role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;)
ORDER BY posted_month, n_postings DESC</pre></details></div>



    
![png](results_files/results_13_1.png)
    



*Caution.* A snapshot only contains postings that are still **open**, so older months look smaller (survivorship) and
company coverage grew over time. Compare **shares** between months, never counts.


### D2. Technical skills (Module 3)

The most requested technical skills, the top skills for each role, and which skills appear together (Q06 to Q08).


<div class="qcard">
  <div class="q-title">Q06 &middot; Top 15 technical skills</div>
  <div class="q-meta">Module 3 &middot; Technical skills &middot; intermediate &middot; 15 rows &middot; 0.9 s</div>
  <p><i>Objective:</i> Rank skills by the number of postings that mention them (each skill counted once per posting).</p>
  <p><i>Business question:</i> Which technical skills do employers ask for most?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  s.skill,
  s.skill_category,
  COUNT(*)                                                         AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / t.n_with_description, 2)  AS pct_of_postings_with_description
FROM ai_job_market.job_skills s
CROSS JOIN (
  SELECT COUNT(*) AS n_with_description FROM ai_job_market.job_postings WHERE has_description
) t
WHERE s.skill &lt;&gt; &#x27;Artificial Intelligence&#x27;
GROUP BY s.skill, s.skill_category, t.n_with_description
ORDER BY n_postings DESC
LIMIT 15</pre></details></div>



    
![png](results_files/results_15_1.png)
    



<div class="qcard">
  <div class="q-title">Q07 &middot; Top 5 skills for each target role</div>
  <div class="q-meta">Module 3 &middot; Technical skills &middot; advanced &middot; 45 rows &middot; 0.9 s</div>
  <p><i>Objective:</i> Rank skills inside each role with ROW_NUMBER over a partition, joined to role totals.</p>
  <p><i>Business question:</i> Which skills define each AI/data role?</p>
  <details><summary>Spark SQL</summary><pre>WITH counts AS (
  SELECT role_category, skill, COUNT(*) AS n_postings
  FROM ai_job_market.job_skills
  WHERE role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;) AND skill &lt;&gt; &#x27;Artificial Intelligence&#x27;
  GROUP BY role_category, skill
),
role_totals AS (
  SELECT role_category, COUNT(*) AS n_role_postings
  FROM ai_job_market.job_postings
  WHERE has_description AND role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;)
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
WHERE r.skill_rank &lt;= 5
ORDER BY r.role_category, r.skill_rank</pre></details></div>



    
![png](results_files/results_16_1.png)
    



<div class="qcard">
  <div class="q-title">Q08 &middot; Top 20 skill combinations</div>
  <div class="q-meta">Module 3 &middot; Technical skills &middot; advanced &middot; 20 rows &middot; 0.9 s</div>
  <p><i>Objective:</i> Find skills that appear together in the same posting with a self-join of the skill table.</p>
  <p><i>Business question:</i> Which pairs of skills are most often required together?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  a.skill   AS skill_1,
  b.skill   AS skill_2,
  COUNT(*)  AS n_postings
FROM ai_job_market.job_skills a
JOIN ai_job_market.job_skills b
  ON a.job_key = b.job_key AND a.skill &lt; b.skill
WHERE a.skill &lt;&gt; &#x27;Artificial Intelligence&#x27; AND b.skill &lt;&gt; &#x27;Artificial Intelligence&#x27;
GROUP BY a.skill, b.skill
ORDER BY n_postings DESC, skill_1, skill_2
LIMIT 20</pre></details></div>



    
![png](results_files/results_17_1.png)
    


### D3. Salaries (Module 4)

Salary figures use **valid records only**: annual USD after pay-period normalisation, ECB currency conversion and plausibility checks (see Phase 3). Every chart shows its sample size. Queries Q09 to Q14.


<div class="qcard">
  <div class="q-title">Q09 &middot; Salary distribution (25K USD bins)</div>
  <div class="q-meta">Module 4 &middot; Salary analysis &middot; basic &middot; 21 rows &middot; 0.4 s</div>
  <p><i>Objective:</i> Build a histogram of annual USD salaries; everything above 500K is collected in the last bin.</p>
  <p><i>Business question:</i> How are advertised salaries distributed?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  LEAST(CAST(FLOOR(salary_usd_year_mid / 25000) * 25000 AS BIGINT), 500000) AS salary_bin_start_usd,
  COUNT(*)                                                                  AS n_postings
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY LEAST(CAST(FLOOR(salary_usd_year_mid / 25000) * 25000 AS BIGINT), 500000)
ORDER BY salary_bin_start_usd</pre></details></div>



    
![png](results_files/results_19_1.png)
    



<div class="qcard">
  <div class="q-title">Q10 &middot; Salary summary and data coverage</div>
  <div class="q-meta">Module 4 &middot; Salary analysis &middot; intermediate &middot; 1 rows &middot; 0.7 s</div>
  <p><i>Objective:</i> Report how many postings carry usable salary data and the key statistics of those salaries.</p>
  <p><i>Business question:</i> How much salary data is there, and what are the average, median, quartiles, minimum and maximum?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  COUNT(*)                                                                       AS postings,
  SUM(CASE WHEN salary_status &lt;&gt; &#x27;no_salary&#x27; THEN 1 ELSE 0 END)                  AS postings_with_salary_data,
  SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END)                               AS valid_salary_postings,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN salary_is_valid THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_of_all_postings,
  ROUND(AVG(salary_usd_year_mid), 0)                                             AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.25), 0)                         AS p25_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)                          AS median_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.75), 0)                         AS p75_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.95), 0)                         AS p95_salary_usd,
  ROUND(MIN(salary_usd_year_mid), 0)                                             AS min_salary_usd,
  ROUND(MAX(salary_usd_year_mid), 0)                                             AS max_salary_usd
FROM ai_job_market.job_postings</pre></details></div>



<style type="text/css">
</style>
<table id="T_34cb2">
  <thead>
    <tr>
      <th id="T_34cb2_level0_col0" class="col_heading level0 col0" >metric</th>
      <th id="T_34cb2_level0_col1" class="col_heading level0 col1" >value</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td id="T_34cb2_row0_col0" class="data row0 col0" >Postings</td>
      <td id="T_34cb2_row0_col1" class="data row0 col1" >287,579</td>
    </tr>
    <tr>
      <td id="T_34cb2_row1_col0" class="data row1 col0" >With any salary data</td>
      <td id="T_34cb2_row1_col1" class="data row1 col1" >40,263</td>
    </tr>
    <tr>
      <td id="T_34cb2_row2_col0" class="data row2 col0" >With a valid salary</td>
      <td id="T_34cb2_row2_col1" class="data row2 col1" >39,098</td>
    </tr>
    <tr>
      <td id="T_34cb2_row3_col0" class="data row3 col0" >Valid share of all postings</td>
      <td id="T_34cb2_row3_col1" class="data row3 col1" >13.6%</td>
    </tr>
    <tr>
      <td id="T_34cb2_row4_col0" class="data row4 col0" >Average</td>
      <td id="T_34cb2_row4_col1" class="data row4 col1" >$150,601</td>
    </tr>
    <tr>
      <td id="T_34cb2_row5_col0" class="data row5 col0" >25th percentile</td>
      <td id="T_34cb2_row5_col1" class="data row5 col1" >$80,000</td>
    </tr>
    <tr>
      <td id="T_34cb2_row6_col0" class="data row6 col0" >Median</td>
      <td id="T_34cb2_row6_col1" class="data row6 col1" >$145,000</td>
    </tr>
    <tr>
      <td id="T_34cb2_row7_col0" class="data row7 col0" >75th percentile</td>
      <td id="T_34cb2_row7_col1" class="data row7 col1" >$200,000</td>
    </tr>
    <tr>
      <td id="T_34cb2_row8_col0" class="data row8 col0" >95th percentile</td>
      <td id="T_34cb2_row8_col1" class="data row8 col1" >$300,000</td>
    </tr>
    <tr>
      <td id="T_34cb2_row9_col0" class="data row9 col0" >Minimum</td>
      <td id="T_34cb2_row9_col1" class="data row9 col1" >$5,200</td>
    </tr>
    <tr>
      <td id="T_34cb2_row10_col0" class="data row10 col0" >Maximum</td>
      <td id="T_34cb2_row10_col1" class="data row10 col1" >$1,920,000</td>
    </tr>
  </tbody>
</table>




<div class="qcard">
  <div class="q-title">Q11 &middot; Salary by role category</div>
  <div class="q-meta">Module 4 &middot; Salary analysis &middot; intermediate &middot; 9 rows &middot; 0.5 s</div>
  <p><i>Objective:</i> Compare salary levels across role categories, hiding groups below the minimum sample size.</p>
  <p><i>Business question:</i> Which roles pay the most, and how many salaries support each figure?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  role_category,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.25), 0)  AS p25_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.75), 0)  AS p75_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY role_category
HAVING COUNT(*) &gt;= 30
ORDER BY median_salary_usd DESC</pre></details></div>



    
![png](results_files/results_21_1.png)
    



<div class="qcard">
  <div class="q-title">Q12 &middot; Salary by experience level, AI versus other jobs</div>
  <div class="q-meta">Module 4 &middot; Salary analysis &middot; intermediate &middot; 11 rows &middot; 0.6 s</div>
  <p><i>Objective:</i> Compare salaries by experience level for AI jobs and all other jobs side by side.</p>
  <p><i>Business question:</i> How much does experience raise pay, and is there an AI premium at each level?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  experience_level,
  CASE WHEN is_ai_job THEN &#x27;AI job&#x27; ELSE &#x27;Other job&#x27; END AS job_type,
  COUNT(*)                                               AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                     AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)  AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY experience_level, CASE WHEN is_ai_job THEN &#x27;AI job&#x27; ELSE &#x27;Other job&#x27; END
HAVING COUNT(*) &gt;= 30
ORDER BY
  CASE experience_level WHEN &#x27;Entry&#x27; THEN 1 WHEN &#x27;Junior&#x27; THEN 2 WHEN &#x27;Mid&#x27; THEN 3 WHEN &#x27;Senior&#x27; THEN 4
                        WHEN &#x27;Executive&#x27; THEN 5 ELSE 6 END,
  job_type</pre></details></div>



    
![png](results_files/results_22_1.png)
    



<div class="qcard">
  <div class="q-title">Q13 &middot; Salary by country</div>
  <div class="q-meta">Module 4 &middot; Salary analysis &middot; intermediate &middot; 7 rows &middot; 0.5 s</div>
  <p><i>Objective:</i> Compare salaries across countries that have enough valid salary data.</p>
  <p><i>Business question:</i> How do salaries differ by country (in USD), and how reliable is each figure?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  country,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid AND country IS NOT NULL
GROUP BY country
HAVING COUNT(*) &gt;= 100
ORDER BY n_valid_salaries DESC
LIMIT 20</pre></details></div>



    
![png](results_files/results_23_1.png)
    



<div class="qcard">
  <div class="q-title">Q14 &middot; Salary by employment type</div>
  <div class="q-meta">Module 4 &middot; Salary analysis &middot; intermediate &middot; 6 rows &middot; 0.6 s</div>
  <p><i>Objective:</i> Compare salary levels across employment types with enough data.</p>
  <p><i>Business question:</i> Do full-time, contract and part-time roles advertise different annual pay?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  employment_type_std,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY employment_type_std
HAVING COUNT(*) &gt;= 30
ORDER BY n_valid_salaries DESC</pre></details></div>



    
![png](results_files/results_24_1.png)
    



*Caution.* Hourly rates are annualised at 2,080 hours, which overstates the yearly income of part-time and intern roles.


### D4. Geography (Module 5)

Where the jobs are: countries and cities, remote versus onsite work, and the role mix of the largest countries (Q15 to Q19).


<div class="qcard">
  <div class="q-title">Q15 &middot; Country-wise job demand</div>
  <div class="q-meta">Module 5 &middot; Geographic analysis &middot; intermediate &middot; 15 rows &middot; 0.6 s</div>
  <p><i>Objective:</i> Rank countries by postings with each country&#x27;s share of all resolved postings and its AI share.</p>
  <p><i>Business question:</i> Where is hiring concentrated, and where is it most AI-heavy?</p>
  <details><summary>Spark SQL</summary><pre>WITH c AS (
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
LIMIT 15</pre></details></div>



    
![png](results_files/results_26_1.png)
    



<div class="qcard">
  <div class="q-title">Q16 &middot; Top hiring cities</div>
  <div class="q-meta">Module 5 &middot; Geographic analysis &middot; basic &middot; 15 rows &middot; 0.8 s</div>
  <p><i>Objective:</i> Rank cities (with their country) by postings and AI postings.</p>
  <p><i>Business question:</i> Which cities hire the most?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  city,
  country,
  COUNT(*)                                        AS n_postings,
  SUM(CASE WHEN is_ai_job THEN 1 ELSE 0 END)      AS n_ai_postings
FROM ai_job_market.job_postings
WHERE city IS NOT NULL AND country IS NOT NULL
GROUP BY city, country
ORDER BY n_postings DESC
LIMIT 15</pre></details></div>



    
![png](results_files/results_27_1.png)
    



<div class="qcard">
  <div class="q-title">Q17 &middot; Remote versus onsite overall</div>
  <div class="q-meta">Module 5 &middot; Geographic analysis &middot; basic &middot; 4 rows &middot; 0.6 s</div>
  <p><i>Objective:</i> Split all postings by work mode.</p>
  <p><i>Business question:</i> What share of postings is remote, hybrid or onsite?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  work_mode,
  COUNT(*)                                                             AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (), 2)     AS pct_of_postings
FROM ai_job_market.job_postings
GROUP BY work_mode
ORDER BY n_postings DESC</pre></details></div>



    
![png](results_files/results_28_1.png)
    



*Caution.* The sources do not label hybrid roles; "Onsite" means *not flagged remote*, and "Hybrid" only appears when the location text says so.



<div class="qcard">
  <div class="q-title">Q18 &middot; Work mode in the ten largest countries</div>
  <div class="q-meta">Module 5 &middot; Geographic analysis &middot; advanced &middot; 10 rows &middot; 1.1 s</div>
  <p><i>Objective:</i> Break work mode down by country with conditional aggregation, restricted to the top countries by a join.</p>
  <p><i>Business question:</i> Is remote work more common in some countries than others?</p>
  <details><summary>Spark SQL</summary><pre>WITH top_c AS (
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
  SUM(CASE WHEN p.work_mode = &#x27;Remote&#x27;  THEN 1 ELSE 0 END)                    AS remote,
  SUM(CASE WHEN p.work_mode = &#x27;Hybrid&#x27;  THEN 1 ELSE 0 END)                    AS hybrid,
  SUM(CASE WHEN p.work_mode = &#x27;Onsite&#x27;  THEN 1 ELSE 0 END)                    AS onsite,
  SUM(CASE WHEN p.work_mode = &#x27;Unknown&#x27; THEN 1 ELSE 0 END)                    AS unknown,
  ROUND(CAST(100 AS DOUBLE) * SUM(CASE WHEN p.work_mode = &#x27;Remote&#x27; THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_remote
FROM ai_job_market.job_postings p
JOIN top_c t ON p.country = t.country
GROUP BY p.country
ORDER BY n_postings DESC</pre></details></div>



    
![png](results_files/results_29_1.png)
    



<div class="qcard">
  <div class="q-title">Q19 &middot; Role mix in the eight largest countries</div>
  <div class="q-meta">Module 5 &middot; Geographic analysis &middot; advanced &middot; 61 rows &middot; 1.0 s</div>
  <p><i>Objective:</i> Show the distribution of target roles within each of the top countries (window over the group).</p>
  <p><i>Business question:</i> Which AI/data roles dominate in each country?</p>
  <details><summary>Spark SQL</summary><pre>WITH top_c AS (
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
WHERE p.role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;)
GROUP BY p.country, p.role_category
ORDER BY p.country, n_postings DESC</pre></details></div>



    
![png](results_files/results_30_1.png)
    


### D5. Experience levels (Module 6)

How postings split across experience levels, how each level was determined, and the top skills at each level (Q20 and Q21).


<div class="qcard">
  <div class="q-title">Q20 &middot; Experience-level distribution and its basis</div>
  <div class="q-meta">Module 6 &middot; Experience level analysis &middot; intermediate &middot; 10 rows &middot; 0.5 s</div>
  <p><i>Objective:</i> Count postings per experience level and show whether the level came from the title or the description.</p>
  <p><i>Business question:</i> How much demand exists at each level, and how reliable is the classification?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  experience_level,
  experience_source,
  COUNT(*)                                                           AS n_postings,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / SUM(COUNT(*)) OVER (), 2)   AS pct_of_postings
FROM ai_job_market.job_postings
GROUP BY experience_level, experience_source
ORDER BY
  CASE experience_level WHEN &#x27;Entry&#x27; THEN 1 WHEN &#x27;Junior&#x27; THEN 2 WHEN &#x27;Mid&#x27; THEN 3 WHEN &#x27;Senior&#x27; THEN 4
                        WHEN &#x27;Executive&#x27; THEN 5 ELSE 6 END,
  experience_source</pre></details></div>



    
![png](results_files/results_32_1.png)
    



<div class="qcard">
  <div class="q-title">Q21 &middot; Top 5 skills at each experience level</div>
  <div class="q-meta">Module 6 &middot; Experience level analysis &middot; advanced &middot; 25 rows &middot; 0.8 s</div>
  <p><i>Objective:</i> Rank skills within each experience level and express them as a share of that level&#x27;s postings.</p>
  <p><i>Business question:</i> How does the required skill set change from entry to executive level?</p>
  <details><summary>Spark SQL</summary><pre>WITH level_totals AS (
  SELECT experience_level, COUNT(*) AS n_level_postings
  FROM ai_job_market.job_postings
  WHERE has_description AND experience_level &lt;&gt; &#x27;Unspecified&#x27;
  GROUP BY experience_level
),
counts AS (
  SELECT experience_level, skill, COUNT(*) AS n_postings
  FROM ai_job_market.job_skills
  WHERE experience_level &lt;&gt; &#x27;Unspecified&#x27; AND skill &lt;&gt; &#x27;Artificial Intelligence&#x27;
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
WHERE r.skill_rank &lt;= 5
ORDER BY CASE r.experience_level WHEN &#x27;Entry&#x27; THEN 1 WHEN &#x27;Junior&#x27; THEN 2 WHEN &#x27;Mid&#x27; THEN 3 WHEN &#x27;Senior&#x27; THEN 4 ELSE 5 END,
         r.skill_rank</pre></details></div>



    
![png](results_files/results_33_1.png)
    


### D6. AI technology trends (Module 7)

Demand for AI technologies overall, by month, by country and by role (Q22 to Q25).


<div class="qcard">
  <div class="q-title">Q22 &middot; Demand for AI technologies</div>
  <div class="q-meta">Module 7 &middot; AI technology trends &middot; intermediate &middot; 9 rows &middot; 0.6 s</div>
  <p><i>Objective:</i> Count postings per AI technology, overall and within AI jobs only.</p>
  <p><i>Business question:</i> Which AI technologies are mentioned most, and how concentrated are they in AI jobs?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  s.skill,
  COUNT(*)                                                                      AS n_postings,
  SUM(CASE WHEN s.is_ai_job THEN 1 ELSE 0 END)                                  AS n_in_ai_jobs,
  ROUND(CAST(100 AS DOUBLE) * COUNT(*) / t.n_with_description, 2)               AS pct_of_postings_with_description,
  CASE WHEN s.skill = &#x27;Artificial Intelligence&#x27; THEN &#x27;generic term (includes boilerplate)&#x27; ELSE &#x27;specific technology&#x27; END AS note
FROM ai_job_market.job_skills s
CROSS JOIN (
  SELECT COUNT(*) AS n_with_description FROM ai_job_market.job_postings WHERE has_description
) t
WHERE s.skill_category = &#x27;ai_technology&#x27;
GROUP BY s.skill, t.n_with_description
ORDER BY n_postings DESC</pre></details></div>



    
![png](results_files/results_35_1.png)
    



The bare term **AI** is mentioned in 115,263 postings (42.7% of postings with a description), but it also
    appears in boilerplate (interview and equal-opportunity statements), so it is shown here as a *generic term* and left out of the specific-technology
    charts, trend lines and the AI-job flag.



<div class="qcard">
  <div class="q-title">Q23 &middot; AI technology share by posting month (last 12 months)</div>
  <div class="q-meta">Module 7 &middot; AI technology trends &middot; advanced &middot; 96 rows &middot; 0.7 s</div>
  <p><i>Objective:</i> Express each technology as a share of the month&#x27;s postings that have a description (months with enough postings only).</p>
  <p><i>Business question:</i> Which AI technologies are growing or shrinking in relative demand?</p>
  <details><summary>Spark SQL</summary><pre>-- Read with care: only postings that are still open appear in a snapshot, and company coverage changed over time.
-- Compare SHARES between months; never read counts as market growth.
WITH month_totals AS (
  SELECT posted_month, COUNT(*) AS n_postings_with_description
  FROM ai_job_market.job_postings
  WHERE has_description AND posted_valid AND posted_month &gt;= add_months(trunc(snapshot_date, &#x27;MM&#x27;), -11)
  GROUP BY posted_month
  HAVING COUNT(*) &gt;= 1000
),
tech AS (
  SELECT posted_month, skill, COUNT(*) AS n_postings
  FROM ai_job_market.job_skills
  WHERE skill_category = &#x27;ai_technology&#x27; AND skill &lt;&gt; &#x27;Artificial Intelligence&#x27; AND posted_month IS NOT NULL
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
ORDER BY t.skill, t.posted_month</pre></details></div>



    
![png](results_files/results_36_1.png)
    



<div class="qcard">
  <div class="q-title">Q24 &middot; AI technologies in the eight largest countries</div>
  <div class="q-meta">Module 7 &middot; AI technology trends &middot; advanced &middot; 64 rows &middot; 1.0 s</div>
  <p><i>Objective:</i> Compare AI technology demand across the biggest countries as a share of each country&#x27;s postings.</p>
  <p><i>Business question:</i> Do countries differ in which AI technologies they ask for?</p>
  <details><summary>Spark SQL</summary><pre>WITH top_c AS (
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
WHERE s.skill_category = &#x27;ai_technology&#x27; AND s.skill &lt;&gt; &#x27;Artificial Intelligence&#x27;
GROUP BY s.country, s.skill
ORDER BY s.country, n_postings DESC</pre></details></div>



    
![png](results_files/results_37_1.png)
    



<div class="qcard">
  <div class="q-title">Q25 &middot; AI technologies by target role</div>
  <div class="q-meta">Module 7 &middot; AI technology trends &middot; advanced &middot; 68 rows &middot; 0.6 s</div>
  <p><i>Objective:</i> Show which AI technologies each target role asks for, as a share of the role&#x27;s postings.</p>
  <p><i>Business question:</i> Which technologies matter for which AI/data role?</p>
  <details><summary>Spark SQL</summary><pre>WITH role_totals AS (
  SELECT role_category, COUNT(*) AS n_role_postings
  FROM ai_job_market.job_postings
  WHERE has_description AND role_category NOT IN (&#x27;Non-AI&#x27;, &#x27;Other AI/Data&#x27;)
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
WHERE s.skill_category = &#x27;ai_technology&#x27; AND s.skill &lt;&gt; &#x27;Artificial Intelligence&#x27;
GROUP BY s.role_category, s.skill
ORDER BY s.role_category, n_postings DESC</pre></details></div>



    
![png](results_files/results_38_1.png)
    


### D7. Company hiring (Module 8)

Which companies post the most AI jobs, which roles they hire for, and what they pay (Q26 to Q28).


<div class="qcard">
  <div class="q-title">Q26 &middot; Top 20 companies by AI postings, with cumulative share</div>
  <div class="q-meta">Module 8 &middot; Company hiring analysis &middot; advanced &middot; 20 rows &middot; 1.0 s</div>
  <p><i>Objective:</i> Rank companies by AI postings and accumulate their share with a running-total window.</p>
  <p><i>Business question:</i> Who hires for AI, and how concentrated is AI hiring among the largest employers?</p>
  <details><summary>Spark SQL</summary><pre>WITH comp AS (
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
WHERE ai_rank &lt;= 20
ORDER BY ai_rank, company_id</pre></details></div>



    
![png](results_files/results_40_1.png)
    



<div class="qcard">
  <div class="q-title">Q27 &middot; Role mix of the ten biggest AI employers</div>
  <div class="q-meta">Module 8 &middot; Company hiring analysis &middot; advanced &middot; 39 rows &middot; 0.9 s</div>
  <p><i>Objective:</i> Break the AI postings of the top ten AI-hiring companies down by role category.</p>
  <p><i>Business question:</i> What kind of AI roles do the biggest AI employers hire for?</p>
  <details><summary>Spark SQL</summary><pre>WITH top_c AS (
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
ORDER BY p.company_id, n_postings DESC</pre></details></div>



    
![png](results_files/results_41_1.png)
    



<div class="qcard">
  <div class="q-title">Q28 &middot; Salaries at companies with enough salary data</div>
  <div class="q-meta">Module 8 &middot; Company hiring analysis &middot; intermediate &middot; 15 rows &middot; 0.5 s</div>
  <p><i>Objective:</i> Compare advertised salaries across companies that have a sufficient number of valid salaries.</p>
  <p><i>Business question:</i> Which companies advertise the highest pay, among those with enough data to say?</p>
  <details><summary>Spark SQL</summary><pre>SELECT
  company_id,
  MAX(company_name)                                       AS company_name,
  COUNT(*)                                                AS n_valid_salaries,
  ROUND(AVG(salary_usd_year_mid), 0)                      AS avg_salary_usd,
  ROUND(percentile_approx(salary_usd_year_mid, 0.5), 0)   AS median_salary_usd
FROM ai_job_market.job_postings
WHERE salary_is_valid
GROUP BY company_id
HAVING COUNT(*) &gt;= 20
ORDER BY median_salary_usd DESC
LIMIT 15</pre></details></div>



    
![png](results_files/results_42_1.png)
    



*Caution.* These are the highest *advertised* medians among companies with a minimum number of valid salaries; some are small samples and
not all of these companies are AI-focused.


## E. Analytical findings

For each module: what the results show, important patterns and comparisons, implications, and data limitations.

The numbers below are filled in from the query results when the notebook runs. Wording that depends on a comparison (higher or lower, rising or falling) is decided by the data, not typed in.


### Module 1: Market overview
**What the results show**
- The snapshot holds **287,579** postings from **12,020** company boards in **157** countries (primary location).
  **21.4%** are remote and **16,359** (**5.7%**) are AI-related under the study's definition.
- Completeness differs sharply by ATS source: **rippling** has no usable descriptions or posting dates (so it is left out of skill and trend analysis);
  **greenhouse, rippling, gem** provide no structured salary; salary data comes only from
  **ashby** (35.8% of its postings), **lever** (36.3% of its postings).
- The AI share varies by source (ashby 9.4%, gem 9.1%, greenhouse 4.9%, lever 4.0%, rippling 1.9%), which reflects what kind of company uses each ATS product.

**Implication.** The data describes companies that publish jobs through these ATS products, with **United States** supplying 68% of the postings that have a country;
it is not a sample of the whole labour market.

**Limitation.** It is a single snapshot of *open* postings, and the unique-title count (141,320) is inflated by team and location suffixes in titles.



### Module 2: Job roles
**What the results show**
- **AI Engineer** is the most demanded target role with 4,907 postings (43.3% of the nine target roles). The top three are **AI Engineer** (43.3%), **Machine Learning Engineer** (16.6%), **Data Engineer** (16.0%).
- Seniority: across the target roles **54.5%** of postings are senior or executive, **5.1%** junior and **4.2%** entry level
  (29.0% give no level signal). Among roles with at least 100 postings, **Machine Learning Engineer** is the most senior (61.5% senior or executive)
  and **Research Scientist** the least (30.3%).
- Trend: between Dec 2025 and Oct 2026 the share of AI Engineer postings among all postings of the month moved from **1.61%** to **1.76%**
  (up 0.14 percentage points).

**Implication.** Most the AI and data postings target senior or executive candidates; entry-level openings make up 4.2% of the target-role postings.

**Limitation.** Roles come from title keywords (a heuristic with a documented priority order), so titles such as "Data Scientist, Machine Learning" are assigned to one role only.
The monthly series covers open postings and the latest month is partial: treat the movement as indicative, not as market growth.



### Module 3: Technical skills
**What the results show**
- Most demanded skills (share of postings that have a description): **Python** (12.8%), **Machine Learning** (8.4%), **AWS** (7.2%), **SQL** (6.7%), **LLM** (5.9%).
- Cloud platforms: AWS 7.2%, GCP 4.2%, Azure 3.9%.
- The most common skill pair is **Machine Learning + Python** (10,640 postings). 3 of the top 20 pairs combine two cloud platforms,
  which points to multi-cloud requirements.
- The leading skill of each target role (6 distinct skill(s) lead the 9 roles):
  - Machine Learning Engineer: **Machine Learning** (96% of its postings)
  - Deep Learning Engineer: **Deep Learning** (89% of its postings)
  - Computer Vision Engineer: **Computer Vision** (85% of its postings)
  - Data Scientist: **Python** (80% of its postings)
  - Research Scientist: **Machine Learning** (79% of its postings)
  - Data Engineer: **SQL** (72% of its postings)
  - Generative AI Engineer: **LLM** (68% of its postings)
  - NLP Engineer: **LLM** (67% of its postings)
  - AI Engineer: **Python** (50% of its postings)

**Implication.** The same few skills recur at the top across roles, while specialised roles are defined by a signature skill: **Machine Learning Engineer** postings are defined by **Machine Learning** (96% of them).

**Limitation.** Skills are found by keyword in the job description (each skill counted once per posting), so they measure *mentions*, not required proficiency. About 50% of the postings that have a description mention none of the tracked skills (mostly non-technical roles).



### Module 4: Salaries
**What the results show**
- Only **39,098** postings (13.6%) carry a usable salary. Their median is **$145,000** per year (average $150,601;
  middle half $80,000 to $200,000; 95th percentile $300,000).
- Highest-paid target roles by median (minimum sample applied): **Research Scientist** $240,000 (n=114), **AI Engineer** $207,500 (n=691), **Machine Learning Engineer** $207,500 (n=301). The lowest reported target role is Data Engineer at $165,000 (n=268). For comparison, the median for non-AI postings is $140,000 (n=36,726).
- AI premium by experience level (median salary, AI jobs vs other jobs):
  - Junior: AI jobs median $157,500 vs $85,000 for other jobs (**+85%**; n = 120 and 2,961)
  - Mid: AI jobs median $187,500 vs $137,500 for other jobs (**+36%**; n = 320 and 6,645)
  - Senior: AI jobs median $215,000 vs $184,416 for other jobs (**+17%**; n = 1,051 and 10,753)
  - Executive: AI jobs median $260,000 vs $213,075 for other jobs (**+22%**; n = 92 and 2,557)
  - Unspecified: AI jobs median $200,000 vs $90,480 for other jobs (**+121%**; n = 685 and 13,130)
- Employment type: full-time median $156,670 (n=33,065) vs part-time $48,880 (n=2,182).
- Countries with enough data: highest median United States ($150,800, n=31,918), lowest Italy ($64,134, n=147).
  The United States alone supplies about **82%** of all valid salaries.

**Implication.** Advertised pay rises with seniority (Entry to Senior), and AI jobs advertise higher medians than other jobs at every level where both can be compared.

**Limitations.** Salary exists only for two ATS feeds, and the US dominates it, so country comparisons rest on small samples outside the US.
For 23,307 Ashby postings the pay period was inferred from the amount (below 300 = hourly, from 20,000 = annual; between = excluded).
Hourly rates are annualised at 2,080 hours (which overstates part-time income), currencies use one fixed ECB rate date, and these are *advertised ranges* (midpoints), not paid salaries.



### Module 5: Geography
**What the results show**
- **United States** accounts for **67.9%** of postings with a resolved country; the top three are **United States** (67.9%), **United Kingdom** (5.2%), **Canada** (3.2%).
- AI intensity differs: among the eight largest countries the AI share of postings is highest in **India** (10.6%) and lowest in **United States** (4.3%).
- Largest hiring cities: **New York** (16,874), **San Francisco** (14,090), **London** (9,762). Among cities with at least 1,000 postings, **San Francisco** has the highest AI share (11.4% of its postings).
- Work mode: **75.0%** onsite, **21.4%** remote, 1.1% hybrid, 2.5% unknown.
  Among the ten largest countries remote work is most common in **Canada** (29.9%) and least common in **India** (13.8%).

**Implication.** The dataset is dominated by one market, so conclusions about other countries are directional.

**Limitations.** Only the first listed location of each posting is used, location strings are standardised by rules (about 93% of postings with location text resolve to a country),
and hybrid work is under-counted because the sources do not label it.



### Module 6: Experience levels
**What the results show**
- Distribution of all postings: Entry 3.1%, Junior 10.5%, Mid 16.9%, Senior 29.5%, Executive 6.9%, Unspecified 33.1%.
- The level came from the job title for **50.4%** of postings, from an "N years of experience" phrase in the description for **16.5%**,
  and could not be determined for **33.1%**.
- The most frequent skill at each level: Entry: **Python** (20%); Junior: **Python** (9%); Mid: **Python** (9%); Senior: **Python** (23%); Executive: **Machine Learning** (7%). The leading skill changes between levels.

**Implication.** Senior-level postings outnumber entry-level postings by about 10 to 1 (where the level could be determined).

**Limitations.** Levels are inferred, not declared: "Senior" includes titles such as lead, staff, principal and architect, and "Mid" includes manager titles.
Years-of-experience phrases are matched by pattern (first match wins) and can refer to a specific requirement rather than the whole role.



### Module 7: AI technologies
**What the results show**
- Most mentioned specific technologies: **Machine Learning** (8.39%), **LLM** (5.87%), **Generative AI** (2.65%), **Computer Vision** (1.69%). The bare term AI appears in 42.7% of postings, far above any specific technology, because it is also used in boilerplate.
- Concentration in AI jobs: **MLOps** is the most concentrated (76% of its mentions are inside AI jobs) and **Computer Vision** the least (22%),
  i.e. the latter is widely mentioned in non-AI postings too.
- Share of monthly postings that mention each technology, Dec 2025 to Oct 2026 (last complete month; changes in percentage points):
  - Computer Vision: 1.63% to 1.66% of postings (+0.03 points)
  - RAG: 1.36% to 1.11% of postings (-0.25 points)
  - NLP: 0.86% to 0.47% of postings (-0.39 points)
  - LLM: 6.40% to 5.85% of postings (-0.55 points)
  - MLOps: 1.18% to 0.50% of postings (-0.68 points)
  - Generative AI: 3.54% to 2.81% of postings (-0.73 points)
  - Deep Learning: 1.86% to 0.62% of postings (-1.24 points)
  - Machine Learning: 11.39% to 8.45% of postings (-2.94 points)
- Leading specific AI technology per large country: Brazil: LLM (7.7%); Canada: Machine Learning (9.9%); France: Machine Learning (10.5%); Germany: Machine Learning (8.0%); India: Machine Learning (16.1%); Singapore: Machine Learning (13.5%); United Kingdom: Machine Learning (10.3%); United States: Machine Learning (7.9%).

**Implication.** The three most mentioned technologies account for 78% of all specific-technology mentions, and the leading technology differs between large countries.

**Limitations.** The trend compares shares between months of an *open-postings snapshot*: it is indicative, can reflect which companies were added to the data, and says nothing about causes.
Keyword matches (for example "ML" or "LLM") count mentions in any context, including company descriptions.



### Module 8: Companies
**What the results show**
- **Bjakcareer** posts the most AI roles (879 of its 1,610 postings, 97% remote), followed by **Agency** (751).
  The top two employers account for **10.0%** of all AI postings and the top 20 for **21.8%**, so AI hiring is spread across many employers rather than concentrated.
- 11 of the top 20 post in 20 or more countries (up to 81), which suggests the same role is often posted once per location; counts are *postings*, not unique roles or headcount.
- Dominant AI role of the largest employers: Speechify: AI Engineer (100%); Weloglobal: Other AI/Data (96%); Tsmg: Other AI/Data (87%); Bjakcareer: Other AI/Data (86%).
- Highest advertised median among companies with enough salary data: **Arootah** ($520,000, n=42).

**Implication.** Most AI hiring comes from employers outside the top 20 (the top 20 hold 22% of AI postings).

**Limitations.** Company identity is the ATS company token (one company can appear under several tokens); salary results for individual companies rest on small samples.


## F. Final summary

The main conclusions, written from the same query results.


### Key discoveries
- **Scale.** 287,579 postings from 12,020 company boards; 16,359 (5.7%) are AI-related.
- **Most demanded AI roles:** **AI Engineer** (4,907), **Machine Learning Engineer** (1,880), **Data Engineer** (1,816). Demand is skewed to experienced hires.
- **Most demanded technical skills:** **Python**, **Machine Learning**, **AWS**, **SQL**, **LLM**; multi-cloud requirements are common.
- **Geography.** United States supplies 68% of postings; the largest hiring cities are New York, San Francisco, London. About 21% of postings are remote.
- **Salaries.** Median advertised salary $145,000 (n = 39,098, 13.6% of postings); the best-paid role with enough data is Research Scientist ($240,000).

### Limitations
1. **Coverage.** Postings come from five ATS products and one daily snapshot of *open* postings, weighted to one country (see Module 5) and silent about closed or unadvertised roles.
2. **Trends.** Month-to-month volume reflects survivorship and changing company coverage; only shares are compared, and the newest month is partial.
3. **Salary.** Only 13.6% of postings have a usable salary, and about 82% of those are in the United States. Ashby pay periods are inferred; hourly pay is annualised at 2,080 hours; FX uses one rate date.
4. **Derived fields.** Role, experience level, skills, country and the AI flag are rule-based (documented heuristics measured on the data), not ground-truth labels.
5. **Duplicates across ATS.** Exact duplicates were removed within a source; the same job posted on several ATS or in several locations can still be counted more than once.

### Future scope
- Add **several snapshots over time** to measure true posting lifetimes and market trends instead of survivorship-biased shares.
- Improve **location resolution** with a full gazetteer and use all listed locations of a posting, not only the first.
- Extract skills with a **curated taxonomy and NLP** and read pay periods from description text.
- Extend the warehouse with **Hive partitioning by posting month** and an engine such as Tez or Spark on a cluster for larger data.
- Add other datasets (for example country-level labour statistics) for validation of the geographic and salary findings.



### Appendix: the 28 Spark SQL queries

Every query with its module, level, number of result rows and run time.


<style type="text/css">
#T_1274b th.col_heading.col4 {
  text-align: right;
}
#T_1274b th.col_heading.col5 {
  text-align: right;
}
#T_1274b_row0_col0, #T_1274b_row0_col1, #T_1274b_row0_col2, #T_1274b_row0_col3, #T_1274b_row1_col0, #T_1274b_row1_col1, #T_1274b_row1_col2, #T_1274b_row1_col3, #T_1274b_row2_col0, #T_1274b_row2_col1, #T_1274b_row2_col2, #T_1274b_row2_col3, #T_1274b_row3_col0, #T_1274b_row3_col1, #T_1274b_row3_col2, #T_1274b_row3_col3, #T_1274b_row4_col0, #T_1274b_row4_col1, #T_1274b_row4_col2, #T_1274b_row4_col3, #T_1274b_row5_col0, #T_1274b_row5_col1, #T_1274b_row5_col2, #T_1274b_row5_col3, #T_1274b_row6_col0, #T_1274b_row6_col1, #T_1274b_row6_col2, #T_1274b_row6_col3, #T_1274b_row7_col0, #T_1274b_row7_col1, #T_1274b_row7_col2, #T_1274b_row7_col3, #T_1274b_row8_col0, #T_1274b_row8_col1, #T_1274b_row8_col2, #T_1274b_row8_col3, #T_1274b_row9_col0, #T_1274b_row9_col1, #T_1274b_row9_col2, #T_1274b_row9_col3, #T_1274b_row10_col0, #T_1274b_row10_col1, #T_1274b_row10_col2, #T_1274b_row10_col3, #T_1274b_row11_col0, #T_1274b_row11_col1, #T_1274b_row11_col2, #T_1274b_row11_col3, #T_1274b_row12_col0, #T_1274b_row12_col1, #T_1274b_row12_col2, #T_1274b_row12_col3, #T_1274b_row13_col0, #T_1274b_row13_col1, #T_1274b_row13_col2, #T_1274b_row13_col3, #T_1274b_row14_col0, #T_1274b_row14_col1, #T_1274b_row14_col2, #T_1274b_row14_col3, #T_1274b_row15_col0, #T_1274b_row15_col1, #T_1274b_row15_col2, #T_1274b_row15_col3, #T_1274b_row16_col0, #T_1274b_row16_col1, #T_1274b_row16_col2, #T_1274b_row16_col3, #T_1274b_row17_col0, #T_1274b_row17_col1, #T_1274b_row17_col2, #T_1274b_row17_col3, #T_1274b_row18_col0, #T_1274b_row18_col1, #T_1274b_row18_col2, #T_1274b_row18_col3, #T_1274b_row19_col0, #T_1274b_row19_col1, #T_1274b_row19_col2, #T_1274b_row19_col3, #T_1274b_row20_col0, #T_1274b_row20_col1, #T_1274b_row20_col2, #T_1274b_row20_col3, #T_1274b_row21_col0, #T_1274b_row21_col1, #T_1274b_row21_col2, #T_1274b_row21_col3, #T_1274b_row22_col0, #T_1274b_row22_col1, #T_1274b_row22_col2, #T_1274b_row22_col3, #T_1274b_row23_col0, #T_1274b_row23_col1, #T_1274b_row23_col2, #T_1274b_row23_col3, #T_1274b_row24_col0, #T_1274b_row24_col1, #T_1274b_row24_col2, #T_1274b_row24_col3, #T_1274b_row25_col0, #T_1274b_row25_col1, #T_1274b_row25_col2, #T_1274b_row25_col3, #T_1274b_row26_col0, #T_1274b_row26_col1, #T_1274b_row26_col2, #T_1274b_row26_col3, #T_1274b_row27_col0, #T_1274b_row27_col1, #T_1274b_row27_col2, #T_1274b_row27_col3 {
  text-align: left;
}
#T_1274b_row0_col4, #T_1274b_row0_col5, #T_1274b_row1_col4, #T_1274b_row1_col5, #T_1274b_row2_col4, #T_1274b_row2_col5, #T_1274b_row3_col4, #T_1274b_row3_col5, #T_1274b_row4_col4, #T_1274b_row4_col5, #T_1274b_row5_col4, #T_1274b_row5_col5, #T_1274b_row6_col4, #T_1274b_row6_col5, #T_1274b_row7_col4, #T_1274b_row7_col5, #T_1274b_row8_col4, #T_1274b_row8_col5, #T_1274b_row9_col4, #T_1274b_row9_col5, #T_1274b_row10_col4, #T_1274b_row10_col5, #T_1274b_row11_col4, #T_1274b_row11_col5, #T_1274b_row12_col4, #T_1274b_row12_col5, #T_1274b_row13_col4, #T_1274b_row13_col5, #T_1274b_row14_col4, #T_1274b_row14_col5, #T_1274b_row15_col4, #T_1274b_row15_col5, #T_1274b_row16_col4, #T_1274b_row16_col5, #T_1274b_row17_col4, #T_1274b_row17_col5, #T_1274b_row18_col4, #T_1274b_row18_col5, #T_1274b_row19_col4, #T_1274b_row19_col5, #T_1274b_row20_col4, #T_1274b_row20_col5, #T_1274b_row21_col4, #T_1274b_row21_col5, #T_1274b_row22_col4, #T_1274b_row22_col5, #T_1274b_row23_col4, #T_1274b_row23_col5, #T_1274b_row24_col4, #T_1274b_row24_col5, #T_1274b_row25_col4, #T_1274b_row25_col5, #T_1274b_row26_col4, #T_1274b_row26_col5, #T_1274b_row27_col4, #T_1274b_row27_col5 {
  text-align: right;
}
</style>
<table id="T_1274b">
  <thead>
    <tr>
      <th id="T_1274b_level0_col0" class="col_heading level0 col0" >id</th>
      <th id="T_1274b_level0_col1" class="col_heading level0 col1" >module</th>
      <th id="T_1274b_level0_col2" class="col_heading level0 col2" >title</th>
      <th id="T_1274b_level0_col3" class="col_heading level0 col3" >level</th>
      <th id="T_1274b_level0_col4" class="col_heading level0 col4" >rows</th>
      <th id="T_1274b_level0_col5" class="col_heading level0 col5" >seconds</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td id="T_1274b_row0_col0" class="data row0 col0" >Q01</td>
      <td id="T_1274b_row0_col1" class="data row0 col1" >1 Job market overview</td>
      <td id="T_1274b_row0_col2" class="data row0 col2" >Market size KPIs</td>
      <td id="T_1274b_row0_col3" class="data row0 col3" >basic</td>
      <td id="T_1274b_row0_col4" class="data row0 col4" >1</td>
      <td id="T_1274b_row0_col5" class="data row0 col5" >15.3</td>
    </tr>
    <tr>
      <td id="T_1274b_row1_col0" class="data row1 col0" >Q02</td>
      <td id="T_1274b_row1_col1" class="data row1 col1" >1 Job market overview</td>
      <td id="T_1274b_row1_col2" class="data row1 col2" >Data completeness by ATS source</td>
      <td id="T_1274b_row1_col3" class="data row1 col3" >intermediate</td>
      <td id="T_1274b_row1_col4" class="data row1 col4" >5</td>
      <td id="T_1274b_row1_col5" class="data row1 col5" >1.4</td>
    </tr>
    <tr>
      <td id="T_1274b_row2_col0" class="data row2 col0" >Q03</td>
      <td id="T_1274b_row2_col1" class="data row2 col1" >2 Job role analysis</td>
      <td id="T_1274b_row2_col2" class="data row2 col2" >Demand for the nine target roles</td>
      <td id="T_1274b_row2_col3" class="data row2 col3" >intermediate</td>
      <td id="T_1274b_row2_col4" class="data row2 col4" >9</td>
      <td id="T_1274b_row2_col5" class="data row2 col5" >1.3</td>
    </tr>
    <tr>
      <td id="T_1274b_row3_col0" class="data row3 col0" >Q04</td>
      <td id="T_1274b_row3_col1" class="data row3 col1" >2 Job role analysis</td>
      <td id="T_1274b_row3_col2" class="data row3 col2" >Experience mix of each target role</td>
      <td id="T_1274b_row3_col3" class="data row3 col3" >intermediate</td>
      <td id="T_1274b_row3_col4" class="data row3 col4" >9</td>
      <td id="T_1274b_row3_col5" class="data row3 col5" >0.7</td>
    </tr>
    <tr>
      <td id="T_1274b_row4_col0" class="data row4 col0" >Q05</td>
      <td id="T_1274b_row4_col1" class="data row4 col1" >2 Job role analysis</td>
      <td id="T_1274b_row4_col2" class="data row4 col2" >Role share of monthly postings (last 12 months)</td>
      <td id="T_1274b_row4_col3" class="data row4 col3" >advanced</td>
      <td id="T_1274b_row4_col4" class="data row4 col4" >102</td>
      <td id="T_1274b_row4_col5" class="data row4 col5" >0.7</td>
    </tr>
    <tr>
      <td id="T_1274b_row5_col0" class="data row5 col0" >Q06</td>
      <td id="T_1274b_row5_col1" class="data row5 col1" >3 Technical skills</td>
      <td id="T_1274b_row5_col2" class="data row5 col2" >Top 15 technical skills</td>
      <td id="T_1274b_row5_col3" class="data row5 col3" >intermediate</td>
      <td id="T_1274b_row5_col4" class="data row5 col4" >15</td>
      <td id="T_1274b_row5_col5" class="data row5 col5" >0.9</td>
    </tr>
    <tr>
      <td id="T_1274b_row6_col0" class="data row6 col0" >Q07</td>
      <td id="T_1274b_row6_col1" class="data row6 col1" >3 Technical skills</td>
      <td id="T_1274b_row6_col2" class="data row6 col2" >Top 5 skills for each target role</td>
      <td id="T_1274b_row6_col3" class="data row6 col3" >advanced</td>
      <td id="T_1274b_row6_col4" class="data row6 col4" >45</td>
      <td id="T_1274b_row6_col5" class="data row6 col5" >0.9</td>
    </tr>
    <tr>
      <td id="T_1274b_row7_col0" class="data row7 col0" >Q08</td>
      <td id="T_1274b_row7_col1" class="data row7 col1" >3 Technical skills</td>
      <td id="T_1274b_row7_col2" class="data row7 col2" >Top 20 skill combinations</td>
      <td id="T_1274b_row7_col3" class="data row7 col3" >advanced</td>
      <td id="T_1274b_row7_col4" class="data row7 col4" >20</td>
      <td id="T_1274b_row7_col5" class="data row7 col5" >0.9</td>
    </tr>
    <tr>
      <td id="T_1274b_row8_col0" class="data row8 col0" >Q09</td>
      <td id="T_1274b_row8_col1" class="data row8 col1" >4 Salary analysis</td>
      <td id="T_1274b_row8_col2" class="data row8 col2" >Salary distribution (25K USD bins)</td>
      <td id="T_1274b_row8_col3" class="data row8 col3" >basic</td>
      <td id="T_1274b_row8_col4" class="data row8 col4" >21</td>
      <td id="T_1274b_row8_col5" class="data row8 col5" >0.4</td>
    </tr>
    <tr>
      <td id="T_1274b_row9_col0" class="data row9 col0" >Q10</td>
      <td id="T_1274b_row9_col1" class="data row9 col1" >4 Salary analysis</td>
      <td id="T_1274b_row9_col2" class="data row9 col2" >Salary summary and data coverage</td>
      <td id="T_1274b_row9_col3" class="data row9 col3" >intermediate</td>
      <td id="T_1274b_row9_col4" class="data row9 col4" >1</td>
      <td id="T_1274b_row9_col5" class="data row9 col5" >0.7</td>
    </tr>
    <tr>
      <td id="T_1274b_row10_col0" class="data row10 col0" >Q11</td>
      <td id="T_1274b_row10_col1" class="data row10 col1" >4 Salary analysis</td>
      <td id="T_1274b_row10_col2" class="data row10 col2" >Salary by role category</td>
      <td id="T_1274b_row10_col3" class="data row10 col3" >intermediate</td>
      <td id="T_1274b_row10_col4" class="data row10 col4" >9</td>
      <td id="T_1274b_row10_col5" class="data row10 col5" >0.5</td>
    </tr>
    <tr>
      <td id="T_1274b_row11_col0" class="data row11 col0" >Q12</td>
      <td id="T_1274b_row11_col1" class="data row11 col1" >4 Salary analysis</td>
      <td id="T_1274b_row11_col2" class="data row11 col2" >Salary by experience level, AI versus other jobs</td>
      <td id="T_1274b_row11_col3" class="data row11 col3" >intermediate</td>
      <td id="T_1274b_row11_col4" class="data row11 col4" >11</td>
      <td id="T_1274b_row11_col5" class="data row11 col5" >0.6</td>
    </tr>
    <tr>
      <td id="T_1274b_row12_col0" class="data row12 col0" >Q13</td>
      <td id="T_1274b_row12_col1" class="data row12 col1" >4 Salary analysis</td>
      <td id="T_1274b_row12_col2" class="data row12 col2" >Salary by country</td>
      <td id="T_1274b_row12_col3" class="data row12 col3" >intermediate</td>
      <td id="T_1274b_row12_col4" class="data row12 col4" >7</td>
      <td id="T_1274b_row12_col5" class="data row12 col5" >0.5</td>
    </tr>
    <tr>
      <td id="T_1274b_row13_col0" class="data row13 col0" >Q14</td>
      <td id="T_1274b_row13_col1" class="data row13 col1" >4 Salary analysis</td>
      <td id="T_1274b_row13_col2" class="data row13 col2" >Salary by employment type</td>
      <td id="T_1274b_row13_col3" class="data row13 col3" >intermediate</td>
      <td id="T_1274b_row13_col4" class="data row13 col4" >6</td>
      <td id="T_1274b_row13_col5" class="data row13 col5" >0.6</td>
    </tr>
    <tr>
      <td id="T_1274b_row14_col0" class="data row14 col0" >Q15</td>
      <td id="T_1274b_row14_col1" class="data row14 col1" >5 Geographic analysis</td>
      <td id="T_1274b_row14_col2" class="data row14 col2" >Country-wise job demand</td>
      <td id="T_1274b_row14_col3" class="data row14 col3" >intermediate</td>
      <td id="T_1274b_row14_col4" class="data row14 col4" >15</td>
      <td id="T_1274b_row14_col5" class="data row14 col5" >0.6</td>
    </tr>
    <tr>
      <td id="T_1274b_row15_col0" class="data row15 col0" >Q16</td>
      <td id="T_1274b_row15_col1" class="data row15 col1" >5 Geographic analysis</td>
      <td id="T_1274b_row15_col2" class="data row15 col2" >Top hiring cities</td>
      <td id="T_1274b_row15_col3" class="data row15 col3" >basic</td>
      <td id="T_1274b_row15_col4" class="data row15 col4" >15</td>
      <td id="T_1274b_row15_col5" class="data row15 col5" >0.8</td>
    </tr>
    <tr>
      <td id="T_1274b_row16_col0" class="data row16 col0" >Q17</td>
      <td id="T_1274b_row16_col1" class="data row16 col1" >5 Geographic analysis</td>
      <td id="T_1274b_row16_col2" class="data row16 col2" >Remote versus onsite overall</td>
      <td id="T_1274b_row16_col3" class="data row16 col3" >basic</td>
      <td id="T_1274b_row16_col4" class="data row16 col4" >4</td>
      <td id="T_1274b_row16_col5" class="data row16 col5" >0.6</td>
    </tr>
    <tr>
      <td id="T_1274b_row17_col0" class="data row17 col0" >Q18</td>
      <td id="T_1274b_row17_col1" class="data row17 col1" >5 Geographic analysis</td>
      <td id="T_1274b_row17_col2" class="data row17 col2" >Work mode in the ten largest countries</td>
      <td id="T_1274b_row17_col3" class="data row17 col3" >advanced</td>
      <td id="T_1274b_row17_col4" class="data row17 col4" >10</td>
      <td id="T_1274b_row17_col5" class="data row17 col5" >1.1</td>
    </tr>
    <tr>
      <td id="T_1274b_row18_col0" class="data row18 col0" >Q19</td>
      <td id="T_1274b_row18_col1" class="data row18 col1" >5 Geographic analysis</td>
      <td id="T_1274b_row18_col2" class="data row18 col2" >Role mix in the eight largest countries</td>
      <td id="T_1274b_row18_col3" class="data row18 col3" >advanced</td>
      <td id="T_1274b_row18_col4" class="data row18 col4" >61</td>
      <td id="T_1274b_row18_col5" class="data row18 col5" >1.0</td>
    </tr>
    <tr>
      <td id="T_1274b_row19_col0" class="data row19 col0" >Q20</td>
      <td id="T_1274b_row19_col1" class="data row19 col1" >6 Experience level analysis</td>
      <td id="T_1274b_row19_col2" class="data row19 col2" >Experience-level distribution and its basis</td>
      <td id="T_1274b_row19_col3" class="data row19 col3" >intermediate</td>
      <td id="T_1274b_row19_col4" class="data row19 col4" >10</td>
      <td id="T_1274b_row19_col5" class="data row19 col5" >0.5</td>
    </tr>
    <tr>
      <td id="T_1274b_row20_col0" class="data row20 col0" >Q21</td>
      <td id="T_1274b_row20_col1" class="data row20 col1" >6 Experience level analysis</td>
      <td id="T_1274b_row20_col2" class="data row20 col2" >Top 5 skills at each experience level</td>
      <td id="T_1274b_row20_col3" class="data row20 col3" >advanced</td>
      <td id="T_1274b_row20_col4" class="data row20 col4" >25</td>
      <td id="T_1274b_row20_col5" class="data row20 col5" >0.8</td>
    </tr>
    <tr>
      <td id="T_1274b_row21_col0" class="data row21 col0" >Q22</td>
      <td id="T_1274b_row21_col1" class="data row21 col1" >7 AI technology trends</td>
      <td id="T_1274b_row21_col2" class="data row21 col2" >Demand for AI technologies</td>
      <td id="T_1274b_row21_col3" class="data row21 col3" >intermediate</td>
      <td id="T_1274b_row21_col4" class="data row21 col4" >9</td>
      <td id="T_1274b_row21_col5" class="data row21 col5" >0.6</td>
    </tr>
    <tr>
      <td id="T_1274b_row22_col0" class="data row22 col0" >Q23</td>
      <td id="T_1274b_row22_col1" class="data row22 col1" >7 AI technology trends</td>
      <td id="T_1274b_row22_col2" class="data row22 col2" >AI technology share by posting month (last 12 months)</td>
      <td id="T_1274b_row22_col3" class="data row22 col3" >advanced</td>
      <td id="T_1274b_row22_col4" class="data row22 col4" >96</td>
      <td id="T_1274b_row22_col5" class="data row22 col5" >0.7</td>
    </tr>
    <tr>
      <td id="T_1274b_row23_col0" class="data row23 col0" >Q24</td>
      <td id="T_1274b_row23_col1" class="data row23 col1" >7 AI technology trends</td>
      <td id="T_1274b_row23_col2" class="data row23 col2" >AI technologies in the eight largest countries</td>
      <td id="T_1274b_row23_col3" class="data row23 col3" >advanced</td>
      <td id="T_1274b_row23_col4" class="data row23 col4" >64</td>
      <td id="T_1274b_row23_col5" class="data row23 col5" >1.0</td>
    </tr>
    <tr>
      <td id="T_1274b_row24_col0" class="data row24 col0" >Q25</td>
      <td id="T_1274b_row24_col1" class="data row24 col1" >7 AI technology trends</td>
      <td id="T_1274b_row24_col2" class="data row24 col2" >AI technologies by target role</td>
      <td id="T_1274b_row24_col3" class="data row24 col3" >advanced</td>
      <td id="T_1274b_row24_col4" class="data row24 col4" >68</td>
      <td id="T_1274b_row24_col5" class="data row24 col5" >0.6</td>
    </tr>
    <tr>
      <td id="T_1274b_row25_col0" class="data row25 col0" >Q26</td>
      <td id="T_1274b_row25_col1" class="data row25 col1" >8 Company hiring analysis</td>
      <td id="T_1274b_row25_col2" class="data row25 col2" >Top 20 companies by AI postings, with cumulative share</td>
      <td id="T_1274b_row25_col3" class="data row25 col3" >advanced</td>
      <td id="T_1274b_row25_col4" class="data row25 col4" >20</td>
      <td id="T_1274b_row25_col5" class="data row25 col5" >1.0</td>
    </tr>
    <tr>
      <td id="T_1274b_row26_col0" class="data row26 col0" >Q27</td>
      <td id="T_1274b_row26_col1" class="data row26 col1" >8 Company hiring analysis</td>
      <td id="T_1274b_row26_col2" class="data row26 col2" >Role mix of the ten biggest AI employers</td>
      <td id="T_1274b_row26_col3" class="data row26 col3" >advanced</td>
      <td id="T_1274b_row26_col4" class="data row26 col4" >39</td>
      <td id="T_1274b_row26_col5" class="data row26 col5" >0.9</td>
    </tr>
    <tr>
      <td id="T_1274b_row27_col0" class="data row27 col0" >Q28</td>
      <td id="T_1274b_row27_col1" class="data row27 col1" >8 Company hiring analysis</td>
      <td id="T_1274b_row27_col2" class="data row27 col2" >Salaries at companies with enough salary data</td>
      <td id="T_1274b_row27_col3" class="data row27 col3" >intermediate</td>
      <td id="T_1274b_row27_col4" class="data row27 col4" >15</td>
      <td id="T_1274b_row27_col5" class="data row27 col5" >0.5</td>
    </tr>
  </tbody>
</table>



    28 queries | levels: intermediate 13, advanced 11, basic 4 | total query time 36 s
    28 charts saved in visualizations
    
