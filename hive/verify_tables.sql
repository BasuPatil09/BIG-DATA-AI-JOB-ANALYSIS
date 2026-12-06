SET hive.cli.print.header=true;
SET hive.fetch.task.conversion=more;
USE ai_job_market;

SHOW TABLES;
SHOW PARTITIONS job_postings;
SELECT source, COUNT(*) AS n_postings FROM job_postings GROUP BY source;
SELECT COUNT(*) AS job_skills_rows FROM job_skills;
SELECT * FROM v_market_overview;
SELECT * FROM v_role_demand;
