
USE ai_job_market;

DROP TABLE IF EXISTS job_postings;   -- external table: removes metadata only, never the HDFS data
CREATE EXTERNAL TABLE job_postings (
  job_key              STRING,
  id                   STRING,
  company_id           STRING,
  company_name         STRING,
  title                STRING,
  title_normalized     STRING,
  role_category        STRING,
  is_ai_title          BOOLEAN,
  is_ai_job            BOOLEAN,
  ai_tech_count        INT,
  experience_level     STRING,
  experience_source    STRING,
  years_exp_min        INT,
  employment_type_std  STRING,
  department           STRING,
  work_mode            STRING,
  is_remote            BOOLEAN,
  location_raw         STRING,
  location_clean       STRING,
  city                 STRING,
  country              STRING,
  location_source      STRING,
  loc_token_count      INT,
  n_locations          INT,
  location_region      STRING,
  posted_date          DATE,
  posted_year          INT,
  posted_month         DATE,
  posted_valid         BOOLEAN,
  snapshot_date        DATE,
  has_description      BOOLEAN,
  description_len      INT,
  skills               ARRAY<STRING>,
  n_skills             INT,
  salary_status        STRING,
  salary_is_valid      BOOLEAN,
  salary_period_std    STRING,
  salary_period_source STRING,
  salary_currency      STRING,
  salary_usd_year_min  DOUBLE,
  salary_usd_year_max  DOUBLE,
  salary_usd_year_mid  DOUBLE,
  apply_url            STRING
)
PARTITIONED BY (source STRING)
STORED AS PARQUET
LOCATION '${hivevar:hdfs_root}/processed/job_postings';

MSCK REPAIR TABLE job_postings;

DROP TABLE IF EXISTS job_skills;   -- external table: removes metadata only, never the HDFS data
CREATE EXTERNAL TABLE job_skills (
  job_key          STRING,
  source           STRING,
  company_id       STRING,
  country          STRING,
  role_category    STRING,
  experience_level STRING,
  is_ai_job        BOOLEAN,
  posted_month     DATE,
  skill            STRING,
  skill_category   STRING
)
STORED AS PARQUET
LOCATION '${hivevar:hdfs_root}/processed/job_skills';
