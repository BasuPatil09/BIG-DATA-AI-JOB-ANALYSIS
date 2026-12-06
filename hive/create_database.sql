
CREATE DATABASE IF NOT EXISTS ai_job_market
COMMENT 'AI Job Market Intelligence - tables over the Parquet files written by the Spark pipeline'
LOCATION '${hivevar:hdfs_root}/warehouse/ai_job_market.db';
