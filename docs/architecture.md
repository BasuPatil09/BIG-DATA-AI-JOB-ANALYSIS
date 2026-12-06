# Architecture: HDFS, Hive and Spark SQL

```
Hugging Face dataset (edwarddgao/open-apply-jobs, snapshot 2026-11-24)
        |  scripts/phase1_dataset.py  (download, manifest)
        v
HDFS  /ai-job-analytics/raw/date=2026-11-24/source=<ats>/part-0.parquet
        |  spark/run_phase3.py  (clean, deduplicate, enrich)
        v
HDFS  /ai-job-analytics/processed/job_postings/source=<ats>/...   (287,579 rows)
      /ai-job-analytics/processed/job_skills/...                  (320,416 rows)
        |                                   |
        | Hive 4.0.1 CLI (own Derby          | Spark 3.5.9 (own Hive-compatible catalog,
        | metastore, <hive install dir>)           | Derby under data\staging\spark-metastore)
        v                                   v
   database ai_job_market              database ai_job_market
   2 external tables + 6 views         2 external tables + 6 views   <- same .sql files in hive/
        \_____________________  same Parquet files  _____________________/
                                  Jupyter notebooks use Spark SQL
```

## How the three layers relate

* **HDFS** stores the data. Everything analytical lives as Parquet files under `/ai-job-analytics`.
* **A Hive table is metadata**: a schema, a format (Parquet) and a `LOCATION`. The tables here are
  `EXTERNAL`, so dropping one never deletes data. The `source=<ats>` sub-folders are Hive *partitions*;
  `MSCK REPAIR TABLE` registers them.
* **Spark SQL is the analytical engine.** It reads the same Parquet files, either through its own catalog
  (`ai_job_market.job_postings`) or directly by path.

## Why there are two catalogs

Spark 3.5's built-in Hive client supports metastore versions up to 3.1.x, so it cannot use the Hive **4.0.1**
metastore, and Hive's embedded Derby allows only one connection at a time. Therefore each engine keeps its own
metastore. They stay consistent because both are only *descriptions* of the same HDFS files, created from the same
`hive/*.sql` scripts. `python spark/hive_catalog.py verify` proves the Spark side matches a direct Parquet read;
`hive/verify_tables.sql` shows the Hive side with the same expected numbers.

## Running the scripts in the Hive 4.0.1 CLI

```
<hive install dir>\start-hive.cmd
hive> SET hivevar:hdfs_root=hdfs://localhost:9000/ai-job-analytics;
hive> source <project dir>/hive/create_database.sql;
hive> source <project dir>/hive/create_tables.sql;
hive> source <project dir>/hive/analytical_views.sql;
hive> source <project dir>/hive/verify_tables.sql;
```

Use forward slashes in `source` paths. The scripts are re-runnable (DROP + CREATE; external tables keep their data).

## Running the same scripts through Spark SQL

```
python spark\hive_catalog.py setup      # create database, tables, views in Spark's catalog
python spark\hive_catalog.py verify     # compare with independent DataFrame calculations
python spark\hive_catalog.py query "SELECT * FROM v_role_demand ORDER BY n_postings DESC"
```

## Permissions

HDFS files are written by the Windows user (owner = your Windows account, mode 755). Hive and Spark's Hive mode run as the
HDFS user from `hdfs.user` (`HADOOP_USER_NAME`), who needs write access to `/ai-job-analytics/warehouse` for the database
directory: `hdfs dfs -chmod -R 777 /ai-job-analytics` (once). the `hdfs: {user: ...}` entry in `config/config.local.yaml` makes Spark's
Hive mode use that identity.

## Limits to remember

* Embedded Derby = one session at a time per catalog: stop other Spark/Hive sessions before starting one.
* `percentile_approx` (medians in the views) is approximate and may differ slightly between Hive and Spark.
* Timestamp columns `posted_ts` / `updated_ts` are not exposed in the Hive tables (Spark writes INT96, whose time-zone
  handling differs between engines); use `posted_date`, `posted_month`, `posted_year`.
* Hive runs MapReduce in local mode here; heavy aggregations are slower than in Spark. Use Spark SQL for analytics.
