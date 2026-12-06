# Implementation

## Environment (as built and measured)

Windows 11 (native, no WSL or Docker), 12 logical CPUs, 15.6 GB RAM · Java 8 (Temurin 8u504) · Hadoop 3.3.6 single-node HDFS
(`hdfs://localhost:9000`, replication 1) · Spark 3.5.9 in local mode (`local[6]`, 6 GB driver) · Hive 4.0.1 (CLI, embedded
Derby, MapReduce in local mode) · Python 3.12 virtual environment.

## Phases and what each delivers

| Phase | Deliverable | Main files |
|---|---|---|
| 1 Dataset | dataset selected and profiled (schema, nulls, duplicates, salary and date coverage); pinned snapshot downloaded with a manifest | `scripts/phase1_dataset.py` |
| 2 HDFS | directory tree `/ai-job-analytics/{raw,staging,processed,warehouse,reports}`, raw snapshot uploaded and verified file by file | `scripts/phase2_hdfs_ingest.py` |
| 3 Spark | cleaned and enriched Parquet tables plus a quality report | `spark/ingestion.py`, `preprocessing.py`, `transformation.py`, `export_parquet.py`, `run_phase3.py` |
| 4 Hive | database `ai_job_market`: two external tables, six views, in Hive 4.0.1 and in Spark's catalog | `hive/*.sql`, `spark/hive_catalog.py` |
| 5 SQL | 28 analytical queries over 8 modules and an independent validator | `sql/*.sql`, `spark/run_sql_queries.py`, `spark/validate_queries.py` |
| 6 Dashboard | Jupyter dashboard, 28 charts, data-driven findings | `notebooks/04_ai_job_market_dashboard.ipynb` |
| 7 Finalisation | one-command pipeline, documentation | `scripts/run_pipeline.py`, `scripts/export_dashboard.py`, `docs/` |

## Design decisions

* **Explicit schema plus drift check.** The raw Parquet is read with an explicit schema; the schema inferred from the files is
  compared with it on every run, so upstream changes are reported instead of ignored.
* **No Python UDFs, no Pandas in the processing path.** All transformations are Spark column expressions (regex, higher-order
  functions, map lookups), so the work stays distributed and runs in the JVM. Pandas only receives small query results for charts.
* **Exact prefilter before regexes.** Each skill regex is preceded by a substring test on literals that every match must contain (derived from the pattern itself in `spark/skill_prefilter.py`). The regex still decides every match, so output is identical, and tests prove it. On a synthetic benchmark the skill step was the dominant cost of the transform; re-measure on your own data. Disable with `pipeline.skill_prefilter: false`.
* **Narrow rows before shuffles.** The HTML description is converted once into skills and other features and then dropped,
  so deduplication and later steps move small rows.
* **Every row explains itself.** Salaries get a `salary_status`; locations get a `location_source`; experience gets an
  `experience_source`. Nothing is silently dropped, and the quality report counts each outcome.
* **Heuristics are explicit and measured.** Role, experience, skills, country and AI flag are rules documented in
  `docs/dataset_documentation.md`, covered by hand-computed tests, and their coverage is reported (for example country
  resolution, and the most frequent unresolved location strings in `reports/phase3_unmapped_locations.csv`).
* **Shares, not counts, for trends.** A snapshot contains only open postings, so monthly queries compare each month's share of
  postings and flag the newest month as partial.
* **Two catalogs over one data lake.** Spark 3.5 cannot use a Hive 4.0.1 metastore and embedded Derby allows one connection, so
  Hive and Spark each hold their own catalog, created from the same SQL files, over the same external Parquet files.
* **Portable SQL.** The `hive/` scripts use only syntax shared by Hive 4 and Spark SQL (`DROP VIEW` + `CREATE VIEW`, no cross
  join), so one set of files serves both engines.
* **Reproducibility.** Pinned snapshot and dataset revision, manifest, configuration in `config/`, a one-command runner with a
  log and measured timings.

## Validation

| What | How | Result |
|---|---|---|
| Transformations | `tests/test_phase3_logic.py`: 121 checks with hand-computed expectations and equivalence guards (locations, roles, experience, skills, salary, dates, deduplication, employment type, work mode, end to end) | all pass, also on the Windows/Java 8 machine |
| HDFS ingest | every file's HDFS size compared with the local size; a simulated silent failure was reproduced and fixed | 5/5 files match |
| Phase 3 accounting | raw rows minus duplicates equals final rows; salary statuses add up to the Phase 1 salary rows; date buckets add up | all reconcile (287,579; 39,098 valid + 1,165 other = 40,263) |
| Catalog | tables and views compared with direct Parquet reads (14 checks); Hive CLI counts equal Spark's | pass in both engines |
| SQL results | 29 independent pandas recomputations from the Parquet files cover all 28 queries; medians checked against neighbouring order statistics | all pass on real data |
| Validator sensitivity | three queries were broken on purpose (dropped role, wrong measure, double-counted pairs) | exactly those three were detected |
| Pipeline runner | `tests/test_run_pipeline.py`: failure stops the run, resume, summary file, dry run | pass |

## Measured performance (this machine; your numbers will differ)

| Step | Measured |
|---|---|
| Download of the 251 MB snapshot | about 2 min 19 s |
| Spark session start | 5 s (non-Hive), about 20 s (Hive mode, first start) |
| Distributed read of 295,104 rows with explicit schema (group by source) | 2.5 s |
| Phase 3 transform of 295,104 postings (HTML to features, deduplicate, enrich) | 127.8 s with the skill prefilter (285.6 s in the run just before it was added; 519 s and 746 s in earlier runs of the same code) |
| Phase 3 quality report / Parquet write / verification | 23 s / 7 s / 1.6 s (latest run) |
| 28 Spark SQL queries | 36 s of query time (40 s including startup; Q01 alone is about 15 s of that, the cold start) |
| Hive CLI (MapReduce, local mode) on the same tables | 2-7 s per aggregation (for example the per-source count in 6.7 s) |

## Deviations from the original brief

* **Windows-native** Hadoop, Spark and Hive instead of WSL2 (the environment that existed on the machine); PySpark is taken from
  `%SPARK_HOME%\python`.
* **Dataset:** `edwarddgao/open-apply-jobs`, because the two links in the brief did not point to repositories (see
  `docs/dataset_documentation.md`).
* **Hive:** the installed Hive 4.0.1 runs as a CLI with embedded Derby; Spark uses its own Hive-compatible catalog (see above).
* **28 queries** instead of "approximately 20", because the eight modules needed that many distinct questions.
* **One snapshot**, not a time series; temporal results are therefore shares of open postings, not market trends.
* Machine learning, streaming, orchestration frameworks and web services were deliberately not implemented, as specified.