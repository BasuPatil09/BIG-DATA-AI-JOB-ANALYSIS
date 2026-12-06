# AI Job Market Intelligence

**A batch big-data pipeline that turns ~295K public ATS job postings into 28 analytical answers about AI hiring demand, skills, salaries, geography and employers, built on Hadoop (HDFS), Spark SQL and Hive.**

![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-66CCFF?logo=apachehadoop&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5.9-E25A1C?logo=apachespark&logoColor=white)
![Hive](https://img.shields.io/badge/Hive-4.0.1-FDEE21?logo=apachehive&logoColor=black)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Jupyter](https://img.shields.io/badge/Jupyter-Dashboard-F37626?logo=jupyter&logoColor=white)
![Platform](https://img.shields.io/badge/Platform-Windows%2011%20(native)-0078D6?logo=windows&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

---

## Table of Contents

1. [Overview](#1-overview)
2. [Headline Results](#2-headline-results)
3. [Architecture](#3-architecture)
4. [Analytical Coverage](#4-analytical-coverage)
5. [Data and Methodology](#5-data-and-methodology)
6. [Quality Assurance and Testing](#6-quality-assurance-and-testing)
7. [Repository Structure](#7-repository-structure)
8. [Getting Started](#8-getting-started)
9. [Usage](#9-usage)
10. [Reproducibility](#10-reproducibility)
11. [Known Limitations](#11-known-limitations)
12. [Troubleshooting](#12-troubleshooting)
13. [Data Licensing](#13-data-licensing)
14. [Author](#14-author)
15. [Citation](#15-citation)
16. [License](#16-license)

---

## 1. Overview

The project downloads a public dataset of job postings collected from applicant tracking systems (ATS), stores it in HDFS, cleans and enriches it with Spark, registers the result as Hive tables, answers **28 analytical questions in Spark SQL**, and presents the findings in a Jupyter dashboard.

The whole workflow runs end to end from a single command, and every report in the repository (dashboard and written findings) is **generated from the Spark SQL results**. The only recorded (not computed) figures are the raw-snapshot missing-value percentages in the notebook's section B, measured once in Phase 1.

### Key features

- **End-to-end batch pipeline:** dataset download, HDFS ingestion, Spark transformation, Hive/Spark catalog, SQL analytics, dashboard and report.
- **One-command, resumable runner:** nine named stages with `--from`, `--only`, `--list` and `--dry-run`, plus a per-stage timing summary.
- **28 analytical queries** in eight thematic SQL modules, each with a stated objective and business question.
- **Two catalogs over the same Parquet files:** Hive 4.0.1 tables and views, and Spark's own Hive-compatible catalog running the same SQL files.
- **Verified at every phase:** HDFS file sizes, hand-computed transformation checks, catalog self-tests, and independent pandas validation of all 28 queries.
- **Native Windows 11 setup:** no WSL, no Docker.

---

## 2. Headline Results

Snapshot date: **2026-11-24**

| Metric | Value |
|---|---|
| Postings analysed | **287,579** (from 295,104 raw rows; 7,525 exact duplicates removed) |
| AI-related postings | **16,359** (5.7%) |
| Most demanded target role | **AI Engineer** (4,907 postings) |
| Most mentioned skill | **Python** (12.8% of postings with a description) |
| Median advertised salary | **$145,000 per year** (n = 39,098 valid salaries, 13.6% of postings) |

The full dashboard is [`reports/04_ai_job_market_dashboard.html`](reports/04_ai_job_market_dashboard.html) and the written findings are in [`docs/results.md`](docs/results.md).

### Dashboard preview

| | |
|---|---|
| ![Role demand](visualizations/q03_role_demand.png) | ![Top skills](visualizations/q06_top_skills.png) |
| ![Salary distribution](visualizations/q09_salary_distribution.png) | ![AI technology demand](visualizations/q22_ai_technology_demand.png) |

---

## 3. Architecture

```mermaid
flowchart LR
    A["Hugging Face dataset"] --> B["HDFS /raw"]
    B --> C["Spark: clean, deduplicate, enrich"]
    C --> D["HDFS /processed (Parquet)"]
    D --> E["Hive 4.0.1 tables + views"]
    D --> F["Spark SQL catalog (same SQL files)"]
    F --> G["28 Spark SQL queries"]
    G --> H["CSV results"]
    H --> I["Jupyter dashboard"]
```

| Layer | Technology | Location |
|---|---|---|
| Storage | HDFS 3.3.6 | `/ai-job-analytics/{raw,staging,processed,warehouse,reports}` |
| Processing | Spark 3.5.9 / PySpark | `spark/` |
| Analytics | Spark SQL | `sql/` (28 queries), `spark/run_sql_queries.py` |
| Warehouse | Hive 4.0.1 and Spark's own Hive-compatible catalog | `hive/`, `spark/hive_catalog.py` |
| Presentation | Jupyter, Matplotlib, Seaborn | `notebooks/` |

### Design notes

- **Parquet as the contract.** Spark writes the processed layer once; both catalogs sit on top of the same files.
- **Separate catalogs by necessity.** Spark 3.5 cannot use a Hive 4.0.1 metastore, so Hive and Spark each keep their own catalog over the same Parquet data. The Hive part is optional; Spark's catalog does not need Hive installed.
- **Exact prefilter before the skill regexes.** Skill extraction was the most expensive step of Phase 3. Each skill regex is now preceded by a substring test on literals that every match must contain (derived from the pattern itself, see `spark/skill_prefilter.py`). The regex still decides every match, and tests prove the output is identical. On the author's machine (Spark `local[6]`) the Phase 3 transform of 295,104 postings dropped from 285.6 s to 127.8 s with identical row counts and metrics.
- **Generated, not hand-written, reporting.** Query results are exported as CSV, and the dashboard and `docs/results.md` are produced from them.

More detail: [Architecture](docs/architecture.md) · [Implementation](docs/implementation.md) · [Dataset documentation](docs/dataset_documentation.md)

---

## 4. Analytical Coverage

The 28 queries are organised into eight SQL modules in [`sql/`](sql/). Each query carries its objective and the business question it answers. Results are written to `reports/query_results/` as `Q01.csv` to `Q28.csv`.

| Module | Theme |
|---|---|
| `01_job_overview.sql` | Overview and data completeness |
| `02_job_roles.sql` | Role demand and role trends |
| `03_skills_analysis.sql` | Skill demand, skill pairs, skills by role |
| `04_salary_analysis.sql` | Salary distribution and breakdowns by role, experience, country and employment type |
| `05_geographic_analysis.sql` | Country and city demand, work mode |
| `06_experience_analysis.sql` | Experience-level distribution |
| `07_ai_technology_trends.sql` | AI technology demand and trends |
| `08_company_analysis.sql` | Top AI employers, employer role mix, company salaries |

---

## 5. Data and Methodology

### Source

Hugging Face dataset [`edwarddgao/open-apply-jobs`](https://huggingface.co/datasets/edwarddgao/open-apply-jobs): public postings collected from company career pages. The snapshot used here is dated 2026-11-24 and covers five ATS products: Ashby, Gem, Greenhouse, Lever and Rippling.

### Processing

1. **Ingest:** raw Parquet files are copied to HDFS `/raw`, and every file size is verified.
2. **Clean and deduplicate:** 7,525 exact duplicates are removed (295,104 raw rows to 287,579).
3. **Enrich:** role, experience level, skills, country and the AI flag are derived with rule-based, documented heuristics.
4. **Normalise salaries:** currencies are converted with one ECB reference date (24 Nov 2026, see `config/fx_rates_usd.csv`), and hourly pay is annualised at 2,080 hours.
5. **Persist:** the result is written to HDFS `/processed` as Parquet and registered as tables and views.

### Configuration-driven reference data

Skill definitions live in `config/skills.yaml`, and location lookups (countries, states, cities, regions, ISO-2 codes) live in `config/reference/`. Reference data is built with `tools/build_reference_data.py`, and the Hive DDL is generated with `tools/generate_hive_ddl.py`.

---

## 6. Quality Assurance and Testing

Each phase has an explicit pass condition, and the test suite runs without needing HDFS where possible.

| Test | What it verifies |
|---|---|
| `tests/test_phase3_logic.py` | 121 checks of the Spark transformations: hand-computed expectations plus guards proving the skill prefilter changes no result and that padded reference CSVs cannot break the loaders (no HDFS needed) |
| `tests/test_phase4_catalog.py` | Tables and views on local disk through Spark's Hive mode |
| `tests/test_phase5_queries.py` | All 28 queries on synthetic data, with independent pandas validation |
| `tests/test_run_pipeline.py` | The pipeline runner's own logic |

```powershell
python tests\test_phase3_logic.py
python tests\test_phase4_catalog.py
python tests\test_phase5_queries.py
python tests\test_run_pipeline.py
```

The ingestion and Spark phases also produce `PHASE 2 RESULT: PASS` and `PHASE 3 RESULT: PASS`, together with `reports/phase3_quality_report.json`.

---

## 7. Repository Structure

```text
BIG-DATA-AI-JOB-ANALYSIS/
├── config/
│   ├── reference/                       # reference data (countries, states, cities, regions)
│   │   ├── cities.csv
│   │   ├── countries.csv
│   │   ├── iso2.csv
│   │   ├── regions.csv
│   │   └── states.csv
│   ├── config.yaml
│   ├── config.local.yaml                # per-machine overrides, git-ignored (not in the repository)
│   ├── fx_rates_usd.csv
│   ├── skills.yaml
│   └── spark_config.py
├── data/                                # contents git-ignored; raw data is not committed
│   ├── raw/
│   │   ├── data/
│   │   │   └── date=2026-11-24/
│   │   │       └── source={ashby,gem,greenhouse,lever,rippling}/part-0.parquet
│   │   └── _manifest.json               # exact dataset revision
│   ├── staging/
│   │   ├── hive-local-scratch/
│   │   └── spark-tmp/
├── docs/
│   ├── results_files/                   # generated result charts (results_*.png)
│   ├── architecture.md
│   ├── dataset_documentation.md
│   ├── implementation.md
│   └── results.md                       # generated
├── hive/
│   ├── analytical_views.sql
│   ├── create_database.sql
│   ├── create_tables.sql
│   └── verify_tables.sql
├── notebooks/
│   └── 04_ai_job_market_dashboard.ipynb
├── reports/                             # generated
│   ├── query_results/
│   │   ├── manifest.json
│   │   └── Q01.csv ... Q28.csv          # one CSV per query
│   ├── 04_ai_job_market_dashboard.html
│   ├── phase3_quality_report.json
│   └── phase3_unmapped_locations.csv
├── scripts/
│   ├── phase1_dataset.py
│   ├── phase2_hdfs_ingest.py
│   ├── dashboard.css                    # styles of the plain white dashboard page and of the notebook cards
│   ├── export_dashboard.py              # runs the notebook once, writes HTML + docs/results.md
│   └── run_pipeline.py                  # one-command run
├── spark/
│   ├── export_parquet.py
│   ├── hive_catalog.py
│   ├── ingestion.py
│   ├── preprocessing.py
│   ├── run_phase3.py
│   ├── run_sql_queries.py
│   ├── skill_prefilter.py               # exact substring prefilter in front of the skill regexes
│   ├── spark_session.py
│   ├── transformation.py
│   └── validate_queries.py
├── sql/                                 # the 28 analytical queries
│   ├── 01_job_overview.sql
│   ├── 02_job_roles.sql
│   ├── 03_skills_analysis.sql
│   ├── 04_salary_analysis.sql
│   ├── 05_geographic_analysis.sql
│   ├── 06_experience_analysis.sql
│   ├── 07_ai_technology_trends.sql
│   └── 08_company_analysis.sql
├── tests/
│   ├── test_phase3_logic.py
│   ├── test_phase4_catalog.py
│   ├── test_phase5_queries.py
│   └── test_run_pipeline.py
├── tools/
│   ├── build_reference_data.py
│   └── generate_hive_ddl.py
├── visualizations/                      # generated charts (q02 ... q28 *.png)
├── .gitattributes
├── .gitignore
├── LICENSE
├── README.md
└── requirements.txt
```

---

## 8. Getting Started

### Prerequisites

Windows 11, native (no WSL or Docker).

| Component | Requirement |
|---|---|
| Java | Java 8 (Temurin 8u371 or newer), with `JAVA_HOME` set to a path **without spaces** (8.3 short path) |
| Hadoop | 3.3.6, with `winutils.exe` and `hadoop.dll` in `%HADOOP_HOME%\bin`; single-node HDFS at `hdfs://localhost:9000` |
| Spark | 3.5.9 (`SPARK_HOME`) |
| Python | 3.12 virtual environment |
| Hive *(optional)* | Apache Hive 4.0.1, only for the Hive CLI part |
| Hardware | 16 GB RAM recommended (Spark driver: 6 GB); about 20 GB free disk |

> **Important:** keep the project and all tools in folders **without spaces**. A space in the project folder name made Spark's Hive catalog stage fail on Windows (the path is passed to the JVM as a space-separated option).

### Installation

```powershell
git clone https://github.com/BasuPatil09/BIG-DATA-AI-JOB-ANALYSIS.git
cd BIG-DATA-AI-JOB-ANALYSIS
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Check the installation (needs Spark, but no HDFS and no data):

```powershell
python scripts\run_pipeline.py --only tests
```

Expected: `ALL PHASE 3 LOGIC CHECKS PASSED` and `PIPELINE RESULT: PASS`.

### Configuration

Edit `config/config.yaml` (machine-specific values go in `config/config.local.yaml`, see below):

| Setting | Value | Purpose |
|---|---|---|
| `dataset.snapshot_date` | `"2026-11-24"` | Pins the dataset snapshot |
| `hdfs.user` | `<simple name>` | Required only if your Windows user name contains a space, for Spark's Hive mode. Put it in the git-ignored `config/config.local.yaml` (`hdfs: {user: <simple name>}`), which is merged over `config.yaml`, so nothing personal is committed |

---

## 9. Usage

### Run everything with one command

HDFS must be running first:

```powershell
start-dfs.cmd
python scripts\run_pipeline.py
```

The runner executes, in order: `tests`, `env`, `download`, `ingest`, `phase3`, `catalog`, `verify`, `queries`, and `dashboard` (executes the notebook once and writes both the HTML dashboard and `docs/results.md`).

After a successful run, the results are here:

| What | Where |
|---|---|
| Dashboard (a single HTML file; open it in a browser) | `reports/04_ai_job_market_dashboard.html` |
| Written findings with charts | `docs/results.md` |
| Individual charts | `visualizations/` |
| The 28 query results as CSV, plus a manifest with timings | `reports/query_results/` |
| Data-quality report of the cleaning step | `reports/phase3_quality_report.json` |
| Processed tables (Parquet) | HDFS: `/ai-job-analytics/processed/` |

The first run downloads the 251 MB dataset snapshot (about 2 min 19 s on the author's connection) and uploads it to HDFS, so it takes longer than later runs. The runner checks that the needed Python packages are installed before it starts, and stops with a clear message if one is missing.

| Option | Description |
|---|---|
| `--from <stage>` | Resume from a given stage after a failure |
| `--only <stage>` | Run a single stage |
| `--with-selftests` | Also run the Phase 4 and Phase 5 self-tests first |
| `--list` | List the stages |
| `--dry-run` | Print the commands without running them |

Output is logged to `reports/pipeline_run.log`, and the measured time of every stage is written to `reports/pipeline_run_summary.json`.

From `phase3` onward the stages took about 285 s in total on the author's machine (phase3 171 s, catalog 14 s, verify 30 s, queries 51 s, dashboard 19 s; measured in separate runs). Download and ingest depend on your network and disk.

### Run phase by phase

| Phase | Command | Success looks like |
|---|---|---|
| 1. Dataset | `python scripts\phase1_dataset.py list` / `download` / `profile` | Files plus `data\raw\_manifest.json`; profile report |
| 2. HDFS | `python scripts\phase2_hdfs_ingest.py check`, then `ingest` | `PHASE 2 RESULT: PASS` (every file size verified) |
| 3. Spark | `python spark\run_phase3.py` | `PHASE 3 RESULT: PASS`, `reports\phase3_quality_report.json` |
| 4. Hive | `python spark\hive_catalog.py setup`, then `verify`; Hive CLI: see [docs/architecture.md](docs/architecture.md) | `PHASE 4 SPARK-SIDE RESULT: PASS`; same counts in Hive |
| 5. SQL | `python spark\run_sql_queries.py --validate` | 28 queries, all validation checks `[OK]` |
| 6. Dashboard | Open `notebooks\04_ai_job_market_dashboard.ipynb` and Run All | Charts in `visualizations\` |

### Export the dashboard for sharing

```powershell
python scripts\export_dashboard.py
```

This executes the notebook once and writes both `reports\04_ai_job_market_dashboard.html` and `docs\results.md`. The HTML is a single self-contained, plain white page (one centred column, no scripts, nothing loaded from the internet). Its look is defined in `scripts\dashboard.css`.

---

## 10. Reproducibility

- **Pinned snapshot:** `dataset.snapshot_date` fixes the data version, and the exact dataset revision is recorded in `data/raw/_manifest.json`.
- **Fixed exchange rates:** one ECB reference date (24 Nov 2026); the provenance of each rate is listed in `config/fx_rates_usd.csv`.
- **Verified ingestion:** every file copied to HDFS is checked by size.
- **Auditable runs:** `reports/pipeline_run.log` and `reports/pipeline_run_summary.json` capture the log and the time of every stage.
- **Validated environment:** Python 3.12, Spark 3.5.9, pandas 3.1.2, numpy 2.5.5, pyarrow 26.0.1, huggingface_hub 2.6.0, matplotlib 3.11.2. To record the exact versions of your own run, use `pip freeze > requirements.lock.txt`.
- **Generated outputs:** dashboard and written findings are rebuilt from the Spark SQL results on every run.

---

## 11. Known Limitations

- **Sampling scope.** The data is one daily snapshot of *open* postings from five ATS products, heavily weighted to the United States. It is not a sample of the whole labour market, and month-to-month volumes reflect survivorship, not market growth, so only shares are compared.
- **Salary coverage.** Salary data exists only in two ATS feeds (13.6% of postings). Ashby pay periods are inferred, hourly pay is annualised at 2,080 hours, and currencies use a single ECB reference date (24 Nov 2026).
- **Heuristic labels.** Role, experience level, skills, country and the AI flag are rule-based, documented heuristics, not ground-truth labels.
- **Separate catalogs.** Spark 3.5 cannot use a Hive 4.0.1 metastore, so Hive and Spark keep separate catalogs over the same Parquet files.

---

## 12. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `Connection refused` on `localhost:9000` | HDFS is not running. Run `start-dfs.cmd`; `jps` must then show NameNode and DataNode. |
| `Could not locate executable ...winutils.exe` | `HADOOP_HOME` is wrong, or `winutils.exe` / `hadoop.dll` is missing in `%HADOOP_HOME%\bin`. |
| `Another instance of Derby may have already booted the database` | Another Spark session (script or notebook) is still running. Close it. |
| `Permission denied` creating the warehouse folder | Run `hdfs dfs -chmod -R 777 /ai-job-analytics` once. |
| `ModuleNotFoundError: No module named 'distutils'` in the `queries` stage | A fresh Python 3.12 venv lacks `setuptools`, which PySpark 3.5 needs for `toPandas()`. Run `pip install -r requirements.txt` (it now lists `setuptools`). `run_pipeline.py` checks this before starting. |
| Errors with spaces in a path or user name | Move the project to a path without spaces and set `hdfs.user` in `config/config.local.yaml`. |
| `hdfs dfs -put` splits a `date=...` folder | `hdfs.cmd` splits unquoted arguments at `=`. Use `scripts\phase2_hdfs_ingest.py`, which quotes them. |
| `PySpark and Spark versions differ` | Use the Spark install's own Python files (do not `pip install pyspark`) or install the matching version. |
| `SUCCESS: The process with PID ... terminated` lines at exit | Harmless Windows cleanup output from Spark. |

---

## 13. Data Licensing

- **Dataset:** Hugging Face `edwarddgao/open-apply-jobs` (public postings collected from company career pages). The dataset packaging is MIT-licensed; the job descriptions remain the copyright of the employers, so **raw data is not committed**. `data/` is git-ignored.
- **Exchange rates:** ECB euro reference rates of 24 November 2026. `config/fx_rates_usd.csv` lists the provenance of each rate.

---

## 14. Author

**Basu Patil**

- GitHub: [`@BasuPatil09`](https://github.com/BasuPatil09)
- Questions and bug reports: [open an issue](https://github.com/BasuPatil09/BIG-DATA-AI-JOB-ANALYSIS/issues)

Contributions are welcome: please open an issue first for larger changes, and run `python scripts\run_pipeline.py --only tests` before sending a pull request.

---

## 15. Citation

If you use this project in your work, please cite it:

```bibtex
@software{ai_job_market_intelligence,
  author = {Patil, Basu},
  title  = {AI Job Market Intelligence: Large-Scale Job-Market Analytics with Hadoop, Spark SQL and Hive},
  year   = {2026},
  url    = {https://github.com/BasuPatil09/BIG-DATA-AI-JOB-ANALYSIS}
}
```

---

## 16. License

The project code is released under the [MIT License](LICENSE).

The license of the *code* is separate from the dataset terms described in [Data Licensing](#13-data-licensing).