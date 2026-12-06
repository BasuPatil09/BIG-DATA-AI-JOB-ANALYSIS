# Dataset documentation

## Source and licence

* **Dataset:** Hugging Face `edwarddgao/open-apply-jobs`: public job postings collected from company career pages hosted on
  applicant-tracking systems (ATS). The repository holds one Parquet snapshot per day, laid out as
  `data/date=<YYYY-MM-DD>/source=<ats>/part-*.parquet`.
* **Licence:** the packaging of the dataset is MIT-licensed; the job descriptions remain the copyright of the employers.
  This repository therefore does not contain the data. `scripts/phase1_dataset.py download` fetches it and writes
  `data/raw/_manifest.json` with the dataset revision, snapshot date, sources and file sizes.
* **Pinned snapshot:** `2026-11-24` (set in `config/config.yaml`), sources `greenhouse, lever, ashby, rippling, gem`.
  A single snapshot is used because each daily folder is a *full* snapshot of the postings that are open that day; loading
  several days would count the same posting repeatedly.
* **Why not the datasets named in the original brief:** the two links in the brief pointed to the generic Hugging Face index,
  and no repository with those exact names could be found. This dataset is the closest match to "multi-ATS postings"
  (it has no country, experience-level or skill columns; those are derived, see below).

## Raw schema (snapshot 2026-11-24: 295,104 rows, 16 columns)

| Column | Type | Meaning | Missing in the raw data |
|---|---|---|---:|
| `id` | string | posting id (unique per ATS) | 0% |
| `source_slug` | string | company token on the ATS (used as company id) | 0% |
| `title` | string | job title | 0% |
| `apply_url` | string | link to apply | 0% |
| `description_html` | string | job description (HTML; Greenhouse sends it HTML-escaped) | 8.0% (all Rippling) |
| `employment_type` | string | free-text employment type | 62.3% |
| `department` | string | department / team | 0.4% |
| `locations` | list&lt;string&gt; | location strings; no country field | 0% |
| `remote` | boolean | remote flag | 2.9% |
| `posted_at` | string | posting timestamp (several ISO-8601 variants) | 8.0% (all Rippling) |
| `updated_at` | string | last update | 44.8% |
| `salary_min`, `salary_max` | double | advertised salary bounds | 86.4% |
| `salary_currency` | string | ISO currency | 86.4% |
| `salary_period` | string | pay period (Lever only) | 94.4% |
| `source` | string | ATS feed (Hive-style partition column) | 0% |

Raw rows per source: greenhouse 157,589 · ashby 65,024 · lever 43,454 · rippling 23,586 · gem 5,451.
Structured salary exists only for Ashby (36.5% of its raw postings) and Lever (38.0%); Ashby gives no pay period.

## Data quality findings and how the pipeline handles them

| Finding | Handling (Phase 3, `spark/`) |
|---|---|
| 7,525 exact duplicates by (`source`, `id`), all in Rippling | keep the most recently updated row |
| Several date formats; some dates implausible (before 2020 or after the snapshot) | parse all ISO-8601 variants; `posted_valid` flag |
| Rippling has no description and no posting date | kept for role/geography analysis; excluded from skill and trend analysis (`has_description`) |
| `employment_type` has many spellings and is mostly empty | mapped to `Full-time / Part-time / Contract/Temporary / Internship / Other / Unknown` |
| No country, level or skills columns | derived by documented rules (below) |
| Salary sparse, mixed currencies and pay periods, absurd outliers | normalised to annual USD with a `salary_status` for every row (below) |

## Derived columns (processed table `job_postings`)

| Column(s) | Rule |
|---|---|
| `skills`, `n_skills` | regex presence of 26 skills from `config/skills.yaml` in the HTML-stripped description; each skill counted once per posting |
| `ai_tech_count`, `is_ai_title`, `is_ai_job` | AI technologies mentioned (excluding the bare term "AI", which also occurs in boilerplate); `is_ai_job` = AI keyword in the title OR at least 3 distinct AI technologies in the description |
| `role_category` | title keywords in a fixed priority order: Research Scientist > Generative AI > NLP > Computer Vision > Deep Learning > Data Engineer > Data Scientist > Machine Learning Engineer > AI Engineer; other AI-keyword titles = `Other AI/Data`; the rest `Non-AI` |
| `experience_level`, `experience_source` | title keywords first (Executive > Entry > Senior > Junior > Mid; "manager" counts as Mid), else years of experience in the description (0 = Entry, 1-2 Junior, 3-4 Mid, 5+ Senior), else `Unspecified` |
| `country`, `city`, `location_region`, `location_source` | first location only; noise words (office, HQ, remote, ZIP codes) removed; country from a country name, a state/province code, or a known city (`config/reference/`); region-level strings (Europe, EMEA, Worldwide) get `location_region` only |
| `work_mode`, `is_remote` | location text ("Remote", "Hybrid") first, then the remote flag; `False` means "Onsite" (the sources do not label hybrid) |
| `salary_*` | period explicit (Lever) or inferred for Ashby (amount below 300 = hourly, from 20,000 = annual, between = excluded); hourly x 2,080, daily x 260, weekly x 52, monthly x 12; ECB rate of 24 Nov 2026; valid range 5,000 to 2,000,000 USD; `salary_status` in `valid, no_salary, invalid_range, excluded_period, ambiguous_period, unsupported_currency, out_of_bounds` |
| `posted_valid`, `posted_month`, `posted_year` | `posted_valid` only for dates from 2020-01-01 to the snapshot date |

Counts of the processed data (rows per source, country coverage, salary statuses, skill coverage) are written to
`reports/phase3_quality_report.json` by every run and are the authoritative figures. After Phase 3 on this snapshot:
287,579 postings; 39,098 valid salaries (the other 1,165 rows with salary data fail a check such as ambiguous period or
unsupported currency).

## Tables in the warehouse (database `ai_job_market`)

* `job_postings`: external Parquet table over `/ai-job-analytics/processed/job_postings`, partitioned by `source`.
  The timestamp columns `posted_ts` and `updated_ts` are not exposed (Spark stores them as INT96, whose time-zone handling
  differs between Spark and Hive); use `posted_date`, `posted_month`, `posted_year`.
* `job_skills`: external Parquet table with one row per (posting, skill).
* Six analytical views (`v_market_overview`, `v_role_demand`, `v_skill_demand`, `v_company_hiring`, `v_location_analytics`,
  `v_salary_analytics`) defined in `hive/analytical_views.sql`.

## Limitations of the data

* Only postings that are open on the snapshot date; no history, no filled positions.
* Company coverage is whatever uses these ATS products; one country dominates.
* `company_id` is the ATS token: a company on several ATS appears under several tokens, and the same job posted in several
  locations is counted once per posting.
* Salaries are advertised ranges (midpoints), not paid salaries.
