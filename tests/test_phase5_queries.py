from __future__ import annotations

import random
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "tests"), str(ROOT / "spark"), str(ROOT)]

import spark_session

spark_session.ensure_pyspark()

from config.spark_config import load_config, resolve
import export_parquet as ex
import hive_catalog
import ingestion
import run_phase3
import run_sql_queries as rq
import transformation as tf
import validate_queries
from spark_session import get_spark, local_uri
from test_phase3_logic import raw_row

TITLES = ["Senior Machine Learning Engineer", "Data Scientist", "AI Engineer", "Staff Data Engineer", "NLP Research Scientist",
          "Generative AI Engineer", "Computer Vision Engineer", "Deep Learning Engineer", "Research Scientist, Machine Learning",
          "Account Executive", "Software Engineer", "Product Manager", "Director of Data Science", "Junior Data Analyst",
          "Machine Learning Intern", "Customer Success Manager", "AI Product Manager", "Marketing Manager", "Data Engineer II",
          "Principal Software Engineer"]
LOCATIONS = [["Remote"], ["San Francisco"], ["New York, NY"], ["London, United Kingdom"], ["Berlin, Germany"], ["Bengaluru"],
             ["Toronto, ON"], ["Paris, France"], ["Singapore"], ["Sydney, NSW"], ["Austin, TX"], ["Europe"], ["Atlantis"],
             ["Remote - US"], ["Amsterdam"], ["Madrid, Spain"]]
WORDS = ["Python", "SQL", "PyTorch", "TensorFlow", "machine learning", "LLM", "RAG", "Docker", "Kubernetes", "AWS", "Azure",
         "NLP", "deep learning", "Java", "C++", "Spark", "AI", "computer vision", "MLOps", "Pandas"]


def synthetic_rows(n_per_source: int):
    rnd = random.Random(21)
    rows = []
    for src in ("ashby", "greenhouse", "lever", "rippling", "gem"):
        for i in range(n_per_source):
            sal = src in ("ashby", "lever") and rnd.random() < 0.5
            period = rnd.choice(["PER-YEAR-SALARY", "PER-HOUR-WAGE"]) if sal and src == "lever" else None
            base = rnd.uniform(70000, 260000)
            mn = (base / 2080 if period == "PER-HOUR-WAGE" else base) if sal else None
            year, month = rnd.choice([(2025, m) for m in range(6, 13)] + [(2026, m) for m in range(1, 12)] * 3)
            rows.append(raw_row(
                id=f"{src}-{i}", source=src, source_slug=f"co-{rnd.randint(0, 40)}", title=rnd.choice(TITLES),
                locations=rnd.choice(LOCATIONS), remote=rnd.choice([True, False, None]),
                employment_type=rnd.choice(["FullTime", "Contract", "Part Time", None]),
                description_html=None if src == "rippling" else ("<p>" + ", ".join(rnd.sample(WORDS, rnd.randint(1, 7)))
                                                                 + f" {rnd.choice([1, 3, 5, 8])}+ years of experience. " + "text " * 20 + "</p>"),
                posted_at=None if src == "rippling" else f"{year}-{month:02d}-{rnd.randint(1, 20):02d}T10:00:00Z",
                updated_at="2026-11-01T00:00:00Z",
                salary_min=mn, salary_max=None if mn is None else mn * 1.15, salary_currency="USD" if sal else None, salary_period=period))
    return rows


def main() -> None:
    work = ROOT / "data" / "staging" / "phase5_selftest"
    shutil.rmtree(work, ignore_errors=True)
    (work / "root").mkdir(parents=True)

    cfg = load_config()
    cfg["dataset"]["snapshot_date"] = "2026-11-24"
    cfg["hdfs"].update({"uri": "file:///", "root_override": local_uri(work / "root"), "user": None})
    cfg["spark"].update({"master": "local[2]", "driver_memory": "2g", "shuffle_partitions": 4})
    cfg["hive"].update({"metastore_dir": str(work / "meta"), "local_scratch_dir": str(work / "scratch"),
                        "scratch_dir": (work / "hive-scratch").as_posix()})
    root_uri = local_uri(work / "root")
    params = {"min_n_group": 3, "min_n_country": 5, "min_n_company": 3, "min_month_postings": 10}

    spark = get_spark(cfg, app_name="phase5-selftest-data")
    raw_uri = f"{root_uri}/raw/date=2026-11-24"
    spark.createDataFrame(synthetic_rows(900), ingestion.RAW_SCHEMA).write.partitionBy("source").parquet(raw_uri)
    _, final, skills = run_phase3.build_pipeline(spark, cfg, raw_uri, None)
    ex.write_parquet(final, f"{root_uri}/processed/job_postings", partition_by="source", files=2)
    ex.write_parquet(tf.build_job_skills(final, skills), f"{root_uri}/processed/job_skills", files=1)
    print(f"[OK  ] synthetic processed data written ({final.count():,} postings)")
    spark.stop()

    spark = get_spark(cfg, enable_hive=True, app_name="phase5-selftest-sql")
    spark.sparkContext.setLogLevel("ERROR")
    failures = hive_catalog.run_scripts(spark, cfg)
    queries = rq.parse_queries(resolve(cfg, "sql"))
    print(f"[OK  ] parsed {len(queries)} queries from sql/*.sql")
    results, _ = rq.run_queries(spark, queries, params, work / "results")
    empty = [qid for qid, df in results.items() if len(df) == 0]
    if empty:
        print(f"[FAIL] queries returned no rows on the synthetic data: {empty}")
        failures += 1
    print("\n--- validation against independent pandas calculations ---")
    failures += validate_queries.validate(spark, cfg, results, params)
    spark.stop()

    shutil.rmtree(work, ignore_errors=True)
    print()
    if failures:
        sys.exit(f"PHASE 5 SELF-TEST FAILED ({failures} problem(s))")
    print("PHASE 5 SELF-TEST PASSED")


if __name__ == "__main__":
    main()

