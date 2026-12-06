from __future__ import annotations

import random
import re
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "tests"), str(ROOT / "spark"), str(ROOT)]

import spark_session

spark_session.ensure_pyspark()

from config.spark_config import load_config
import export_parquet as ex
import hive_catalog
import ingestion
import run_phase3
import transformation as tf
from spark_session import get_spark, local_uri
from test_phase3_logic import raw_row


def lint_sql() -> int:
    try:
        import sqlglot
    except ImportError:
        print("[SKIP] HiveQL lint (pip install sqlglot to enable)")
        return 0
    bad = 0
    for f in sorted((ROOT / "hive").glob("*.sql")):
        text = re.sub(r"\$\{hivevar:hdfs_root\}", "hdfs://x/y", f.read_text(encoding="utf-8"))
        text = "\n".join(line.split("--")[0] for line in text.splitlines())
        for stmt in (s.strip() for s in text.split(";") if s.strip()):
            if stmt.split()[0].upper() in ("SET", "SHOW", "MSCK", "USE"):
                continue
            try:
                sqlglot.parse_one(stmt, read="hive")
            except Exception as exc:
                bad += 1
                print(f"[FAIL] HiveQL lint {f.name}: {stmt[:60]!r} -> {str(exc)[:100]}")
    print(f"[{'OK  ' if not bad else 'FAIL'}] HiveQL lint of hive/*.sql")
    return bad


def synthetic_rows(n_per_source: int = 120):
    rnd = random.Random(5)
    titles = ["Senior Machine Learning Engineer", "Data Scientist", "Account Executive", "AI Engineer", "Software Engineer",
              "Data Engineer II", "Generative AI Engineer", "Director of Data Science"]
    locs = [["Remote"], ["San Francisco"], ["New York, NY"], ["London, United Kingdom"], ["Berlin, Germany"], ["Bengaluru"], ["Europe"]]
    words = ["Python", "SQL", "PyTorch", "machine learning", "LLM", "Docker", "AWS", "Spark"]
    rows = []
    for src in ("ashby", "greenhouse", "lever"):
        for i in range(n_per_source):
            sal = src != "greenhouse" and rnd.random() < 0.4
            rows.append(raw_row(
                id=f"{src}-{i}", source=src, source_slug=f"co-{i % 15}", title=rnd.choice(titles), locations=rnd.choice(locs),
                remote=rnd.choice([True, False, None]), employment_type=rnd.choice(["FullTime", "Contract", None]),
                description_html="<p>" + ", ".join(rnd.sample(words, 4)) + f" {rnd.choice([3, 5, 8])}+ years of experience. " + "text " * 20 + "</p>",
                posted_at=f"2026-10-{rnd.randint(1, 28):02d}T10:00:00Z",
                salary_min=float(rnd.randint(70, 220) * 1000) if sal else None, salary_max=float(rnd.randint(230, 300) * 1000) if sal else None,
                salary_currency="USD" if sal else None, salary_period="PER-YEAR-SALARY" if sal and src == "lever" else None))
    return rows


def main() -> None:
    failures = lint_sql()
    work = ROOT / "data" / "staging" / "phase4_selftest"
    shutil.rmtree(work, ignore_errors=True)
    (work / "root").mkdir(parents=True)

    cfg = load_config()
    cfg["dataset"]["snapshot_date"] = "2026-11-24"
    cfg["hdfs"].update({"uri": "file:///", "root_override": local_uri(work / "root"), "user": None})
    cfg["spark"].update({"master": "local[2]", "driver_memory": "1g", "shuffle_partitions": 4})
    cfg["hive"].update({"metastore_dir": str(work / "meta"), "local_scratch_dir": str(work / "scratch"),
                        "scratch_dir": (work / "hive-scratch").as_posix()})
    root_uri = local_uri(work / "root")


    spark = get_spark(cfg, app_name="phase4-selftest-data")
    raw_uri = f"{root_uri}/raw/date=2026-11-24"
    spark.createDataFrame(synthetic_rows(), ingestion.RAW_SCHEMA).write.partitionBy("source").parquet(raw_uri)
    _, final, skills = run_phase3.build_pipeline(spark, cfg, raw_uri, None)
    ex.write_parquet(final, f"{root_uri}/processed/job_postings", partition_by="source", files=2)
    ex.write_parquet(tf.build_job_skills(final, skills), f"{root_uri}/processed/job_skills", files=1)
    print(f"[OK  ] synthetic processed data written ({final.count()} postings)")
    spark.stop()


    spark = get_spark(cfg, enable_hive=True, app_name="phase4-selftest-hive")
    spark.sparkContext.setLogLevel("ERROR")
    if spark.conf.get("spark.sql.catalogImplementation") != "hive":
        print("[FAIL] Spark did not start with Hive support")
        failures += 1
    failures += hive_catalog.run_scripts(spark, cfg)
    if not failures:
        failures += hive_catalog.verify(spark, cfg)
    spark.stop()

    shutil.rmtree(work, ignore_errors=True)
    print()
    if failures:
        sys.exit(f"PHASE 4 SELF-TEST FAILED ({failures} problem(s))")
    print("PHASE 4 SELF-TEST PASSED")


if __name__ == "__main__":
    main()

