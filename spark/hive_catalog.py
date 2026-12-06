from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

import spark_session

spark_session.ensure_pyspark()

from pyspark.sql import functions as F

from config.spark_config import hdfs_root, load_config, resolve
from spark_session import get_spark

SCRIPTS = ["create_database.sql", "create_tables.sql", "analytical_views.sql"]
EXPECTED_VIEWS = ["v_market_overview", "v_role_demand", "v_skill_demand", "v_company_hiring",
                  "v_location_analytics", "v_salary_analytics"]


def split_statements(text: str, root_uri: str) -> list[str]:
    text = text.replace("${hivevar:hdfs_root}", root_uri)
    lines = [ln if "--" not in ln else ln[: ln.index("--")] for ln in text.splitlines()]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def run_scripts(spark, cfg: dict) -> int:
    sql_dir = resolve(cfg, cfg["hive"]["sql_dir"])
    root_uri = hdfs_root(cfg)
    failures = 0
    for name in SCRIPTS:
        stmts = split_statements((sql_dir / name).read_text(encoding="utf-8"), root_uri)
        print(f"--- {name} ({len(stmts)} statements)")
        for stmt in stmts:
            first = " ".join(stmt.split())[:78]
            t = time.perf_counter()
            try:
                spark.sql(stmt)
                print(f"[OK  ] {time.perf_counter() - t:5.1f}s  {first}")
            except Exception as exc:
                failures += 1
                print(f"[FAIL] {first}\n       {type(exc).__name__}: {str(exc)[:500]}")
                return failures
    return failures


class Checker:
    def __init__(self) -> None:
        self.failures = 0

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        print(f"[{'OK  ' if ok else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
        self.failures += int(not ok)


def verify(spark, cfg: dict) -> int:
    db, root_uri = cfg["hive"]["database"], hdfs_root(cfg)
    c = Checker()
    spark.sql(f"USE {db}")

    dbs = [r[0] for r in spark.sql("SHOW DATABASES").collect()]
    c.check(f"database {db} exists", db in dbs)
    tables = {r["tableName"]: r["isTemporary"] for r in spark.sql("SHOW TABLES").collect()}
    c.check("tables job_postings and job_skills exist", {"job_postings", "job_skills"} <= set(tables))
    c.check("all 6 analytical views exist", set(EXPECTED_VIEWS) <= set(tables), str(sorted(set(EXPECTED_VIEWS) - set(tables))) or "")


    direct = spark.read.parquet(f"{root_uri}/processed/job_postings")
    direct_skills = spark.read.parquet(f"{root_uri}/processed/job_skills")
    n_direct, n_cat = direct.count(), spark.table("job_postings").count()
    c.check("job_postings rows: catalog == direct Parquet read", n_direct == n_cat, f"{n_cat:,} vs {n_direct:,}")
    by_src_cat = {r["source"]: r["n"] for r in spark.sql("SELECT source, COUNT(*) AS n FROM job_postings GROUP BY source").collect()}
    by_src_dir = {r["source"]: r["count"] for r in direct.groupBy("source").count().collect()}
    c.check("rows per source (partitions registered): catalog == direct", by_src_cat == by_src_dir, str(dict(sorted(by_src_cat.items()))))
    ns_dir, ns_cat = direct_skills.count(), spark.table("job_skills").count()
    c.check("job_skills rows: catalog == direct", ns_dir == ns_cat, f"{ns_cat:,} vs {ns_dir:,}")


    ov = spark.sql("SELECT * FROM v_market_overview").collect()[0]
    exp = direct.agg(
        F.count("*").alias("total"), F.countDistinct("company_id").alias("companies"), F.countDistinct("country").alias("countries"),
        F.sum(F.col("is_remote").cast("int")).alias("remote"), F.sum(F.col("is_ai_job").cast("int")).alias("ai"),
        F.countDistinct("title_normalized").alias("titles")).collect()[0]
    c.check("v_market_overview == DataFrame aggregates",
            (ov["total_postings"], ov["unique_companies"], ov["countries"], ov["remote_postings"], ov["ai_postings"], ov["unique_job_titles"])
            == (exp["total"], exp["companies"], exp["countries"], exp["remote"], exp["ai"], exp["titles"]),
            f"total={ov['total_postings']:,} companies={ov['unique_companies']:,} countries={ov['countries']} ai={ov['ai_postings']:,}")

    roles_view = {r["role_category"]: r["n_postings"] for r in spark.sql("SELECT * FROM v_role_demand").collect()}
    roles_df = {r["role_category"]: r["count"] for r in direct.groupBy("role_category").count().collect()}
    c.check("v_role_demand == groupBy count", roles_view == roles_df)
    pct = spark.sql("SELECT SUM(pct_of_postings) AS s FROM v_role_demand").collect()[0]["s"]
    c.check("role percentages add up to ~100", abs(float(pct) - 100.0) < 0.1, f"sum={float(pct):.2f}")

    skills_view = {r["skill"]: r["n_postings"] for r in spark.sql("SELECT * FROM v_skill_demand").collect()}
    skills_df = {r["skill"]: r["count"] for r in direct_skills.groupBy("skill").count().collect()}
    c.check("v_skill_demand == groupBy count on job_skills", skills_view == skills_df, f"{len(skills_view)} skills")

    n_comp = spark.sql("SELECT COUNT(*) AS n FROM v_company_hiring").collect()[0]["n"]
    c.check("v_company_hiring has one row per company_id", n_comp == direct.select("company_id").distinct().count(), f"{n_comp:,} companies")

    loc_sum = spark.sql("SELECT SUM(n_postings) AS s FROM v_location_analytics").collect()[0]["s"]
    c.check("v_location_analytics covers every posting with a country", loc_sum == direct.filter(F.col("country").isNotNull()).count(), f"{loc_sum:,}")

    sal = spark.sql("SELECT SUM(n_valid_salaries) AS n FROM v_salary_analytics").collect()[0]["n"]
    c.check("v_salary_analytics counts == valid-salary rows", sal == direct.filter("salary_is_valid").count(), f"{sal:,}")
    avg_view = spark.sql("SELECT ROUND(SUM(avg_salary_usd * n_valid_salaries) / SUM(n_valid_salaries), 0) AS a FROM v_salary_analytics").collect()[0]["a"]
    avg_df = direct.filter("salary_is_valid").agg(F.round(F.avg("salary_usd_year_mid"), 0).alias("a")).collect()[0]["a"]
    c.check("weighted average of view averages == overall average (+/-1 USD from rounding)",
            avg_view is not None and abs(float(avg_view) - float(avg_df)) <= max(1.0, 0.0005 * float(avg_df)), f"{avg_view} vs {avg_df}")

    for v in ("v_role_demand", "v_skill_demand", "v_salary_analytics"):
        print(f"\n--- {v} (top 5)")
        spark.sql(f"SELECT * FROM {v} ORDER BY n_postings DESC" if v != "v_salary_analytics"
                  else f"SELECT * FROM {v} ORDER BY n_valid_salaries DESC").show(5, truncate=False)
    return c.failures


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["setup", "verify", "query"])
    ap.add_argument("sql", nargs="?", help="statement for the 'query' command")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    t0 = time.perf_counter()
    spark = get_spark(cfg, enable_hive=True, app_name=f"phase4-{args.command}")
    print(f"[INFO] Spark {spark.version} with Hive support | catalog implementation: {spark.conf.get('spark.sql.catalogImplementation')}")
    print(f"[INFO] warehouse: {spark.conf.get('spark.sql.warehouse.dir')} | session started in {time.perf_counter() - t0:.1f}s")

    spark.sparkContext.setLogLevel("ERROR")
    failures = 0
    if args.command == "setup":
        failures = run_scripts(spark, cfg)
        print("\nSETUP", "FAILED" if failures else "COMPLETE - now run: python spark\\hive_catalog.py verify")
    elif args.command == "verify":
        failures = verify(spark, cfg)
        print("\nPHASE 4 SPARK-SIDE RESULT:", "FAIL" if failures else "PASS")
    else:
        if not args.sql:
            sys.exit("usage: hive_catalog.py query \"SELECT ...\"")
        spark.sql(f"USE {cfg['hive']['database']}")
        spark.sql(args.sql).show(100, truncate=False)
    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()

