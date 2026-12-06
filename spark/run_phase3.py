from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

import spark_session

spark_session.ensure_pyspark()

from pyspark import StorageLevel
from pyspark.sql import functions as F

from config.spark_config import hdfs_root, load_config, resolve
import export_parquet as ex
import ingestion
import preprocessing as prep
import transformation as tf
from spark_session import get_spark


def build_pipeline(spark, cfg: dict, in_path: str, sample_fraction: float | None):
    p = cfg["pipeline"]
    skills = tf.load_skills(resolve(cfg, p["skills_file"]))
    fx = tf.load_fx(resolve(cfg, p["fx_file"]))
    ref = tf.load_location_reference(resolve(cfg, p["reference_dir"]))

    raw = ingestion.read_raw(spark, in_path, cfg["dataset"]["snapshot_date"])
    if sample_fraction:
        raw = raw.sample(withReplacement=False, fraction=sample_fraction, seed=42)

    df = prep.clean_strings(raw)
    df = tf.add_text_features(df, skills, int(p["min_description_chars"]), bool(p.get("skill_prefilter", True)))
    df = prep.parse_dates(df, p["posted_valid_min"])
    df = prep.deduplicate(df)
    df = prep.normalize_employment_type(df)
    df = prep.derive_work_mode(df)
    df = tf.add_company_and_keys(df)
    df = tf.classify_roles(df)
    df = tf.derive_experience(df)
    df = tf.add_ai_flags(df)
    df = tf.standardize_locations(df, ref)
    df = tf.normalize_salary(df, fx, p)
    return raw, tf.select_postings_columns(df), skills


def _counts(df, col, limit=50):
    rows = df.groupBy(col).count().orderBy(F.desc("count")).limit(limit).collect()
    return {str(r[col]): r["count"] for r in rows}


def quality_report(spark, raw, final, skills, timings: dict) -> dict:
    total = final.count()
    raw_rows = raw.count()
    rep: dict = {"rows_raw": raw_rows, "rows_final": total, "duplicates_removed": raw_rows - total}
    rep["rows_per_source"] = _counts(final, "source")

    rep["dates"] = {
        "posted_valid": final.filter("posted_valid").count(),
        "posted_missing_or_unparsable": final.filter(F.col("posted_ts").isNull()).count(),
        "posted_out_of_range": final.filter(F.col("posted_ts").isNotNull() & ~F.col("posted_valid")).count(),
    }
    rep["employment_type_std"] = _counts(final, "employment_type_std")
    rep["work_mode"] = _counts(final, "work_mode")
    rep["has_description_by_source"] = {
        r["source"]: {"rows": r["n"], "with_description": r["d"]}
        for r in final.groupBy("source").agg(F.count("*").alias("n"), F.sum(F.col("has_description").cast("int")).alias("d")).collect()
    }

    with_loc = final.filter(F.col("loc_token_count") > 0)
    n_loc, n_ctry = with_loc.count(), with_loc.filter(F.col("country").isNotNull()).count()
    n_region = with_loc.filter(F.col("country").isNull() & F.col("location_region").isNotNull()).count()
    rep["locations"] = {
        "rows_with_location_text": n_loc,
        "country_resolved": n_ctry,
        "country_coverage_pct": round(100 * n_ctry / max(n_loc, 1), 2),
        "region_only": n_region,
        "unresolved": n_loc - n_ctry - n_region,
        "top_regions": _counts(with_loc.filter(F.col("country").isNull() & F.col("location_region").isNotNull()), "location_region", 10),
        "resolved_by": _counts(with_loc.filter(F.col("country").isNotNull()), "location_source"),
        "top_countries": _counts(final.filter(F.col("country").isNotNull()), "country", 25),
        "top_unmapped": _counts(with_loc.filter(F.col("country").isNull() & F.col("location_region").isNull()), "location_raw", 40),
    }

    rep["roles"] = {
        "role_category": _counts(final, "role_category"),
        "is_ai_title": final.filter("is_ai_title").count(),
        "is_ai_job": final.filter("is_ai_job").count(),
    }
    rep["experience"] = {"level": _counts(final, "experience_level"), "source": _counts(final, "experience_source")}

    with_desc = final.filter("has_description")
    n_desc = with_desc.count()
    rep["skills"] = {
        "postings_with_description": n_desc,
        "postings_with_at_least_one_skill": with_desc.filter(F.col("n_skills") > 0).count(),
        "top_skills": {r["skill"]: r["count"] for r in
                       with_desc.select(F.explode("skills").alias("skill")).groupBy("skill").count().orderBy(F.desc("count")).limit(25).collect()},
    }

    valid = final.filter("salary_is_valid")
    q = valid.agg(F.percentile_approx("salary_usd_year_mid", [0.05, 0.25, 0.5, 0.75, 0.95]).alias("q")).collect()[0]["q"]
    rep["salary"] = {
        "status": _counts(final, "salary_status"),
        "valid_rows": valid.count(),
        "valid_by_source_and_period_source": [
            {"source": r["source"], "period_source": r["salary_period_source"], "rows": r["count"]}
            for r in valid.groupBy("source", "salary_period_source").count().collect()],
        "valid_by_currency": _counts(valid, "salary_currency", 15),
        "annual_usd_mid_quantiles_p05_p25_p50_p75_p95": [round(x) for x in q] if q else None,
        "note": "Sanity check only - not an analytical result.",
    }
    rep["timings_seconds"] = {k: round(v, 1) for k, v in timings.items()}
    return rep


def write_unmapped_csv(final, out_path: Path, limit: int = 500) -> None:
    rows = (final.filter((F.col("loc_token_count") > 0) & F.col("country").isNull() & F.col("location_region").isNull())
            .groupBy("location_raw").count().orderBy(F.desc("count")).limit(limit).collect())
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(["location_raw", "postings"])
        w.writerows([[r["location_raw"], r["count"]] for r in rows])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", help="path to a config YAML (default: config/config.yaml)")
    ap.add_argument("--input", help="override the raw snapshot URI")
    ap.add_argument("--output-root", help="override the processed-output root URI")
    ap.add_argument("--sample-fraction", type=float, help="process only this fraction of rows (0-1)")
    ap.add_argument("--dry-run", action="store_true", help="do not write Parquet")
    args = ap.parse_args()

    cfg = load_config(args.config)
    in_path = args.input or ingestion.raw_path(cfg)
    out_root = (args.output_root or f"{hdfs_root(cfg)}/processed").rstrip("/")
    timings: dict[str, float] = {}

    t0 = time.perf_counter()
    spark = get_spark(cfg, app_name="phase3-processing")
    print(f"[INFO] Spark {spark.version} | master={cfg['spark']['master']} | driver_memory={cfg['spark']['driver_memory']}")
    print(f"[INFO] input : {in_path}")
    print(f"[INFO] output: {out_root}")
    timings["spark_startup"] = time.perf_counter() - t0

    schema_diff = ingestion.check_schema(spark, in_path)
    if any(schema_diff.values()):
        print(f"[WARN] schema differs from the explicit schema: {schema_diff}")
    else:
        print("[OK]   inferred Parquet schema == explicit schema")

    t = time.perf_counter()
    raw, final, skills = build_pipeline(spark, cfg, in_path, args.sample_fraction)
    print(f"[INFO] input splits: {raw.rdd.getNumPartitions()} for {spark.sparkContext.defaultParallelism} cores "
          "(far fewer splits than cores means the transform cannot use all cores)")
    final = final.persist(StorageLevel.MEMORY_AND_DISK)
    n_final = final.count()
    timings["transform"] = time.perf_counter() - t
    print(f"[OK]   transformed {n_final:,} postings in {timings['transform']:.0f}s")

    t = time.perf_counter()
    report = quality_report(spark, raw, final, skills, timings)
    timings["quality_report"] = time.perf_counter() - t

    if not args.dry_run:
        t = time.perf_counter()
        postings_uri, skills_uri = f"{out_root}/job_postings", f"{out_root}/job_skills"
        ex.write_parquet(final, postings_uri, partition_by=cfg["pipeline"]["output_partition_col"], files=8)
        job_skills = tf.build_job_skills(final, skills)
        ex.write_parquet(job_skills, skills_uri, files=4)
        timings["write"] = time.perf_counter() - t
        t = time.perf_counter()
        report["verification"] = {
            "job_postings": ex.verify_parquet(spark, postings_uri, n_final, tf.POSTINGS_COLUMNS),
            "job_skills": ex.verify_parquet(spark, skills_uri, job_skills.count(), ["job_key", "skill", "skill_category"]),
        }
        timings["verify"] = time.perf_counter() - t
        for name, v in report["verification"].items():
            print(f"[{'OK' if v['ok'] else 'FAIL'}]   {name}: {v['rows_found']:,} rows, {v['bytes'] / 1e6:,.1f} MB at {v['path']}")
    report["timings_seconds"] = {k: round(v, 1) for k, v in timings.items()}

    reports_dir = resolve(cfg, "reports")
    reports_dir.mkdir(parents=True, exist_ok=True)
    (reports_dir / "phase3_quality_report.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    write_unmapped_csv(final, reports_dir / "phase3_unmapped_locations.csv")
    print(f"[OK]   report: {reports_dir / 'phase3_quality_report.json'}")

    summary = {
        "rows": f"{report['rows_raw']:,} raw -> {report['rows_final']:,} final ({report['duplicates_removed']:,} duplicates removed)",
        "country_coverage_pct": report["locations"]["country_coverage_pct"],
        "ai_jobs": report["roles"]["is_ai_job"],
        "salary_valid": report["salary"]["valid_rows"],
        "seconds": report["timings_seconds"],
    }
    print(json.dumps(summary, indent=2))
    final.unpersist()
    spark.stop()
    if not args.dry_run and not all(v["ok"] for v in report["verification"].values()):
        sys.exit("PHASE 3 RESULT: FAIL (written data did not verify)")
    print("PHASE 3 RESULT: PASS")


if __name__ == "__main__":
    main()

