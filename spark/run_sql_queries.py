from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

import spark_session

spark_session.ensure_pyspark()

from config.spark_config import load_config, resolve
from spark_session import get_spark


DEFAULT_PARAMS = {"min_n_group": 30, "min_n_country": 100, "min_n_company": 20, "min_month_postings": 1000}
META_RE = re.compile(r"^--\s*@(\w+):\s*(.*)$")
RESULT_ROW_LIMIT = 10_000


def parse_queries(sql_dir: Path) -> list[dict]:
    queries: list[dict] = []
    for path in sorted(sql_dir.glob("*.sql")):
        blocks, current = [], None
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("-- @id:"):
                current = []
                blocks.append(current)
            if current is not None:
                current.append(line)
        for block in blocks:
            meta, body = {}, []
            for line in block:
                m = META_RE.match(line.strip())
                if m and not body:
                    meta[m.group(1)] = m.group(2).strip()
                else:
                    body.append(line)
            text = "\n".join(body)
            if ";" not in text:
                raise ValueError(f"{path.name}: query {meta.get('id')} has no terminating ';'")
            meta["sql"] = text[: text.rindex(";")].strip()
            meta["file"] = path.name
            missing = [k for k in ("id", "module", "title", "objective", "question", "level", "viz") if k not in meta]
            if missing:
                raise ValueError(f"{path.name}: query {meta.get('id')} lacks header fields {missing}")
            queries.append(meta)
    ids = [q["id"] for q in queries]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate query ids")
    return queries


def substitute(sql: str, params: dict) -> str:
    for key, value in params.items():
        sql = sql.replace("${" + key + "}", str(value))
    left = re.findall(r"\$\{\w+\}", sql)
    if left:
        raise ValueError(f"unresolved placeholders: {left}")
    return sql


def run_queries(spark, queries: list[dict], params: dict, out_dir: Path) -> tuple[dict, list[dict]]:
    out_dir.mkdir(parents=True, exist_ok=True)
    results, manifest = {}, []
    for q in queries:
        sql = substitute(q["sql"], params)
        t = time.perf_counter()
        try:
            pdf = spark.sql(sql).limit(RESULT_ROW_LIMIT).toPandas()
        except Exception as exc:
            print(f"[FAIL] {q['id']} {q['title']}\n       {type(exc).__name__}: {str(exc)[:600]}")
            raise
        secs = time.perf_counter() - t
        pdf.to_csv(out_dir / f"{q['id']}.csv", index=False, encoding="utf-8-sig")
        results[q["id"]] = pdf
        manifest.append({**{k: q[k] for k in ("id", "module", "title", "objective", "question", "level", "viz", "file")},
                         "sql": sql, "rows": len(pdf), "columns": list(pdf.columns), "seconds": round(secs, 1),
                         "csv": f"{q['id']}.csv"})
        print(f"[OK  ] {q['id']} {q['level']:<12} {len(pdf):>5} rows {secs:5.1f}s  {q['title']}", flush=True)
    return results, manifest


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", help="comma-separated query ids, e.g. Q03,Q06")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--validate", action="store_true", help="compare key results with independent pandas calculations")
    ap.add_argument("--param", action="append", default=[], help="override a placeholder, e.g. --param min_n_group=10")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    queries = parse_queries(resolve(cfg, "sql"))
    if args.only:
        wanted = {x.strip().upper() for x in args.only.split(",")}
        queries = [q for q in queries if q["id"] in wanted]
    if args.list:
        for q in queries:
            print(f"{q['id']:<4} {q['level']:<12} {q['module']:<34} {q['title']}")
        print(f"{len(queries)} queries")
        return

    params = dict(DEFAULT_PARAMS)
    for item in args.param:
        k, v = item.split("=", 1)
        params[k] = int(v)

    t0 = time.perf_counter()
    spark = get_spark(cfg, enable_hive=True, app_name="phase5-sql-analytics")
    spark.sparkContext.setLogLevel("ERROR")
    print(f"[INFO] Spark {spark.version} | {len(queries)} queries | parameters {params}")
    out_dir = resolve(cfg, "reports") / "query_results"
    results, manifest = run_queries(spark, queries, params, out_dir)
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    total = sum(m["seconds"] for m in manifest)
    print(f"\n[OK  ] {len(manifest)} queries in {total:.0f}s of query time ({time.perf_counter() - t0:.0f}s incl. startup)")
    print(f"[OK  ] results: {out_dir}")

    failures = 0
    if args.validate:
        import validate_queries
        print("\n--- validation against independent pandas calculations ---")
        failures = validate_queries.validate(spark, cfg, results, params)
    spark.stop()
    if failures:
        sys.exit(f"PHASE 5 RESULT: FAIL ({failures} validation problem(s))")
    print("PHASE 5 RESULT: PASS" + (" (queries ran; run with --validate to check results)" if not args.validate else ""))


if __name__ == "__main__":
    main()

