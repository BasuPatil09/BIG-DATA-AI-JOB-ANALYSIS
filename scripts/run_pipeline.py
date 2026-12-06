from __future__ import annotations

import argparse
import importlib.util
import json
import os
import platform
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

PY = sys.executable


STAGE_MODULES = {
    "download": ["huggingface_hub", "pyarrow", "yaml"],
    "queries": ["pandas", "pyarrow", "yaml", "distutils"],

    "dashboard": ["nbconvert", "nbformat", "ipykernel", "matplotlib", "seaborn", "pandas", "yaml"],
}
PIP_NAME = {"yaml": "pyyaml", "distutils": "setuptools"}


def preflight(selected: list[str]) -> list[str]:
    needed = {m for stage in selected for m in STAGE_MODULES.get(stage, [])}
    return sorted({PIP_NAME.get(m, m) for m in needed if importlib.util.find_spec(m) is None})


def raw_snapshot_present() -> bool:
    from config.spark_config import load_config
    cfg = load_config()
    date = cfg["dataset"].get("snapshot_date")
    return bool(date) and (ROOT / cfg["paths"]["raw_dir"] / "data" / f"date={date}").exists()


def stages(with_selftests: bool) -> list[tuple[str, str, object]]:
    st: list[tuple[str, str, object]] = [
        ("tests", "Unit tests of the Spark transformations (121 checks, hand-computed and equivalence guards)", [PY, "tests/test_phase3_logic.py"]),
    ]
    if with_selftests:
        st += [("selftest4", "Phase 4 self-test (Hive-style catalog on local disk)", [PY, "tests/test_phase4_catalog.py"]),
               ("selftest5", "Phase 5 self-test (28 queries + validation on synthetic data)", [PY, "tests/test_phase5_queries.py"])]
    st += [
        ("env", "HDFS reachable and healthy", [PY, "scripts/phase2_hdfs_ingest.py", "check"]),
        ("download", "Download the pinned raw snapshot (skipped when already present)",
         lambda: None if raw_snapshot_present() else [PY, "scripts/phase1_dataset.py", "download"]),
        ("ingest", "Upload the raw snapshot to HDFS and verify every file", [PY, "scripts/phase2_hdfs_ingest.py", "ingest"]),
        ("phase3", "Spark: clean, deduplicate and enrich -> processed Parquet in HDFS", [PY, "spark/run_phase3.py"]),
        ("catalog", "Spark SQL / Hive-style catalog: database, tables, views", [PY, "spark/hive_catalog.py", "setup"]),
        ("verify", "Verify the catalog against direct Parquet reads", [PY, "spark/hive_catalog.py", "verify"]),
        ("queries", "Run the 28 Spark SQL queries and validate them independently", [PY, "spark/run_sql_queries.py", "--validate"]),
        ("dashboard", "Execute the dashboard notebook once; export the HTML dashboard and docs/results.md",
         [PY, "scripts/export_dashboard.py"]),
    ]
    return st


def run_stage(cmd: list[str], log) -> int:
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"

    proc = subprocess.Popen(
        cmd,
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert proc.stdout is not None
    for line in proc.stdout:
        sys.stdout.write(line)
        log.write(line)
    return proc.wait()


def run(stage_list: list[tuple[str, str, object]], selected: list[str], dry_run: bool, summary_path: Path, log_path: Path) -> int:
    results: list[dict] = []
    started = datetime.now().isoformat(timespec="seconds")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    failed = None
    with log_path.open("w", encoding="utf-8") as log:
        for name, desc, cmd in stage_list:
            if name not in selected:
                continue
            command = cmd() if callable(cmd) else cmd
            header = f"\n{'=' * 78}\n[{name}] {desc}\n{'=' * 78}"
            print(header, flush=True)
            log.write(header + "\n")
            if command is None:
                print(f"[SKIP] {name}: nothing to do")
                results.append({"stage": name, "status": "skipped", "seconds": 0.0})
                continue
            print("$ " + " ".join(command), flush=True)
            if dry_run:
                results.append({"stage": name, "status": "dry-run", "seconds": 0.0})
                continue
            t0 = time.perf_counter()
            code = run_stage(command, log)
            secs = time.perf_counter() - t0
            results.append({"stage": name, "status": "ok" if code == 0 else "FAILED", "seconds": round(secs, 1), "exit_code": code})
            if code != 0:
                failed = name
                break

    summary = {"started": started, "finished": datetime.now().isoformat(timespec="seconds"), "python": platform.python_version(),
               "platform": platform.platform(), "stages": results,
               "total_seconds": round(sum(r["seconds"] for r in results), 1), "result": "FAILED" if failed else "PASS"}
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(f"\n{'=' * 78}\nPIPELINE SUMMARY (times are measured on this machine)\n{'=' * 78}")
    for r in results:
        print(f"  {r['stage']:<10} {r['status']:<8} {r['seconds']:>8.1f} s")
    print(f"  {'total':<10} {'':<8} {summary['total_seconds']:>8.1f} s")
    if failed:
        print(f"\nPIPELINE RESULT: FAILED at stage '{failed}'. Fix the problem, then resume with:\n"
              f"  python scripts/run_pipeline.py --from {failed}")
        return 1
    print("\nPIPELINE RESULT: PASS" + (" (dry run, nothing executed)" if dry_run else ""))
    return 0


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from", dest="start", help="first stage to run")
    ap.add_argument("--only", help="run only this stage")
    ap.add_argument("--with-selftests", action="store_true", help="also run the Phase 4 and 5 self-tests")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    stage_list = stages(args.with_selftests)
    names = [s[0] for s in stage_list]
    if args.list:
        for name, desc, _ in stage_list:
            print(f"{name:<10} {desc}")
        return
    if args.only:
        if args.only not in names:
            sys.exit(f"unknown stage '{args.only}'. Stages: {', '.join(names)}")
        selected = [args.only]
    elif args.start:
        if args.start not in names:
            sys.exit(f"unknown stage '{args.start}'. Stages: {', '.join(names)}")
        selected = names[names.index(args.start):]
    else:
        selected = names
    if not args.dry_run:
        missing = preflight(selected)
        if missing:
            sys.exit("PREFLIGHT FAILED - Python packages missing for the selected stages: " + ", ".join(missing)
                     + "\nFix: activate the project's .venv, then run  pip install -r requirements.txt"
                     + "\nNothing was run.")
    sys.exit(run(stage_list, selected, args.dry_run, ROOT / "reports" / "pipeline_run_summary.json", ROOT / "reports" / "pipeline_run.log"))


if __name__ == "__main__":
    main()
