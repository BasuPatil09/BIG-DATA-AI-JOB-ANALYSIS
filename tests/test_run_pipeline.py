from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import run_pipeline as rp

PY = sys.executable
FAKE = [
    ("a", "first", [PY, "-c", "print('stage a ran')"]),
    ("b", "skipped by callable", lambda: None),
    ("c", "fails", [PY, "-c", "import sys; print('stage c failing'); sys.exit(3)"]),
    ("d", "never reached", [PY, "-c", "print('stage d ran')"]),
]
failures = 0


def check(name: str, ok: bool) -> None:
    global failures
    print(f"[{'OK  ' if ok else 'FAIL'}] {name}")
    failures += int(not ok)


with tempfile.TemporaryDirectory() as tmp:
    summary, log = Path(tmp) / "summary.json", Path(tmp) / "run.log"
    code = rp.run(FAKE, ["a", "b", "c", "d"], False, summary, log)
    s = json.loads(summary.read_text())
    check("a failing stage stops the run with exit code 1", code == 1 and s["result"] == "FAILED")
    check("stage d was not executed", [r["stage"] for r in s["stages"]] == ["a", "b", "c"])
    check("statuses are ok / skipped / FAILED", [r["status"] for r in s["stages"]] == ["ok", "skipped", "FAILED"])
    check("the log holds the stage output", "stage a ran" in log.read_text() and "stage c failing" in log.read_text())

    code = rp.run(FAKE, ["a", "b", "d"], False, summary, log)
    s = json.loads(summary.read_text())
    check("a run without the failing stage passes", code == 0 and s["result"] == "PASS" and "stage d ran" in log.read_text())
    check("measured seconds are recorded", all(isinstance(r["seconds"], float) for r in s["stages"]))

    code = rp.run(FAKE, ["a", "d"], True, summary, log)
    s = json.loads(summary.read_text())
    check("dry run executes nothing", code == 0 and all(r["status"] == "dry-run" for r in s["stages"]) and "stage a ran" not in log.read_text())

names = [n for n, _, _ in rp.stages(False)]
check("real stage order", names == ["tests", "env", "download", "ingest", "phase3", "catalog", "verify", "queries", "dashboard"])
check("selftests are inserted first on request", [n for n, _, _ in rp.stages(True)][:3] == ["tests", "selftest4", "selftest5"])
print()
sys.exit(f"{failures} CHECK(S) FAILED" if failures else "ALL PIPELINE RUNNER CHECKS PASSED")

