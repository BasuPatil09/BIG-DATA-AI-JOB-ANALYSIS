from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from config.spark_config import load_config as _load_config


LS_FILE_RE = re.compile(
    r"^-[rwxtTsS-]{9}[+.]?\s+(?:\d+|-)\s+.*?\s(\d+)\s+\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}\s+(\S.*)$"
)
DATANODES_RE = re.compile(r"Live datanodes \((\d+)\)")
REMAINING_RE = re.compile(r"DFS Remaining:\s*(\d+)")
SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://[^/]*")
DIR_LINE_RE = re.compile(r"^d[rwxtTsS-]{9}[+.]?\s+.*?\s\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}\s+(\S.*)$")


FAILURE_MARKERS = (
    "Could not find or load main class", "Connection refused", "ConnectException",
    "failed on connection exception", "Exception in thread", "Error: ", "The system cannot find",
)

NEEDS_QUOTES_RE = re.compile(r"[\s=,;&]")


QUOTE_FOR_CMD = os.name == "nt"


def load_config() -> dict:
    cfg_path = ROOT / "config" / "config.yaml"
    if not cfg_path.exists():
        sys.exit(f"Config not found: {cfg_path}")
    return _load_config()


def find_hdfs_cli() -> str:
    found = shutil.which("hdfs")
    if found:
        return found
    home = os.environ.get("HADOOP_HOME")
    if home:
        for name in ("hdfs.cmd", "hdfs"):
            candidate = Path(home) / "bin" / name
            if candidate.exists():
                return str(candidate)
    sys.exit("hdfs CLI not found. Set HADOOP_HOME and add %HADOOP_HOME%\\bin to PATH (see README, section Troubleshooting).")


def quote_arg(arg: str) -> str:
    if NEEDS_QUOTES_RE.search(arg) and not (arg.startswith('"') and arg.endswith('"')):
        return f'"{arg}"'
    return arg


def build_cmd_line(cli: str, args: list[str]) -> str:
    return " ".join([f'"{cli}"', *(quote_arg(a) for a in args)])


def command_failed(rc: int, out: str, err: str) -> bool:
    text = f"{out}\n{err}"
    return rc != 0 or any(marker in text for marker in FAILURE_MARKERS)


def has_dir_line(listing: str) -> bool:
    return any(DIR_LINE_RE.match(line.strip()) for line in listing.splitlines())


def run_hdfs(cli: str, args: list[str], timeout: int = 900) -> tuple[int, str, str]:
    try:
        if QUOTE_FOR_CMD:
            proc = subprocess.run(build_cmd_line(cli, args), shell=True, capture_output=True, text=True, timeout=timeout)
        else:
            proc = subprocess.run([cli, *args], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, "", f"timed out after {timeout}s"
    return proc.returncode, proc.stdout, proc.stderr


def dfs(cli: str, uri: str, *args: str, timeout: int = 900) -> tuple[int, str, str]:
    return run_hdfs(cli, ["dfs", "-fs", uri, *args], timeout=timeout)


def tail(text: str, n: int = 600) -> str:
    text = text.strip()
    return "      " + text[-n:].replace("\n", "\n      ") if text else "      (no output)"


def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} TB"


def preflight(cli: str, uri: str) -> bool:
    print(f"[INFO] hdfs CLI : {cli}")
    print(f"[INFO] target   : {uri}")
    rc, out, err = dfs(cli, uri, "-ls", "-d", "/", timeout=90)
    if command_failed(rc, out, err) or not has_dir_line(out):
        print(f"[FAIL] {uri} did not answer - is the NameNode running (`jps`) and does fs.defaultFS match?")
        print(tail(err or out))
        return False
    print(f"[OK]   HDFS answers at {uri} (root directory listed)")

    rc, out, err = run_hdfs(cli, ["dfsadmin", "-fs", uri, "-report"], timeout=90)
    live = DATANODES_RE.search(out)
    if live and not command_failed(rc, "", ""):
        if int(live.group(1)) < 1:
            print("[FAIL] NameNode is up but reports 0 live DataNodes - writes will fail. Check the DataNode window/logs.")
            return False
        remaining = REMAINING_RE.search(out)
        extra = f", DFS remaining {human(int(remaining.group(1)))}" if remaining else ""
        print(f"[OK]   Live DataNodes: {live.group(1)}{extra}")
    else:
        print("[WARN] Could not read `dfsadmin -report` (needs the HDFS superuser); continuing.")
        print(tail(err or out))
    return True


def create_layout(cli: str, uri: str, base: str, subdirs: list[str]) -> None:
    print("\n--- Creating HDFS directory tree ---")
    for sub in subdirs:
        path = f"{base.rstrip('/')}/{sub}"
        rc, out, err = dfs(cli, uri, "-mkdir", "-p", path)
        _, listing, lerr = dfs(cli, uri, "-ls", "-d", path)
        if command_failed(rc, out, err) or command_failed(0, listing, lerr) or not has_dir_line(listing):
            sys.exit(f"[FAIL] mkdir {path}\n{tail(err or out or lerr)}")
        print(f"[OK]   {path}")


def local_snapshot_files(snapshot_dir: Path) -> dict[str, int]:
    return {p.relative_to(snapshot_dir).as_posix(): p.stat().st_size for p in sorted(snapshot_dir.rglob("*.parquet"))}


def upload(cli: str, uri: str, local_dir: Path, manifest: Path, hdfs_raw: str) -> None:
    print("\n--- Uploading raw snapshot (put -f: safe to re-run) ---")
    rc, out, err = dfs(cli, uri, "-put", "-f", str(local_dir), f"{hdfs_raw}/")
    if command_failed(rc, out, err):
        sys.exit(f"[FAIL] upload of {local_dir}\n{tail(err or out)}\n"
                 "      Manual fallback (cmd.exe, NOT PowerShell):\n"
                 f'      hdfs dfs -put -f "{local_dir}" {hdfs_raw}/')
    print(f"[OK]   {local_dir.name} -> {hdfs_raw}/{local_dir.name}")
    if manifest.exists():
        rc, out, err = dfs(cli, uri, "-put", "-f", str(manifest), f"{hdfs_raw}/")
        print(f"[WARN] manifest upload failed\n{tail(err or out)}" if command_failed(rc, out, err)
              else f"[OK]   {manifest.name} -> {hdfs_raw}/")


def verify(cli: str, uri: str, hdfs_dir: str, local_files: dict[str, int]) -> bool:
    print("\n--- Verifying every file (HDFS size == local size) ---")
    rc, out, err = dfs(cli, uri, "-ls", "-R", hdfs_dir)
    if command_failed(rc, out, err):
        print(f"[FAIL] cannot list {hdfs_dir}\n{tail(err or out)}")
        return False

    prefix = hdfs_dir.rstrip("/") + "/"
    remote: dict[str, int] = {}
    for line in out.splitlines():
        m = LS_FILE_RE.match(line.strip())
        if not m:
            continue
        path = SCHEME_RE.sub("", m.group(2))
        if path.startswith(prefix):
            remote[path[len(prefix):]] = int(m.group(1))

    missing = sorted(set(local_files) - set(remote))
    extra = sorted(set(remote) - set(local_files))
    mismatched = sorted(k for k in set(local_files) & set(remote) if local_files[k] != remote[k])
    for name in missing:
        print(f"[FAIL] missing on HDFS : {name}")
    for name in mismatched:
        print(f"[FAIL] size mismatch   : {name} local={local_files[name]:,} hdfs={remote[name]:,}")
    for name in extra:
        print(f"[INFO] only on HDFS    : {name}")
    ok = not (missing or mismatched) and bool(local_files)
    print(f"[{'OK' if ok else 'FAIL'}]   {len(local_files) - len(missing) - len(mismatched)}/{len(local_files)} files match "
          f"({human(sum(local_files.values()))} local)")

    rc, out, _ = dfs(cli, uri, "-du", "-s", "-h", hdfs_dir)
    if rc == 0 and out.strip():
        print(f"[INFO] du -s -h : {out.strip().splitlines()[-1]}")
    rc, out, err = run_hdfs(cli, ["fsck", hdfs_dir], timeout=300)
    if rc == 0 and "HEALTHY" in out:
        print("[OK]   fsck: filesystem under the path is HEALTHY")
    else:
        print("[WARN] fsck did not report HEALTHY (or could not run)")
        print(tail(out or err))
    return ok


def cmd_check(cfg: dict) -> None:
    if not preflight(find_hdfs_cli(), cfg["hdfs"]["uri"]):
        sys.exit("\nPRECHECK FAILED - fix HDFS first (README, section Troubleshooting). Nothing was changed.")
    print("\nPRECHECK PASSED")


def cmd_ingest(cfg: dict) -> None:
    h = cfg["hdfs"]
    date = cfg["dataset"].get("snapshot_date")
    if not date:
        sys.exit("dataset.snapshot_date is not set in config/config.yaml (finish Phase 1 first).")
    date = str(date)
    datetime.strptime(date, "%Y-%m-%d")

    raw_dir = ROOT / cfg["paths"]["raw_dir"]
    snapshot_dir = raw_dir / "data" / f"date={date}"
    if not snapshot_dir.exists():
        sys.exit(f"Local snapshot not found: {snapshot_dir}. Run the Phase 1 download first.")
    local_files = local_snapshot_files(snapshot_dir)
    if not local_files:
        sys.exit(f"No .parquet files under {snapshot_dir}.")

    cli, uri = find_hdfs_cli(), h["uri"]
    if not preflight(cli, uri):
        sys.exit("\nPRECHECK FAILED - nothing was changed.")

    base = h["base_dir"].rstrip("/")
    hdfs_raw = f"{base}/raw"
    create_layout(cli, uri, base, h["subdirs"])
    upload(cli, uri, snapshot_dir, raw_dir / "_manifest.json", hdfs_raw)
    ok = verify(cli, uri, f"{hdfs_raw}/date={date}", local_files)

    print("\n--- HDFS layout ---")
    _, out, _ = dfs(cli, uri, "-ls", base)
    print(out.rstrip() or "(empty)")
    if not ok:
        sys.exit("\nPHASE 2 RESULT: FAIL - see messages above.")
    print(f"\nPHASE 2 RESULT: PASS - {len(local_files)} files verified under {uri}{hdfs_raw}/date={date}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["check", "ingest"])
    args = parser.parse_args()
    cfg = load_config()
    (cmd_check if args.command == "check" else cmd_ingest)(cfg)


if __name__ == "__main__":
    main()
