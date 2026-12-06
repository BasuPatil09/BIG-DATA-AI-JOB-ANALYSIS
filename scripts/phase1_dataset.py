from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as pads

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from config.spark_config import load_config as _load_config


AI_TITLE_RE = re.compile(
    r"\b(?:machine learning|ml|ai|artificial intelligence|data scien\w+|nlp|"
    r"computer vision|deep learning|llm|generative|mlops)\b",
    re.IGNORECASE,
)
LOW_CARDINALITY_COLS = ("employment_type", "remote", "salary_currency", "salary_period")
SAMPLE_COLS = ("source", "title", "locations", "remote", "employment_type",
               "posted_at", "salary_min", "salary_max", "salary_currency", "salary_period")


def load_config() -> dict:
    cfg_path = ROOT / "config" / "config.yaml"
    if not cfg_path.exists():
        sys.exit(f"Config not found: {cfg_path}")
    return _load_config()


def resolve_date(cfg: dict, cli_date: str | None) -> str:
    date = cli_date or cfg["dataset"].get("snapshot_date")
    if not date:
        sys.exit("No snapshot date. Use --date YYYY-MM-DD or set dataset.snapshot_date in config.yaml.")
    date = str(date)
    try:
        datetime.strptime(date, "%Y-%m-%d")
    except ValueError:
        sys.exit(f"Invalid date '{date}'. Expected YYYY-MM-DD.")
    return date


def header(title: str) -> None:
    print(f"\n=== {title} ===")


def cmd_list(cfg: dict, last: int) -> None:
    from huggingface_hub import HfApi
    from huggingface_hub.hf_api import RepoFile

    api, repo = HfApi(), cfg["dataset"]["hf_repo_id"]
    dates = sorted(
        e.path.rsplit("date=", 1)[1]
        for e in api.list_repo_tree(repo, path_in_repo="data", repo_type="dataset")
        if "date=" in e.path
    )
    if not dates:
        sys.exit("No date partitions found - the repository layout may have changed.")

    print(f"{len(dates)} snapshot dates available: {dates[0]} -> {dates[-1]}")
    print(f"\nPer-source size in MB for the latest {min(last, len(dates))} snapshots:")
    for d in dates[-last:]:
        sizes: dict[str, int] = {}
        for e in api.list_repo_tree(repo, path_in_repo=f"data/date={d}", repo_type="dataset", recursive=True):
            if isinstance(e, RepoFile) and "source=" in e.path:
                src = e.path.split("source=", 1)[1].split("/", 1)[0]
                sizes[src] = sizes.get(src, 0) + (e.size or 0)
        cells = ", ".join(f"{s}={b / 1e6:,.0f}" for s, b in sorted(sizes.items()))
        print(f"  {d}: {cells}  | total {sum(sizes.values()) / 1e6:,.0f} MB")


def cmd_download(cfg: dict, date: str) -> None:
    from huggingface_hub import HfApi, snapshot_download

    repo = cfg["dataset"]["hf_repo_id"]
    sources = cfg["dataset"]["sources"]
    out = ROOT / cfg["paths"]["raw_dir"]
    out.mkdir(parents=True, exist_ok=True)

    print(f"Free disk space: {shutil.disk_usage(out).free / 1e9:,.1f} GB")
    sha = HfApi().dataset_info(repo).sha
    patterns = [f"data/date={date}/source={s}/*" for s in sources]
    print(f"Downloading date={date}, sources={sources}, revision={sha[:10]} ...")
    snapshot_download(repo_id=repo, repo_type="dataset", revision=sha,
                      allow_patterns=patterns, local_dir=str(out))

    files = sorted((out / "data" / f"date={date}").rglob("*.parquet"))
    if not files:
        sys.exit("Nothing downloaded. Check the date with `list` and the sources in config.yaml.")

    manifest = {
        "repo": repo,
        "revision": sha,
        "snapshot_date": date,
        "sources_requested": sources,
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "files": [{"path": p.relative_to(out).as_posix(), "bytes": p.stat().st_size} for p in files],
    }
    (out / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    header("DOWNLOADED")
    for f in manifest["files"]:
        print(f"  {f['bytes'] / 1e6:>9,.1f} MB  {f['path']}")
    print(f"  Total: {sum(f['bytes'] for f in manifest['files']) / 1e6:,.1f} MB -> manifest: {out / '_manifest.json'}")


def cmd_profile(cfg: dict, date: str) -> None:
    import pandas as pd

    base = ROOT / cfg["paths"]["raw_dir"] / "data" / f"date={date}"
    if not base.exists():
        sys.exit(f"Snapshot folder not found: {base}. Run the download step first.")
    ds = pads.dataset(str(base), format="parquet", partitioning="hive")
    names = ds.schema.names

    header(f"SCHEMA (snapshot {date})")
    for field in ds.schema:
        print(f"  {field.name:<22} {field.type}")

    total = ds.count_rows()
    header("SIZE")
    print(f"  rows: {total:,}   columns: {len(names)}")
    if "source" in names:
        counts = ds.to_table(columns=["source"]).column("source").to_pandas().value_counts()
        print("  rows per source:")
        print("    " + counts.to_string().replace("\n", "\n    "))

    header("NULL RATE PER COLUMN (empty strings are NOT counted as null)")
    nulls = dict.fromkeys(names, 0)
    for batch in ds.to_batches(batch_size=20_000):
        for i, name in enumerate(batch.schema.names):
            nulls[name] += batch.column(i).null_count
    for name, n in sorted(nulls.items(), key=lambda kv: -kv[1]):
        print(f"  {name:<22} {n:>10,}  ({100 * n / max(total, 1):5.1f}%)")

    header("DUPLICATES")
    if "id" in names:
        key = [c for c in ("source", "id") if c in names]
        ids = ds.to_table(columns=key).to_pandas()
        print(f"  duplicate ({', '.join(key)}) pairs: {int(ids.duplicated().sum()):,}")
    if "apply_url" in names:
        urls = ds.to_table(columns=["apply_url"]).column(0).to_pandas()
        print(f"  duplicate apply_url values: {int(urls.dropna().duplicated().sum()):,}")
    print("  (cross-ATS duplicates by title+company+location are handled later in Spark)")

    header("LOW-CARDINALITY COLUMNS (top 8 values)")
    for col in LOW_CARDINALITY_COLS:
        if col in names:
            vc = ds.to_table(columns=[col]).column(0).to_pandas().value_counts(dropna=False).head(8)
            print(f"  {col}:")
            print("    " + vc.to_string().replace("\n", "\n    "))

    sal_cols = [c for c in ("salary_min", "salary_max", "salary_currency", "salary_period") if c in names]
    if sal_cols and "source" in names:
        header("SALARY COVERAGE PER SOURCE (non-null counts)")
        df = ds.to_table(columns=["source"] + sal_cols).to_pandas()
        grp = df.groupby("source", observed=True)
        cov = pd.DataFrame({"rows": grp.size()})
        for c in sal_cols:
            cov[c] = grp[c].count()
        print("  " + cov.to_string().replace("\n", "\n  "))

    for col in ("posted_at", "updated_at"):
        if col not in names:
            continue
        header(f"DATE COVERAGE: {col} (ISO-8601 variants parsed; others reported as unparsed)")
        raw = ds.to_table(columns=[col]).column(0).to_pandas()
        parsed = pd.to_datetime(raw, errors="coerce", utc=True, format="ISO8601")
        non_null = int(raw.notna().sum())
        print(f"  non-null: {non_null:,}   parsed: {int(parsed.notna().sum()):,}   unparsed: {non_null - int(parsed.notna().sum()):,}")
        bad = raw[raw.notna() & parsed.isna()]
        if len(bad):
            print("  sample unparsed values: " + " | ".join(map(str, bad.drop_duplicates().head(5))))
        if parsed.notna().any():
            print(f"  range: {parsed.min()}  ->  {parsed.max()}")
        if col == "posted_at" and parsed.notna().any():
            monthly = parsed.dropna().dt.tz_localize(None).dt.to_period("M").value_counts().sort_index().tail(18)
            print("  postings per posted_at month (latest 18; open postings only, so NOT a market-growth signal):")
            print("    " + monthly.to_string().replace("\n", "\n    "))

    if "source_slug" in names and "source" in names:
        header("COMPANIES (source_slug = ATS company token)")
        co = ds.to_table(columns=["source", "source_slug"]).to_pandas()
        per_src = co.groupby("source", observed=True)["source_slug"].nunique()
        print(f"  distinct (source, source_slug): {len(co.drop_duplicates()):,}   distinct source_slug overall: {co['source_slug'].nunique():,}")
        print("  distinct companies per source:")
        print("    " + per_src.to_string().replace("\n", "\n    "))

    if "locations" in names:
        header("LOCATIONS (list column)")
        loc = ds.to_table(columns=["locations"]).column(0)
        n_loc = pc.list_value_length(loc).to_pandas().clip(upper=3)
        print("  entries per posting (3 = 3 or more):")
        print("    " + n_loc.value_counts().sort_index().to_string().replace("\n", "\n    "))
        flat = pc.list_flatten(loc).to_pandas().value_counts()
        print(f"  distinct location strings: {len(flat):,}; top 15:")
        print("    " + flat.head(15).to_string().replace("\n", "\n    "))

    if {"salary_min", "salary_period", "source"} <= set(names):
        header("SALARY_MIN VALUE DISTRIBUTION by source and period (non-null salary rows only)")
        sal = ds.to_table(columns=["source", "salary_min", "salary_period"]).to_pandas()
        sal = sal[sal["salary_min"].notna()].copy()
        sal["period"] = sal["salary_period"].astype("object").where(sal["salary_period"].notna(), "(no period)")
        stats = sal.groupby(["source", "period"], observed=True)["salary_min"].describe(percentiles=[0.05, 0.5, 0.95])
        print("  " + stats[["count", "min", "5%", "50%", "95%", "max"]].round(0).to_string().replace("\n", "\n  "))

    if "title" in names:
        header("AI/TECH TITLE HEURISTIC (sizing only, not an analytical result)")
        cols = ["title"] + (["source"] if "source" in names else [])
        t = ds.to_table(columns=cols).to_pandas()
        mask = t["title"].fillna("").str.contains(AI_TITLE_RE)
        print(f"  titles matching AI/ML/data keywords: {int(mask.sum()):,} of {len(t):,} ({100 * mask.mean():.1f}%)")
        if "source" in t.columns:
            print("    " + t[mask]["source"].value_counts().to_string().replace("\n", "\n    "))

    header("SAMPLE ROWS (5)")
    cols = [c for c in SAMPLE_COLS if c in names]
    with pd.option_context("display.max_columns", None, "display.width", 200, "display.max_colwidth", 40):
        print(ds.head(5, columns=cols).to_pandas().to_string())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_list = sub.add_parser("list", help="show snapshot dates and per-source sizes")
    p_list.add_argument("--last", type=int, default=5, help="how many latest snapshots to size (default 5)")
    for name, helptext in (("download", "download the pinned snapshot"), ("profile", "profile the downloaded snapshot")):
        p = sub.add_parser(name, help=helptext)
        p.add_argument("--date", help="snapshot date YYYY-MM-DD (default: config snapshot_date)")
    args = parser.parse_args()

    cfg = load_config()
    if args.cmd == "list":
        cmd_list(cfg, args.last)
    elif args.cmd == "download":
        cmd_download(cfg, resolve_date(cfg, args.date))
    else:
        cmd_profile(cfg, resolve_date(cfg, args.date))


if __name__ == "__main__":
    main()
