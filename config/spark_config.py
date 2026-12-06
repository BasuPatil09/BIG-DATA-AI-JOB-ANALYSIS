from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]

DEFAULTS: dict[str, Any] = {
    "hdfs": {
        "uri": "hdfs://localhost:9000",
        "base_dir": "/ai-job-analytics",
        "subdirs": ["raw", "staging", "processed", "warehouse", "reports"],


        "user": None,
        "root_override": None,
    },
    "hive": {
        "database": "ai_job_market",
        "metastore_dir": "data/staging/spark-metastore",
        "local_scratch_dir": "data/staging/hive-local-scratch",
        "scratch_dir": "/tmp/hive",
        "sql_dir": "hive",
    },
    "spark": {
        "app_name": "ai-job-market-intelligence",

        "master": "local[6]",
        "driver_memory": "6g",
        "shuffle_partitions": 24,
        "local_dir": "data/staging/spark-tmp",
        "extra_conf": {},
    },
    "pipeline": {
        "posted_valid_min": "2020-01-01",
        "salary_bounds_usd": [5000, 2000000],
        "hours_per_year": 2080,
        "days_per_year": 260,
        "ashby_hourly_below": 300,
        "ashby_annual_from": 20000,
        "min_description_chars": 50,


        "skill_prefilter": True,
        "output_partition_col": "source",
        "skills_file": "config/skills.yaml",
        "fx_file": "config/fx_rates_usd.csv",
        "reference_dir": "config/reference",
    },
}


def _merge(base: dict, override: dict) -> dict:
    out = deepcopy(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _merge(out[key], value)
        else:
            out[key] = value
    return out


def load_config(path: str | Path | None = None) -> dict:
    layers = [Path(path)] if path else [ROOT / "config" / "config.yaml", ROOT / "config" / "config.local.yaml"]
    cfg = deepcopy(DEFAULTS)
    for layer in layers:
        if layer.exists():
            with layer.open(encoding="utf-8") as fh:
                cfg = _merge(cfg, yaml.safe_load(fh) or {})
    cfg["root"] = ROOT
    return cfg


def hdfs_root(cfg: dict) -> str:
    h = cfg["hdfs"]
    return (h.get("root_override") or f"{h['uri'].rstrip('/')}{h['base_dir'].rstrip('/')}").rstrip("/")


def resolve(cfg: dict, relative: str | Path) -> Path:
    p = Path(relative)
    return p if p.is_absolute() else (cfg["root"] / p).resolve()

