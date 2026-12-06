from __future__ import annotations

import os
import sys
from pathlib import Path


def _ensure_pyspark_importable() -> None:
    try:
        import pyspark
        return
    except ImportError:
        pass
    spark_home = os.environ.get("SPARK_HOME")
    if not spark_home:
        raise RuntimeError("pyspark is not installed and SPARK_HOME is not set. "
                           "Run `pip install pyspark==<your Spark version>` or set SPARK_HOME.")
    py_dir = Path(spark_home) / "python"
    py4j = sorted((py_dir / "lib").glob("py4j-*-src.zip"))
    if not py_dir.exists() or not py4j:
        raise RuntimeError(f"Could not find PySpark sources under {py_dir}")
    sys.path[:0] = [str(py_dir), str(py4j[-1])]


ensure_pyspark = _ensure_pyspark_importable


def _warn_windows_prerequisites() -> None:
    if os.name != "nt":
        return
    home = os.environ.get("HADOOP_HOME")
    if not home:
        print("[WARN] HADOOP_HOME is not set - Spark on Windows needs winutils.exe from %HADOOP_HOME%\\bin.")
    elif not (Path(home) / "bin" / "winutils.exe").exists():
        print(f"[WARN] winutils.exe not found in {home}\\bin - local file writes may fail.")
    for var in ("JAVA_HOME", "HADOOP_HOME", "SPARK_HOME"):
        if " " in os.environ.get(var, ""):
            print(f"[WARN] {var} contains spaces: {os.environ[var]}")
    if " " in sys.executable:
        print(f"[WARN] Python path contains spaces ({sys.executable}); PySpark workers may fail to start.")


def get_spark(cfg: dict, enable_hive: bool = False, app_name: str | None = None):
    _ensure_pyspark_importable()
    _warn_windows_prerequisites()
    from pyspark.sql import SparkSession

    s = cfg["spark"]
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    local_dir = (cfg["root"] / s["local_dir"]).resolve()
    local_dir.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.master(s["master"])
        .appName(app_name or s["app_name"])
        .config("spark.driver.memory", s["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(s["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.local.dir", str(local_dir))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.defaultFS", cfg["hdfs"]["uri"])
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.ui.showConsoleProgress", "false")
    )
    extra = dict(s.get("extra_conf") or {})
    if enable_hive:
        builder, extra = _hive_settings(builder, cfg, extra)
    for key, value in extra.items():
        builder = builder.config(key, str(value))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _hive_settings(builder, cfg: dict, extra: dict):
    from config.spark_config import hdfs_root
    root, h = cfg["root"], cfg["hive"]
    meta = (root / h["metastore_dir"]).resolve()
    meta.mkdir(parents=True, exist_ok=True)
    local_scratch = (root / h["local_scratch_dir"]).resolve()
    (local_scratch / "resources").mkdir(parents=True, exist_ok=True)
    if cfg["hdfs"].get("user"):
        os.environ["HADOOP_USER_NAME"] = str(cfg["hdfs"]["user"])
    java_opts = f"-Dderby.system.home={meta.as_posix()} " + str(extra.pop("spark.driver.extraJavaOptions", ""))
    builder = (
        builder.config("spark.hadoop.javax.jdo.option.ConnectionURL",
                       f"jdbc:derby:;databaseName={(meta / 'metastore_db').as_posix()};create=true")
        .config("spark.sql.warehouse.dir", f"{hdfs_root(cfg)}/warehouse")
        .config("spark.hadoop.hive.exec.scratchdir", h["scratch_dir"])
        .config("spark.hadoop.hive.exec.local.scratchdir", local_scratch.as_posix())
        .config("spark.hadoop.hive.downloaded.resources.dir", (local_scratch / "resources").as_posix())
        .config("spark.driver.extraJavaOptions", java_opts.strip())
        .enableHiveSupport()
    )
    return builder, extra


def local_uri(path: str | Path) -> str:
    return Path(path).resolve().as_uri()

