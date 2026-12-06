from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def _fs_and_path(spark: SparkSession, uri: str):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs, path


def path_bytes(spark: SparkSession, uri: str) -> int:
    fs, path = _fs_and_path(spark, uri)
    return int(fs.getContentSummary(path).getLength()) if fs.exists(path) else 0


def write_parquet(df: DataFrame, uri: str, partition_by: str | None = None, files: int | None = None) -> None:
    out = df.coalesce(files) if files else df
    writer = out.write.mode("overwrite").option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(uri)


def verify_parquet(spark: SparkSession, uri: str, expected_rows: int, expected_columns: list[str]) -> dict:
    back = spark.read.parquet(uri)
    rows = back.count()
    got = set(back.columns)
    missing = [c for c in expected_columns if c not in got]
    return {
        "path": uri,
        "rows_expected": expected_rows,
        "rows_found": rows,
        "rows_match": rows == expected_rows,
        "missing_columns": missing,
        "bytes": path_bytes(spark, uri),
        "ok": rows == expected_rows and not missing,
    }

