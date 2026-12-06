from __future__ import annotations

from config.spark_config import hdfs_root
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, StringType, StructField, StructType)

RAW_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("source_slug", StringType()),
    StructField("title", StringType()),
    StructField("apply_url", StringType()),
    StructField("description_html", StringType()),
    StructField("employment_type", StringType()),
    StructField("department", StringType()),
    StructField("locations", ArrayType(StringType())),
    StructField("remote", BooleanType()),
    StructField("posted_at", StringType()),
    StructField("updated_at", StringType()),
    StructField("salary_min", DoubleType()),
    StructField("salary_max", DoubleType()),
    StructField("salary_currency", StringType()),
    StructField("salary_period", StringType()),
    StructField("source", StringType()),
])


def raw_path(cfg: dict) -> str:
    date = cfg["dataset"].get("snapshot_date")
    if not date:
        raise ValueError("dataset.snapshot_date is not set in config/config.yaml")
    return f"{hdfs_root(cfg)}/raw/date={date}"


def read_raw(spark: SparkSession, path: str, snapshot_date: str) -> DataFrame:
    df = spark.read.schema(RAW_SCHEMA).option("basePath", path).parquet(path)
    return df.withColumn("snapshot_date", F.lit(str(snapshot_date)).cast("date"))


def check_schema(spark: SparkSession, path: str) -> dict:
    inferred = spark.read.option("basePath", path).parquet(path).schema
    exp = {f.name: f.dataType.simpleString() for f in RAW_SCHEMA}
    got = {f.name: f.dataType.simpleString() for f in inferred}
    return {
        "missing_in_files": sorted(set(exp) - set(got)),
        "unexpected_in_files": sorted(set(got) - set(exp)),
        "type_mismatches": {k: {"expected": exp[k], "found": got[k]} for k in exp if k in got and exp[k] != got[k]},
    }

