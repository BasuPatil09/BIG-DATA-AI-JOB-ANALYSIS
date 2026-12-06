from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

STRING_COLS = ["id", "source_slug", "title", "apply_url", "employment_type", "department",
               "salary_currency", "salary_period"]


def clean_strings(df: DataFrame) -> DataFrame:
    for c in STRING_COLS:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", F.lit(None)).otherwise(F.trim(F.col(c))))
    return df.withColumn("title", F.regexp_replace("title", r"\s+", " "))


def html_to_text(col: Column) -> Column:
    t = F.regexp_replace(col, r"&lt;", "<")
    t = F.regexp_replace(t, r"&gt;", ">")
    t = F.regexp_replace(t, r"(?is)<(script|style)[^>]*>.*?</\1>", " ")
    t = F.regexp_replace(t, r"<[^>]+>", " ")
    t = F.regexp_replace(t, r"&(nbsp|#160|#xa0);", " ")
    t = F.regexp_replace(t, r"&(amp|#38);", "&")
    t = F.regexp_replace(t, r"&(quot|#34|#39|#x27|apos|rsquo|lsquo|ldquo|rdquo);", " ")
    t = F.regexp_replace(t, r"&#?[a-zA-Z0-9]+;", " ")
    return F.regexp_replace(t, r"\s+", " ")


def _to_timestamp(col: Column) -> Column:
    return F.regexp_replace(F.trim(col), r"(\.\d{6})\d+", "$1").cast("timestamp")


def parse_dates(df: DataFrame, posted_valid_min: str) -> DataFrame:
    posted = _to_timestamp(F.col("posted_at"))
    df = df.withColumn("posted_ts", posted).withColumn("updated_ts", _to_timestamp(F.col("updated_at")))
    valid = (
        F.col("posted_ts").isNotNull()
        & (F.col("posted_ts") >= F.lit(posted_valid_min).cast("timestamp"))
        & (F.col("posted_ts") < F.date_add(F.col("snapshot_date"), 1).cast("timestamp"))
    )
    return (
        df.withColumn("posted_valid", F.coalesce(valid, F.lit(False)))
        .withColumn("posted_date", F.to_date("posted_ts"))
        .withColumn("posted_year", F.when(F.col("posted_valid"), F.year("posted_ts")))
        .withColumn("posted_month", F.when(F.col("posted_valid"), F.trunc(F.to_date("posted_ts"), "month")))
    )


def deduplicate(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("source", "id").orderBy(
        F.col("updated_ts").desc_nulls_last(),
        F.col("posted_ts").desc_nulls_last(),
        F.col("apply_url").asc_nulls_last(),
    )
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def normalize_employment_type(df: DataFrame) -> DataFrame:
    k = F.lower(F.regexp_replace(F.col("employment_type"), r"[^A-Za-z]", ""))
    std = (
        F.when(k.isNull(), "Unknown")
        .when(k.rlike("intern|apprentice|trainee|coop|student"), "Internship")
        .when(k.rlike("part"), "Part-time")
        .when(k.rlike("full"), "Full-time")
        .when(k.rlike("contract|freelance|consult|temp|seasonal|fixedterm"), "Contract/Temporary")
        .otherwise("Other")
    )
    return df.withColumn("employment_type_std", std)


def derive_work_mode(df: DataFrame) -> DataFrame:
    loc_text = F.lower(F.concat_ws(" | ", F.col("locations")))
    mode = (
        F.when(loc_text.rlike(r"\bremote\b|\bremoto\b|\bremota\b|work from home|\bwfh\b|anywhere|home[- ]based|\bdistributed\b"), "Remote")
        .when(loc_text.rlike(r"\bhybrid\b"), "Hybrid")
        .when(F.col("remote") == True, "Remote")
        .when(F.col("remote") == False, "Onsite")
        .otherwise("Unknown")
    )
    return df.withColumn("work_mode", mode).withColumn("is_remote", F.col("work_mode") == "Remote")

