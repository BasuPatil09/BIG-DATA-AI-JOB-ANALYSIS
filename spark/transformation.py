from __future__ import annotations

import csv
from functools import reduce
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from preprocessing import html_to_text
from skill_prefilter import required_literals


def _read_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh, skipinitialspace=True)
        reader.fieldnames = [(name or "").strip() for name in (reader.fieldnames or [])]
        return [{k: (v.strip() if isinstance(v, str) else v) for k, v in row.items()} for row in reader]


def load_skills(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh)["skills"]


def load_fx(path: Path) -> dict[str, float]:
    return {r["currency"].upper(): float(r["usd_per_unit"]) for r in _read_csv(path)}


def load_location_reference(ref_dir: Path) -> dict[str, dict[str, str]]:
    countries = {r["alias"]: r["country"] for r in _read_csv(ref_dir / "countries.csv")}
    states_all, state_names = {}, {}
    for r in _read_csv(ref_dir / "states.csv"):
        states_all[r["alias"]] = r["country"]
        if r["kind"] == "name":
            state_names[r["alias"]] = r["country"]
    city_country, city_canon = {}, {}
    for r in _read_csv(ref_dir / "cities.csv"):
        city_country[r["alias"]] = r["country"]
        city_canon[r["alias"]] = r["city"]
    iso2 = {r["country"]: r["iso2"] for r in _read_csv(ref_dir / "iso2.csv")}
    state_codes = sorted({r["alias"] for r in _read_csv(ref_dir / "states.csv")
                          if r["kind"] == "code" and r["country"] in ("United States", "Canada")})
    regions = {r["alias"]: r["region"] for r in _read_csv(ref_dir / "regions.csv")}
    return {"state_codes": state_codes, "regions": regions, "countries": countries, "states_all": states_all, "state_names": state_names,
            "city_country": city_country, "city_canon": city_canon, "iso2": iso2}


def _map_literal(d: dict[str, Any]) -> Column:
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])


YEARS_RE = (r"(?i)(\d{1,2})\s*\+?(?:\s*(?:-|–|to)\s*\d{1,2}\s*\+?)?\s*(?:or more\s+)?years?\b[^.\n]{0,40}?\bexperience")


def _any_literal(text: Column, lower: Column, literals: list[tuple[str, bool]]) -> Column:
    return reduce(lambda a, b: a | b, [(lower if ci else text).contains(lit) for lit, ci in literals])


def add_text_features(df: DataFrame, skills: list[dict], min_chars: int, prefilter: bool = True) -> DataFrame:
    df = df.withColumn("_text", html_to_text(F.col("description_html")))
    has_desc = F.col("_text").isNotNull() & (F.length(F.trim(F.col("_text"))) >= min_chars)
    df = df.withColumn("has_description", has_desc)

    text, lower = F.col("_text"), F.col("_lc")
    if prefilter:
        df = df.withColumn("_lc", F.lower(F.col("_text")))

    found = []
    for s in skills:
        hit = text.rlike(s["pattern"])
        literals = required_literals(s["pattern"]) if prefilter else None
        if literals:
            hit = _any_literal(text, lower, literals) & hit
        found.append(F.when(hit, F.lit(s["name"])))
    skills_arr = F.array_sort(F.filter(F.array(*found), lambda x: x.isNotNull()))
    df = df.withColumn("skills", F.when(F.col("has_description"), skills_arr))
    df = df.withColumn("n_skills", F.when(F.col("has_description"), F.size("skills")))

    ai_names = [s["name"] for s in skills if s["category"] == "ai_technology" and not s.get("generic")]
    df = df.withColumn(
        "ai_tech_count",
        F.when(F.col("has_description"), F.size(F.array_intersect(F.col("skills"), F.array(*[F.lit(n) for n in ai_names]))))
        .otherwise(F.lit(0)),
    )

    yrs = F.regexp_extract(text, YEARS_RE, 1)
    if prefilter:
        yrs = F.when(lower.contains("year") & lower.contains("experience"), yrs)
    yrs = F.when(yrs != "", yrs.cast("int"))
    df = df.withColumn("years_exp_min", F.when(F.col("has_description") & (yrs <= 30), yrs))
    df = df.withColumn("description_len", F.when(F.col("has_description"), F.length("_text")))
    return df.drop("_text", "_lc", "description_html")


def _accent_maps() -> tuple[str, str]:
    pairs = [("áàâäãåā", "a"), ("éèêëē", "e"), ("íìîïī", "i"), ("óòôöõøō", "o"), ("úùûüū", "u"),
             ("ñ", "n"), ("çč", "c"), ("şšśß", "s"), ("ğ", "g"), ("ı", "i"), ("ł", "l"), ("žź", "z"), ("ř", "r")]
    src = "".join(chars for chars, _ in pairs)
    dst = "".join(repl * len(chars) for chars, repl in pairs)
    assert len(src) == len(dst)
    return src, dst


_ACC_FROM, _ACC_TO = _accent_maps()


def _location_tokens(loc: Column, state_codes: list[str]) -> Column:
    t = F.lower(F.trim(loc))
    t = F.translate(t, _ACC_FROM, _ACC_TO)
    t = F.regexp_replace(t, "\u0307", "")
    t = F.regexp_replace(t, r"&", " and ")
    t = F.regexp_replace(t, r"_", ", ")
    t = F.regexp_replace(t, r"^([a-z]{2})-([a-z]{2})-", "$1, $2, ")
    t = F.regexp_replace(t, r"\b\d{5}(?:-\d{4})?\b", ",")
    t = F.regexp_replace(t, r"\bmetropolit(?:a|ai)n(?:\s+area)?\b", ",")
    t = F.regexp_replace(t, r"\b(remote|remoto|remota|hybrid|on-?site|in-office|work[- ]from[- ]home|home[- ]based|anywhere"
                            r"|head office|main office|headquarters?|office|hq|corporate|campus|hub|branch"
                            r"|in the|only|fully|no preference)\b", ",")
    t = F.regexp_replace(t, r"[()\[\]{}]", ",")
    t = F.regexp_replace(t, r"\s(" + "|".join(state_codes) + r")\s*$", ", $1")
    toks = F.split(t, r"[,;|/>›]|\s+[-–—]+\s+")
    toks = F.transform(toks, lambda x: F.regexp_replace(F.trim(F.regexp_replace(x, r"^[^a-z0-9]+|[^a-z0-9+#.]+$", "")),
                                                          r"^(?:in|within|across)\s+", ""))
    toks = F.filter(toks, lambda x: (F.length(x) > 1) & ~x.rlike(r"^[0-9]+$"))
    return F.coalesce(toks, F.array().cast("array<string>"))


def standardize_locations(df: DataFrame, ref: dict[str, dict[str, str]]) -> DataFrame:
    COUNTRY, STATE_ALL, STATE_NAMES = (_map_literal(ref[k]) for k in ("countries", "states_all", "state_names"))
    CITY_COUNTRY, CITY_CANON, ISO2, REGION = (_map_literal(ref[k]) for k in ("city_country", "city_canon", "iso2", "regions"))

    loc = F.col("locations").getItem(0)
    toks = _location_tokens(loc, ref["state_codes"])
    n = F.size(toks)
    first, last = F.element_at(toks, 1), F.element_at(toks, -1)

    country_last = F.element_at(COUNTRY, last)
    st_last = F.when(n >= 2, F.element_at(STATE_ALL, last))
    city_ctry = F.element_at(CITY_COUNTRY, first)
    city_ctry_last = F.element_at(CITY_COUNTRY, last)
    st_first = F.element_at(STATE_NAMES, first)
    country_first = F.element_at(COUNTRY, first)
    code_is_city_country = city_ctry.isNotNull() & (F.length(last) == 2) & (last == F.element_at(ISO2, city_ctry))

    country = F.coalesce(
        country_last,
        F.when(st_last.isNotNull(), F.when(code_is_city_country, city_ctry).otherwise(st_last)),
        city_ctry, city_ctry_last, st_first, country_first,
    )
    source = (
        F.when(country_last.isNotNull(), "country_name")
        .when(st_last.isNotNull(), F.when(code_is_city_country, "city_lookup").otherwise("state"))
        .when(city_ctry.isNotNull() | city_ctry_last.isNotNull(), "city_lookup")
        .when(st_first.isNotNull(), "state")
        .when(country_first.isNotNull(), "country_name")
    )
    city_canon = F.element_at(CITY_CANON, first)
    city_canon_last = F.when(n >= 2, F.element_at(CITY_CANON, last))
    last_is_geo = (F.element_at(STATE_NAMES, last).isNotNull() | country_last.isNotNull() | F.element_at(REGION, last).isNotNull()
                   | (F.length(last) <= 2))
    city_hier = F.when((n >= 2) & country_first.isNotNull() & ~last_is_geo, F.initcap(last))
    pen = F.element_at(toks, -2)
    city_pen = F.when((n >= 3) & st_last.isNotNull(), F.coalesce(F.element_at(CITY_CANON, pen), F.initcap(pen)))
    city_guess = F.when((n >= 2) & st_first.isNull() & country_first.isNull() & city_canon.isNull() & ~first.rlike(r"^[0-9]")
                        & F.element_at(REGION, first).isNull(),
                        F.initcap(first))
    region = F.when(country.isNull(), F.coalesce(F.element_at(REGION, last), F.element_at(REGION, first)))

    return (
        df.withColumn("location_raw", loc)
        .withColumn("loc_token_count", n)
        .withColumn("country", country)
        .withColumn("location_source", source)
        .withColumn("city", F.coalesce(city_canon, city_canon_last, city_pen, city_hier, city_guess))
        .withColumn("location_region", region)
        .withColumn("location_clean", F.when(n > 0, F.initcap(F.concat_ws(", ", toks))))
        .withColumn("n_locations", F.when(F.col("locations").isNotNull(), F.size("locations")))
    )


ROLE_WORD = r"(engineer|engineering|developer|scientist|researcher|architect|programmer|specialist|intern|technologist)"
NON_IC = (r"(manager|director|head of|\bvp\b|vice president|sales|recruit|marketing|account executive|designer|"
          r"counsel|attorney|legal|financ|accountant|customer success|\bhr\b|talent)")
AI_TITLE = (r"(\bai\b|artificial intelligence|machine learning|\bml\b|deep learning|\bnlp\b|natural language|"
            r"computer vision|\bllms?\b|generative|\bgenai\b|\bmlops\b|data scien|neural|reinforcement learning|\bcv\b)")
RESEARCH = r"(research scientist|research engineer|applied scientist|researcher|research fellow)"
RESEARCH_AI = (r"(\bai\b|\bml\b|machine learning|deep learning|nlp|natural language|vision|llm|language model|neural|"
               r"reinforcement|generative|foundation model|artificial intelligence)")
GENAI = r"(generative|\bgenai\b|gen ai|\bllms?\b|prompt engineer|foundation model|agentic|ai agent)"
NLP = r"(\bnlp\b|natural language|conversational ai)"
CV = r"(computer vision|\bcv\b|perception engineer|image processing|video understanding)"
DL = r"(deep learning|neural network)"
DATA_ENG = r"(data engineer|data platform engineer|analytics engineer|big data engineer|etl (engineer|developer)|data infrastructure engineer)"
DATA_SCI = r"(data scien)"
MLE = r"(machine learning|\bml\b|\bmlops\b|ml ops)"
AIE = r"(\bai\b|artificial intelligence|applied ai)"
LEVEL_WORDS = r"\b(senior|sr|junior|jr|lead|staff|principal|associate|intern|internship|iii|ii|iv|i)\b"


def classify_roles(df: DataFrame) -> DataFrame:
    t = F.lower(F.col("title"))
    is_ic = t.rlike(ROLE_WORD) & ~t.rlike(NON_IC)
    cat = (
        F.when(is_ic & t.rlike(RESEARCH) & t.rlike(RESEARCH_AI), "Research Scientist")
        .when(is_ic & t.rlike(GENAI), "Generative AI Engineer")
        .when(is_ic & t.rlike(NLP), "NLP Engineer")
        .when(is_ic & t.rlike(CV), "Computer Vision Engineer")
        .when(is_ic & t.rlike(DL), "Deep Learning Engineer")
        .when(is_ic & t.rlike(DATA_ENG), "Data Engineer")
        .when(is_ic & t.rlike(DATA_SCI), "Data Scientist")
        .when(is_ic & t.rlike(MLE), "Machine Learning Engineer")
        .when(is_ic & t.rlike(AIE), "AI Engineer")
        .when(t.rlike(AI_TITLE), "Other AI/Data")
        .otherwise("Non-AI")
    )
    norm = F.regexp_replace(t, r"\([^)]*\)", " ")
    norm = F.regexp_replace(norm, LEVEL_WORDS, " ")
    norm = F.regexp_replace(norm, r"[^a-z0-9+#/& -]", " ")
    norm = F.trim(F.regexp_replace(norm, r"\s+", " "))
    return (
        df.withColumn("title_normalized", norm)
        .withColumn("is_ai_title", t.rlike(AI_TITLE))
        .withColumn("role_category", cat)
    )


def derive_experience(df: DataFrame) -> DataFrame:
    t = F.lower(F.col("title"))
    title_level = (
        F.when(t.rlike(r"\b(chief|cto|ceo|cfo|coo|cio|cdo|cso|cmo|vp|svp|evp|vice president|president|head of|director|general manager|managing director|founder)\b"), "Executive")
        .when(t.rlike(r"\b(intern|internship|trainee|apprentice|graduate|new grad|entry[- ]level|working student|co-?op)\b"), "Entry")
        .when(t.rlike(r"\b(senior|sr|staff|principal|lead|architect|distinguished|fellow|iii|iv)\b"), "Senior")
        .when(t.rlike(r"\b(junior|jr|associate)\b|\s(i|1)$"), "Junior")
        .when(t.rlike(r"\b(mid[- ]?level|intermediate|manager)\b|\s(ii|2)$"), "Mid")
    )
    y = F.col("years_exp_min")
    years_level = F.when(y < 1, "Entry").when(y < 3, "Junior").when(y < 5, "Mid").when(y >= 5, "Senior")
    return (
        df.withColumn("experience_level", F.coalesce(title_level, years_level, F.lit("Unspecified")))
        .withColumn("experience_source",
                    F.when(title_level.isNotNull(), "title").when(years_level.isNotNull(), "years_in_description").otherwise("none"))
    )


def add_ai_flags(df: DataFrame) -> DataFrame:
    return df.withColumn("is_ai_job", F.col("is_ai_title") | (F.col("ai_tech_count") >= 3))


PERIOD_MAP = {"PER-YEAR-SALARY": "year", "PER-HOUR-WAGE": "hour", "PER-MONTH-SALARY": "month", "PER-DAY-WAGE": "day",
              "PER-WEEK-SALARY": "week", "BI-WEEK-SALARY": "biweek", "SEMI-MONTH-SALARY": "semimonth"}


def normalize_salary(df: DataFrame, fx: dict[str, float], p: dict) -> DataFrame:
    factors = {"hour": float(p["hours_per_year"]), "day": float(p["days_per_year"]), "week": 52.0, "biweek": 26.0,
               "semimonth": 24.0, "month": 12.0, "year": 1.0}
    lo, hi = float(p["salary_bounds_usd"][0]), float(p["salary_bounds_usd"][1])

    mn, mx = F.col("salary_min"), F.col("salary_max")
    has_any = mn.isNotNull() | mx.isNotNull()
    mid = F.when(mn.isNotNull() & mx.isNotNull(), (mn + mx) / 2).otherwise(F.coalesce(mn, mx))
    bad_range = F.coalesce(has_any & ((mn <= 0) | (mx <= 0) | (mx < mn)), F.lit(False))

    given = F.col("salary_period").isNotNull()
    explicit = F.element_at(_map_literal(PERIOD_MAP), F.upper(F.col("salary_period")))
    inferred = (F.when(~given & (mid < float(p["ashby_hourly_below"])), "hour")
                .when(~given & (mid >= float(p["ashby_annual_from"])), "year"))
    period = F.coalesce(explicit, inferred)

    factor = F.element_at(_map_literal(factors), period)
    usd = F.element_at(_map_literal(fx), F.upper(F.col("salary_currency")))
    annual_mid = mid * factor * usd

    status = (
        F.when(~has_any, "no_salary")
        .when(bad_range, "invalid_range")
        .when(given & explicit.isNull(), "excluded_period")
        .when(period.isNull(), "ambiguous_period")
        .when(usd.isNull(), "unsupported_currency")
        .when((annual_mid < lo) | (annual_mid > hi), "out_of_bounds")
        .otherwise("valid")
    )
    df = df.withColumn("salary_status", status)
    ok = F.col("salary_status") == "valid"
    return (
        df.withColumn("salary_is_valid", ok)
        .withColumn("salary_period_std", F.when(ok, period))
        .withColumn("salary_period_source", F.when(ok, F.when(explicit.isNotNull(), "explicit").otherwise("inferred")))
        .withColumn("salary_usd_year_min", F.when(ok, mn * factor * usd))
        .withColumn("salary_usd_year_max", F.when(ok, mx * factor * usd))
        .withColumn("salary_usd_year_mid", F.when(ok, annual_mid))
    )


def add_company_and_keys(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("job_key", F.concat_ws(":", F.col("source"), F.col("id")))
        .withColumn("company_id", F.col("source_slug"))
        .withColumn("company_name", F.initcap(F.regexp_replace(F.col("source_slug"), r"[-_]+", " ")))
    )


POSTINGS_COLUMNS = [
    "job_key", "id", "company_id", "company_name", "title", "title_normalized", "role_category", "is_ai_title",
    "is_ai_job", "ai_tech_count", "experience_level", "experience_source", "years_exp_min", "employment_type_std",
    "department", "work_mode", "is_remote", "location_raw", "location_clean", "city", "country", "location_source",
    "loc_token_count", "n_locations", "location_region", "posted_ts", "posted_date", "posted_year", "posted_month", "posted_valid",
    "updated_ts", "snapshot_date", "has_description", "description_len", "skills", "n_skills",
    "salary_status", "salary_is_valid", "salary_period_std", "salary_period_source", "salary_currency",
    "salary_usd_year_min", "salary_usd_year_max", "salary_usd_year_mid", "apply_url", "source",
]


def select_postings_columns(df: DataFrame) -> DataFrame:
    return df.select(*POSTINGS_COLUMNS)


def build_job_skills(df: DataFrame, skills: list[dict]) -> DataFrame:
    category = _map_literal({s["name"]: s["category"] for s in skills})
    return (
        df.filter(F.col("has_description"))
        .select("job_key", "source", "company_id", "country", "role_category", "experience_level", "is_ai_job",
                "posted_month", F.explode("skills").alias("skill"))
        .withColumn("skill_category", F.element_at(category, F.col("skill")))
    )

