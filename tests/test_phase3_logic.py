from __future__ import annotations

import random
import re
import sys
import tempfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "spark"), str(ROOT)]

import spark_session

spark_session.ensure_pyspark()

from pyspark.sql import functions as F

from config.spark_config import load_config, resolve
import ingestion
import preprocessing as prep
import transformation as tf
from skill_prefilter import literal_hits, required_literals

FAILURES: list[str] = []


def check(name: str, got, expected) -> None:
    ok = got == expected
    print(f"  [{'OK' if ok else 'FAIL'}] {name}" + ("" if ok else f"\n         expected={expected!r}\n         got     ={got!r}"))
    if not ok:
        FAILURES.append(name)


def raw_row(**kw):
    base = dict(id="x", source_slug="acme-corp", title="Software Engineer", apply_url="https://x/1", description_html=None,
                employment_type=None, department=None, locations=["Remote"], remote=None, posted_at=None, updated_at=None,
                salary_min=None, salary_max=None, salary_currency=None, salary_period=None, source="ashby")
    base.update(kw)
    return tuple(base[f.name] for f in ingestion.RAW_SCHEMA)


def make_df(spark, rows):
    df = spark.createDataFrame(rows, ingestion.RAW_SCHEMA)
    return df.withColumn("snapshot_date", F.lit("2026-11-24").cast("date"))


def main() -> None:
    cfg = load_config()
    cfg["spark"].update({"master": "local[2]", "driver_memory": "1g", "shuffle_partitions": 4})
    cfg["hdfs"]["uri"] = "file:///"
    spark = spark_session.get_spark(cfg, app_name="phase3-tests")
    p = cfg["pipeline"]
    skills = tf.load_skills(resolve(cfg, p["skills_file"]))
    fx = tf.load_fx(resolve(cfg, p["fx_file"]))
    ref = tf.load_location_reference(resolve(cfg, p["reference_dir"]))


    print("1. Location standardisation")
    cases = [
        (["San Francisco, CA"], "United States", "San Francisco"),
        (["New York, NY"], "United States", "New York"),
        (["NYC"], "United States", "New York"),
        (["London"], "United Kingdom", "London"),
        (["London, United Kingdom"], "United Kingdom", "London"),
        (["London, ON"], "Canada", "London"),
        (["Cambridge, MA"], "United States", "Cambridge"),
        (["Pune, IN"], "India", "Pune"),
        (["Bangalore, Karnataka, India"], "India", "Bengaluru"),
        (["Berlin, DE"], "Germany", "Berlin"),
        (["Toronto, ON"], "Canada", "Toronto"),
        (["Remote (United States)"], "United States", None),
        (["United States - Remote"], "United States", None),
        (["US-Remote"], "United States", None),
        (["Remote"], None, None),
        (["Singapore"], "Singapore", "Singapore"),
        (["München, Germany"], "Germany", "Munich"),
        (["Austin, Texas"], "United States", "Austin"),
        (["California"], "United States", None),
        (["Smalltown, Texas"], "United States", "Smalltown"),
        (["Atlantis"], None, None),
        ([], None, None),
        (["San Francisco Office"], "United States", "San Francisco"),
        (["Bangalore HQ"], "India", "Bengaluru"),
        (["Columbia, MO (Headquarters)"], "United States", "Columbia"),
        (["US > Arizona > Phoenix"], "United States", "Phoenix"),
        (["US > Arizona > Smallville"], "United States", "Smallville"),
        (["US-CA-Menlo Park"], "United States", "Menlo Park"),
        (["Gräfelfing/Munich"], "Germany", "Munich"),
        (["Metzingen / Riederich"], "Germany", "Metzingen"),
        (["Gangnam District, Seoul"], "South Korea", "Seoul"),
        (["North Vancouver, BC (Corporate)"], "Canada", "North Vancouver"),
        (["Metro Manila"], "Philippines", "Manila"),
        (["Hub - San Francisco"], "United States", "San Francisco"),
        (["San Francisco-HQ"], "United States", "San Francisco"),
        (["New York office"], "United States", "New York"),

        (["Olathe KS"], "United States", "Olathe"),
        (["Soho Beach House Miami, 4385 Collins Ave, Miami Beach, FL 33140"], "United States", "Miami Beach"),
        (["510 East 62nd Street, New York, NY 10065"], "United States", "New York"),
        (["10777 Westheimer Road, Suite 400, Houston, Texas 77042"], "United States", "Houston"),
        (["Remote in the USA"], "United States", None),
        (["Remote - US Only"], "United States", None),
        (["Remote in the U.S."], "United States", None),
        (["Remote in the United States"], "United States", None),
        (["Berlin Metropolitain Area"], "Germany", "Berlin"),
        (["New York Metropolitan - Hybrid"], "United States", "New York"),
        (["AZ_Mesa_HQ"], "United States", "Mesa"),
        (["\u0130stanbul"], "Turkey", "Istanbul"),
        (["King Abdullah Economic City, 02"], "Saudi Arabia", "King Abdullah Economic City"),
        (["Raanana, Center District"], "Israel", "Raanana"),
        (["Aachen"], "Germany", "Aachen"),
        (["Baku"], "Azerbaijan", "Baku"),
        (["Saint-Denis"], "France", "Saint-Denis"),
        (["N/A"], None, None),
        (["Fully Remote"], None, None),
        (["Americas (USA or Canada)"], None, None),
    ]
    rows = [raw_row(id=str(i), locations=c[0]) for i, c in enumerate(cases)]
    out = {r["id"]: r for r in tf.standardize_locations(make_df(spark, rows), ref).select("id", "country", "city").collect()}
    for i, (loc, country, city) in enumerate(cases):
        check(f"{loc!r} -> {country}/{city}", (out[str(i)]["country"], out[str(i)]["city"]), (country, city))

    region_cases = [(["Europe"], "Europe"), (["World Wide - Remote"], "Global"), (["Home based - EMEA"], "EMEA"),
                    (["Remote - Worldwide"], "Global"), (["LATAM"], "Latin America"), (["Remoto"], None), (["Berlin, Germany"], None),
                    (["Anywhere in Latin America"], "Latin America"), (["Home Based - Americas"], "Americas"),
                    (["Americas (USA or Canada)"], "Americas"), (["Nationwide"], "Multiple"), (["All Locations"], "Multiple")]
    rows = [raw_row(id=str(i), locations=c[0]) for i, c in enumerate(region_cases)]
    out = {r["id"]: r for r in tf.standardize_locations(make_df(spark, rows), ref).select("id", "country", "location_region").collect()}
    for i, (loc, region) in enumerate(region_cases):
        check(f"{loc!r} -> region {region} (country stays empty for region-only strings)",
              (out[str(i)]["location_region"], out[str(i)]["country"] if region else "n/a"), (region, None if region else "n/a"))


    print("2. Role category and experience level")
    titles = [
        ("Senior Machine Learning Engineer", "Machine Learning Engineer", "Senior"),
        ("Data Scientist", "Data Scientist", "Unspecified"),
        ("Staff Data Engineer", "Data Engineer", "Senior"),
        ("Junior AI Engineer", "AI Engineer", "Junior"),
        ("NLP Research Scientist", "Research Scientist", "Unspecified"),
        ("Generative AI Engineer", "Generative AI Engineer", "Unspecified"),
        ("Computer Vision Engineer II", "Computer Vision Engineer", "Mid"),
        ("Deep Learning Engineer", "Deep Learning Engineer", "Unspecified"),
        ("Director of Machine Learning", "Other AI/Data", "Executive"),
        ("AI Product Manager", "Other AI/Data", "Mid"),
        ("Machine Learning Intern", "Machine Learning Engineer", "Entry"),
        ("Account Executive", "Non-AI", "Unspecified"),
        ("Research Scientist, Biology", "Non-AI", "Unspecified"),
        ("Software Engineer I", "Non-AI", "Junior"),
    ]
    rows = [raw_row(id=str(i), title=t[0]) for i, t in enumerate(titles)]
    df = make_df(spark, rows).withColumn("years_exp_min", F.lit(None).cast("int"))
    df = tf.derive_experience(tf.classify_roles(df))
    out = {r["id"]: r for r in df.select("id", "role_category", "experience_level").collect()}
    for i, (title, role, level) in enumerate(titles):
        check(f"{title!r} -> {role} / {level}", (out[str(i)]["role_category"], out[str(i)]["experience_level"]), (role, level))

    print("   years-in-description fallback")
    df = make_df(spark, [raw_row(id=str(i), title="Software Engineer") for i in range(5)])
    df = df.withColumn("years_exp_min", F.expr("array(0, 2, 4, 7, null)[int(id)]"))
    out = {r["id"]: r["experience_level"] for r in tf.derive_experience(df).select("id", "experience_level").collect()}
    check("years 0/2/4/7/none -> Entry/Junior/Mid/Senior/Unspecified", [out[str(i)] for i in range(5)],
          ["Entry", "Junior", "Mid", "Senior", "Unspecified"])


    print("3. Skills extraction (presence per posting, HTML-escaped input)")
    html_a = ("&lt;p&gt;We use Python, PyTorch and SQL daily. Python again! Experience with C++ and Docker. "
              "5+ years of experience required. We build LLM and RAG pipelines using machine learning.&lt;/p&gt;")
    html_b = "<ul><li>Java and JavaScript</li><li>MySQL, NoSQL</li><li>Kubernetes (k8s)</li><li>3-5 years of relevant experience</li></ul>" + " x" * 30
    html_e = "We are an AI company. Our team applies machine learning to everyday problems and we are hiring now. " + "word " * 10
    rows = [raw_row(id="a", description_html=html_a), raw_row(id="b", description_html=html_b),
            raw_row(id="c", description_html="short"), raw_row(id="d", description_html=None),
            raw_row(id="e", description_html=html_e)]
    df = tf.add_text_features(make_df(spark, rows), skills, int(p["min_description_chars"]))
    out = {r["id"]: r for r in df.select("id", "skills", "n_skills", "ai_tech_count", "years_exp_min", "has_description").collect()}
    check("posting a skills (each once, sorted)", out["a"]["skills"],
          sorted(["C++", "Docker", "LLM", "Machine Learning", "PyTorch", "Python", "RAG", "SQL"]))
    check("posting a years_exp_min == 5", out["a"]["years_exp_min"], 5)
    check("posting a ai_tech_count == 3 (LLM, RAG, Machine Learning)", out["a"]["ai_tech_count"], 3)
    check("posting b: Java yes, JavaScript/MySQL/NoSQL no, k8s yes", out["b"]["skills"], ["Java", "Kubernetes"])
    check("posting b years range '3-5' -> 3", out["b"]["years_exp_min"], 3)
    check("bare 'AI' is a skill but NOT counted in ai_tech_count (only Machine Learning counts)",
          (out["e"]["skills"], out["e"]["ai_tech_count"]), (["Artificial Intelligence", "Machine Learning"], 1))
    check("short/null descriptions have no skills array", (out["c"]["skills"], out["d"]["skills"], out["c"]["has_description"]), (None, None, False))


    print("4. Salary normalisation")
    S = [
        ("lever-year", 100000.0, 120000.0, "USD", "PER-YEAR-SALARY", "valid", 110000.0),
        ("lever-hour", 40.0, 60.0, "USD", "PER-HOUR-WAGE", "valid", 50.0 * 2080),
        ("lever-month", 5000.0, 7000.0, "USD", "PER-MONTH-SALARY", "valid", 6000.0 * 12),
        ("ashby-annual-inferred", 150000.0, 200000.0, "USD", None, "valid", 175000.0),
        ("ashby-hourly-inferred", 50.0, 70.0, "USD", None, "valid", 60.0 * 2080),
        ("ashby-ambiguous", 5000.0, 6000.0, "USD", None, "ambiguous_period", None),
        ("one-time", 1000.0, 1000.0, "USD", "ONE-TIME", "excluded_period", None),
        ("gbp", 80000.0, 100000.0, "GBP", "PER-YEAR-SALARY", "valid", 90000.0 * fx["GBP"]),
        ("eur", 60000.0, 80000.0, "EUR", "PER-YEAR-SALARY", "valid", 70000.0 * fx["EUR"]),
        ("php-unsupported", 900000.0, 1200000.0, "PHP", "PER-YEAR-SALARY", "unsupported_currency", None),
        ("zero", 0.0, 0.0, "USD", "PER-YEAR-SALARY", "invalid_range", None),
        ("max-below-min", 90000.0, 50000.0, "USD", "PER-YEAR-SALARY", "invalid_range", None),
        ("absurd", 80000000.0, 80000000.0, "USD", "PER-YEAR-SALARY", "out_of_bounds", None),
        ("tiny-annual", 2000.0, 3000.0, "USD", "PER-YEAR-SALARY", "out_of_bounds", None),
        ("none", None, None, None, None, "no_salary", None),
    ]
    rows = [raw_row(id=s[0], salary_min=s[1], salary_max=s[2], salary_currency=s[3], salary_period=s[4]) for s in S]
    out = {r["id"]: r for r in tf.normalize_salary(make_df(spark, rows), fx, p)
           .select("id", "salary_status", "salary_usd_year_mid", "salary_period_source").collect()}
    for sid, _, _, _, _, status, annual in S:
        r = out[sid]
        got_val = None if r["salary_usd_year_mid"] is None else round(r["salary_usd_year_mid"], 2)
        check(f"{sid}: {status}", (r["salary_status"], got_val), (status, None if annual is None else round(annual, 2)))
    check("period_source explicit vs inferred", (out["lever-year"]["salary_period_source"], out["ashby-annual-inferred"]["salary_period_source"]),
          ("explicit", "inferred"))


    print("5. Dates, deduplication, employment type, work mode")
    rows = [
        raw_row(id="d1", posted_at="2026-08-17T03:58:42.064+00:00", updated_at="2026-11-01T00:00:00Z"),
        raw_row(id="d2", posted_at="2026-09-01T10:00:00+00:00"),
        raw_row(id="d3", posted_at="2026-10-05"),
        raw_row(id="d4", posted_at="2026-08-17T03:58:42.1234567+00:00"),
        raw_row(id="d5", posted_at="2009-12-05T00:00:00Z"),
        raw_row(id="d6", posted_at="2027-03-01T00:00:00Z"),
        raw_row(id="d7", posted_at="not a date"),
    ]
    df = prep.parse_dates(make_df(spark, rows), p["posted_valid_min"])
    out = {r["id"]: r for r in df.select("id", "posted_valid", "posted_month", "posted_ts").collect()}
    check("ISO variants parse (ms, offset, date-only, 7-digit fraction)",
          [out[k]["posted_ts"] is not None for k in ("d1", "d2", "d3", "d4")], [True] * 4)
    check("valid flags: 2026 dates valid; 2009, future, junk invalid", [out[k]["posted_valid"] for k in ("d1", "d2", "d3", "d4", "d5", "d6", "d7")],
          [True, True, True, True, False, False, False])
    check("posted_month is first of month", out["d1"]["posted_month"], date(2026, 8, 1))

    rows = [
        raw_row(id="dup", source="ashby", title="old", updated_at="2026-01-01T00:00:00Z"),
        raw_row(id="dup", source="ashby", title="new", updated_at="2026-06-01T00:00:00Z"),
        raw_row(id="dup", source="lever", title="other-source"),
        raw_row(id="solo", source="ashby", title="solo"),
    ]
    df = prep.deduplicate(prep.parse_dates(make_df(spark, rows), p["posted_valid_min"]))
    got = sorted((r["source"], r["id"], r["title"]) for r in df.select("source", "id", "title").collect())
    check("dedupe keeps newest per (source, id)", got, [("ashby", "dup", "new"), ("ashby", "solo", "solo"), ("lever", "dup", "other-source")])

    et = ["FullTime", "Full-time", "Full-Time", "Full Time", "full_time", "Contract", "Part Time", "Internship", "Fixed-term", None, "Volunteer"]
    df = prep.normalize_employment_type(make_df(spark, [raw_row(id=str(i), employment_type=e) for i, e in enumerate(et)]))
    out = {r["id"]: r["employment_type_std"] for r in df.select("id", "employment_type_std").collect()}
    check("employment types", [out[str(i)] for i in range(len(et))],
          ["Full-time"] * 5 + ["Contract/Temporary", "Part-time", "Internship", "Contract/Temporary", "Unknown", "Other"])

    wm = [(["Remote"], None), (["London (Hybrid)"], True), (["Berlin"], True), (["Berlin"], False), (["Berlin"], None),
          (["Remoto"], None), (["Home based - EMEA"], None)]
    df = prep.derive_work_mode(make_df(spark, [raw_row(id=str(i), locations=l, remote=r) for i, (l, r) in enumerate(wm)]))
    out = {r["id"]: r["work_mode"] for r in df.select("id", "work_mode").collect()}
    check("work mode", [out[str(i)] for i in range(len(wm))], ["Remote", "Hybrid", "Remote", "Onsite", "Unknown", "Remote", "Remote"])


    print("6. End-to-end on a tiny dataset (also checks the output column list)")
    import run_phase3
    rows = [raw_row(id="1", title="Senior Data Scientist", locations=["Berlin, Germany"], remote=False,
                    description_html="<p>Python and SQL. 6 years of experience. machine learning</p>" + " word" * 20,
                    posted_at="2026-10-01T00:00:00Z", salary_min=90000.0, salary_max=110000.0, salary_currency="EUR",
                    salary_period="PER-YEAR-SALARY", employment_type="FullTime")]
    tmp = ROOT / "data" / "staging" / "unit_test_raw"
    spark.createDataFrame(rows, ingestion.RAW_SCHEMA).drop("source").write.mode("overwrite").parquet(str(tmp / "source=lever"))
    cfg["dataset"]["snapshot_date"] = "2026-11-24"
    _, final, _ = run_phase3.build_pipeline(spark, cfg, "file:///" + tmp.as_posix().lstrip("/"), None)
    check("output columns == POSTINGS_COLUMNS", final.columns, tf.POSTINGS_COLUMNS)
    row = final.collect()[0].asDict()
    check("end-to-end row", (row["role_category"], row["experience_level"], row["country"], row["work_mode"], row["skills"],
                              row["salary_status"], round(row["salary_usd_year_mid"])),
          ("Data Scientist", "Senior", "Germany", "Onsite", ["Machine Learning", "Python", "SQL"], "valid", round(100000 * fx["EUR"])))
    import shutil
    shutil.rmtree(tmp, ignore_errors=True)


    print("7. Regression guards: skill prefilter, reference-CSV padding, n_locations")
    pool = ["Python", "python3", "SQL", "MySQL", "NoSQL", "Java", "JavaScript", "C++", "c++", "Scala", "TensorFlow", "tensor flow",
            "PyTorch", "py torch", "scikit-learn", "sklearn", "pandas", "NumPy", "AWS", "Amazon Web Services", "Azure", "GCP",
            "Google Cloud", "Docker", "Kubernetes", "k8s", "PySpark", "Apache Spark", "Spark SQL", "Databricks", "Hadoop", "Kafka",
            "AI", "artificial intelligence", "ML", "machine learning", "machine-learning", "deep learning", "NLP",
            "natural language processing", "natural language understanding", "computer vision", "generative AI", "GenAI",
            "Gen-AI", "LLM", "LLMs", "large language models", "RAG", "retrieval-augmented", "retrieval augmented", "MLOps",
            "ML Ops", "ops", "said", "BRAIN", "aid", "agent", "5+ years of experience", "3-5 years experience", "10 years",
            "experience", "and", "the", "team", "we", "use", ".", ",", "<b>x</b>", "&amp;", "&lt;i&gt;"]
    rnd = random.Random(2026)
    casefn = [str, str.upper, str.lower, str.title]

    def fuzz_text() -> str:
        return " ".join(rnd.choice(casefn)(rnd.choice(pool)) for _ in range(rnd.randint(1, 14))) + " " + "filler " * 10

    corpus = [fuzz_text() for _ in range(4000)]


    gates = {sk["name"]: required_literals(sk["pattern"]) for sk in skills}
    ungated = [n for n, g in gates.items() if g is None]
    if ungated:
        print(f"  [INFO] no gate derivable for {ungated}: those regexes run on every row (correct, just slower)")
    violations = []
    for sk in skills:
        if gates[sk["name"]] is None:
            continue
        rx = re.compile(sk["pattern"])
        for t in corpus:
            if rx.search(t) and not literal_hits(t, t.lower(), gates[sk["name"]]):
                violations.append((sk["name"], t[:80]))
                break
    check("prefilter gate is never stricter than the regex (4000 fuzzed texts x every skill)", violations, [])


    texts = corpus[:600] + ["x" * 70, None, "short"]
    rows7 = [raw_row(id=str(i), description_html=("<p>" + t + "</p>") if t else None) for i, t in enumerate(texts)]
    cols = ["id", "has_description", "skills", "n_skills", "ai_tech_count", "years_exp_min", "description_len"]
    on = tf.add_text_features(make_df(spark, rows7), skills, 50, prefilter=True).select(*cols)
    off = tf.add_text_features(make_df(spark, rows7), skills, 50, prefilter=False).select(*cols)
    key = lambda r: r["id"]
    got_on, got_off = sorted(on.collect(), key=key), sorted(off.collect(), key=key)
    n_with_skills = sum(1 for r in got_off if r["skills"])
    check(f"skill/years features identical with and without the prefilter ({len(got_off)} rows, {n_with_skills} with skills)",
          [r.asDict() for r in got_on], [r.asDict() for r in got_off])
    check("the equivalence corpus really exercises skills (not a vacuous test)", n_with_skills > 300, True)


    with tempfile.TemporaryDirectory() as tmp_dir:
        padded = Path(tmp_dir) / "fx.csv"
        padded.write_text("currency, units_per_eur, usd_per_unit, rate_date , source\nAED     ,        4.0262,     0.272294, 2026-11-24, peg\n",
                          encoding="utf-8")
        check("padded CSV is read with clean keys and values", tf._read_csv(padded),
              [{"currency": "AED", "units_per_eur": "4.0262", "usd_per_unit": "0.272294", "rate_date": "2026-11-24", "source": "peg"}])
    check("shipped fx table has clean currency keys", [k for k in fx if k != k.strip() or k != k.upper()], [])
    dirty = [(name, k) for name, table in ref.items() if isinstance(table, dict) for k, v in table.items()
             if k != k.strip() or (isinstance(v, str) and v != v.strip())]
    check("shipped location reference has no padded keys or values", dirty, [])


    df = tf.standardize_locations(make_df(spark, [raw_row(id="n", locations=None), raw_row(id="z", locations=[]),
                                                 raw_row(id="t", locations=["Berlin", "Paris"])]), ref)
    out = {r["id"]: r["n_locations"] for r in df.select("id", "n_locations").collect()}
    check("n_locations: NULL list -> NULL, empty -> 0, two entries -> 2", (out["n"], out["z"], out["t"]), (None, 0, 2))

    spark.stop()
    print()
    if FAILURES:
        sys.exit(f"{len(FAILURES)} CHECK(S) FAILED: {FAILURES}")
    print("ALL PHASE 3 LOGIC CHECKS PASSED")


if __name__ == "__main__":
    main()

