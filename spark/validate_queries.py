from __future__ import annotations

from collections import Counter
from itertools import combinations

import numpy as np
import pandas as pd

from config.spark_config import hdfs_root

TARGET_EXCLUDE = ["Non-AI", "Other AI/Data"]
LEVEL_ORDER = ["Entry", "Junior", "Mid", "Senior", "Executive", "Unspecified"]
POSTING_COLS = ["job_key", "company_id", "company_name", "title_normalized", "role_category", "experience_level",
                "experience_source", "employment_type_std", "work_mode", "is_remote", "is_ai_job", "country", "city",
                "source", "has_description", "posted_valid", "posted_month", "snapshot_date", "salary_is_valid",
                "salary_usd_year_mid", "salary_status"]
GENERIC = "Artificial Intelligence"


class Report:
    def __init__(self) -> None:
        self.failures = 0

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        print(f"[{'OK  ' if ok else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
        self.failures += int(not ok)


def close(a, b, tol: float = 1.0) -> bool:
    return a is not None and b is not None and not (pd.isna(a) or pd.isna(b)) and abs(float(a) - float(b)) <= tol


def median_ok(values: pd.Series, approx, q: float = 0.5, rank_tol: float = 0.01) -> bool:
    v = np.sort(values.astype(float).to_numpy())
    n = len(v)
    if n == 0 or pd.isna(approx):
        return False
    idx0 = int(np.ceil(q * n)) - 1
    slack = 1 + int(np.ceil(rank_tol * n))
    lo, hi = max(0, idx0 - slack), min(n - 1, idx0 + slack)
    return v[lo] - 1.0 <= float(approx) <= v[hi] + 1.0


def as_map(df: pd.DataFrame, keys: list[str], col: str) -> dict:
    return {(tuple(r[k] for k in keys) if len(keys) > 1 else r[keys[0]]): r[col] for _, r in df.iterrows()}


def validate(spark, cfg: dict, R: dict[str, pd.DataFrame], params: dict) -> int:
    root = hdfs_root(cfg)
    P = spark.read.parquet(f"{root}/processed/job_postings").select(*POSTING_COLS).toPandas()
    S = spark.read.parquet(f"{root}/processed/job_skills").toPandas()
    rep = Report()
    target = P[~P.role_category.isin(TARGET_EXCLUDE)]
    valid = P[P.salary_is_valid.astype(bool)]
    snap = pd.Timestamp(P.snapshot_date.iloc[0])
    window_start = (snap.to_period("M") - 11).to_timestamp().date()

    if "Q01" in R:
        r = R["Q01"].iloc[0]
        exp = (len(P), P.company_id.nunique(), P.title_normalized.nunique(), P.country.nunique(), int(P.is_remote.sum()),
               P.employment_type_std.nunique(), int(P.is_ai_job.sum()), int(P.salary_is_valid.sum()))
        got = tuple(int(r[c]) for c in R["Q01"].columns)
        rep.check("Q01 KPIs", got == exp, f"{got}")

    if "Q02" in R:
        ok = True
        for _, r in R["Q02"].iterrows():
            g = P[P.source == r["source"]]
            ok &= len(g) == r["postings"]
            for col, series in (("pct_with_description", g.has_description), ("pct_valid_posted_date", g.posted_valid),
                                ("pct_country_resolved", g.country.notna()), ("pct_valid_salary", g.salary_is_valid),
                                ("pct_ai_jobs", g.is_ai_job)):
                ok &= close(r[col], 100 * series.astype(bool).mean(), 0.051)
        rep.check("Q02 completeness by source", bool(ok) and len(R["Q02"]) == P.source.nunique())

    if "Q03" in R:
        exp = target.groupby("role_category").size()
        got = as_map(R["Q03"], ["role_category"], "n_postings")
        ordered = list(R["Q03"].sort_values("demand_rank").n_postings)
        rep.check("Q03 role counts + ranking", got == exp.to_dict() and ordered == sorted(exp.values, reverse=True),
                  f"{len(got)} roles, pct sum={R['Q03'].pct_of_target_roles.sum():.2f}")

    if "Q04" in R:
        ct = pd.crosstab(target.role_category, target.experience_level)
        ok = all(int(r[lvl.lower()]) == int(ct.loc[r["role_category"], lvl]) if lvl in ct.columns else int(r[lvl.lower()]) == 0
                 for _, r in R["Q04"].iterrows() for lvl in LEVEL_ORDER)
        rep.check("Q04 role x experience matrix", ok)

    if "Q05" in R:
        W = P[P.posted_valid.astype(bool) & (P.posted_month >= window_start)]
        cnt = W.groupby(["posted_month", "role_category"]).size()
        tot = W.groupby("posted_month").size()
        got = R["Q05"]
        ok = all(cnt[(r["posted_month"], r["role_category"])] == r["n_postings"] and tot[r["posted_month"]] == r["month_total"]
                 for _, r in got.iterrows())
        n_expected = len([k for k in cnt.index if k[1] not in TARGET_EXCLUDE])
        rep.check("Q05 monthly role share (12-month window)", ok and len(got) == n_expected, f"{len(got)} rows")

    if "Q06" in R:
        sc = S[S.skill != GENERIC].groupby("skill").size()
        r6 = R["Q06"]
        n_desc = int(P.has_description.sum())
        ok = (sorted(r6.n_postings, reverse=True) == sorted(sc.values, reverse=True)[:15]
              and all(sc[r["skill"]] == r["n_postings"] and close(r["pct_of_postings_with_description"], 100 * sc[r["skill"]] / n_desc, 0.006)
                      for _, r in r6.iterrows()))
        rep.check("Q06 top 15 skills", ok, f"top: {list(r6.skill[:3])}")

    if "Q07" in R:
        sk = S[S.role_category.isin(set(target.role_category)) & (S.skill != GENERIC)]
        ok = True
        for role, g in R["Q07"].groupby("role_category"):
            c = sk[sk.role_category == role].groupby("skill").size().reset_index(name="n")
            c = c.sort_values(["n", "skill"], ascending=[False, True]).head(5)
            ok &= list(g.sort_values("skill_rank").skill) == list(c.skill) and list(g.sort_values("skill_rank").n_postings) == list(c.n)
        rep.check("Q07 top 5 skills per role (ranking and ties)", bool(ok), f"{R['Q07'].role_category.nunique()} roles")

    if "Q08" in R:
        pairs = Counter()
        for _, skills in S[S.skill != GENERIC].groupby("job_key").skill:
            pairs.update(combinations(sorted(set(skills)), 2))
        exp = sorted(pairs.items(), key=lambda kv: (-kv[1], kv[0][0], kv[0][1]))[:20]
        got = [((r["skill_1"], r["skill_2"]), int(r["n_postings"])) for _, r in R["Q08"].iterrows()]
        rep.check("Q08 top 20 skill pairs", got == exp, f"top pair: {got[0] if got else None}")

    if "Q09" in R:
        v = valid.salary_usd_year_mid.astype(float)
        bins = np.minimum(np.floor(v / 25000) * 25000, 500000).astype(int).value_counts().to_dict()
        rep.check("Q09 salary histogram", as_map(R["Q09"], ["salary_bin_start_usd"], "n_postings") == bins, f"{len(bins)} bins")

    if "Q10" in R:
        r, v = R["Q10"].iloc[0], valid.salary_usd_year_mid.astype(float)
        ok = (r["postings"] == len(P) and r["valid_salary_postings"] == len(valid)
              and r["postings_with_salary_data"] == int((P.salary_status != "no_salary").sum())
              and close(r["avg_salary_usd"], v.mean()) and close(r["min_salary_usd"], v.min()) and close(r["max_salary_usd"], v.max())
              and all(median_ok(v, r[c], q) for c, q in (("p25_salary_usd", .25), ("median_salary_usd", .5), ("p75_salary_usd", .75), ("p95_salary_usd", .95))))
        rep.check("Q10 salary summary + coverage", bool(ok), f"valid={len(valid):,} median~{r['median_salary_usd']:,.0f}")

    def grouped_salary(qid: str, keys: list[str], frame: pd.DataFrame, min_n: int) -> None:
        if qid not in R:
            return
        g = frame.groupby(keys[0] if len(keys) == 1 else keys).salary_usd_year_mid
        ok, df = True, R[qid]
        for _, r in df.iterrows():
            key = tuple(r[k] for k in keys) if len(keys) > 1 else r[keys[0]]
            vals = g.get_group(key).astype(float)
            ok &= len(vals) == r["n_valid_salaries"] and len(vals) >= min_n and close(r["avg_salary_usd"], vals.mean())
            if "median_salary_usd" in df.columns:
                ok &= median_ok(vals, r["median_salary_usd"])
        rep.check(f"{qid} grouped salary stats (n, avg, median)", bool(ok), f"{len(df)} groups")

    grouped_salary("Q11", ["role_category"], valid, params["min_n_group"])
    if "Q12" in R:
        v = valid.assign(job_type=np.where(valid.is_ai_job.astype(bool), "AI job", "Other job"))
        grouped_salary("Q12", ["experience_level", "job_type"], v, params["min_n_group"])
    if "Q13" in R:
        vc = valid[valid.country.notna()]
        grouped_salary("Q13", ["country"], vc, params["min_n_country"])
        eligible = vc.groupby("country").size()
        eligible = eligible[eligible >= params["min_n_country"]].sort_values(ascending=False)
        rep.check("Q13 returns the largest eligible countries", list(R["Q13"].n_valid_salaries) == list(eligible.head(20).values))
    grouped_salary("Q14", ["employment_type_std"], valid, params["min_n_group"])

    if "Q15" in R:
        c = P[P.country.notna()].groupby("country").agg(n=("job_key", "size"), ai=("is_ai_job", "sum"))
        top = c.sort_values("n", ascending=False).head(15)
        got = R["Q15"]
        ok = (list(got.n_postings) == list(top.n)
              and all(c.loc[r["country"], "n"] == r["n_postings"] and c.loc[r["country"], "ai"] == r["n_ai_postings"]
                      and close(r["pct_of_resolved_postings"], 100 * r["n_postings"] / c.n.sum(), 0.006) for _, r in got.iterrows()))
        rep.check("Q15 country demand", bool(ok), f"top: {list(got.country[:3])}")

    if "Q16" in R:
        c = P[P.city.notna() & P.country.notna()].groupby(["city", "country"]).size().sort_values(ascending=False)
        got = R["Q16"]
        rep.check("Q16 top cities", list(got.n_postings) == list(c.head(15).values)
                  and all(c[(r["city"], r["country"])] == r["n_postings"] for _, r in got.iterrows()))

    if "Q17" in R:
        c = P.groupby("work_mode").size()
        rep.check("Q17 work mode split", as_map(R["Q17"], ["work_mode"], "n_postings") == c.to_dict() and abs(R["Q17"].pct_of_postings.sum() - 100) < 0.1)

    if "Q18" in R:
        c = P[P.country.notna()].groupby("country").size().sort_values(ascending=False)
        got = R["Q18"]
        ok = list(got.n_postings) == list(c.head(10).values)
        for _, r in got.iterrows():
            g = P[P.country == r["country"]]
            ok &= all(int((g.work_mode == m).sum()) == r[m.lower()] for m in ("Remote", "Hybrid", "Onsite", "Unknown"))
        rep.check("Q18 work mode in top 10 countries", bool(ok))

    if "Q19" in R:
        c = P[P.country.notna()].groupby("country").size().sort_values(ascending=False)
        top8 = set(c.head(8).index)
        t = target[target.country.isin(top8)].groupby(["country", "role_category"]).size()
        got = R["Q19"]
        ok = all(t[(r["country"], r["role_category"])] == r["n_postings"] for _, r in got.iterrows()) and len(got) == len(t)
        ok &= all(abs(g.pct_within_country_target_roles.sum() - 100) < 0.5 for _, g in got.groupby("country"))
        rep.check("Q19 role mix in top 8 countries", bool(ok), f"{len(got)} rows")

    if "Q20" in R:
        c = P.groupby(["experience_level", "experience_source"]).size()
        got = R["Q20"]
        rep.check("Q20 experience level + basis", all(c[(r["experience_level"], r["experience_source"])] == r["n_postings"] for _, r in got.iterrows())
                  and len(got) == len(c) and abs(got.pct_of_postings.sum() - 100) < 0.1)

    if "Q21" in R:
        sk = S[(S.experience_level != "Unspecified") & (S.skill != GENERIC)]
        ok = True
        for lvl, g in R["Q21"].groupby("experience_level"):
            c = sk[sk.experience_level == lvl].groupby("skill").size().reset_index(name="n").sort_values(["n", "skill"], ascending=[False, True]).head(5)
            gg = g.sort_values("skill_rank")
            ok &= list(gg.skill) == list(c.skill) and list(gg.n_postings) == list(c.n)
        rep.check("Q21 top 5 skills per experience level", bool(ok), f"{R['Q21'].experience_level.nunique()} levels")

    if "Q22" in R:
        a = S[S.skill_category == "ai_technology"].groupby("skill").agg(n=("job_key", "size"), ai=("is_ai_job", "sum"))
        got = R["Q22"]
        rep.check("Q22 AI technology demand", all(a.loc[r["skill"], "n"] == r["n_postings"] and a.loc[r["skill"], "ai"] == r["n_in_ai_jobs"]
                                                  for _, r in got.iterrows()) and len(got) == len(a))

    if "Q23" in R:
        W = P[P.has_description.astype(bool) & P.posted_valid.astype(bool) & (P.posted_month >= window_start)]
        mt = W.groupby("posted_month").size()
        mt = mt[mt >= params["min_month_postings"]]
        t = S[(S.skill_category == "ai_technology") & (S.skill != GENERIC) & S.posted_month.notna() & S.posted_month.isin(mt.index)]
        t = t.groupby(["posted_month", "skill"]).size()
        got = R["Q23"]
        ok = len(got) == len(t) and all(t[(r["posted_month"], r["skill"])] == r["n_postings"] and mt[r["posted_month"]] == r["n_postings_with_description"]
                                        for _, r in got.iterrows())
        rep.check("Q23 AI technology share by month", bool(ok), f"{len(got)} rows, {len(mt)} months")

    if "Q24" in R:
        c = P[P.country.notna() & P.has_description.astype(bool)].groupby("country").size().sort_values(ascending=False)
        top8 = set(c.head(8).index)
        t = S[(S.skill_category == "ai_technology") & (S.skill != GENERIC) & S.country.isin(top8)].groupby(["country", "skill"]).size()
        got = R["Q24"]
        rep.check("Q24 AI technologies in top 8 countries", len(got) == len(t) and all(t[(r["country"], r["skill"])] == r["n_postings"] for _, r in got.iterrows()))

    if "Q25" in R:
        roles = set(target.role_category)
        t = S[(S.skill_category == "ai_technology") & (S.skill != GENERIC) & S.role_category.isin(roles)].groupby(["role_category", "skill"]).size()
        got = R["Q25"]
        rep.check("Q25 AI technologies by role", len(got) == len(t) and all(t[(r["role_category"], r["skill"])] == r["n_postings"] for _, r in got.iterrows()))

    if "Q26" in R:
        c = P.groupby("company_id").agg(n=("job_key", "size"), ai=("is_ai_job", "sum")).reset_index()
        c["rank"] = c.ai.rank(method="min", ascending=False).astype(int)
        top = c[c["rank"] <= 20].sort_values(["rank", "company_id"])
        got = R["Q26"]
        cum_last = 100 * top.ai.sum() / c.ai.sum()
        ok = (list(got.company_id) == list(top.company_id) and list(got.n_ai_postings) == list(top.ai)
              and close(got.cum_pct_of_all_ai_postings.iloc[-1], cum_last, 0.006) and got.cum_pct_of_all_ai_postings.is_monotonic_increasing)
        rep.check("Q26 top AI employers + cumulative share", bool(ok), f"top: {list(got.company_name[:2])}, top-20 share {cum_last:.1f}%")

    if "Q27" in R:
        ai = P[P.is_ai_job.astype(bool)]
        top10 = ai.groupby("company_id").size().reset_index(name="n").sort_values(["n", "company_id"], ascending=[False, True]).head(10)
        t = ai[ai.company_id.isin(top10.company_id)].groupby(["company_id", "role_category"]).size()
        got = R["Q27"]
        ok = len(got) == len(t) and all(t[(r["company_id"], r["role_category"])] == r["n_postings"] for _, r in got.iterrows())
        ok &= all(abs(g.pct_of_company_ai_postings.sum() - 100) < 0.5 for _, g in got.groupby("company_id"))
        rep.check("Q27 role mix of top 10 AI employers", bool(ok))

    if "Q28" in R:
        grouped_salary("Q28", ["company_id"], valid, params["min_n_company"])

    return rep.failures

