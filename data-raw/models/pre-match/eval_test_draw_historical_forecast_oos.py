#!/usr/bin/env python3
"""
eval_test_draw_historical_forecast_oos.py

True Zero-Lookahead Test / First-Class Draw OOS Benchmark using real historical
weather forecasts from Open-Meteo's Previous Runs API
(https://previous-runs-api.open-meteo.com/v1/forecast).

Why this benchmark exists:
  `main.venue_weather_daily` stores ERA5 observed rainfall (actual Days 1-5 rain
  AFTER match start = weather hindsight). Evaluating `adjust_test_draw_with_weather()`
  against ERA5 inflates Draw log-loss gains and ROI.

Zero-lookahead alignment:
  For a match starting on `d0 = match_date` spanning days `k = 0..4` (`d0..d4`),
  Open-Meteo's Previous Runs API archives hourly precipitation from forecast runs
  issued `p = 0..7` days before each target date (`precipitation` for `p=0`,
  `precipitation_previous_day{p}` for `p=1..7`), available from 2024-02-12 onward.
  A forecast issued `L` days before match start (on date `d0 - L`) predicts:
    - Day 1 (`d0`): lead `L`   (`previous_day{L}`)
    - Day 2 (`d1`): lead `L+1` (`previous_day{L+1}`)
    - Day 3 (`d2`): lead `L+2` (`previous_day{L+2}`)
    - Day 4 (`d3`): lead `L+3` (`previous_day{L+3}`)
    - Day 5 (`d4`): lead `L+4` (`previous_day{L+4}`)
  Every day's rainfall comes strictly from the single forecast run issued on
  `d0 - L` (ZERO post-start leakage):
    - T-0d (Day-1 00Z): exact 5-day forecast (leads 0..4, max 4 <= 7)
    - T-1d (d0 - 1d):   exact 5-day forecast (leads 1..5, max 5 <= 7)
    - T-2d (d0 - 2d):   exact 5-day forecast (leads 2..6, max 6 <= 7)
    - T-3d (d0 - 3d):   exact 5-day forecast (leads 3..7, max 7 <= 7)
    - T-5d (d0 - 5d):   strict single-issue Days 1-3 (leads 5..7) scaled by 5/3
                        (Open-Meteo previous-runs archive caps at previous_day7)
    - T-7d (d0 - 7d):   strict single-issue Day 1 (lead 7) scaled by 5
    - H7d-all5:         each of Days 1-5 at its 7-day-ahead forecast (previous_day7,
                        issued d0-7..d0-3, strictly pre-match, avg lead 5d pre-start)

Caches raw API responses outside git at:
  C:/dev/local_odds_cache/weather/test_draw_hist_fc.json
"""

from __future__ import annotations

import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

DB_PATH = "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
BF_PATH = "C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"
CACHE_PATH = Path("C:/dev/local_odds_cache/weather/test_draw_hist_fc.json")

PREV_RUNS_MIN_DATE = pd.Timestamp("2024-02-12")
N_BOOT = 10000
BOOT_SEED = 42

TEAM_ALIASES = {
    "warickshire": "warwickshire",
    "northern brave": "northern districts",
    "canterbury kings": "canterbury",
    "wellington firebirds": "wellington",
    "otago volts": "otago",
}


def norm_team(x: object) -> str:
    s = re.sub(r"[^a-zA-Z0-9]+", " ", str(x)).strip().lower()
    s = re.sub(r"\bwomen\b", "", s).strip()
    return TEAM_ALIASES.get(s, s)


def sigmoid(z: np.ndarray | float) -> np.ndarray | float:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -30.0, 30.0)))


def logit(p: np.ndarray | float) -> np.ndarray | float:
    p_c = np.clip(p, 1e-6, 1.0 - 1e-6)
    return np.log(p_c / (1.0 - p_c))


def sw_test_expected_overs_lost(rain_5d_mm: float, rain_days: float | None = None) -> tuple[float, float]:
    """Exact replica of sportweather::sw_test_expected_overs_lost()."""
    r5 = max(0.0, float(rain_5d_mm)) if (rain_5d_mm is not None and np.isfinite(rain_5d_mm)) else 0.0
    base_overs = 280.0 * (1.0 - math.exp(-r5 / 55.0))
    if rain_days is not None and np.isfinite(rain_days):
        day_adj = 14.0 * min(5.0, max(0.0, float(rain_days)))
        overs_lost = min(450.0, 0.7 * base_overs + 0.3 * (base_overs + day_adj))
    else:
        overs_lost = min(450.0, base_overs)
    draw_idx = min(1.0, overs_lost / 225.0)
    return overs_lost, draw_idx


def adjust_draw_prob(
    p_draw_base: float,
    rain_5d_mm: float | None,
    rain_days: float | None = None,
    rain_logit_slope: float = 1.65,
    baseline_draw_idx: float = 0.18,
    era_logit_shift: float = 0.0,
    weather_weight: float = 1.0,
) -> float:
    pd0 = min(1.0 - 1e-6, max(1e-6, float(p_draw_base)))
    if rain_5d_mm is None or not np.isfinite(rain_5d_mm) or weather_weight <= 0.0:
        wx_shift = 0.0
    else:
        _, draw_idx = sw_test_expected_overs_lost(rain_5d_mm, rain_days)
        wx_shift = weather_weight * rain_logit_slope * (draw_idx - baseline_draw_idx)
    return float(sigmoid(logit(pd0) + era_logit_shift + wx_shift))


def fetch_json_with_retry(url: str, max_tries: int = 5) -> dict:
    for attempt in range(max_tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "bouncer-hist-fc-eval/1.0"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < max_tries - 1:
                wait = min(60.0, 3.0 * (2 ** attempt))
                print(f"  HTTP {e.code}, retrying in {wait:.0f}s...")
                time.sleep(wait)
            else:
                raise
        except Exception as e:
            if attempt < max_tries - 1:
                wait = min(30.0, 2.0 * (2 ** attempt))
                print(f"  Fetch error ({e}), retrying in {wait:.0f}s...")
                time.sleep(wait)
            else:
                raise
    raise RuntimeError(f"Failed after {max_tries} attempts: {url}")


def aggregate_hourly_to_daily_by_lead(hourly: dict, match_dates_str: list[str]) -> dict[str, dict[str, float | None]]:
    """Aggregate 24h UTC precipitation per date for leads 0..7."""
    times = hourly.get("time", [])
    day_indices: dict[str, list[int]] = {d: [] for d in match_dates_str}
    for idx, ts in enumerate(times):
        d = ts[:10]
        if d in day_indices:
            day_indices[d].append(idx)

    out: dict[str, dict[str, float | None]] = {}
    for d in match_dates_str:
        idxs = day_indices[d]
        row: dict[str, float | None] = {}
        for p in range(8):
            key = "precipitation" if p == 0 else f"precipitation_previous_day{p}"
            arr = hourly.get(key)
            if arr is None or not idxs:
                row[f"p{p}"] = None
                continue
            vals = [arr[i] for i in idxs if i < len(arr) and arr[i] is not None]
            # Require at least 18 of 24 hourly points to treat day as valid
            row[f"p{p}"] = round(float(sum(vals)), 3) if len(vals) >= 18 else None
        out[d] = row
    return out


def load_or_fetch_weather_cache(matches_df: pd.DataFrame) -> dict:
    CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    if CACHE_PATH.exists():
        with open(CACHE_PATH, "r", encoding="utf-8") as f:
            cache = json.load(f)
    else:
        cache = {}

    hourly_vars = ",".join(
        ["precipitation"] + [f"precipitation_previous_day{p}" for p in range(1, 8)]
    )

    to_fetch = []
    for _, row in matches_df.iterrows():
        mid = str(row["match_id"])
        exp_days = 5 if bool(row["is_5d"]) else 4
        need_pr = mid not in cache or "prev_runs" not in cache[mid]
        need_era5 = (int(row["vwd_days"]) != exp_days) and (mid not in cache or "era5_api" not in cache[mid])
        if need_pr or need_era5:
            to_fetch.append((row, need_pr, need_era5))

    print(f"Weather cache: {len(cache)} cached, {len(to_fetch)} to fetch from Open-Meteo...", flush=True)

    for i, (row, need_pr, need_era5) in enumerate(to_fetch, 1):
        mid = str(row["match_id"])
        lat = float(row["lat"])
        lon = float(row["lon"])
        d0 = pd.Timestamp(row["m_date"])
        d4 = d0 + pd.Timedelta(days=4)
        s_str = d0.strftime("%Y-%m-%d")
        e_str = d4.strftime("%Y-%m-%d")
        dates_5 = [(d0 + pd.Timedelta(days=k)).strftime("%Y-%m-%d") for k in range(5)]

        entry = cache.get(mid, {"match_id": mid, "m_date": s_str, "lat": lat, "lon": lon})

        if need_pr:
            url_pr = (
                f"https://previous-runs-api.open-meteo.com/v1/forecast"
                f"?latitude={lat:.4f}&longitude={lon:.4f}"
                f"&start_date={s_str}&end_date={e_str}"
                f"&hourly={hourly_vars}&timezone=UTC"
            )
            js_pr = fetch_json_with_retry(url_pr)
            entry["prev_runs"] = aggregate_hourly_to_daily_by_lead(js_pr.get("hourly", {}), dates_5)
            time.sleep(0.8)

        if need_era5:
            url_ar = (
                f"https://archive-api.open-meteo.com/v1/archive"
                f"?latitude={lat:.4f}&longitude={lon:.4f}"
                f"&start_date={s_str}&end_date={e_str}"
                f"&daily=precipitation_sum,rain_sum&timezone=UTC"
            )
            js_ar = fetch_json_with_retry(url_ar)
            daily = js_ar.get("daily", {})
            t_ar = daily.get("time", [])
            p_ar = daily.get("precipitation_sum", [])
            r_ar = daily.get("rain_sum", [])
            era5_days = {}
            for dt_s, pv, rv in zip(t_ar, p_ar, r_ar):
                val = rv if rv is not None else pv
                era5_days[dt_s] = round(float(val), 3) if val is not None else None
            entry["era5_api"] = era5_days
            time.sleep(0.8)

        cache[mid] = entry
        if i % 5 == 0 or i == len(to_fetch):
            with open(CACHE_PATH, "w", encoding="utf-8") as f:
                json.dump(cache, f, indent=2)
            print(f"  Fetched & cached {i}/{len(to_fetch)} matches...", flush=True)

    return cache


def extract_lead_rain(entry: dict, m_date: pd.Timestamp, arm: str, n_days: int = 5) -> tuple[float | None, float | None]:
    """
    Strictly pre-match match-window rain (mm) and rain_days (>=2mm) for a given lead arm.
    Uses n_days=5 for 5-day Tests and n_days=4 for 4-day FC.
    Zero post-start leakage for all forecast arms.
    """
    dates_d = [(m_date + pd.Timedelta(days=k)).strftime("%Y-%m-%d") for k in range(n_days)]
    pr = entry.get("prev_runs", {})

    if arm == "era5_api":
        ar = entry.get("era5_api", {})
        vals = [ar.get(d) for d in dates_d]
        if any(v is None for v in vals):
            return None, None
        return float(sum(vals)), float(sum(1 for v in vals if v >= 2.0))

    if arm in ("T-0d", "T-1d", "T-2d", "T-3d"):
        L = int(arm.split("-")[1].rstrip("d"))
        # Day k uses previous_day{L + k}, ALL issued on d0 - L
        vals = [pr.get(dates_d[k], {}).get(f"p{L + k}") for k in range(n_days)]
        if any(v is None for v in vals):
            return None, None
        return float(sum(vals)), float(sum(1 for v in vals if v >= 2.0))

    if arm == "T-5d":
        # Issued strictly on d0 - 5: Days 1-3 use p5, p6, p7; scale 3-day sum to n_days
        k_max = min(3, n_days)
        vals = [pr.get(dates_d[k], {}).get(f"p{5 + k}") for k in range(k_max)]
        if any(v is None for v in vals):
            return None, None
        scale = float(n_days) / float(k_max)
        r5 = float(sum(vals)) * scale
        rd = float(sum(1 for v in vals if v >= 2.0)) * scale
        return r5, rd

    if arm == "T-7d":
        # Issued strictly on d0 - 7: Day 1 uses p7; scale by n_days (rain_days=None to avoid 0/n jump)
        v0 = pr.get(dates_d[0], {}).get("p7")
        if v0 is None:
            return None, None
        return float(v0) * float(n_days), None

    if arm == "H7d_all5":
        # Each match day predicted at 7-day horizon (p7), issued d0-7..d0-(7-n_days+1), strictly pre-match
        vals = [pr.get(dates_d[k], {}).get("p7") for k in range(n_days)]
        if any(v is None for v in vals):
            return None, None
        return float(sum(vals)), float(sum(1 for v in vals if v >= 2.0))

    raise ValueError(f"Unknown arm: {arm}")


def binary_ll_vec(y: np.ndarray, p: np.ndarray) -> np.ndarray:
    pc = np.clip(p, 1e-6, 1.0 - 1e-6)
    return -(y * np.log(pc) + (1.0 - y) * np.log(1.0 - pc))


def paired_bootstrap_dll(ll_a: np.ndarray, ll_b: np.ndarray, n_boot: int = N_BOOT, seed: int = BOOT_SEED) -> tuple[float, float, float, float]:
    """Paired bootstrap of mean(ll_a - ll_b). Negative dLL means A is better than B."""
    diff = ll_a - ll_b
    n = len(diff)
    obs = float(np.mean(diff))
    if n < 2:
        return obs, float("nan"), float("nan"), float("nan")
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, n, size=(n_boot, n))
    boot_means = diff[idx].mean(axis=1)
    lo, hi = np.percentile(boot_means, [2.5, 97.5])
    # Two-sided bootstrap p-value around 0
    p_pos = np.mean(boot_means >= 0.0)
    p_neg = np.mean(boot_means <= 0.0)
    pval = float(min(1.0, 2.0 * min(p_pos, p_neg)))
    return obs, float(lo), float(hi), pval


def calc_draw_roi(y: np.ndarray, p_mod: np.ndarray, p_mkt: np.ndarray, odds: np.ndarray, edge_min: float) -> dict:
    """
    Back Draw when (p_mod - p_mkt) >= edge_min and 1.05 < odds <= 15.0.
    Net 2% Betfair commission on winning profit.
    Returns both flat 1u ROI and quarter-Kelly capped at $8 (per $100 unit bankroll).
    """
    valid = np.isfinite(p_mod) & np.isfinite(p_mkt) & np.isfinite(odds) & (odds > 1.05) & (odds <= 15.0)
    bet = valid & ((p_mod - p_mkt) >= edge_min)
    nb = int(np.sum(bet))
    if nb == 0:
        return {"n": 0, "flat_roi": float("nan"), "flat_u": 0.0, "qk_roi": float("nan"), "qk_pnl": 0.0, "qk_staked": 0.0}

    yb = y[bet]
    pb = p_mod[bet]
    ob = odds[bet]
    b_net = (ob - 1.0) * 0.98

    # Flat 1u
    pnl_flat = np.where(yb == 1, b_net, -1.0)
    flat_roi = 100.0 * float(np.mean(pnl_flat))
    flat_u = float(np.sum(pnl_flat))

    # Quarter-Kelly on $100 bankroll, capped at $8
    f_full = np.maximum(0.0, (pb * b_net - (1.0 - pb)) / b_net)
    stakes = np.minimum(8.0, 0.25 * 100.0 * f_full)
    pos = stakes > 0.0
    if not np.any(pos):
        return {"n": nb, "flat_roi": flat_roi, "flat_u": flat_u, "qk_roi": float("nan"), "qk_pnl": 0.0, "qk_staked": 0.0}
    pnl_qk = np.where(yb[pos] == 1, stakes[pos] * b_net[pos], -stakes[pos])
    qk_staked = float(np.sum(stakes[pos]))
    qk_pnl = float(np.sum(pnl_qk))
    qk_roi = 100.0 * qk_pnl / qk_staked
    return {
        "n": nb,
        "flat_roi": flat_roi,
        "flat_u": flat_u,
        "qk_roi": qk_roi,
        "qk_pnl": qk_pnl,
        "qk_staked": qk_staked,
    }


def load_joined_dataset() -> tuple[pd.DataFrame, pd.DataFrame]:
    con = duckdb.connect(DB_PATH, read_only=True)
    # Use EXACT venue match (never SPLIT_PART(venue, ',', 1), which collapses 6
    # distinct English "County Ground, <City>" venues into one 30-day sum!)
    db_m = con.execute("""
      SELECT m.match_id, CAST(m.match_date AS DATE) AS m_date, m.match_type, m.team1, m.team2,
             m.venue, m.outcome_type, m.gender, m.event_name AS db_event,
             vc.latitude AS lat, vc.longitude AS lon,
             SUM(CASE WHEN v.date < CAST(m.match_date AS DATE) +
                 CASE WHEN LOWER(m.match_type) = 'test' THEN INTERVAL '5 days' ELSE INTERVAL '4 days' END
                 THEN COALESCE(v.rain_sum, v.precip_total, 0) ELSE 0 END) AS vwd_rain_5d,
             SUM(CASE WHEN v.date < CAST(m.match_date AS DATE) +
                 CASE WHEN LOWER(m.match_type) = 'test' THEN INTERVAL '5 days' ELSE INTERVAL '4 days' END
                 AND COALESCE(v.rain_sum, v.precip_total, 0) >= 2 THEN 1 ELSE 0 END) AS vwd_rain_days,
             COUNT(CASE WHEN v.date < CAST(m.match_date AS DATE) +
                 CASE WHEN LOWER(m.match_type) = 'test' THEN INTERVAL '5 days' ELSE INTERVAL '4 days' END
                 THEN v.date ELSE NULL END) AS vwd_days
      FROM cricsheet.matches m
      LEFT JOIN main.venue_coordinates vc
        ON LOWER(TRIM(m.venue)) = LOWER(TRIM(vc.venue))
      LEFT JOIN main.venue_weather_daily v
        ON LOWER(TRIM(m.venue)) = LOWER(TRIM(v.venue))
       AND v.date >= CAST(m.match_date AS DATE)
       AND v.date < CAST(m.match_date AS DATE) + INTERVAL '5 days'
      WHERE LOWER(m.match_type) IN ('test', 'mdm')
        AND CAST(m.match_date AS DATE) >= DATE '2015-01-01'
      GROUP BY 1,2,3,4,5,6,7,8,9,10,11
    """).df()
    con.close()

    db_m["m_date"] = pd.to_datetime(db_m["m_date"])
    db_m["is_5d"] = db_m["match_type"].str.lower() == "test"
    db_m["is_draw_db"] = (db_m["outcome_type"].astype(str).str.lower() == "draw").astype(int)
    db_m["is_women_db"] = db_m["gender"].astype(str).str.lower() == "female"
    db_m["t1_db"] = db_m["team1"].map(norm_team)
    db_m["t2_db"] = db_m["team2"].map(norm_team)

    bf = pd.read_parquet(BF_PATH)
    m3 = bf.groupby("market_id").agg(n=("status", "size"), nw=("status", lambda s: (s == "WINNER").sum()))
    m3_ids = m3[(m3["n"] == 3) & (m3["nw"] == 1)].index
    bf3 = bf[bf["market_id"].isin(m3_ids)].copy()

    bf_draw = bf3[bf3["runner_name"].str.strip().str.lower().isin(["the draw", "draw"])].copy()
    bf_draw["bf_date"] = pd.to_datetime(bf_draw["market_time"].astype(str).str.slice(0, 10))
    bf_draw["y_draw"] = (bf_draw["status"] == "WINNER").astype(int)
    bf_draw["p_cl"] = pd.to_numeric(bf_draw["closing_fair_p"], errors="coerce")
    bf_draw["closing_ltp"] = pd.to_numeric(bf_draw["closing_ltp"], errors="coerce")
    bf_draw["opening_ltp"] = pd.to_numeric(bf_draw["opening_ltp"], errors="coerce")
    bf_draw["p_op"] = 1.0 / bf_draw["opening_ltp"]

    op_sum = (
        bf3.groupby("market_id")["opening_ltp"]
        .apply(lambda s: (1.0 / pd.to_numeric(s, errors="coerce")).sum())
        .rename("op_ov")
    )
    bf_draw = bf_draw.merge(op_sum, on="market_id", how="left")
    bf_draw["p_op_fair"] = np.where(
        np.isfinite(bf_draw["p_op"]) & (bf_draw["op_ov"] >= 0.96) & (bf_draw["op_ov"] <= 1.15),
        bf_draw["p_op"] / bf_draw["op_ov"],
        np.nan,
    )
    bf_draw = bf_draw[np.isfinite(bf_draw["p_cl"]) & (bf_draw["p_cl"] > 0.01) & (bf_draw["p_cl"] < 0.99)].copy()

    ev_clean = bf_draw["event_name"].astype(str).str.replace(r"\s*\([^)]*\)", "", regex=True)
    bf_draw["is_women_bf"] = ev_clean.str.contains(r"\bWomen\b", case=False, regex=True)
    sp = ev_clean.str.split(" v ", n=1, expand=True)
    bf_draw["t1_bf"] = sp[0].map(norm_team)
    bf_draw["t2_bf"] = sp[1].map(norm_team)

    # Betfair market_time for multi-day cricket is settlement/final-day date (m_date + 1..5d)
    parts = []
    for sh in range(-1, 6):
        d2 = db_m.copy()
        d2["bf_date"] = d2["m_date"] + pd.Timedelta(days=sh)
        parts.append(bf_draw.merge(d2, on="bf_date", how="inner"))
    cands = pd.concat(parts, ignore_index=True)

    def tm_match(r) -> bool:
        a1, a2, b1, b2 = r["t1_bf"], r["t2_bf"], r["t1_db"], r["t2_db"]
        if not a1 or not a2 or not b1 or not b2:
            return False
        return (
            (a1 == b1 and a2 == b2)
            or (a1 == b2 and a2 == b1)
            or ((a1 in b1) and (a2 in b2))
            or ((a1 in b2) and (a2 in b1))
        )

    cands = cands[
        cands.apply(tm_match, axis=1)
        & (cands["y_draw"] == cands["is_draw_db"])
        & (cands["is_women_bf"] == cands["is_women_db"])
    ].copy()
    cands["signed_diff"] = (cands["bf_date"] - cands["m_date"]).dt.days
    cands["sort_key"] = np.where(cands["signed_diff"] >= 0, cands["signed_diff"], 100 + np.abs(cands["signed_diff"]))
    j = (
        cands.sort_values("sort_key")
        .drop_duplicates("market_id")
        .drop_duplicates("match_id")
        .sort_values("m_date")
        .reset_index(drop=True)
    )
    return db_m, j


def compute_strictly_causal_priors(db_m: pd.DataFrame, sub: pd.DataFrame) -> pd.DataFrame:
    """Strictly causal pre-match draw base rates (using only db_m strictly before m_date)."""
    sub = sub.copy()
    base_pooled = np.empty(len(sub), dtype=float)
    base_era_rec = np.empty(len(sub), dtype=float)

    m_dates_all = db_m["m_date"].values
    is_5d_all = db_m["is_5d"].values
    y_all = db_m["is_draw_db"].values

    for i, row in enumerate(sub.itertuples(index=False)):
        dt_i = row.m_date
        f5 = bool(row.is_5d)
        prior_mask = m_dates_all < np.datetime64(dt_i)
        if np.sum(prior_mask) >= 20:
            base_pooled[i] = float(np.mean(y_all[prior_mask]))
        else:
            base_pooled[i] = 0.30

        fmt_mask = prior_mask & (is_5d_all == f5)
        if np.sum(fmt_mask) >= 15:
            age_days = (np.datetime64(dt_i) - m_dates_all[fmt_mask]).astype("timedelta64[D]").astype(float)
            w = 0.5 ** (age_days / (365.25 * 2.5))
            base_era_rec[i] = float(np.sum(w * y_all[fmt_mask]) / np.sum(w))
        else:
            base_era_rec[i] = base_pooled[i]

    sub["base_pooled"] = base_pooled
    sub["base_era_rec"] = base_era_rec
    return sub


def format_ci(d: float, lo: float, hi: float, p: float) -> str:
    return f"{d:+.4f} [{lo:+.4f}, {hi:+.4f}] p={p:.4f}"


def evaluate_cut(df: pd.DataFrame, arms: list[tuple[str, str]], label: str, mkt_col: str, odds_col: str, mkt_name: str):
    sub = df[np.isfinite(df[mkt_col])].copy()
    n = len(sub)
    if n < 10:
        print(f"\n--- {label} vs {mkt_name}: n={n} (too small, skipping) ---")
        return

    y = sub["y_draw"].values.astype(float)
    p_mkt = sub[mkt_col].values.astype(float)
    odds = sub[odds_col].values.astype(float)
    ll_mkt = binary_ll_vec(y, p_mkt)
    ll_nowx = binary_ll_vec(y, sub["p_no_wx"].values.astype(float))

    print(f"\n=== {label} vs {mkt_name} (n={n}, draws={int(y.sum())} [{100*y.mean():.1f}%], mkt_mean={p_mkt.mean():.3f}, mkt_LL={ll_mkt.mean():.4f}) ===")
    hdr = (
        f"  {'Arm':<20s} | {'ModLL':>6s} | {'dLL vs Mkt (95% CI, p)':<33s} | "
        f"{'dLL vs NoWx (p)':<18s} | {'Flat>=3pp':<15s} | {'qK<=8>=3pp':<15s} | {'qK<=8>=5pp':<15s}"
    )
    print(hdr)
    print("  " + "-" * (len(hdr) - 2))

    for arm_name, col in arms:
        p_m = sub[col].values.astype(float)
        ok = np.isfinite(p_m)
        if np.sum(ok) < n:
            # Handle any missing forecast cells cleanly
            y_u, pm_u, mk_u, od_u = y[ok], p_m[ok], p_mkt[ok], odds[ok]
            ll_m = binary_ll_vec(y_u, pm_u)
            ll_k = binary_ll_vec(y_u, mk_u)
            ll_nw = binary_ll_vec(y_u, sub["p_no_wx"].values.astype(float)[ok])
        else:
            y_u, pm_u, mk_u, od_u = y, p_m, p_mkt, odds
            ll_m = binary_ll_vec(y_u, pm_u)
            ll_k = ll_mkt
            ll_nw = ll_nowx

        d_mkt, lo_m, hi_m, p_mv = paired_bootstrap_dll(ll_m, ll_k)
        d_nw, _, _, p_nw = paired_bootstrap_dll(ll_m, ll_nw)

        r3 = calc_draw_roi(y_u, pm_u, mk_u, od_u, 0.03)
        r5 = calc_draw_roi(y_u, pm_u, mk_u, od_u, 0.05)

        f3_s = f"{r3['flat_roi']:+5.1f}% ({r3['n']:2d}b)" if r3["n"] > 0 else "   n/a ( 0b)"
        q3_s = f"{r3['qk_roi']:+5.1f}% (${r3['qk_pnl']:+5.0f})" if r3["n"] > 0 and np.isfinite(r3["qk_roi"]) else "   n/a ( 0b)"
        q5_s = f"{r5['qk_roi']:+5.1f}% ({r5['n']:2d}b)" if r5["n"] > 0 and np.isfinite(r5["qk_roi"]) else "   n/a ( 0b)"
        nw_s = f"{d_nw:+.4f} (p={p_nw:.3f})" if col != "p_no_wx" else "  0.0000 (ref)   "

        print(
            f"  {arm_name:<20s} | {ll_m.mean():6.4f} | {format_ci(d_mkt, lo_m, hi_m, p_mv):<33s} | "
            f"{nw_s:<18s} | {f3_s:<15s} | {q3_s:<15s} | {q5_s:<15s}"
        )


def main():
    print("=== TRUE ZERO-LOOKAHEAD HISTORICAL FORECAST TEST/FC DRAW OOS BENCHMARK ===")
    db_m, j_all = load_joined_dataset()
    print(f"Total joined Betfair x Cricsheet Test/FC (2015-2026): {len(j_all)}")

    sub = j_all[(j_all["m_date"] >= PREV_RUNS_MIN_DATE) & j_all["lat"].notna() & j_all["lon"].notna()].copy()
    sub = sub.reset_index(drop=True)
    print(
        f"Previous-Runs API coverage window (>= {PREV_RUNS_MIN_DATE.date()}): "
        f"n={len(sub)} (5-day Tests={int(sub['is_5d'].sum())}, 4-day FC={int((~sub['is_5d']).sum())}, "
        f"draws={int(sub['y_draw'].sum())}, balanced_open={int(sub['p_op_fair'].notna().sum())})"
    )

    cache = load_or_fetch_weather_cache(sub)
    sub = compute_strictly_causal_priors(db_m, sub)

    # Compute rainfall & adjusted draw probabilities for every arm
    # For ERA5 hindsight: use DuckDB main.venue_weather_daily when exact match_days covered, else Open-Meteo archive API
    wx_arms = ["era5_obs", "T-0d", "T-1d", "T-2d", "T-3d", "T-5d", "T-7d", "H7d_all5"]
    for a in wx_arms:
        r5_list, rd_list = [], []
        for row in sub.itertuples(index=False):
            ent = cache[str(row.match_id)]
            n_days = 5 if bool(row.is_5d) else 4
            if a == "era5_obs":
                if int(row.vwd_days) == n_days and np.isfinite(row.vwd_rain_5d):
                    r5, rd = float(row.vwd_rain_5d), float(row.vwd_rain_days)
                else:
                    r5, rd = extract_lead_rain(ent, row.m_date, "era5_api", n_days=n_days)
            else:
                r5, rd = extract_lead_rain(ent, row.m_date, a, n_days=n_days)
            r5_list.append(np.nan if r5 is None else r5)
            rd_list.append(np.nan if rd is None else rd)
        sub[f"r5_{a}"] = r5_list
        sub[f"rd_{a}"] = rd_list

    # Liquidity note (important for interpreting 4-day FC vs 5-day Tests)
    t5_liq = sub[sub["is_5d"]]
    fc_liq = sub[~sub["is_5d"]]
    print(
        f"\n--- Betfair Market Liquidity Audit ---\n"
        f"  5-Day Intl Tests (n={len(t5_liq)}): median n_updates={t5_liq['n_updates'].median():.0f}, "
        f"median overround={t5_liq['overround'].median():.3f}, liquid(>=10 upd)={int((t5_liq['n_updates']>=10).sum())}/{len(t5_liq)}\n"
        f"  4-Day FC         (n={len(fc_liq)}): median n_updates={fc_liq['n_updates'].median():.0f}, "
        f"median overround={fc_liq['overround'].median():.3f}, liquid(>=10 upd)={int((fc_liq['n_updates']>=10).sum())}/{len(fc_liq)} "
        f"(WARNING: illiquid stray-LTP markets!)",
        flush=True,
    )

    # Sanity check: forecast rain vs ERA5 actual 5-day rain correlation & MAE by lead time
    print("\n--- Meteorological Forecast Skill Diagnostic (5-day rain vs ERA5 actual, n={}) ---".format(len(sub)), flush=True)
    era5_r5 = sub["r5_era5_obs"].values
    for a in ["T-0d", "T-1d", "T-2d", "T-3d", "T-5d", "T-7d", "H7d_all5"]:
        fc = sub[f"r5_{a}"].values
        ok = np.isfinite(fc) & np.isfinite(era5_r5)
        corr = float(np.corrcoef(fc[ok], era5_r5[ok])[0, 1]) if np.sum(ok) >= 5 else float("nan")
        mae = float(np.mean(np.abs(fc[ok] - era5_r5[ok]))) if np.sum(ok) >= 5 else float("nan")
        bias = float(np.mean(fc[ok] - era5_r5[ok])) if np.sum(ok) >= 5 else float("nan")
        print(f"  {a:<10s}: n={int(ok.sum()):3d} | corr={corr:+.3f} | MAE={mae:5.1f} mm | bias={bias:+5.1f} mm | fc_mean={fc[ok].mean():5.1f} vs obs={era5_r5[ok].mean():5.1f} mm")

    # Concrete zero-lookahead alignment verification for one rainy match
    sample_idx = int(np.nanargmax(era5_r5))
    sr = sub.iloc[sample_idx]
    print(f"\n--- Sample Match Alignment Check: {sr['event_name']} ({sr['m_date'].date()}, {sr['venue']}, draw={sr['y_draw']}) ---")
    print(
        f"  ERA5={sr['r5_era5_obs']:.1f}mm | T-0d={sr['r5_T-0d']:.1f}mm | T-1d={sr['r5_T-1d']:.1f}mm | "
        f"T-2d={sr['r5_T-2d']:.1f}mm | T-3d={sr['r5_T-3d']:.1f}mm | T-5d={sr['r5_T-5d']:.1f}mm | "
        f"T-7d={sr['r5_T-7d']:.1f}mm | H7d_all5={sr['r5_H7d_all5']:.1f}mm"
    )

    # Compute draw probabilities for all arms on top of strictly-causal era-split recency baseline
    # Also include Pooled (legacy no-era) and Pooled + format_era="test_5d" (-0.85) with no weather
    sub["p_legacy_nowx"] = sub["base_pooled"].values
    sub["p_erafn_nowx"] = [
        adjust_draw_prob(r.base_pooled, None, None, era_logit_shift=(-0.85 if r.is_5d else 0.0))
        for r in sub.itertuples(index=False)
    ]
    sub["p_no_wx"] = sub["base_era_rec"].values

    for a in wx_arms:
        sub[f"p_{a}"] = [
            adjust_draw_prob(
                b0,
                r5,
                rd,
                rain_logit_slope=1.65,
                baseline_draw_idx=0.18,
                era_logit_shift=0.0,
            )
            for b0, r5, rd in zip(sub["base_era_rec"], sub[f"r5_{a}"], sub[f"rd_{a}"])
        ]

    # Also test ERA5 on Pooled + EraFn (-0.85) to mirror eval_bazball_test_draw_oos.R directly
    sub["p_erafn_era5"] = [
        adjust_draw_prob(
            b0,
            r5,
            rd,
            rain_logit_slope=1.65,
            baseline_draw_idx=0.18,
            era_logit_shift=(-0.85 if is5 else 0.0),
        )
        for b0, r5, rd, is5 in zip(sub["base_pooled"], sub["r5_era5_obs"], sub["rd_era5_obs"], sub["is_5d"])
    ]

    arms = [
        ("Arm0: Hindsight ERA5", "p_era5_obs"),
        ("Arm1: No-Wx EraRec", "p_no_wx"),
        ("Ref:  No-Wx EraFn", "p_erafn_nowx"),
        ("Ref:  Legacy Pooled", "p_legacy_nowx"),
        ("Arm2a: Real T-0d", "p_T-0d"),
        ("Arm2b: Real T-1d", "p_T-1d"),
        ("Arm3:  Real T-2d", "p_T-2d"),
        ("Arm4:  Real T-3d", "p_T-3d"),
        ("Arm5:  Real T-5d", "p_T-5d"),
        ("Arm6a: Real T-7d", "p_T-7d"),
        ("Arm6b: Real H7d_all5", "p_H7d_all5"),
    ]

    cuts = [
        ("ALL Test + FC (2024-26)", sub),
        ("5-Day Intl Tests ONLY", sub[sub["is_5d"]].copy()),
        ("4-Day FC ONLY", sub[~sub["is_5d"]].copy()),
    ]

    for lbl, df_cut in cuts:
        evaluate_cut(df_cut, arms, lbl, "p_cl", "closing_ltp", "Betfair Closing")
        evaluate_cut(df_cut, arms, lbl, "p_op_fair", "opening_ltp", "Betfair Balanced Opening")

    # Lead-time slope calibration check: what weather weight minimizes OOS LL at each lead time?
    print("\n=== EMPIRICAL WEATHER WEIGHT SENSITIVITY BY LEAD TIME (ALL Test+FC, n={}) ===".format(len(sub)))
    y_all_c = sub["y_draw"].values.astype(float)
    ll_nw_c = binary_ll_vec(y_all_c, sub["p_no_wx"].values.astype(float))
    for a in ["era5_obs", "T-0d", "T-1d", "T-2d", "T-3d", "T-5d", "T-7d", "H7d_all5"]:
        best_w, best_dll = 0.0, 0.0
        row_parts = []
        for w in [0.0, 0.25, 0.50, 0.75, 1.0]:
            pw = np.array([
                adjust_draw_prob(
                    b0,
                    r5,
                    rd,
                    weather_weight=w,
                )
                for b0, r5, rd in zip(sub["base_era_rec"], sub[f"r5_{a}"], sub[f"rd_{a}"])
            ])
            dll = float(np.mean(binary_ll_vec(y_all_c, pw) - ll_nw_c))
            row_parts.append(f"w={w:.2f}:{dll:+.4f}")
            if dll < best_dll:
                best_dll = dll
                best_w = w
        print(f"  {a:<10s} | " + " | ".join(row_parts) + f" | best_w={best_w:.2f} (dLL={best_dll:+.4f})")


if __name__ == "__main__":
    main()
