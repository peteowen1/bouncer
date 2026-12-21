#!/usr/bin/env python3
"""Build 5 browser-safe Snappy Parquets for the Cricket T20 Stathead Ball Explorer.

Outputs (all STRICTLY zero int64/uint64, zero NaN/Inf, Snappy compressed):
  1. t20_explorer_balls.parquet
  2. t20_explorer_overs.parquet
  3. t20_explorer_innings.parquet
  4. t20_explorer_matches.parquet
  5. t20_explorer_players.parquet

Strictly leak-free modeling:
  - Historical training window: Men's non-DLS completed T20 matches
    2015-01-01 <= match_date < 2024-12-01 (zero overlap with explorer window).
  - Smooth monotonic Innings 1 & Innings 2 Win Probability surfaces combining
    DLS-style resource-table logistic physics and monotonic HistGradientBoosting.
  - Exact telescopic match continuity across balls & innings break:
    sum_inn1(ball_wpa_pp) - sum_inn2(ball_wpa_pp) == (outcome_team1 - pre_match_wp) * 100.
  - Bellman-consistent telescopic RAA directly from the strictly monotonic 2D DLS
    expected remaining runs grid res_grid[balls_rem, wkts_rem] scaled by venue par:
    ball_raa = runs_total + RE_after - RE_before (completed Inn1 sums to inn1_total - RE(120, 10)).
  - Batting-team perspective: positive ball_wpa_pp and ball_raa always favor
    the batting team/batter; negative values favor the bowling team/bowler.
  - Explicit `is_rrr12_cliff` flag (innings == 2 & rrr_before >= 12.0 & overs_rem >= 2.0).

Usage:
  python data-raw/build_t20_explorer_parquets.py
  python data-raw/build_t20_explorer_parquets.py --out-dir C:/path/to/out
  python data-raw/build_t20_explorer_parquets.py --upload
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Dict, List, Tuple

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.special import expit, logit
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, log_loss

DEFAULT_DB = r"C:\dev\bouncerverse\bouncerdata\bouncer.duckdb"
DEFAULT_PLAYER_DETAILS = r"C:\dev\bouncerverse\bouncerdata\blog\bouncer_player_details.parquet"
DEFAULT_OUT_DIR = r"C:\dev\bouncerverse\bouncerdata\parquet\t20_explorer"
R2_BUCKET = "inthegame-data"
R2_PREFIX = "cricket"
R2_ORIGIN_BASE = "https://origin.inthegame.blog/cricket"
R2_PUBLIC_BASE = "https://data.inthegame.blog/cricket"
R2_CACHE_CONTROL = "public, max-age=300"

TRAIN_START = "2015-01-01"
TRAIN_CUTOFF = "2024-12-01"

FULL_MEMBERS = (
    "India", "Australia", "England", "South Africa", "New Zealand",
    "Pakistan", "West Indies", "Sri Lanka", "Bangladesh",
    "Afghanistan", "Ireland", "Zimbabwe",
)

NON_BOWLER_WICKET_KINDS = {
    "run out", "retired hurt", "retired out",
    "obstructing the field", "handled the ball", "timed out",
}


def _phase_label(over_1idx: np.ndarray) -> np.ndarray:
    return np.where(
        over_1idx <= 6, "Powerplay (1-6)",
        np.where(over_1idx <= 15, "Middle (7-15)", "Death (16-20)"),
    )


def _format_overs(legal_balls: int) -> str:
    ov = int(legal_balls) // 6
    rem = int(legal_balls) % 6
    return f"{ov}.{rem}"


def _short_team(name: str) -> str:
    abbrevs = {
        "Royal Challengers Bengaluru": "RCB",
        "Royal Challengers Bangalore": "RCB",
        "Chennai Super Kings": "CSK",
        "Mumbai Indians": "MI",
        "Kolkata Knight Riders": "KKR",
        "Sunrisers Hyderabad": "SRH",
        "Rajasthan Royals": "RR",
        "Delhi Capitals": "DC",
        "Punjab Kings": "PBKS",
        "Gujarat Titans": "GT",
        "Lucknow Super Giants": "LSG",
        "Sydney Sixers": "SIX",
        "Sydney Thunder": "THU",
        "Melbourne Stars": "STA",
        "Melbourne Renegades": "REN",
        "Brisbane Heat": "HEA",
        "Perth Scorchers": "SCO",
        "Adelaide Strikers": "STR",
        "Hobart Hurricanes": "HUR",
        "India": "IND",
        "Australia": "AUS",
        "England": "ENG",
        "South Africa": "SA",
        "New Zealand": "NZ",
        "Pakistan": "PAK",
        "West Indies": "WI",
        "Sri Lanka": "SL",
        "Bangladesh": "BAN",
        "Afghanistan": "AFG",
        "Ireland": "IRE",
        "Zimbabwe": "ZIM",
        "United States of America": "USA",
        "Netherlands": "NED",
        "Scotland": "SCO",
        "Namibia": "NAM",
        "Nepal": "NEP",
        "Oman": "OMA",
        "Canada": "CAN",
        "Papua New Guinea": "PNG",
        "Uganda": "UGA",
        "Italy": "ITA",
        "United Arab Emirates": "UAE",
    }
    return abbrevs.get(name, name[:3].upper() if len(name) > 3 else name)


def build_dls_resource_table(inn1_train: pd.DataFrame) -> Tuple[np.ndarray, float]:
    """Build strictly monotonic 2D expected remaining runs grid [balls_rem 0..120, wkts_rem 0..10]."""
    grid = np.zeros((121, 11), dtype=np.float64)
    counts = np.zeros((121, 11), dtype=np.float64)
    sums = np.zeros((121, 11), dtype=np.float64)

    br = np.clip(inn1_train["balls_rem"].to_numpy(dtype=np.int32), 0, 120)
    wr = np.clip(inn1_train["wkts_rem"].to_numpy(dtype=np.int32), 0, 10)
    rem = np.maximum(0.0, inn1_train["rem_runs"].to_numpy(dtype=np.float64))

    np.add.at(sums, (br, wr), rem)
    np.add.at(counts, (br, wr), 1.0)

    # Smooth parametric DLS-style prior: Z(u, w) = Z0 * (1 - exp(-b * u / 120)) * (1 - exp(-a * w))
    global_par = float(inn1_train.groupby("match_id")["inn1_total"].first().mean())
    b_grid = np.arange(121, dtype=np.float64)[:, None]
    w_grid = np.arange(11, dtype=np.float64)[None, :]
    prior = (
        global_par
        * (b_grid / 120.0) ** 0.85
        * ((1.0 - np.exp(-0.34 * w_grid)) / (1.0 - np.exp(-3.4)))
    )
    prior[0, :] = 0.0
    prior[:, 0] = 0.0

    # Empirical Bayes blend toward smooth prior (prior strength = 80 balls)
    raw = (sums + 80.0 * prior) / (counts + 80.0)
    raw[0, :] = 0.0
    raw[:, 0] = 0.0

    # Smooth along balls_rem with tiny Gaussian kernel then enforce strict 2D monotonicity
    # via iterative alternating isotonic sweeps (ensures non-decreasing in both b and w).
    smoothed = raw.copy()
    for _ in range(3):
        nxt = smoothed.copy()
        for b in range(1, 120):
            nxt[b, 1:] = 0.25 * smoothed[b - 1, 1:] + 0.50 * smoothed[b, 1:] + 0.25 * smoothed[b + 1, 1:]
        smoothed = nxt
        smoothed[0, :] = 0.0
        smoothed[:, 0] = 0.0

    # Enforce strict non-decreasing monotonicity in both dimensions
    for _ in range(8):
        for w in range(1, 11):
            for b in range(1, 121):
                if smoothed[b, w] < smoothed[b - 1, w] + 0.05:
                    smoothed[b, w] = smoothed[b - 1, w] + 0.05
        for b in range(1, 121):
            for w in range(1, 11):
                if smoothed[b, w] < smoothed[b, w - 1] + 0.02:
                    smoothed[b, w] = smoothed[b, w - 1] + 0.02

    smoothed[0, :] = 0.0
    smoothed[:, 0] = 0.0
    return smoothed, global_par


def fit_wp_and_raa_models(con: duckdb.DuckDBPyConnection) -> dict:
    """Fit strictly leak-free (< 2024-12-01) Men's T20 WP models and RAA expectations."""
    t0 = time.time()
    print(f"[1/4] Extracting historical Men's T20 training deliveries ({TRAIN_START} .. < {TRAIN_CUTOFF})...")

    # Historical venue par (strictly < TRAIN_CUTOFF)
    venue_df = con.execute(f"""
        WITH i1 AS (
            SELECT d.match_id, m.venue, MAX(d.total_runs) AS inn1_total
            FROM cricsheet.deliveries d
            JOIN cricsheet.matches m ON d.match_id = m.match_id
            WHERE LOWER(m.match_type) IN ('t20', 'it20')
              AND LOWER(COALESCE(m.gender, 'male')) = 'male'
              AND m.match_date >= '{TRAIN_START}' AND m.match_date < '{TRAIN_CUTOFF}'
              AND m.outcome_method IS NULL
              AND m.outcome_winner IS NOT NULL
              AND d.innings = 1
            GROUP BY 1, 2
        )
        SELECT venue, COUNT(*) AS n_m, AVG(inn1_total) AS avg_inn1
        FROM i1
        GROUP BY 1
    """).df()

    global_par = float(np.average(venue_df["avg_inn1"], weights=venue_df["n_m"]))
    prior_n = 15.0
    venue_par_map: Dict[str, float] = {}
    for row in venue_df.itertuples(index=False):
        venue_par_map[str(row.venue)] = float(
            (row.n_m * row.avg_inn1 + prior_n * global_par) / (row.n_m + prior_n)
        )

    # Pull training balls (strictly full 20-over matches: no rain-shortened innings)
    train_df = con.execute(f"""
        WITH m_ok AS (
            SELECT m.match_id, m.match_date, m.venue, m.outcome_winner,
                   COALESCE(m.overs_per_innings, 20) AS overs_cap
            FROM cricsheet.matches m
            LEFT JOIN cricsheet.match_innings mi2
              ON m.match_id = mi2.match_id AND mi2.innings = 2
            WHERE LOWER(m.match_type) IN ('t20', 'it20')
              AND LOWER(COALESCE(m.gender, 'male')) = 'male'
              AND m.match_date >= '{TRAIN_START}' AND m.match_date < '{TRAIN_CUTOFF}'
              AND m.outcome_method IS NULL
              AND m.outcome_winner IS NOT NULL
              AND COALESCE(m.overs_per_innings, 20) = 20
              AND COALESCE(mi2.target_overs, 20) = 20
        ),
        i1 AS (
            SELECT d.match_id,
                   MAX(d.total_runs) AS inn1_total,
                   MAX(d.wickets_fallen) AS inn1_wkts,
                   SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END) AS inn1_lb
            FROM cricsheet.deliveries d
            JOIN m_ok m ON d.match_id = m.match_id
            WHERE d.innings = 1
            GROUP BY 1
            HAVING MAX(d.wickets_fallen) >= 10
                OR SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END) >= 118
        ),
        del AS (
            SELECT
                d.match_id,
                m.venue,
                d.innings,
                d.over,
                d.ball,
                d.batting_team,
                m.outcome_winner,
                d.runs_total,
                CASE WHEN d.is_wicket THEN 1 ELSE 0 END AS is_wicket,
                COALESCE(d.wides, 0) AS wides,
                COALESCE(d.noballs, 0) AS noballs,
                (d.total_runs - d.runs_total) AS score_before,
                (d.wickets_fallen - CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wkts_before,
                COALESCE(
                    SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END)
                      OVER (PARTITION BY d.match_id, d.innings
                            ORDER BY d.over, d.ball, d.delivery_id
                            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
                    0
                ) AS legal_before,
                i1.inn1_total
            FROM cricsheet.deliveries d
            JOIN m_ok m ON d.match_id = m.match_id
            JOIN i1 ON d.match_id = i1.match_id
            WHERE d.innings IN (1, 2)
        )
        SELECT
            match_id, venue, innings,
            (over + 1) AS over_1,
            runs_total, is_wicket, wides, noballs,
            score_before,
            LEAST(9, GREATEST(0, wkts_before)) AS wkts_before,
            GREATEST(1, 120 - legal_before) AS balls_rem,
            GREATEST(1, 10 - LEAST(9, GREATEST(0, wkts_before))) AS wkts_rem,
            inn1_total,
            CASE WHEN batting_team = outcome_winner THEN 1 ELSE 0 END AS bat_won
        FROM del
        WHERE legal_before < 120
    """).df()

    train_df["venue_par"] = train_df["venue"].map(venue_par_map).fillna(global_par).astype(np.float64)
    print(f"    Loaded {len(train_df):,} historical training balls ({train_df['match_id'].nunique():,} matches) in {time.time()-t0:.1f}s.")

    # 1. Build DLS resource table from Innings 1
    inn1 = train_df[train_df["innings"] == 1].copy()
    inn1["rem_runs"] = np.maximum(0.0, inn1["inn1_total"] - inn1["score_before"])
    res_grid, global_par_i1 = build_dls_resource_table(inn1)
    print(f"    Global Men's T20 par = {global_par:.1f} | Res(120b, 10w) = {res_grid[120, 10]:.1f} | Res(30b, 5w) = {res_grid[30, 5]:.1f}")

    # 2. Fit Innings 1 WP model (smooth logistic + monotonic HistGBDT)
    br1 = np.clip(inn1["balls_rem"].to_numpy(dtype=np.int32), 0, 120)
    wr1 = np.clip(inn1["wkts_rem"].to_numpy(dtype=np.int32), 0, 10)
    vpar1 = inn1["venue_par"].to_numpy(dtype=np.float64)
    rem_exp1 = res_grid[br1, wr1] * (vpar1 / global_par_i1)
    proj1 = inn1["score_before"].to_numpy(dtype=np.float64) + rem_exp1
    proj_margin1 = proj1 - vpar1
    prog1 = 1.0 - (br1 / 120.0)
    y1 = inn1["bat_won"].to_numpy(dtype=np.int32)

    X1_lin = np.column_stack([
        proj_margin1 / 30.0,
        (proj_margin1 / 30.0) * prog1,
        (wr1 - 7.0) / 3.0,
        prog1,
    ])
    lr1 = LogisticRegression(C=1.0, max_iter=500)
    lr1.fit(X1_lin, y1)
    # Enforce non-negative slope on projected margin
    lr1.coef_[0, 0] = max(0.05, float(lr1.coef_[0, 0]))
    lr1.coef_[0, 1] = max(0.0, float(lr1.coef_[0, 1]))

    X1_gb = np.column_stack([
        proj_margin1,
        inn1["score_before"].to_numpy(dtype=np.float64),
        br1.astype(np.float64),
        wr1.astype(np.float64),
        vpar1,
    ])
    gb1 = HistGradientBoostingClassifier(
        max_iter=180,
        max_depth=4,
        min_samples_leaf=200,
        learning_rate=0.05,
        l2_regularization=10.0,
        monotonic_cst=[1, 1, 0, 1, -1],
        random_state=42,
    )
    gb1.fit(X1_gb, y1)

    # 3. Fit Innings 2 WP model (smooth logistic + monotonic HistGBDT)
    inn2 = train_df[train_df["innings"] == 2].copy()
    br2 = np.clip(inn2["balls_rem"].to_numpy(dtype=np.int32), 1, 120)
    wr2 = np.clip(inn2["wkts_rem"].to_numpy(dtype=np.int32), 1, 10)
    vpar2 = inn2["venue_par"].to_numpy(dtype=np.float64)
    target2 = inn2["inn1_total"].to_numpy(dtype=np.float64) + 1.0
    runs_needed2 = np.maximum(1.0, target2 - inn2["score_before"].to_numpy(dtype=np.float64))
    rrr2 = np.minimum(60.0, runs_needed2 * 6.0 / br2)
    par_rpo2 = vpar2 / 20.0
    rrr_excess2 = rrr2 - par_rpo2
    rem_exp2 = res_grid[br2, wr2] * (vpar2 / global_par_i1)
    res_margin2 = rem_exp2 - runs_needed2
    res_z2 = res_margin2 / np.sqrt(np.maximum(6.0, br2) * 1.8)
    # Smooth monotonic excess-RRR feature (replaces step cliff (rrr >= 12) & (br >= 12),
    # which previously created a non-monotonic upward jump when crossing br = 12 -> 11).
    rrr_over_12_2 = np.maximum(0.0, rrr2 - 12.0)
    y2 = inn2["bat_won"].to_numpy(dtype=np.int32)

    X2_lin = np.column_stack([
        res_margin2 / 25.0,
        res_z2,
        rrr_excess2 / 4.0,
        rrr_over_12_2 / 4.0,
        np.log1p(wr2),
    ])
    lr2 = LogisticRegression(C=1.0, max_iter=500)
    lr2.fit(X2_lin, y2)

    X2_gb = np.column_stack([
        runs_needed2,
        br2.astype(np.float64),
        wr2.astype(np.float64),
        rrr_excess2,
        res_margin2,
        res_z2,
        rrr_over_12_2,
        vpar2,
    ])
    gb2 = HistGradientBoostingClassifier(
        max_iter=240,
        max_depth=5,
        min_samples_leaf=200,
        learning_rate=0.05,
        l2_regularization=12.0,
        monotonic_cst=[-1, 1, 1, -1, 1, 1, -1, 1],
        random_state=42,
    )
    gb2.fit(X2_gb, y2)

    print(f"    WP + DLS resource models fitted in {time.time()-t0:.1f}s.")
    return {
        "venue_par_map": venue_par_map,
        "global_par": global_par,
        "global_par_i1": global_par_i1,
        "res_grid": res_grid,
        "lr1": lr1,
        "gb1": gb1,
        "lr2": lr2,
        "gb2": gb2,
    }


def predict_inn1_wp(models: dict, score: np.ndarray, balls_rem: np.ndarray,
                    wkts_rem: np.ndarray, venue_par: np.ndarray) -> np.ndarray:
    """Predict P(Innings-1 batting team wins) smoothly & monotonically."""
    br = np.clip(balls_rem.astype(np.int32), 0, 120)
    wr = np.clip(wkts_rem.astype(np.int32), 0, 10)
    res_grid = models["res_grid"]
    rem_exp = res_grid[br, wr] * (venue_par / models["global_par_i1"])
    proj = score + rem_exp
    proj_margin = proj - venue_par
    prog = 1.0 - (br / 120.0)

    X_lin = np.column_stack([
        proj_margin / 30.0,
        (proj_margin / 30.0) * prog,
        (wr - 7.0) / 3.0,
        prog,
    ])
    X_gb = np.column_stack([
        proj_margin,
        score,
        br.astype(np.float64),
        wr.astype(np.float64),
        venue_par,
    ])
    p_lin = np.clip(models["lr1"].predict_proba(X_lin)[:, 1], 1e-4, 1.0 - 1e-4)
    p_gb = np.clip(models["gb1"].predict_proba(X_gb)[:, 1], 1e-4, 1.0 - 1e-4)
    # 55% monotonic GBDT + 45% smooth logistic (guarantees smooth continuous response on every ball)
    return expit(0.55 * logit(p_gb) + 0.45 * logit(p_lin))


def predict_inn2_wp(models: dict, runs_needed: np.ndarray, balls_rem: np.ndarray,
                    wkts_rem: np.ndarray, venue_par: np.ndarray) -> np.ndarray:
    """Predict P(Innings-2 chasing team wins) smoothly, monotonically, with exact terminal bounds."""
    rn = runs_needed.astype(np.float64)
    br = np.clip(balls_rem.astype(np.int32), 0, 120)
    wr = np.clip(wkts_rem.astype(np.int32), 0, 10)

    br_safe = np.maximum(1, br)
    wr_safe = np.maximum(1, wr)
    rn_safe = np.maximum(1.0, rn)

    rrr = np.minimum(60.0, rn_safe * 6.0 / br_safe)
    rrr_excess = rrr - (venue_par / 20.0)
    rem_exp = models["res_grid"][br_safe, wr_safe] * (venue_par / models["global_par_i1"])
    res_margin = rem_exp - rn_safe
    res_z = res_margin / np.sqrt(np.maximum(6.0, br_safe) * 1.8)
    rrr_over_12 = np.maximum(0.0, rrr - 12.0)

    X_lin = np.column_stack([
        res_margin / 25.0,
        res_z,
        rrr_excess / 4.0,
        rrr_over_12 / 4.0,
        np.log1p(wr_safe),
    ])
    X_gb = np.column_stack([
        rn_safe,
        br_safe.astype(np.float64),
        wr_safe.astype(np.float64),
        rrr_excess,
        res_margin,
        res_z,
        rrr_over_12,
        venue_par,
    ])
    p_lin = np.clip(models["lr2"].predict_proba(X_lin)[:, 1], 1e-4, 1.0 - 1e-4)
    p_gb = np.clip(models["gb2"].predict_proba(X_gb)[:, 1], 1e-4, 1.0 - 1e-4)
    p = expit(0.60 * logit(p_gb) + 0.40 * logit(p_lin))

    # Exact terminal boundaries
    p = np.where(rn <= 0.0, 1.0, p)
    ended = (br <= 0) | (wr <= 0)
    p = np.where(ended & (rn <= 0.0), 1.0, p)
    p = np.where(ended & (rn == 1.0), 0.5, p)
    p = np.where(ended & (rn > 1.0), 0.0, p)
    return p


def load_player_names(con: duckdb.DuckDBPyConnection, details_path: Path) -> Dict[str, str]:
    """Load cleanest full player names (bouncer_player_details.full_name -> cricsheet.players.player_name)."""
    names: Dict[str, str] = {}
    p_db = con.execute("SELECT player_id, player_name FROM cricsheet.players").df()
    for r in p_db.itertuples(index=False):
        if pd.notna(r.player_id) and pd.notna(r.player_name):
            names[str(r.player_id)] = str(r.player_name).strip()

    if details_path.exists():
        det = pd.read_parquet(details_path)
        for r in det.itertuples(index=False):
            pid = str(r.player_id)
            fn = getattr(r, "full_name", None)
            pn = getattr(r, "player_name", None)
            if pd.notna(fn) and str(fn).strip():
                names[pid] = str(fn).strip()
            elif pd.notna(pn) and str(pn).strip() and pid not in names:
                names[pid] = str(pn).strip()
    return names


def extract_explorer_balls(con: duckdb.DuckDBPyConnection) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Extract marquee 2024/25-2026 Men's T20 matches & deliveries."""
    fm_sql = ", ".join(f"'{t}'" for t in FULL_MEMBERS)
    matches = con.execute(f"""
        WITH scoped AS (
            SELECT
                m.match_id,
                CAST(m.match_date AS VARCHAR) AS match_date,
                m.season,
                m.venue,
                m.event_name,
                m.team_type,
                m.team1 AS raw_team1,
                m.team2 AS raw_team2,
                m.outcome_type,
                m.outcome_winner,
                m.outcome_by_runs,
                m.outcome_by_wickets,
                m.outcome_method,
                CASE
                    WHEN LOWER(COALESCE(m.event_name, '')) = 'indian premier league'
                         AND m.season IN ('2025', '2026') THEN 'IPL'
                    WHEN LOWER(COALESCE(m.event_name, '')) = 'big bash league'
                         AND m.season IN ('2024/25', '2025/26') THEN 'BBL'
                    WHEN LOWER(COALESCE(m.event_name, '')) = 'icc men''s t20 world cup'
                         AND m.season = '2025/26' THEN 'T20 World Cup'
                    WHEN LOWER(COALESCE(m.event_name, '')) = 'men''s t20 asia cup'
                         AND m.season = '2025' THEN 'Asia Cup'
                    WHEN LOWER(COALESCE(m.team_type, '')) = 'international'
                         AND m.season IN ('2025/26', '2026', '2026/27')
                         AND m.team1 IN ({fm_sql})
                         AND m.team2 IN ({fm_sql})
                         AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%world cup%'
                         AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%asia cup%'
                         THEN 'T20I'
                    ELSE NULL
                END AS comp
            FROM cricsheet.matches m
            LEFT JOIN cricsheet.match_innings mi2
              ON m.match_id = mi2.match_id AND mi2.innings = 2
            WHERE LOWER(m.match_type) IN ('t20', 'it20')
              AND LOWER(COALESCE(m.gender, 'male')) = 'male'
              AND m.match_date >= '{TRAIN_CUTOFF}'
              AND m.outcome_type NOT IN ('no result')
              AND m.outcome_method IS NULL
              AND COALESCE(m.overs_per_innings, 20) = 20
              AND COALESCE(mi2.target_overs, 20) = 20
        ),
        inn_check AS (
            SELECT match_id,
                   COUNT(DISTINCT innings) AS n_inn,
                   MAX(CASE WHEN innings = 1 THEN wickets_fallen ELSE 0 END) AS i1_wkts,
                   SUM(CASE WHEN innings = 1 AND COALESCE(wides, 0) = 0 AND COALESCE(noballs, 0) = 0 THEN 1 ELSE 0 END) AS i1_lb
            FROM cricsheet.deliveries
            WHERE innings IN (1, 2)
            GROUP BY 1
        )
        SELECT s.*
        FROM scoped s
        JOIN inn_check ic ON s.match_id = ic.match_id
        WHERE s.comp IS NOT NULL
          AND ic.n_inn = 2
          AND (ic.i1_wkts >= 10 OR ic.i1_lb >= 118)
        ORDER BY s.match_date, s.match_id
    """).df()

    match_ids_sql = ", ".join(f"'{mid}'" for mid in matches["match_id"].tolist())
    balls = con.execute(f"""
        SELECT
            d.delivery_id,
            d.match_id,
            d.innings,
            d.over,
            d.ball,
            d.batting_team AS bat_team,
            d.bowling_team AS bowl_team,
            d.batter_id AS batter_key,
            d.bowler_id AS bowler_key,
            d.runs_batter,
            d.runs_extras,
            d.runs_total,
            COALESCE(d.is_four, FALSE) AS is_four,
            COALESCE(d.is_six, FALSE) AS is_six,
            COALESCE(d.wides, 0) AS wides,
            COALESCE(d.noballs, 0) AS noballs,
            COALESCE(d.byes, 0) AS byes,
            COALESCE(d.legbyes, 0) AS legbyes,
            COALESCE(d.penalty, 0) AS penalty,
            COALESCE(d.is_wicket, FALSE) AS is_wicket,
            COALESCE(d.wicket_kind, '') AS wicket_kind,
            d.total_runs,
            d.wickets_fallen
        FROM cricsheet.deliveries d
        WHERE d.match_id IN ({match_ids_sql})
          AND d.innings IN (1, 2)
        ORDER BY d.match_id, d.innings, d.over, d.ball, d.delivery_id
    """).df()

    return matches, balls


def write_browser_safe_parquet(df: pd.DataFrame, path: Path) -> Tuple[int, int]:
    """Cast strictly to browser-safe Arrow types (ZERO int64/uint64, ZERO NaN/Inf) and write Snappy."""
    fields = []
    arrays = []
    for col in df.columns:
        s = df[col]
        if pd.api.types.is_bool_dtype(s):
            arr = pa.array(s.fillna(False).to_numpy(dtype=bool), type=pa.bool_())
            fields.append(pa.field(col, pa.bool_()))
        elif pd.api.types.is_integer_dtype(s):
            arr = pa.array(s.fillna(0).to_numpy(dtype=np.int32), type=pa.int32())
            fields.append(pa.field(col, pa.int32()))
        elif pd.api.types.is_float_dtype(s):
            vals = s.to_numpy(dtype=np.float64)
            if not np.all(np.isfinite(vals)):
                bad = int(np.sum(~np.isfinite(vals)))
                raise ValueError(f"Non-finite values ({bad}) detected in {path.name}.{col}")
            arr = pa.array(np.round(vals, 4).astype(np.float32), type=pa.float32())
            fields.append(pa.field(col, pa.float32()))
        else:
            vals = s.fillna("").astype(str).tolist()
            arr = pa.array(vals, type=pa.string())
            fields.append(pa.field(col, pa.string()))
        arrays.append(arr)

    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        table,
        str(path),
        compression="SNAPPY",
        use_dictionary=True,
        write_statistics=True,
    )
    return len(df), path.stat().st_size


def verify_parquet_file(path: Path) -> dict:
    """Hard schema & integrity check: zero int64/uint64, zero NaN/Inf, SNAPPY codec."""
    pf = pq.ParquetFile(str(path))
    tbl = pf.read()
    codecs = set()
    for rg in range(pf.num_row_groups):
        row_grp = pf.metadata.row_group(rg)
        for c in range(row_grp.num_columns):
            codecs.add(row_grp.column(c).compression)

    int64_cols = []
    non_finite_cols = {}
    schema_cols = []
    for field in tbl.schema:
        tstr = str(field.type)
        schema_cols.append(f"{field.name}:{tstr}")
        if tstr in ("int64", "uint64"):
            int64_cols.append(field.name)
        if pa.types.is_floating(field.type):
            arr = tbl[field.name].to_numpy(zero_copy_only=False)
            bad = int(np.sum(~np.isfinite(arr)))
            if bad > 0:
                non_finite_cols[field.name] = bad

    if int64_cols:
        raise AssertionError(f"{path.name}: forbidden int64/uint64 columns: {int64_cols}")
    if non_finite_cols:
        raise AssertionError(f"{path.name}: NaN/Inf detected: {non_finite_cols}")
    if not codecs.issubset({"SNAPPY"}):
        raise AssertionError(f"{path.name}: unexpected codecs {codecs}")

    return {
        "file": path.name,
        "rows": tbl.num_rows,
        "bytes": path.stat().st_size,
        "codecs": sorted(codecs),
        "int64_cols": 0,
        "non_finite": 0,
        "schema": schema_cols,
    }


def upload_to_r2(out_dir: Path, files: List[str]) -> List[dict]:
    """Upload all verified parquets to Cloudflare R2 and verify live HTTP 200 + schema."""
    results = []
    for fname in files:
        fpath = out_dir / fname
        obj_key = f"{R2_BUCKET}/{R2_PREFIX}/{fname}"
        if os.name == "nt":
            cmd = [
                "powershell", "-NoProfile", "-Command",
                f"wrangler r2 object put '{obj_key}' --file '{fpath}' "
                f"--content-type 'application/octet-stream' "
                f"--cache-control '{R2_CACHE_CONTROL}' --remote",
            ]
        else:
            cmd = [
                "wrangler", "r2", "object", "put", obj_key,
                "--file", str(fpath),
                "--remote",
                "--content-type", "application/octet-stream",
                "--cache-control", R2_CACHE_CONTROL,
            ]
        print(f"  [R2 PUT] {obj_key} ({fpath.stat().st_size:,} bytes)...")
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0:
            raise RuntimeError(f"wrangler put failed for {fname}:\n{res.stdout}\n{res.stderr}")

        # Verify byte-exact upload + schema directly against R2 origin (bypasses CloudFront TTL)
        origin_url = f"{R2_ORIGIN_BASE}/{fname}"
        req = urllib.request.Request(origin_url, method="GET", headers={"User-Agent": "bouncer-verify/1.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            status = resp.status
            origin_cc = resp.headers.get("Cache-Control", "")
            body = resp.read()
        if status != 200:
            raise RuntimeError(f"Origin URL {origin_url} returned HTTP {status}")
        if len(body) != fpath.stat().st_size:
            raise RuntimeError(f"Size mismatch for {origin_url}: local={fpath.stat().st_size} remote={len(body)}")

        # Verify remote downloaded bytes with PyArrow!
        buf = pa.BufferReader(body)
        pf = pq.ParquetFile(buf)
        tbl = pf.read()
        n_int64 = sum(1 for f in tbl.schema if str(f.type) in ("int64", "uint64"))
        n_bad = 0
        for f in tbl.schema:
            if pa.types.is_floating(f.type):
                n_bad += int(np.sum(~np.isfinite(tbl[f.name].to_numpy(zero_copy_only=False))))
        assert n_int64 == 0 and n_bad == 0, f"Remote verification failed for {origin_url}"

        # Also check public CloudFront CDN URL (HTTP 200 + cache status)
        pub_url = f"{R2_PUBLIC_BASE}/{fname}"
        pub_req = urllib.request.Request(pub_url, method="HEAD", headers={"User-Agent": "bouncer-verify/1.0"})
        with urllib.request.urlopen(pub_req, timeout=30) as pub_resp:
            pub_status = pub_resp.status
            pub_len = int(pub_resp.headers.get("Content-Length", "-1"))
            pub_xcache = pub_resp.headers.get("X-Cache", "")
            pub_age = pub_resp.headers.get("Age", "")
        if pub_status != 200:
            raise RuntimeError(f"Public URL {pub_url} returned HTTP {pub_status}")
        cdn_note = "CDN fresh" if pub_len == len(body) else f"CDN cached old={pub_len:,}B ({pub_xcache}, age={pub_age}s)"
        print(
            f"  [LIVE OK] {origin_url} -> HTTP 200 | {tbl.num_rows:,} rows | {len(body):,} B | "
            f"CC='{origin_cc}' | {pub_url} HTTP {pub_status} ({cdn_note})"
        )
        results.append({
            "origin_url": origin_url,
            "url": pub_url,
            "http_status": pub_status,
            "origin_http_status": status,
            "cache_control": origin_cc,
            "rows": tbl.num_rows,
            "bytes": len(body),
            "cdn_bytes": pub_len,
            "cdn_synced": pub_len == len(body),
            "cols": len(tbl.schema),
        })
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Cricket T20 Explorer R2 Parquets")
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--player-details", default=DEFAULT_PLAYER_DETAILS)
    parser.add_argument("--out-dir", default=DEFAULT_OUT_DIR)
    parser.add_argument("--upload", action="store_true", help="Upload to R2 and verify live URLs")
    args = parser.parse_args()

    t_start = time.time()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(args.db, read_only=True)
    try:
        models = fit_wp_and_raa_models(con)
        player_names = load_player_names(con, Path(args.player_details))
        print("[2/4] Extracting marquee 2024/25-2026 Men's T20 explorer matches & deliveries...")
        matches_df, balls_df = extract_explorer_balls(con)
    finally:
        con.close()

    print(f"    Scoped {len(matches_df):,} matches | {len(balls_df):,} balls:")
    print(matches_df.groupby(["comp", "season"]).size().to_string())

    # Join match metadata onto balls
    m_meta = matches_df[[
        "match_id", "match_date", "comp", "season", "venue",
        "outcome_type", "outcome_winner", "outcome_by_runs", "outcome_by_wickets",
    ]].copy()

    def _result_str(r) -> str:
        if r.outcome_type == "tie":
            if pd.notna(r.outcome_winner) and str(r.outcome_winner).strip():
                return f"Tied ({_short_team(str(r.outcome_winner))} won Super Over)"
            return "Tied"
        w = _short_team(str(r.outcome_winner))
        if pd.notna(r.outcome_by_runs) and int(r.outcome_by_runs) > 0:
            return f"{w} won by {int(r.outcome_by_runs)} runs"
        if pd.notna(r.outcome_by_wickets) and int(r.outcome_by_wickets) > 0:
            wk = int(r.outcome_by_wickets)
            return f"{w} won by {wk} wkt" + ("s" if wk != 1 else "")
        return f"{w} won"

    m_meta["match_result"] = [_result_str(r) for r in m_meta.itertuples(index=False)]

    # Pre-ball state calculations
    print("[3/4] Computing leak-free WP, telescopic WPA, RAA, and 5 aggregated tables...")
    df = balls_df.merge(m_meta, on="match_id", how="left")
    df["over"] = df["over"].astype(np.int32) + 1  # 1-indexed (1..20)
    df["is_legal"] = ((df["wides"] == 0) & (df["noballs"] == 0)).astype(np.int32)
    df["legal_cum"] = df.groupby(["match_id", "innings"])["is_legal"].cumsum()
    df["legal_before"] = df["legal_cum"] - df["is_legal"]
    df["legal_ball_num"] = np.clip(df["legal_before"] + 1, 1, 120).astype(np.int32)

    df["score_before"] = np.maximum(0, df["total_runs"] - df["runs_total"]).astype(np.int32)
    df["wkts_before"] = np.clip(df["wickets_fallen"] - df["is_wicket"].astype(np.int32), 0, 9).astype(np.int32)

    # First-innings totals & team1/team2 mapping
    inn1_totals = (
        df[df["innings"] == 1]
        .groupby("match_id")
        .agg(
            inn1_total=("total_runs", "max"),
            inn1_team=("bat_team", "first"),
            inn2_team=("bowl_team", "first"),
        )
        .reset_index()
    )
    df = df.merge(inn1_totals, on="match_id", how="left")

    df["target"] = np.where(df["innings"] == 2, df["inn1_total"] + 1, 0).astype(np.int32)
    df["runs_needed"] = np.where(
        df["innings"] == 2,
        np.maximum(0, df["target"] - df["score_before"]),
        0,
    ).astype(np.int32)
    df["balls_rem"] = np.maximum(0, 120 - df["legal_before"]).astype(np.int32)
    df["rrr_before"] = np.where(
        df["innings"] == 2,
        np.minimum(60.0, df["runs_needed"].astype(np.float64) * 6.0 / np.maximum(1, df["balls_rem"])),
        0.0,
    )
    df["is_rrr12_cliff"] = (
        (df["innings"] == 2) & (df["rrr_before"] >= 12.0) & (df["balls_rem"] >= 12)
    )
    df["is_death"] = df["over"] >= 16
    df["is_chasing"] = df["innings"] == 2
    df["is_dot"] = (df["runs_total"] == 0) & (df["wides"] == 0) & (df["noballs"] == 0)
    df["phase"] = _phase_label(df["over"].to_numpy())
    df["batter_name"] = df["batter_key"].map(player_names).fillna(df["batter_key"].astype(str))
    df["bowler_name"] = df["bowler_key"].map(player_names).fillna(df["bowler_key"].astype(str))

    # Predict pre-ball WP from Team 1 (Innings 1 batting team) perspective
    venue_par = df["venue"].map(models["venue_par_map"]).fillna(models["global_par"]).to_numpy(dtype=np.float64)
    p_t1_before = np.empty(len(df), dtype=np.float64)

    mask1 = df["innings"].to_numpy() == 1
    mask2 = ~mask1
    p_t1_before[mask1] = predict_inn1_wp(
        models,
        df.loc[mask1, "score_before"].to_numpy(dtype=np.float64),
        df.loc[mask1, "balls_rem"].to_numpy(dtype=np.int32),
        10 - df.loc[mask1, "wkts_before"].to_numpy(dtype=np.int32),
        venue_par[mask1],
    )
    p_t2_chase = predict_inn2_wp(
        models,
        df.loc[mask2, "runs_needed"].to_numpy(dtype=np.float64),
        df.loc[mask2, "balls_rem"].to_numpy(dtype=np.int32),
        10 - df.loc[mask2, "wkts_before"].to_numpy(dtype=np.int32),
        venue_par[mask2],
    )
    p_t1_before[mask2] = 1.0 - p_t2_chase

    # Enforce exact telescopic chaining within each match
    p_t1_after = np.empty(len(df), dtype=np.float64)
    match_ids_arr = df["match_id"].to_numpy()
    inn1_team_arr = df["inn1_team"].to_numpy()
    winner_arr = df["outcome_winner"].to_numpy()
    otype_arr = df["outcome_type"].to_numpy()

    # Boundaries of each match (df is sorted by match_id, innings, over, ball, delivery_id)
    _, start_idx, counts = np.unique(match_ids_arr, return_index=True, return_counts=True)
    # np.unique sorts by match_id; recover exact group slices safely
    order_starts = np.sort(start_idx)
    order_ends = np.append(order_starts[1:], len(df))

    max_tele_err = 0.0
    for s, e in zip(order_starts, order_ends):
        if e - s > 1:
            p_t1_after[s : e - 1] = p_t1_before[s + 1 : e]
        if otype_arr[s] == "tie":
            final_t1 = 0.5
        elif winner_arr[s] == inn1_team_arr[s]:
            final_t1 = 1.0
        else:
            final_t1 = 0.0
        p_t1_after[e - 1] = final_t1
        tele_err = abs(np.sum(p_t1_after[s:e] - p_t1_before[s:e]) - (final_t1 - p_t1_before[s]))
        if tele_err > max_tele_err:
            max_tele_err = tele_err

    # Flip to batting-team perspective (+ = good for batting team / batter)
    df["wp_before"] = np.where(mask1, p_t1_before, 1.0 - p_t1_before)
    df["wp_after"] = np.where(mask1, p_t1_after, 1.0 - p_t1_after)
    df["ball_wpa_pp"] = (df["wp_after"] - df["wp_before"]) * 100.0
    df["_p_t1_before"] = p_t1_before
    df["_p_t1_after"] = p_t1_after

    # Verify OOS WP calibration on non-tie explorer matches
    non_tie = df["outcome_type"] != "tie"
    y_bat_oos = (df.loc[non_tie, "bat_team"] == df.loc[non_tie, "outcome_winner"]).astype(int).to_numpy()
    p_bat_oos = np.clip(df.loc[non_tie, "wp_before"].to_numpy(), 1e-5, 1 - 1e-5)
    oos_brier = brier_score_loss(y_bat_oos, p_bat_oos)
    oos_ll = log_loss(y_bat_oos, p_bat_oos)
    print(f"    OOS WP calibration (strictly unseen 2024/25-2026): Brier={oos_brier:.4f} | LogLoss={oos_ll:.4f} | Max telescopic err={max_tele_err:.2e}")

    # Compute Bellman-consistent telescopic Ball RAA directly from the strictly monotonic 2D DLS
    # expected remaining runs grid res_grid[balls_rem, wkts_rem], scaled by venue par:
    #   RE_before = res_grid[balls_rem_before, wkts_rem_before] * scale
    #   RE_after  = res_grid[balls_rem_after,  wkts_rem_after]  * scale
    #   ball_raa  = runs_total + RE_after - RE_before
    # Note: wides/no-balls have is_legal == 0, so balls_rem_after == balls_rem_before.
    # Note: RE_after == 0.0 whenever balls_rem_after == 0 or wkts_rem_after == 0.
    res_grid = models["res_grid"]
    par_scale = venue_par / models["global_par_i1"]
    br_before = np.clip(df["balls_rem"].to_numpy(dtype=np.int32), 0, 120)
    wr_before = np.clip(10 - df["wkts_before"].to_numpy(dtype=np.int32), 0, 10)
    is_legal_arr = df["is_legal"].to_numpy(dtype=np.int32)
    is_wkt_arr = df["is_wicket"].to_numpy(dtype=np.int32)

    br_after = np.maximum(0, br_before - is_legal_arr)
    wr_after = np.maximum(0, wr_before - is_wkt_arr)

    re_before = res_grid[br_before, wr_before] * par_scale
    re_after = res_grid[br_after, wr_after] * par_scale

    # Marginal non-wicket DLS expected runs consumed by this delivery (0.0 for wides/no-balls)
    df["exp_runs"] = (res_grid[br_before, wr_before] - res_grid[br_after, wr_before]) * par_scale
    df["ball_raa"] = df["runs_total"].to_numpy(dtype=np.float64) + re_after - re_before

    # Hard Bellman-consistency & telescopic invariants across all deliveries
    legal_six_mask = (is_legal_arr == 1) & (df["runs_total"].to_numpy(dtype=np.int32) == 6)
    legal_dot_mask = (is_legal_arr == 1) & (df["runs_total"].to_numpy(dtype=np.int32) == 0) & (is_wkt_arr == 0)
    max_legal_six_raa = float(df.loc[legal_six_mask, "ball_raa"].max())
    max_legal_dot_raa = float(df.loc[legal_dot_mask, "ball_raa"].max())
    assert max_legal_six_raa <= 6.0, f"Bellman violation: legal 6 RAA {max_legal_six_raa:.4f} > 6.0"
    assert max_legal_dot_raa <= 0.0, f"Bellman violation: legal dot RAA {max_legal_dot_raa:.4f} > 0.0"

    inn1_tele_df = (
        df.assign(_re_before=re_before, _re_after=re_after)
        .loc[df["innings"] == 1]
        .groupby("match_id")
        .agg(
            sum_raa=("ball_raa", "sum"),
            inn1_total=("total_runs", "max"),
            re_start=("_re_before", "first"),
            re_end=("_re_after", "last"),
        )
    )
    completed_i1 = inn1_tele_df[inn1_tele_df["re_end"] == 0.0]
    max_inn1_raa_tele_err = float(
        np.max(np.abs(completed_i1["sum_raa"] - (completed_i1["inn1_total"] - completed_i1["re_start"])))
    )
    assert max_inn1_raa_tele_err < 1e-6, f"Telescopic Inn1 RAA error too large: {max_inn1_raa_tele_err:.2e}"
    print(
        f"    Bellman RAA checks PASSED: max_legal_6={max_legal_six_raa:+.4f} | "
        f"max_legal_dot={max_legal_dot_raa:+.4f} | "
        f"completed_inn1_tele_err={max_inn1_raa_tele_err:.2e} ({len(completed_i1)}/{len(inn1_tele_df)} inn1)"
    )

    # Helper label for standout balls
    def _make_ball_label(row) -> str:
        ov_str = f"{int(row.over) - 1}.{int(row.ball)}"
        if bool(row.is_wicket):
            ev = f"W ({row.wicket_kind})" if row.wicket_kind else "W"
        elif bool(row.is_six):
            ev = "SIX"
        elif bool(row.is_four):
            ev = "FOUR"
        elif int(row.runs_total) == 0:
            ev = "DOT"
        else:
            ev = f"{int(row.runs_total)}r"
        return (
            f"{row.batter_name} vs {row.bowler_name} ({ev}, Inn {int(row.innings)} ov {ov_str}, "
            f"{_short_team(row.bat_team)} vs {_short_team(row.bowl_team)} {row.comp} {row.season})"
        )

    # ------------------------------------------------------------------
    # TABLE 1: t20_explorer_balls.parquet
    # ------------------------------------------------------------------
    balls_cols = [
        "match_id", "match_date", "comp", "season", "venue",
        "innings", "over", "ball", "legal_ball_num", "phase",
        "bat_team", "bowl_team", "batter_key", "batter_name", "bowler_key", "bowler_name",
        "runs_batter", "runs_extras", "runs_total",
        "is_four", "is_six", "is_dot", "is_wicket", "wicket_kind",
        "score_before", "wkts_before", "target", "runs_needed", "balls_rem",
        "rrr_before", "is_rrr12_cliff",
        "wp_before", "wp_after", "ball_wpa_pp", "exp_runs", "ball_raa",
        "is_death", "is_chasing", "match_result",
    ]
    t_balls = df[balls_cols].copy()

    # ------------------------------------------------------------------
    # TABLE 2: t20_explorer_overs.parquet
    # ------------------------------------------------------------------
    t_overs = (
        df.groupby(["match_id", "innings", "over"], as_index=False, sort=True)
        .agg(
            match_date=("match_date", "first"),
            comp=("comp", "first"),
            season=("season", "first"),
            venue=("venue", "first"),
            bowler_name=("bowler_name", "first"),
            bat_team=("bat_team", "first"),
            bowl_team=("bowl_team", "first"),
            phase=("phase", "first"),
            runs=("runs_total", "sum"),
            wickets=("is_wicket", "sum"),
            dots=("is_dot", "sum"),
            fours=("is_four", "sum"),
            sixes=("is_six", "sum"),
            over_wpa_pp=("ball_wpa_pp", "sum"),
            over_raa=("ball_raa", "sum"),
            score_after=("total_runs", "last"),
            wkts_after=("wickets_fallen", "last"),
            rrr_before=("rrr_before", "first"),
            is_rrr12_cliff=("is_rrr12_cliff", "any"),
        )
    )
    t_overs["wickets"] = t_overs["wickets"].astype(np.int32)
    t_overs["dots"] = t_overs["dots"].astype(np.int32)
    t_overs["fours"] = t_overs["fours"].astype(np.int32)
    t_overs["sixes"] = t_overs["sixes"].astype(np.int32)

    # ------------------------------------------------------------------
    # TABLE 3: t20_explorer_innings.parquet
    # ------------------------------------------------------------------
    # Top scorer & top bowler per (match_id, innings)
    bat_inn = (
        df.groupby(["match_id", "innings", "batter_name"], as_index=False)
        .agg(
            runs=("runs_batter", "sum"),
            bf=("wides", lambda s: int((s == 0).sum())),
        )
        .sort_values(["match_id", "innings", "runs", "bf"], ascending=[True, True, False, True])
        .drop_duplicates(["match_id", "innings"])
    )
    bat_inn["top_scorer"] = [
        f"{r.batter_name} {int(r.runs)} ({int(r.bf)})"
        for r in bat_inn.itertuples(index=False)
    ]

    df["_bwl_wkt"] = df["is_wicket"] & (~df["wicket_kind"].str.lower().isin(NON_BOWLER_WICKET_KINDS))
    df["_bwl_runs"] = df["runs_total"] - df["byes"] - df["legbyes"] - df["penalty"]
    bwl_inn = (
        df.groupby(["match_id", "innings", "bowler_name"], as_index=False)
        .agg(
            wkts=("_bwl_wkt", "sum"),
            rc=("_bwl_runs", "sum"),
        )
        .sort_values(["match_id", "innings", "wkts", "rc"], ascending=[True, True, False, True])
        .drop_duplicates(["match_id", "innings"])
    )
    bwl_inn["top_bowler"] = [
        f"{r.bowler_name} {int(r.wkts)}/{int(r.rc)}"
        for r in bwl_inn.itertuples(index=False)
    ]

    df["_pp_r"] = np.where(df["over"] <= 6, df["runs_total"], 0)
    df["_mid_r"] = np.where((df["over"] >= 7) & (df["over"] <= 15), df["runs_total"], 0)
    df["_dth_r"] = np.where(df["over"] >= 16, df["runs_total"], 0)

    t_innings = (
        df.groupby(["match_id", "innings"], as_index=False, sort=True)
        .agg(
            match_date=("match_date", "first"),
            comp=("comp", "first"),
            season=("season", "first"),
            venue=("venue", "first"),
            bat_team=("bat_team", "first"),
            bowl_team=("bowl_team", "first"),
            total_runs=("total_runs", "max"),
            wickets=("wickets_fallen", "max"),
            legal_balls=("is_legal", "sum"),
            pp_runs=("_pp_r", "sum"),
            mid_runs=("_mid_r", "sum"),
            death_runs=("_dth_r", "sum"),
            fours=("is_four", "sum"),
            sixes=("is_six", "sum"),
            dots=("is_dot", "sum"),
            net_wpa_pp=("ball_wpa_pp", "sum"),
            net_raa=("ball_raa", "sum"),
        )
    )
    t_innings["overs_str"] = [_format_overs(b) for b in t_innings["legal_balls"]]
    t_innings["run_rate"] = np.where(
        t_innings["legal_balls"] > 0,
        t_innings["total_runs"] * 6.0 / t_innings["legal_balls"],
        0.0,
    )
    t_innings = (
        t_innings
        .merge(bat_inn[["match_id", "innings", "top_scorer"]], on=["match_id", "innings"], how="left")
        .merge(bwl_inn[["match_id", "innings", "top_bowler"]], on=["match_id", "innings"], how="left")
    )
    t_innings = t_innings[[
        "match_id", "match_date", "comp", "season", "venue", "innings",
        "bat_team", "bowl_team", "total_runs", "wickets", "overs_str", "run_rate",
        "pp_runs", "mid_runs", "death_runs", "fours", "sixes", "dots",
        "net_wpa_pp", "net_raa", "top_scorer", "top_bowler",
    ]].copy()
    for ic in ["total_runs", "wickets", "pp_runs", "mid_runs", "death_runs", "fours", "sixes", "dots"]:
        t_innings[ic] = t_innings[ic].astype(np.int32)

    # ------------------------------------------------------------------
    # TABLE 4: t20_explorer_matches.parquet
    # ------------------------------------------------------------------
    i1_sc = t_innings[t_innings["innings"] == 1].set_index("match_id")
    i2_sc = t_innings[t_innings["innings"] == 2].set_index("match_id")

    match_rows = []
    for mid, grp in df.groupby("match_id", sort=True):
        first = grp.iloc[0]
        team1 = str(first["inn1_team"])
        team2 = str(first["inn2_team"])
        winner = str(first["outcome_winner"]) if pd.notna(first["outcome_winner"]) else "Tied"
        if first["outcome_type"] == "tie":
            margin = "Tied (Super Over)" if winner != "Tied" else "Tied"
        elif pd.notna(first["outcome_by_runs"]) and int(first["outcome_by_runs"]) > 0:
            margin = f"{int(first['outcome_by_runs'])} runs"
        elif pd.notna(first["outcome_by_wickets"]) and int(first["outcome_by_wickets"]) > 0:
            wk = int(first["outcome_by_wickets"])
            margin = f"{wk} wkt" + ("s" if wk != 1 else "")
        else:
            margin = str(first["match_result"])

        r1 = i1_sc.loc[mid]
        r2 = i2_sc.loc[mid]
        t1_score = f"{int(r1['total_runs'])}/{int(r1['wickets'])} ({r1['overs_str']})"
        t2_score = f"{int(r2['total_runs'])}/{int(r2['wickets'])} ({r2['overs_str']})"

        # Winner WP across every pre-ball state in the match.
        # For a true tie with no Super Over winner (outcome_type == "tie" and
        # winner == "Tied"), final WP is 0.5 rather than 1.0, so comeback_pp
        # is measured to final_w_wp rather than an unreached 1.0.
        if winner == team1:
            w_wp = grp["_p_t1_before"].to_numpy(dtype=np.float64)
            final_w_wp = 1.0 if first["outcome_type"] != "tie" else 0.5
        elif winner == team2:
            w_wp = 1.0 - grp["_p_t1_before"].to_numpy(dtype=np.float64)
            final_w_wp = 1.0 if first["outcome_type"] != "tie" else 0.5
        else:
            w_wp = np.minimum(grp["_p_t1_before"].to_numpy(dtype=np.float64),
                              1.0 - grp["_p_t1_before"].to_numpy(dtype=np.float64))
            final_w_wp = 0.5
        min_w_wp = float(np.min(w_wp))
        comeback_pp = max(0.0, (final_w_wp - min_w_wp) * 100.0)

        abs_wpa = np.abs(grp["ball_wpa_pp"].to_numpy(dtype=np.float64))
        max_pos = int(np.argmax(abs_wpa))
        max_row = grp.iloc[max_pos]

        match_rows.append({
            "match_id": str(mid),
            "match_date": str(first["match_date"]),
            "comp": str(first["comp"]),
            "season": str(first["season"]),
            "venue": str(first["venue"]),
            "team1": team1,
            "team2": team2,
            "winner": winner,
            "margin": margin,
            "team1_score": t1_score,
            "team2_score": t2_score,
            "total_sixes": int(grp["is_six"].sum()),
            "min_winner_wp": min_w_wp,
            "comeback_pp": comeback_pp,
            "total_abs_wpa_pp": float(np.sum(abs_wpa)),
            "max_ball_wpa_pp": float(max_row["ball_wpa_pp"]),
            "max_ball_label": _make_ball_label(max_row),
            "had_rrr12_cliff": bool(grp["is_rrr12_cliff"].any()),
        })
    t_matches = pd.DataFrame(match_rows).sort_values(["match_date", "match_id"], ascending=[False, False]).reset_index(drop=True)

    # ------------------------------------------------------------------
    # TABLE 5: t20_explorer_players.parquet
    # ------------------------------------------------------------------
    df["_bf"] = (df["wides"] == 0).astype(np.int32)
    df["_dth_bf"] = np.where(df["is_death"] & (df["wides"] == 0), 1, 0).astype(np.int32)
    df["_dth_r_bat"] = np.where(df["is_death"], df["runs_batter"], 0).astype(np.int32)
    df["_bat_dot"] = ((df["runs_batter"] == 0) & (df["wides"] == 0)).astype(np.int32)

    bat_agg = (
        df.groupby("batter_key", as_index=False)
        .agg(
            player_name=("batter_name", "first"),
            bat_team_mode=("bat_team", lambda s: s.value_counts().index[0]),
            bat_comps=("comp", lambda s: sorted(set(s))),
            bat_matches=("match_id", lambda s: set(s)),
            inns_bat=("match_id", "nunique"),
            balls_faced=("_bf", "sum"),
            runs=("runs_batter", "sum"),
            fours=("is_four", "sum"),
            sixes=("is_six", "sum"),
            bat_dots=("_bat_dot", "sum"),
            bat_raa=("ball_raa", "sum"),
            bat_wpa_pp=("ball_wpa_pp", "sum"),
            dth_bf=("_dth_bf", "sum"),
            dth_runs=("_dth_r_bat", "sum"),
        )
        .rename(columns={"batter_key": "player_key"})
    )

    bwl_agg = (
        df.groupby("bowler_key", as_index=False)
        .agg(
            bwl_name=("bowler_name", "first"),
            bwl_team_mode=("bowl_team", lambda s: s.value_counts().index[0]),
            bwl_comps=("comp", lambda s: sorted(set(s))),
            bwl_matches=("match_id", lambda s: set(s)),
            inns_bowl=("match_id", "nunique"),
            balls_bowled=("is_legal", "sum"),
            runs_conceded=("_bwl_runs", "sum"),
            wickets=("_bwl_wkt", "sum"),
            bowl_raa=("ball_raa", lambda s: -float(s.sum())),
            bowl_wpa_pp=("ball_wpa_pp", lambda s: -float(s.sum())),
        )
        .rename(columns={"bowler_key": "player_key"})
    )

    # Best individual ball per player (max player-perspective WPA: +ball_wpa_pp for batter, -ball_wpa_pp for bowler)
    bat_best_idx = df.groupby("batter_key")["ball_wpa_pp"].idxmax()
    bat_best = df.loc[bat_best_idx].copy()
    bat_best["p_wpa"] = bat_best["ball_wpa_pp"]
    bat_best["p_key"] = bat_best["batter_key"]

    bwl_best_idx = df.groupby("bowler_key")["ball_wpa_pp"].idxmin()
    bwl_best = df.loc[bwl_best_idx].copy()
    bwl_best["p_wpa"] = -bwl_best["ball_wpa_pp"]
    bwl_best["p_key"] = bwl_best["bowler_key"]

    both_best = (
        pd.concat([bat_best, bwl_best], ignore_index=True)
        .sort_values("p_wpa", ascending=False)
        .drop_duplicates("p_key")
    )
    best_map: Dict[str, Tuple[float, str, str]] = {}
    for r in both_best.itertuples(index=False):
        best_map[str(r.p_key)] = (float(r.p_wpa), _make_ball_label(r), str(r.match_id))

    p = bat_agg.merge(bwl_agg, on="player_key", how="outer")
    player_rows = []
    for r in p.itertuples(index=False):
        pk = str(r.player_key)
        pname = str(r.player_name) if pd.notna(r.player_name) else str(r.bwl_name)
        inns_bat = int(r.inns_bat) if pd.notna(r.inns_bat) else 0
        inns_bowl = int(r.inns_bowl) if pd.notna(r.inns_bowl) else 0
        team = str(r.bat_team_mode) if (pd.notna(r.bat_team_mode) and inns_bat >= inns_bowl) else str(r.bwl_team_mode)

        c_set = set()
        if isinstance(r.bat_comps, list):
            c_set.update(r.bat_comps)
        if isinstance(r.bwl_comps, list):
            c_set.update(r.bwl_comps)
        m_set = set()
        if isinstance(r.bat_matches, set):
            m_set.update(r.bat_matches)
        if isinstance(r.bwl_matches, set):
            m_set.update(r.bwl_matches)

        bf = int(r.balls_faced) if pd.notna(r.balls_faced) else 0
        runs = int(r.runs) if pd.notna(r.runs) else 0
        fours = int(r.fours) if pd.notna(r.fours) else 0
        sixes = int(r.sixes) if pd.notna(r.sixes) else 0
        bat_dots = int(r.bat_dots) if pd.notna(r.bat_dots) else 0
        bat_raa = float(r.bat_raa) if pd.notna(r.bat_raa) else 0.0
        bat_wpa = float(r.bat_wpa_pp) if pd.notna(r.bat_wpa_pp) else 0.0
        dth_bf = int(r.dth_bf) if pd.notna(r.dth_bf) else 0
        dth_runs = int(r.dth_runs) if pd.notna(r.dth_runs) else 0

        bb = int(r.balls_bowled) if pd.notna(r.balls_bowled) else 0
        rc = int(r.runs_conceded) if pd.notna(r.runs_conceded) else 0
        wkts = int(r.wickets) if pd.notna(r.wickets) else 0
        bowl_raa = float(r.bowl_raa) if pd.notna(r.bowl_raa) else 0.0
        bowl_wpa = float(r.bowl_wpa_pp) if pd.notna(r.bowl_wpa_pp) else 0.0

        bwpa, blabel, bmid = best_map.get(pk, (0.0, "", ""))
        player_rows.append({
            "player_key": pk,
            "player_name": pname,
            "team": team,
            "comps": ", ".join(sorted(c_set)),
            "matches": len(m_set),
            "inns_bat": inns_bat,
            "balls_faced": bf,
            "runs": runs,
            "strike_rate": (runs * 100.0 / bf) if bf > 0 else 0.0,
            "fours": fours,
            "sixes": sixes,
            "dot_pct": (bat_dots * 100.0 / bf) if bf > 0 else 0.0,
            "bat_raa": bat_raa,
            "bat_wpa_pp": bat_wpa,
            "death_sr": (dth_runs * 100.0 / dth_bf) if dth_bf > 0 else 0.0,
            "inns_bowl": inns_bowl,
            "balls_bowled": bb,
            "runs_conceded": rc,
            "wickets": wkts,
            "economy": (rc * 6.0 / bb) if bb > 0 else 0.0,
            "bowl_raa": bowl_raa,
            "bowl_wpa_pp": bowl_wpa,
            "total_wpa_pp": bat_wpa + bowl_wpa,
            "best_ball_wpa_pp": bwpa,
            "best_ball_label": blabel,
            "best_ball_match_id": bmid,
        })
    t_players = pd.DataFrame(player_rows).sort_values("total_wpa_pp", ascending=False).reset_index(drop=True)

    # ------------------------------------------------------------------
    # Write & Verify all 5 Browser-Safe Snappy Parquets
    # ------------------------------------------------------------------
    print("[4/4] Writing & verifying 5 browser-safe Snappy Parquets...")
    tables = [
        ("t20_explorer_balls.parquet", t_balls),
        ("t20_explorer_overs.parquet", t_overs),
        ("t20_explorer_innings.parquet", t_innings),
        ("t20_explorer_matches.parquet", t_matches),
        ("t20_explorer_players.parquet", t_players),
    ]

    summary = []
    for fname, tbl_df in tables:
        fpath = out_dir / fname
        write_browser_safe_parquet(tbl_df, fpath)
        info = verify_parquet_file(fpath)
        summary.append(info)
        print(f"  [OK] {fname:32s} | rows={info['rows']:7,d} | size={info['bytes']/1024:7.1f} KB ({info['bytes']:,} B) | cols={len(info['schema'])}")

    balls_bytes = summary[0]["bytes"]
    if balls_bytes > 3_500_000:
        print(f"  [WARN] t20_explorer_balls.parquet is {balls_bytes/1e6:.2f} MB (> 3.5 MB target)!")
    else:
        print(f"  [PASS] t20_explorer_balls.parquet is {balls_bytes/1e6:.2f} MB (<= 3.5 MB target)!")

    # Top 10 most important balls by |ball_wpa_pp|
    top_balls = df.assign(_abs_wpa=df["ball_wpa_pp"].abs()).sort_values("_abs_wpa", ascending=False).head(10)
    print("\n=== TOP 10 MOST IMPORTANT BALLS (BY |ball_wpa_pp|) ===")
    for rank, r in enumerate(top_balls.itertuples(index=False), 1):
        ev = f"W ({r.wicket_kind})" if r.is_wicket else ("SIX" if r.is_six else ("FOUR" if r.is_four else f"{r.runs_total}r"))
        print(
            f"  #{rank:2d} | {r.ball_wpa_pp:+6.2f} pp (WP {r.wp_before*100:4.1f}% -> {r.wp_after*100:5.1f}%) | "
            f"{r.match_date} {r.comp} {r.season} | {r.bat_team} vs {r.bowl_team} | "
            f"Inn {r.innings} ov {r.over - 1}.{r.ball} | {r.batter_name} vs {r.bowler_name}: {ev} "
            f"(score {r.score_before}/{r.wkts_before}, need {r.runs_needed} off {r.balls_rem}b, RAA {r.ball_raa:+.2f})"
        )

    # Sanity check RRR=12 cliff prevalence
    n_cliff_balls = int(t_balls["is_rrr12_cliff"].sum())
    n_cliff_matches = int(t_matches["had_rrr12_cliff"].sum())
    print(f"\n=== RRR>=12 CLIFF TELEMETRY ===")
    print(f"  Cliff balls: {n_cliff_balls:,} ({n_cliff_balls / len(t_balls) * 100:.2f}% of all balls) across {n_cliff_matches}/{len(t_matches)} matches")

    # Top 5 players by total_wpa_pp
    print("\n=== TOP 5 PLAYERS BY TOTAL WPA (pp) ===")
    for r in t_players.head(5).itertuples(index=False):
        print(f"  {r.player_name:24s} ({r.team:25s}) | m={r.matches:2d} | bat={r.bat_wpa_pp:+6.1f} | bowl={r.bowl_wpa_pp:+6.1f} | total={r.total_wpa_pp:+6.1f} pp")

    upload_res = []
    if args.upload:
        print("\n=== UPLOADING TO CLOUDFLARE R2 ===")
        upload_res = upload_to_r2(out_dir, [f for f, _ in tables])

    # Save manifest summary locally (outside git)
    manifest_path = out_dir / "t20_explorer_build_summary.json"
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(
            {
                "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "runtime_sec": round(time.time() - t_start, 2),
                "oos_wp_brier": round(float(oos_brier), 6),
                "oos_wp_logloss": round(float(oos_ll), 6),
                "max_telescopic_err": float(max_tele_err),
                "max_legal_six_raa": round(float(max_legal_six_raa), 6),
                "max_legal_dot_raa": round(float(max_legal_dot_raa), 6),
                "max_inn1_raa_tele_err": float(max_inn1_raa_tele_err),
                "tables": summary,
                "uploads": upload_res,
            },
            fh,
            indent=2,
        )
    print(f"\nDone in {time.time() - t_start:.1f}s. Manifest: {manifest_path}")


if __name__ == "__main__":
    main()
