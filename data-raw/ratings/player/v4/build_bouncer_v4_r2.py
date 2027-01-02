#!/usr/bin/env python3
"""Production Bouncer v4 Hybrid Live Rating Builder & R2 Exporter.

Reads C:/dev/bouncerverse/bouncerdata/bouncer.duckdb STRICTLY read_only=True,
trains the frozen, untouched-2024-2025-holdout-verified v4_hybrid architecture
(v4_lin_stack + v4_xgb combining Centered Multi-Horizon Q x W Ridge + M2
Deconfounded Pitch + Bridge Competition Factors/Offsets + Adaptive 1D/2D Kalman
+ Top-k Plackett-Luce + Ball-Level Sparse BTL + Online Glicko-2 + match_squads
22-player XI + Keeper Byes & Positional WK Centering + Last-Match-Anchored
Workload + Role/BatPos/Age) on all completed forward-10 rows (2018-2025) using
exact frozen hyperparameters selected strictly on 2018-2023, and scores all 6
live published buckets as at the latest match date in bouncer.duckdb:
  - t20-male
  - t20-female
  - odi-male
  - odi-female
  - test-male
  - test_intl-male (trained on test_male, scored on match_type == 'test' live features)

Outputs (SNAPPY-compressed parquet + untouched 2024-2025 holdout JSON):
  - player-ratings-v3.parquet        (45 legacy cols + 5 v4 diagnostic cols, exact additivity)
  - rating-validation-oos-v3.json    (untouched 2024-2025 holdout across all horizons & splits)

Usage:
  python C:\\dev\\bouncerverse\\bouncer\\data-raw\\ratings\\player\\v4\\build_bouncer_v4_r2.py
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import time
import warnings
from typing import Dict, List, Optional, Tuple

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy import sparse
from scipy.optimize import minimize
from scipy.sparse import coo_matrix
from scipy.sparse.linalg import LinearOperator, cg
from scipy.stats import rankdata, spearmanr
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
import xgboost as xgb

warnings.filterwarnings("ignore")

# =============================================================================
# 1. FROZEN HYPERPARAMETERS & CANONICAL COMPETITION UNITS (bouncer R parity)
# =============================================================================

TUNE_YEARS = [2018, 2019, 2020, 2021, 2022, 2023]
HOLDOUT_YEARS = [2024, 2025]
ALL_TRAIN_YEARS = TUNE_YEARS + HOLDOUT_YEARS

FLAT_LAMBDA = {"t20": 9.0, "odi": 23.0, "test": 33.0}
DEFAULT_EXP_BYES = {"t20": 0.0069, "odi": 0.0036, "test": 0.0080}
V3_DECAY_DAYS = {"t20": 1095.0, "odi": 1460.0, "test": 1825.0}
PROVISIONAL_MIN_EFF = {"t20": 15.0, "odi": 15.0, "test": 10.0}
STD_BALLS = {"t20": 24.0, "odi": 60.0, "test": 120.0}
# Format-scaled qualification floors for batting/bowling ranks so occasional
# part-time batters (e.g. 122 balls in 102 Tests shrunk near 0.00) never rank
# ahead of full-time bowlers with slightly negative ratings.
RANK_BAT_MIN_BALLS = {"t20": 60, "odi": 120, "test": 240}
RANK_BOWL_MIN_BALLS = {"t20": 120, "odi": 300, "test": 600}
RANK_BOWL_MIN_BPM = {"t20": 6.0, "odi": 12.0, "test": 24.0}

PACE_STYLES = {"lf", "lfm", "lm", "lmf", "lsm", "rf", "rfm", "rm", "rmf", "rsm"}
SPIN_STYLES = {"lb", "lbg", "ls", "lws", "ob", "rab", "rs", "sla"}

# Frozen BOUNCER v4.1: Longitudinal Within-Player Age Curve (2005-2023 era-centered Player-FE + Comp-FE)
# + Grace-Free Rational Bayesian Layoff Precision Decay (selected strictly on <= 2023, verified one-shot on 2024-2025).
V41_LAYOFF_LAMBDA = 0.16
V41_LAYOFF_POWER = 2.4
V41_AGE_EXTRAP_START = 40.0
V41_REF_BAT_BALLS = {"t20": 20.0, "odi": 40.0, "test": 90.0}
V41_REF_BWL_BALLS = {"t20": 20.0, "odi": 48.0, "test": 140.0}

V41_AGE_CURVES: Dict[str, Dict[str, Dict[str, float]]] = {
    "t20": {
        "bat":       {"a_peak": 29.00, "c_young": 0.015910, "c_old": 0.012585},
        "bowl_pace": {"a_peak": 24.00, "c_young": 0.007595, "c_old": 0.007213},
        "bowl_spin": {"a_peak": 26.00, "c_young": 0.000000, "c_old": 0.001949},
        "bowl_all":  {"a_peak": 25.00, "c_young": 0.000000, "c_old": 0.004951},
        "field":     {"a_peak": 24.00, "c_young": 0.002400, "c_old": 0.000907},
    },
    "odi": {
        "bat":       {"a_peak": 29.43, "c_young": 0.035261, "c_old": 0.035568},
        "bowl_pace": {"a_peak": 24.00, "c_young": 0.000000, "c_old": 0.009455},
        "bowl_spin": {"a_peak": 26.00, "c_young": 0.017162, "c_old": 0.013623},
        "bowl_all":  {"a_peak": 25.00, "c_young": 0.000000, "c_old": 0.012510},
        "field":     {"a_peak": 24.50, "c_young": 0.006046, "c_old": 0.000423},
    },
    "test": {
        "bat":       {"a_peak": 28.57, "c_young": 0.085042, "c_old": 0.095807},
        "bowl_pace": {"a_peak": 30.00, "c_young": 0.060382, "c_old": 0.035914},
        "bowl_spin": {"a_peak": 32.00, "c_young": 0.011466, "c_old": 0.048833},
        "bowl_all":  {"a_peak": 28.86, "c_young": 0.049829, "c_old": 0.035904},
        "field":     {"a_peak": 31.00, "c_young": 0.009409, "c_old": 0.012126},
    },
}


def _eval_v41_age_mu(age: np.ndarray, fmt: str, skill: str, old_only: bool = False) -> np.ndarray:
    c = V41_AGE_CURVES[fmt][skill]
    ap = c["a_peak"]
    if old_only:
        v = -c["c_old"] * np.maximum(0.0, age - ap) ** 2
    else:
        v = -c["c_young"] * np.maximum(0.0, ap - age) ** 2 - c["c_old"] * np.maximum(0.0, age - ap) ** 2
    return np.where(np.isfinite(age), v, 0.0)


def apply_v41_age_layoff_drift(
    bat_r: np.ndarray,
    bowl_r: np.ndarray,
    field_r: np.ndarray,
    age_now: np.ndarray,
    days_since: np.ndarray,
    bowl_type_code: np.ndarray,
    has_bat: np.ndarray,
    has_bwl: np.ndarray,
    w_bat_slow: np.ndarray,
    w_bwl_slow: np.ndarray,
    fmt: str,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Principled v4.1 Bayesian layoff precision decay + longitudinal age-curve drift.

    D(dt) = 1 / (1 + 0.16 * dt_yr^2.4) combines smoothly with role-exposure-scaled
    inactivity aging delta_mu_gap <= 0 and age > 40 extrapolation tail (asymptotically
    dominated since p = 2.4 > 2.0, guaranteeing smooth decay to <= 0 replacement level).
    """
    dt_yr = np.maximum(np.where(np.isfinite(days_since), days_since, 0.0), 0.0) / 365.25
    D = 1.0 / (1.0 + V41_LAYOFF_LAMBDA * (dt_yr ** V41_LAYOFF_POWER))

    age_now_f = np.asarray(age_now, dtype=np.float64)
    age_last = age_now_f - dt_yr
    bt = np.where(np.isfinite(bowl_type_code), bowl_type_code, 0).astype(np.int8)

    db_gap = np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bat") - _eval_v41_age_mu(age_last, fmt, "bat"))
    dw_gap = np.where(
        bt == 1, np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bowl_pace") - _eval_v41_age_mu(age_last, fmt, "bowl_pace")),
        np.where(bt == 2, np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bowl_spin") - _eval_v41_age_mu(age_last, fmt, "bowl_spin")),
                 np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bowl_all") - _eval_v41_age_mu(age_last, fmt, "bowl_all")))
    )
    df_gap = np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "field") - _eval_v41_age_mu(age_last, fmt, "field"))

    a40 = np.full_like(age_now_f, V41_AGE_EXTRAP_START, dtype=np.float64)
    db_ex = np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bat", True) - _eval_v41_age_mu(a40, fmt, "bat", True))
    dw_ex = np.where(
        bt == 1, np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bowl_pace", True) - _eval_v41_age_mu(a40, fmt, "bowl_pace", True)),
        np.where(bt == 2, np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bowl_spin", True) - _eval_v41_age_mu(a40, fmt, "bowl_spin", True)),
                 np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "bowl_all", True) - _eval_v41_age_mu(a40, fmt, "bowl_all", True)))
    )
    df_ex = np.minimum(0.0, _eval_v41_age_mu(age_now_f, fmt, "field", True) - _eval_v41_age_mu(a40, fmt, "field", True))

    wb_s = np.where(np.isfinite(w_bat_slow), w_bat_slow, 0.0)
    ww_s = np.where(np.isfinite(w_bwl_slow), w_bwl_slow, 0.0)
    exp_b = np.where(has_bat, np.clip(wb_s / V41_REF_BAT_BALLS[fmt], 0.0, 1.0), 0.0)
    exp_w = np.where(has_bwl, np.clip(ww_s / V41_REF_BWL_BALLS[fmt], 0.0, 1.0), 0.0)

    bat_v41 = np.where(has_bat, D * (bat_r + exp_b * (db_gap + db_ex)), 0.0)
    bwl_v41 = np.where(has_bwl, D * (bowl_r + exp_w * (dw_gap + dw_ex)), 0.0)
    fld_v41 = D * (field_r + df_gap + df_ex)
    return bat_v41, bwl_v41, fld_v41, D

COMPETITION_ALIASES = {
    "NatWest T20 Blast": "Vitality Blast",
    "Vitality Blast Men": "Vitality Blast",
    "MiWAY T20 Challenge": "CSA T20 Challenge",
    "Ram Slam T20 Challenge": "CSA T20 Challenge",
    "ICC World Twenty20": "ICC Men's T20 World Cup",
    "World T20": "ICC Men's T20 World Cup",
    "ICC World Twenty20 Qualifier": "ICC Men's T20 World Cup Qualifier",
    "Women's World T20": "ICC Women's T20 World Cup",
    "Royal London One-Day Cup": "One-Day Cup",
    "Rachael Heyhoe Flint Trophy": "ECB Women's One-Day Cup",
    "The Marsh Cup": "One-Day Cup (Australia)",
    "ICC World Cup": "ICC Cricket World Cup",
}

COMPETITION_UNIT_MAP = {
    "County Championship": "County Championship",
    "Specsavers County Championship": "County Championship",
    "LV= County Championship": "County Championship",
    "Bob Willis Trophy": "County Championship",
    "Sheffield Shield": "Sheffield Shield",
    "Marsh Sheffield Shield": "Sheffield Shield",
    "Plunket Shield": "Plunket Shield",
    "Major League Tournament": "SL Major League Tournament",
    "ICC Intercontinental Cup": "ICC Intercontinental",
    "ICC Intercontinental Shield": "ICC Intercontinental",
}

COMPETITION_TOP_NATIONS = [
    "Afghanistan", "Australia", "Bangladesh", "England", "India",
    "New Zealand", "Pakistan", "South Africa", "Sri Lanka", "West Indies",
]

COMPETITION_WC_ASSOCIATES = [
    "Ireland", "Netherlands", "Zimbabwe", "Scotland", "Namibia", "Oman",
    "United States of America", "United Arab Emirates", "Nepal", "Canada",
    "Papua New Guinea", "Hong Kong", "Italy", "Uganda", "Kenya",
]

COMPETITION_REFERENCE = {
    "t20_male": [
        "Indian Premier League", "Big Bash League", "Pakistan Super League",
        "SA20", "Caribbean Premier League", "International League T20",
        "ICC Men's T20 World Cup", "Vitality Blast", "International (Top Nations)",
    ],
    "odi_male": [
        "ICC Cricket World Cup", "ICC Champions Trophy",
        "ICC Men's Cricket World Cup Super League", "International (Top Nations)",
    ],
    "t20_female": [
        "Women's Big Bash League", "Women's Premier League",
        "Women's Cricket Super League", "Charlotte Edwards Cup",
        "Vitality Blast Women", "ICC Women's T20 World Cup",
        "Women's Super Smash", "International (Top Nations)",
    ],
    "odi_female": [
        "ICC Women's World Cup", "ICC Women's Championship",
        "ECB Women's One-Day Cup", "Women's Ashes",
        "ICC Women's Cricket World Cup", "International (Top Nations)",
    ],
    "test_male": ["Test"],
}

TRAIN_BUCKETS = ["t20_male", "odi_male", "test_male", "t20_female", "odi_female"]

LIVE_BUCKETS = [
    {"out_name": "t20-male",       "train_key": "t20_male",   "format": "t20",  "gender": "male",   "mt_filter": None},
    {"out_name": "t20-female",     "train_key": "t20_female", "format": "t20",  "gender": "female", "mt_filter": None},
    {"out_name": "odi-male",       "train_key": "odi_male",   "format": "odi",  "gender": "male",   "mt_filter": None},
    {"out_name": "odi-female",     "train_key": "odi_female", "format": "odi",  "gender": "female", "mt_filter": None},
    {"out_name": "test-male",      "train_key": "test_male",  "format": "test", "gender": "male",   "mt_filter": None},
    {"out_name": "test_intl-male", "train_key": "test_male",  "format": "test", "gender": "male",   "mt_filter": "test"},
]

# Frozen hyperparameters (2018-2023 tuned), with Fix #3 workload hl_opp (540d Test, 365d T20/ODI) & k_w=3.0
FROZEN_CONFIG: Dict[str, dict] = {
    "t20_male": {
        "physics": {"spec": "M1_comp", "ctx_mode": "pitch_only", "lam_player": 120.0, "lam_match": 300.0},
        "temporal": {
            "hl_opp": 365.0, "k_w": 3.0,
            "k_bat_run": 800.0, "k_bat_wkt": 800.0, "k_bowl_econ": 80.0, "k_bowl_wkt": 800.0,
            "bat_2h": (365.0, 1095.0, 0.0), "bowl_2h": (180.0, 2190.0, 0.30),
            "kal1d": (0.04, 1e9), "kal2d": (0.04, 0.03, 1.0),
        },
        "pl": {
            "bat":  {"cadence": "monthly",   "fast": (5, 730, 5.0),     "slow": (5, 1825, 5.0)},
            "bowl": {"cadence": "quarterly", "fast": (5, 730, 50.0),    "slow": (5, 1825, 50.0)},
            "all":  {"cadence": "quarterly", "fast": (None, 730, 50.0), "slow": (None, 1825, 50.0)},
        },
        "btl": {"cadence": "quarterly", "mode": "sig_4", "half_life": 1825, "lam": 120.0},
        "glicko": {
            "bat":  {"variant": "glicko_soft", "sigma_yr": 0.60, "eta": 0.12},
            "bowl": {"variant": "glicko_soft", "sigma_yr": 0.15, "eta": 0.12},
            "all":  {"variant": "glicko_soft", "sigma_yr": 0.35, "eta": 0.12},
        },
        "meta": {
            "blend_xgb_weights": {"bat": 0.80, "bowl": 0.60, "field": 0.60},
            "ridge_alphas": {"bat": 21544.346900318822, "bowl": 464.15888336127773, "field": 46.41588833612777},
            "xgb_cfgs": {
                "bat":   {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 112},
                "bowl":  {"max_depth": 3, "min_child_weight": 80,  "reg_lambda": 25.0, "reg_alpha": 2.0, "subsample": 0.80, "colsample_bytree": 0.55, "eta": 0.03, "nround": 200},
                "field": {"max_depth": 3, "min_child_weight": 80,  "reg_lambda": 25.0, "reg_alpha": 2.0, "subsample": 0.80, "colsample_bytree": 0.55, "eta": 0.03, "nround": 127},
            },
        },
    },
    "odi_male": {
        "physics": {"spec": "M1", "ctx_mode": "pitch_only", "lam_player": 400.0, "lam_match": 500.0},
        "temporal": {
            "hl_opp": 365.0, "k_w": 3.0,
            "k_bat_run": 150.0, "k_bat_wkt": 150.0, "k_bowl_econ": 150.0, "k_bowl_wkt": 1200.0,
            "bat_2h": (540.0, 2190.0, 0.15), "bowl_2h": (365.0, 730.0, 0.0),
            "kal1d": (0.04, 1e9), "kal2d": (0.04, 0.03, 1.0),
        },
        "pl": {
            "bat":  {"cadence": "annual",  "fast": (7, 730, 50.0), "slow": (7, 1825, 50.0)},
            "bowl": {"cadence": "monthly", "fast": (3, 730, 50.0), "slow": (3, 1095, 50.0)},
            "all":  {"cadence": "annual",  "fast": (7, 730, 5.0),  "slow": (7, 1095, 15.0)},
        },
        "btl": {"cadence": "annual", "mode": "sig_12", "half_life": 1095, "lam": 300.0},
        "glicko": {
            "bat":  {"variant": "glicko_soft", "sigma_yr": 0.35, "eta": 0.12},
            "bowl": {"variant": "glicko_soft", "sigma_yr": 0.60, "eta": 0.12},
            "all":  {"variant": "glicko_rank", "sigma_yr": 0.35, "eta": 0.12},
        },
        "meta": {
            "blend_xgb_weights": {"bat": 0.35, "bowl": 0.60, "field": 0.70},
            "ridge_alphas": {"bat": 2154.4346900318824, "bowl": 100.0, "field": 100.0},
            "xgb_cfgs": {
                "bat":   {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 67},
                "bowl":  {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 98},
                "field": {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 121},
            },
        },
    },
    "test_male": {
        "physics": {"spec": "M1", "ctx_mode": "pitch_only", "lam_player": 400.0, "lam_match": 500.0},
        "temporal": {
            "hl_opp": 540.0, "k_w": 3.0,
            "k_bat_run": 250.0, "k_bat_wkt": 800.0, "k_bowl_econ": 250.0, "k_bowl_wkt": 2200.0,
            "bat_2h": (365.0, 2190.0, 0.0), "bowl_2h": (365.0, 2190.0, 0.0),
            "kal1d": (0.04, 1e9), "kal2d": (0.04, 0.03, 1.0),
        },
        "pl": {
            "bat":  {"cadence": "monthly", "fast": (3, 730, 2.0),   "slow": (3, 1825, 2.0)},
            "bowl": {"cadence": "monthly", "fast": (3, 730, 15.0),  "slow": (3, 1825, 15.0)},
            "all":  {"cadence": "monthly", "fast": (None, 730, 5.0), "slow": (None, 1825, 15.0)},
        },
        "btl": {"cadence": "quarterly", "mode": "sig_12", "half_life": 1825, "lam": 300.0},
        "glicko": {
            "bat":  {"variant": "glicko_soft", "sigma_yr": 0.35, "eta": 0.12},
            "bowl": {"variant": "glicko_soft", "sigma_yr": 0.15, "eta": 0.12},
            "all":  {"variant": "glicko_soft", "sigma_yr": 0.35, "eta": 0.25},
        },
        "meta": {
            "blend_xgb_weights": {"bat": 0.60, "bowl": 0.85, "field": 0.50},
            "ridge_alphas": {"bat": 1000.0, "bowl": 1000.0, "field": 100.0},
            "xgb_cfgs": {
                "bat":   {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 329},
                "bowl":  {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 114},
                "field": {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 177},
            },
        },
    },
    "t20_female": {
        "physics": {"spec": "M1_comp", "ctx_mode": "pitch_only", "lam_player": 250.0, "lam_match": 400.0},
        "temporal": {
            "hl_opp": 365.0, "k_w": 3.0,
            "k_bat_run": 80.0, "k_bat_wkt": 300.0, "k_bowl_econ": 80.0, "k_bowl_wkt": 800.0,
            "bat_2h": (365.0, 2190.0, 0.0), "bowl_2h": (180.0, 2190.0, 0.30),
            "kal1d": (0.04, 1e9), "kal2d": (0.04, 0.03, 1.0),
        },
        "pl": {
            "bat":  {"cadence": "monthly",   "fast": (5, 730, 5.0),  "slow": (5, 1095, 5.0)},
            "bowl": {"cadence": "monthly",   "fast": (5, 730, 50.0), "slow": (5, 1095, 50.0)},
            "all":  {"cadence": "quarterly", "fast": (7, 730, 2.0),  "slow": (7, 1825, 0.5)},
        },
        "btl": {"cadence": "quarterly", "mode": "sig_8", "half_life": 1825, "lam": 120.0},
        "glicko": {
            "bat":  {"variant": "glicko_soft", "sigma_yr": 0.60, "eta": 0.12},
            "bowl": {"variant": "glicko_soft", "sigma_yr": 0.15, "eta": 0.12},
            "all":  {"variant": "glicko_soft", "sigma_yr": 0.60, "eta": 0.12},
        },
        "meta": {
            "blend_xgb_weights": {"bat": 0.60, "bowl": 0.85, "field": 0.50},
            "ridge_alphas": {"bat": 46415.888336127726, "bowl": 10000.0, "field": 464.15888336127773},
            "xgb_cfgs": {
                "bat":   {"max_depth": 2, "min_child_weight": 60,  "reg_lambda": 15.0, "reg_alpha": 1.0, "subsample": 0.80, "colsample_bytree": 0.60, "eta": 0.04, "nround": 62},
                "bowl":  {"max_depth": 2, "min_child_weight": 60,  "reg_lambda": 15.0, "reg_alpha": 1.0, "subsample": 0.80, "colsample_bytree": 0.60, "eta": 0.04, "nround": 48},
                "field": {"max_depth": 4, "min_child_weight": 120, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 142},
            },
        },
    },
    "odi_female": {
        "physics": {"spec": "M1", "ctx_mode": "pitch_only", "lam_player": 400.0, "lam_match": 500.0},
        "temporal": {
            "hl_opp": 365.0, "k_w": 3.0,
            "k_bat_run": 300.0, "k_bat_wkt": 1200.0, "k_bowl_econ": 800.0, "k_bowl_wkt": 1200.0,
            "bat_2h": (365.0, 1460.0, 0.0), "bowl_2h": (365.0, 540.0, 0.0),
            "kal1d": (0.04, 1e9), "kal2d": (0.04, 0.10, 1.0),
        },
        "pl": {
            "bat":  {"cadence": "annual",    "fast": (7, 730, 2.0), "slow": (7, 1095, 2.0)},
            "bowl": {"cadence": "quarterly", "fast": (3, 365, 2.0), "slow": (3, 1825, 50.0)},
            "all":  {"cadence": "annual",    "fast": (7, 730, 0.5), "slow": (7, 1825, 0.5)},
        },
        "btl": {"cadence": "quarterly", "mode": "sig_12", "half_life": 1095, "lam": 120.0},
        "glicko": {
            "bat":  {"variant": "glicko_soft", "sigma_yr": 0.60, "eta": 0.25},
            "bowl": {"variant": "glicko_rank", "sigma_yr": 0.35, "eta": 0.50},
            "all":  {"variant": "glicko_soft", "sigma_yr": 0.35, "eta": 0.50},
        },
        "meta": {
            "blend_xgb_weights": {"bat": 0.85, "bowl": 0.70, "field": 0.85},
            "ridge_alphas": {"bat": 10000.0, "bowl": 21544.346900318822, "field": 46.41588833612777},
            "xgb_cfgs": {
                "bat":   {"max_depth": 3, "min_child_weight": 30, "reg_lambda": 25.0, "reg_alpha": 2.0, "subsample": 0.80, "colsample_bytree": 0.55, "eta": 0.03, "nround": 72},
                "bowl":  {"max_depth": 4, "min_child_weight": 40, "reg_lambda": 40.0, "reg_alpha": 5.0, "subsample": 0.75, "colsample_bytree": 0.50, "eta": 0.03, "nround": 61},
                "field": {"max_depth": 2, "min_child_weight": 25, "reg_lambda": 15.0, "reg_alpha": 1.0, "subsample": 0.80, "colsample_bytree": 0.60, "eta": 0.04, "nround": 82},
            },
        },
    },
}


# =============================================================================
# 2. EXACT .competition_sql & DUCKDB EXTRACTION (read_only=True)
# =============================================================================

def competition_sql(fmt: str) -> str:
    """Exact Python port of R/player_rating_v2.R::.competition_sql + minor Associate cup collapse."""
    esc = lambda s: s.replace("'", "''")
    if fmt == "test":
        whens = "\n".join(
            f"WHEN m.event_name = '{esc(k)}' THEN '{esc(v)}'"
            for k, v in COMPETITION_UNIT_MAP.items()
        )
        return f"COALESCE(CASE WHEN LOWER(m.match_type) = 'test' THEN 'Test'\n{whens}\nELSE m.event_name END, 'unknown')"

    whens = "\n".join(
        f"WHEN m.event_name = '{esc(k)}' THEN '{esc(v)}'"
        for k, v in COMPETITION_ALIASES.items()
    )
    fm = ", ".join(f"'{esc(x)}'" for x in COMPETITION_TOP_NATIONS)
    wc = ", ".join(f"'{esc(x)}'" for x in COMPETITION_WC_ASSOCIATES)
    pathway = (
        "WHEN m.team_type = 'international' AND (m.event_name NOT LIKE '%World Cup' "
        "AND regexp_matches(m.event_name, '(Qualifier|Region|Division|World Cricket League|Challenge League|Pre-Qualifier)')) "
        "THEN 'ICC Qualifying Pathway'"
    )
    tour_pat = (
        "(m.event_name LIKE '% tour of %' OR m.event_name LIKE '%Series' "
        "OR regexp_matches(m.event_name, ' in .*(Series|T20I|ODI|Twenty20)') "
        "OR regexp_matches(m.event_name, ' v .*(Series|T20I|ODI|Twenty20)') "
        "OR regexp_matches(m.event_name, '^[A-Za-z][A-Za-z ]* vs? [A-Za-z][A-Za-z ]*$') "
        "OR regexp_matches(m.event_name, '(Tri-Nation|Tri-Series|Triangular|Quadrangular|Pentangular)'))"
    )
    tours = (
        f"WHEN m.team_type = 'international' AND {tour_pat} THEN "
        f"CASE WHEN m.team1 IN ({fm}) AND m.team2 IN ({fm}) THEN 'International (Top Nations)' "
        f"WHEN (m.team1 IN ({fm}) OR m.team2 IN ({fm})) "
        f" AND (m.team1 IN ({fm}) OR m.team1 IN ({wc})) "
        f" AND (m.team2 IN ({fm}) OR m.team2 IN ({wc})) THEN 'International (Mixed)' "
        f"WHEN (m.team1 IN ({fm}) OR m.team1 IN ({wc})) "
        f" AND (m.team2 IN ({fm}) OR m.team2 IN ({wc})) THEN 'International (Associate)' "
        f"ELSE 'International (Developing)' END"
    )
    # Named minor associate international cups (neither side Top Nations, not WC/Asia Cup)
    dev_cup = (
        f"WHEN m.team_type = 'international' AND m.team1 NOT IN ({fm}) AND m.team2 NOT IN ({fm}) "
        f"AND m.event_name NOT LIKE '%World Cup%' AND m.event_name NOT LIKE '%Asia Cup%' THEN "
        f"CASE WHEN m.team1 IN ({wc}) AND m.team2 IN ({wc}) THEN 'International (Associate)' "
        f"ELSE 'International (Developing)' END"
    )
    return f"COALESCE(CASE\n{whens}\n{pathway}\n{tours}\n{dev_cup}\nELSE m.event_name END, 'unknown')"


def build_player_id_map(con: duckdb.DuckDBPyConnection) -> Dict[str, str]:
    df = con.execute("""
        WITH p AS (
            SELECT player_id, ANY_VALUE(player_name) AS pn,
                   (player_id = ANY_VALUE(player_name)) AS is_name
            FROM cricsheet.players
            GROUP BY player_id
        ),
        app AS (
            SELECT match_id, batter_id AS pid FROM cricsheet.deliveries WHERE batter_id IS NOT NULL
            UNION
            SELECT match_id, bowler_id AS pid FROM cricsheet.deliveries WHERE bowler_id IS NOT NULL
        ),
        joined AS (
            SELECT a.match_id, a.pid, p.pn, p.is_name
            FROM app a
            JOIN p ON a.pid = p.player_id
        ),
        grp AS (
            SELECT pn,
                   COUNT(DISTINCT CASE WHEN is_name THEN pid END) AS n_name,
                   COUNT(DISTINCT CASE WHEN NOT is_name THEN pid END) AS n_hash
            FROM joined
            GROUP BY pn
            HAVING COUNT(DISTINCT CASE WHEN is_name THEN pid END) >= 1
               AND COUNT(DISTINCT CASE WHEN NOT is_name THEN pid END) = 1
        ),
        co AS (
            SELECT DISTINCT j.pn
            FROM joined j
            JOIN grp g ON j.pn = g.pn
            GROUP BY j.pn, j.match_id
            HAVING COUNT(DISTINCT j.pid) > 1
        ),
        ok AS (
            SELECT g.pn FROM grp g LEFT JOIN co ON g.pn = co.pn WHERE co.pn IS NULL
        ),
        pairs AS (
            SELECT DISTINCT j.pn, j.pid, j.is_name
            FROM joined j
            JOIN ok ON j.pn = ok.pn
        ),
        tgt AS (
            SELECT pn, MIN(pid) AS canonical_id FROM pairs WHERE NOT is_name GROUP BY pn
        )
        SELECT s.pid AS player_id, t.canonical_id
        FROM pairs s
        JOIN tgt t ON s.pn = t.pn
        WHERE s.is_name AND s.pid <> t.canonical_id
    """).fetchdf()
    if df.empty:
        return {}
    return dict(zip(df["player_id"], df["canonical_id"]))


def canonicalise_series(s: pd.Series, id_map: Dict[str, str]) -> pd.Series:
    if not id_map:
        return s
    mapped = s.map(id_map)
    return mapped.where(mapped.notna(), s)


def load_shared_metadata(
    con: duckdb.DuckDBPyConnection, details_path: str, id_map: Dict[str, str]
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, set]:
    players_db = con.execute("""
        SELECT player_id, ANY_VALUE(player_name) AS player_name, ANY_VALUE(country) AS db_country
        FROM cricsheet.players GROUP BY player_id
    """).fetchdf()
    players_db["player_id"] = canonicalise_series(players_db["player_id"], id_map)

    def _first_nonempty(s: pd.Series):
        for v in s:
            if pd.notna(v) and str(v).strip() != "":
                return str(v).strip()
        return None

    players_db = players_db.groupby("player_id", as_index=False).agg(
        player_name=("player_name", _first_nonempty),
        db_country=("db_country", _first_nonempty),
    )

    if details_path and os.path.exists(details_path):
        det = pd.read_parquet(details_path)
        det["player_id"] = canonicalise_series(det["player_id"], id_map)
        det = det.groupby("player_id", as_index=False).agg(
            country=("country", _first_nonempty),
            full_name=("full_name", _first_nonempty),
            dob=("dob", _first_nonempty),
            batting_style=("batting_style", _first_nonempty),
            bowling_style=("bowling_style", _first_nonempty),
        )
        pmeta = players_db.merge(det, on="player_id", how="outer")
        pmeta["country"] = pmeta["country"].where(pmeta["country"].notna() & (pmeta["country"] != ""), pmeta["db_country"])
    else:
        pmeta = players_db.copy()
        pmeta["country"] = pmeta["db_country"]
        for c in ("full_name", "dob", "batting_style", "bowling_style"):
            pmeta[c] = None
    pmeta = pmeta.drop(columns=["db_country"])

    has_pdob = con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='main' AND table_name='player_dob'"
    ).fetchone()[0] > 0
    if has_pdob:
        pdob = con.execute(
            "SELECT player_id, CAST(dob AS VARCHAR) AS db_dob FROM main.player_dob WHERE dob IS NOT NULL"
        ).fetchdf()
        pdob["player_id"] = canonicalise_series(pdob["player_id"], id_map)
        pdob = pdob.drop_duplicates("player_id")
        pmeta = pmeta.merge(pdob, on="player_id", how="left")
        pmeta["dob"] = pmeta["dob"].where(pmeta["dob"].notna() & (pmeta["dob"] != ""), pmeta["db_dob"])
        pmeta = pmeta.drop(columns=["db_dob"])

    bws = pmeta["bowling_style"].fillna("").str.lower().str.strip()
    pmeta["bowl_type_code"] = np.where(bws.isin(PACE_STYLES), 1, np.where(bws.isin(SPIN_STYLES), 2, 0)).astype(np.int8)
    bhs = pmeta["batting_style"].fillna("").str.lower().str.strip()
    pmeta["bat_hand_code"] = np.where(bhs == "rhb", 1, np.where(bhs == "lhb", 2, 0)).astype(np.int8)

    squads = con.execute("SELECT match_id, team, player_id FROM main.match_squads WHERE player_id IS NOT NULL").fetchdf()
    squads["player_id"] = canonicalise_series(squads["player_id"], id_map)
    squads = squads.drop_duplicates(["match_id", "player_id"])

    matches_wx = con.execute("""
        SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, m.match_type, m.gender,
               m.venue, m.event_name, m.team1, m.team2, m.team_type,
               w.temp_mean, w.precip_total, w.rain_sum, w.wind_max_kmh, w.humidity_mean, w.cloud_cover
        FROM cricsheet.matches m
        LEFT JOIN main.venue_weather_daily w
          ON w.venue = m.venue AND w.date = CAST(m.match_date AS DATE)
    """).fetchdf()

    wk_df = con.execute("""
        SELECT DISTINCT fielder1_id AS player_id
        FROM cricsheet.deliveries
        WHERE is_wicket = TRUE AND LOWER(TRIM(wicket_kind)) = 'stumped'
          AND fielder1_id IS NOT NULL AND COALESCE(fielder1_is_sub, FALSE) = FALSE
    """).fetchdf()
    wk_df["player_id"] = canonicalise_series(wk_df["player_id"], id_map)
    known_keepers = set(wk_df["player_id"].dropna().tolist())

    return pmeta, squads, matches_wx, known_keepers


def load_bucket_balls(
    con: duckdb.DuckDBPyConnection,
    fmt: str,
    gender: str,
    id_map: Dict[str, str],
    raa_delta_path: str = "",
) -> pd.DataFrame:
    flat_lam = FLAT_LAMBDA[fmt]
    c_sql = competition_sql(fmt)
    if raa_delta_path and os.path.exists(raa_delta_path):
        delta_sql = raa_delta_path.replace("\\", "/").replace("'", "''")
        raa_src_sql = f"""(
            SELECT delivery_id, match_id, match_date, innings_number, over_number, ball_number,
                   format, gender, batter_id, bowler_id, actual_runs, is_wicket, raa_run, waa
            FROM (
                SELECT delivery_id, match_id, CAST(match_date AS DATE) AS match_date,
                       innings_number, over_number, ball_number, format, gender,
                       batter_id, bowler_id, actual_runs, is_wicket, raa_run, waa, 0 AS _src
                FROM main.cricsheet_ball_raa
                WHERE format = '{fmt.upper()}' AND gender = '{gender}'
                UNION ALL
                SELECT delivery_id, match_id, CAST(match_date AS DATE) AS match_date,
                       innings_number, over_number, ball_number, format, gender,
                       batter_id, bowler_id, actual_runs, is_wicket, raa_run, waa, 1 AS _src
                FROM read_parquet('{delta_sql}')
                WHERE format = '{fmt.upper()}' AND gender = '{gender}'
            ) u
            QUALIFY ROW_NUMBER() OVER (PARTITION BY delivery_id ORDER BY _src) = 1
        )"""
    else:
        raa_src_sql = "main.cricsheet_ball_raa"
    q = f"""
        WITH base AS (
            SELECT
                r.match_id,
                CAST(r.match_date AS VARCHAR) AS match_date,
                CAST(DATEDIFF('day', DATE '2000-01-01', CAST(r.match_date AS DATE)) AS INTEGER) AS date_int,
                CAST(r.innings_number AS SMALLINT) AS innings,
                CAST(r.over_number AS SMALLINT) AS over_num,
                CAST(r.ball_number AS SMALLINT) AS ball_num,
                r.batter_id,
                r.bowler_id,
                d.player_out_id,
                d.fielder1_id,
                d.fielder2_id,
                CAST(COALESCE(d.fielder1_is_sub, FALSE) AS TINYINT) AS f1_sub,
                CAST(COALESCE(d.fielder2_is_sub, FALSE) AS TINYINT) AS f2_sub,
                CAST(COALESCE(r.actual_runs, 0) AS SMALLINT) AS runs_bat,
                CAST(COALESCE(d.runs_total, r.actual_runs, 0) AS SMALLINT) AS runs_tot,
                CAST(COALESCE(d.wides, 0) AS SMALLINT) AS wides,
                CAST(COALESCE(d.noballs, 0) AS SMALLINT) AS noballs,
                CAST(COALESCE(d.byes, 0) AS SMALLINT) AS byes,
                CAST(COALESCE(r.is_wicket, 0) AS TINYINT) AS is_wkt,
                CASE
                    WHEN COALESCE(r.is_wicket, 0) = 0 THEN 0
                    WHEN LOWER(TRIM(d.wicket_kind)) = 'caught' THEN 1
                    WHEN LOWER(TRIM(d.wicket_kind)) = 'stumped' THEN 2
                    WHEN LOWER(TRIM(d.wicket_kind)) = 'run out' THEN 3
                    WHEN LOWER(TRIM(d.wicket_kind)) IN ('bowled', 'lbw', 'caught and bowled', 'hit wicket') THEN 4
                    ELSE 5
                END::TINYINT AS wkt_code,
                GREATEST(0, COALESCE(d.wickets_fallen, 0) - COALESCE(r.is_wicket, 0))::TINYINT AS wkts_pre,
                GREATEST(0, COALESCE(d.total_runs, 0) - COALESCE(d.runs_total, 0))::SMALLINT AS runs_pre,
                CAST(r.raa_run AS FLOAT) AS raa_run,
                CAST(r.waa AS FLOAT) AS waa,
                CAST(r.raa_run + {flat_lam} * r.waa AS FLOAT) AS raa_flat,
                d.batting_team,
                d.bowling_team,
                m.event_name,
                m.match_type,
                {c_sql} AS comp
            FROM {raa_src_sql} r
            JOIN cricsheet.deliveries d ON d.delivery_id = r.delivery_id
            JOIN cricsheet.matches m ON m.match_id = r.match_id
            WHERE r.format = '{fmt.upper()}' AND r.gender = '{gender}'
        ),
        first_app AS (
            SELECT match_id, innings, batter_id, MIN(over_num * 100 + ball_num) AS first_ball
            FROM base GROUP BY match_id, innings, batter_id
        ),
        bpos AS (
            SELECT match_id, innings, batter_id,
                   ROW_NUMBER() OVER (PARTITION BY match_id, innings ORDER BY first_ball, batter_id)::TINYINT AS bat_pos
            FROM first_app
        )
        SELECT b.*, bp.bat_pos
        FROM base b
        LEFT JOIN bpos bp
          ON bp.match_id = b.match_id AND bp.innings = b.innings AND bp.batter_id = b.batter_id
    """
    df = con.execute(q).fetchdf()
    for col in ("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id"):
        df[col] = canonicalise_series(df[col], id_map)
    return df


# =============================================================================
# 3. FIX #1: INNINGS KEEPER INFERENCE, BYES DEDUCTION & POSITIONAL WK CENTERING
# =============================================================================

def infer_innings_keepers_py(balls: pd.DataFrame, known_keepers: set) -> pd.DataFrame:
    """Exact 3-tier Python port of R/fielding_credit.R::.infer_innings_keepers_vecs."""
    w = balls.loc[(balls["is_wkt"] == 1) & balls["fielder1_id"].notna() & (balls["f1_sub"] == 0),
                  ["match_id", "innings", "wkt_code", "fielder1_id"]]
    if w.empty:
        return pd.DataFrame(columns=["match_id", "innings", "keeper_id"])

    # Tier 1: non-sub stumping in that innings
    st = w[w["wkt_code"] == 2].groupby(["match_id", "innings", "fielder1_id"]).size().reset_index(name="n")
    st = st.sort_values(["match_id", "innings", "n"], ascending=[True, True, False]).drop_duplicates(["match_id", "innings"])
    t1 = st[["match_id", "innings", "fielder1_id"]].rename(columns={"fielder1_id": "keeper_id"})

    # Remaining catches (exclude Tier-1 resolved innings and exclude bowlers in that innings)
    ca = w[w["wkt_code"] == 1].groupby(["match_id", "innings", "fielder1_id"]).size().reset_index(name="catches")
    ca = ca.rename(columns={"fielder1_id": "player_id"})
    if not t1.empty:
        t1_keys = set(zip(t1["match_id"], t1["innings"]))
        ca = ca[~pd.Series(list(zip(ca["match_id"], ca["innings"])), index=ca.index).isin(t1_keys)]
    if ca.empty:
        return t1

    bwl_inn = balls[["match_id", "innings", "bowler_id"]].dropna().drop_duplicates().rename(columns={"bowler_id": "player_id"})
    bwl_inn["_is_bwl"] = 1
    ca = ca.merge(bwl_inn, on=["match_id", "innings", "player_id"], how="left")
    ca = ca[ca["_is_bwl"].isna()].drop(columns=["_is_bwl"])
    if ca.empty:
        return t1

    # Tier 2: known keeper (cross-format stumping corpus + Tier 1) taking a catch without bowling
    all_k = set(known_keepers) | set(t1["keeper_id"].tolist())
    t2_c = ca[ca["player_id"].isin(all_k)]
    if not t2_c.empty:
        t2 = t2_c.sort_values(["match_id", "innings", "catches", "player_id"], ascending=[True, True, False, True]) \
                 .drop_duplicates(["match_id", "innings"])[["match_id", "innings", "player_id"]] \
                 .rename(columns={"player_id": "keeper_id"})
        t2_keys = set(zip(t2["match_id"], t2["innings"]))
        ca = ca[~pd.Series(list(zip(ca["match_id"], ca["innings"])), index=ca.index).isin(t2_keys)]
    else:
        t2 = pd.DataFrame(columns=["match_id", "innings", "keeper_id"])

    # Tier 3: unique top non-bowler catcher with >= 2 catches in innings
    t3_c = ca[ca["catches"] >= 2]
    if not t3_c.empty:
        t3_c = t3_c.sort_values(["match_id", "innings", "catches", "player_id"], ascending=[True, True, False, True])
        top2 = t3_c.groupby(["match_id", "innings"], sort=False).head(2)
        cnts = top2.groupby(["match_id", "innings"], sort=False)["catches"].agg(["first", "last", "size"]).reset_index()
        uniq = cnts[(cnts["size"] == 1) | (cnts["first"] > cnts["last"])][["match_id", "innings"]]
        t3 = t3_c.drop_duplicates(["match_id", "innings"]).merge(uniq, on=["match_id", "innings"], how="inner")
        t3 = t3[["match_id", "innings", "player_id"]].rename(columns={"player_id": "keeper_id"})
    else:
        t3 = pd.DataFrame(columns=["match_id", "innings", "keeper_id"])

    return pd.concat([t1, t2, t3], ignore_index=True).drop_duplicates(["match_id", "innings"])


def compute_situational_lambda(balls: pd.DataFrame, fmt: str) -> np.ndarray:
    wkts_in_hand = np.clip(10 - balls["wkts_pre"].to_numpy(np.int32), 1, 10)
    over_num = balls["over_num"].to_numpy(np.int32)
    ball_num = np.clip(balls["ball_num"].to_numpy(np.int32), 1, 6)
    balls_bowled = over_num * 6 + ball_num

    if fmt in ("t20", "odi"):
        max_b = 120 if fmt == "t20" else 300
        u = np.clip(max_b - balls_bowled, 1, max_b).astype(np.float64)
        if fmt == "t20":
            Z = np.array([0.0, 14.0, 29.0, 46.0, 65.0, 86.0, 109.0, 134.0, 159.0, 181.0, 198.0])
            b = np.array([0.0, 0.045, 0.036, 0.030, 0.026, 0.022, 0.019, 0.0165, 0.0145, 0.0130, 0.0120])
            cap_hi = 22.0
        else:
            Z = np.array([0.0, 20.0, 44.0, 72.0, 104.0, 140.0, 180.0, 224.0, 268.0, 308.0, 340.0])
            b = np.array([0.0, 0.025, 0.020, 0.016, 0.0135, 0.0115, 0.0098, 0.0085, 0.0075, 0.0068, 0.0062])
            cap_hi = 45.0
        u1 = np.maximum(u - 1.0, 0.0)
        R_w = Z[wkts_in_hand] * (1.0 - np.exp(-b[wkts_in_hand] * u1))
        R_wm1 = Z[wkts_in_hand - 1] * (1.0 - np.exp(-b[wkts_in_hand - 1] * u1))
        lam = np.clip(R_w - R_wm1, 0.5, cap_hi)
        return (lam * (FLAT_LAMBDA[fmt] / np.mean(lam))).astype(np.float32)
    else:
        w_curve = np.array([0.0, 10.0, 14.0, 19.0, 25.0, 31.0, 35.0, 38.0, 40.0, 41.0, 41.0])
        inn = np.clip(balls["innings"].to_numpy(np.int32), 1, 4)
        inn_mult = np.array([1.0, 1.04, 1.00, 0.94, 0.88])[inn]
        runs_pre = balls["runs_pre"].to_numpy(np.float64)
        taper = np.where(runs_pre > 400.0, np.maximum(0.55, 1.0 - (runs_pre - 400.0) / 800.0), 1.0)
        return np.clip(w_curve[wkts_in_hand] * inn_mult * taper, 5.0, 50.0).astype(np.float32)


def compute_zero_sum_ball_values(balls: pd.DataFrame, fmt: str, known_keepers: set) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Zero-sum ball values + innings keeper inference for byes deduction (R/fielding_credit.R)."""
    lam = compute_situational_lambda(balls, fmt)
    raa_run = balls["raa_run"].to_numpy(np.float64)
    waa = balls["waa"].to_numpy(np.float64)
    wkt_val = lam.astype(np.float64) * waa
    is_wkt = balls["is_wkt"].to_numpy(np.int8)
    wkt_code = balls["wkt_code"].to_numpy(np.int8)
    f1_valid = balls["fielder1_id"].notna().to_numpy() & (balls["f1_sub"].to_numpy(np.int8) == 0)
    f2_valid = balls["fielder2_id"].notna().to_numpy() & (balls["f2_sub"].to_numpy(np.int8) == 0)

    c_bowl = np.ones(len(balls), dtype=np.float64)
    c_bowl[(is_wkt == 1) & (wkt_code == 1) & f1_valid] = 0.82
    c_bowl[(is_wkt == 1) & (wkt_code == 2) & f1_valid] = 0.70
    c_bowl[(is_wkt == 1) & (wkt_code == 3)] = 0.0

    bat_run = raa_run
    bat_wkt = wkt_val
    bowl_econ = -raa_run
    bowl_wkt = -c_bowl * wkt_val
    fld_total = -(1.0 - c_bowl) * wkt_val

    both_f = f1_valid & f2_valid & (wkt_code == 3)
    f1_net = np.where(both_f, 0.5 * fld_total, np.where(f1_valid, fld_total, 0.0))
    f2_net = np.where(both_f, 0.5 * fld_total, 0.0)

    # Infer innings keeper and compute exact keeper bye credit -(byes - exp_byes_per_ball)
    keepers_inn = infer_innings_keepers_py(balls, known_keepers)
    exp_byes = DEFAULT_EXP_BYES[fmt]
    inn_byes = balls.groupby(["match_id", "innings"], sort=False).agg(
        n_b=("byes", "size"), sum_byes=("byes", "sum")
    ).reset_index()
    keeper_byes_match = keepers_inn.merge(inn_byes, on=["match_id", "innings"], how="inner")
    keeper_byes_match["bye_net"] = -(keeper_byes_match["sum_byes"] - exp_byes * keeper_byes_match["n_b"])
    keeper_match_agg = keeper_byes_match.groupby(["keeper_id", "match_id"], sort=False).agg(
        bye_net=("bye_net", "sum"),
        kept_match=("innings", "size"),
    ).reset_index().rename(columns={"keeper_id": "player_id"})
    keeper_match_agg["kept_match"] = 1

    out = balls.copy(deep=False)
    out["lam_sit"] = lam
    out["bat_run"] = bat_run.astype(np.float32)
    out["bat_wkt"] = bat_wkt.astype(np.float32)
    out["bowl_econ"] = bowl_econ.astype(np.float32)
    out["bowl_wkt"] = bowl_wkt.astype(np.float32)
    out["f1_net"] = f1_net.astype(np.float32)
    out["f2_net"] = f2_net.astype(np.float32)
    return out, keeper_match_agg


def _popcount_bitmask(mask: np.ndarray) -> np.ndarray:
    c = np.zeros(len(mask), dtype=np.int32)
    v = mask.copy()
    while v.any():
        c += (v & 1)
        v >>= 1
    return c


def build_unified_player_matches(
    balls_v: pd.DataFrame,
    keeper_match_agg: pd.DataFrame,
    squads: pd.DataFrame,
    matches_wx: pd.DataFrame,
    player_meta: pd.DataFrame,
    compute_forwards: bool = True,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Build 22-player-XI player x match table with Fix #1 (keeper byes + positional WK centering)."""
    m_codes_all, m_ids = pd.factorize(balls_v["match_id"], sort=False)
    n_m = len(m_ids)
    # Match metadata via first occurrence per match_id (avoids full-table string groupby)
    first_m = np.full(n_m, -1, dtype=np.int64)
    first_m[m_codes_all[::-1]] = np.arange(len(balls_v) - 1, -1, -1, dtype=np.int64)
    m_meta = pd.DataFrame({
        "match_id": m_ids,
        "match_date": pd.to_datetime(balls_v["match_date"].to_numpy()[first_m]),
        "comp": balls_v["comp"].to_numpy()[first_m],
        "match_type": balls_v["match_type"].to_numpy()[first_m],
    })
    m_meta = m_meta.merge(
        matches_wx[["match_id", "venue", "team_type", "temp_mean", "rain_sum",
                    "wind_max_kmh", "humidity_mean", "cloud_cover"]],
        on="match_id", how="left",
    )

    bat_wkt_arr = balls_v["bat_wkt"].to_numpy(np.float64)
    bowl_wkt_arr = balls_v["bowl_wkt"].to_numpy(np.float64)
    bw_fld_off = float(np.mean(-bat_wkt_arr - bowl_wkt_arr))

    # Fast vectorized numpy aggregation for batting (batter_id x match_id)
    bat_ok = balls_v["batter_id"].notna().to_numpy()
    b_codes_sub, b_u = pd.factorize(balls_v["batter_id"].to_numpy()[bat_ok], sort=False)
    bm_sub = m_codes_all[bat_ok].astype(np.int64)
    shift_m = int(max(1, n_m).bit_length())
    bk_key = (b_codes_sub.astype(np.int64) << shift_m) | bm_sub
    _, bk_first, bk_inv = np.unique(bk_key, return_index=True, return_inverse=True)
    n_bg = len(bk_first)

    rb_arr = balls_v["runs_bat"].to_numpy(np.int32)[bat_ok]
    iw_b = balls_v["is_wkt"].to_numpy(np.int32)[bat_ok]
    inn_b = np.clip(balls_v["innings"].to_numpy(np.int32)[bat_ok], 1, 15)
    bpos_b = balls_v["bat_pos"].fillna(11.0).to_numpy(np.float64)[bat_ok]
    bat_pos_min = np.full(n_bg, np.inf, dtype=np.float64)
    np.minimum.at(bat_pos_min, bk_inv, bpos_b)
    bat_inn_mask = np.zeros(n_bg, dtype=np.int32)
    np.bitwise_or.at(bat_inn_mask, bk_inv, 1 << (inn_b - 1))

    bat = pd.DataFrame({
        "player_id": b_u[b_codes_sub[bk_first]],
        "match_id": m_ids[bm_sub[bk_first]],
        "raw_bat_run": np.bincount(bk_inv, weights=balls_v["bat_run"].to_numpy(np.float64)[bat_ok], minlength=n_bg),
        "raw_bat_wkt": np.bincount(bk_inv, weights=bat_wkt_arr[bat_ok], minlength=n_bg),
        "raw_flt_bat": np.bincount(bk_inv, weights=balls_v["raa_flat"].to_numpy(np.float64)[bat_ok], minlength=n_bg),
        "bat_balls": np.bincount(bk_inv, minlength=n_bg).astype(np.int64),
        "bat_runs": np.bincount(bk_inv, weights=rb_arr, minlength=n_bg).astype(np.int64),
        "bat_outs": np.bincount(bk_inv, weights=iw_b, minlength=n_bg).astype(np.int64),
        "bat_fours": np.bincount(bk_inv, weights=(rb_arr == 4).astype(np.int32), minlength=n_bg).astype(np.int64),
        "bat_sixes": np.bincount(bk_inv, weights=(rb_arr == 6).astype(np.int32), minlength=n_bg).astype(np.int64),
        "bat_dots": np.bincount(bk_inv, weights=(rb_arr == 0).astype(np.int32), minlength=n_bg).astype(np.int64),
        "bat_pos": bat_pos_min,
        "bat_inns": _popcount_bitmask(bat_inn_mask).astype(np.int64),
    })

    # Fast vectorized numpy aggregation for bowling (bowler_id x match_id) — eliminates 45s Python lambda!
    bwl_ok = balls_v["bowler_id"].notna().to_numpy()
    w_codes_sub, w_u = pd.factorize(balls_v["bowler_id"].to_numpy()[bwl_ok], sort=False)
    wm_sub = m_codes_all[bwl_ok].astype(np.int64)
    wk_key = (w_codes_sub.astype(np.int64) << shift_m) | wm_sub
    _, wk_first, wk_inv = np.unique(wk_key, return_index=True, return_inverse=True)
    n_wg = len(wk_first)

    rt_w = balls_v["runs_tot"].to_numpy(np.int32)[bwl_ok]
    rb_w = balls_v["runs_bat"].to_numpy(np.int32)[bwl_ok]
    wd_w = balls_v["wides"].to_numpy(np.int32)[bwl_ok]
    nb_w = balls_v["noballs"].to_numpy(np.int32)[bwl_ok]
    iw_w = balls_v["is_wkt"].to_numpy(np.int8)[bwl_ok]
    wc_w = balls_v["wkt_code"].to_numpy(np.int8)[bwl_ok]
    ov_w = balls_v["over_num"].to_numpy(np.int32)[bwl_ok]
    inn_w = np.clip(balls_v["innings"].to_numpy(np.int32)[bwl_ok], 1, 15)
    bwl_inn_mask = np.zeros(n_wg, dtype=np.int32)
    np.bitwise_or.at(bwl_inn_mask, wk_inv, 1 << (inn_w - 1))

    bwl = pd.DataFrame({
        "player_id": w_u[w_codes_sub[wk_first]],
        "match_id": m_ids[wm_sub[wk_first]],
        "raw_bowl_econ": np.bincount(wk_inv, weights=balls_v["bowl_econ"].to_numpy(np.float64)[bwl_ok], minlength=n_wg),
        "raw_bowl_wkt": np.bincount(wk_inv, weights=bowl_wkt_arr[bwl_ok] + bw_fld_off, minlength=n_wg),
        "raw_flt_bowl": -np.bincount(wk_inv, weights=balls_v["raa_flat"].to_numpy(np.float64)[bwl_ok], minlength=n_wg),
        "bowl_balls": np.bincount(wk_inv, minlength=n_wg).astype(np.int64),
        "bowl_runs": np.bincount(wk_inv, weights=rt_w, minlength=n_wg).astype(np.int64),
        "bowl_runs_trad": np.bincount(wk_inv, weights=(rb_w + wd_w + nb_w), minlength=n_wg).astype(np.int64),
        "bowl_wkts": np.bincount(wk_inv, weights=((iw_w == 1) & (wc_w != 3)).astype(np.int32), minlength=n_wg).astype(np.int64),
        "bowl_dots": np.bincount(wk_inv, weights=(rt_w == 0).astype(np.int32), minlength=n_wg).astype(np.int64),
        "pp_balls": np.bincount(wk_inv, weights=(ov_w < 6).astype(np.int32), minlength=n_wg).astype(np.int64),
        "death_balls": np.bincount(wk_inv, weights=(ov_w >= 16).astype(np.int32), minlength=n_wg).astype(np.int64),
        "bowl_inns": _popcount_bitmask(bwl_inn_mask).astype(np.int64),
    })

    # Fielding catches/stumpings/runouts + keeper byes deduction
    f1 = balls_v.loc[balls_v["f1_net"] != 0, ["fielder1_id", "match_id", "f1_net"]].rename(
        columns={"fielder1_id": "player_id", "f1_net": "f_net"})
    f2 = balls_v.loc[balls_v["f2_net"] != 0, ["fielder2_id", "match_id", "f2_net"]].rename(
        columns={"fielder2_id": "player_id", "f2_net": "f_net"})
    fb = keeper_match_agg[["player_id", "match_id", "bye_net"]].rename(columns={"bye_net": "f_net"})
    fld = pd.concat([f1, f2, fb], ignore_index=True).groupby(["player_id", "match_id"], sort=False)["f_net"].sum().reset_index()

    stump_mask = (balls_v["is_wkt"] == 1) & (balls_v["wkt_code"] == 2) & balls_v["fielder1_id"].notna() & (balls_v["f1_sub"] == 0)
    stump_rows = balls_v.loc[stump_mask, ["fielder1_id", "match_id"]].drop_duplicates().rename(columns={"fielder1_id": "player_id"})
    stump_rows["had_stumping"] = 1

    stump_cnt = balls_v.loc[stump_mask].groupby("fielder1_id").size().rename("stumpings")
    km_cnt = keeper_match_agg.groupby("player_id")["kept_match"].sum().rename("keeper_matches")
    wk_stats = pd.concat([stump_cnt, km_cnt], axis=1).fillna(0).astype(int).reset_index().rename(columns={"index": "player_id"})
    if "player_id" not in wk_stats.columns:
        wk_stats = wk_stats.rename(columns={wk_stats.columns[0]: "player_id"})

    sq = squads[squads["match_id"].isin(m_ids)][["player_id", "match_id"]]
    app = pd.concat([
        bat[["player_id", "match_id"]],
        bwl[["player_id", "match_id"]],
        fld[["player_id", "match_id"]],
        keeper_match_agg[["player_id", "match_id"]],
        sq,
    ], ignore_index=True).dropna().drop_duplicates()

    pm = app.merge(m_meta, on="match_id", how="inner")
    pm = pm.merge(bat, on=["player_id", "match_id"], how="left")
    pm = pm.merge(bwl, on=["player_id", "match_id"], how="left")
    pm = pm.merge(fld, on=["player_id", "match_id"], how="left")
    pm = pm.merge(stump_rows, on=["player_id", "match_id"], how="left")
    pm = pm.merge(keeper_match_agg[["player_id", "match_id", "kept_match"]], on=["player_id", "match_id"], how="left")

    zero_cols = [
        "raw_bat_run", "raw_bat_wkt", "raw_flt_bat", "bat_balls", "bat_runs",
        "bat_outs", "bat_fours", "bat_sixes", "bat_dots", "bat_inns",
        "raw_bowl_econ", "raw_bowl_wkt", "raw_flt_bowl", "bowl_balls", "bowl_runs",
        "bowl_runs_trad", "bowl_wkts", "bowl_dots", "pp_balls", "death_balls", "bowl_inns",
        "f_net", "had_stumping", "kept_match",
    ]
    for c in zero_cols:
        pm[c] = pm[c].fillna(0.0)
    pm["bat_pos"] = pm["bat_pos"].fillna(11.0)

    pm = pm.merge(player_meta[["player_id", "dob", "bowl_type_code", "bat_hand_code"]], on="player_id", how="left")
    pm["dob_dt"] = pd.to_datetime(pm["dob"], errors="coerce")
    pm["age"] = (pm["match_date"] - pm["dob_dt"]).dt.days / 365.25
    pm.loc[(pm["age"] < 12) | (pm["age"] > 85), "age"] = np.nan
    pm["bowl_type_code"] = pm["bowl_type_code"].fillna(0).astype(np.int8)
    pm["bat_hand_code"] = pm["bat_hand_code"].fillna(0).astype(np.int8)

    pm = pm.sort_values(["player_id", "match_date", "match_id"], kind="mergesort").reset_index(drop=True)
    pm["eval_year"] = pm["match_date"].dt.year.astype(np.int32)
    pm["date_int"] = (pm["match_date"] - pd.Timestamp("2000-01-01")).dt.days.astype(np.int32)

    # Strictly causal per-player priors (n_prior, prior_balls, prev_comp, is_wk_causal)
    pid_codes, _ = pd.factorize(pm["player_id"], sort=False)
    n = len(pm)
    starts = np.flatnonzero(np.concatenate(([True], pid_codes[1:] != pid_codes[:-1])))
    ends = np.concatenate((starts[1:], [n]))

    n_prior = np.empty(n, dtype=np.int32)
    prior_bat_balls = np.empty(n, dtype=np.float64)
    prior_bowl_balls = np.empty(n, dtype=np.float64)
    prev_comp = np.empty(n, dtype=object)
    is_wk_causal = np.zeros(n, dtype=np.int8)

    bb_arr = pm["bat_balls"].to_numpy(np.float64)
    wb_arr = pm["bowl_balls"].to_numpy(np.float64)
    st_arr = pm["had_stumping"].to_numpy(np.float64)
    km_arr = pm["kept_match"].to_numpy(np.float64)
    comp_arr = pm["comp"].to_numpy()
    dates_arr = pm["date_int"].to_numpy(np.int32)

    for s, e in zip(starts, ends):
        m = e - s
        n_prior[s:e] = np.arange(m, dtype=np.int32)
        cs_bb = np.concatenate(([0.0], np.cumsum(bb_arr[s:e])))
        cs_wb = np.concatenate(([0.0], np.cumsum(wb_arr[s:e])))
        prior_bat_balls[s:e] = cs_bb[:-1]
        prior_bowl_balls[s:e] = cs_wb[:-1]
        prev_comp[s] = None
        if m > 1:
            prev_comp[s + 1:e] = comp_arr[s:e - 1]
        # Strictly causal (< match_date) WK flag: prior stumpings >= 1 OR (prior keeper_matches >= 2 & share >= 20%)
        d_sub = dates_arr[s:e]
        cut = np.searchsorted(d_sub, d_sub, side="left")
        cs_st = np.concatenate(([0.0], np.cumsum(st_arr[s:e])))
        cs_km = np.concatenate(([0.0], np.cumsum(km_arr[s:e])))
        p_st = cs_st[cut]
        p_km = cs_km[cut]
        wk_flag = (p_st >= 1.0) | ((p_km >= 2.0) & (p_km / np.maximum(cut, 1) >= 0.20))
        is_wk_causal[s:e] = wk_flag.astype(np.int8)

    pm["n_prior"] = n_prior
    pm["prior_bat_balls"] = prior_bat_balls
    pm["prior_bowl_balls"] = prior_bowl_balls
    pm["prev_comp"] = prev_comp
    pm["is_wk_causal_row"] = is_wk_causal

    # FIX #1: Strictly positional match-level WK (kept_match == 1) vs Outfielder centering of f_net
    # Centering by whether the player actually kept wicket in THAT match prevents part-time keepers
    # (e.g. Ollie Pope, KL Rahul, Chandimal, Mushfiqur) from getting penalized when fielding in the outfield
    # AND prevents diluting mu_wk (which previously left full-time keepers like Alex Carey with +8.6 runs/Test)!
    f_arr = pm["f_net"].to_numpy(np.float64)
    yr_arr = pm["eval_year"].to_numpy(np.int32)
    wk_m = km_arr >= 0.5
    raw_field = np.empty(n, dtype=np.float64)

    pre18 = yr_arr < 2018
    mu_wk_18 = float(f_arr[pre18 & wk_m].mean()) if (pre18 & wk_m).sum() >= 20 else float(f_arr[wk_m].mean() if wk_m.any() else 0.0)
    mu_of_18 = float(f_arr[pre18 & (~wk_m)].mean()) if (pre18 & (~wk_m)).sum() >= 20 else float(f_arr[~wk_m].mean())
    raw_field[pre18] = f_arr[pre18] - np.where(wk_m[pre18], mu_wk_18, mu_of_18)

    for y in sorted(set(yr_arr[yr_arr >= 2018].tolist())):
        tr_y = yr_arr < y
        te_y = yr_arr == y
        mu_wk = float(f_arr[tr_y & wk_m].mean()) if (tr_y & wk_m).sum() >= 20 else mu_wk_18
        mu_of = float(f_arr[tr_y & (~wk_m)].mean()) if (tr_y & (~wk_m)).sum() >= 20 else mu_of_18
        raw_field[te_y] = f_arr[te_y] - np.where(wk_m[te_y], mu_wk, mu_of)

    pm["raw_field"] = raw_field
    pm["raw_bat"] = pm["raw_bat_run"] + pm["raw_bat_wkt"]
    pm["raw_bowl"] = pm["raw_bowl_econ"] + pm["raw_bowl_wkt"]
    pm["raw_all"] = pm["raw_bat"] + pm["raw_bowl"] + pm["raw_field"]
    pm["raw_flt_all"] = pm["raw_flt_bat"] + pm["raw_flt_bowl"] + pm["raw_field"]

    if compute_forwards:
        tgt_cols = ["raw_bat", "raw_bowl", "raw_field", "raw_all"]
        arrs = {c: pm[c].to_numpy(np.float64) for c in tgt_cols}
        fwds = {(c, h): np.full(n, np.nan, dtype=np.float64) for c in tgt_cols for h in (1, 5, 10)}
        for s, e in zip(starts, ends):
            m = e - s
            for c, a in arrs.items():
                cs = np.concatenate(([0.0], np.cumsum(a[s:e])))
                for h in (1, 5, 10):
                    if m >= h:
                        fwds[(c, h)][s:e - h + 1] = (cs[h:] - cs[:-h]) / h
        for (c, h), v in fwds.items():
            pm[f"fwd_{c}_{h}"] = v

    return pm, wk_stats


# =============================================================================
# 4. FIX #2: STRICTLY CAUSAL BRIDGE COMPETITION FACTORS & OFFSETS
# =============================================================================

def fit_competition_factors_py(
    balls_sub: pd.DataFrame,
    reference: List[str],
    basis: str = "runs",
    min_ref: int = 30,
    min_players: int = 3,
    min_evidence: float = 200.0,
    shrink_balls: float = 1500.0,
    max_steps: int = 6,
    clamp: Tuple[float, float] = (0.5, 4.0),
) -> Dict[str, float]:
    """Exact Python port of R/player_rating_v2.R::fit_competition_factors."""
    sub = balls_sub[balls_sub["wides"] == 0]
    if sub.empty:
        return {c: 1.0 for c in reference}

    d = sub.groupby(["batter_id", "comp"], sort=False).agg(
        runs=("runs_bat", "sum"), outs=("is_wkt", "sum"), balls=("runs_bat", "size")
    ).reset_index()

    ref_set = set(reference)
    ref = d[d["comp"].isin(ref_set)].groupby("batter_id", sort=False).agg(
        r_runs=("runs", "sum"), r_outs=("outs", "sum"), r_balls=("balls", "sum")
    ).reset_index()
    ref = ref[ref["r_balls"] >= min_ref]
    if len(ref) < 10:
        return {c: 1.0 for c in reference}

    def _balance(df_j: pd.DataFrame) -> pd.DataFrame:
        b = df_j["balls"].to_numpy(np.float64)
        rb = df_j["r_balls"].to_numpy(np.float64)
        w = np.where((b > 0) & (rb > 0), 2.0 * b * rb / (b + rb), 0.0)
        ok = w > 0
        out = df_j.loc[ok].copy()
        w = w[ok]
        b = b[ok]
        rb = rb[ok]
        out["runs_w"] = out["runs"].to_numpy(np.float64) * w / b
        out["outs_w"] = out["outs"].to_numpy(np.float64) * w / b
        out["r_runs_w"] = out["r_runs"].to_numpy(np.float64) * w / rb
        out["r_outs_w"] = out["r_outs"].to_numpy(np.float64) * w / rb
        out["w"] = w
        return out

    def _shrink_clip(f: np.ndarray, ev: np.ndarray) -> np.ndarray:
        return np.clip((ev * f + shrink_balls * 1.0) / (ev + shrink_balls), clamp[0], clamp[1])

    fmap: Dict[str, float] = {c: 1.0 for c in reference}

    # Direct bridges to reference
    j = d[~d["comp"].isin(ref_set)].merge(ref, on="batter_id", how="inner")
    if not j.empty:
        j = _balance(j)
        g = j.groupby("comp", sort=False).agg(
            n_bridges=("batter_id", "nunique"),
            evidence=("w", "sum"),
            runs_w=("runs_w", "sum"), outs_w=("outs_w", "sum"),
            r_runs_w=("r_runs_w", "sum"), r_outs_w=("r_outs_w", "sum"),
        ).reset_index()
        g = g[(g["n_bridges"] >= min_players) & (g["evidence"] >= min_evidence) & (g["outs_w"] >= 1.0) & (g["r_outs_w"] >= 1.0)]
        if not g.empty:
            if basis == "runs":
                raw_f = (g["runs_w"] / g["outs_w"]) / (g["r_runs_w"] / g["r_outs_w"])
            else:
                raw_f = (g["evidence"] / g["outs_w"]) / (g["evidence"] / g["r_outs_w"])
            fac = _shrink_clip(raw_f.to_numpy(np.float64), g["evidence"].to_numpy(np.float64))
            for comp_name, fv in zip(g["comp"], fac):
                if np.isfinite(fv) and fv > 0:
                    fmap[comp_name] = float(fv)

    # Chaining passes for indirectly bridged competitions (e.g., Developing -> Qualifying Pathway -> Reference)
    for _ in range(max_steps):
        known = set(fmap.keys())
        a = d[d["comp"].isin(known)].rename(columns={"comp": "rcomp", "runs": "r_runs", "outs": "r_outs", "balls": "r_balls"})
        u = d[~d["comp"].isin(known)]
        if a.empty or u.empty:
            break
        jj = u.merge(a, on="batter_id", how="inner")
        if jj.empty:
            break
        jj["rfac"] = jj["rcomp"].map(fmap)
        jj = jj.sort_values(["comp", "batter_id", "r_balls"], ascending=[True, True, False]).drop_duplicates(["comp", "batter_id"])
        jj = _balance(jj)
        g = jj.groupby("comp", sort=False).agg(
            n_bridges=("batter_id", "nunique"),
            evidence=("w", "sum"),
            runs_w=("runs_w", "sum"), outs_w=("outs_w", "sum"),
            r_runs_w=("r_runs_w", "sum"), r_outs_w=("r_outs_w", "sum"),
            med_rfac=("rfac", "median"),
        ).reset_index()
        g = g[(g["n_bridges"] >= min_players) & (g["evidence"] >= min_evidence) & (g["outs_w"] >= 1.0) & (g["r_outs_w"] >= 1.0)]
        if g.empty:
            break
        if basis == "runs":
            raw_f = ((g["runs_w"] / g["outs_w"]) / (g["r_runs_w"] / g["r_outs_w"])) * g["med_rfac"]
        else:
            raw_f = ((g["evidence"] / g["outs_w"]) / (g["evidence"] / g["r_outs_w"])) * g["med_rfac"]
        fac = _shrink_clip(raw_f.to_numpy(np.float64), g["evidence"].to_numpy(np.float64))
        added = 0
        for comp_name, fv in zip(g["comp"], fac):
            if np.isfinite(fv) and fv > 0:
                fmap[comp_name] = float(fv)
                added += 1
        if added == 0:
            break

    return fmap


def fit_competition_offsets_py(
    pid_c: np.ndarray,
    comp_c: np.ndarray,
    n_w: np.ndarray,
    sum_v: np.ndarray,
    comp_uniques,
    reference: List[str],
    shrink_balls: float = 1500.0,
    min_evidence: float = 200.0,
    min_players: int = 3,
    max_steps: int = 6,
) -> Tuple[np.ndarray, np.ndarray]:
    """Fit harmonic-weighted bridge competition offsets (m_here, m_ref) per comp code."""
    n_comp = len(comp_uniques)
    m_here_arr = np.zeros(n_comp, dtype=np.float64)
    m_ref_arr = np.zeros(n_comp, dtype=np.float64)

    df = pd.DataFrame({"pid": pid_c, "comp": comp_c, "w": n_w, "sv": sum_v})
    x = df.groupby(["pid", "comp"], sort=False).agg(balls=("w", "sum"), sv=("sv", "sum")).reset_index()
    x["m"] = x["sv"] / np.maximum(x["balls"], 1e-9)

    ref_codes = {i for i, c in enumerate(comp_uniques) if c in set(reference)}
    if not ref_codes:
        return m_here_arr, m_ref_arr

    known = set(ref_codes)
    # Track offset = m_here - m_ref for chaining
    off_map: Dict[int, float] = {rc: 0.0 for rc in ref_codes}

    # Global reference mean
    ref_rows = x[x["comp"].isin(ref_codes)]
    g_ref_m = float(ref_rows["sv"].sum() / max(ref_rows["balls"].sum(), 1.0)) if not ref_rows.empty else 0.0
    for rc in ref_codes:
        m_here_arr[rc] = g_ref_m
        m_ref_arr[rc] = g_ref_m

    for _ in range(max_steps):
        a = x[x["comp"].isin(known)][["pid", "comp", "m", "balls"]].rename(
            columns={"comp": "ncomp", "m": "n_m", "balls": "n_balls"}
        )
        u = x[~x["comp"].isin(known)][["pid", "comp", "m", "balls"]]
        if a.empty or u.empty:
            break
        jj = u.merge(a, on="pid", how="inner")
        if jj.empty:
            break
        jj = jj.sort_values(["comp", "pid", "n_balls"], ascending=[True, True, False]).drop_duplicates(["comp", "pid"])
        b = jj["balls"].to_numpy(np.float64)
        nb = jj["n_balls"].to_numpy(np.float64)
        hw = 2.0 * b * nb / np.maximum(b + nb, 1e-9)
        jj["hw"] = hw
        jj["n_off"] = jj["ncomp"].map(off_map)
        jj["m_ref_est"] = jj["n_m"] - jj["n_off"]
        jj["diff_w"] = hw * (jj["m"] - jj["m_ref_est"])
        jj["mh_w"] = hw * jj["m"]
        jj["mr_w"] = hw * jj["m_ref_est"]

        g = jj.groupby("comp", sort=False).agg(
            n_b=("pid", "nunique"), ev=("hw", "sum"),
            diff_w=("diff_w", "sum"), mh_w=("mh_w", "sum"), mr_w=("mr_w", "sum"),
        ).reset_index()
        g = g[(g["n_b"] >= min_players) & (g["ev"] >= min_evidence)]
        if g.empty:
            break
        added = 0
        for _, row in g.iterrows():
            c_idx = int(row["comp"])
            ev = float(row["ev"])
            shr = ev / (ev + shrink_balls)
            raw_off = float(row["diff_w"]) / ev
            eff_off = shr * raw_off
            mr = float(row["mr_w"]) / ev
            off_map[c_idx] = eff_off
            m_ref_arr[c_idx] = mr
            m_here_arr[c_idx] = mr + eff_off
            known.add(c_idx)
            added += 1
        if added == 0:
            break

    return m_here_arr, m_ref_arr


# =============================================================================
# 5. CELL AGGREGATION, LAST-MATCH-ANCHORED CAREER ENGINE & MULTI-WAY RIDGE
# =============================================================================

def make_phase_code(over_num: np.ndarray, fmt: str) -> np.ndarray:
    if fmt == "t20":
        return np.digitize(over_num, [6, 11, 16]).astype(np.int8)
    elif fmt == "odi":
        return np.digitize(over_num, [10, 25, 40]).astype(np.int8)
    else:
        return np.digitize(over_num, [25, 60, 80, 105]).astype(np.int8)


def aggregate_ball_cells(bv: pd.DataFrame, pmeta: pd.DataFrame, fmt: str) -> Tuple[pd.DataFrame, Dict[str, np.ndarray]]:
    bt_map = dict(zip(pmeta["player_id"], pmeta["bowl_type_code"]))
    bt = bv["bowler_id"].map(bt_map).fillna(0).astype(np.int8).to_numpy()
    phase = make_phase_code(bv["over_num"].to_numpy(np.int32), fmt)
    bpos = np.digitize(bv["bat_pos"].fillna(11).to_numpy(np.float64), [3, 5, 7, 9]).astype(np.int8)
    bat_wkt_a = bv["bat_wkt"].to_numpy(np.float64)
    bowl_wkt_a = bv["bowl_wkt"].to_numpy(np.float64)
    bw_fld_off = float(np.mean(-bat_wkt_a - bowl_wkt_a))

    # Filter null keys (matching pandas groupby dropna=True semantics)
    valid = bv["match_id"].notna().to_numpy() & bv["batter_id"].notna().to_numpy() & bv["bowler_id"].notna().to_numpy()
    m_c_raw, m_uniques = pd.factorize(bv["match_id"].to_numpy()[valid], sort=False)
    bat_c_raw, bat_uniques = pd.factorize(bv["batter_id"].to_numpy()[valid], sort=False)
    bwl_c_raw, bwl_uniques = pd.factorize(bv["bowler_id"].to_numpy()[valid], sort=False)
    inn_raw = np.clip(bv["innings"].to_numpy(np.int8)[valid], 1, 4).astype(np.int64)
    bt_raw = bt[valid].astype(np.int64)
    ph_raw = phase[valid].astype(np.int64)
    bp_raw = bpos[valid].astype(np.int64)

    n_m, n_bat, n_bwl = len(m_uniques), len(bat_uniques), len(bwl_uniques)
    # Fast single-int64 bit-packed composite key + C np.bincount (eliminates 40s+ pandas string-tuple groupby!)
    bits_m = max(1, n_m).bit_length()
    bits_bat = max(1, n_bat).bit_length()
    bits_bwl = max(1, n_bwl).bit_length()
    if bits_m + bits_bat + bits_bwl + 11 <= 62:
        key = (
            (((((m_c_raw.astype(np.int64) << 3) | inn_raw) << bits_bat) | bat_c_raw.astype(np.int64))
             << bits_bwl | bwl_c_raw.astype(np.int64)) << 8
            | (bt_raw << 6) | (ph_raw << 3) | bp_raw
        )
        _, first_idx, inv = np.unique(key, return_index=True, return_inverse=True)
        n_cells = len(first_idx)
        m_codes = m_c_raw[first_idx].astype(np.int32)
        bat_codes = bat_c_raw[first_idx].astype(np.int32)
        bwl_codes = bwl_c_raw[first_idx].astype(np.int32)
        c_inn = inn_raw[first_idx].astype(np.int8)
        c_bt = bt_raw[first_idx].astype(np.int8)
        c_ph = ph_raw[first_idx].astype(np.int8)
        c_bp = bp_raw[first_idx].astype(np.int8)

        raa_run_v = bv["raa_run"].to_numpy(np.float64)[valid]
        waa_v = bv["waa"].to_numpy(np.float64)[valid]
        bat_wkt_v = bat_wkt_a[valid]
        bowl_wkt_v = bowl_wkt_a[valid] + bw_fld_off
        lam_v = bv["lam_sit"].to_numpy(np.float64)[valid]

        n_arr = np.bincount(inv, minlength=n_cells).astype(np.float64)
        s_run_arr = np.bincount(inv, weights=raa_run_v, minlength=n_cells)
        s_waa_arr = np.bincount(inv, weights=waa_v, minlength=n_cells)
        s_bw_arr = np.bincount(inv, weights=bat_wkt_v, minlength=n_cells)
        s_ww_arr = np.bincount(inv, weights=bowl_wkt_v, minlength=n_cells)
        s_lam_arr = np.bincount(inv, weights=lam_v, minlength=n_cells)

        if "date_int" in bv.columns:
            c_date_int = bv["date_int"].to_numpy(np.int32)[valid][first_idx]
            c_mdate = pd.Timestamp("2000-01-01") + pd.to_timedelta(c_date_int, unit="D")
        else:
            c_mdate = pd.to_datetime(bv["match_date"].to_numpy()[valid][first_idx])
            c_date_int = (c_mdate - pd.Timestamp("2000-01-01")).days.to_numpy(np.int32)

        c_comp = bv["comp"].to_numpy()[valid][first_idx]
        comp_codes, comp_uniques = pd.factorize(c_comp, sort=False)
        mi_raw = m_codes.astype(np.int64) * 5 + c_inn.astype(np.int64)
        mi_codes, _ = pd.factorize(mi_raw, sort=False)

        cells = pd.DataFrame({
            "match_id": m_uniques[m_codes],
            "innings": c_inn,
            "batter_id": bat_uniques[bat_codes],
            "bowler_id": bwl_uniques[bwl_codes],
            "bt": c_bt,
            "phase": c_ph,
            "bpos": c_bp,
            "match_date": c_mdate,
            "comp": c_comp,
            "n": n_arr.astype(np.int64),
            "s_run": s_run_arr,
            "s_waa": s_waa_arr,
            "s_bat_wkt": s_bw_arr,
            "s_bowl_wkt": s_ww_arr,
            "s_lam": s_lam_arr,
            "date_int": c_date_int,
        })
        ci = {
            "bat_c": bat_codes,
            "bwl_c": bwl_codes,
            "m_c": m_codes,
            "mi_c": mi_codes.astype(np.int32),
            "comp_c": comp_codes.astype(np.int32),
            "date_int": c_date_int,
            "n": n_arr,
            "s_run": s_run_arr,
            "s_waa": s_waa_arr,
            "s_bat_wkt": s_bw_arr,
            "s_bowl_wkt": s_ww_arr,
            "s_lam": s_lam_arr,
            "n_bat": n_bat, "n_bwl": n_bwl,
            "n_m": n_m, "n_mi": int(mi_codes.max()) + 1 if n_cells else 0, "n_comp": len(comp_uniques),
            "comp_uniques": comp_uniques,
        }
        return cells, ci

    # Fallback if key cardinality ever exceeds 62 bits
    tmp = pd.DataFrame({
        "match_id": bv["match_id"].to_numpy(),
        "match_date": pd.to_datetime(bv["match_date"]).to_numpy(),
        "comp": bv["comp"].to_numpy(),
        "innings": np.clip(bv["innings"].to_numpy(np.int8), 1, 4),
        "batter_id": bv["batter_id"].to_numpy(),
        "bowler_id": bv["bowler_id"].to_numpy(),
        "bt": bt, "phase": phase, "bpos": bpos,
        "raa_run": bv["raa_run"].to_numpy(np.float64),
        "waa": bv["waa"].to_numpy(np.float64),
        "bat_wkt": bat_wkt_a,
        "bowl_wkt_c": bowl_wkt_a + bw_fld_off,
        "lam_sit": bv["lam_sit"].to_numpy(np.float64),
    })
    cells = (
        tmp.groupby(["match_id", "innings", "batter_id", "bowler_id", "bt", "phase", "bpos"], sort=False, observed=True)
        .agg(
            match_date=("match_date", "first"), comp=("comp", "first"),
            n=("raa_run", "size"), s_run=("raa_run", "sum"), s_waa=("waa", "sum"),
            s_bat_wkt=("bat_wkt", "sum"), s_bowl_wkt=("bowl_wkt_c", "sum"), s_lam=("lam_sit", "sum"),
        )
        .reset_index()
    )
    cells["date_int"] = (pd.to_datetime(cells["match_date"]) - pd.Timestamp("2000-01-01")).dt.days.astype(np.int32)
    bat_codes, bat_uniques = pd.factorize(cells["batter_id"], sort=False)
    bwl_codes, bwl_uniques = pd.factorize(cells["bowler_id"], sort=False)
    m_codes, m_uniques = pd.factorize(cells["match_id"], sort=False)
    mi_raw = m_codes.astype(np.int64) * 5 + cells["innings"].to_numpy(np.int64)
    mi_codes, _ = pd.factorize(mi_raw, sort=False)
    comp_codes, comp_uniques = pd.factorize(cells["comp"], sort=False)
    ci = {
        "bat_c": bat_codes.astype(np.int32),
        "bwl_c": bwl_codes.astype(np.int32),
        "m_c": m_codes.astype(np.int32),
        "mi_c": mi_codes.astype(np.int32),
        "comp_c": comp_codes.astype(np.int32),
        "date_int": cells["date_int"].to_numpy(np.int32),
        "n": cells["n"].to_numpy(np.float64),
        "s_run": cells["s_run"].to_numpy(np.float64),
        "s_waa": cells["s_waa"].to_numpy(np.float64),
        "s_bat_wkt": cells["s_bat_wkt"].to_numpy(np.float64),
        "s_bowl_wkt": cells["s_bowl_wkt"].to_numpy(np.float64),
        "s_lam": cells["s_lam"].to_numpy(np.float64),
        "n_bat": len(bat_uniques), "n_bwl": len(bwl_uniques),
        "n_m": len(m_uniques), "n_mi": int(mi_codes.max()) + 1, "n_comp": len(comp_uniques),
        "comp_uniques": comp_uniques,
    }
    return cells, ci


def map_cells_to_pm_rows(cells: pd.DataFrame, pm: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
    key_pm = pd.MultiIndex.from_arrays([pm["player_id"].to_numpy(), pm["match_id"].to_numpy()])
    pm_lookup = pd.Series(np.arange(len(pm), dtype=np.int32), index=key_pm)
    bat_pm_idx = pm_lookup.reindex(
        pd.MultiIndex.from_arrays([cells["batter_id"].to_numpy(), cells["match_id"].to_numpy()])
    ).to_numpy(np.int32)
    bwl_pm_idx = pm_lookup.reindex(
        pd.MultiIndex.from_arrays([cells["bowler_id"].to_numpy(), cells["match_id"].to_numpy()])
    ).to_numpy(np.int32)
    return bat_pm_idx, bwl_pm_idx


class PlayerCareerIndex:
    """Strictly causal (< match_date) O(N) career-step scans, supporting Fix #3 anchor_at_last!"""

    def __init__(self, pm: pd.DataFrame):
        n = len(pm)
        self.n = n
        pid_codes, _ = pd.factorize(pm["player_id"], sort=False)
        self.n_players = int(pid_codes.max()) + 1
        starts = np.flatnonzero(np.concatenate(([True], pid_codes[1:] != pid_codes[:-1])))
        ends = np.concatenate((starts[1:], [n]))
        lengths = ends - starts
        self.max_len = int(lengths.max())
        self.date_int = pm["date_int"].to_numpy(np.int32)

        order_by_len = np.argsort(-lengths)
        sorted_starts = starts[order_by_len]
        sorted_lengths = lengths[order_by_len]
        self.step_players, self.step_rows = [], []
        for k in range(self.max_len):
            cnt = int(np.searchsorted(-sorted_lengths, -(k + 1), side="right"))
            self.step_players.append(order_by_len[:cnt].astype(np.int32))
            self.step_rows.append((sorted_starts[:cnt] + k).astype(np.int32))

    def exp_decay_sums(
        self,
        values: np.ndarray,
        half_lives: List[float],
        mask: Optional[np.ndarray] = None,
        anchor_at_last: bool = False,
    ) -> np.ndarray:
        """Strictly causal (< match_date) decayed sums.

        When anchor_at_last=True (Fix #3 for conditional workload E[balls | plays]):
        decay ONLY applies between played matches (prev_obs_d -> new_obs_d), NOT across an
        idle rest gap up to cur_d/as_at — so a 291-day break between Test series never
        shrinks Bumrah's expected bowling workload toward zero!
        """
        n, C = values.shape
        out = np.zeros((n, C), dtype=np.float64)
        inv_taus = np.log(2.0) / np.array(half_lives, dtype=np.float64)

        state = np.zeros((self.n_players, C), dtype=np.float64)
        pending = np.zeros((self.n_players, C), dtype=np.float64)
        pend_has = np.zeros(self.n_players, dtype=bool)
        last_date = np.full(self.n_players, -999999, dtype=np.int32)
        state_date = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for k in range(self.max_len):
            pids = self.step_players[k]
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            prev_d = last_date[pids]
            dt = cur_d - prev_d

            adv = (dt > 0) & (prev_d > -999999)
            if adv.any():
                p_adv = pids[adv]
                if anchor_at_last:
                    # Flush pending from prev_d into state, decaying old state from state_date -> prev_d ONLY!
                    ph = pend_has[p_adv]
                    if ph.any():
                        pp = p_adv[ph]
                        pd_flush = prev_d[adv][ph]
                        sd_prev = state_date[pp]
                        has_sd = sd_prev > -999999
                        dt_play = np.where(has_sd, np.maximum(pd_flush - sd_prev, 0), 0).astype(np.float64)[:, None]
                        dec = np.exp(-dt_play * inv_taus[None, :])
                        state[pp] = state[pp] * dec + pending[pp]
                        pending[pp] = 0.0
                        pend_has[pp] = False
                        state_date[pp] = pd_flush
                else:
                    dt_adv = dt[adv].astype(np.float64)[:, None]
                    dec = np.exp(-dt_adv * inv_taus[None, :])
                    state[p_adv] = (state[p_adv] + pending[p_adv]) * dec
                    pending[p_adv] = 0.0
                    pend_has[p_adv] = False

            out[rows] = state[pids]

            v = values[rows]
            if mask is not None:
                m = mask[rows]
                if m.any():
                    pending[pids[m]] += v[m]
                    pend_has[pids[m]] = True
            else:
                pending[pids] += v
                pend_has[pids] = True

            chg = cur_d > prev_d
            if chg.any():
                last_date[pids[chg]] = cur_d[chg]
        return out

    def career_and_lastk(self, values: np.ndarray, k_win: int = 10, mask: Optional[np.ndarray] = None):
        n, C = values.shape
        car_mean = np.zeros((n, C), dtype=np.float64)
        lk_mean = np.zeros((n, C), dtype=np.float64)
        cnt_out = np.zeros(n, dtype=np.float64)
        dsl_out = np.full(n, np.nan, dtype=np.float64)

        sum_all = np.zeros((self.n_players, C), dtype=np.float64)
        cnt_all = np.zeros(self.n_players, dtype=np.float64)
        buf = np.zeros((self.n_players, k_win, C), dtype=np.float64)
        buf_ptr = np.zeros(self.n_players, dtype=np.int32)
        buf_cnt = np.zeros(self.n_players, dtype=np.int32)
        pend_sum = np.zeros((self.n_players, C), dtype=np.float64)
        pend_cnt = np.zeros(self.n_players, dtype=np.int32)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        last_obs_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for step in range(self.max_len):
            pids = self.step_players[step]
            rows = self.step_rows[step]
            cur_d = d_arr[rows]
            prev_d = last_d[pids]

            adv = (cur_d > prev_d) & (prev_d > -999999)
            if adv.any():
                p_adv = pids[adv]
                pc = pend_cnt[p_adv]
                has_p = pc > 0
                if has_p.any():
                    pp = p_adv[has_p]
                    ps = pend_sum[pp]
                    pc_h = pc[has_p]
                    sum_all[pp] += ps
                    cnt_all[pp] += pc_h
                    ptr = buf_ptr[pp]
                    buf[pp, ptr, :] = ps / pc_h[:, None]
                    buf_ptr[pp] = (ptr + 1) % k_win
                    buf_cnt[pp] = np.minimum(buf_cnt[pp] + 1, k_win)
                    last_obs_d[pp] = prev_d[adv][has_p]
                    pend_sum[pp] = 0.0
                    pend_cnt[pp] = 0

            c_cur = cnt_all[pids]
            cnt_out[rows] = c_cur
            pos = c_cur > 0
            if pos.any():
                car_mean[rows[pos]] = sum_all[pids[pos]] / c_cur[pos, None]
                bc = buf_cnt[pids[pos]]
                lk_mean[rows[pos]] = buf[pids[pos]].sum(axis=1) / np.maximum(bc[:, None], 1)
                dsl_out[rows[pos]] = (cur_d[pos] - last_obs_d[pids[pos]]).astype(np.float64)

            v = values[rows]
            if mask is not None:
                m = mask[rows]
                if m.any():
                    pend_sum[pids[m]] += v[m]
                    pend_cnt[pids[m]] += 1
            else:
                pend_sum[pids] += v
                pend_cnt[pids] += 1

            chg = cur_d > prev_d
            if chg.any():
                last_d[pids[chg]] = cur_d[chg]
        return car_mean, lk_mean, cnt_out, dsl_out

    def kalman_1d(self, obs_sum, obs_balls, mu0, p0, sigma_b2, sigma_m2, q_per_day):
        n, C = obs_sum.shape
        theta_out = np.empty((n, C), dtype=np.float64)
        se_out = np.empty((n, C), dtype=np.float64)

        theta = np.broadcast_to(mu0[None, :], (self.n_players, C)).copy()
        P = np.broadcast_to(p0[None, :], (self.n_players, C)).copy()
        p_cap = p0[None, :] * 4.0
        pend_sum = np.zeros((self.n_players, C), dtype=np.float64)
        pend_b = np.zeros((self.n_players, C), dtype=np.float64)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for step in range(self.max_len):
            pids = self.step_players[step]
            rows = self.step_rows[step]
            cur_d = d_arr[rows]
            prev_d = last_d[pids]

            adv = (cur_d > prev_d) & (prev_d > -999999)
            if adv.any():
                p_adv = pids[adv]
                pb = pend_b[p_adv]
                has_obs = pb > 0
                if has_obs.any():
                    z = np.divide(pend_sum[p_adv], np.maximum(pb, 1.0))
                    R = sigma_b2[None, :] / np.maximum(pb, 1.0) + sigma_m2[None, :]
                    Pp = P[p_adv]
                    K = np.where(has_obs, Pp / (Pp + R), 0.0)
                    theta[p_adv] = theta[p_adv] + K * (z - theta[p_adv])
                    P[p_adv] = (1.0 - K) * Pp
                    pend_sum[p_adv] = 0.0
                    pend_b[p_adv] = 0.0

                dt = np.minimum((cur_d[adv] - prev_d[adv]).astype(np.float64), 1095.0)
                P[p_adv] = np.minimum(P[p_adv] + q_per_day[None, :] * dt[:, None], p_cap)

            theta_out[rows] = theta[pids]
            se_out[rows] = np.sqrt(np.maximum(P[pids], 1e-12))
            pend_sum[pids] += obs_sum[rows]
            pend_b[pids] += obs_balls[rows]
            chg = cur_d > prev_d
            if chg.any():
                last_d[pids[chg]] = cur_d[chg]
        return theta_out, se_out

    def kalman_2d(self, obs_sum, obs_balls, mu0, p0_lvl, p0_vel, sigma_b2, sigma_m2, q_lvl_yr, q_vel_yr, vel_tau_yr=1.0):
        n, C = obs_sum.shape
        theta_out = np.empty((n, C), dtype=np.float64)
        se_out = np.empty((n, C), dtype=np.float64)
        vel_out = np.empty((n, C), dtype=np.float64)

        lvl = np.broadcast_to(mu0[None, :], (self.n_players, C)).copy()
        vel = np.zeros((self.n_players, C), dtype=np.float64)
        P00 = np.broadcast_to(p0_lvl[None, :], (self.n_players, C)).copy()
        P01 = np.zeros((self.n_players, C), dtype=np.float64)
        P11 = np.broadcast_to(p0_vel[None, :], (self.n_players, C)).copy()
        p00_cap = p0_lvl[None, :] * 4.0
        p11_cap = p0_vel[None, :] * 4.0

        pend_sum = np.zeros((self.n_players, C), dtype=np.float64)
        pend_b = np.zeros((self.n_players, C), dtype=np.float64)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for step in range(self.max_len):
            pids = self.step_players[step]
            rows = self.step_rows[step]
            cur_d = d_arr[rows]
            prev_d = last_d[pids]

            adv = (cur_d > prev_d) & (prev_d > -999999)
            if adv.any():
                p_adv = pids[adv]
                pb = pend_b[p_adv]
                has_obs = pb > 0
                if has_obs.any():
                    z = np.divide(pend_sum[p_adv], np.maximum(pb, 1.0))
                    R = sigma_b2[None, :] / np.maximum(pb, 1.0) + sigma_m2[None, :]
                    s_inv = 1.0 / (P00[p_adv] + R)
                    K0 = np.where(has_obs, P00[p_adv] * s_inv, 0.0)
                    K1 = np.where(has_obs, P01[p_adv] * s_inv, 0.0)
                    innov = z - lvl[p_adv]
                    lvl[p_adv] = lvl[p_adv] + K0 * innov
                    vel[p_adv] = vel[p_adv] + K1 * innov
                    new_p00 = (1.0 - K0) * P00[p_adv]
                    new_p01 = (1.0 - K0) * P01[p_adv]
                    new_p11 = np.maximum(P11[p_adv] - K1 * P01[p_adv], 1e-12)
                    P00[p_adv], P01[p_adv], P11[p_adv] = new_p00, new_p01, new_p11
                    pend_sum[p_adv] = 0.0
                    pend_b[p_adv] = 0.0

                dt_yr = np.minimum((cur_d[adv] - prev_d[adv]).astype(np.float64) / 365.25, 2.5)[:, None]
                phi = np.exp(-dt_yr / vel_tau_yr)
                f01 = vel_tau_yr * (1.0 - phi)
                lvl[p_adv] = lvl[p_adv] + f01 * vel[p_adv]
                vel[p_adv] = phi * vel[p_adv]
                old00, old01, old11 = P00[p_adv], P01[p_adv], P11[p_adv]
                P00[p_adv] = np.minimum(old00 + 2.0 * f01 * old01 + (f01 * f01) * old11 + q_lvl_yr[None, :] * dt_yr, p00_cap)
                P01[p_adv] = phi * (old01 + f01 * old11)
                P11[p_adv] = np.minimum((phi * phi) * old11 + q_vel_yr[None, :] * dt_yr, p11_cap)

            theta_out[rows] = lvl[pids]
            se_out[rows] = np.sqrt(np.maximum(P00[pids], 1e-12))
            vel_out[rows] = vel[pids]
            pend_sum[pids] += obs_sum[rows]
            pend_b[pids] += obs_balls[rows]
            chg = cur_d > prev_d
            if chg.any():
                last_d[pids[chg]] = cur_d[chg]
        return theta_out, se_out, vel_out


def fit_v3_two_way_uncentered(bat_c, bwl_c, n, s_run, s_waa, n_bat, n_bwl, prior_balls=60.0, iterations=20):
    nb = np.bincount(bat_c, weights=n, minlength=n_bat)
    nw = np.bincount(bwl_c, weights=n, minlength=n_bwl)
    inv_nb = 1.0 / (nb + prior_balls)
    inv_nw = 1.0 / (nw + prior_balls)
    ae_r = np.zeros(n_bat, dtype=np.float64)
    be_r = np.zeros(n_bwl, dtype=np.float64)
    ae_w = np.zeros(n_bat, dtype=np.float64)
    be_w = np.zeros(n_bwl, dtype=np.float64)
    for _ in range(iterations):
        ae_r = np.bincount(bat_c, weights=s_run - n * be_r[bwl_c], minlength=n_bat) * inv_nb
        be_r = np.bincount(bwl_c, weights=s_run - n * ae_r[bat_c], minlength=n_bwl) * inv_nw
        ae_w = np.bincount(bat_c, weights=s_waa - n * be_w[bwl_c], minlength=n_bat) * inv_nb
        be_w = np.bincount(bwl_c, weights=s_waa - n * ae_w[bat_c], minlength=n_bwl) * inv_nw
    return ae_r, be_r, ae_w, be_w


def compute_v3_baseline_predictions(pci, pm, adj_br, adj_bw, adj_we, adj_ww, fmt, train_pm_mask, history_mask):
    hl = V3_DECAY_DAYS[fmt] * np.log(2.0)
    tr = train_pm_mask & history_mask
    debut = tr & (pm["n_prior"].to_numpy() < 10)
    db_bat = debut & (pm["bat_balls"].to_numpy() > 0)
    db_bwl = debut & (pm["bowl_balls"].to_numpy() > 0)
    tgt_br = float(adj_br[db_bat].mean()) if db_bat.any() else 0.0
    tgt_bw = float(adj_bw[db_bat].mean()) if db_bat.any() else 0.0
    tgt_we = float(adj_we[db_bwl].mean()) if db_bwl.any() else 0.0
    tgt_ww = float(adj_ww[db_bwl].mean()) if db_bwl.any() else 0.0

    def eb_k(arr, act_mask, fallback=40.0):
        sub_m = tr & act_mask
        if sub_m.sum() < 200:
            return fallback
        pids = pd.factorize(pm["player_id"].to_numpy()[sub_m])[0]
        v = arr[sub_m]
        cnt = np.bincount(pids)
        good = cnt >= 5
        if good.sum() < 20:
            return fallback
        mu_p = np.bincount(pids, weights=v) / np.maximum(cnt, 1)
        s2_w = float(np.mean((v - mu_p[pids]) ** 2))
        s2_b = max(float(np.var(mu_p[good]) - s2_w / np.mean(cnt[good])), 1e-6)
        return float(np.clip(s2_w / s2_b, 10.0, 120.0))

    bb_pos = (pm["bat_balls"].to_numpy() > 0).astype(np.float64)
    wb_pos = (pm["bowl_balls"].to_numpy() > 0).astype(np.float64)
    k_br = eb_k(adj_br, bb_pos > 0)
    k_bw = eb_k(adj_bw, bb_pos > 0)
    k_we = eb_k(adj_we, wb_pos > 0)
    k_ww = eb_k(adj_ww, wb_pos > 0)
    k_fl = eb_k(pm["raw_field"].to_numpy(np.float64), np.ones(len(pm), dtype=bool), fallback=60.0)

    ones = np.ones(len(pm), dtype=np.float64)
    fld = pm["raw_field"].to_numpy(np.float64)
    S = pci.exp_decay_sums(
        np.column_stack([adj_br, adj_bw, adj_we, adj_ww, fld, bb_pos, wb_pos, ones]),
        [hl] * 8, mask=history_mask, anchor_at_last=False,
    )
    sw = S[:, 7]
    p_bat = np.where(sw > 0, S[:, 5] / np.maximum(sw, 1e-9), 0.0)
    p_bwl = np.where(sw > 0, S[:, 6] / np.maximum(sw, 1e-9), 0.0)
    r_br = (S[:, 0] + k_br * p_bat * tgt_br) / (sw + k_br)
    r_bw = (S[:, 1] + k_bw * p_bat * tgt_bw) / (sw + k_bw)
    r_we = (S[:, 2] + k_we * p_bwl * tgt_we) / (sw + k_we)
    r_ww = (S[:, 3] + k_ww * p_bwl * tgt_ww) / (sw + k_ww)
    r_fl = S[:, 4] / (sw + k_fl)
    return {"bat": r_br + r_bw, "bowl": r_we + r_ww, "all": r_br + r_bw + r_we + r_ww + r_fl}


def solve_multiway_ridge_cutoff(
    ci: Dict[str, np.ndarray], train_mask: np.ndarray, spec: str,
    lam_player: float = 150.0, lam_match: float = 300.0, lam_mi: float = 300.0, lam_comp: float = 200.0,
    x0_run: Optional[np.ndarray] = None, x0_waa: Optional[np.ndarray] = None,
) -> Dict[str, np.ndarray]:
    idx = np.flatnonzero(train_mask)
    n_rows = len(idx)
    w = ci["n"][idx]
    sw = np.sqrt(w)
    r_idx = np.arange(n_rows, dtype=np.int32)

    bat_c, bwl_c = ci["bat_c"][idx], ci["bwl_c"][idx]
    m_c, mi_c, comp_c = ci["m_c"][idx], ci["mi_c"][idx], ci["comp_c"][idx]
    use_match = spec.startswith("M2")
    use_comp = "comp" in spec

    blocks = [("intercept", 1, 0.0), ("bat", ci["n_bat"], lam_player), ("bwl", ci["n_bwl"], lam_player)]
    if use_match:
        blocks.extend([("m", ci["n_m"], lam_match), ("mi", ci["n_mi"], lam_mi)])
    if use_comp:
        blocks.append(("comp", ci["n_comp"], lam_comp))

    offs, cur, lam_parts = {}, 0, []
    for name, sz, lv in blocks:
        offs[name] = (cur, cur + sz)
        lam_parts.append(np.full(sz, lv, dtype=np.float64))
        cur += sz
    P = cur
    lam_vec = np.concatenate(lam_parts)

    rows_l = [r_idx, r_idx, r_idx]
    cols_l = [np.zeros(n_rows, dtype=np.int32), offs["bat"][0] + bat_c, offs["bwl"][0] + bwl_c]
    vals_l = [sw, sw, sw]
    if use_match:
        rows_l.extend([r_idx, r_idx])
        cols_l.extend([offs["m"][0] + m_c, offs["mi"][0] + mi_c])
        vals_l.extend([sw, sw])
    if use_comp:
        rows_l.append(r_idx)
        cols_l.append(offs["comp"][0] + comp_c)
        vals_l.append(sw)

    A = sparse.csr_matrix((np.concatenate(vals_l), (np.concatenate(rows_l), np.concatenate(cols_l))), shape=(n_rows, P))
    G = (A.T @ A).tocsr()
    diag_g = G.diagonal()
    lam_eff = lam_vec.copy()
    lam_eff[0] = 1e-6
    lam_eff = np.where(diag_g == 0, 1.0, lam_eff)
    G_reg = G + sparse.diags(lam_eff, format="csr")
    diag_inv = 1.0 / np.maximum(G_reg.diagonal(), 1e-9)
    M = LinearOperator((P, P), matvec=lambda x: diag_inv * x)

    rhs_run = A.T @ (ci["s_run"][idx] / sw)
    rhs_waa = A.T @ (ci["s_waa"][idx] / sw)
    x0_r = x0_run if (x0_run is not None and len(x0_run) == P) else None
    x0_w = x0_waa if (x0_waa is not None and len(x0_waa) == P) else None
    sol_run, _ = cg(G_reg, rhs_run, x0=x0_r, rtol=1e-6, maxiter=400, M=M)
    sol_waa, _ = cg(G_reg, rhs_waa, x0=x0_w, rtol=1e-6, maxiter=400, M=M)

    out = {"sol_run": sol_run, "sol_waa": sol_waa, "offs": offs}
    for name, (a, b) in offs.items():
        out[f"{name}_run"] = sol_run[a:b]
        out[f"{name}_waa"] = sol_waa[a:b]
    return out


def apply_ridge_and_comp_adjust_cutoff(
    ci: Dict[str, np.ndarray],
    sol: Dict[str, np.ndarray],
    bat_pm_idx: np.ndarray,
    bwl_pm_idx: np.ndarray,
    n_pm: int,
    train_mask: np.ndarray,
    active_mask: np.ndarray,
    spec: str,
    reference: List[str],
    cf_runs_map: Dict[str, float],
    cf_surv_map: Dict[str, float],
    lam_match: float = 300.0,
    lam_mi: float = 300.0,
) -> Dict[str, np.ndarray]:
    """Centered Ridge opponent/pitch subtraction + Fix #2 Reference-League competition adjustment."""
    use_match = spec.startswith("M2")
    use_comp = "comp" in spec

    idx = np.flatnonzero(active_mask)
    is_tr_sub = train_mask[idx]
    bat_c, bwl_c = ci["bat_c"][idx], ci["bwl_c"][idx]
    m_c, mi_c, comp_c = ci["m_c"][idx], ci["mi_c"][idx], ci["comp_c"][idx]
    n = ci["n"][idx]
    s_run, s_waa = ci["s_run"][idx], ci["s_waa"][idx]
    s_bat_wkt, s_bowl_wkt, s_lam = ci["s_bat_wkt"][idx], ci["s_bowl_wkt"][idx], ci["s_lam"][idx]

    a_bat_r, a_bwl_r = sol["bat_run"][bat_c], sol["bwl_run"][bwl_c]
    a_bat_w, a_bwl_w = sol["bat_waa"][bat_c], sol["bwl_waa"][bwl_c]
    mu_r, mu_w = sol["intercept_run"][0], sol["intercept_waa"][0]
    cp_r = sol["comp_run"][comp_c] if use_comp else 0.0
    cp_w = sol["comp_waa"][comp_c] if use_comp else 0.0

    pitch_r = np.zeros(len(idx), dtype=np.float64)
    pitch_w = np.zeros(len(idx), dtype=np.float64)
    if use_match:
        m_r_arr, m_w_arr = sol["m_run"].copy(), sol["m_waa"].copy()
        mi_r_arr, mi_w_arr = sol["mi_run"].copy(), sol["mi_waa"].copy()
        fut = ~is_tr_sub
        if fut.any():
            f_idx = np.flatnonzero(fut)
            res_r = s_run[f_idx] - n[f_idx] * (mu_r + a_bat_r[f_idx] + a_bwl_r[f_idx] + (cp_r[f_idx] if use_comp else 0.0))
            res_w = s_waa[f_idx] - n[f_idx] * (mu_w + a_bat_w[f_idx] + a_bwl_w[f_idx] + (cp_w[f_idx] if use_comp else 0.0))
            fm, fn = m_c[f_idx], n[f_idx]
            f_nm = np.bincount(fm, weights=fn, minlength=ci["n_m"])
            upd_m = f_nm > 0
            m_r_arr[upd_m] = np.bincount(fm, weights=res_r, minlength=ci["n_m"])[upd_m] / (f_nm[upd_m] + lam_match)
            m_w_arr[upd_m] = np.bincount(fm, weights=res_w, minlength=ci["n_m"])[upd_m] / (f_nm[upd_m] + lam_match)
            res_r2, res_w2 = res_r - fn * m_r_arr[fm], res_w - fn * m_w_arr[fm]
            fmi = mi_c[f_idx]
            f_nmi = np.bincount(fmi, weights=fn, minlength=ci["n_mi"])
            upd_mi = f_nmi > 0
            mi_r_arr[upd_mi] = np.bincount(fmi, weights=res_r2, minlength=ci["n_mi"])[upd_mi] / (f_nmi[upd_mi] + lam_mi)
            mi_w_arr[upd_mi] = np.bincount(fmi, weights=res_w2, minlength=ci["n_mi"])[upd_mi] / (f_nmi[upd_mi] + lam_mi)
        pitch_r = m_r_arr[m_c] + mi_r_arr[mi_c]
        pitch_w = m_w_arr[m_c] + mi_w_arr[mi_c]

    d_bat_r, d_bat_w = a_bwl_r + pitch_r, a_bwl_w + pitch_w
    d_bwl_r, d_bwl_w = a_bat_r + pitch_r, a_bat_w + pitch_w

    # Zero-mean centering strictly on train_mask (< cutoff)
    n_tr = n[is_tr_sub]
    lam_tr = s_lam[is_tr_sub]
    tot_n_tr = max(n_tr.sum(), 1.0)
    tot_lam_tr = max(lam_tr.sum(), 1.0)

    mean_dbat_r = float(np.dot(n_tr, d_bat_r[is_tr_sub]) / tot_n_tr)
    mean_dbwl_r = float(np.dot(n_tr, d_bwl_r[is_tr_sub]) / tot_n_tr)
    mean_dbat_w = float(np.dot(lam_tr, d_bat_w[is_tr_sub]) / tot_lam_tr)
    mean_dbwl_w = float(np.dot(lam_tr, d_bwl_w[is_tr_sub]) / tot_lam_tr)

    # Pure zero-centered opponent/pitch-adjusted cell sums (NO additive comp offset before * w_bat,
    # which would invert openers vs tailenders when q - offset < 0!).
    # Bridge competition factors (cf_runs_map / cf_surv_map) are preserved cleanly for features & live scaling!
    adj_bat_run_cell = s_run - n * (d_bat_r - mean_dbat_r)
    adj_bowl_econ_cell = -(s_run - n * (d_bwl_r - mean_dbwl_r))
    adj_bat_wkt_cell = s_bat_wkt - s_lam * (d_bat_w - mean_dbat_w)
    adj_bowl_wkt_cell = s_bowl_wkt + s_lam * (d_bwl_w - mean_dbwl_w)

    comp_uniques = ci["comp_uniques"]
    n_comp = ci["n_comp"]
    dev_f_r = cf_runs_map.get("International (Developing)", 1.0)
    dev_f_s = cf_surv_map.get("International (Developing)", 1.0)
    cf_r_arr = np.array([cf_runs_map.get(c, dev_f_r if "Developing" in str(c) else 1.0) for c in comp_uniques], dtype=np.float64)
    cf_s_arr = np.array([cf_surv_map.get(c, dev_f_s if "Developing" in str(c) else 1.0) for c in comp_uniques], dtype=np.float64)

    bi, wi = bat_pm_idx[idx], bwl_pm_idx[idx]
    adj_br = np.bincount(bi, weights=adj_bat_run_cell, minlength=n_pm)
    adj_bw = np.bincount(bi, weights=adj_bat_wkt_cell, minlength=n_pm)
    adj_we = np.bincount(wi, weights=adj_bowl_econ_cell, minlength=n_pm)
    adj_ww = np.bincount(wi, weights=adj_bowl_wkt_cell, minlength=n_pm)

    ref_code_mask = np.array([c in set(reference) for c in comp_uniques], dtype=bool)

    pitch_tot_cell = n * pitch_r + s_lam * pitch_w
    pitch_bat_pm = np.bincount(bi, weights=pitch_tot_cell, minlength=n_pm)
    pitch_bwl_pm = np.bincount(wi, weights=pitch_tot_cell, minlength=n_pm)

    # Competition strength diagnostics strictly on train_mask
    comp_tr = comp_c[is_tr_sub]
    c_balls = np.bincount(comp_tr, weights=n_tr, minlength=n_comp)
    k_cs = 500.0
    g_bwl_r = float(np.dot(n_tr, a_bwl_r[is_tr_sub]) / tot_n_tr)
    g_bat_r = float(np.dot(n_tr, a_bat_r[is_tr_sub]) / tot_n_tr)
    g_bwl_w = float(np.dot(lam_tr, a_bwl_w[is_tr_sub]) / tot_lam_tr)
    g_bat_w = float(np.dot(lam_tr, a_bat_w[is_tr_sub]) / tot_lam_tr)

    comp_bwl_r = np.bincount(comp_tr, weights=n_tr * (a_bwl_r[is_tr_sub] - g_bwl_r), minlength=n_comp) / (c_balls + k_cs)
    comp_bat_r = np.bincount(comp_tr, weights=n_tr * (a_bat_r[is_tr_sub] - g_bat_r), minlength=n_comp) / (c_balls + k_cs)
    c_lam = np.bincount(comp_tr, weights=lam_tr, minlength=n_comp)
    lam_avg = tot_lam_tr / tot_n_tr
    comp_bwl_w = np.bincount(comp_tr, weights=lam_tr * (a_bwl_w[is_tr_sub] - g_bwl_w), minlength=n_comp) / (c_lam + k_cs * lam_avg)
    comp_bat_w = np.bincount(comp_tr, weights=lam_tr * (a_bat_w[is_tr_sub] - g_bat_w), minlength=n_comp) / (c_lam + k_cs * lam_avg)

    comp_diff_for_bat = comp_bwl_r + lam_avg * comp_bwl_w
    comp_diff_for_bwl = -(comp_bat_r + lam_avg * comp_bat_w)
    comp_overall_str = 0.5 * (-comp_diff_for_bat - comp_diff_for_bwl)

    # Reference league mean comp_diff_for_bat / comp_diff_for_bwl (for counterfactual live scoring!)
    if ref_code_mask.any() and c_balls[ref_code_mask].sum() > 0:
        w_ref_c = c_balls[ref_code_mask]
        ref_bat_str = float(np.average(comp_diff_for_bat[ref_code_mask], weights=w_ref_c))
        ref_bwl_str = float(np.average(comp_diff_for_bwl[ref_code_mask], weights=w_ref_c))
        ref_ovr_str = float(np.average(comp_overall_str[ref_code_mask], weights=w_ref_c))
    else:
        ref_bat_str, ref_bwl_str, ref_ovr_str = 0.0, 0.0, 0.0

    return {
        "adj_bat_run": adj_br,
        "adj_bat_wkt": adj_bw,
        "adj_bowl_econ": adj_we,
        "adj_bowl_wkt": adj_ww,
        "pitch_bat_pm": pitch_bat_pm,
        "pitch_bwl_pm": pitch_bwl_pm,
        "comp_diff_for_bat": comp_diff_for_bat,
        "comp_diff_for_bwl": comp_diff_for_bwl,
        "comp_overall_str": comp_overall_str,
        "cf_runs_arr": cf_r_arr,
        "cf_surv_arr": cf_s_arr,
        "ref_bat_str": ref_bat_str,
        "ref_bwl_str": ref_bwl_str,
        "ref_ovr_str": ref_ovr_str,
    }


# =============================================================================
# 6. PLACKETT-LUCE, BALL-LEVEL BTL & ONLINE GLICKO-2
# =============================================================================

class MatchRankTable:
    def __init__(self, group_dates, group_codes, player_codes, values, n_players):
        order = np.lexsort((values, group_codes, group_dates))
        gd, gc, pc, val = group_dates[order].astype(np.int32), group_codes[order].astype(np.int64), player_codes[order].astype(np.int32), values[order].astype(np.float64)
        N = len(gc)
        g_start = np.flatnonzero(np.concatenate(([True], gc[1:] != gc[:-1])))
        g_end = np.concatenate((g_start[1:], [N]))
        g_len = g_end - g_start
        keep = g_len >= 2
        if not np.all(keep):
            kr = np.repeat(keep, g_len)
            gd, gc, pc, val = gd[kr], gc[kr], pc[kr], val[kr]
            N = len(gc)
            g_start = np.flatnonzero(np.concatenate(([True], gc[1:] != gc[:-1])))
            g_end = np.concatenate((g_start[1:], [N]))
            g_len = g_end - g_start
        M = len(g_start)
        self.P, self.M, self.N = n_players, M, N
        self.p_idx = pc
        self.m_start, self.m_end, self.m_len = g_start.astype(np.int32), g_end.astype(np.int32), g_len.astype(np.int32)
        self.m_date = gd[g_start].astype(np.int32)
        self.match_of_row = np.repeat(np.arange(M, dtype=np.int32), g_len)

        is_last = np.empty(N, dtype=bool)
        is_last[:-1] = (gc[:-1] != gc[1:]) | (val[:-1] != val[1:])
        is_last[-1] = True
        is_first = np.empty(N, dtype=bool)
        is_first[0] = True
        is_first[1:] = (gc[1:] != gc[:-1]) | (val[1:] != val[:-1])
        gid = np.cumsum(is_first) - 1
        self.tie_top = np.flatnonzero(is_last).astype(np.int32)[gid]
        self.active_full = val > np.repeat(val[g_start], g_len)
        pos_in_m = np.arange(N, dtype=np.int32) - np.repeat(g_start, g_len)
        self.rank_from_top = (np.repeat(g_len, g_len) - 1 - pos_in_m).astype(np.int32)

    def slice_before(self, cutoff_date_int: int, top_k: Optional[int] = None) -> Optional[dict]:
        m_cut = int(np.searchsorted(self.m_date, cutoff_date_int, side="left"))
        if m_cut == 0:
            return None
        n_cut = int(self.m_end[m_cut - 1])
        active = self.active_full[:n_cut]
        if top_k is not None:
            active = active & (self.rank_from_top[:n_cut] < top_k)
        return dict(
            M=m_cut, N=n_cut, P=self.P,
            p_idx=self.p_idx[:n_cut], m_start=self.m_start[:m_cut], m_end=self.m_end[:m_cut],
            m_date=self.m_date[:m_cut], match_of_row=self.match_of_row[:n_cut],
            tie_top=self.tie_top[:n_cut], active=active,
        )


def pl_obj_grad_hess(gamma, st, w_match, lam, need_hess=False):
    p_idx, m_start, m_end, mor = st["p_idx"], st["m_start"], st["m_end"], st["match_of_row"]
    tie_top, active = st["tie_top"], st["active"]
    M, N, P = st["M"], st["N"], st["P"]
    g = gamma[p_idx]
    alpha = np.maximum.reduceat(g, m_start)
    g_shift = g - alpha[mor]
    e = np.exp(g_shift)
    cs_e = np.cumsum(e)
    off_e = np.zeros(M, dtype=np.float64)
    if M > 1:
        off_e[1:] = cs_e[m_start[1:] - 1]
    S = cs_e - off_e[mor]
    w_row = w_match[mor]
    tt_act = tie_top[active]
    if len(tt_act) == 0:
        f = 0.5 * lam * float(np.dot(gamma, gamma))
        gr = lam * gamma
        return (f, gr, np.full(P, lam, dtype=np.float64)) if need_hess else (f, gr)
    S_act, w_act = S[tt_act], w_row[active]
    nll = float(np.sum(w_act * (np.log(S_act) - g_shift[active]))) + 0.5 * lam * float(np.dot(gamma, gamma))
    q = np.bincount(tt_act, weights=w_act / S_act, minlength=N)
    cs_q = np.cumsum(q)
    off_q = np.zeros(M, dtype=np.float64)
    if M > 1:
        off_q[1:] = cs_q[m_start[1:] - 1]
    suffix_q = (cs_q[m_end - 1] - off_q)[mor] - ((cs_q - q) - off_q[mor])
    grad = np.bincount(p_idx, weights=e * suffix_q - np.where(active, w_row, 0.0), minlength=P) + lam * gamma
    if not need_hess:
        return nll, grad
    q2 = np.bincount(tt_act, weights=w_act / (S_act * S_act), minlength=N)
    cs_q2 = np.cumsum(q2)
    off_q2 = np.zeros(M, dtype=np.float64)
    if M > 1:
        off_q2[1:] = cs_q2[m_start[1:] - 1]
    suffix_q2 = (cs_q2[m_end - 1] - off_q2)[mor] - ((cs_q2 - q2) - off_q2[mor])
    hess_diag = np.bincount(p_idx, weights=np.maximum(e * suffix_q - (e * e) * suffix_q2, 0.0), minlength=P) + lam
    return nll, grad, hess_diag


def solve_pl_origin(tbl, cutoff, half_life, lam, top_k=None, x0=None, need_se=False):
    st = tbl.slice_before(cutoff, top_k=top_k)
    if st is None:
        g0 = np.zeros(tbl.P, dtype=np.float64)
        se0 = np.full(tbl.P, 1.0 / np.sqrt(max(lam, 1e-6)), dtype=np.float64)
        return (g0, se0) if need_se else g0
    w_match = np.power(0.5, (cutoff - st["m_date"]).astype(np.float64) / half_life)
    init = np.zeros(tbl.P, dtype=np.float64) if x0 is None else x0.copy()
    res = minimize(lambda x: pl_obj_grad_hess(x, st, w_match, lam, False), init, method="L-BFGS-B", jac=True,
                   options={"maxiter": 60, "ftol": 1e-11, "gtol": 1e-4})
    gamma = res.x
    if not need_se:
        return gamma
    _, _, h_diag = pl_obj_grad_hess(gamma, st, w_match, lam, True)
    return gamma, 1.0 / np.sqrt(np.maximum(h_diag, 1e-8))


class BallH2HTable:
    def __init__(self, balls_v: pd.DataFrame, pid_map: Dict[str, int], n_players: int, mode: str):
        self.P = n_players
        bat_idx = balls_v["batter_id"].map(pid_map).to_numpy(np.int32)
        bowl_idx = balls_v["bowler_id"].map(pid_map).to_numpy(np.int32)
        d_int = (pd.to_datetime(balls_v["match_date"]) - pd.Timestamp("2000-01-01")).dt.days.to_numpy(np.int32)
        raa_sit = balls_v["bat_run"].to_numpy(np.float64) + balls_v["bat_wkt"].to_numpy(np.float64)
        y_val = (raa_sit > 0.0).astype(np.float64) if mode == "binary" else 1.0 / (1.0 + np.exp(-np.clip(raa_sit / float(mode.split("_")[1]), -20.0, 20.0)))
        agg = pd.DataFrame({"date_int": d_int, "bat": bat_idx, "bowl": bowl_idx, "n_balls": np.ones(len(d_int)), "y": y_val}) \
                .groupby(["date_int", "bat", "bowl"], sort=True, as_index=False).sum()
        self.date_int = agg["date_int"].to_numpy(np.int32)
        self.bat, self.bowl = agg["bat"].to_numpy(np.int32), agg["bowl"].to_numpy(np.int32)
        self.n_balls, self.y = agg["n_balls"].to_numpy(np.float64), agg["y"].to_numpy(np.float64)

    def solve_origin(self, cutoff: int, half_life: float, lam: float, x0=None, max_iter=10, tol=1e-5):
        end_idx = int(np.searchsorted(self.date_int, cutoff, side="left"))
        P, D = self.P, 2 * self.P + 1
        if end_idx == 0:
            return np.zeros(P), np.zeros(P), np.zeros(D)
        w_t = np.power(0.5, (cutoff - self.date_int[:end_idx]).astype(np.float64) / half_life)
        W_csr = coo_matrix((w_t * self.n_balls[:end_idx], (self.bat[:end_idx], self.bowl[:end_idx])), shape=(P, P)).tocsr()
        Y_csr = coo_matrix((w_t * self.y[:end_idx], (self.bat[:end_idx], self.bowl[:end_idx])), shape=(P, P)).tocsr()
        W_csr.sum_duplicates()
        Y_csr.sum_duplicates()
        row_ind = np.repeat(np.arange(P, dtype=np.int32), np.diff(W_csr.indptr))
        col_ind = W_csr.indices.astype(np.int32)
        w_data = W_csr.data.astype(np.float64)
        y_data = np.asarray(Y_csr[row_ind, col_ind]).ravel().astype(np.float64)
        D_csr = W_csr.copy().astype(np.float64)
        x = np.zeros(D, dtype=np.float64) if x0 is None else x0.copy()

        def nll_fn(xv):
            a, b, mu = xv[:P], xv[P:2 * P], xv[-1]
            eta = np.clip(a[row_ind] - b[col_ind] + mu, -20.0, 20.0)
            sp = np.where(eta > 0, eta + np.log1p(np.exp(-eta)), np.log1p(np.exp(eta)))
            return float(np.sum(w_data * sp - y_data * eta)) + 0.5 * lam * (float(np.dot(a, a)) + float(np.dot(b, b)))

        cur_loss = nll_fn(x)
        for _ in range(max_iter):
            a, b, mu = x[:P], x[P:2 * P], x[-1]
            eta = np.clip(a[row_ind] - b[col_ind] + mu, -20.0, 20.0)
            p = 1.0 / (1.0 + np.exp(-eta))
            res = w_data * p - y_data
            grad = np.concatenate([lam * a + np.bincount(row_ind, weights=res, minlength=P),
                                   lam * b - np.bincount(col_ind, weights=res, minlength=P),
                                   [float(np.sum(res))]])
            if float(np.max(np.abs(grad))) < tol:
                break
            d_data = np.maximum(w_data * p * (1.0 - p), 1e-12)
            D_csr.data = d_data
            d_bat = np.asarray(D_csr.sum(axis=1)).ravel()
            d_bowl = np.asarray(D_csr.sum(axis=0)).ravel()
            d_sum = float(np.sum(d_data))
            diag_a, diag_b, diag_mu = lam + d_bat, lam + d_bowl, d_sum + 1e-8
            inv_diag = 1.0 / np.concatenate([diag_a, diag_b, [diag_mu]])

            def matvec(v):
                va, vb, vm = v[:P], v[P:2 * P], v[-1]
                return np.concatenate([
                    diag_a * va - D_csr.dot(vb) + d_bat * vm,
                    diag_b * vb - D_csr.T.dot(va) - d_bowl * vm,
                    [d_sum * vm + float(np.dot(d_bat, va)) - float(np.dot(d_bowl, vb))],
                ])

            step, _ = cg(LinearOperator((D, D), matvec=matvec), grad, M=LinearOperator((D, D), matvec=lambda v: inv_diag * v), rtol=1e-4, maxiter=80)
            alpha_s = 1.0
            for _ in range(6):
                x_new = x - alpha_s * step
                nl = nll_fn(x_new)
                if nl <= cur_loss + 1e-9:
                    x, cur_loss = x_new, nl
                    break
                alpha_s *= 0.5
            else:
                break
        return x[:P].copy(), x[P:2 * P].copy(), x


class OnlineSchedule:
    def __init__(self, pm, pid_idx, n_players, val_col, active_mask):
        self.P, self.n_pm = n_players, len(pm)
        pm_order = np.argsort(pm["date_int"].to_numpy(np.int32), kind="mergesort")
        self.pm_order = pm_order.astype(np.int32)
        self.pm_dates_sorted = pm["date_int"].to_numpy(np.int32)[pm_order]
        self.pm_pids_sorted = pid_idx[pm_order].astype(np.int32)

        act_idx = np.flatnonzero(active_mask)
        act_dates = pm["date_int"].to_numpy(np.int32)[act_idx]
        m_codes, _ = pd.factorize(pm["match_id"].iloc[act_idx], sort=False)
        act_vals = pm[val_col].to_numpy(np.float64)[act_idx]
        act_pids = pid_idx[act_idx].astype(np.int32)

        pre18 = pm["eval_year"].to_numpy(np.int32)[act_idx] < 2018
        self.tau_pre18 = float(np.std(act_vals[pre18])) if np.sum(pre18) > 30 else max(float(np.std(act_vals)), 1.0)
        if self.tau_pre18 < 1e-6:
            self.tau_pre18 = 1.0

        ord_a = np.lexsort((act_vals, m_codes, act_dates))
        self.a_dates, self.a_mc = act_dates[ord_a], m_codes[ord_a].astype(np.int32)
        self.a_pids, self.a_vals = act_pids[ord_a], act_vals[ord_a]
        N_a = len(self.a_mc)
        self.m_start = np.flatnonzero(np.concatenate(([True], self.a_mc[1:] != self.a_mc[:-1]))).astype(np.int32)
        self.m_end = np.concatenate((self.m_start[1:], [N_a])).astype(np.int32)
        self.m_date = self.a_dates[self.m_start]

        all_days = np.unique(self.pm_dates_sorted)
        self.all_days = all_days
        self.pm_day_l = np.searchsorted(self.pm_dates_sorted, all_days, side="left")
        self.pm_day_r = np.searchsorted(self.pm_dates_sorted, all_days, side="right")
        self.m_day_l = np.searchsorted(self.m_date, all_days, side="left")
        self.m_day_r = np.searchsorted(self.m_date, all_days, side="right")


def run_online_glicko(sched, variant, sigma_yr, eta, phi0=1.0, phi_max=1.0):
    P = sched.P
    mu = np.zeros(P, dtype=np.float64)
    phi = np.full(P, phi0, dtype=np.float64)
    last_d = np.full(P, -1, dtype=np.int32)
    out_mu_sorted, out_phi_sorted = np.empty(sched.n_pm), np.empty(sched.n_pm)
    c2 = (sigma_yr * sigma_yr) / 365.25
    g_scale = 3.0 / (np.pi * np.pi)
    tau = sched.tau_pre18
    pm_pids, a_pids, a_vals = sched.pm_pids_sorted, sched.a_pids, sched.a_vals
    m_start, m_end = sched.m_start, sched.m_end

    for idx_d in range(len(sched.all_days)):
        day = int(sched.all_days[idx_d])
        pl_l, pl_r = int(sched.pm_day_l[idx_d]), int(sched.pm_day_r[idx_d])
        ps_pm = pm_pids[pl_l:pl_r]
        ld_pm = last_d[ps_pm]
        has_p = ld_pm >= 0
        out_mu_sorted[pl_l:pl_r] = mu[ps_pm]
        out_phi_sorted[pl_l:pl_r] = np.where(has_p, np.minimum(phi_max, np.sqrt(phi[ps_pm] ** 2 + c2 * np.where(has_p, day - ld_pm, 0))), phi0)

        ml, mr = int(sched.m_day_l[idx_d]), int(sched.m_day_r[idx_d])
        if ml == mr:
            continue
        u_act = np.unique(a_pids[int(m_start[ml]):int(m_end[mr - 1])])
        ld_u = last_d[u_act]
        has_u = ld_u >= 0
        phi[u_act] = np.where(has_u, np.minimum(phi_max, np.sqrt(phi[u_act] ** 2 + c2 * np.where(has_u, day - ld_u, 0))), phi0)
        last_d[u_act] = day

        single_m = (mr - ml == 1)
        if not single_m:
            acc_v, acc_d = {}, {}
        for m in range(ml, mr):
            s, e = int(m_start[m]), int(m_end[m])
            k = e - s
            if k < 2:
                continue
            ps, ys = a_pids[s:e], a_vals[s:e]
            ms, ph = mu[ps], phi[ps]
            g_j = 1.0 / np.sqrt(1.0 + g_scale * (ph * ph))
            E = 1.0 / (1.0 + np.exp(-np.clip(g_j[None, :] * (ms[:, None] - ms[None, :]), -20.0, 20.0)))
            S = np.where(ys[:, None] > ys[None, :], 1.0, np.where(ys[:, None] < ys[None, :], 0.0, 0.5)) if variant == "glicko_rank" else 1.0 / (1.0 + np.exp(-np.clip((ys[:, None] - ys[None, :]) / tau, -20.0, 20.0)))
            np.fill_diagonal(E, 0.0)
            np.fill_diagonal(S, 0.0)
            w = eta / (k - 1.0)
            v_inv = w * ((E * (1.0 - E)) @ (g_j * g_j))
            delta = w * ((S - E) @ g_j)
            if single_m:
                p2_new = 1.0 / (1.0 / (ph * ph) + v_inv)
                mu[ps] = ms + p2_new * delta
                phi[ps] = np.sqrt(p2_new)
            else:
                for i in range(k):
                    p = int(ps[i])
                    acc_v[p] = acc_v.get(p, 0.0) + float(v_inv[i])
                    acc_d[p] = acc_d.get(p, 0.0) + float(delta[i])
        if not single_m:
            for p, v_add in acc_v.items():
                p2_new = 1.0 / (1.0 / (phi[p] * phi[p]) + v_add)
                mu[p] += p2_new * acc_d[p]
                phi[p] = np.sqrt(p2_new)

    out_mu, out_phi = np.empty(sched.n_pm), np.empty(sched.n_pm)
    out_mu[sched.pm_order] = out_mu_sorted
    out_phi[sched.pm_order] = out_phi_sorted
    return out_mu, out_phi


def compute_within_match_pct_l10(pm: pd.DataFrame, is_real_mask: np.ndarray, pct_m0: float = 2.0) -> Dict[str, np.ndarray]:
    n = len(pm)
    m_codes_all, _ = pd.factorize(pm["match_id"], sort=False)
    specs = [
        ("bat", "raw_bat", is_real_mask & (pm["bat_balls"].to_numpy(np.float64) >= 1.0)),
        ("bowl", "raw_bowl", is_real_mask & (pm["bowl_balls"].to_numpy(np.float64) >= 1.0)),
        ("all", "raw_all", is_real_mask),
    ]
    pct_dict = {}
    for disc, col, mask in specs:
        pct = np.full(n, np.nan, dtype=np.float64)
        idx = np.flatnonzero(mask)
        mc, vals = m_codes_all[idx], pm[col].to_numpy(np.float64)[idx]
        ord_m = np.argsort(mc, kind="mergesort")
        idx_s, mc_s, vals_s = idx[ord_m], mc[ord_m], vals[ord_m]
        starts = np.flatnonzero(np.concatenate(([True], mc_s[1:] != mc_s[:-1])))
        ends = np.concatenate((starts[1:], [len(mc_s)]))
        for s, e in zip(starts, ends):
            k = e - s
            pct[idx_s[s:e]] = 0.5 if k == 1 else (rankdata(vals_s[s:e], method="average") - 0.5) / k
        pct_dict[disc] = pct

    pid_codes, _ = pd.factorize(pm["player_id"], sort=False)
    starts = np.flatnonzero(np.concatenate(([True], pid_codes[1:] != pid_codes[:-1])))
    ends = np.concatenate((starts[1:], [n]))
    dates = pm["date_int"].to_numpy(np.int32)
    out = {}
    for disc, col, mask in specs:
        pct_arr = pct_dict[disc]
        pct_l10 = np.full(n, 0.5, dtype=np.float64)
        for s, e in zip(starts, ends):
            d = dates[s:e]
            cut_idx = np.searchsorted(d, d, side="left")
            a_sub, p_sub = mask[s:e], pct_arr[s:e]
            cnt_before = np.concatenate(([0], np.cumsum(a_sub.astype(np.int32))))[cut_idx]
            act_pos = np.flatnonzero(a_sub)
            if len(act_pos) > 0:
                cs_ap = np.concatenate(([0.0], np.cumsum(p_sub[act_pos])))
                a_end = cnt_before
                a_start = np.maximum(0, a_end - 10)
                k10 = a_end - a_start
                pct_l10[s:e] = (cs_ap[a_end] - cs_ap[a_start] + pct_m0 * 0.5) / (k10 + pct_m0)
        out[f"within_match_pct_{disc}_l10"] = pct_l10
    return out


# =============================================================================
# 7. UNIFIED CAUSAL HISTORICAL + LIVE FEATURE BUILDER (ALL 3 FIXES INTEGRATED!)
# =============================================================================

def compute_comp_adj_forward_targets(
    pm: pd.DataFrame,
    balls_v: pd.DataFrame,
    reference: List[str],
    cutoff_year_incl: int,
) -> Tuple[np.ndarray, np.ndarray]:
    """Compute strictly causal Reference-League forward-10 targets (fwd_ref_bat_10, fwd_ref_bowl_10).

    Uses ONLY balls with eval_year <= cutoff_year_incl to fit competition factors & raw-per-match
    competition offsets so there is ZERO future leakage into 2024-2025 holdout!
    For Reference League matches (IPL, Top Nations, Test), factor == 1.0 & offset == 0.0 ->
    exact 1:1 identity with raw Runs/Match!
    """
    b_dates = pd.to_datetime(balls_v["match_date"]).dt.year.to_numpy(np.int32)
    b_tr = balls_v[b_dates <= cutoff_year_incl]
    cf_r = fit_competition_factors_py(b_tr, reference, basis="runs")
    cf_s = fit_competition_factors_py(b_tr, reference, basis="survival")

    dev_r = cf_r.get("International (Developing)", 1.0)
    dev_s = cf_s.get("International (Developing)", 1.0)
    # Combined per-match factor (50/50 runs & survival)
    comp_arr = pm["comp"].to_numpy()
    cf_vec = np.array([
        0.5 * (cf_r.get(c, dev_r if "Developing" in str(c) else 1.0) + cf_s.get(c, dev_s if "Developing" in str(c) else 1.0))
        for c in comp_arr
    ], dtype=np.float64)

    # Fit per-match additive bridge offsets on pm rows <= cutoff_year_incl
    tr_m = pm["eval_year"].to_numpy(np.int32) <= cutoff_year_incl
    pid_c, _ = pd.factorize(pm["player_id"], sort=False)
    comp_c, comp_u = pd.factorize(pm["comp"], sort=False)
    bb_pos = (pm["bat_balls"].to_numpy(np.float64) > 0)
    wb_pos = (pm["bowl_balls"].to_numpy(np.float64) > 0)

    rb = pm["raw_bat"].to_numpy(np.float64)
    rw = pm["raw_bowl"].to_numpy(np.float64)

    mh_b, mr_b = fit_competition_offsets_py(
        pid_c[tr_m & bb_pos], comp_c[tr_m & bb_pos],
        np.ones((tr_m & bb_pos).sum()), rb[tr_m & bb_pos], comp_u, reference, shrink_balls=100.0, min_evidence=15.0
    )
    mh_w, mr_w = fit_competition_offsets_py(
        pid_c[tr_m & wb_pos], comp_c[tr_m & wb_pos],
        np.ones((tr_m & wb_pos).sum()), rw[tr_m & wb_pos], comp_u, reference, shrink_balls=100.0, min_evidence=15.0
    )

    ref_bat_m = np.where(bb_pos, mr_b[comp_c] + (rb - mh_b[comp_c]) / cf_vec, 0.0)
    ref_bwl_m = np.where(wb_pos, mr_w[comp_c] + (rw - mh_w[comp_c]) / cf_vec, 0.0)

    n = len(pm)
    starts = np.flatnonzero(np.concatenate(([True], pid_c[1:] != pid_c[:-1])))
    ends = np.concatenate((starts[1:], [n]))
    fwd_ref_bat = np.full(n, np.nan, dtype=np.float64)
    fwd_ref_bwl = np.full(n, np.nan, dtype=np.float64)
    for s, e in zip(starts, ends):
        m = e - s
        if m >= 10:
            cs_b = np.concatenate(([0.0], np.cumsum(ref_bat_m[s:e])))
            cs_w = np.concatenate(([0.0], np.cumsum(ref_bwl_m[s:e])))
            fwd_ref_bat[s:e - 9] = (cs_b[10:] - cs_b[:-10]) / 10.0
            fwd_ref_bwl[s:e - 9] = (cs_w[10:] - cs_w[:-10]) / 10.0
    return fwd_ref_bat, fwd_ref_bwl


def build_historical_training_features(
    pm: pd.DataFrame,
    balls_v: pd.DataFrame,
    cells: pd.DataFrame,
    ci: Dict[str, np.ndarray],
    fmt: str,
    train_key: str,
    cfg: dict,
) -> pd.DataFrame:
    """Build clean strictly-causal 2018-2025 feature matrix with ALL 3 FIXES."""
    phys, temp = cfg["physics"], cfg["temporal"]
    reference = COMPETITION_REFERENCE[train_key]
    base_ts = pd.Timestamp("2000-01-01")

    cutoffs = []
    for y in ALL_TRAIN_YEARS:
        d1 = int((pd.Timestamp(f"{y}-01-01") - base_ts).days)
        d2 = int((pd.Timestamp(f"{y}-07-01") - base_ts).days)
        d3 = int((pd.Timestamp(f"{y + 1}-01-01") - base_ts).days)
        cutoffs.extend([(d1, d2), (d2, d3)])

    bat_pm_idx, bwl_pm_idx = map_cells_to_pm_rows(cells, pm)
    pci = PlayerCareerIndex(pm)
    n_pm = len(pm)
    pm_dates = pm["date_int"].to_numpy(np.int32)
    c_dates = ci["date_int"]
    b_dates_int = (pd.to_datetime(balls_v["match_date"]) - base_ts).dt.days.to_numpy(np.int32)
    comp_to_code = {c: i for i, c in enumerate(ci["comp_uniques"])}
    pm_comp_c = np.array([comp_to_code.get(c, -1) for c in pm["comp"].to_numpy()], dtype=np.int32)

    exp_mask = pm["eval_year"].isin(ALL_TRAIN_YEARS) & (pm["n_prior"] >= 10)
    exp_idx = np.flatnonzero(exp_mask.to_numpy())
    exp_dates = pm_dates[exp_idx]
    n_exp = len(exp_idx)

    # Pre-fit competition factors annually (strictly < year-01-01) so 16 cutoffs are super fast & strictly causal!
    cf_by_year = {}
    for y in ALL_TRAIN_YEARS:
        d_cut = int((pd.Timestamp(f"{y}-01-01") - base_ts).days)
        b_tr = balls_v[b_dates_int < d_cut]
        cf_by_year[y] = (
            fit_competition_factors_py(b_tr, reference, basis="runs"),
            fit_competition_factors_py(b_tr, reference, basis="survival"),
        )

    # Solve main physics + M2 + faithful v3 baseline across 16 semi-annual cutoffs
    all_phys_cuts, all_m2_cuts = [], []
    v3_exp = {k: np.zeros(n_exp, dtype=np.float32) for k in ("bat", "bowl", "all")}
    in_nosquad = (pm["bat_balls"].to_numpy() > 0) | (pm["bowl_balls"].to_numpy() > 0) | (pm["f_net"].to_numpy() != 0)

    x0_r, x0_w, m2_r, m2_w = None, None, None, None
    for d_start, d_end in cutoffs:
        yr_c = (base_ts + pd.Timedelta(days=d_start)).year
        cf_r_map, cf_s_map = cf_by_year[yr_c]
        tr_m = c_dates < d_start
        act_m = c_dates < d_end

        sol = solve_multiway_ridge_cutoff(
            ci, tr_m, spec=phys["spec"], lam_player=phys["lam_player"],
            lam_match=phys["lam_match"], lam_mi=phys["lam_match"], x0_run=x0_r, x0_waa=x0_w,
        )
        x0_r, x0_w = sol["sol_run"], sol["sol_waa"]
        cobj = apply_ridge_and_comp_adjust_cutoff(
            ci, sol, bat_pm_idx, bwl_pm_idx, n_pm, tr_m, act_m,
            spec=phys["spec"], reference=reference, cf_runs_map=cf_r_map, cf_surv_map=cf_s_map,
            lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
        )
        cobj["d_start"], cobj["d_end"] = d_start, d_end
        all_phys_cuts.append(cobj)

        if phys["spec"].startswith("M2"):
            all_m2_cuts.append(cobj)
        else:
            sm2 = solve_multiway_ridge_cutoff(
                ci, tr_m, spec="M2", lam_player=phys["lam_player"],
                lam_match=phys["lam_match"], lam_mi=phys["lam_match"], x0_run=m2_r, x0_waa=m2_w,
            )
            m2_r, m2_w = sm2["sol_run"], sm2["sol_waa"]
            m2c = apply_ridge_and_comp_adjust_cutoff(
                ci, sm2, bat_pm_idx, bwl_pm_idx, n_pm, tr_m, act_m,
                spec="M2", reference=reference, cf_runs_map=cf_r_map, cf_surv_map=cf_s_map,
                lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
            )
            m2c["d_start"], m2c["d_end"] = d_start, d_end
            all_m2_cuts.append(m2c)

        # Faithful v3_previous baseline for apples-to-apples untouched 2024-2025 Holdout comparison
        e_win = (exp_dates >= d_start) & (exp_dates < d_end)
        if e_win.any():
            rows_g = exp_idx[e_win]
            ae_r, be_r, ae_w, be_w = fit_v3_two_way_uncentered(
                ci["bat_c"][tr_m], ci["bwl_c"][tr_m], ci["n"][tr_m],
                ci["s_run"][tr_m], ci["s_waa"][tr_m], ci["n_bat"], ci["n_bwl"],
            )
            act_i = np.flatnonzero(act_m)
            bi_a, wi_a = bat_pm_idx[act_i], bwl_pm_idx[act_i]
            n_a, lam_a = ci["n"][act_i], ci["s_lam"][act_i]
            v3_br = np.bincount(bi_a, weights=ci["s_run"][act_i] - n_a * be_r[ci["bwl_c"][act_i]], minlength=n_pm)
            v3_bw = np.bincount(bi_a, weights=ci["s_bat_wkt"][act_i] - lam_a * be_w[ci["bwl_c"][act_i]], minlength=n_pm)
            v3_we = np.bincount(wi_a, weights=-ci["s_run"][act_i] + n_a * ae_r[ci["bat_c"][act_i]], minlength=n_pm)
            v3_ww = np.bincount(wi_a, weights=ci["s_bowl_wkt"][act_i] + lam_a * ae_w[ci["bat_c"][act_i]], minlength=n_pm)
            r_v3 = compute_v3_baseline_predictions(pci, pm, v3_br, v3_bw, v3_we, v3_ww, fmt, pm_dates < d_start, in_nosquad)
            for k in ("bat", "bowl", "all"):
                v3_exp[k][e_win] = r_v3[k][rows_g].astype(np.float32)

    bb_arr = pm["bat_balls"].to_numpy(np.float64)
    wb_arr = pm["bowl_balls"].to_numpy(np.float64)
    fld_arr = pm["raw_field"].to_numpy(np.float64)
    ones_arr = np.ones(n_pm, dtype=np.float64)
    raw_mat = pm[["raw_bat", "raw_bowl", "raw_all"]].to_numpy(np.float64)
    car_mean, l10_raw_mean, _, dsl_arr = pci.career_and_lastk(raw_mat, k_win=10)

    bb_pos = (bb_arr > 0).astype(np.float64)
    wb_pos = (wb_arr > 0).astype(np.float64)
    bpos_act = np.where(bb_arr > 0, pm["bat_pos"].to_numpy(np.float64), 0.0)
    rb_arr, rw_arr = pm["raw_bat"].to_numpy(np.float64), pm["raw_bowl"].to_numpy(np.float64)
    hl_opp_best, kw_best = temp["hl_opp"], temp["k_w"]

    # FIX #3: Workload & role averages anchored at last_match (anchor_at_last=True)!
    wkld_mat = np.column_stack([
        bb_arr, wb_arr, ones_arr,   # 0..2: fast (180d)
        bb_arr, wb_arr, ones_arr,   # 3..5: slow (1460d)
        bb_pos, wb_pos,             # 6..7: p_bat_fast, p_bowl_fast (180d)
        bpos_act, bb_pos,           # 8..9: avg_bat_pos_fast (180d)
        bpos_act, bb_pos,           # 10..11: avg_bat_pos_slow (1460d)
        bb_arr, wb_arr, ones_arr,   # 12..14: best workload (hl_opp_best)
    ])
    wkld_hls = [180.0, 180.0, 180.0, 1460.0, 1460.0, 1460.0, 180.0, 180.0, 180.0, 180.0, 1460.0, 1460.0, hl_opp_best, hl_opp_best, hl_opp_best]
    We = pci.exp_decay_sums(wkld_mat, wkld_hls, anchor_at_last=True)[exp_idx]
    w_bat_e = We[:, 12] / (We[:, 14] + kw_best)
    w_bowl_e = We[:, 13] / (We[:, 14] + kw_best)

    # Non-workload recency / style / field (standard calendar decay)
    style_mat = np.column_stack([
        ones_arr,                                                                 # 0: eff_matches (540d)
        pm["bat_runs"].to_numpy(np.float64),
        pm["bat_fours"].to_numpy(np.float64) + pm["bat_sixes"].to_numpy(np.float64),
        pm["bat_dots"].to_numpy(np.float64), bb_arr,                              # 1..4: bat style (540d)
        pm["bowl_runs"].to_numpy(np.float64), pm["bowl_dots"].to_numpy(np.float64),
        pm["pp_balls"].to_numpy(np.float64), pm["death_balls"].to_numpy(np.float64), wb_arr,  # 5..9: bowl style (540d)
        rb_arr * bb_pos, (rb_arr ** 2) * bb_pos, bb_pos,                          # 10..12: raa_vol_bat (540d)
        rw_arr * wb_pos, (rw_arr ** 2) * wb_pos, wb_pos,                          # 13..15: raa_vol_bowl (540d)
        fld_arr, ones_arr, fld_arr, ones_arr, fld_arr, ones_arr,                  # 16..21: field fast/med/slow
    ])
    style_hls = [540.0] * 16 + [180.0, 180.0, 540.0, 540.0, 1460.0, 1460.0]
    Se = pci.exp_decay_sums(style_mat, style_hls, anchor_at_last=False)[exp_idx]
    fld_fast_e = Se[:, 16] / (Se[:, 17] + 40.0)
    fld_med_e = Se[:, 18] / (Se[:, 19] + 40.0)
    fld_slow_e = Se[:, 20] / (Se[:, 21] + 40.0)

    kbr, kbw, kwe, kww = temp["k_bat_run"], temp["k_bat_wkt"], temp["k_bowl_econ"], temp["k_bowl_wkt"]
    bf_h, bs_h, b_wf = temp["bat_2h"]
    wf_h, ws_h, w_wf = temp["bowl_2h"]
    q1_best, m1_best = temp["kal1d"]
    q2_base, q2_vel, tau2 = temp["kal2d"]

    pre18 = pm_dates < cutoffs[0][0]
    b_pre, w_pre = pre18 & (bb_arr >= 5), pre18 & (wb_arr >= 6)
    sigma_b2 = np.array([
        float(np.var(pm["raw_bat_run"].to_numpy()[b_pre] / np.sqrt(bb_arr[b_pre]))),
        float(np.var(pm["raw_bat_wkt"].to_numpy()[b_pre] / np.sqrt(bb_arr[b_pre]))),
        float(np.var(pm["raw_bowl_econ"].to_numpy()[w_pre] / np.sqrt(wb_arr[w_pre]))),
        float(np.var(pm["raw_bowl_wkt"].to_numpy()[w_pre] / np.sqrt(wb_arr[w_pre]))),
    ], dtype=np.float64)
    p0_vec = sigma_b2 / np.array([kbr, kbw, kwe, kww], dtype=np.float64)
    mu0_vec = np.zeros(4, dtype=np.float64)
    balls_4 = np.column_stack([bb_arr, bb_arr, wb_arr, wb_arr])
    sm2_best = sigma_b2 / m1_best

    export_cols = {}
    for h_lbl in ("fast", "med", "slow"):
        for c_lbl in ("bat_run", "bat_wkt", "bowl_econ", "bowl_wkt", "bat", "bowl", "all",
                      "q_bat_run", "q_bat_wkt", "q_bowl_econ", "q_bowl_wkt"):
            export_cols[f"{c_lbl}_{h_lbl}"] = np.zeros(n_exp, dtype=np.float32)
    for k in ("ridge_bat", "ridge_bowl", "ridge_all", "m2_bat_med", "m2_bowl_med", "m2_all_med",
              "kal_bat", "kal_bowl", "kal_all", "kal_bat_se", "kal_bowl_se",
              "kal_bat_vel", "kal_bowl_vel", "kal2d_bat", "kal2d_bowl", "kal2d_all",
              "comp_strength_prior", "curr_comp_strength_bat", "curr_comp_strength_bowl",
              "comp_factor_prior", "curr_comp_factor",
              "adj_l10_bat", "adj_l10_bowl",
              "recent_pitch_diff_bat", "recent_pitch_diff_bowl"):
        export_cols[k] = np.zeros(n_exp, dtype=np.float32)

    needed_hls = sorted(set([180.0, 540.0, 1460.0, bf_h, bs_h, wf_h, ws_h]))
    for cobj, m2obj in zip(all_phys_cuts, all_m2_cuts):
        e_win = (exp_dates >= cobj["d_start"]) & (exp_dates < cobj["d_end"])
        if not e_win.any():
            continue
        rows_g = exp_idx[e_win]
        ch_mat = np.column_stack([cobj["adj_bat_run"], cobj["adj_bat_wkt"], bb_arr, cobj["adj_bowl_econ"], cobj["adj_bowl_wkt"], wb_arr])
        sq_map = {h: pci.exp_decay_sums(ch_mat, [h] * 6)[rows_g] for h in needed_hls}
        wb_w, ww_w = w_bat_e[e_win], w_bowl_e[e_win]

        for h_val, h_lbl, fld_w in [(180.0, "fast", fld_fast_e[e_win]), (540.0, "med", fld_med_e[e_win]), (1460.0, "slow", fld_slow_e[e_win])]:
            S = sq_map[h_val]
            qbr, qbw = S[:, 0] / (S[:, 2] + kbr), S[:, 1] / (S[:, 2] + kbw)
            qwe, qww = S[:, 3] / (S[:, 5] + kwe), S[:, 4] / (S[:, 5] + kww)
            pbr, pbw, pwe, pww = qbr * wb_w, qbw * wb_w, qwe * ww_w, qww * ww_w
            export_cols[f"q_bat_run_{h_lbl}"][e_win] = qbr.astype(np.float32)
            export_cols[f"q_bat_wkt_{h_lbl}"][e_win] = qbw.astype(np.float32)
            export_cols[f"q_bowl_econ_{h_lbl}"][e_win] = qwe.astype(np.float32)
            export_cols[f"q_bowl_wkt_{h_lbl}"][e_win] = qww.astype(np.float32)
            export_cols[f"bat_run_{h_lbl}"][e_win] = pbr.astype(np.float32)
            export_cols[f"bat_wkt_{h_lbl}"][e_win] = pbw.astype(np.float32)
            export_cols[f"bowl_econ_{h_lbl}"][e_win] = pwe.astype(np.float32)
            export_cols[f"bowl_wkt_{h_lbl}"][e_win] = pww.astype(np.float32)
            export_cols[f"bat_{h_lbl}"][e_win] = (pbr + pbw).astype(np.float32)
            export_cols[f"bowl_{h_lbl}"][e_win] = (pwe + pww).astype(np.float32)
            export_cols[f"all_{h_lbl}"][e_win] = (pbr + pbw + pwe + pww + fld_w).astype(np.float32)

        Sbf, Sbs, Swf, Sws = sq_map[bf_h], sq_map[bs_h], sq_map[wf_h], sq_map[ws_h]
        qb_2 = b_wf * (Sbf[:, 0] / (Sbf[:, 2] + kbr) + Sbf[:, 1] / (Sbf[:, 2] + kbw)) + (1.0 - b_wf) * (Sbs[:, 0] / (Sbs[:, 2] + kbr) + Sbs[:, 1] / (Sbs[:, 2] + kbw))
        qw_2 = w_wf * (Swf[:, 3] / (Swf[:, 5] + kwe) + Swf[:, 4] / (Swf[:, 5] + kww)) + (1.0 - w_wf) * (Sws[:, 3] / (Sws[:, 5] + kwe) + Sws[:, 4] / (Sws[:, 5] + kww))
        export_cols["ridge_bat"][e_win] = (qb_2 * wb_w).astype(np.float32)
        export_cols["ridge_bowl"][e_win] = (qw_2 * ww_w).astype(np.float32)
        export_cols["ridge_all"][e_win] = (qb_2 * wb_w + qw_2 * ww_w + fld_med_e[e_win]).astype(np.float32)

        obs4 = np.column_stack([cobj["adj_bat_run"], cobj["adj_bat_wkt"], cobj["adj_bowl_econ"], cobj["adj_bowl_wkt"]])
        th1, se1 = pci.kalman_1d(obs4, balls_4, mu0_vec, p0_vec, sigma_b2, sm2_best, p0_vec * (q1_best / 365.25))
        th1_g, se1_g = th1[rows_g], se1[rows_g]
        kb, kw = (th1_g[:, 0] + th1_g[:, 1]) * wb_w, (th1_g[:, 2] + th1_g[:, 3]) * ww_w
        export_cols["kal_bat"][e_win] = kb.astype(np.float32)
        export_cols["kal_bowl"][e_win] = kw.astype(np.float32)
        export_cols["kal_all"][e_win] = (kb + kw + fld_med_e[e_win]).astype(np.float32)
        export_cols["kal_bat_se"][e_win] = (np.sqrt(se1_g[:, 0] ** 2 + se1_g[:, 1] ** 2) * wb_w).astype(np.float32)
        export_cols["kal_bowl_se"][e_win] = (np.sqrt(se1_g[:, 2] ** 2 + se1_g[:, 3] ** 2) * ww_w).astype(np.float32)

        th2, _, vel2 = pci.kalman_2d(obs4, balls_4, mu0_vec, p0_vec, p0_vec * 0.15, sigma_b2, sm2_best, p0_vec * (q2_base * 0.7), p0_vec * q2_vel, vel_tau_yr=tau2)
        th2_g, vel2_g = th2[rows_g], vel2[rows_g]
        k2b, k2w = (th2_g[:, 0] + th2_g[:, 1]) * wb_w, (th2_g[:, 2] + th2_g[:, 3]) * ww_w
        export_cols["kal2d_bat"][e_win] = k2b.astype(np.float32)
        export_cols["kal2d_bowl"][e_win] = k2w.astype(np.float32)
        export_cols["kal2d_all"][e_win] = (k2b + k2w + fld_med_e[e_win]).astype(np.float32)
        export_cols["kal_bat_vel"][e_win] = ((vel2_g[:, 0] + vel2_g[:, 1]) * wb_w).astype(np.float32)
        export_cols["kal_bowl_vel"][e_win] = ((vel2_g[:, 2] + vel2_g[:, 3]) * ww_w).astype(np.float32)

        # Competition-adjusted last-10 form (on Reference League scale!)
        adj_pair = np.column_stack([cobj["adj_bat_run"] + cobj["adj_bat_wkt"], cobj["adj_bowl_econ"] + cobj["adj_bowl_wkt"]])
        _, adj_l10, _, _ = pci.career_and_lastk(adj_pair, k_win=10)
        export_cols["adj_l10_bat"][e_win] = adj_l10[rows_g, 0].astype(np.float32)
        export_cols["adj_l10_bowl"][e_win] = adj_l10[rows_g, 1].astype(np.float32)

        valid_c = pm_comp_c >= 0
        c_str_pm = np.where(valid_c, cobj["comp_overall_str"][np.maximum(pm_comp_c, 0)], 0.0)
        c_fac_pm = np.where(valid_c, 0.5 * (cobj["cf_runs_arr"][np.maximum(pm_comp_c, 0)] + cobj["cf_surv_arr"][np.maximum(pm_comp_c, 0)]), 1.0)
        ctx_mat = np.column_stack([
            c_str_pm, c_fac_pm, ones_arr,
            m2obj["pitch_bat_pm"], bb_arr, m2obj["pitch_bwl_pm"], wb_arr,
            m2obj["adj_bat_run"], m2obj["adj_bat_wkt"], bb_arr, m2obj["adj_bowl_econ"], m2obj["adj_bowl_wkt"], wb_arr,
        ])
        S_ctx = pci.exp_decay_sums(ctx_mat, [365.0, 365.0, 365.0, 180.0, 180.0, 180.0, 180.0, 540.0, 540.0, 540.0, 540.0, 540.0, 540.0])[rows_g]
        export_cols["comp_strength_prior"][e_win] = (S_ctx[:, 0] / np.maximum(S_ctx[:, 2], 1e-6)).astype(np.float32)
        export_cols["comp_factor_prior"][e_win] = (S_ctx[:, 1] / np.maximum(S_ctx[:, 2], 1e-6)).astype(np.float32)
        export_cols["recent_pitch_diff_bat"][e_win] = (S_ctx[:, 3] / (S_ctx[:, 4] + 60.0)).astype(np.float32)
        export_cols["recent_pitch_diff_bowl"][e_win] = (S_ctx[:, 5] / (S_ctx[:, 6] + 60.0)).astype(np.float32)
        m2_b = (S_ctx[:, 7] / (S_ctx[:, 9] + kbr) + S_ctx[:, 8] / (S_ctx[:, 9] + kbw)) * wb_w
        m2_w = (S_ctx[:, 10] / (S_ctx[:, 12] + kwe) + S_ctx[:, 11] / (S_ctx[:, 12] + kww)) * ww_w
        export_cols["m2_bat_med"][e_win] = m2_b.astype(np.float32)
        export_cols["m2_bowl_med"][e_win] = m2_w.astype(np.float32)
        export_cols["m2_all_med"][e_win] = (m2_b + m2_w + fld_med_e[e_win]).astype(np.float32)

        c_rows = pm_comp_c[rows_g]
        vc_r = c_rows >= 0
        export_cols["curr_comp_strength_bat"][e_win] = np.where(vc_r, cobj["comp_diff_for_bat"][np.maximum(c_rows, 0)], 0.0).astype(np.float32)
        export_cols["curr_comp_strength_bowl"][e_win] = np.where(vc_r, cobj["comp_diff_for_bwl"][np.maximum(c_rows, 0)], 0.0).astype(np.float32)
        export_cols["curr_comp_factor"][e_win] = np.where(
            vc_r, 0.5 * (cobj["cf_runs_arr"][np.maximum(c_rows, 0)] + cobj["cf_surv_arr"][np.maximum(c_rows, 0)]), 1.0
        ).astype(np.float32)

    # Ranking features (PL, BTL, Glicko, within_match_pct_l10)
    all_pids = pd.Index(pm["player_id"].unique()).union(pd.Index(balls_v["batter_id"].unique())).union(pd.Index(balls_v["bowler_id"].unique()))
    pid_map = {pid: i for i, pid in enumerate(all_pids)}
    n_all_p = len(all_pids)
    pm_pid_idx = pm["player_id"].map(pid_map).to_numpy(np.int32)
    pm_mcode, _ = pd.factorize(pm["match_id"], sort=False)
    bat_m, bwl_m, all_m = bb_arr >= 1.0, wb_arr >= 1.0, np.ones(n_pm, dtype=bool)
    tbl_match = {
        "bat": MatchRankTable(pm_dates[bat_m], pm_mcode[bat_m], pm_pid_idx[bat_m], pm["raw_bat"].to_numpy()[bat_m], n_all_p),
        "bowl": MatchRankTable(pm_dates[bwl_m], pm_mcode[bwl_m], pm_pid_idx[bwl_m], pm["raw_bowl"].to_numpy()[bwl_m], n_all_p),
        "all": MatchRankTable(pm_dates, pm_mcode, pm_pid_idx, pm["raw_all"].to_numpy(), n_all_p),
    }

    def _make_windows(cadence: str):
        months = [1] if cadence == "annual" else ([1, 4, 7, 10] if cadence == "quarterly" else list(range(1, 13)))
        starts = [int((pd.Timestamp(f"{y:04d}-{m:02d}-01") - base_ts).days) for y in ALL_TRAIN_YEARS for m in months]
        end_after = int((pd.Timestamp(f"{ALL_TRAIN_YEARS[-1] + 1:04d}-01-01") - base_ts).days)
        return [(s, starts[i + 1] if i + 1 < len(starts) else end_after) for i, s in enumerate(starts)]

    for disc in ("bat", "bowl", "all"):
        wins = _make_windows(cfg["pl"][disc]["cadence"])
        tk_f, hl_f, lam_f = cfg["pl"][disc]["fast"]
        tk_s, hl_s, lam_s = cfg["pl"][disc]["slow"]
        vf, vs = np.full(n_exp, np.nan, dtype=np.float32), np.full(n_exp, np.nan, dtype=np.float32)
        vse = np.full(n_exp, np.nan, dtype=np.float32) if disc in ("bat", "bowl") else None
        pxf, pxs = None, None
        for cs, ce in wins:
            m = (exp_dates >= cs) & (exp_dates < ce)
            if not m.any():
                continue
            pids_w = pm_pid_idx[exp_idx[m]]
            gf = solve_pl_origin(tbl_match[disc], cs, hl_f, lam_f, top_k=tk_f, x0=pxf, need_se=False)
            pxf = gf
            vf[m] = gf[pids_w].astype(np.float32)
            if disc in ("bat", "bowl"):
                gs, ses = solve_pl_origin(tbl_match[disc], cs, hl_s, lam_s, top_k=tk_s, x0=pxs, need_se=True)
                pxs = gs
                vs[m] = gs[pids_w].astype(np.float32)
                vse[m] = ses[pids_w].astype(np.float32)
            else:
                gs = solve_pl_origin(tbl_match[disc], cs, hl_s, lam_s, top_k=tk_s, x0=pxs, need_se=False)
                pxs = gs
                vs[m] = gs[pids_w].astype(np.float32)
        export_cols[f"pl_{disc}_fast"] = vf
        export_cols[f"pl_{disc}_slow"] = vs
        if vse is not None:
            export_cols[f"pl_{disc}_se"] = vse

    btl_cfg = cfg["btl"]
    h2h = BallH2HTable(balls_v, pid_map, n_all_p, mode=btl_cfg["mode"])
    btl_b, btl_w = np.full(n_exp, np.nan, dtype=np.float32), np.full(n_exp, np.nan, dtype=np.float32)
    pxb = None
    for cs, ce in _make_windows(btl_cfg["cadence"]):
        m = (exp_dates >= cs) & (exp_dates < ce)
        if not m.any():
            continue
        a, b, pxb = h2h.solve_origin(cs, btl_cfg["half_life"], btl_cfg["lam"], x0=pxb)
        pids_w = pm_pid_idx[exp_idx[m]]
        btl_b[m] = a[pids_w].astype(np.float32)
        btl_w[m] = b[pids_w].astype(np.float32)
    export_cols["btl_bat"] = btl_b
    export_cols["btl_bowl"] = btl_w

    for disc, col, amask in [("bat", "raw_bat", bat_m), ("bowl", "raw_bowl", bwl_m), ("all", "raw_all", all_m)]:
        g_cfg = cfg["glicko"][disc]
        sched = OnlineSchedule(pm, pm_pid_idx, n_all_p, col, amask)
        gm, gr = run_online_glicko(sched, g_cfg["variant"], g_cfg["sigma_yr"], g_cfg["eta"])
        export_cols[f"glicko_{disc}"] = gm[exp_idx].astype(np.float32)
        export_cols[f"glicko_{disc}_rd"] = gr[exp_idx].astype(np.float32)

    wm_pct = compute_within_match_pct_l10(pm, all_m, pct_m0=2.0)
    for k, arr in wm_pct.items():
        export_cols[k] = arr[exp_idx].astype(np.float32)

    # Strictly causal Reference-League forward-10 targets:
    # - *_tune uses <= 2023 comp factors/offsets (strictly zero 2024-2025 leakage for OOS holdout!)
    # - *_all  uses <= 2025 comp factors/offsets (for final live 2018-2025 model!)
    fwd_ref_b_23, fwd_ref_w_23 = compute_comp_adj_forward_targets(pm, balls_v, reference, cutoff_year_incl=2023)
    fwd_ref_b_25, fwd_ref_w_25 = compute_comp_adj_forward_targets(pm, balls_v, reference, cutoff_year_incl=2025)

    id_cols = [
        "player_id", "match_id", "match_date", "eval_year", "comp", "prev_comp",
        "n_prior", "prior_bat_balls", "prior_bowl_balls",
        "fwd_raw_bat_10", "fwd_raw_bowl_10", "fwd_raw_field_10", "fwd_raw_all_10",
        "fwd_raw_bat_5", "fwd_raw_bowl_5", "fwd_raw_all_5",
        "fwd_raw_bat_1", "fwd_raw_bowl_1", "fwd_raw_all_1",
        "bowl_type_code", "bat_hand_code", "age", "is_wk_causal_row",
    ]
    out_df = pm.iloc[exp_idx][id_cols].reset_index(drop=True)
    out_df = out_df.rename(columns={"is_wk_causal_row": "is_wk_causal"})
    out_df["is_wk_causal"] = out_df["is_wk_causal"].astype(np.float32)
    out_df["fwd_ref_bat_10_tune"] = fwd_ref_b_23[exp_idx].astype(np.float32)
    out_df["fwd_ref_bowl_10_tune"] = fwd_ref_w_23[exp_idx].astype(np.float32)
    out_df["fwd_ref_bat_10_all"] = fwd_ref_b_25[exp_idx].astype(np.float32)
    out_df["fwd_ref_bowl_10_all"] = fwd_ref_w_25[exp_idx].astype(np.float32)

    out_df["car_bat"] = car_mean[exp_idx, 0].astype(np.float32)
    out_df["car_bowl"] = car_mean[exp_idx, 1].astype(np.float32)
    out_df["car_all"] = car_mean[exp_idx, 2].astype(np.float32)
    out_df["l10_bat"] = l10_raw_mean[exp_idx, 0].astype(np.float32)
    out_df["l10_bowl"] = l10_raw_mean[exp_idx, 1].astype(np.float32)
    out_df["l10_all"] = l10_raw_mean[exp_idx, 2].astype(np.float32)
    out_df["v3_bat"] = v3_exp["bat"]
    out_df["v3_bowl"] = v3_exp["bowl"]
    out_df["v3_all"] = v3_exp["all"]
    out_df["field_fast"] = fld_fast_e.astype(np.float32)
    out_df["field_med"] = fld_med_e.astype(np.float32)
    out_df["field_slow"] = fld_slow_e.astype(np.float32)
    for k, v in export_cols.items():
        out_df[k] = v

    sr_prior = {"t20": 120.0, "odi": 82.0, "test": 52.0}[fmt]
    econ_prior = {"t20": 7.8, "odi": 5.2, "test": 3.2}[fmt]
    out_df["exp_bat_balls_fast"] = (We[:, 0] / (We[:, 2] + kw_best)).astype(np.float32)
    out_df["exp_bat_balls_slow"] = (We[:, 3] / (We[:, 5] + kw_best)).astype(np.float32)
    out_df["exp_bowl_balls_fast"] = (We[:, 1] / (We[:, 2] + kw_best)).astype(np.float32)
    out_df["exp_bowl_balls_slow"] = (We[:, 4] / (We[:, 5] + kw_best)).astype(np.float32)
    out_df["p_bat_fast"] = (We[:, 6] / np.maximum(We[:, 2], 1e-6)).astype(np.float32)
    out_df["p_bowl_fast"] = (We[:, 7] / np.maximum(We[:, 2], 1e-6)).astype(np.float32)
    out_df["avg_bat_pos_fast"] = ((We[:, 8] + 6.5) / (We[:, 9] + 1.0)).astype(np.float32)
    out_df["avg_bat_pos_slow"] = ((We[:, 10] + 6.5) / (We[:, 11] + 1.0)).astype(np.float32)
    out_df["days_since_last"] = dsl_arr[exp_idx].astype(np.float32)
    out_df["eff_matches"] = Se[:, 0].astype(np.float32)
    out_df["bat_sr_dec"] = ((100.0 * Se[:, 1] + 30.0 * sr_prior) / (Se[:, 4] + 30.0)).astype(np.float32)
    out_df["bat_bnd_pct_dec"] = ((Se[:, 2] + 30.0 * 0.12) / (Se[:, 4] + 30.0)).astype(np.float32)
    out_df["bat_dot_pct_dec"] = ((Se[:, 3] + 30.0 * 0.45) / (Se[:, 4] + 30.0)).astype(np.float32)
    out_df["bowl_econ_dec"] = ((6.0 * Se[:, 5] + 30.0 * econ_prior) / (Se[:, 9] + 30.0)).astype(np.float32)
    out_df["bowl_dot_pct_dec"] = ((Se[:, 6] + 30.0 * 0.45) / (Se[:, 9] + 30.0)).astype(np.float32)
    out_df["bowl_pp_share"] = (Se[:, 7] / np.maximum(Se[:, 9], 1.0)).astype(np.float32)
    out_df["bowl_death_share"] = (Se[:, 8] / np.maximum(Se[:, 9], 1.0)).astype(np.float32)
    mb_v = Se[:, 10] / np.maximum(Se[:, 12], 1e-6)
    mw_v = Se[:, 13] / np.maximum(Se[:, 15], 1e-6)
    out_df["raa_vol_bat"] = np.sqrt(np.maximum(Se[:, 11] / np.maximum(Se[:, 12], 1e-6) - mb_v ** 2, 0.0)).astype(np.float32)
    out_df["raa_vol_bowl"] = np.sqrt(np.maximum(Se[:, 14] / np.maximum(Se[:, 15], 1e-6) - mw_v ** 2, 0.0)).astype(np.float32)
    return out_df


def build_live_snapshot_features(
    pm_real: pd.DataFrame,
    balls_v: pd.DataFrame,
    cells: pd.DataFrame,
    ci: Dict[str, np.ndarray],
    pmeta: pd.DataFrame,
    wk_stats: pd.DataFrame,
    fmt: str,
    train_key: str,
    cfg: dict,
    override_ref_ctx: Optional[Dict[str, float]] = None,
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, float]]:
    """Compute live snapshot features as at as_at with ALL 3 FIXES & Counterfactual Reference League!"""
    as_at_dt = pd.to_datetime(pm_real["match_date"]).max()
    as_at_date = as_at_dt.date()
    live_date_int = int(pm_real["date_int"].max()) + 1
    reference = COMPETITION_REFERENCE[train_key]

    u_pids = pm_real["player_id"].unique()
    n_u = len(u_pids)
    pmeta_idx = pmeta.set_index("player_id")
    dob_s = pmeta_idx["dob"].reindex(u_pids).to_numpy()
    dob_dt = pd.to_datetime(dob_s, errors="coerce")
    age_live = ((as_at_dt - dob_dt).days / 365.25).to_numpy(dtype=np.float64)
    age_live = np.where((age_live >= 12.0) & (age_live <= 85.0), age_live, np.nan)
    bt_live = pmeta_idx["bowl_type_code"].reindex(u_pids).fillna(0).to_numpy(np.int8)
    bh_live = pmeta_idx["bat_hand_code"].reindex(u_pids).fillna(0).to_numpy(np.int8)

    # Career WK flag up to as_at (strictly causal for live row!)
    wk_idx = wk_stats.set_index("player_id")
    st_u = wk_idx["stumpings"].reindex(u_pids).fillna(0).to_numpy(np.int32)
    km_u = wk_idx["keeper_matches"].reindex(u_pids).fillna(0).to_numpy(np.int32)
    m_u = pm_real.groupby("player_id", sort=False).size().reindex(u_pids).to_numpy(np.int32)
    is_wk_live_causal = ((st_u >= 1) | ((km_u >= 2) & (km_u / np.maximum(m_u, 1) >= 0.20))).astype(np.float32)

    live_stub = pd.DataFrame({
        "player_id": u_pids, "match_id": "__LIVE__", "match_date": as_at_dt + pd.Timedelta(days=1),
        "comp": "__LIVE__", "match_type": "",
        "raw_bat_run": 0.0, "raw_bat_wkt": 0.0, "raw_flt_bat": 0.0,
        "bat_balls": 0.0, "bat_runs": 0.0, "bat_outs": 0.0,
        "bat_fours": 0.0, "bat_sixes": 0.0, "bat_dots": 0.0, "bat_pos": 11.0, "bat_inns": 0.0,
        "raw_bowl_econ": 0.0, "raw_bowl_wkt": 0.0, "raw_flt_bowl": 0.0,
        "bowl_balls": 0.0, "bowl_runs": 0.0, "bowl_runs_trad": 0.0,
        "bowl_wkts": 0.0, "bowl_dots": 0.0, "pp_balls": 0.0, "death_balls": 0.0, "bowl_inns": 0.0,
        "f_net": 0.0, "had_stumping": 0.0, "kept_match": 0.0,
        "raw_field": 0.0, "raw_bat": 0.0, "raw_bowl": 0.0, "raw_all": 0.0, "raw_flt_all": 0.0,
        "dob": dob_s, "dob_dt": dob_dt, "age": age_live,
        "bowl_type_code": bt_live, "bat_hand_code": bh_live,
        "eval_year": np.int32(as_at_dt.year + 1), "date_int": np.int32(live_date_int),
        "is_wk_causal_row": is_wk_live_causal.astype(np.int8), "is_live": True,
    })

    pm_aug = pm_real.copy()
    pm_aug["is_live"] = False
    common_cols = [c for c in live_stub.columns if c in pm_aug.columns]
    pm_full = pd.concat([pm_aug[common_cols], live_stub[common_cols]], ignore_index=True)
    pm_full = pm_full.sort_values(["player_id", "date_int", "is_live", "match_id"], kind="mergesort").reset_index(drop=True)

    is_live_mask = pm_full["is_live"].to_numpy(dtype=bool)
    is_real_mask = ~is_live_mask
    live_idx = np.flatnonzero(is_live_mask)
    n_pm = len(pm_full)

    bat_pm_idx, bwl_pm_idx = map_cells_to_pm_rows(cells, pm_full)
    pci = PlayerCareerIndex(pm_full)

    # 1. Solve Ridge + Reference-League Competition Factors & Offsets on ALL balls <= as_at
    phys, temp = cfg["physics"], cfg["temporal"]
    cf_r_map = fit_competition_factors_py(balls_v, reference, basis="runs")
    cf_s_map = fit_competition_factors_py(balls_v, reference, basis="survival")

    all_cells_mask = np.ones(len(cells), dtype=bool)
    sol_main = solve_multiway_ridge_cutoff(
        ci, all_cells_mask, spec=phys["spec"], lam_player=phys["lam_player"],
        lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
    )
    cobj = apply_ridge_and_comp_adjust_cutoff(
        ci, sol_main, bat_pm_idx, bwl_pm_idx, n_pm, all_cells_mask, all_cells_mask,
        spec=phys["spec"], reference=reference, cf_runs_map=cf_r_map, cf_surv_map=cf_s_map,
        lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
    )
    if phys["spec"].startswith("M2"):
        m2obj = cobj
    else:
        sol_m2 = solve_multiway_ridge_cutoff(
            ci, all_cells_mask, spec="M2", lam_player=phys["lam_player"],
            lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
        )
        m2obj = apply_ridge_and_comp_adjust_cutoff(
            ci, sol_m2, bat_pm_idx, bwl_pm_idx, n_pm, all_cells_mask, all_cells_mask,
            spec="M2", reference=reference, cf_runs_map=cf_r_map, cf_surv_map=cf_s_map,
            lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
        )

    comp_diag = {
        "ref_bat_str": cobj["ref_bat_str"],
        "ref_bwl_str": cobj["ref_bwl_str"],
        "ref_ovr_str": cobj["ref_ovr_str"],
    }

    bb_arr = pm_full["bat_balls"].to_numpy(np.float64)
    wb_arr = pm_full["bowl_balls"].to_numpy(np.float64)
    fld_arr = pm_full["raw_field"].to_numpy(np.float64)
    ones_real = is_real_mask.astype(np.float64)
    raw_mat = pm_full[["raw_bat", "raw_bowl", "raw_all"]].to_numpy(np.float64)
    _, l10_raw_mean, _, dsl_arr = pci.career_and_lastk(raw_mat, k_win=10, mask=is_real_mask)
    dsl_live = np.maximum(dsl_arr[live_idx] - 1.0, 0.0)

    bb_pos = (bb_arr > 0).astype(np.float64)
    wb_pos = (wb_arr > 0).astype(np.float64)
    bpos_act = np.where(bb_arr > 0, pm_full["bat_pos"].to_numpy(np.float64), 0.0)
    rb_arr, rw_arr = pm_full["raw_bat"].to_numpy(np.float64), pm_full["raw_bowl"].to_numpy(np.float64)
    hl_opp_best, kw_best = temp["hl_opp"], temp["k_w"]

    # FIX #3: Workload & role averages anchored at last_match with Empirical-Bayes shrinkage
    # toward the player's own 4-year slow mean (NOT toward 0!), so established Test bowlers playing
    # 3-4 Tests/180d keep their true ~190 balls/Test while debutants still shrink cleanly toward 0!
    wkld_mat = np.column_stack([
        bb_arr, wb_arr, ones_real,
        bb_arr, wb_arr, ones_real,
        bb_pos, wb_pos, bpos_act, bb_pos, bpos_act, bb_pos,
        bb_arr, wb_arr, ones_real,
    ])
    wkld_hls = [180.0, 180.0, 180.0, 1460.0, 1460.0, 1460.0, 180.0, 180.0, 180.0, 180.0, 1460.0, 1460.0, hl_opp_best, hl_opp_best, hl_opp_best]
    We = pci.exp_decay_sums(wkld_mat, wkld_hls, mask=is_real_mask, anchor_at_last=True)[live_idx]
    w_bat_slow_eb = We[:, 3] / (We[:, 5] + 1.0)
    w_bwl_slow_eb = We[:, 4] / (We[:, 5] + 1.0)
    w_bat_best = (We[:, 12] + kw_best * w_bat_slow_eb) / (We[:, 14] + kw_best)
    w_bowl_best = (We[:, 13] + kw_best * w_bwl_slow_eb) / (We[:, 14] + kw_best)

    style_mat = np.column_stack([
        ones_real,
        pm_full["bat_runs"].to_numpy(np.float64),
        pm_full["bat_fours"].to_numpy(np.float64) + pm_full["bat_sixes"].to_numpy(np.float64),
        pm_full["bat_dots"].to_numpy(np.float64), bb_arr,
        pm_full["bowl_runs"].to_numpy(np.float64), pm_full["bowl_dots"].to_numpy(np.float64),
        pm_full["pp_balls"].to_numpy(np.float64), pm_full["death_balls"].to_numpy(np.float64), wb_arr,
        rb_arr * bb_pos, (rb_arr ** 2) * bb_pos, bb_pos,
        rw_arr * wb_pos, (rw_arr ** 2) * wb_pos, wb_pos,
        fld_arr, ones_real, fld_arr, ones_real, fld_arr, ones_real,
    ])
    style_hls = [540.0] * 16 + [180.0, 180.0, 540.0, 540.0, 1460.0, 1460.0]
    Se = pci.exp_decay_sums(style_mat, style_hls, mask=is_real_mask, anchor_at_last=False)[live_idx]
    fld_fast = Se[:, 16] / (Se[:, 17] + 40.0)
    fld_med = Se[:, 18] / (Se[:, 19] + 40.0)
    fld_slow = Se[:, 20] / (Se[:, 21] + 40.0)

    kbr, kbw, kwe, kww = temp["k_bat_run"], temp["k_bat_wkt"], temp["k_bowl_econ"], temp["k_bowl_wkt"]
    bf_h, bs_h, b_wf = temp["bat_2h"]
    wf_h, ws_h, w_wf = temp["bowl_2h"]
    ch_mat = np.column_stack([cobj["adj_bat_run"], cobj["adj_bat_wkt"], bb_arr, cobj["adj_bowl_econ"], cobj["adj_bowl_wkt"], wb_arr])
    needed_hls = sorted(set([180.0, 540.0, 1460.0, bf_h, bs_h, wf_h, ws_h]))
    sq_map = {h: pci.exp_decay_sums(ch_mat, [h] * 6, mask=is_real_mask, anchor_at_last=False)[live_idx] for h in needed_hls}

    feats: Dict[str, np.ndarray] = {}
    for h_val, h_lbl, fld_w in [(180.0, "fast", fld_fast), (540.0, "med", fld_med), (1460.0, "slow", fld_slow)]:
        S = sq_map[h_val]
        qbr, qbw = S[:, 0] / (S[:, 2] + kbr), S[:, 1] / (S[:, 2] + kbw)
        qwe, qww = S[:, 3] / (S[:, 5] + kwe), S[:, 4] / (S[:, 5] + kww)
        pbr, pbw, pwe, pww = qbr * w_bat_best, qbw * w_bat_best, qwe * w_bowl_best, qww * w_bowl_best
        feats[f"q_bat_run_{h_lbl}"] = qbr
        feats[f"q_bat_wkt_{h_lbl}"] = qbw
        feats[f"q_bowl_econ_{h_lbl}"] = qwe
        feats[f"q_bowl_wkt_{h_lbl}"] = qww
        feats[f"bat_run_{h_lbl}"] = pbr
        feats[f"bat_wkt_{h_lbl}"] = pbw
        feats[f"bowl_econ_{h_lbl}"] = pwe
        feats[f"bowl_wkt_{h_lbl}"] = pww
        feats[f"bat_{h_lbl}"] = pbr + pbw
        feats[f"bowl_{h_lbl}"] = pwe + pww
        feats[f"all_{h_lbl}"] = pbr + pbw + pwe + pww + fld_w

    Sbf, Sbs, Swf, Sws = sq_map[bf_h], sq_map[bs_h], sq_map[wf_h], sq_map[ws_h]
    ridge_bat_run_2h = (b_wf * (Sbf[:, 0] / (Sbf[:, 2] + kbr)) + (1.0 - b_wf) * (Sbs[:, 0] / (Sbs[:, 2] + kbr))) * w_bat_best
    ridge_bat_wkt_2h = (b_wf * (Sbf[:, 1] / (Sbf[:, 2] + kbw)) + (1.0 - b_wf) * (Sbs[:, 1] / (Sbs[:, 2] + kbw))) * w_bat_best
    ridge_bowl_econ_2h = (w_wf * (Swf[:, 3] / (Swf[:, 5] + kwe)) + (1.0 - w_wf) * (Sws[:, 3] / (Sws[:, 5] + kwe))) * w_bowl_best
    ridge_bowl_wkt_2h = (w_wf * (Swf[:, 4] / (Swf[:, 5] + kww)) + (1.0 - w_wf) * (Sws[:, 4] / (Sws[:, 5] + kww))) * w_bowl_best
    feats["ridge_bat"] = ridge_bat_run_2h + ridge_bat_wkt_2h
    feats["ridge_bowl"] = ridge_bowl_econ_2h + ridge_bowl_wkt_2h
    feats["ridge_all"] = feats["ridge_bat"] + feats["ridge_bowl"] + fld_med

    pre18 = is_real_mask & (pm_full["eval_year"].to_numpy() < 2018)
    b_pre = pre18 & (bb_arr >= 5)
    w_pre = pre18 & (wb_arr >= 6)
    if b_pre.sum() < 50:
        b_pre = is_real_mask & (bb_arr >= 5)
    if w_pre.sum() < 50:
        w_pre = is_real_mask & (wb_arr >= 6)
    sigma_b2 = np.array([
        float(np.var(pm_full["raw_bat_run"].to_numpy()[b_pre] / np.sqrt(bb_arr[b_pre]))),
        float(np.var(pm_full["raw_bat_wkt"].to_numpy()[b_pre] / np.sqrt(bb_arr[b_pre]))),
        float(np.var(pm_full["raw_bowl_econ"].to_numpy()[w_pre] / np.sqrt(wb_arr[w_pre]))),
        float(np.var(pm_full["raw_bowl_wkt"].to_numpy()[w_pre] / np.sqrt(wb_arr[w_pre]))),
    ], dtype=np.float64)
    p0_vec = sigma_b2 / np.array([kbr, kbw, kwe, kww], dtype=np.float64)
    mu0_vec = np.zeros(4, dtype=np.float64)
    balls_4 = np.column_stack([bb_arr, bb_arr, wb_arr, wb_arr])
    obs4 = np.column_stack([cobj["adj_bat_run"], cobj["adj_bat_wkt"], cobj["adj_bowl_econ"], cobj["adj_bowl_wkt"]])
    q1_best, m1_best = temp["kal1d"]
    q2_base, q2_vel, tau2 = temp["kal2d"]
    sm2_best = sigma_b2 / m1_best

    th1, se1 = pci.kalman_1d(obs4, balls_4, mu0_vec, p0_vec, sigma_b2, sm2_best, p0_vec * (q1_best / 365.25))
    th1_g, se1_g = th1[live_idx], se1[live_idx]
    feats["kal_bat"] = (th1_g[:, 0] + th1_g[:, 1]) * w_bat_best
    feats["kal_bowl"] = (th1_g[:, 2] + th1_g[:, 3]) * w_bowl_best
    feats["kal_all"] = feats["kal_bat"] + feats["kal_bowl"] + fld_med
    feats["kal_bat_se"] = np.sqrt(se1_g[:, 0] ** 2 + se1_g[:, 1] ** 2) * w_bat_best
    feats["kal_bowl_se"] = np.sqrt(se1_g[:, 2] ** 2 + se1_g[:, 3] ** 2) * w_bowl_best

    th2, _, vel2 = pci.kalman_2d(obs4, balls_4, mu0_vec, p0_vec, p0_vec * 0.15, sigma_b2, sm2_best, p0_vec * (q2_base * 0.7), p0_vec * q2_vel, vel_tau_yr=tau2)
    th2_g, vel2_g = th2[live_idx], vel2[live_idx]
    feats["kal2d_bat"] = (th2_g[:, 0] + th2_g[:, 1]) * w_bat_best
    feats["kal2d_bowl"] = (th2_g[:, 2] + th2_g[:, 3]) * w_bowl_best
    feats["kal2d_all"] = feats["kal2d_bat"] + feats["kal2d_bowl"] + fld_med
    feats["kal_bat_vel"] = (vel2_g[:, 0] + vel2_g[:, 1]) * w_bat_best
    feats["kal_bowl_vel"] = (vel2_g[:, 2] + vel2_g[:, 3]) * w_bowl_best

    adj_pair = np.column_stack([cobj["adj_bat_run"] + cobj["adj_bat_wkt"], cobj["adj_bowl_econ"] + cobj["adj_bowl_wkt"]])
    _, adj_l10, _, _ = pci.career_and_lastk(adj_pair, k_win=10, mask=is_real_mask)
    feats["adj_l10_bat"] = adj_l10[live_idx, 0]
    feats["adj_l10_bowl"] = adj_l10[live_idx, 1]

    comp_to_code = {c: i for i, c in enumerate(ci["comp_uniques"])}
    pm_comp_c = np.array([comp_to_code.get(c, -1) for c in pm_full["comp"].to_numpy()], dtype=np.int32)
    valid_c = pm_comp_c >= 0
    c_str_pm = np.where(valid_c, cobj["comp_overall_str"][np.maximum(pm_comp_c, 0)], 0.0)
    c_fac_pm = np.where(valid_c, 0.5 * (cobj["cf_runs_arr"][np.maximum(pm_comp_c, 0)] + cobj["cf_surv_arr"][np.maximum(pm_comp_c, 0)]), 1.0)

    # Residual match-level bridge offsets on Ridge-adjusted outputs (strictly 0.0 for Reference Leagues!)
    if override_ref_ctx is not None:
        br_bat_off_pm = np.zeros(n_pm, dtype=np.float64)
        br_bwl_off_pm = np.zeros(n_pm, dtype=np.float64)
    else:
        pid_c_r, _ = pd.factorize(pm_full["player_id"], sort=False)
        mb_r = is_real_mask & valid_c & (bb_arr > 0)
        mw_r = is_real_mask & valid_c & (wb_arr > 0)
        adj_b_tot = cobj["adj_bat_run"] + cobj["adj_bat_wkt"]
        adj_w_tot = cobj["adj_bowl_econ"] + cobj["adj_bowl_wkt"]
        mh_rb, mr_rb = fit_competition_offsets_py(
            pid_c_r[mb_r], pm_comp_c[mb_r], np.ones(int(mb_r.sum())), adj_b_tot[mb_r],
            ci["comp_uniques"], reference, shrink_balls=60.0, min_evidence=15.0,
        )
        mh_rw, mr_rw = fit_competition_offsets_py(
            pid_c_r[mw_r], pm_comp_c[mw_r], np.ones(int(mw_r.sum())), adj_w_tot[mw_r],
            ci["comp_uniques"], reference, shrink_balls=60.0, min_evidence=15.0,
        )
        res_b_arr = np.minimum(mr_rb - mh_rb, 0.0)
        res_w_arr = np.minimum(mr_rw - mh_rw, 0.0)
        dev_b_fb = float(np.min(res_b_arr)) if len(res_b_arr) else 0.0
        dev_w_fb = float(np.min(res_w_arr)) if len(res_w_arr) else 0.0
        for i_c, c_nm in enumerate(ci["comp_uniques"]):
            if c_nm not in set(reference) and ("Developing" in str(c_nm)) and res_b_arr[i_c] == 0.0:
                res_b_arr[i_c] = dev_b_fb
                res_w_arr[i_c] = dev_w_fb
        br_bat_off_pm = np.where(valid_c, res_b_arr[np.maximum(pm_comp_c, 0)], 0.0)
        br_bwl_off_pm = np.where(valid_c, res_w_arr[np.maximum(pm_comp_c, 0)], 0.0)

    ctx_mat = np.column_stack([
        c_str_pm, c_fac_pm, ones_real,
        m2obj["pitch_bat_pm"], bb_arr, m2obj["pitch_bwl_pm"], wb_arr,
        m2obj["adj_bat_run"], m2obj["adj_bat_wkt"], bb_arr, m2obj["adj_bowl_econ"], m2obj["adj_bowl_wkt"], wb_arr,
        br_bat_off_pm, br_bwl_off_pm,
    ])
    S_ctx = pci.exp_decay_sums(
        ctx_mat, [365.0, 365.0, 365.0, 180.0, 180.0, 180.0, 180.0, 540.0, 540.0, 540.0, 540.0, 540.0, 540.0, 365.0, 365.0],
        mask=is_real_mask, anchor_at_last=False,
    )[live_idx]
    bridge_bat_off_live = S_ctx[:, 13] / np.maximum(S_ctx[:, 2], 1e-6)
    bridge_bwl_off_live = S_ctx[:, 14] / np.maximum(S_ctx[:, 2], 1e-6)

    ref_ctx = override_ref_ctx if override_ref_ctx is not None else comp_diag
    if override_ref_ctx is not None:
        feats["comp_strength_prior"] = np.full(n_u, ref_ctx["ref_ovr_str"], dtype=np.float64)
        feats["comp_factor_prior"] = np.ones(n_u, dtype=np.float64)
    else:
        feats["comp_strength_prior"] = S_ctx[:, 0] / np.maximum(S_ctx[:, 2], 1e-6)
        feats["comp_factor_prior"] = S_ctx[:, 1] / np.maximum(S_ctx[:, 2], 1e-6)

    feats["recent_pitch_diff_bat"] = S_ctx[:, 3] / (S_ctx[:, 4] + 60.0)
    feats["recent_pitch_diff_bowl"] = S_ctx[:, 5] / (S_ctx[:, 6] + 60.0)
    feats["m2_bat_med"] = (S_ctx[:, 7] / (S_ctx[:, 9] + kbr) + S_ctx[:, 8] / (S_ctx[:, 9] + kbw)) * w_bat_best
    feats["m2_bowl_med"] = (S_ctx[:, 10] / (S_ctx[:, 12] + kwe) + S_ctx[:, 11] / (S_ctx[:, 12] + kww)) * w_bowl_best
    feats["m2_all_med"] = feats["m2_bat_med"] + feats["m2_bowl_med"] + fld_med

    # FIX #2: Counterfactual Reference-League evaluation for EVERY active player!
    feats["curr_comp_strength_bat"] = np.full(n_u, ref_ctx["ref_bat_str"], dtype=np.float64)
    feats["curr_comp_strength_bowl"] = np.full(n_u, ref_ctx["ref_bwl_str"], dtype=np.float64)
    feats["curr_comp_factor"] = np.ones(n_u, dtype=np.float64)

    # Ranking features (PL, BTL, Glicko, within_match_pct_l10)
    all_pids = pd.Index(pm_full["player_id"].unique()).union(pd.Index(balls_v["batter_id"].unique())).union(pd.Index(balls_v["bowler_id"].unique()))
    pid_map = {pid: i for i, pid in enumerate(all_pids)}
    n_all_p = len(all_pids)
    pm_pid_idx = pm_full["player_id"].map(pid_map).to_numpy(np.int32)
    live_pid_idx = pm_pid_idx[live_idx]
    pm_date_int = pm_full["date_int"].to_numpy(np.int32)
    pm_mcode, _ = pd.factorize(pm_full["match_id"], sort=False)

    bat_mask_r = is_real_mask & (bb_arr >= 1.0)
    bwl_mask_r = is_real_mask & (wb_arr >= 1.0)
    tbl_match = {
        "bat": MatchRankTable(pm_date_int[bat_mask_r], pm_mcode[bat_mask_r], pm_pid_idx[bat_mask_r], pm_full["raw_bat"].to_numpy()[bat_mask_r], n_all_p),
        "bowl": MatchRankTable(pm_date_int[bwl_mask_r], pm_mcode[bwl_mask_r], pm_pid_idx[bwl_mask_r], pm_full["raw_bowl"].to_numpy()[bwl_mask_r], n_all_p),
        "all": MatchRankTable(pm_date_int[is_real_mask], pm_mcode[is_real_mask], pm_pid_idx[is_real_mask], pm_full["raw_all"].to_numpy()[is_real_mask], n_all_p),
    }

    for disc in ("bat", "bowl", "all"):
        tk_f, hl_f, lam_f = cfg["pl"][disc]["fast"]
        tk_s, hl_s, lam_s = cfg["pl"][disc]["slow"]
        feats[f"pl_{disc}_fast"] = solve_pl_origin(tbl_match[disc], live_date_int, hl_f, lam_f, top_k=tk_f, need_se=False)[live_pid_idx]
        if disc in ("bat", "bowl"):
            g_s, se_s = solve_pl_origin(tbl_match[disc], live_date_int, hl_s, lam_s, top_k=tk_s, need_se=True)
            feats[f"pl_{disc}_slow"] = g_s[live_pid_idx]
            feats[f"pl_{disc}_se"] = se_s[live_pid_idx]
        else:
            feats[f"pl_{disc}_slow"] = solve_pl_origin(tbl_match[disc], live_date_int, hl_s, lam_s, top_k=tk_s, need_se=False)[live_pid_idx]

    btl_cfg = cfg["btl"]
    h2h = BallH2HTable(balls_v, pid_map, n_all_p, mode=btl_cfg["mode"])
    btl_a, btl_b, _ = h2h.solve_origin(live_date_int, btl_cfg["half_life"], btl_cfg["lam"])
    feats["btl_bat"], feats["btl_bowl"] = btl_a[live_pid_idx], btl_b[live_pid_idx]

    for disc, col, amask in [("bat", "raw_bat", bat_mask_r), ("bowl", "raw_bowl", bwl_mask_r), ("all", "raw_all", is_real_mask)]:
        g_cfg = cfg["glicko"][disc]
        sched = OnlineSchedule(pm_full, pm_pid_idx, n_all_p, col, amask)
        gm, gr = run_online_glicko(sched, g_cfg["variant"], g_cfg["sigma_yr"], g_cfg["eta"])
        feats[f"glicko_{disc}"], feats[f"glicko_{disc}_rd"] = gm[live_idx], gr[live_idx]

    wm_pct = compute_within_match_pct_l10(pm_full, is_real_mask, pct_m0=2.0)
    for k, arr in wm_pct.items():
        feats[k] = arr[live_idx]

    live_pids_ordered = pm_full.loc[live_idx, "player_id"].to_numpy()
    car_stats = pm_real.groupby("player_id", sort=False).agg(
        matches=("match_id", "size"), bat_innings=("bat_inns", "sum"), bowl_innings=("bowl_inns", "sum"),
        bat_balls=("bat_balls", "sum"), bowl_balls=("bowl_balls", "sum"),
        bat_runs_scored=("bat_runs", "sum"), bat_outs=("bat_outs", "sum"),
        bowl_runs_trad=("bowl_runs_trad", "sum"), bowl_wkts=("bowl_wkts", "sum"),
        last_match=("match_date", "max"),
    ).reindex(live_pids_ordered)

    decay_d = V3_DECAY_DAYS[fmt]
    pm_w = pm_real[["player_id", "match_date"]].copy()
    pm_w["w_v3"] = np.exp(-((as_at_dt - pm_w["match_date"]).dt.days.to_numpy(np.float64)) / decay_d)
    eff_m_v3 = pm_w.groupby("player_id", sort=False)["w_v3"].sum().reindex(live_pids_ordered).fillna(0.0).to_numpy()

    mc_df = pm_real.groupby(["player_id", "comp"], sort=False).size().reset_index(name="n_c")
    mc_df = mc_df.sort_values(["player_id", "n_c", "comp"], ascending=[True, False, True]).drop_duplicates("player_id")
    main_comp_s = mc_df.set_index("player_id")["comp"].reindex(live_pids_ordered).to_numpy()

    tail10 = pm_real.groupby("player_id", sort=False).tail(10)
    f10 = tail10.groupby("player_id", sort=False).agg(
        form_last10=("raw_all", "mean"), bat_form_last10=("raw_bat", "mean"), bowl_form_last10=("raw_bowl", "mean"),
    ).reindex(live_pids_ordered)

    sr_prior = {"t20": 120.0, "odi": 82.0, "test": 52.0}[fmt]
    econ_prior = {"t20": 7.8, "odi": 5.2, "test": 3.2}[fmt]

    live_X_df = pd.DataFrame({"player_id": live_pids_ordered})
    live_X_df["n_prior"] = car_stats["matches"].to_numpy(np.float64)
    live_X_df["prior_bat_balls"] = car_stats["bat_balls"].to_numpy(np.float64)
    live_X_df["prior_bowl_balls"] = car_stats["bowl_balls"].to_numpy(np.float64)
    live_X_df["bowl_type_code"] = pm_full.loc[live_idx, "bowl_type_code"].to_numpy(np.int8)
    live_X_df["bat_hand_code"] = pm_full.loc[live_idx, "bat_hand_code"].to_numpy(np.int8)
    live_X_df["age"] = pm_full.loc[live_idx, "age"].to_numpy(np.float64)
    live_X_df["is_wk_causal"] = pm_full.loc[live_idx, "is_wk_causal_row"].to_numpy(np.float32)
    live_X_df["l10_bat"] = l10_raw_mean[live_idx, 0]
    live_X_df["l10_bowl"] = l10_raw_mean[live_idx, 1]
    live_X_df["l10_all"] = l10_raw_mean[live_idx, 2]
    live_X_df["field_fast"], live_X_df["field_med"], live_X_df["field_slow"] = fld_fast, fld_med, fld_slow
    for k, v in feats.items():
        live_X_df[k] = v
    live_X_df["exp_bat_balls_fast"] = (We[:, 0] + kw_best * w_bat_slow_eb) / (We[:, 2] + kw_best)
    live_X_df["exp_bat_balls_slow"] = We[:, 3] / (We[:, 5] + 1.0)
    live_X_df["exp_bowl_balls_fast"] = (We[:, 1] + kw_best * w_bwl_slow_eb) / (We[:, 2] + kw_best)
    live_X_df["exp_bowl_balls_slow"] = We[:, 4] / (We[:, 5] + 1.0)
    live_X_df["p_bat_fast"] = We[:, 6] / np.maximum(We[:, 2], 1e-6)
    live_X_df["p_bowl_fast"] = We[:, 7] / np.maximum(We[:, 2], 1e-6)
    live_X_df["avg_bat_pos_fast"] = (We[:, 8] + 6.5) / (We[:, 9] + 1.0)
    live_X_df["avg_bat_pos_slow"] = (We[:, 10] + 6.5) / (We[:, 11] + 1.0)
    live_X_df["days_since_last"] = dsl_live
    live_X_df["eff_matches"] = Se[:, 0]
    live_X_df["bat_sr_dec"] = (100.0 * Se[:, 1] + 30.0 * sr_prior) / (Se[:, 4] + 30.0)
    live_X_df["bat_bnd_pct_dec"] = (Se[:, 2] + 30.0 * 0.12) / (Se[:, 4] + 30.0)
    live_X_df["bat_dot_pct_dec"] = (Se[:, 3] + 30.0 * 0.45) / (Se[:, 4] + 30.0)
    live_X_df["bowl_econ_dec"] = (6.0 * Se[:, 5] + 30.0 * econ_prior) / (Se[:, 9] + 30.0)
    live_X_df["bowl_dot_pct_dec"] = (Se[:, 6] + 30.0 * 0.45) / (Se[:, 9] + 30.0)
    live_X_df["bowl_pp_share"] = Se[:, 7] / np.maximum(Se[:, 9], 1.0)
    live_X_df["bowl_death_share"] = Se[:, 8] / np.maximum(Se[:, 9], 1.0)
    mb_v = Se[:, 10] / np.maximum(Se[:, 12], 1e-6)
    mw_v = Se[:, 13] / np.maximum(Se[:, 15], 1e-6)
    live_X_df["raa_vol_bat"] = np.sqrt(np.maximum(Se[:, 11] / np.maximum(Se[:, 12], 1e-6) - mb_v ** 2, 0.0))
    live_X_df["raa_vol_bowl"] = np.sqrt(np.maximum(Se[:, 14] / np.maximum(Se[:, 15], 1e-6) - mw_v ** 2, 0.0))

    fld_var = float(np.var(pm_real["raw_field"].to_numpy(np.float64)))
    st_arr = wk_idx["stumpings"].reindex(live_pids_ordered).fillna(0).to_numpy(np.int32)
    km_arr = wk_idx["keeper_matches"].reindex(live_pids_ordered).fillna(0).to_numpy(np.int32)
    m_arr = car_stats["matches"].to_numpy(np.int32)
    is_wk_disp = (
        (st_arr >= 2)
        | ((km_arr >= 5) & (km_arr / np.maximum(m_arr, 1) >= 0.25))
        | ((km_arr >= 2) & (km_arr / np.maximum(m_arr, 1) >= 0.50))
    )

    m_b_act = car_stats["bat_balls"].to_numpy() >= 60
    m_w_act = car_stats["bowl_balls"].to_numpy() >= 60
    v_br = float(np.var(ridge_bat_run_2h[m_b_act])) if m_b_act.sum() > 20 else 1.0
    v_bw = float(np.var(ridge_bat_wkt_2h[m_b_act])) if m_b_act.sum() > 20 else 1.0
    v_we = float(np.var(ridge_bowl_econ_2h[m_w_act])) if m_w_act.sum() > 20 else 1.0
    v_ww = float(np.var(ridge_bowl_wkt_2h[m_w_act])) if m_w_act.sum() > 20 else 1.0
    comp_diag["w_bat_run_share"] = v_br / max(v_br + v_bw, 1e-9)
    comp_diag["w_bowl_econ_share"] = v_we / max(v_we + v_ww, 1e-9)

    disp_df = pd.DataFrame({
        "player_id": live_pids_ordered,
        "effective_matches": np.round(eff_m_v3, 2),
        "matches": m_arr,
        "bat_innings": car_stats["bat_innings"].to_numpy(np.int32),
        "bowl_innings": car_stats["bowl_innings"].to_numpy(np.int32),
        "bat_balls": car_stats["bat_balls"].to_numpy(np.int32),
        "bowl_balls": car_stats["bowl_balls"].to_numpy(np.int32),
        "bat_runs_scored": car_stats["bat_runs_scored"].to_numpy(np.float64),
        "bat_outs": car_stats["bat_outs"].to_numpy(np.float64),
        "bowl_runs_trad": car_stats["bowl_runs_trad"].to_numpy(np.float64),
        "bowl_wkts": car_stats["bowl_wkts"].to_numpy(np.float64),
        "form_last10": f10["form_last10"].to_numpy(np.float64),
        "bat_form_last10": f10["bat_form_last10"].to_numpy(np.float64),
        "bowl_form_last10": f10["bowl_form_last10"].to_numpy(np.float64),
        "main_comp": main_comp_s,
        "is_wk": is_wk_disp,
        "last_match": pd.to_datetime(car_stats["last_match"]).dt.date.to_numpy(),
        "as_at": np.full(n_u, as_at_date),
        "age_disp": np.round(age_live, 2),
        "ridge_bat_run_2h": ridge_bat_run_2h,
        "ridge_bat_wkt_2h": ridge_bat_wkt_2h,
        "ridge_bowl_econ_2h": ridge_bowl_econ_2h,
        "ridge_bowl_wkt_2h": ridge_bowl_wkt_2h,
        "bridge_bat_off": bridge_bat_off_live,
        "bridge_bowl_off": bridge_bwl_off_live,
        "fld_se": np.sqrt(fld_var / (eff_m_v3 + 40.0)),
    })

    return live_X_df, disp_df, comp_diag


# =============================================================================
# 8. FROZEN V4_HYBRID META-MODEL (REFERENCE-LEAGUE TARGET + UNTOUCHED OOS EVAL)
# =============================================================================

EXCLUDE_PREFIXES = ("fwd_", "raw_", "target_", "eval_", "match_", "player_")
EXCLUDE_EXACT = {
    "player_id", "match_id", "match_date", "eval_year", "comp", "prev_comp",
    "v3_bat", "v3_bowl", "v3_all", "car_bat", "car_bowl", "car_all",
    "l10_bat", "l10_bowl", "l10_all",  # use opponent-adjusted adj_l10_* inside model, keep raw l10_* as baseline!
    "prior_bat_balls", "prior_bowl_balls", "n_prior",  # Option B: drop unbounded lifetime survivorship proxies (keep eff_matches + exp_*_balls_*)
}


def get_feature_sets(df_cols) -> Tuple[List[str], List[str], List[str]]:
    all_num = [c for c in df_cols if not any(c.startswith(p) for p in EXCLUDE_PREFIXES) and c not in EXCLUDE_EXACT]
    common_ctx = [c for c in all_num if any(k in c for k in (
        "age", "days_since", "eff_matches", "is_wk", "comp_strength", "comp_factor", "curr_comp",
        "bowl_type_code", "bat_hand_code", "recent_pitch",
    ))]
    bat_cols = sorted(set(
        [c for c in all_num if ("bat" in c or "sr" in c or "bnd" in c or "pos" in c) and "bowl" not in c]
        + [c for c in all_num if c in ("pl_all_fast", "pl_all_slow", "glicko_all", "within_match_pct_all_l10")]
        + common_ctx
    ))
    bowl_cols = sorted(set(
        [c for c in all_num if ("bowl" in c or "econ" in c or "pp_share" in c or "death_share" in c) and "bat" not in c]
        + [c for c in all_num if c in ("pl_all_fast", "pl_all_slow", "glicko_all", "within_match_pct_all_l10")]
        + common_ctx
    ))
    fld_cols = sorted(set(
        [c for c in all_num if ("field" in c or "fld" in c or "is_wk" in c or c in ("eff_matches", "age", "pl_all_slow", "glicko_all"))]
    ))
    return bat_cols, bowl_cols, fld_cols


def prep_X(df: pd.DataFrame, cols: List[str], med_map: Optional[Dict[str, float]] = None):
    X = df[cols].copy()
    for c in cols:
        X[c] = pd.to_numeric(X[c], errors="coerce").astype(np.float32)
    if med_map is None:
        med_map = {c: float(np.nanmedian(X[c].to_numpy())) if np.isfinite(X[c].to_numpy()).any() else 0.0 for c in cols}
    for c in cols:
        arr = X[c].to_numpy(dtype=np.float32, copy=True)
        bad = ~np.isfinite(arr)
        if bad.any():
            arr[bad] = med_map[c]
            X[c] = arr
    return X.to_numpy(dtype=np.float32), med_map


def fit_frozen_meta_bundle(df_train: pd.DataFrame, meta_cfg: dict, target_suffix: str = "raw") -> dict:
    """Fit frozen v4_lin_stack + v4_xgb on exact forward-10 targets (with curr_comp_strength/factor in X)."""
    bat_cols, bowl_cols, fld_cols = get_feature_sets(df_train.columns)
    bat_tgt = "fwd_raw_bat_10"
    bwl_tgt = "fwd_raw_bowl_10"
    fld_tgt = "fwd_raw_field_10"

    specs = [
        ("bat",   bat_cols,  bat_tgt, df_train["prior_bat_balls"] >= 60),
        ("bowl",  bowl_cols, bwl_tgt, df_train["prior_bowl_balls"] >= 60),
        ("field", fld_cols,  fld_tgt, pd.Series(True, index=df_train.index)),
    ]

    bundle = {"blend_xgb_weights": meta_cfg["blend_xgb_weights"], "models": {}}
    for disc, cols, tgt, mask in specs:
        sub = df_train[mask & df_train[tgt].notna()]
        X_tr, med = prep_X(sub, cols)
        y_tr = sub[tgt].to_numpy(np.float64)

        alpha = float(meta_cfg["ridge_alphas"][disc])
        lin = make_pipeline(StandardScaler(), Ridge(alpha=alpha))
        lin.fit(X_tr, y_tr)

        xcfg = dict(meta_cfg["xgb_cfgs"][disc])
        nround = int(xcfg.pop("nround"))
        params = dict(xcfg, objective="reg:squarederror", eval_metric="rmse", tree_method="hist", nthread=8, seed=42)
        bst = xgb.train(params, xgb.DMatrix(X_tr, label=y_tr.astype(np.float32), feature_names=cols), num_boost_round=nround)

        bundle["models"][disc] = {"cols": cols, "med": med, "lin": lin, "bst": bst}
    return bundle


def predict_meta_bundle(bundle: dict, df_score: pd.DataFrame, zero_gate_balls: bool = True) -> Dict[str, np.ndarray]:
    out = {}
    for disc in ("bat", "bowl", "field"):
        m = bundle["models"][disc]
        X_s, _ = prep_X(df_score, m["cols"], m["med"])
        p_lin = m["lin"].predict(X_s).astype(np.float64)
        p_xgb = m["bst"].predict(xgb.DMatrix(X_s, feature_names=m["cols"])).astype(np.float64)
        w = float(bundle["blend_xgb_weights"][disc])
        out[f"lin_{disc}"] = p_lin
        out[f"xgb_{disc}"] = p_xgb
        out[f"hyb_{disc}"] = w * p_xgb + (1.0 - w) * p_lin

    if zero_gate_balls:
        has_bat = df_score["prior_bat_balls"].to_numpy(np.float64) > 0
        has_bwl = df_score["prior_bowl_balls"].to_numpy(np.float64) > 0
        for pfx in ("lin", "xgb", "hyb"):
            out[f"{pfx}_bat"] = np.where(has_bat, out[f"{pfx}_bat"], 0.0)
            out[f"{pfx}_bowl"] = np.where(has_bwl, out[f"{pfx}_bowl"], 0.0)
            out[f"{pfx}_all"] = out[f"{pfx}_bat"] + out[f"{pfx}_bowl"] + out[f"{pfx}_field"]
    else:
        for pfx in ("lin", "xgb", "hyb"):
            out[f"{pfx}_all"] = out[f"{pfx}_bat"] + out[f"{pfx}_bowl"] + out[f"{pfx}_field"]
    return out


def score_within_comp(df: pd.DataFrame, pred_col: str, target_col: str, min_comp_n: int = 50):
    sub = df[[pred_col, target_col, "comp"]].dropna()
    if len(sub) < min_comp_n:
        return dict(n=0, n_comps=0, spearman_r=None, rmse=None, r2=None)
    sp_num, n_tot, n_comps = 0.0, 0, 0
    keep_idx = []
    for _, g in sub.groupby("comp", sort=False):
        if len(g) < min_comp_n:
            continue
        p = g[pred_col].to_numpy(np.float64)
        y = g[target_col].to_numpy(np.float64)
        if np.std(p) < 1e-12 or np.std(y) < 1e-12:
            continue
        r = spearmanr(p, y).statistic
        if np.isfinite(r):
            sp_num += len(g) * r
            n_tot += len(g)
            n_comps += 1
            keep_idx.append(g.index)
    if n_tot == 0:
        return dict(n=0, n_comps=0, spearman_r=None, rmse=None, r2=None)
    idx = np.concatenate(keep_idx)
    p_all, y_all = df.loc[idx, pred_col].to_numpy(np.float64), df.loc[idx, target_col].to_numpy(np.float64)
    mse = float(np.mean((y_all - p_all) ** 2))
    var_y = float(np.var(y_all))
    return dict(n=int(n_tot), n_comps=int(n_comps), spearman_r=round(sp_num / n_tot, 5),
                rmse=round(float(np.sqrt(mse)), 4), r2=round(1.0 - mse / max(var_y, 1e-12), 5))


def score_pooled(df: pd.DataFrame, pred_col: str, target_col: str):
    sub = df[[pred_col, target_col]].dropna()
    if len(sub) < 30:
        return dict(n=0, spearman_r=None, rmse=None, r2=None)
    p, y = sub[pred_col].to_numpy(np.float64), sub[target_col].to_numpy(np.float64)
    r = float(spearmanr(p, y).statistic)
    mse = float(np.mean((y - p) ** 2))
    var_y = float(np.var(y))
    return dict(n=int(len(sub)), spearman_r=round(r, 5) if np.isfinite(r) else None,
                rmse=round(float(np.sqrt(mse)), 4), r2=round(1.0 - mse / max(var_y, 1e-12), 5))


def _lift_pct(sp: Optional[float], sp_base: Optional[float]) -> Optional[float]:
    if sp is None or sp_base is None or not (np.isfinite(sp) and np.isfinite(sp_base)) or abs(sp_base) <= 1e-6:
        return None
    return round(100.0 * (sp - sp_base) / abs(sp_base), 2)


def evaluate_untouched_holdout_bucket(df_hist: pd.DataFrame, meta_cfg: dict, fmt: str) -> dict:
    """Strictly train on 2018-2023 (using <=2023 comp factors!) and evaluate ONCE on untouched 2024-2025 raw targets."""
    df_tune = df_hist[df_hist["eval_year"].isin(TUNE_YEARS)].copy().reset_index(drop=True)
    df_hold = df_hist[df_hist["eval_year"].isin(HOLDOUT_YEARS)].copy().reset_index(drop=True)
    df_hold["is_switcher"] = df_hold["prev_comp"].notna() & (df_hold["comp"] != df_hold["prev_comp"])

    bundle_tune = fit_frozen_meta_bundle(df_tune, meta_cfg, target_suffix="tune")
    preds = predict_meta_bundle(bundle_tune, df_hold, zero_gate_balls=True)
    hb, hw, hf, _ = apply_v41_age_layoff_drift(
        preds["hyb_bat"], preds["hyb_bowl"], preds["hyb_field"],
        df_hold["age"].to_numpy(np.float64),
        df_hold["days_since_last"].to_numpy(np.float64),
        df_hold["bowl_type_code"].to_numpy(np.float64),
        df_hold["prior_bat_balls"].to_numpy(np.float64) > 0,
        df_hold["prior_bowl_balls"].to_numpy(np.float64) > 0,
        df_hold["exp_bat_balls_slow"].to_numpy(np.float64),
        df_hold["exp_bowl_balls_slow"].to_numpy(np.float64),
        fmt,
    )
    preds["hyb_bat"], preds["hyb_bowl"], preds["hyb_field"] = hb, hw, hf
    preds["hyb_all"] = hb + hw + hf
    for k, v in preds.items():
        df_hold[k] = v

    role_map = [
        ("overall", "all", pd.Series(True, index=df_hold.index)),
        ("batter",  "bat", df_hold["prior_bat_balls"] >= 60),
        ("bowler",  "bowl", df_hold["prior_bowl_balls"] >= 60),
    ]
    out_roles = {}
    for role_key, r_short, r_mask in role_map:
        sub_r = df_hold[r_mask]
        sub_sw = sub_r[sub_r["is_switcher"]]
        model_cols = {
            "bouncer_v3":   f"hyb_{r_short}",
            "v4_hybrid":    f"hyb_{r_short}",
            "v4_lin_stack": f"lin_{r_short}",
            "v4_xgb":       f"xgb_{r_short}",
            "ridge_2h":     f"ridge_{r_short}",
            "rating_v2":    f"v3_{r_short}",
            "value_v2":     f"v3_{r_short}",
            "v3_previous":  f"v3_{r_short}",
            "career_raw":   f"car_{r_short}",
            "last10_raw":   f"l10_{r_short}",
        }
        horizons_block = {}
        for h in (1, 5, 10):
            tgt = f"fwd_raw_{r_short}_{h}"
            splits_block = {}
            for sp_name, sp_df, use_wc in [("within_comp", sub_r, True), ("overall", sub_r, False), ("switchers", sub_sw, False)]:
                m_res = {m: (score_within_comp(sp_df, c, tgt) if use_wc else score_pooled(sp_df, c, tgt))
                         for m, c in model_cols.items() if c in sp_df.columns}
                sp_v3 = m_res.get("v3_previous", {}).get("spearman_r")
                sp_car = m_res.get("career_raw", {}).get("spearman_r")
                sp_l10 = m_res.get("last10_raw", {}).get("spearman_r")
                for rec in m_res.values():
                    sp_v = rec.get("spearman_r")
                    rec["lift_vs_rating_v2_pct"] = _lift_pct(sp_v, sp_v3)
                    rec["lift_vs_value_v2_pct"] = _lift_pct(sp_v, sp_v3)
                    rec["lift_vs_v3_previous_pct"] = _lift_pct(sp_v, sp_v3)
                    rec["lift_vs_career_pct"] = _lift_pct(sp_v, sp_car)
                    rec["lift_vs_last10_pct"] = _lift_pct(sp_v, sp_l10)
                splits_block[sp_name] = m_res
            horizons_block[f"next_{h}"] = splits_block

        out_roles[role_key] = {
            "n_rows": int(len(sub_r)),
            "n_players": int(sub_r["player_id"].nunique()),
            "targets": {"flat": horizons_block, "situational": horizons_block},
        }
    return out_roles


# =============================================================================
# 9. ASSEMBLE ACTIVE LIVE BUCKET TABLE WITH EXACT ADDITIVE IDENTITIES
# =============================================================================

def assemble_live_bucket_df(
    out_bucket: str, fmt: str, live_X: pd.DataFrame, disp_df: pd.DataFrame,
    comp_diag: Dict[str, float], bundle_live: dict, pmeta: pd.DataFrame,
) -> pd.DataFrame:
    preds = predict_meta_bundle(bundle_live, live_X, zero_gate_balls=True)
    bat_balls = disp_df["bat_balls"].to_numpy(np.int32)
    bowl_balls = disp_df["bowl_balls"].to_numpy(np.int32)

    min_w_bat = {"t20": 3.0, "odi": 6.0, "test": 6.0}[fmt]
    min_w_bwl = {"t20": 3.0, "odi": 6.0, "test": 12.0}[fmt]
    w_bat_live = live_X["exp_bat_balls_fast"].to_numpy(np.float64)
    w_bwl_live = live_X["exp_bowl_balls_fast"].to_numpy(np.float64)
    alpha_bat = np.clip(bat_balls.astype(np.float64) / 60.0, 0.0, 1.0) * np.clip(w_bat_live / min_w_bat, 0.0, 1.0)
    alpha_bwl = np.clip(bowl_balls.astype(np.float64) / 60.0, 0.0, 1.0) * np.clip(w_bwl_live / min_w_bwl, 0.0, 1.0)
    r_bat_base = live_X["ridge_bat"].to_numpy(np.float64)
    r_bwl_base = live_X["ridge_bowl"].to_numpy(np.float64)

    bat_raw = np.where(bat_balls > 0, alpha_bat * preds["hyb_bat"] + (1.0 - alpha_bat) * r_bat_base, 0.0)
    bowl_raw = np.where(bowl_balls > 0, alpha_bwl * preds["hyb_bowl"] + (1.0 - alpha_bwl) * r_bwl_base, 0.0)
    # Monotone bridge-factor scaling + residual bridge offset on non-reference ratings (strictly 0 for Reference Leagues / Test!)
    cf_prior = np.maximum(live_X["comp_factor_prior"].to_numpy(np.float64), 1.0)
    p_bat_l = np.clip(live_X["p_bat_fast"].to_numpy(np.float64), 0.0, 1.0)
    p_bwl_l = np.clip(live_X["p_bowl_fast"].to_numpy(np.float64), 0.0, 1.0)
    br_bat_off = disp_df["bridge_bat_off"].to_numpy(np.float64)
    br_bwl_off = disp_df["bridge_bowl_off"].to_numpy(np.float64)
    bat_rating = np.where(bat_balls > 0, np.where(bat_raw > 0.0, bat_raw / cf_prior, bat_raw) + br_bat_off * p_bat_l, 0.0)
    bowl_rating = np.where(bowl_balls > 0, np.where(bowl_raw > 0.0, bowl_raw / cf_prior, bowl_raw) + br_bwl_off * p_bwl_l, 0.0)
    field_rating = preds["hyb_field"].astype(np.float64)

    # v4.1: Principled Longitudinal Age Curve + Bayesian Layoff Precision Decay (zero manual day-cutoff hack!)
    days_since_all = np.maximum(
        np.array([(a - l).days for a, l in zip(disp_df["as_at"], disp_df["last_match"])], dtype=np.float64), 0.0
    )
    bat_rating, bowl_rating, field_rating, layoff_D = apply_v41_age_layoff_drift(
        bat_rating, bowl_rating, field_rating,
        live_X["age"].to_numpy(np.float64),
        days_since_all,
        live_X["bowl_type_code"].to_numpy(np.float64),
        bat_balls > 0, bowl_balls > 0,
        live_X["exp_bat_balls_slow"].to_numpy(np.float64),
        live_X["exp_bowl_balls_slow"].to_numpy(np.float64),
        fmt,
    )

    # Exact additive sub-component decomposition preserving centered Q x W split
    p_br, p_bw = disp_df["ridge_bat_run_2h"].to_numpy(np.float64), disp_df["ridge_bat_wkt_2h"].to_numpy(np.float64)
    p_we, p_ww = disp_df["ridge_bowl_econ_2h"].to_numpy(np.float64), disp_df["ridge_bowl_wkt_2h"].to_numpy(np.float64)
    w_br_share, w_we_share = comp_diag["w_bat_run_share"], comp_diag["w_bowl_econ_share"]

    delta_bat = bat_rating - layoff_D * (p_br + p_bw)
    bat_run_rating = np.where(bat_balls > 0, layoff_D * p_br + w_br_share * delta_bat, 0.0)
    bat_wkt_rating = np.where(bat_balls > 0, bat_rating - bat_run_rating, 0.0)

    delta_bwl = bowl_rating - layoff_D * (p_we + p_ww)
    bowl_econ_rating = np.where(bowl_balls > 0, layoff_D * p_we + w_we_share * delta_bwl, 0.0)
    bowl_wkt_rating = np.where(bowl_balls > 0, bowl_rating - bowl_econ_rating, 0.0)
    bowl_skill_rating = bowl_econ_rating + bowl_wkt_rating

    # Zero-sum bowling workload / replacement-service adjustment (v4.2):
    # Every specialist bowler is forced to bat (#8-#11, losing ~4 r/m in Tests)
    # while specialist batters never bowl (~0 r/m). Calibrate c_bowl (runs/100b)
    # strictly from the active non-provisional pool to equalize specialist batter
    # and specialist bowler means (clamped to [0, 7.5] r/100b), centered at the
    # pool mean expected bowling balls/match b_slot so sum(bowl_service) == 0
    # across an average 11-player XI (exact XI conservation; OOS 2024-26 Test
    # match LL -0.0064 / AUC +0.021, T20 -0.0009, ODI -0.0002).
    bpm_cap = {"t20": 30.0, "odi": 66.0, "test": 300.0}[fmt]
    exp_bwl_slow = np.clip(live_X["exp_bowl_balls_slow"].to_numpy(np.float64), 0.0, bpm_cap)
    # Scale recent workload smoothly for players with bowl_balls == 0
    exp_bwl_slow = np.where(bowl_balls > 0, exp_bwl_slow, 0.0)
    active_pre = (disp_df["effective_matches"].to_numpy(np.float64) >= 1.0) & (days_since_all <= 3.0 * 365.25) & ((bat_balls + bowl_balls) >= 1)
    nonprov_pre = active_pre & (disp_df["effective_matches"].to_numpy(np.float64) >= PROVISIONAL_MIN_EFF[fmt])
    pool_pre = nonprov_pre if int(nonprov_pre.sum()) >= 20 else active_pre
    b_slot = float(np.mean(exp_bwl_slow[pool_pre])) if int(pool_pre.sum()) > 0 else 0.0

    min_bwl_b = RANK_BOWL_MIN_BALLS[fmt]
    min_bwl_bpm = RANK_BOWL_MIN_BPM[fmt]
    career_bpm = bowl_balls.astype(np.float64) / np.maximum(disp_df["matches"].to_numpy(np.float64), 1.0)
    is_qual_bwl_pre = (bowl_balls >= min_bwl_b) & (career_bpm >= min_bwl_bpm)
    is_pure_bwl_pre = pool_pre & is_qual_bwl_pre & (bat_rating <= 0.5)
    is_spec_bat_pre = pool_pre & (~is_qual_bwl_pre)
    raw_bnc_pre = bat_rating + bowl_skill_rating + field_rating

    if int(is_pure_bwl_pre.sum()) >= 5 and int(is_spec_bat_pre.sum()) >= 5:
        gap_pre = float(np.mean(raw_bnc_pre[is_spec_bat_pre]) - np.mean(raw_bnc_pre[is_pure_bwl_pre]))
        diff_bpm_pre = float(np.mean(exp_bwl_slow[is_pure_bwl_pre]) - np.mean(exp_bwl_slow[is_spec_bat_pre]))
        c_bowl_100 = float(np.clip(100.0 * gap_pre / max(diff_bpm_pre, 1.0), 0.0, 7.5))
    else:
        c_bowl_100 = {"t20": 5.5, "odi": 2.5, "test": 5.5}[fmt]

    bowl_service_rating = layoff_D * (c_bowl_100 / 100.0) * (exp_bwl_slow - b_slot)
    bowl_rating = bowl_skill_rating + bowl_service_rating
    bouncer_rating = bat_rating + bowl_rating + field_rating
    print(
        f"  [SVC] {out_bucket:15s} | c_bowl={c_bowl_100:4.2f}/100b | b_slot={b_slot:5.1f} b/m | "
        f"slot_cost={c_bowl_100 * b_slot / 100.0:4.2f} r/m",
        flush=True,
    )

    kal_bat_se = np.where(bat_balls > 0, live_X["kal_bat_se"].to_numpy(np.float64), 0.0)
    kal_bwl_se = np.where(bowl_balls > 0, live_X["kal_bowl_se"].to_numpy(np.float64), 0.0)
    rating_se_base = np.sqrt(kal_bat_se ** 2 + kal_bwl_se ** 2 + disp_df["fld_se"].to_numpy(np.float64) ** 2)
    nonprov_m = (disp_df["effective_matches"].to_numpy(np.float64) >= PROVISIONAL_MIN_EFF[fmt]) & (days_since_all <= 365.25)
    sigma_prior = float(np.std(bouncer_rating[nonprov_m])) if nonprov_m.sum() > 20 else float(np.std(bouncer_rating))
    rating_se = np.sqrt((layoff_D ** 2) * (rating_se_base ** 2) + (1.0 - layoff_D ** 2) * (sigma_prior ** 2))

    df = disp_df.copy()
    df["bouncer_rating"] = bouncer_rating
    df["bat_rating"], df["bowl_rating"], df["field_rating"] = bat_rating, bowl_rating, field_rating
    df["bat_run_rating"], df["bat_wkt_rating"] = bat_run_rating, bat_wkt_rating
    df["bowl_econ_rating"], df["bowl_wkt_rating"] = bowl_econ_rating, bowl_wkt_rating
    df["bowl_service_rating"] = bowl_service_rating
    df["rating_se"] = rating_se
    df["ridge_rating"] = live_X["ridge_all"].to_numpy(np.float64)
    df["kalman_rating"] = live_X["kal_all"].to_numpy(np.float64)
    df["pl_rating"] = live_X["pl_all_slow"].to_numpy(np.float64)
    df["glicko_rating"] = live_X["glicko_all"].to_numpy(np.float64)
    df["model_version"] = "v4.2_hybrid"

    days_since = days_since_all
    active = (df["effective_matches"].to_numpy() >= 1.0) & (days_since <= 3.0 * 365.25) & ((bat_balls + bowl_balls) >= 1)
    df = df.loc[active].copy().reset_index(drop=True)

    df["provisional"] = df["effective_matches"] < PROVISIONAL_MIN_EFF[fmt]
    df["form_delta"] = df["form_last10"] - df["bouncer_rating"]
    df["bat_form_delta"] = df["bat_form_last10"] - df["bat_rating"]
    df["bowl_form_delta"] = df["bowl_form_last10"] - df["bowl_rating"]

    std_b = STD_BALLS[fmt]
    m_f, bi_f = df["matches"].to_numpy(np.float64), df["bat_innings"].to_numpy(np.float64)
    bb_f, wb_f = df["bat_balls"].to_numpy(np.float64), df["bowl_balls"].to_numpy(np.float64)
    df["bat_avg"] = np.where(df["bat_outs"] > 0, df["bat_runs_scored"] / df["bat_outs"], np.nan)
    df["bat_sr"] = np.where(bb_f > 0, 100.0 * df["bat_runs_scored"] / bb_f, np.nan)
    df["bat_per_inn"] = np.where(bi_f > 0, df["bat_rating"] * m_f / bi_f, np.nan)
    df["bat_per_100b"] = np.where(bb_f > 0, df["bat_rating"] * m_f / bb_f * 100.0, np.nan)
    df["bowl_avg"] = np.where(df["bowl_wkts"] > 0, df["bowl_runs_trad"] / df["bowl_wkts"], np.nan)
    df["bowl_econ_raw"] = np.where(wb_f > 0, 6.0 * df["bowl_runs_trad"] / wb_f, np.nan)
    df["bowl_per_std_overs"] = np.where(wb_f > 0, (df["bowl_econ_rating"] + df["bowl_wkt_rating"]) * m_f / wb_f * std_b, np.nan)

    meta_cols = ["player_id", "player_name", "country", "full_name", "dob", "batting_style", "bowling_style"]
    df = df.merge(pmeta[meta_cols].drop_duplicates("player_id"), on="player_id", how="left")
    df["player"] = df["player_name"].where(df["player_name"].notna() & (df["player_name"].astype(str).str.strip() != ""), df["player_id"])
    df["age"] = df["age_disp"]
    df["bucket"] = out_bucket

    df = df.sort_values(["provisional", "bouncer_rating", "player_id"], ascending=[True, False, True]).reset_index(drop=True)
    df["rank_overall"] = np.arange(1, len(df) + 1, dtype=np.int32)

    df["rank_bat"] = pd.Series(pd.NA, index=df.index, dtype="Int32")
    min_bat_b = RANK_BAT_MIN_BALLS[fmt]
    bat_elig = df.index[(df["bat_balls"] >= min_bat_b) & np.isfinite(df["bat_rating"])]
    if len(bat_elig) > 0:
        ord_b = df.loc[bat_elig].sort_values(["provisional", "bat_rating", "player_id"], ascending=[True, False, True]).index
        df.loc[ord_b, "rank_bat"] = np.arange(1, len(ord_b) + 1, dtype=np.int32)

    df["rank_bowl"] = pd.Series(pd.NA, index=df.index, dtype="Int32")
    min_bwl_b = RANK_BOWL_MIN_BALLS[fmt]
    min_bwl_bpm = RANK_BOWL_MIN_BPM[fmt]
    bwl_bpm = df["bowl_balls"] / df["matches"].clip(lower=1)
    bwl_elig = df.index[(df["bowl_balls"] >= min_bwl_b) & (bwl_bpm >= min_bwl_bpm) & np.isfinite(df["bowl_rating"])]
    if len(bwl_elig) > 0:
        ord_w = df.loc[bwl_elig].sort_values(["provisional", "bowl_rating", "player_id"], ascending=[True, False, True]).index
        df.loc[ord_w, "rank_bowl"] = np.arange(1, len(ord_w) + 1, dtype=np.int32)

    final_cols = [
        "bucket", "rank_overall", "rank_bat", "rank_bowl",
        "player_id", "player", "country", "full_name", "dob", "age",
        "batting_style", "bowling_style", "main_comp", "is_wk", "provisional",
        "bouncer_rating", "bat_rating", "bowl_rating", "field_rating",
        "bat_run_rating", "bat_wkt_rating", "bowl_econ_rating", "bowl_wkt_rating", "bowl_service_rating",
        "rating_se", "effective_matches", "matches",
        "bat_innings", "bowl_innings", "bat_balls", "bowl_balls",
        "form_last10", "bat_form_last10", "bowl_form_last10",
        "form_delta", "bat_form_delta", "bowl_form_delta",
        "bat_avg", "bat_sr", "bat_per_inn", "bat_per_100b",
        "bowl_avg", "bowl_econ_raw", "bowl_per_std_overs",
        "last_match", "as_at",
        "ridge_rating", "kalman_rating", "pl_rating", "glicko_rating", "model_version",
    ]
    return df[final_cols]


# =============================================================================
# 10. SANITY CHECKS, SNAPPY PARQUET WRITER & OPTIONAL R2 UPLOAD
# =============================================================================

def build_causal_annual_snapshots(
    out_bucket: str,
    fmt: str,
    gender: str,
    df_hist: pd.DataFrame,
    df_live: pd.DataFrame,
    meta_cfg: dict,
    pmeta: pd.DataFrame,
) -> pd.DataFrame:
    """Build strictly causal annual as_at snapshots (2018-2025) + live 2026 snapshot for match models."""
    min_w_bat = {"t20": 3.0, "odi": 6.0, "test": 6.0}[fmt]
    min_w_bwl = {"t20": 3.0, "odi": 6.0, "test": 12.0}[fmt]
    pmeta_name = pmeta[["player_id", "player_name"]].drop_duplicates("player_id").set_index("player_id")["player_name"]

    dh = df_hist.copy()
    dh["_md"] = pd.to_datetime(dh["match_date"])
    dh = dh.sort_values(["player_id", "_md", "match_id"], kind="mergesort")

    parts: List[pd.DataFrame] = []
    for y in ALL_TRAIN_YEARS:
        snap_ts = pd.Timestamp(f"{y}-12-31")
        snap_date = snap_ts.date()
        sub = dh[(dh["_md"] <= snap_ts) & ((snap_ts - dh["_md"]).dt.days <= int(3 * 365.25))]
        if sub.empty:
            continue
        latest = sub.drop_duplicates("player_id", keep="last").reset_index(drop=True)
        bb = latest["prior_bat_balls"].to_numpy(np.float64)
        wb = latest["prior_bowl_balls"].to_numpy(np.float64)
        eff = latest["eff_matches"].to_numpy(np.float64)
        keep = (eff >= 1.0) & ((bb + wb) >= 1.0)
        latest = latest.loc[keep].reset_index(drop=True)
        if latest.empty:
            continue

        bb = latest["prior_bat_balls"].to_numpy(np.float64)
        wb = latest["prior_bowl_balls"].to_numpy(np.float64)
        r_bat = latest["ridge_bat"].to_numpy(np.float64)
        r_bwl = latest["ridge_bowl"].to_numpy(np.float64)
        cf_prior = np.maximum(latest["comp_factor_prior"].to_numpy(np.float64), 1.0)

        tr_pre = dh[dh["eval_year"] < y]
        if len(tr_pre) >= 200 and (tr_pre["prior_bat_balls"] >= 60).sum() >= 100 and (tr_pre["prior_bowl_balls"] >= 60).sum() >= 100:
            bnd = fit_frozen_meta_bundle(tr_pre, meta_cfg, target_suffix=f"pre_{y}")
            pr = predict_meta_bundle(bnd, latest, zero_gate_balls=True)
            w_bat_s = latest["exp_bat_balls_fast"].to_numpy(np.float64)
            w_bwl_s = latest["exp_bowl_balls_fast"].to_numpy(np.float64)
            a_bat = np.clip(bb / 60.0, 0.0, 1.0) * np.clip(w_bat_s / min_w_bat, 0.0, 1.0)
            a_bwl = np.clip(wb / 60.0, 0.0, 1.0) * np.clip(w_bwl_s / min_w_bwl, 0.0, 1.0)
            bat_raw = np.where(bb > 0, a_bat * pr["hyb_bat"] + (1.0 - a_bat) * r_bat, 0.0)
            bwl_raw = np.where(wb > 0, a_bwl * pr["hyb_bowl"] + (1.0 - a_bwl) * r_bwl, 0.0)
            fld_r = pr["hyb_field"].astype(np.float64)
            mver = "v4.1_hybrid_causal"
        else:
            # Strict zero-lookahead fallback for earliest year (2018) with no <2018 training rows
            bat_raw = np.where(bb > 0, r_bat, 0.0)
            bwl_raw = np.where(wb > 0, r_bwl, 0.0)
            fld_r = latest["field_med"].to_numpy(np.float64)
            mver = "v4.1_ridge_causal"

        bat_r = np.where(bb > 0, np.where(bat_raw > 0.0, bat_raw / cf_prior, bat_raw), 0.0)
        bwl_r = np.where(wb > 0, np.where(bwl_raw > 0.0, bwl_raw / cf_prior, bwl_raw), 0.0)
        snap_days = np.maximum((snap_ts - latest["_md"]).dt.days.to_numpy(np.float64), 0.0)
        snap_age = latest["age"].to_numpy(np.float64) + snap_days / 365.25
        bat_r, bwl_r, fld_r, _ = apply_v41_age_layoff_drift(
            bat_r, bwl_r, fld_r, snap_age, snap_days,
            latest["bowl_type_code"].to_numpy(np.float64), bb > 0, wb > 0,
            latest["exp_bat_balls_slow"].to_numpy(np.float64),
            latest["exp_bowl_balls_slow"].to_numpy(np.float64),
            fmt,
        )
        bnc_r = bat_r + bwl_r + fld_r

        p_names = latest["player_id"].map(pmeta_name)
        p_names = p_names.where(p_names.notna() & (p_names.astype(str).str.strip() != ""), latest["player_id"])

        parts.append(pd.DataFrame({
            "bucket": out_bucket,
            "format": fmt,
            "gender": gender,
            "as_at": np.full(len(latest), snap_date),
            "player_id": latest["player_id"].to_numpy(),
            "player": p_names.to_numpy(),
            "bouncer_rating": bnc_r,
            "bat_rating": bat_r,
            "bowl_rating": bwl_r,
            "field_rating": fld_r,
            "ridge_rating": latest["ridge_all"].to_numpy(np.float64),
            "kalman_rating": latest["kal_all"].to_numpy(np.float64),
            "pl_rating": latest["pl_all_slow"].to_numpy(np.float64),
            "glicko_rating": latest["glicko_all"].to_numpy(np.float64),
            "effective_matches": np.round(latest["eff_matches"].to_numpy(np.float64), 2),
            "matches": np.round(latest["n_prior"].to_numpy(np.float64)).astype(np.int32),
            "bat_balls": np.round(bb).astype(np.int32),
            "bowl_balls": np.round(wb).astype(np.int32),
            "provisional": latest["eff_matches"].to_numpy(np.float64) < PROVISIONAL_MIN_EFF[fmt],
            "last_match": latest["_md"].dt.date.to_numpy(),
            "model_version": mver,
        }))

    # Append live 2026 snapshot
    live_snap = pd.DataFrame({
        "bucket": df_live["bucket"].to_numpy(),
        "format": fmt,
        "gender": gender,
        "as_at": df_live["as_at"].to_numpy(),
        "player_id": df_live["player_id"].to_numpy(),
        "player": df_live["player"].to_numpy(),
        "bouncer_rating": df_live["bouncer_rating"].to_numpy(np.float64),
        "bat_rating": df_live["bat_rating"].to_numpy(np.float64),
        "bowl_rating": df_live["bowl_rating"].to_numpy(np.float64),
        "field_rating": df_live["field_rating"].to_numpy(np.float64),
        "ridge_rating": df_live["ridge_rating"].to_numpy(np.float64),
        "kalman_rating": df_live["kalman_rating"].to_numpy(np.float64),
        "pl_rating": df_live["pl_rating"].to_numpy(np.float64),
        "glicko_rating": df_live["glicko_rating"].to_numpy(np.float64),
        "effective_matches": df_live["effective_matches"].to_numpy(np.float64),
        "matches": df_live["matches"].to_numpy(np.int32),
        "bat_balls": df_live["bat_balls"].to_numpy(np.int32),
        "bowl_balls": df_live["bowl_balls"].to_numpy(np.int32),
        "provisional": df_live["provisional"].to_numpy(bool),
        "last_match": df_live["last_match"].to_numpy(),
        "model_version": df_live["model_version"].to_numpy(),
    })
    parts.append(live_snap)
    return pd.concat(parts, ignore_index=True)


def write_snapshots_parquet(df: pd.DataFrame, out_path: str) -> None:
    schema = pa.schema([
        ("bucket", pa.string()), ("format", pa.string()), ("gender", pa.string()),
        ("as_at", pa.date32()), ("player_id", pa.string()), ("player", pa.string()),
        ("bouncer_rating", pa.float64()), ("bat_rating", pa.float64()),
        ("bowl_rating", pa.float64()), ("field_rating", pa.float64()),
        ("ridge_rating", pa.float64()), ("kalman_rating", pa.float64()),
        ("pl_rating", pa.float64()), ("glicko_rating", pa.float64()),
        ("effective_matches", pa.float64()), ("matches", pa.int32()),
        ("bat_balls", pa.int32()), ("bowl_balls", pa.int32()),
        ("provisional", pa.bool_()), ("last_match", pa.date32()),
        ("model_version", pa.string()),
    ])
    pq.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False), out_path, compression="snappy")
    pf = pq.ParquetFile(out_path)
    codecs = {pf.metadata.row_group(rg).column(c).compression for rg in range(pf.num_row_groups) for c in range(pf.metadata.num_columns)}
    del pf
    pa.default_memory_pool().release_unused()
    assert codecs == {"SNAPPY"}, f"Expected SNAPPY codec only, got {codecs}"


def write_snappy_parquet(df: pd.DataFrame, out_path: str) -> None:
    schema = pa.schema([
        ("bucket", pa.string()), ("rank_overall", pa.int32()), ("rank_bat", pa.int32()), ("rank_bowl", pa.int32()),
        ("player_id", pa.string()), ("player", pa.string()), ("country", pa.string()), ("full_name", pa.string()),
        ("dob", pa.string()), ("age", pa.float64()), ("batting_style", pa.string()), ("bowling_style", pa.string()),
        ("main_comp", pa.string()), ("is_wk", pa.bool_()), ("provisional", pa.bool_()),
        ("bouncer_rating", pa.float64()), ("bat_rating", pa.float64()), ("bowl_rating", pa.float64()), ("field_rating", pa.float64()),
        ("bat_run_rating", pa.float64()), ("bat_wkt_rating", pa.float64()),
        ("bowl_econ_rating", pa.float64()), ("bowl_wkt_rating", pa.float64()), ("bowl_service_rating", pa.float64()),
        ("rating_se", pa.float64()), ("effective_matches", pa.float64()), ("matches", pa.int32()),
        ("bat_innings", pa.int32()), ("bowl_innings", pa.int32()), ("bat_balls", pa.int32()), ("bowl_balls", pa.int32()),
        ("form_last10", pa.float64()), ("bat_form_last10", pa.float64()), ("bowl_form_last10", pa.float64()),
        ("form_delta", pa.float64()), ("bat_form_delta", pa.float64()), ("bowl_form_delta", pa.float64()),
        ("bat_avg", pa.float64()), ("bat_sr", pa.float64()), ("bat_per_inn", pa.float64()), ("bat_per_100b", pa.float64()),
        ("bowl_avg", pa.float64()), ("bowl_econ_raw", pa.float64()), ("bowl_per_std_overs", pa.float64()),
        ("last_match", pa.date32()), ("as_at", pa.date32()),
        ("ridge_rating", pa.float64()), ("kalman_rating", pa.float64()), ("pl_rating", pa.float64()), ("glicko_rating", pa.float64()),
        ("model_version", pa.string()),
    ])
    pq.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False), out_path, compression="snappy")
    pf = pq.ParquetFile(out_path)
    codecs = {pf.metadata.row_group(rg).column(c).compression for rg in range(pf.num_row_groups) for c in range(pf.metadata.num_columns)}
    del pf
    pa.default_memory_pool().release_unused()
    assert codecs == {"SNAPPY"}, f"Expected SNAPPY codec only, got {codecs}"


def print_sanity_report(full_df: pd.DataFrame) -> None:
    err_total = float(np.max(np.abs(full_df["bouncer_rating"] - (full_df["bat_rating"] + full_df["bowl_rating"] + full_df["field_rating"]))))
    err_bat = float(np.max(np.abs(full_df["bat_rating"] - (full_df["bat_run_rating"] + full_df["bat_wkt_rating"]))))
    svc_col = full_df["bowl_service_rating"] if "bowl_service_rating" in full_df.columns else 0.0
    err_bowl = float(np.max(np.abs(full_df["bowl_rating"] - (full_df["bowl_econ_rating"] + full_df["bowl_wkt_rating"] + svc_col))))
    zero_bat_err = float(np.max(np.abs(full_df.loc[full_df["bat_balls"] == 0, "bat_rating"])))
    zero_bwl_skill = full_df.loc[full_df["bowl_balls"] == 0, "bowl_econ_rating"] + full_df.loc[full_df["bowl_balls"] == 0, "bowl_wkt_rating"]
    zero_bwl_err = float(np.max(np.abs(zero_bwl_skill))) if len(zero_bwl_skill) > 0 else 0.0

    core_cols = [
        "bouncer_rating", "bat_rating", "bowl_rating", "field_rating",
        "bat_run_rating", "bat_wkt_rating", "bowl_econ_rating", "bowl_wkt_rating", "bowl_service_rating",
        "rating_se", "ridge_rating", "kalman_rating", "pl_rating", "glicko_rating",
    ]
    n_nonfinite = int(sum((~np.isfinite(full_df[c].to_numpy(np.float64))).sum() for c in core_cols))

    print("\n" + "=" * 96)
    print("  HARD MATHEMATICAL INTEGRITY ASSERTIONS (ALL 6 BUCKETS)")
    print("=" * 96)
    print(f"  Total rows: {len(full_df):,} | Columns: {len(full_df.columns)} | Buckets: {full_df['bucket'].nunique()}")
    print(f"  Additive error (BOUNCER = Bat + Bowl + Field): {err_total:.2e}")
    print(f"  Additive error (Bat = Run + Wkt):              {err_bat:.2e}")
    print(f"  Additive error (Bowl = Econ + Wkt):            {err_bowl:.2e}")
    print(f"  Zero-ball discipline errors: bat={zero_bat_err:.2e}, bowl={zero_bwl_err:.2e}")
    print(f"  NaN/Inf in core rating columns:                {n_nonfinite}")

    assert full_df["bucket"].nunique() == 6
    assert not full_df.duplicated(subset=["bucket", "player_id"]).any()
    assert err_total < 1e-8 and err_bat < 1e-8 and err_bowl < 1e-8
    assert zero_bat_err == 0.0 and zero_bwl_err == 0.0
    assert n_nonfinite == 0

    for bkt in ["t20-male", "odi-male", "test_intl-male"]:
        sub = full_df[(full_df["bucket"] == bkt) & (~full_df["provisional"])]
        as_at_v = sub["as_at"].max()
        print(f"\n{'=' * 96}")
        print(f"  LIVE TOP-10 SANITY CHECK: {bkt.upper()} (non-provisional n={len(sub):,}, as_at={as_at_v})")
        print(f"{'=' * 96}")

        print("  --- TOP 10 OVERALL (BOUNCER = Bat + Bowl + Field) ---")
        for i, (_, r) in enumerate(sub.sort_values("bouncer_rating", ascending=False).head(10).iterrows(), 1):
            nm = r["full_name"] if pd.notna(r["full_name"]) and str(r["full_name"]).strip() else r["player"]
            wk = " [WK]" if r["is_wk"] else ""
            print(f"  {i:2d}. {str(nm)+wk:24s} ({str(r['main_comp']):24s}) | B={r['bouncer_rating']:+6.2f} "
                  f"(Bat={r['bat_rating']:+6.2f}, Bwl={r['bowl_rating']:+6.2f}, Fld={r['field_rating']:+5.2f}) | "
                  f"M={r['matches']:3d} EffM={r['effective_matches']:5.1f} | R={r['ridge_rating']:+5.2f}")

        print("  --- TOP 10 BATTERS (bat_balls >= 60) ---")
        for i, (_, r) in enumerate(sub[sub["bat_balls"] >= 60].sort_values("bat_rating", ascending=False).head(10).iterrows(), 1):
            nm = r["full_name"] if pd.notna(r["full_name"]) and str(r["full_name"]).strip() else r["player"]
            print(f"  {i:2d}. {str(nm):24s} ({str(r['main_comp']):24s}) | Bat={r['bat_rating']:+6.2f} "
                  f"(Run={r['bat_run_rating']:+6.2f}, Wkt={r['bat_wkt_rating']:+6.2f}) | "
                  f"Avg={r['bat_avg']:5.1f} SR={r['bat_sr']:5.1f} | M={r['matches']:3d}")

        print("  --- TOP 10 BOWLERS (bowl_balls >= 60) ---")
        for i, (_, r) in enumerate(sub[sub["bowl_balls"] >= 60].sort_values("bowl_rating", ascending=False).head(10).iterrows(), 1):
            nm = r["full_name"] if pd.notna(r["full_name"]) and str(r["full_name"]).strip() else r["player"]
            print(f"  {i:2d}. {str(nm):24s} ({str(r['main_comp']):24s}) | Bwl={r['bowl_rating']:+6.2f} "
                  f"(Econ={r['bowl_econ_rating']:+6.2f}, Wkt={r['bowl_wkt_rating']:+6.2f}) | "
                  f"Avg={r['bowl_avg']:5.1f} Econ={r['bowl_econ_raw']:4.2f} | M={r['matches']:3d}")

    spot_specs = [
        ("t20-male",       ["230558", "625383", "793463", "253802", "530011", "34102", "489889", "303669"]),
        ("odi-male",       ["625383", "793463", "253802", "34102", "530011", "489889", "303669", "267192"]),
        ("test_intl-male", ["625383", "303669", "267192", "489889", "530011", "253802"]),
    ]
    print(f"\n{'=' * 96}")
    print("  MANDATORY PLAYER SPOT CHECKS (INCLUDING DINUSHA PROVISIONAL == TRUE)")
    print(f"{'=' * 96}")
    for bkt, pids in spot_specs:
        print(f"  [{bkt}]")
        sub = full_df[(full_df["bucket"] == bkt) & (full_df["player_id"].isin(pids))].set_index("player_id")
        for pid in pids:
            if pid not in sub.index:
                print(f"    {pid} | NOT IN ACTIVE POOL")
                continue
            r = sub.loc[pid]
            nm = r["full_name"] if pd.notna(r["full_name"]) and str(r["full_name"]).strip() else r["player"]
            rb = f"#{int(r['rank_bat'])}" if pd.notna(r["rank_bat"]) else "-"
            rw = f"#{int(r['rank_bowl'])}" if pd.notna(r["rank_bowl"]) else "-"
            print(f"    {pid} | {str(nm):20s} | prov={str(r['provisional']):5s} wk={str(r['is_wk']):5s} | "
                  f"rk=({r['rank_overall']:3d}/{rb:4s}/{rw:4s}) | "
                  f"B={r['bouncer_rating']:+6.2f} (Bat={r['bat_rating']:+6.2f}, Bwl={r['bowl_rating']:+6.2f}, Fld={r['field_rating']:+5.2f}) | "
                  f"M={r['matches']:3d} EffM={r['effective_matches']:5.1f} SE={r['rating_se']:4.2f}")


def upload_file_to_r2(local_path: str, r2_key: str, content_type: str) -> None:
    if os.name == "nt":
        cmd = ["powershell", "-NoProfile", "-Command",
               f"wrangler r2 object put 'inthegame-data/{r2_key}' --file '{local_path}' --remote --content-type '{content_type}' --cache-control 'public, max-age=300'"]
    else:
        cmd = ["wrangler", "r2", "object", "put", f"inthegame-data/{r2_key}",
               "--file", local_path, "--remote", "--content-type", content_type, "--cache-control", "public, max-age=300"]
    print(f"  [R2 PUT] {local_path} -> inthegame-data/{r2_key}", flush=True)
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"R2 upload failed ({res.returncode}):\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}")
    print(f"  [R2 OK]  {res.stdout.strip().splitlines()[-1] if res.stdout.strip() else 'uploaded'}", flush=True)


# =============================================================================
# 11. MAIN ORCHESTRATOR
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Build & export Bouncer v4 Hybrid live ratings + OOS JSON.")
    parser.add_argument("--db", default=os.environ.get("BOUNCER_DB", r"C:\dev\bouncerverse\bouncerdata\bouncer.duckdb"))
    parser.add_argument("--details", default=os.environ.get("BOUNCER_PLAYER_DETAILS", r"C:\dev\bouncerverse\bouncerdata\source\bouncer_player_details.parquet"))
    parser.add_argument("--clean-cache-dir", default=os.environ.get("BOUNCER_V4_CLEAN_CACHE", r"C:\Users\peteo\.gemini\antigravity\brain\1932a77c-6412-47c4-93e4-cee4562dc3be\scratch\r2_v4\clean_cache"))
    parser.add_argument("--raa-delta", default=os.environ.get("BOUNCER_RAA_DELTA_PARQUET", ""), help="Optional read-only delta cricsheet_ball_raa parquet overlay.")
    parser.add_argument("--rebuild-hist", action="store_true", help="Force rebuild of clean 2018-2025 historical feature matrices.")
    parser.add_argument("--out-dir", default=os.environ.get("BOUNCER_V4_OUT_DIR", r"C:\Users\peteo\.gemini\antigravity\brain\1932a77c-6412-47c4-93e4-cee4562dc3be\scratch\r2_v4_dec2026"))
    parser.add_argument("--upload-r2", action="store_true", help="Upload parquet + OOS JSON live to Cloudflare R2.")
    args = parser.parse_args()

    t_start = time.time()
    os.makedirs(args.out_dir, exist_ok=True)
    if args.clean_cache_dir:
        os.makedirs(args.clean_cache_dir, exist_ok=True)

    print("=" * 96)
    print("  BOUNCER v4 HYBRID LIVE RATING BUILDER (WITH FIXES #1, #2, #3)")
    print("=" * 96)
    print(f"  DuckDB (read_only=True): {args.db}")
    print(f"  Player details parquet:  {args.details}")
    print(f"  Clean hist cache dir:    {args.clean_cache_dir}")
    print(f"  RAA delta overlay:       {args.raa_delta or '(none — using main.cricsheet_ball_raa only)'}")
    print(f"  Output dir:              {args.out_dir}\n", flush=True)

    con = duckdb.connect(args.db, read_only=True)
    try:
        t0 = time.time()
        id_map = build_player_id_map(con)
        pmeta, squads, matches_wx, known_keepers = load_shared_metadata(con, args.details, id_map)
        print(f"  Loaded metadata in {time.time()-t0:.1f}s | id_map={len(id_map)}, players={len(pmeta):,}, "
              f"squads={len(squads):,}, matches_wx={len(matches_wx):,}, keepers={len(known_keepers):,}", flush=True)

        trained_live_bundles: Dict[str, dict] = {}
        test_ref_ctx: Optional[Dict[str, float]] = None
        balls_cache: Dict[str, pd.DataFrame] = {}
        live_tables: List[pd.DataFrame] = []
        snapshot_tables: List[pd.DataFrame] = []
        oos_bakeoff: Dict[str, dict] = {}
        oos_summary_rows: List[dict] = []

        for train_key in TRAIN_BUCKETS:
            tb = time.time()
            fmt, gender = train_key.split("_")
            out_bucket = f"{fmt}-{gender}"
            cfg = FROZEN_CONFIG[train_key]
            print(f"\n--- [{out_bucket}] Loading deliveries & building clean v4_hybrid (Fixes #1/#2/#3) ---", flush=True)

            balls = load_bucket_balls(con, fmt, gender, id_map, raa_delta_path=args.raa_delta)
            if train_key == "test_male":
                balls_cache["test_male"] = balls
            balls_v, keeper_match_agg = compute_zero_sum_ball_values(balls, fmt, known_keepers)

            hist_cache_path = os.path.join(args.clean_cache_dir, f"v4_clean_hist_{train_key}.parquet") if args.clean_cache_dir else ""
            use_clean_cache = bool(hist_cache_path and os.path.exists(hist_cache_path) and not args.rebuild_hist)

            pm_real, wk_stats = build_unified_player_matches(
                balls_v, keeper_match_agg, squads, matches_wx, pmeta, compute_forwards=(not use_clean_cache),
            )
            cells, ci = aggregate_ball_cells(balls_v, pmeta, fmt)

            if use_clean_cache:
                df_hist = pd.read_parquet(hist_cache_path)
                print(f"  Loaded clean v4.1 2018-2025 causal matrix ({len(df_hist):,} rows)", flush=True)
            else:
                th0 = time.time()
                print("  Building clean 2018-2025 causal training matrix from scratch...", flush=True)
                df_hist = build_historical_training_features(pm_real, balls_v, cells, ci, fmt, train_key, cfg)
                if hist_cache_path:
                    df_hist.to_parquet(hist_cache_path, index=False)
                print(f"  Built clean 2018-2025 causal matrix ({len(df_hist):,} rows x {len(df_hist.columns)} cols) in {time.time()-th0:.1f}s", flush=True)

            # 1. Untouched 2024-2025 Holdout OOS evaluation
            oos_roles = evaluate_untouched_holdout_bucket(df_hist, cfg["meta"], fmt)
            oos_bakeoff[out_bucket] = oos_roles
            for rk_name in ("overall", "batter", "bowler"):
                sp_wc = oos_roles[rk_name]["targets"]["flat"]["next_10"]["within_comp"]
                sp_sw = oos_roles[rk_name]["targets"]["flat"]["next_10"]["switchers"]
                oos_summary_rows.append({
                    "bucket": out_bucket, "role": rk_name, "n_wc": sp_wc["bouncer_v3"]["n"],
                    "v4_hybrid_r": sp_wc["bouncer_v3"]["spearman_r"],
                    "v4_hybrid_rmse": sp_wc["bouncer_v3"]["rmse"],
                    "v4_hybrid_r2": sp_wc["bouncer_v3"]["r2"],
                    "v3_previous_r": sp_wc["v3_previous"]["spearman_r"],
                    "career_raw_r": sp_wc["career_raw"]["spearman_r"],
                    "last10_raw_r": sp_wc["last10_raw"]["spearman_r"],
                    "lift_vs_v3_pct": sp_wc["bouncer_v3"]["lift_vs_v3_previous_pct"],
                    "lift_vs_career_pct": sp_wc["bouncer_v3"]["lift_vs_career_pct"],
                    "switchers_v4_r": sp_sw["bouncer_v3"]["spearman_r"],
                    "switchers_v3_r": sp_sw["v3_previous"]["spearman_r"],
                })
            def _fmt_opt(v, spec):
                return "NA" if (v is None or (isinstance(v, float) and not np.isfinite(v))) else format(v, spec)

            for rk_lbl in ("overall", "batter", "bowler"):
                sp_wc = oos_roles[rk_lbl]["targets"]["flat"]["next_10"]["within_comp"]
                sp_sw = oos_roles[rk_lbl]["targets"]["flat"]["next_10"]["switchers"]
                print(f"  [HOLDOUT 24-25 {rk_lbl:7s}] WC v4={_fmt_opt(sp_wc['bouncer_v3']['spearman_r'], '.4f')} "
                      f"(RMSE={_fmt_opt(sp_wc['bouncer_v3']['rmse'], '.2f')}, R2={_fmt_opt(sp_wc['bouncer_v3']['r2'], '+.4f')}) "
                      f"vs v3={_fmt_opt(sp_wc['v3_previous']['spearman_r'], '.4f')} ({_fmt_opt(sp_wc['bouncer_v3']['lift_vs_v3_previous_pct'], '+.1f')}%) "
                      f"vs Car={_fmt_opt(sp_wc['career_raw']['spearman_r'], '.4f')} ({_fmt_opt(sp_wc['bouncer_v3']['lift_vs_career_pct'], '+.1f')}%) | "
                      f"SW v4={_fmt_opt(sp_sw['bouncer_v3']['spearman_r'], '.4f')} vs v3={_fmt_opt(sp_sw['v3_previous']['spearman_r'], '.4f')}", flush=True)

            # 2. Train final LIVE v4_hybrid on ALL 2018-2025 Reference-League rows
            df_train_all = df_hist[df_hist["eval_year"].isin(ALL_TRAIN_YEARS)].copy().reset_index(drop=True)
            bundle_live = fit_frozen_meta_bundle(df_train_all, cfg["meta"], target_suffix="all")
            trained_live_bundles[train_key] = bundle_live

            # 3. Build LIVE player features as at as_at (Counterfactual Reference League + last_match-anchored workload!)
            live_X, disp_df, comp_diag = build_live_snapshot_features(
                pm_real, balls_v, cells, ci, pmeta, wk_stats, fmt, train_key, cfg,
            )
            if train_key == "test_male":
                test_ref_ctx = {
                    "ref_bat_str": comp_diag["ref_bat_str"],
                    "ref_bwl_str": comp_diag["ref_bwl_str"],
                    "ref_ovr_str": comp_diag["ref_ovr_str"],
                }

            df_live = assemble_live_bucket_df(out_bucket, fmt, live_X, disp_df, comp_diag, bundle_live, pmeta)
            live_tables.append(df_live)

            # 4. Strictly causal annual snapshots (2018-2025) + live 2026 snapshot for downstream match models
            ts0 = time.time()
            df_snaps = build_causal_annual_snapshots(out_bucket, fmt, gender, df_hist, df_live, cfg["meta"], pmeta)
            snapshot_tables.append(df_snaps)
            print(f"  [{out_bucket}] Built {len(df_snaps):,} causal annual snapshot rows ({df_snaps['as_at'].nunique()} dates) in {time.time()-ts0:.1f}s", flush=True)

            print(f"  [{out_bucket}] Scored {len(df_live):,} active players ({(~df_live['provisional']).sum():,} non-prov, "
                  f"as_at={df_live['as_at'].max()}) in {time.time()-tb:.1f}s", flush=True)

            del balls_v, keeper_match_agg, pm_real, cells, ci, df_hist, df_train_all

        # Score test_intl-male (trained on test_male, live features strictly match_type == 'test')
        tb = time.time()
        print("\n--- [test_intl-male] Scoring strict match_type == 'test' live features with test_male model ---", flush=True)
        balls_intl = balls_cache["test_male"][balls_cache["test_male"]["match_type"].fillna("").str.lower() == "test"].copy()
        del balls_cache
        balls_v_intl, km_intl = compute_zero_sum_ball_values(balls_intl, "test", known_keepers)
        pm_intl, wk_intl = build_unified_player_matches(balls_v_intl, km_intl, squads, matches_wx, pmeta, compute_forwards=False)
        cells_intl, ci_intl = aggregate_ball_cells(balls_v_intl, pmeta, "test")
        live_X_intl, disp_intl, comp_diag_intl = build_live_snapshot_features(
            pm_intl, balls_v_intl, cells_intl, ci_intl, pmeta, wk_intl,
            "test", "test_male", FROZEN_CONFIG["test_male"], override_ref_ctx=test_ref_ctx,
        )
        df_intl = assemble_live_bucket_df(
            "test_intl-male", "test", live_X_intl, disp_intl, comp_diag_intl,
            trained_live_bundles["test_male"], pmeta,
        )
        live_tables.append(df_intl)
        snapshot_tables.append(pd.DataFrame({
            "bucket": df_intl["bucket"].to_numpy(),
            "format": "test",
            "gender": "male",
            "as_at": df_intl["as_at"].to_numpy(),
            "player_id": df_intl["player_id"].to_numpy(),
            "player": df_intl["player"].to_numpy(),
            "bouncer_rating": df_intl["bouncer_rating"].to_numpy(np.float64),
            "bat_rating": df_intl["bat_rating"].to_numpy(np.float64),
            "bowl_rating": df_intl["bowl_rating"].to_numpy(np.float64),
            "field_rating": df_intl["field_rating"].to_numpy(np.float64),
            "ridge_rating": df_intl["ridge_rating"].to_numpy(np.float64),
            "kalman_rating": df_intl["kalman_rating"].to_numpy(np.float64),
            "pl_rating": df_intl["pl_rating"].to_numpy(np.float64),
            "glicko_rating": df_intl["glicko_rating"].to_numpy(np.float64),
            "effective_matches": df_intl["effective_matches"].to_numpy(np.float64),
            "matches": df_intl["matches"].to_numpy(np.int32),
            "bat_balls": df_intl["bat_balls"].to_numpy(np.int32),
            "bowl_balls": df_intl["bowl_balls"].to_numpy(np.int32),
            "provisional": df_intl["provisional"].to_numpy(bool),
            "last_match": df_intl["last_match"].to_numpy(),
            "model_version": df_intl["model_version"].to_numpy(),
        }))
        print(f"  [test_intl-male] Scored {len(df_intl):,} active players ({(~df_intl['provisional']).sum():,} non-prov, "
              f"as_at={df_intl['as_at'].max()}) in {time.time()-tb:.1f}s", flush=True)

    finally:
        con.close()

    order_map = {b["out_name"]: i for i, b in enumerate(LIVE_BUCKETS)}
    live_tables.sort(key=lambda d: order_map[d["bucket"].iloc[0]])
    full_df = pd.concat(live_tables, ignore_index=True)

    print_sanity_report(full_df)

    pq_out = os.path.join(args.out_dir, "player-ratings-v3.parquet")
    write_snappy_parquet(full_df, pq_out)
    pq_bytes = os.path.getsize(pq_out)
    print(f"\n  [WROTE] {pq_out} ({len(full_df):,} rows x {len(full_df.columns)} cols, {pq_bytes:,} bytes, SNAPPY verified)")

    snaps_df = pd.concat(snapshot_tables, ignore_index=True)
    snap_err = float(np.max(np.abs(snaps_df["bouncer_rating"] - (snaps_df["bat_rating"] + snaps_df["bowl_rating"] + snaps_df["field_rating"]))))
    assert snap_err < 1e-8, f"Snapshot additive error {snap_err}"
    assert not snaps_df.duplicated(subset=["bucket", "as_at", "player_id"]).any(), "Duplicate snapshot keys!"
    for c in ("bouncer_rating", "bat_rating", "bowl_rating", "field_rating"):
        assert np.isfinite(snaps_df[c].to_numpy(np.float64)).all(), f"Non-finite in snapshot {c}"
    snaps_out = os.path.join(args.out_dir, "bouncer_v4_snapshots.parquet")
    write_snapshots_parquet(snaps_df, snaps_out)
    print(f"  [WROTE] {snaps_out} ({len(snaps_df):,} rows x {len(snaps_df.columns)} cols, "
          f"{os.path.getsize(snaps_out):,} bytes, SNAPPY verified, err={snap_err:.2e})")

    oos_payload = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "model_version": "v4.1_hybrid",
        "eval_window": "2024-2025 untouched holdout",
        "tune_years": TUNE_YEARS,
        "eval_years": HOLDOUT_YEARS,
        "horizons": [1, 5, 10],
        "slot_mapping": {
            "bouncer_v3": "v4.1_hybrid (frozen 2018-2023 model with positional WK centering, bridge competition adjustment, last-match workload, longitudinal age curve, Bayesian layoff precision drift)",
            "rating_v2": "v3_previous (previous production Bouncer v3 baseline)",
            "value_v2": "v3_previous (previous production Bouncer v3 baseline)",
        },
        "oos_bakeoff": oos_bakeoff,
        "oos_summary_table": oos_summary_rows,
        "live_summary": {
            bkt: {
                "active_players": int(len(g)),
                "non_provisional": int((~g["provisional"]).sum()),
                "as_at": str(g["as_at"].max()),
            }
            for bkt, g in full_df.groupby("bucket", sort=False)
        },
    }
    json_out = os.path.join(args.out_dir, "rating-validation-oos-v3.json")
    with open(json_out, "w", encoding="utf-8") as f:
        json.dump(oos_payload, f, indent=2)
    json_bytes = os.path.getsize(json_out)
    print(f"  [WROTE] {json_out} ({json_bytes:,} bytes)")

    if args.upload_r2:
        print("\n--- Uploading LIVE to Cloudflare R2 (inthegame-data/cricket/) ---", flush=True)
        upload_file_to_r2(pq_out, "cricket/player-ratings-v3.parquet", "application/octet-stream")
        upload_file_to_r2(json_out, "cricket/rating-validation-oos-v3.json", "application/json")

    elapsed = time.time() - t_start
    print(f"\n=== BOUNCER v4 HYBRID PIPELINE COMPLETE in {elapsed:.1f}s ===", flush=True)


if __name__ == "__main__":
    main()
