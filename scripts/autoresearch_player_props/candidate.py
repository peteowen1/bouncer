"""Editable candidate model for BOUNCER Cricket T20 Team Totals & Player Props Autoresearch.

Current version: h4_player_runs_nb_matchup_hetdisp
  - Inn1 Team Total: H1 champion
  - Top Team Batter: H2 champion
  - Top Team Bowler: H3 champion
  - Batter Runs O/U: Poisson + Tweedie(1.35) XGBoost + Log-Linear Ridge stack over
    player career/recent SR, survival, volume, causal/recent order, chasing truncation,
    venue par & opponent bowling strength + heteroscedastic NB dispersion head
    fitted strictly on <= 2024 expanding-year OOF NB-NLL.
"""
from __future__ import annotations

import math
import numpy as np
import pandas as pd
import xgboost as xgb
from scipy.optimize import minimize, minimize_scalar
from scipy.special import gammaln, logsumexp
from scipy.stats import norm
from sklearn.linear_model import Ridge
from sklearn.preprocessing import StandardScaler

MATCH_FEAT_COLS = [
    "is_club", "is_bbl", "is_ipl", "is_t20i", "bat1_chose_bat",
    "temp_avg", "diurnal_range", "wind_max", "log_precip", "abs_lat",
    "v_n_matches", "v_inn1_avg", "v_rpo", "v_wkt_rate", "v_six_rate", "v_four_rate",
    "v_pp_avg", "v_dth_rpo",
    "bat1_elo", "bwl1_elo", "elo_diff", "elo_abs_gap", "elo_match_qual",
    "bat1_inn_avg", "bwl1_conc_avg",
    "bat1_pp_raa", "bat1_mid_raa", "bat1_dth_raa",
    "bwl1_pp_c_raa", "bwl1_mid_c_raa", "bwl1_dth_c_raa",
    "bat1_wkt_lost_r", "bwl1_wkt_take_r",
    "bat1_xi_rpb", "bat1_xi_surv", "bat1_xi_bnd", "bat1_xi_six",
    "bwl1_xi_econ", "bwl1_xi_wkt", "bwl1_xi_dot",
]


def _enrich_match_features(df: pd.DataFrame) -> np.ndarray:
    d = df.copy()
    base = d[MATCH_FEAT_COLS].to_numpy(dtype=np.float64)
    elo_neg = np.maximum(0.0, -d["elo_diff"].to_numpy(dtype=np.float64)) / 100.0
    elo_pos = np.maximum(0.0, d["elo_diff"].to_numpy(dtype=np.float64)) / 100.0
    chose_c = d["bat1_chose_bat"].to_numpy(dtype=np.float64) - 0.5
    chose_club = chose_c * d["is_club"].to_numpy(dtype=np.float64)
    exp_tm_inn = 0.5 * (d["bat1_inn_avg"].to_numpy(dtype=np.float64) + d["bwl1_conc_avg"].to_numpy(dtype=np.float64))
    phase_edge = (
        6.0 * (d["bat1_pp_raa"].to_numpy(dtype=np.float64) + d["bwl1_pp_c_raa"].to_numpy(dtype=np.float64))
        + 9.0 * (d["bat1_mid_raa"].to_numpy(dtype=np.float64) + d["bwl1_mid_c_raa"].to_numpy(dtype=np.float64))
        + 5.0 * (d["bat1_dth_raa"].to_numpy(dtype=np.float64) + d["bwl1_dth_c_raa"].to_numpy(dtype=np.float64))
    )
    xi_edge = d["bat1_xi_rpb"].to_numpy(dtype=np.float64) * 6.0 + d["bwl1_xi_econ"].to_numpy(dtype=np.float64)
    extra = np.column_stack([elo_neg, elo_pos, chose_c, chose_club, exp_tm_inn, phase_edge, xi_edge])
    return np.nan_to_num(np.hstack([base, extra]), nan=0.0, posinf=0.0, neginf=0.0)


def _crps_local(y: np.ndarray, mu: np.ndarray, sd: np.ndarray) -> float:
    s = np.maximum(1.0, sd)
    z = (y - mu) / s
    return float(np.mean(s * (z * (2.0 * norm.cdf(z) - 1.0) + 2.0 * norm.pdf(z) - 1.0 / math.sqrt(math.pi))))


def _softmax_by_group(scores: np.ndarray, group_ids: np.ndarray) -> np.ndarray:
    """Fast vectorized within-XI softmax (strictly row-order invariant)."""
    s = np.asarray(scores, dtype=np.float64)
    # Sort indices by group_id stably so we can compute exact grouped logsumexp
    order = np.argsort(group_ids, kind="mergesort")
    g_sorted = group_ids[order]
    s_sorted = s[order]
    n = len(s)
    # Group boundaries
    starts = np.concatenate(([0], np.flatnonzero(g_sorted[1:] != g_sorted[:-1]) + 1))
    ends = np.concatenate((starts[1:], [n]))
    p_sorted = np.empty(n, dtype=np.float64)
    for st, en in zip(starts, ends):
        v = s_sorted[st:en]
        p = np.exp(v - logsumexp(v))
        p = np.maximum(1e-6, p)
        p /= p.sum()
        p_sorted[st:en] = p
    out = np.empty(n, dtype=np.float64)
    out[order] = p_sorted
    return out


def _group_mean(vals: np.ndarray, group_ids: np.ndarray) -> np.ndarray:
    """Strictly within-group mean (row-order invariant)."""
    order = np.argsort(group_ids, kind="mergesort")
    g_s = group_ids[order]
    v_s = vals[order]
    starts = np.concatenate(([0], np.flatnonzero(g_s[1:] != g_s[:-1]) + 1))
    ends = np.concatenate((starts[1:], [len(vals)]))
    m_s = np.empty(len(vals), dtype=np.float64)
    for st, en in zip(starts, ends):
        m_s[st:en] = float(np.mean(v_s[st:en]))
    out = np.empty(len(vals), dtype=np.float64)
    out[order] = m_s
    return out


def _build_sd_design(df: pd.DataFrame, mu: np.ndarray) -> np.ndarray:
    return np.column_stack([
        np.ones(len(df)),
        df["is_club"].to_numpy(dtype=np.float64),
        np.log(np.maximum(60.0, mu) / 160.0),
        np.minimum(4.0, df["elo_abs_gap"].to_numpy(dtype=np.float64) / 100.0),
        np.minimum(4.0, np.maximum(0.0, -df["elo_diff"].to_numpy(dtype=np.float64)) / 100.0),
        (df["v_wkt_rate"].to_numpy(dtype=np.float64) - 0.054) * 20.0,
    ])


def _fit_inn1_totals(tm: pd.DataFrame) -> dict:
    X = _enrich_match_features(tm)
    y = tm["inn1_runs"].to_numpy(dtype=np.float64)
    yrs = tm["match_year"].to_numpy(dtype=int)
    max_yr = int(np.max(yrs))
    oof_yrs = [yr for yr in sorted(np.unique(yrs)) if yr >= max_yr - 2]

    oof_r = np.full(len(tm), np.nan)
    oof_x = np.full(len(tm), np.nan)
    for yr in oof_yrs:
        tr = yrs < yr
        va = yrs == yr
        if np.sum(tr) < 300 or np.sum(va) < 30:
            continue
        w_tr = 0.5 ** (np.maximum(0.0, (yr - 1) - yrs[tr]) / 3.5)
        sc = StandardScaler()
        rd = Ridge(alpha=150.0)
        rd.fit(sc.fit_transform(X[tr]), y[tr], sample_weight=w_tr)
        oof_r[va] = rd.predict(sc.transform(X[va]))

        xm = xgb.XGBRegressor(
            n_estimators=220, max_depth=3, learning_rate=0.03,
            subsample=0.8, colsample_bytree=0.65, min_child_weight=30,
            reg_lambda=25.0, reg_alpha=2.0, random_state=42, n_jobs=4,
        )
        xm.fit(X[tr], y[tr], sample_weight=w_tr)
        oof_x[va] = xm.predict(X[va])

    ok = np.isfinite(oof_r) & np.isfinite(oof_x)
    def _obj_blend(par):
        w = 1.0 / (1.0 + math.exp(-float(par[0])))
        mu = (1.0 - w) * oof_r[ok] + w * oof_x[ok] + float(par[1])
        return float(np.mean((y[ok] - mu) ** 2)) + 0.01 * float(par[1]) ** 2

    opt_b = minimize(_obj_blend, [0.0, 0.0], method="BFGS")
    w_xgb = 1.0 / (1.0 + math.exp(-float(opt_b.x[0])))
    bias_m = float(opt_b.x[1])
    oof_mu = (1.0 - w_xgb) * oof_r[ok] + w_xgb * oof_x[ok] + bias_m

    X_sd = _build_sd_design(tm.iloc[np.where(ok)[0]], oof_mu)
    y_ok = y[ok]
    p0 = np.array([math.log(max(15.0, float(np.std(y_ok - oof_mu)))), 0.0, 0.0, 0.0, 0.0, 0.0])
    def _obj_sd(par):
        sd = np.exp(np.clip(X_sd @ par, math.log(12.0), math.log(75.0)))
        return _crps_local(y_ok, oof_mu, sd) + 0.05 * float(np.sum(par[1:] ** 2))
    beta_sd = minimize(_obj_sd, p0, method="BFGS").x

    w_full = 0.5 ** (np.maximum(0.0, max_yr - yrs) / 3.5)
    sc_full = StandardScaler()
    rd_full = Ridge(alpha=150.0)
    rd_full.fit(sc_full.fit_transform(X), y, sample_weight=w_full)
    xgb_mods = []
    for seed in (42, 101):
        xm = xgb.XGBRegressor(
            n_estimators=220, max_depth=3, learning_rate=0.03,
            subsample=0.8, colsample_bytree=0.65, min_child_weight=30,
            reg_lambda=25.0, reg_alpha=2.0, random_state=seed, n_jobs=4,
        )
        xm.fit(X, y, sample_weight=w_full)
        xgb_mods.append(xm)

    return {"scaler": sc_full, "ridge": rd_full, "xgb_mods": xgb_mods, "w_xgb": w_xgb, "bias": bias_m, "beta_sd": beta_sd}


def _predict_inn1_totals(m_mod: dict, tm: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    X = _enrich_match_features(tm)
    p_r = m_mod["ridge"].predict(m_mod["scaler"].transform(X))
    p_x = np.mean([xm.predict(X) for xm in m_mod["xgb_mods"]], axis=0)
    mu = np.clip((1.0 - m_mod["w_xgb"]) * p_r + m_mod["w_xgb"] * p_x + m_mod["bias"], 60.0, 265.0)
    sd = np.exp(np.clip(_build_sd_design(tm, mu) @ m_mod["beta_sd"], math.log(12.0), math.log(75.0)))
    return mu, sd


# ---- Top Team Batter Within-XI Conditional Softmax Stack ---------------------
def _build_batter_features(tp: pd.DataFrame) -> np.ndarray:
    g = tp["team_key"].to_numpy()
    pos_r = tp["causal_pos_rank"].to_numpy(dtype=np.float64)
    pos_c = tp["causal_pos_mean"].to_numpy(dtype=np.float64)
    pos_rec = tp["recent_pos_mean"].to_numpy(dtype=np.float64)
    bat_frac = tp["prior_batted_frac"].to_numpy(dtype=np.float64)
    rpb_c = tp["bat_rpb_career"].to_numpy(dtype=np.float64)
    rpb_r = tp["bat_rpb_recent"].to_numpy(dtype=np.float64)
    surv_c = tp["bat_surv_career"].to_numpy(dtype=np.float64)
    surv_r = tp["bat_surv_recent"].to_numpy(dtype=np.float64)
    bnd = tp["bat_bnd_rate"].to_numpy(dtype=np.float64)
    six = tp["bat_six_rate"].to_numpy(dtype=np.float64)
    bpi = tp["bat_balls_per_inn"].to_numpy(dtype=np.float64)
    rpi = tp["bat_runs_per_inn"].to_numpy(dtype=np.float64)
    nb = np.log1p(np.maximum(0.0, tp["bat_n_balls"].to_numpy(dtype=np.float64)))
    pp_sh = tp["bat_pp_share"].to_numpy(dtype=np.float64)
    dth_sh = tp["bat_dth_share"].to_numpy(dtype=np.float64)
    bwl_ov = tp["bwl_exp_overs_career"].to_numpy(dtype=np.float64)
    bwl_fr = tp["bwl_bowled_frac"].to_numpy(dtype=np.float64)

    # Expected batting average = rpb / (1 - surv)
    avg_c = rpb_c / np.maximum(0.015, 1.0 - surv_c)
    avg_r = rpb_r / np.maximum(0.015, 1.0 - surv_r)
    log_rpi = np.log1p(np.maximum(0.0, rpi))
    log_bpi = np.log1p(np.maximum(0.0, bpi))
    log_avg_c = np.log1p(np.maximum(0.0, avg_c))
    is_top3 = (pos_r <= 3).astype(np.float64)
    is_opener = (pos_r <= 2).astype(np.float64)
    is_tail = (pos_r >= 8).astype(np.float64)
    # Within-XI relative edges (strictly row-order invariant per 11-player team_key!)
    rel_rpi = rpi - _group_mean(rpi, g)
    rel_rpb = rpb_c - _group_mean(rpb_c, g)
    rel_avg = log_avg_c - _group_mean(log_avg_c, g)
    rel_pos = pos_c - _group_mean(pos_c, g)
    rel_bpi = bpi - _group_mean(bpi, g)

    # Context interactions (chasing / venue / team quality)
    is_ch = tp["is_chasing"].to_numpy(dtype=np.float64)
    v_inn = tp["v_inn1_avg"].to_numpy(dtype=np.float64)
    elo_d = tp["team_elo_diff"].to_numpy(dtype=np.float64) / 100.0

    X = np.column_stack([
        pos_r, np.log(pos_r), pos_c, pos_rec, pos_rec - pos_c,
        is_opener, is_top3, is_tail,
        bat_frac, np.log(np.maximum(0.05, bat_frac)),
        rpb_c, rpb_r, rpb_r - rpb_c,
        surv_c, surv_r, bnd, six,
        bpi, log_bpi, rpi, log_rpi,
        log_avg_c, np.log1p(np.maximum(0.0, avg_r)),
        nb, pp_sh, dth_sh, bwl_ov, bwl_fr,
        rel_rpi, rel_rpb, rel_avg, rel_pos, rel_bpi,
        is_ch * pos_r, is_ch * is_top3, (v_inn - 160.0) / 30.0 * pos_r, elo_d * is_top3,
    ])
    return np.nan_to_num(X, nan=0.0, posinf=0.0, neginf=0.0)


def _fit_conditional_softmax_linear(X: np.ndarray, y_dh: np.ndarray, group_ids: np.ndarray,
                                    weights: np.ndarray, l2: float = 1e-3) -> tuple[StandardScaler, np.ndarray]:
    """Exact within-XI conditional logit minimizing dead-heat cross-entropy via L-BFGS."""
    sc = StandardScaler()
    Xs = sc.fit_transform(X)
    # Pre-sort by group for ultra-fast exact vectorized gradient
    order = np.argsort(group_ids, kind="mergesort")
    g_s = group_ids[order]
    X_s = Xs[order]
    y_s = y_dh[order]
    w_s = weights[order]
    # Reshape directly into (G, 11, D) since every team_key has exact 11 players!
    G = len(y_s) // 11
    X3 = X_s.reshape(G, 11, -1)
    Y2 = y_s.reshape(G, 11)
    W1 = w_s.reshape(G, 11)[:, 0]
    W_sum = float(np.sum(W1))

    def _loss_and_grad(beta: np.ndarray):
        scores = np.einsum("gkd,d->gk", X3, beta)
        lse = logsumexp(scores, axis=1, keepdims=True)
        log_p = scores - lse
        p = np.exp(log_p)
        loss = -float(np.sum(W1[:, None] * Y2 * log_p)) / W_sum + 0.5 * l2 * float(np.dot(beta, beta))
        diff = (p - Y2) * (W1[:, None] / W_sum)
        grad = np.einsum("gk,gkd->d", diff, X3) + l2 * beta
        return loss, grad

    res = minimize(_loss_and_grad, np.zeros(X3.shape[2]), jac=True, method="L-BFGS-B", options={"maxiter": 250})
    return sc, res.x


def _fit_top_batter(tp: pd.DataFrame) -> dict:
    X = _build_batter_features(tp)
    y = tp["y_top_bat_dh"].to_numpy(dtype=np.float64)
    g = tp["team_key"].to_numpy()
    yrs = tp["match_year"].to_numpy(dtype=int)
    max_yr = int(np.max(yrs))
    oof_yrs = [yr for yr in sorted(np.unique(yrs)) if yr >= max_yr - 2]

    oof_lin = np.full(len(tp), np.nan)
    oof_xgb = np.full(len(tp), np.nan)

    for yr in oof_yrs:
        tr = yrs < yr
        va = yrs == yr
        if np.sum(tr) < 3000 or np.sum(va) < 300:
            continue
        w_tr = 0.5 ** (np.maximum(0.0, (yr - 1) - yrs[tr]) / 4.0)
        sc, beta = _fit_conditional_softmax_linear(X[tr], y[tr], g[tr], w_tr, l2=1.5e-3)
        oof_lin[va] = sc.transform(X[va]) @ beta

        xm = xgb.XGBRegressor(
            objective="reg:logistic",
            n_estimators=220, max_depth=3, learning_rate=0.04,
            subsample=0.8, colsample_bytree=0.7, min_child_weight=60,
            reg_lambda=25.0, reg_alpha=2.0, random_state=42, n_jobs=4,
        )
        xm.fit(X[tr], y[tr], sample_weight=w_tr)
        p_raw = np.clip(xm.predict(X[va]), 1e-5, 1.0 - 1e-5)
        oof_xgb[va] = np.log(p_raw / (1.0 - p_raw))

    ok = np.isfinite(oof_lin) & np.isfinite(oof_xgb)
    # Optimize blend weights (a_lin, a_xgb) via exact within-XI cross-entropy on <= 2024 OOF
    order = np.argsort(g[ok], kind="mergesort")
    l_s = oof_lin[ok][order].reshape(-1, 11)
    x_s = oof_xgb[ok][order].reshape(-1, 11)
    y_s = y[ok][order].reshape(-1, 11)

    def _obj_comb(par):
        s = par[0] * l_s + par[1] * x_s
        lp = s - logsumexp(s, axis=1, keepdims=True)
        return -float(np.mean(np.sum(y_s * lp, axis=1)))

    opt_c = minimize(_obj_comb, [0.7, 0.3], method="BFGS")
    w_lin, w_xgb = float(opt_c.x[0]), float(opt_c.x[1])

    # Fit final full <= 2024 models
    w_full = 0.5 ** (np.maximum(0.0, max_yr - yrs) / 4.0)
    sc_f, beta_f = _fit_conditional_softmax_linear(X, y, g, w_full, l2=1.5e-3)
    xgb_mods = []
    for seed in (42, 101):
        xm = xgb.XGBRegressor(
            objective="reg:logistic",
            n_estimators=220, max_depth=3, learning_rate=0.04,
            subsample=0.8, colsample_bytree=0.7, min_child_weight=60,
            reg_lambda=25.0, reg_alpha=2.0, random_state=seed, n_jobs=4,
        )
        xm.fit(X, y, sample_weight=w_full)
        xgb_mods.append(xm)

    return {"sc": sc_f, "beta": beta_f, "xgb_mods": xgb_mods, "w_lin": w_lin, "w_xgb": w_xgb}


def _predict_top_batter(b_mod: dict, tp: pd.DataFrame) -> np.ndarray:
    X = _build_batter_features(tp)
    s_lin = b_mod["sc"].transform(X) @ b_mod["beta"]
    p_x = np.mean([np.clip(xm.predict(X), 1e-5, 1.0 - 1e-5) for xm in b_mod["xgb_mods"]], axis=0)
    s_xgb = np.log(p_x / (1.0 - p_x))
    return _softmax_by_group(b_mod["w_lin"] * s_lin + b_mod["w_xgb"] * s_xgb, tp["team_key"].to_numpy())


# ---- Top Team Bowler Within-XI Conditional Softmax Stack ---------------------
def _build_bowler_features(tp: pd.DataFrame) -> np.ndarray:
    g = tp["team_key"].to_numpy()
    ov_c = tp["bwl_exp_overs_career"].to_numpy(dtype=np.float64)
    ov_r = tp["bwl_exp_overs_recent"].to_numpy(dtype=np.float64)
    b_fr = tp["bwl_bowled_frac"].to_numpy(dtype=np.float64)
    wr_c = tp["bwl_wkt_rate_career"].to_numpy(dtype=np.float64)
    wr_r = tp["bwl_wkt_rate_recent"].to_numpy(dtype=np.float64)
    ec_c = tp["bwl_econ_career"].to_numpy(dtype=np.float64)
    ec_r = tp["bwl_econ_recent"].to_numpy(dtype=np.float64)
    dot = tp["bwl_dot_rate"].to_numpy(dtype=np.float64)
    dth_sh = tp["bwl_dth_over_share"].to_numpy(dtype=np.float64)
    pp_sh = tp["bwl_pp_over_share"].to_numpy(dtype=np.float64)
    nb = np.log1p(np.maximum(0.0, tp["bwl_n_balls"].to_numpy(dtype=np.float64)))
    ov_rk = tp["bwl_ov_rank"].to_numpy(dtype=np.float64)
    ov_sh_c = tp["bwl_ov_share_career"].to_numpy(dtype=np.float64)
    ov_sh_r = tp["bwl_ov_share_recent"].to_numpy(dtype=np.float64)
    wkt_sh = tp["bwl_exp_wkt_share"].to_numpy(dtype=np.float64)
    pos_r = tp["causal_pos_rank"].to_numpy(dtype=np.float64)

    exp_w_c = np.maximum(0.01, ov_c * 6.0 * wr_c)
    exp_w_r = np.maximum(0.01, ov_r * 6.0 * wr_r)
    log_ov_c = np.log(np.maximum(0.05, ov_c))
    log_ov_r = np.log(np.maximum(0.05, ov_r))
    log_ew_c = np.log(exp_w_c)
    log_ew_r = np.log(exp_w_r)
    dth_exp_ov = ov_c * dth_sh
    pp_exp_ov = ov_c * pp_sh
    is_frontline = (ov_c >= 2.2).astype(np.float64)
    is_non_bwl = (b_fr < 0.12).astype(np.float64)

    # Within-XI relative edges (strictly row-order invariant)
    rel_ew = log_ew_c - _group_mean(log_ew_c, g)
    rel_ov = ov_c - _group_mean(ov_c, g)
    rel_dth = dth_exp_ov - _group_mean(dth_exp_ov, g)
    rel_wr = wr_c - _group_mean(wr_c, g)

    # Context interactions
    v_wr = (tp["v_wkt_rate"].to_numpy(dtype=np.float64) - 0.054) * 20.0
    opp_wl = (tp["opp_wkt_lost_r"].to_numpy(dtype=np.float64) - 0.054) * 20.0
    is_defending = 1.0 - tp["is_chasing"].to_numpy(dtype=np.float64)

    X = np.column_stack([
        ov_c, ov_r, ov_r - ov_c, log_ov_c, log_ov_r,
        b_fr, np.log(np.maximum(0.02, b_fr)),
        wr_c, wr_r, wr_r - wr_c,
        ec_c, ec_r, dot,
        dth_sh, pp_sh, dth_exp_ov, pp_exp_ov,
        nb, ov_rk, np.log(np.maximum(1.0, ov_rk)),
        ov_sh_c, ov_sh_r, wkt_sh, np.log(np.maximum(1e-3, wkt_sh)),
        log_ew_c, log_ew_r, is_frontline, is_non_bwl, pos_r,
        rel_ew, rel_ov, rel_dth, rel_wr,
        dth_exp_ov * is_defending, dth_exp_ov * v_wr, ov_c * opp_wl,
    ])
    return np.nan_to_num(X, nan=0.0, posinf=0.0, neginf=0.0)


def _fit_top_bowler(tp: pd.DataFrame) -> dict:
    # Train strictly on team-innings where at least 1 wicket fell (has_bwl_target == 1)
    tp_w = tp[tp["has_bwl_target"] == 1].reset_index(drop=True)
    X = _build_bowler_features(tp_w)
    y = tp_w["y_top_bwl_dh"].to_numpy(dtype=np.float64)
    g = tp_w["team_key"].to_numpy()
    yrs = tp_w["match_year"].to_numpy(dtype=int)
    max_yr = int(np.max(yrs))
    oof_yrs = [yr for yr in sorted(np.unique(yrs)) if yr >= max_yr - 2]

    oof_lin = np.full(len(tp_w), np.nan)
    oof_xgb = np.full(len(tp_w), np.nan)

    for yr in oof_yrs:
        tr = yrs < yr
        va = yrs == yr
        if np.sum(tr) < 3000 or np.sum(va) < 300:
            continue
        w_tr = 0.5 ** (np.maximum(0.0, (yr - 1) - yrs[tr]) / 3.5)
        sc, beta = _fit_conditional_softmax_linear(X[tr], y[tr], g[tr], w_tr, l2=1.5e-3)
        oof_lin[va] = sc.transform(X[va]) @ beta

        xm = xgb.XGBRegressor(
            objective="reg:logistic",
            n_estimators=220, max_depth=3, learning_rate=0.04,
            subsample=0.8, colsample_bytree=0.7, min_child_weight=60,
            reg_lambda=25.0, reg_alpha=2.0, random_state=42, n_jobs=4,
        )
        xm.fit(X[tr], y[tr], sample_weight=w_tr)
        p_raw = np.clip(xm.predict(X[va]), 1e-5, 1.0 - 1e-5)
        oof_xgb[va] = np.log(p_raw / (1.0 - p_raw))

    ok = np.isfinite(oof_lin) & np.isfinite(oof_xgb)
    order = np.argsort(g[ok], kind="mergesort")
    l_s = oof_lin[ok][order].reshape(-1, 11)
    x_s = oof_xgb[ok][order].reshape(-1, 11)
    y_s = y[ok][order].reshape(-1, 11)

    def _obj_comb(par):
        s = par[0] * l_s + par[1] * x_s
        lp = s - logsumexp(s, axis=1, keepdims=True)
        return -float(np.mean(np.sum(y_s * lp, axis=1)))

    opt_c = minimize(_obj_comb, [0.7, 0.3], method="BFGS")
    w_lin, w_xgb = float(opt_c.x[0]), float(opt_c.x[1])

    w_full = 0.5 ** (np.maximum(0.0, max_yr - yrs) / 3.5)
    sc_f, beta_f = _fit_conditional_softmax_linear(X, y, g, w_full, l2=1.5e-3)
    xgb_mods = []
    for seed in (42, 101):
        xm = xgb.XGBRegressor(
            objective="reg:logistic",
            n_estimators=220, max_depth=3, learning_rate=0.04,
            subsample=0.8, colsample_bytree=0.7, min_child_weight=60,
            reg_lambda=25.0, reg_alpha=2.0, random_state=seed, n_jobs=4,
        )
        xm.fit(X, y, sample_weight=w_full)
        xgb_mods.append(xm)

    return {"sc": sc_f, "beta": beta_f, "xgb_mods": xgb_mods, "w_lin": w_lin, "w_xgb": w_xgb}


def _predict_top_bowler(w_mod: dict, tp: pd.DataFrame) -> np.ndarray:
    X = _build_bowler_features(tp)
    s_lin = w_mod["sc"].transform(X) @ w_mod["beta"]
    p_x = np.mean([np.clip(xm.predict(X), 1e-5, 1.0 - 1e-5) for xm in w_mod["xgb_mods"]], axis=0)
    s_xgb = np.log(p_x / (1.0 - p_x))
    return _softmax_by_group(w_mod["w_lin"] * s_lin + w_mod["w_xgb"] * s_xgb, tp["team_key"].to_numpy())


# ---- Individual Batter Runs O/U (NB Distribution + Heteroscedastic Size) -----
def _build_runs_features(tp: pd.DataFrame) -> np.ndarray:
    X_bat = _build_batter_features(tp)
    extra = np.column_stack([
        tp["is_chasing"].to_numpy(dtype=np.float64),
        tp["is_club"].to_numpy(dtype=np.float64),
        tp["is_bbl"].to_numpy(dtype=np.float64),
        tp["is_ipl"].to_numpy(dtype=np.float64),
        tp["bat1_chose_bat"].to_numpy(dtype=np.float64),
        tp["v_inn1_avg"].to_numpy(dtype=np.float64),
        tp["v_rpo"].to_numpy(dtype=np.float64),
        tp["v_wkt_rate"].to_numpy(dtype=np.float64),
        tp["v_six_rate"].to_numpy(dtype=np.float64),
        tp["team_inn_avg"].to_numpy(dtype=np.float64),
        tp["opp_conc_avg"].to_numpy(dtype=np.float64),
        tp["opp_wkt_take_r"].to_numpy(dtype=np.float64),
        tp["team_elo_diff"].to_numpy(dtype=np.float64) / 100.0,
        tp["team_pp_raa"].to_numpy(dtype=np.float64),
        tp["team_dth_raa"].to_numpy(dtype=np.float64),
        tp["opp_dth_c_raa"].to_numpy(dtype=np.float64),
        tp["temp_avg"].to_numpy(dtype=np.float64),
        tp["diurnal_range"].to_numpy(dtype=np.float64),
    ])
    return np.nan_to_num(np.hstack([X_bat, extra]), nan=0.0, posinf=0.0, neginf=0.0)


def _build_runs_disp_design(tp: pd.DataFrame, mu: np.ndarray) -> np.ndarray:
    pos = tp["causal_pos_rank"].to_numpy(dtype=np.float64)
    return np.column_stack([
        np.ones(len(tp)),
        np.log(np.maximum(0.5, mu) / 15.0),
        (pos - 4.0) / 3.0,
        (pos <= 2).astype(np.float64),
        (pos >= 6).astype(np.float64),
        tp["prior_batted_frac"].to_numpy(dtype=np.float64) - 0.75,
        tp["is_chasing"].to_numpy(dtype=np.float64),
        tp["is_club"].to_numpy(dtype=np.float64),
    ])


def _nb_nll_mean(y: np.ndarray, mu: np.ndarray, size: np.ndarray) -> float:
    m = np.maximum(0.05, mu)
    r = np.clip(size, 0.15, 200.0)
    lp = gammaln(y + r) - gammaln(r) - gammaln(y + 1.0) + r * np.log(r / (r + m)) + y * np.log(m / (r + m))
    return -float(np.mean(lp))


def _fit_player_runs(tp: pd.DataFrame) -> dict:
    # Fit on top-8 projected batters (covers all top-7 evaluation targets + smooth boundary)
    sub = tp[tp["causal_pos_rank"] <= 8].reset_index(drop=True)
    X = _build_runs_features(sub)
    y = sub["actual_runs"].to_numpy(dtype=np.float64)
    yrs = sub["match_year"].to_numpy(dtype=int)
    max_yr = int(np.max(yrs))
    oof_yrs = [yr for yr in sorted(np.unique(yrs)) if yr >= max_yr - 2]

    oof_p = np.full(len(sub), np.nan)
    oof_t = np.full(len(sub), np.nan)
    oof_r = np.full(len(sub), np.nan)

    for yr in oof_yrs:
        tr = yrs < yr
        va = yrs == yr
        if np.sum(tr) < 3000 or np.sum(va) < 300:
            continue
        w_tr = 0.5 ** (np.maximum(0.0, (yr - 1) - yrs[tr]) / 3.5)

        sc = StandardScaler()
        rd = Ridge(alpha=300.0)
        rd.fit(sc.fit_transform(X[tr]), np.log1p(y[tr]), sample_weight=w_tr)
        oof_r[va] = np.maximum(0.3, np.expm1(np.clip(rd.predict(sc.transform(X[va])), 0.0, 4.5)))

        xp = xgb.XGBRegressor(
            objective="count:poisson",
            n_estimators=220, max_depth=3, learning_rate=0.04,
            subsample=0.8, colsample_bytree=0.65, min_child_weight=50,
            reg_lambda=25.0, reg_alpha=2.0, random_state=42, n_jobs=4,
        )
        xp.fit(X[tr], y[tr], sample_weight=w_tr)
        oof_p[va] = np.maximum(0.3, xp.predict(X[va]))

        xt = xgb.XGBRegressor(
            objective="reg:tweedie", tweedie_variance_power=1.35,
            n_estimators=240, max_depth=3, learning_rate=0.035,
            subsample=0.8, colsample_bytree=0.60, min_child_weight=60,
            reg_lambda=30.0, reg_alpha=2.0, random_state=77, n_jobs=4,
        )
        xt.fit(X[tr], y[tr], sample_weight=w_tr)
        oof_t[va] = np.maximum(0.3, xt.predict(X[va]))

    # Optimize 3-learner log-space blend + scale calibration strictly on top-7 <= 2024 OOF NB-NLL
    ok = np.isfinite(oof_p) & np.isfinite(oof_t) & np.isfinite(oof_r) & (sub["causal_pos_rank"].to_numpy() <= 7)
    L_mat = np.column_stack([np.log(oof_p[ok]), np.log(oof_t[ok]), np.log(oof_r[ok])])
    y_ok = y[ok]

    def _softmax3(z):
        u = np.array([0.0, z[0], z[1]], dtype=np.float64)
        u -= np.max(u)
        e = np.exp(u)
        return e / e.sum()

    def _obj_w(par):
        w = _softmax3(par[:2])
        mu = np.exp(L_mat @ w + par[2])
        sz = np.full(len(y_ok), math.exp(np.clip(par[3], math.log(0.2), math.log(50.0))))
        return _nb_nll_mean(y_ok, mu, sz) + 0.005 * par[2] ** 2

    opt_w = minimize(_obj_w, [0.0, -0.5, 0.0, math.log(0.7)], method="BFGS")
    w3 = _softmax3(opt_w.x[:2])
    bias_r = float(opt_w.x[2])
    oof_mu = np.exp(L_mat @ w3 + bias_r)

    # Fit heteroscedastic NB dispersion head on exact <= 2024 OOF NB-NLL
    X_disp = _build_runs_disp_design(sub.iloc[np.where(ok)[0]], oof_mu)
    p0 = np.zeros(X_disp.shape[1], dtype=np.float64)
    p0[0] = float(opt_w.x[3])

    def _obj_disp(par):
        sz = np.exp(np.clip(X_disp @ par, math.log(0.18), math.log(80.0)))
        return _nb_nll_mean(y_ok, oof_mu, sz) + 0.002 * float(np.sum(par[1:] ** 2))

    beta_disp = minimize(_obj_disp, p0, method="BFGS").x

    # Fit final <= 2024 models
    w_full = 0.5 ** (np.maximum(0.0, max_yr - yrs) / 3.5)
    sc_f = StandardScaler()
    rd_f = Ridge(alpha=300.0)
    rd_f.fit(sc_f.fit_transform(X), np.log1p(y), sample_weight=w_full)

    xp_mods = []
    xt_mods = []
    for seed in (42, 101):
        xp = xgb.XGBRegressor(
            objective="count:poisson",
            n_estimators=220, max_depth=3, learning_rate=0.04,
            subsample=0.8, colsample_bytree=0.65, min_child_weight=50,
            reg_lambda=25.0, reg_alpha=2.0, random_state=seed, n_jobs=4,
        )
        xp.fit(X, y, sample_weight=w_full)
        xp_mods.append(xp)

        xt = xgb.XGBRegressor(
            objective="reg:tweedie", tweedie_variance_power=1.35,
            n_estimators=240, max_depth=3, learning_rate=0.035,
            subsample=0.8, colsample_bytree=0.60, min_child_weight=60,
            reg_lambda=30.0, reg_alpha=2.0, random_state=seed + 35, n_jobs=4,
        )
        xt.fit(X, y, sample_weight=w_full)
        xt_mods.append(xt)

    return {
        "sc": sc_f, "ridge": rd_f, "xp_mods": xp_mods, "xt_mods": xt_mods,
        "w3": w3, "bias": bias_r, "beta_disp": beta_disp,
    }


def _predict_player_runs(r_mod: dict, tp: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    X = _build_runs_features(tp)
    p_r = np.maximum(0.3, np.expm1(np.clip(r_mod["ridge"].predict(r_mod["sc"].transform(X)), 0.0, 4.5)))
    p_p = np.maximum(0.3, np.mean([m.predict(X) for m in r_mod["xp_mods"]], axis=0))
    p_t = np.maximum(0.3, np.mean([m.predict(X) for m in r_mod["xt_mods"]], axis=0))
    w3 = r_mod["w3"]
    mu = np.clip(np.exp(w3[0] * np.log(p_p) + w3[1] * np.log(p_t) + w3[2] * np.log(p_r) + r_mod["bias"]), 0.25, 70.0)
    sz = np.exp(np.clip(_build_runs_disp_design(tp, mu) @ r_mod["beta_disp"], math.log(0.18), math.log(80.0)))
    return mu, sz


def fit_candidate(train_data: dict) -> dict:
    tm = train_data["match_df"]
    tp = train_data["player_df"]

    inn1_mod = _fit_inn1_totals(tm)
    bat_mod = _fit_top_batter(tp)
    bwl_mod = _fit_top_bowler(tp)
    runs_mod = _fit_player_runs(tp)

    return {
        "name": "h4_player_runs_nb_matchup_hetdisp",
        "inn1_mod": inn1_mod,
        "bat_mod": bat_mod,
        "bwl_mod": bwl_mod,
        "runs_mod": runs_mod,
    }


def predict_candidate(model: dict, test_data: dict) -> dict:
    tm = test_data["match_df"]
    tp = test_data["player_df"]

    mu_m, sd_m = _predict_inn1_totals(model["inn1_mod"], tm)
    match_pred = pd.DataFrame({
        "match_id": tm["match_id"].to_numpy(),
        "pred_inn1_mu": mu_m,
        "pred_inn1_sd": sd_m,
    })

    p_bat = _predict_top_batter(model["bat_mod"], tp)
    p_bwl = _predict_top_bowler(model["bwl_mod"], tp)
    mu_r, sz_r = _predict_player_runs(model["runs_mod"], tp)

    player_pred = pd.DataFrame({
        "match_id": tp["match_id"].to_numpy(),
        "innings_bat": tp["innings_bat"].to_numpy(),
        "player_id": tp["player_id"].to_numpy(),
        "pred_top_bat_p": p_bat,
        "pred_top_bwl_p": p_bwl,
        "pred_runs_mu": mu_r,
        "pred_runs_size": sz_r,
    })
    return {"match_pred": match_pred, "player_pred": player_pred}
