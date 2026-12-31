"""Unit tests for unpriced-field mass adjustment and exact dead-heat Back/Lay Kelly."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

_SCRIPT = Path(__file__).with_name("eval_top_batter_betfair_oos.py")
_SPEC = importlib.util.spec_from_file_location("eval_top_batter_betfair_oos", _SCRIPT)
_MOD = importlib.util.module_from_spec(_SPEC)
assert _SPEC and _SPEC.loader
_SPEC.loader.exec_module(_MOD)


def _sample_df() -> pd.DataFrame:
    return pd.DataFrame({
        "market_id": ["m1", "m1", "m1", "m2", "m2", "m2"],
        "selection_id": ["1", "2", "3", "4", "5", "6"],
        "is_priced": [True, True, False, True, True, True],
        "closing_fair_p": [0.60, 0.40, np.nan, 0.50, 0.30, 0.20],
        "closing_raw_p": [0.63, 0.42, np.nan, 0.52, 0.31, 0.21],
        "p_mc_causal": [0.50, 0.30, 0.20, 0.55, 0.25, 0.20],
        "y_dh": [0.0, 0.0, 1.0, 1.0, 0.0, 0.0],
    })


def test_unpriced_mass_adjust_sums_and_order_invariance() -> None:
    df = _sample_df()
    adj = _MOD.unpriced_mass_adjust(df)
    assert np.isclose(adj.iloc[0], 0.60 * 0.80)
    assert np.isclose(adj.iloc[1], 0.40 * 0.80)
    assert np.isnan(adj.iloc[2])
    assert np.isclose(adj.iloc[3:6].sum(), 1.0, atol=1e-6)

    perm = df.iloc[[4, 2, 0, 5, 1, 3]].copy()
    adj_p = _MOD.unpriced_mass_adjust(perm).reindex(df.index)
    np.testing.assert_allclose(adj.fillna(-1.0), adj_p.fillna(-1.0), atol=1e-12)


def test_unpriced_mass_blend_is_order_invariant_and_bounded() -> None:
    df = _sample_df()
    bl = _MOD.unpriced_mass_blend(df, w_model=0.25)
    assert bl.iloc[2] != bl.iloc[2]  # NaN for unpriced runner
    assert ((bl.dropna() > 0.0) & (bl.dropna() < 1.0)).all()
    perm = df.iloc[[5, 1, 3, 2, 4, 0]].copy()
    bl_p = _MOD.unpriced_mass_blend(perm, w_model=0.25).reindex(df.index)
    np.testing.assert_allclose(bl.fillna(-1.0), bl_p.fillna(-1.0), atol=1e-12)


def test_unpriced_mass_diagnostics_captures_unpriced_winner() -> None:
    df = pd.DataFrame({
        "market_id": ["m1", "m1", "m2", "m2", "m3", "m3"],
        "is_priced": [True, False, True, False, True, False],
        "p_mc_causal": [0.95, 0.05, 0.80, 0.20, 0.60, 0.40],
        "y_dh": [1.0, 0.0, 1.0, 0.0, 0.0, 1.0],
        "closing_raw_p": [1.05, np.nan, 1.00, np.nan, 0.90, np.nan],
    })
    d = _MOD.unpriced_mass_diagnostics(df)
    assert d["markets_n"] == 3
    assert np.isclose(d["unpriced_wins_sum"], 1.0)
    assert d["corr_mc_unpr_vs_actual"] > 0.8


def test_exact_dh_back_lay_kelly_payout_and_slippage() -> None:
    # Single dead-heat runner: y_dh=0.5 at odds=4.0 => gross=2.0, net Back = +0.94, net Lay/liab = -1/3
    r0 = _MOD.exact_dh_back_lay_kelly(
        y_dh=np.array([0.5, 0.0]),
        p_mod=np.array([0.45, 0.05]),
        p_mkt_ref=np.array([0.45, 0.05]),
        odds=np.array([4.0, 4.0]),
        mkts=np.array(["m1", "m2"]),
        comm=0.06,
        shrink=0.5,
        slippage=0.0,
        n_boot=200,
    )
    assert r0["back"]["bets"] == 1
    assert np.isclose(r0["back"]["roi_pct"], 94.0, atol=1e-2)
    assert r0["lay"]["bets"] == 1
    assert np.isclose(r0["lay"]["roi_pct"], 94.0 / 3.0, atol=1e-2)

    r_slip = _MOD.exact_dh_back_lay_kelly(
        y_dh=np.array([0.0, 0.0]),
        p_mod=np.array([0.10, 0.10]),
        p_mkt_ref=np.array([0.10, 0.10]),
        odds=np.array([5.0, 5.0]),
        mkts=np.array(["m1", "m2"]),
        comm=0.06,
        shrink=0.5,
        slippage=0.10,
        n_boot=200,
    )
    assert r_slip["lay"]["roi_pct"] < _MOD.exact_dh_back_lay_kelly(
        y_dh=np.array([0.0, 0.0]),
        p_mod=np.array([0.10, 0.10]),
        p_mkt_ref=np.array([0.10, 0.10]),
        odds=np.array([5.0, 5.0]),
        mkts=np.array(["m1", "m2"]),
        comm=0.06,
        shrink=0.5,
        slippage=0.0,
        n_boot=200,
    )["lay"]["roi_pct"]


def test_blended_causal_pos_and_stochastic_order_mc() -> None:
    pos = _MOD.blended_causal_pos(
        pos_slow=np.array([5.0, 2.0, 7.0]),
        pos_fast=np.array([4.0, 2.0, 7.0]),
        pos_team=np.array([1.5, np.nan, 8.0]),
        n_team_wt=np.array([4.0, 0.0, 3.0]),
        bat_rate_team=np.array([0.95, np.nan, 0.30]),
        bat_rate_fast=np.array([0.90, 0.95, 0.35]),
    )
    assert pos[0] < 3.0  # Strong team-specific opener promotion overrides slow #5
    assert np.isclose(pos[1], 2.0)  # Missing team history falls back cleanly
    assert pos[2] > 7.5  # Low bat_rate tailender pushed further down

    rpb = np.array([1.40, 1.38, 1.42, 1.35, 1.32, 1.25, 1.15, 0.95, 0.80, 0.70, 0.60])
    surv = np.array([0.950, 0.945, 0.950, 0.942, 0.938, 0.930, 0.920, 0.900, 0.885, 0.875, 0.865])
    mu_pos = np.array([1.2, 1.9, 3.1, 4.0, 4.8, 5.7, 6.8, 7.9, 8.9, 9.8, 10.7])
    sd_pos = np.array([0.6, 0.8, 1.2, 1.4, 1.6, 1.6, 1.5, 1.2, 1.0, 0.8, 0.6])

    p_det, _ = _MOD.price_top_batter_py(rpb, surv, mu_pos, fmt="t20", n_sim=4000, seed=42, pos_jitter=0.0)
    p_jit, _ = _MOD.price_top_batter_py(rpb, surv, mu_pos, fmt="t20", n_sim=4000, seed=42, pos_sd_in=sd_pos, pos_jitter=0.80)
    p_jit2, _ = _MOD.price_top_batter_py(rpb, surv, mu_pos, fmt="t20", n_sim=4000, seed=42, pos_sd_in=sd_pos, pos_jitter=0.80)
    assert np.isclose(p_jit.sum(), 1.0, atol=1e-6)
    np.testing.assert_allclose(p_jit, p_jit2, atol=1e-12)
    assert p_jit[3:7].sum() > p_det[3:7].sum()
