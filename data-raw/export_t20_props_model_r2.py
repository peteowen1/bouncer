#!/usr/bin/env python3
"""Export calibrated Cricket T20 Team Totals & Player Props champion model JSON to R2.

Loads the locked autoresearch champion (`scripts/autoresearch_player_props/candidate.py`),
verifies its locked 2025-2026 OOS benchmark, exports a clean browser/worker-ready
calibrated JSON artifact (`t20_props_calibrated_model_v1.json`), uploads to Cloudflare R2
(`inthegame-data/cricket/t20_props_calibrated_model_v1.json`), and verifies live HTTP 200.

Usage:
  python data-raw/export_t20_props_model_r2.py --upload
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

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
AR_DIR = REPO_ROOT / "scripts" / "autoresearch_player_props"
sys.path.insert(0, str(AR_DIR))

import candidate as cand
import eval_oos as harness

DEFAULT_OUT_DIR = Path(r"C:\dev\bouncerverse\bouncerdata\models")
R2_BUCKET = "inthegame-data"
R2_KEY = "cricket/t20_props_calibrated_model_v1.json"
R2_PUBLIC_URL = f"https://data.inthegame.blog/{R2_KEY}"


def _to_list(arr) -> list:
    return [round(float(x), 6) for x in np.asarray(arr, dtype=np.float64).ravel()]


def main() -> None:
    parser = argparse.ArgumentParser(description="Export calibrated T20 Props champion JSON to R2")
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    parser.add_argument("--upload", action="store_true")
    args = parser.parse_args()

    t0 = time.time()
    data = harness.load_dataset(rebuild=False)
    match_df = data["match_df"]
    player_df = data["player_df"]

    train_m = match_df[match_df["match_year"] <= harness.TRAIN_END_YEAR].copy().reset_index(drop=True)
    test_m = match_df[match_df["match_year"].isin(harness.TEST_YEARS)].copy().reset_index(drop=True)
    train_p = player_df[player_df["match_year"] <= harness.TRAIN_END_YEAR].copy().reset_index(drop=True)
    test_p = player_df[player_df["match_year"].isin(harness.TEST_YEARS)].copy().reset_index(drop=True)

    test_mx = test_m.drop(columns=[c for c in harness.MATCH_TARGET_COLS if c in test_m.columns]).copy()
    test_px = test_p.drop(columns=[c for c in harness.PLAYER_TARGET_COLS if c in test_p.columns]).copy()

    print(f"[1/3] Fitting champion model on <= {harness.TRAIN_END_YEAR} ({len(train_m):,} matches, {len(train_p):,} player-innings)...")
    model = cand.fit_candidate({"match_df": train_m, "player_df": train_p})
    pred = cand.predict_candidate(model, {"match_df": test_mx, "player_df": test_px})
    scores = harness.score_predictions(test_m, test_p, pred)

    # Compare vs locked baseline_v0
    base_npz = np.load(harness.CACHE_PATH.parent / "bouncer_autoresearch_t20_player_props_baseline_v0.npz")
    clusters = test_m["event_month"].to_numpy()

    def _pair_stats(cand_v, base_v):
        d = cand_v - base_v
        pb, _ = harness.cluster_bootstrap_p(d, clusters)
        dmz, dmp = harness.diebold_mariano_test(d)
        return {
            "baseline_mean": round(float(np.mean(base_v)), 6),
            "champion_mean": round(float(np.mean(cand_v)), 6),
            "delta": round(float(np.mean(d)), 6),
            "cluster_bootstrap_p": round(float(pb), 6),
            "dm_z": round(float(dmz), 4),
            "dm_p": round(float(dmp), 6),
        }

    # Build clean calibrated JSON bundle
    inn1 = model["inn1_mod"]
    bat = model["bat_mod"]
    bwl = model["bwl_mod"]
    runs = model["runs_mod"]

    match_feat_names = list(cand.MATCH_FEAT_COLS) + [
        "elo_neg", "elo_pos", "chose_c", "chose_club", "exp_tm_inn", "phase_edge", "xi_edge",
    ]
    bat_feat_names = [
        "pos_r", "log_pos_r", "pos_c", "pos_rec", "pos_delta",
        "is_opener", "is_top3", "is_tail", "bat_frac", "log_bat_frac",
        "rpb_c", "rpb_r", "rpb_delta", "surv_c", "surv_r", "bnd", "six",
        "bpi", "log_bpi", "rpi", "log_rpi", "log_avg_c", "log_avg_r",
        "log_n_balls", "pp_sh", "dth_sh", "bwl_ov", "bwl_fr",
        "rel_rpi", "rel_rpb", "rel_avg", "rel_pos", "rel_bpi",
        "ch_x_pos", "ch_x_top3", "vpar_x_pos", "elo_x_top3",
    ]
    bwl_feat_names = [
        "ov_c", "ov_r", "ov_delta", "log_ov_c", "log_ov_r",
        "b_fr", "log_b_fr", "wr_c", "wr_r", "wr_delta",
        "ec_c", "ec_r", "dot", "dth_sh", "pp_sh", "dth_exp_ov", "pp_exp_ov",
        "log_n_balls", "ov_rk", "log_ov_rk", "ov_sh_c", "ov_sh_r",
        "wkt_sh", "log_wkt_sh", "log_ew_c", "log_ew_r", "is_frontline", "is_non_bwl", "pos_r",
        "rel_ew", "rel_ov", "rel_dth", "rel_wr",
        "dth_x_defend", "dth_x_vwr", "ov_x_oppwl",
    ]
    runs_feat_names = bat_feat_names + [
        "is_chasing", "is_club", "is_bbl", "is_ipl", "bat1_chose_bat",
        "v_inn1_avg", "v_rpo", "v_wkt_rate", "v_six_rate",
        "team_inn_avg", "opp_conc_avg", "opp_wkt_take_r", "team_elo_diff_100",
        "team_pp_raa", "team_dth_raa", "opp_dth_c_raa", "temp_avg", "diurnal_range",
    ]

    artifact = {
        "schema_version": "1.0.0",
        "model_id": model["name"],
        "exported_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "market_free": True,
        "split_contract": {
            "train_years": [harness.TRAIN_START_YEAR, harness.TRAIN_END_YEAR],
            "train_matches": int(len(train_m)),
            "train_player_innings": int(len(train_p)),
            "oos_holdout_years": sorted(harness.TEST_YEARS),
            "oos_matches": int(len(test_m)),
            "oos_player_innings": int(len(test_p)),
            "n_event_month_clusters": int(len(np.unique(clusters))),
            "frozen_future": "2027+",
        },
        "oos_benchmark": {
            "composite_loss": _pair_stats(scores["per_match_comp"], base_npz["comp"]),
            "inn1_team_total": {
                **_pair_stats(scores["per_match_inn1"], base_npz["inn1"]),
                "oos_rmse": round(scores["inn1_rmse"], 4),
                "oos_mae": round(scores["inn1_mae"], 4),
                "oos_ou_brier_vs_venue_par": round(scores["inn1_ou_brier"], 5),
            },
            "top_team_batter": {
                **_pair_stats(scores["per_match_bat"], base_npz["bat"]),
                "oos_brier": round(scores["top_bat_brier"], 5),
                "oos_top1_acc": round(scores["top_bat_top1"], 4),
            },
            "top_team_bowler": {
                **_pair_stats(scores["per_match_bwl"], base_npz["bwl"]),
                "oos_brier": round(scores["top_bwl_brier"], 5),
                "oos_top1_acc": round(scores["top_bwl_top1"], 4),
            },
            "batter_runs_ou": {
                **_pair_stats(scores["per_match_runs"], base_npz["runs"]),
                "oos_p20_brier": round(scores["runs_p20_brier"], 5),
                "oos_p30_brier": round(scores["runs_p30_brier"], 5),
                "oos_mae": round(scores["runs_mae"], 4),
            },
        },
        "calibrated_parameters": {
            "inn1_team_total": {
                "feature_names": match_feat_names,
                "scaler_mean": _to_list(inn1["scaler"].mean_),
                "scaler_scale": _to_list(inn1["scaler"].scale_),
                "ridge_intercept": round(float(inn1["ridge"].intercept_), 6),
                "ridge_coef": _to_list(inn1["ridge"].coef_),
                "stack_w_xgb": round(float(inn1["w_xgb"]), 6),
                "stack_bias": round(float(inn1["bias"]), 6),
                "sd_design_names": ["intercept", "is_club", "log_mu_160", "elo_abs_gap_100", "elo_bat1_neg_100", "v_wkt_rate_z"],
                "sd_beta": _to_list(inn1["beta_sd"]),
            },
            "top_team_batter": {
                "feature_names": bat_feat_names,
                "scaler_mean": _to_list(bat["sc"].mean_),
                "scaler_scale": _to_list(bat["sc"].scale_),
                "cond_logit_beta": _to_list(bat["beta"]),
                "stack_w_lin": round(float(bat["w_lin"]), 6),
                "stack_w_xgb": round(float(bat["w_xgb"]), 6),
            },
            "top_team_bowler": {
                "feature_names": bwl_feat_names,
                "scaler_mean": _to_list(bwl["sc"].mean_),
                "scaler_scale": _to_list(bwl["sc"].scale_),
                "cond_logit_beta": _to_list(bwl["beta"]),
                "stack_w_lin": round(float(bwl["w_lin"]), 6),
                "stack_w_xgb": round(float(bwl["w_xgb"]), 6),
            },
            "batter_runs_ou": {
                "feature_names": runs_feat_names,
                "scaler_mean": _to_list(runs["sc"].mean_),
                "scaler_scale": _to_list(runs["sc"].scale_),
                "log_ridge_intercept": round(float(runs["ridge"].intercept_), 6),
                "log_ridge_coef": _to_list(runs["ridge"].coef_),
                "stack_w3_poisson_tweedie_ridge": _to_list(runs["w3"]),
                "stack_log_bias": round(float(runs["bias"]), 6),
                "nb_disp_design_names": ["intercept", "log_mu_15", "pos_c", "is_opener", "is_pos6plus", "bat_frac_c", "is_chasing", "is_club"],
                "nb_disp_beta": _to_list(runs["beta_disp"]),
            },
        },
    }

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "t20_props_calibrated_model_v1.json"
    out_path.write_text(json.dumps(artifact, indent=2), encoding="utf-8")
    print(f"[2/3] Wrote calibrated JSON model bundle: {out_path} ({out_path.stat().st_size:,} bytes)")
    print(f"      Composite OOS: {artifact['oos_benchmark']['composite_loss']}")

    if args.upload:
        print(f"[3/3] Uploading to R2: {R2_BUCKET}/{R2_KEY} ...")
        cmd = [
            "wrangler.cmd" if os.name == "nt" else "wrangler",
            "r2", "object", "put", f"{R2_BUCKET}/{R2_KEY}",
            "--file", str(out_path),
            "--remote",
            "--content-type", "application/json",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0:
            raise RuntimeError(f"wrangler put failed:\n{res.stdout}\n{res.stderr}")
        req = urllib.request.Request(R2_PUBLIC_URL, method="GET", headers={"User-Agent": "bouncer-verify/1.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read()
            assert resp.status == 200, f"Expected HTTP 200, got {resp.status}"
        parsed = json.loads(body.decode("utf-8"))
        assert parsed["model_id"] == model["name"]
        assert parsed["market_free"] is True
        print(f"[LIVE OK] {R2_PUBLIC_URL} -> HTTP 200 | {len(body):,} bytes | model_id={parsed['model_id']}")

    print(f"Done in {time.time()-t0:.1f}s.")


if __name__ == "__main__":
    main()
