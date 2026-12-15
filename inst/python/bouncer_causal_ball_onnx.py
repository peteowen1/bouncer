"""Standalone ONNXRuntime scorer for BouncerCausalBall v1 (120-ball T20 Cricket Innings Transformer).

Requires only: numpy, pandas, onnxruntime (no PyTorch dependency).
Strictly shifts post-ball `current_score`, `wickets_remaining`, and `bouncer_proj_total` by 1 delivery
within each innings so predictions are 100% pre-ball zero-leakage.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import onnxruntime as ort
import pandas as pd


def _sigmoid(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(x, -30.0, 30.0)))


def score_deliveries(df: pd.DataFrame, model_path: Path, meta_path: Path) -> pd.DataFrame:
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    max_len = int(meta["max_len"])

    work = df.copy()
    work["_orig_row_id"] = np.arange(len(work))
    work = work.sort_values(["match_id", "innings", "over_num", "ball_num"]).reset_index(drop=True)

    inn_key = work["match_id"].astype(str) + "_" + work["innings"].astype(str)
    inn_ids = pd.factorize(inn_key, sort=False)[0]
    n_inn = int(inn_ids.max()) + 1 if len(inn_ids) > 0 else 0
    same_inn = np.concatenate([[False], inn_ids[1:] == inn_ids[:-1]]) if len(work) > 0 else np.array([], dtype=bool)

    def _num(col: str, default: float = 0.0) -> np.ndarray:
        if col not in work.columns:
            return np.full(len(work), default, dtype=np.float32)
        return pd.to_numeric(work[col], errors="coerce").fillna(default).values.astype(np.float32)

    act_runs = _num("actual_runs", 0.0)
    is_wkt = _num("is_wicket", 0.0)
    prev_runs = np.where(same_inn, np.roll(act_runs, 1), 0.0)
    prev_wkt = np.where(same_inn, np.roll(is_wkt, 1), 0.0)

    n_rb = len(work)
    dot_streak = np.zeros(n_rb, dtype=np.float32)
    balls_since_bnd = np.zeros(n_rb, dtype=np.float32)
    runs_last6 = np.zeros(n_rb, dtype=np.float32)
    wkts_last12 = np.zeros(n_rb, dtype=np.float32)
    bat_balls = np.zeros(n_rb, dtype=np.float32)
    bat_runs = np.zeros(n_rb, dtype=np.float32)
    bwl_balls = np.zeros(n_rb, dtype=np.float32)

    counts = np.bincount(inn_ids)
    starts = np.zeros(n_inn + 1, dtype=np.int64)
    np.cumsum(counts, out=starts[1:])
    bat_a = work.get("batter_name", pd.Series(["UNK"] * n_rb)).astype(str).values
    bwl_a = work.get("bowler_name", pd.Series(["UNK"] * n_rb)).astype(str).values

    for iid in range(n_inn):
        s, e = int(starts[iid]), int(starts[iid + 1])
        ds, bsb = 0, 0
        bb, br, wb = {}, {}, {}
        rbuf, wbuf = np.zeros(6, np.float32), np.zeros(12, np.float32)
        for k in range(s, e):
            idx = k - s
            bn, wn = bat_a[k], bwl_a[k]
            dot_streak[k], balls_since_bnd[k] = min(ds, 12), min(bsb, 30)
            runs_last6[k], wkts_last12[k] = rbuf.sum(), wbuf.sum()
            bat_balls[k], bat_runs[k], bwl_balls[k] = min(bb.get(bn, 0), 60), min(br.get(bn, 0.0), 100.0), min(wb.get(wn, 0), 24)
            rv, wv = act_runs[k], is_wkt[k]
            ds = (ds + 1) if (rv == 0 and wv == 0) else 0
            bsb = 0 if rv >= 4 else (bsb + 1)
            rbuf[idx % 6], wbuf[idx % 12] = rv, wv
            bb[bn] = bb.get(bn, 0) + 1; br[bn] = br.get(bn, 0.0) + rv; wb[wn] = wb.get(wn, 0) + 1

    post_sc = _num("current_score", 0.0)
    post_w = np.clip(_num("wickets_remaining", 10.0), 0.0, 10.0)
    post_proj = np.clip(_num("bouncer_proj_total", 155.0), 30.0, 300.0)
    pre_sc = np.where(same_inn, np.roll(post_sc, 1), 0.0).astype(np.float32)
    pre_w = np.where(same_inn, np.roll(post_w, 1), 10.0).astype(np.float32)
    pre_b_proj = np.where(same_inn, np.roll(post_proj, 1), 155.0).astype(np.float32)
    b_rem = np.clip(_num("balls_remaining", 119.0) + 1.0, 1.0, 120.0)
    crr = np.where(same_inn, pre_sc / (np.maximum(1.0, 120.0 - b_rem) / 6.0), 7.5).astype(np.float32)
    bat_sr = (bat_runs + 7.5) / (bat_balls + 6.0)
    b_er = np.clip(_num("bouncer_exp_runs", 1.25), 0.0, 6.0)
    b_ew = np.clip(_num("bouncer_exp_wicket", 0.05), 1e-4, 0.5)
    b_ew_l = np.log(b_ew / (1.0 - b_ew)).astype(np.float32)

    X_b = np.nan_to_num(np.stack([
        _num("over_num", 0.0) / 20.0, _num("ball_num", 1.0) / 6.0,
        (_num("innings", 1.0) == 2.0).astype(np.float32), _num("gender", 0.0),
        pre_sc / 200.0, b_rem / 120.0, pre_w / 10.0, np.clip(crr, 0, 20) / 10.0,
        dot_streak / 12.0, balls_since_bnd / 30.0, runs_last6 / 24.0, wkts_last12 / 4.0,
        bat_balls / 60.0, bat_sr / 2.0, bwl_balls / 24.0, prev_runs / 6.0, prev_wkt,
        _num("batter_scoring_idx", 0.0), _num("batter_survival_rate", 0.0),
        _num("bowler_econ_idx", 0.0), _num("bowler_sr", 0.0),
        _num("venue_rr", 0.0), _num("venue_wr", 0.0),
        b_er / 2.0, b_ew_l / 4.0, (pre_b_proj - pre_sc) / 160.0,
    ], axis=1).astype(np.float32), nan=0.0, posinf=0.0, neginf=0.0)

    sess = ort.InferenceSession(str(model_path), providers=["CPUExecutionProvider"])
    pr_out = np.zeros(n_rb, dtype=np.float32)
    pw_out = np.zeros(n_rb, dtype=np.float32)
    pt_out = np.zeros(n_rb, dtype=np.float32)

    for i0 in range(0, n_inn, 64):
        i1 = min(i0 + 64, n_inn)
        B = i1 - i0
        T = max_len
        xb = np.zeros((B, T, 26), dtype=np.float32)
        ber = np.zeros((B, T), dtype=np.float32)
        bewl = np.zeros((B, T), dtype=np.float32)
        bpr = np.zeros((B, T), dtype=np.float32)
        for bi, iid in enumerate(range(i0, i1)):
            s, e = int(starts[iid]), int(starts[iid + 1])
            ln = min(e - s, max_len)
            s0 = e - ln
            xb[bi, :ln] = X_b[s0:e]
            ber[bi, :ln] = b_er[s0:e]
            bewl[bi, :ln] = b_ew_l[s0:e]
            bpr[bi, :ln] = pre_b_proj[s0:e]
        pr, pwl, pt = sess.run(
            ["pred_runs", "pred_wicket_logit", "pred_final_total"],
            {"x_seq": xb, "bouncer_exp_runs": ber, "bouncer_exp_wicket_logit": bewl, "pre_bouncer_proj_total": bpr},
        )
        pw = _sigmoid(pwl)
        for bi, iid in enumerate(range(i0, i1)):
            s, e = int(starts[iid]), int(starts[iid + 1])
            ln = min(e - s, max_len)
            s0 = e - ln
            pr_out[s0:e] = pr[bi, :ln]
            pw_out[s0:e] = pw[bi, :ln]
            pt_out[s0:e] = pt[bi, :ln]
            if s0 > s:
                pr_out[s:s0] = b_er[s:s0]
                pw_out[s:s0] = b_ew[s:s0]
                pt_out[s:s0] = pre_b_proj[s:s0]

    out = pd.DataFrame({
        "_orig_row_id": work["_orig_row_id"].values,
        "causal_exp_runs": pr_out,
        "causal_exp_wicket": pw_out,
        "causal_proj_total": pt_out,
    })
    return out.sort_values("_orig_row_id").drop(columns=["_orig_row_id"]).reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--meta", required=True)
    args = ap.parse_args()

    df = pd.read_csv(args.input)
    out = score_deliveries(df, Path(args.model), Path(args.meta))
    out.to_csv(args.output, index=False)


if __name__ == "__main__":
    main()
