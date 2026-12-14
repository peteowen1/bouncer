#!/usr/bin/env python3
"""Monthly BOUNCER v4.1 Top-10 Over Time History Builder & R2 Exporter.

Computes exact monthly historical snapshots (`2018-01-01` .. `YYYY-MM-01` + latest live
match date, strictly <= 31d spacing) of the Top-10 Batters and Top-10 Bowlers across all
6 published BOUNCER buckets:
  - t20-male
  - t20-female
  - odi-male
  - odi-female
  - test-male
  - test_intl-male

Reuses the exact frozen BOUNCER v4.1 meta-model (`v4_lin_stack` + `v4_xgb`), exact
`apply_v41_age_layoff_drift()` Bayesian layoff precision decay + longitudinal age curves,
and exact non-provisional / >=60-ball eligibility rules from `build_bouncer_v4_r2.py`.

Performance architecture (exact parity, zero approximations):
  - Opens `bouncer.duckdb` strictly `read_only=True` and loads each bucket ONCE.
  - Pre-computes all raw-match-only career states (workload anchored at last match,
    exponentially decayed style/fielding/eff_matches, last-10 raw form, within-match
    percentiles, online Glicko-2) in a SINGLE chronological pass per bucket.
  - Uses incremental Gram matrix updates (`G += A_delta.T @ A_delta`) + CG warm-starting
    for Multi-Way Ridge (main spec + M2), incremental bridge competition factors, and
    warm-started L-BFGS-B / Newton-CG for Plackett-Luce & Ball-Level BTL.
  - Supports `--incremental` so future monthly runs only compute newly needed month(s)
    and append cleanly to the persisted SNAPPY parquet.

Output schema (exact 17-column match to live `player-rating-top10-history.parquet`):
  bucket, role, as_at, rank, rank_all, player_id, player_name, rating, matches, balls,
  effective_matches, last_match, age, age_at_last_match, post_career_adjustment,
  dob_source, days_since_last_match

Usage:
  python C:\\dev\\bouncerverse\\bouncer\\data-raw\\ratings\\player\\v4\\build_v4_top10_history.py
  python C:\\dev\\bouncerverse\\bouncer\\data-raw\\ratings\\player\\v4\\build_v4_top10_history.py --incremental
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
import warnings
from typing import Dict, List, Optional, Tuple

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy import sparse
from scipy.sparse.linalg import LinearOperator, cg
from scipy.stats import rankdata

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import build_bouncer_v4_r2 as v4

warnings.filterwarnings("ignore")

BASE_TS = pd.Timestamp("2000-01-01")


# =============================================================================
# 1. DATE GRID & METADATA HELPERS
# =============================================================================

def build_monthly_date_grid(start_date: dt.date, end_date: dt.date) -> List[dt.date]:
    """1st of every month from start_date through end_date, plus end_date if day != 1."""
    dates: List[dt.date] = []
    y, m = start_date.year, start_date.month
    if start_date.day != 1:
        # Advance to 1st of next month if start_date isn't the 1st
        m += 1
        if m > 12:
            y += 1
            m = 1
    while True:
        cur = dt.date(y, m, 1)
        if cur > end_date:
            break
        dates.append(cur)
        m += 1
        if m > 12:
            y += 1
            m = 1
    if not dates or dates[-1] < end_date:
        dates.append(end_date)
    return dates


def date_to_int(d: dt.date) -> int:
    return int((pd.Timestamp(d) - BASE_TS).days)


def load_dob_source_map(
    con: duckdb.DuckDBPyConnection,
    pmeta: pd.DataFrame,
    id_map: Dict[str, str],
) -> Dict[str, str]:
    """Build player_id -> dob_source ('cricinfo', 'wikidata', or 'none')."""
    src_map: Dict[str, str] = {}
    has_pdob = con.execute(
        "SELECT COUNT(*) FROM information_schema.tables "
        "WHERE table_schema='main' AND table_name='player_dob'"
    ).fetchone()[0] > 0
    if has_pdob:
        df_src = con.execute(
            "SELECT player_id, dob_source FROM main.player_dob "
            "WHERE dob IS NOT NULL AND dob_source IS NOT NULL"
        ).fetchdf()
        df_src["player_id"] = v4.canonicalise_series(df_src["player_id"], id_map)
        df_src = df_src.drop_duplicates("player_id")
        for pid, src in zip(df_src["player_id"], df_src["dob_source"]):
            if pd.notna(src) and str(src).strip():
                src_map[str(pid)] = str(src).strip()

    # Fallback: players with dob in bouncer_player_details.parquet came from cricinfo
    for pid, dob_val in zip(pmeta["player_id"], pmeta["dob"]):
        pid_s = str(pid)
        if pid_s not in src_map:
            if pd.notna(dob_val) and str(dob_val).strip():
                src_map[pid_s] = "cricinfo"
            else:
                src_map[pid_s] = "none"
    return src_map


# =============================================================================
# 2. INCREMENTAL COMPETITION FACTORS & INCREMENTAL MULTI-WAY RIDGE SOLVER
# =============================================================================

class IncrementalCompFactors:
    """Exact incremental equivalent of fit_competition_factors_py across sorted cutoffs."""

    def __init__(self, balls_v: pd.DataFrame, reference: List[str]):
        self.reference = reference
        sub = balls_v[balls_v["wides"] == 0]
        if sub.empty:
            self.dates = np.empty(0, dtype=np.int32)
            self.agg = pd.DataFrame(columns=["date_int", "batter_id", "comp", "runs", "outs", "balls"])
        else:
            d_int = (pd.to_datetime(sub["match_date"]) - BASE_TS).dt.days.to_numpy(np.int32)
            tmp = pd.DataFrame({
                "date_int": d_int,
                "batter_id": sub["batter_id"].to_numpy(),
                "comp": sub["comp"].to_numpy(),
                "runs": sub["runs_bat"].to_numpy(np.int64),
                "outs": sub["is_wkt"].to_numpy(np.int64),
                "balls": np.ones(len(sub), dtype=np.int64),
            })
            agg = (
                tmp.groupby(["date_int", "batter_id", "comp"], sort=True, as_index=False)
                .agg(runs=("runs", "sum"), outs=("outs", "sum"), balls=("balls", "sum"))
            )
            self.agg = agg.reset_index(drop=True)
            self.dates = self.agg["date_int"].to_numpy(np.int32)

        self.ptr = 0
        self.cum_runs: Dict[Tuple[str, str], int] = {}
        self.cum_outs: Dict[Tuple[str, str], int] = {}
        self.cum_balls: Dict[Tuple[str, str], int] = {}
        self._cached_df: Optional[pd.DataFrame] = None
        self._dirty = True

    def advance(self, cutoff_dint: int) -> Tuple[Dict[str, float], Dict[str, float]]:
        end = int(np.searchsorted(self.dates, cutoff_dint, side="right"))
        if end > self.ptr:
            sl = self.agg.iloc[self.ptr:end]
            cr, co, cb = self.cum_runs, self.cum_outs, self.cum_balls
            for bat, cmp_, r, o, b in zip(
                sl["batter_id"].to_numpy(),
                sl["comp"].to_numpy(),
                sl["runs"].to_numpy(),
                sl["outs"].to_numpy(),
                sl["balls"].to_numpy(),
            ):
                k = (bat, cmp_)
                cr[k] = cr.get(k, 0) + int(r)
                co[k] = co.get(k, 0) + int(o)
                cb[k] = cb.get(k, 0) + int(b)
            self.ptr = end
            self._dirty = True

        if not self.cum_balls:
            base = {c: 1.0 for c in self.reference}
            return base, dict(base)

        if self._dirty or self._cached_df is None:
            keys = list(self.cum_balls.keys())
            self._cached_df = pd.DataFrame({
                "batter_id": [k[0] for k in keys],
                "comp": [k[1] for k in keys],
                "runs": [self.cum_runs[k] for k in keys],
                "outs": [self.cum_outs[k] for k in keys],
                "balls": [self.cum_balls[k] for k in keys],
            })
            self._dirty = False

        cf_r = self._fit_from_agg(self._cached_df, basis="runs")
        cf_s = self._fit_from_agg(self._cached_df, basis="survival")
        return cf_r, cf_s

    def _fit_from_agg(
        self,
        d: pd.DataFrame,
        basis: str = "runs",
        min_ref: int = 30,
        min_players: int = 3,
        min_evidence: float = 200.0,
        shrink_balls: float = 1500.0,
        max_steps: int = 6,
        clamp: Tuple[float, float] = (0.5, 4.0),
    ) -> Dict[str, float]:
        ref_set = set(self.reference)
        ref = d[d["comp"].isin(ref_set)].groupby("batter_id", sort=False).agg(
            r_runs=("runs", "sum"), r_outs=("outs", "sum"), r_balls=("balls", "sum")
        ).reset_index()
        ref = ref[ref["r_balls"] >= min_ref]
        if len(ref) < 10:
            return {c: 1.0 for c in self.reference}

        def _balance(df_j: pd.DataFrame) -> pd.DataFrame:
            b = df_j["balls"].to_numpy(np.float64)
            rb = df_j["r_balls"].to_numpy(np.float64)
            w = np.where((b > 0) & (rb > 0), 2.0 * b * rb / (b + rb), 0.0)
            ok = w > 0
            out = df_j.loc[ok].copy()
            w, b, rb = w[ok], b[ok], rb[ok]
            out["runs_w"] = out["runs"].to_numpy(np.float64) * w / b
            out["outs_w"] = out["outs"].to_numpy(np.float64) * w / b
            out["r_runs_w"] = out["r_runs"].to_numpy(np.float64) * w / rb
            out["r_outs_w"] = out["r_outs"].to_numpy(np.float64) * w / rb
            out["w"] = w
            return out

        def _shrink_clip(f: np.ndarray, ev: np.ndarray) -> np.ndarray:
            return np.clip((ev * f + shrink_balls * 1.0) / (ev + shrink_balls), clamp[0], clamp[1])

        fmap: Dict[str, float] = {c: 1.0 for c in self.reference}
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


class IncrementalRidgeSolver:
    """Exact incremental Gram matrix + CG warm-start for solve_multiway_ridge_cutoff."""

    def __init__(
        self,
        ci: Dict[str, np.ndarray],
        spec: str,
        lam_player: float = 150.0,
        lam_match: float = 300.0,
        lam_mi: float = 300.0,
        lam_comp: float = 200.0,
    ):
        self.ci = ci
        self.spec = spec
        self.use_match = spec.startswith("M2")
        self.use_comp = "comp" in spec

        blocks = [("intercept", 1, 0.0), ("bat", ci["n_bat"], lam_player), ("bwl", ci["n_bwl"], lam_player)]
        if self.use_match:
            blocks.extend([("m", ci["n_m"], lam_match), ("mi", ci["n_mi"], lam_mi)])
        if self.use_comp:
            blocks.append(("comp", ci["n_comp"], lam_comp))

        offs, cur, lam_parts = {}, 0, []
        for name, sz, lv in blocks:
            offs[name] = (cur, cur + sz)
            lam_parts.append(np.full(sz, lv, dtype=np.float64))
            cur += sz
        self.offs = offs
        self.P = cur
        self.lam_vec = np.concatenate(lam_parts)

        # Pre-sort cell indices by date_int for O(delta) slicing
        order = np.argsort(ci["date_int"], kind="mergesort")
        self.order = order.astype(np.int32)
        self.dates_sorted = ci["date_int"][order]
        self.ptr = 0

        self.G = sparse.csr_matrix((self.P, self.P), dtype=np.float64)
        self.rhs_run = np.zeros(self.P, dtype=np.float64)
        self.rhs_waa = np.zeros(self.P, dtype=np.float64)
        self.prev_run: Optional[np.ndarray] = None
        self.prev_waa: Optional[np.ndarray] = None
        self._last_sol: Optional[Dict[str, np.ndarray]] = None

    def advance_and_solve(self, cutoff_dint: int) -> Dict[str, np.ndarray]:
        end = int(np.searchsorted(self.dates_sorted, cutoff_dint, side="right"))
        added = end > self.ptr
        if added:
            idx = self.order[self.ptr:end]
            n_rows = len(idx)
            w = self.ci["n"][idx]
            sw = np.sqrt(w)
            r_idx = np.arange(n_rows, dtype=np.int32)

            rows_l = [r_idx, r_idx, r_idx]
            cols_l = [
                np.zeros(n_rows, dtype=np.int32),
                self.offs["bat"][0] + self.ci["bat_c"][idx],
                self.offs["bwl"][0] + self.ci["bwl_c"][idx],
            ]
            vals_l = [sw, sw, sw]
            if self.use_match:
                rows_l.extend([r_idx, r_idx])
                cols_l.extend([
                    self.offs["m"][0] + self.ci["m_c"][idx],
                    self.offs["mi"][0] + self.ci["mi_c"][idx],
                ])
                vals_l.extend([sw, sw])
            if self.use_comp:
                rows_l.append(r_idx)
                cols_l.append(self.offs["comp"][0] + self.ci["comp_c"][idx])
                vals_l.append(sw)

            A = sparse.csr_matrix(
                (np.concatenate(vals_l), (np.concatenate(rows_l), np.concatenate(cols_l))),
                shape=(n_rows, self.P),
            )
            self.G = (self.G + (A.T @ A)).tocsr()
            self.rhs_run += A.T @ (self.ci["s_run"][idx] / sw)
            self.rhs_waa += A.T @ (self.ci["s_waa"][idx] / sw)
            self.ptr = end

        if not added and self._last_sol is not None:
            return self._last_sol

        diag_g = self.G.diagonal()
        lam_eff = self.lam_vec.copy()
        lam_eff[0] = 1e-6
        lam_eff = np.where(diag_g == 0, 1.0, lam_eff)
        G_reg = self.G + sparse.diags(lam_eff, format="csr")
        diag_inv = 1.0 / np.maximum(G_reg.diagonal(), 1e-9)
        M = LinearOperator((self.P, self.P), matvec=lambda x: diag_inv * x)

        sol_run, _ = cg(G_reg, self.rhs_run, x0=self.prev_run, rtol=1e-6, maxiter=400, M=M)
        sol_waa, _ = cg(G_reg, self.rhs_waa, x0=self.prev_waa, rtol=1e-6, maxiter=400, M=M)
        self.prev_run = sol_run
        self.prev_waa = sol_waa

        out = {"sol_run": sol_run, "sol_waa": sol_waa, "offs": self.offs}
        for name, (a, b) in self.offs.items():
            out[f"{name}_run"] = sol_run[a:b]
            out[f"{name}_waa"] = sol_waa[a:b]
        self._last_sol = out
        return out


# =============================================================================
# 3. SINGLE-PASS GLICKO-2 & FAST MULTI-CUTOFF CAREER ENGINE
# =============================================================================

def run_glicko_multi_snapshot(
    pm_real: pd.DataFrame,
    pm_pid_idx: np.ndarray,
    n_all_p: int,
    val_col: str,
    active_mask: np.ndarray,
    variant: str,
    sigma_yr: float,
    eta: float,
    target_dints: List[int],
    phi0: float = 1.0,
    phi_max: float = 1.0,
) -> Dict[int, Tuple[np.ndarray, np.ndarray]]:
    """Exact single-pass Online Glicko-2 recording (mu, phi) at each live_date_int = dint + 1."""
    sched = v4.OnlineSchedule(pm_real, pm_pid_idx, n_all_p, val_col, active_mask)
    P = sched.P
    mu = np.zeros(P, dtype=np.float64)
    phi = np.full(P, phi0, dtype=np.float64)
    last_d = np.full(P, -1, dtype=np.int32)
    c2 = (sigma_yr * sigma_yr) / 365.25
    g_scale = 3.0 / (np.pi * np.pi)
    tau = sched.tau_pre18
    a_pids, a_vals = sched.a_pids, sched.a_vals
    m_start, m_end = sched.m_start, sched.m_end

    snaps: Dict[int, Tuple[np.ndarray, np.ndarray]] = {}
    sorted_targets = sorted(target_dints)
    t_ptr = 0
    n_t = len(sorted_targets)

    def _record_snap(d_cut: int):
        live_d = d_cut + 1
        has_p = last_d >= 0
        phi_s = np.where(
            has_p,
            np.minimum(phi_max, np.sqrt(phi ** 2 + c2 * np.where(has_p, live_d - last_d, 0))),
            phi0,
        )
        snaps[d_cut] = (mu.copy(), phi_s)

    for idx_d in range(len(sched.all_days)):
        day = int(sched.all_days[idx_d])
        # Record all target cutoffs strictly before `day` (so all matches <= d_cut are already processed!)
        while t_ptr < n_t and sorted_targets[t_ptr] < day:
            _record_snap(sorted_targets[t_ptr])
            t_ptr += 1

        ml, mr = int(sched.m_day_l[idx_d]), int(sched.m_day_r[idx_d])
        if ml == mr:
            continue
        u_act = np.unique(a_pids[int(m_start[ml]):int(m_end[mr - 1])])
        ld_u = last_d[u_act]
        has_u = ld_u >= 0
        phi[u_act] = np.where(
            has_u,
            np.minimum(phi_max, np.sqrt(phi[u_act] ** 2 + c2 * np.where(has_u, day - ld_u, 0))),
            phi0,
        )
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
            if variant == "glicko_rank":
                S = np.where(ys[:, None] > ys[None, :], 1.0, np.where(ys[:, None] < ys[None, :], 0.0, 0.5))
            else:
                S = 1.0 / (1.0 + np.exp(-np.clip((ys[:, None] - ys[None, :]) / tau, -20.0, 20.0)))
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

    while t_ptr < n_t:
        _record_snap(sorted_targets[t_ptr])
        t_ptr += 1

    return snaps


class FastCareerEngine:
    """Exact cutoff-aware career scanner over pm_real (sorted by player_id, date_int, match_id).

    Precomputes ALL raw-PM-only quantities ONCE across the full history, and provides
    cutoff-stopping vectorized scanners for post-Ridge exp_decay, kalman_1d, kalman_2d,
    and last-k that evaluate directly at `live_date_int = cutoff_dint + 1` with zero
    live_stub concatenation or DataFrame re-sorting.
    """

    def __init__(self, pm_real: pd.DataFrame, fmt: str, temp: dict):
        self.n = len(pm_real)
        pid_codes, pid_uniques = pd.factorize(pm_real["player_id"], sort=False)
        self.pid_codes = pid_codes.astype(np.int32)
        self.pid_uniques = pid_uniques.to_numpy()
        self.n_players = len(pid_uniques)

        starts = np.flatnonzero(np.concatenate(([True], pid_codes[1:] != pid_codes[:-1])))
        ends = np.concatenate((starts[1:], [self.n]))
        lengths = ends - starts
        self.starts = starts.astype(np.int32)
        self.ends = ends.astype(np.int32)
        self.lengths = lengths.astype(np.int32)
        self.max_len = int(lengths.max())
        self.date_int = pm_real["date_int"].to_numpy(np.int32)

        order_by_len = np.argsort(-lengths)
        sorted_starts = starts[order_by_len]
        sorted_lengths = lengths[order_by_len]
        self.step_players: List[np.ndarray] = []
        self.step_rows: List[np.ndarray] = []
        for k in range(self.max_len):
            cnt = int(np.searchsorted(-sorted_lengths, -(k + 1), side="right"))
            self.step_players.append(order_by_len[:cnt].astype(np.int32))
            self.step_rows.append((sorted_starts[:cnt] + k).astype(np.int32))

        # Monotonic pointer per player for O(N) total last-row lookup across sorted cutoffs
        self._ptr = self.starts.copy()

        # Precompute cumulative raw stats per row (inclusive of row i!)
        bb = pm_real["bat_balls"].to_numpy(np.float64)
        wb = pm_real["bowl_balls"].to_numpy(np.float64)
        st = pm_real["had_stumping"].to_numpy(np.float64)
        km = pm_real["kept_match"].to_numpy(np.float64)

        self.cum_matches = np.empty(self.n, dtype=np.int32)
        self.cum_bat_balls = np.empty(self.n, dtype=np.float64)
        self.cum_bowl_balls = np.empty(self.n, dtype=np.float64)
        self.cum_st = np.empty(self.n, dtype=np.int32)
        self.cum_km = np.empty(self.n, dtype=np.int32)
        for s, e in zip(self.starts, self.ends):
            self.cum_matches[s:e] = np.arange(1, e - s + 1, dtype=np.int32)
            self.cum_bat_balls[s:e] = np.cumsum(bb[s:e])
            self.cum_bowl_balls[s:e] = np.cumsum(wb[s:e])
            self.cum_st[s:e] = np.cumsum(st[s:e]).astype(np.int32)
            self.cum_km[s:e] = np.cumsum(km[s:e]).astype(np.int32)

        # Precompute post-row raw_l10 (same-date grouped, exact match to career_and_lastk!)
        raw_mat = pm_real[["raw_bat", "raw_bowl", "raw_all"]].to_numpy(np.float64)
        self.raw_l10_post = self._precompute_lastk_post(raw_mat, k_win=10)

        # Precompute post-row wkld_mat (anchor_at_last=True!)
        ones = np.ones(self.n, dtype=np.float64)
        bb_pos = (bb > 0).astype(np.float64)
        wb_pos = (wb > 0).astype(np.float64)
        bpos_act = np.where(bb > 0, pm_real["bat_pos"].to_numpy(np.float64), 0.0)
        hl_opp_best = temp["hl_opp"]
        wkld_mat = np.column_stack([
            bb, wb, ones,
            bb, wb, ones,
            bb_pos, wb_pos, bpos_act, bb_pos, bpos_act, bb_pos,
            bb, wb, ones,
        ])
        wkld_hls = [
            180.0, 180.0, 180.0, 1460.0, 1460.0, 1460.0,
            180.0, 180.0, 180.0, 180.0, 1460.0, 1460.0,
            hl_opp_best, hl_opp_best, hl_opp_best,
        ]
        self.wkld_post = self._precompute_exp_decay_post(wkld_mat, wkld_hls)

        # Precompute post-row style_mat + eff_m_v3 (anchor_at_last=False -> scaled by exp(-dt * inv_tau) at cutoff!)
        rb_arr = pm_real["raw_bat"].to_numpy(np.float64)
        rw_arr = pm_real["raw_bowl"].to_numpy(np.float64)
        fld_arr = pm_real["raw_field"].to_numpy(np.float64)
        style_mat = np.column_stack([
            ones,
            pm_real["bat_runs"].to_numpy(np.float64),
            pm_real["bat_fours"].to_numpy(np.float64) + pm_real["bat_sixes"].to_numpy(np.float64),
            pm_real["bat_dots"].to_numpy(np.float64), bb,
            pm_real["bowl_runs"].to_numpy(np.float64), pm_real["bowl_dots"].to_numpy(np.float64),
            pm_real["pp_balls"].to_numpy(np.float64), pm_real["death_balls"].to_numpy(np.float64), wb,
            rb_arr * bb_pos, (rb_arr ** 2) * bb_pos, bb_pos,
            rw_arr * wb_pos, (rw_arr ** 2) * wb_pos, wb_pos,
            fld_arr, ones, fld_arr, ones, fld_arr, ones,
            ones,  # col 22: eff_m_v3 (decay_d = V3_DECAY_DAYS[fmt])
        ])
        decay_d = v4.V3_DECAY_DAYS[fmt]
        self.style_inv_taus = np.concatenate([
            np.log(2.0) / np.array([540.0] * 16 + [180.0, 180.0, 540.0, 540.0, 1460.0, 1460.0], dtype=np.float64),
            np.array([1.0 / decay_d], dtype=np.float64),
        ])
        self.style_post = self._precompute_exp_decay_post_inv(style_mat, self.style_inv_taus)

        # Precompute post-row within_match_pct_l10
        self.wm_pct_post = self._precompute_wm_pct_post(pm_real, pct_m0=2.0)

    def _precompute_exp_decay_post(self, values: np.ndarray, half_lives: List[float]) -> np.ndarray:
        inv_taus = np.log(2.0) / np.array(half_lives, dtype=np.float64)
        return self._precompute_exp_decay_post_inv(values, inv_taus)

    def _precompute_exp_decay_post_inv(self, values: np.ndarray, inv_taus: np.ndarray) -> np.ndarray:
        """For every row i (end of player's prefix 0..i), compute decayed sum evaluated AT date_int[i].
        Exact match for both anchor_at_last=True (direct read) and anchor_at_last=False
        (multiply by exp(-(eval_d - date_int[i]) * inv_taus))!
        """
        n, C = values.shape
        out = np.zeros((n, C), dtype=np.float64)
        state = np.zeros((self.n_players, C), dtype=np.float64)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for k in range(self.max_len):
            pids = self.step_players[k]
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            prev_d = last_d[pids]
            adv = (cur_d > prev_d) & (prev_d > -999999)
            if adv.any():
                p_adv = pids[adv]
                dt_adv = (cur_d[adv] - prev_d[adv]).astype(np.float64)[:, None]
                state[p_adv] *= np.exp(-dt_adv * inv_taus[None, :])
            state[pids] += values[rows]
            out[rows] = state[pids]
            chg = cur_d > prev_d
            if chg.any():
                last_d[pids[chg]] = cur_d[chg]
        return out

    def _precompute_lastk_post(self, values: np.ndarray, k_win: int = 10) -> np.ndarray:
        """Exact post-row last-k distinct-date mean (matching career_and_lastk at live_stub)."""
        n, C = values.shape
        out = np.zeros((n, C), dtype=np.float64)
        buf = np.zeros((self.n_players, k_win, C), dtype=np.float64)
        buf_ptr = np.zeros(self.n_players, dtype=np.int32)
        buf_cnt = np.zeros(self.n_players, dtype=np.int32)
        pend_sum = np.zeros((self.n_players, C), dtype=np.float64)
        pend_cnt = np.zeros(self.n_players, dtype=np.int32)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for k in range(self.max_len):
            pids = self.step_players[k]
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            prev_d = last_d[pids]
            adv = (cur_d > prev_d) & (prev_d > -999999)
            if adv.any():
                p_adv = pids[adv]
                pc = pend_cnt[p_adv]
                has_p = pc > 0
                if has_p.any():
                    pp = p_adv[has_p]
                    ptr = buf_ptr[pp]
                    buf[pp, ptr, :] = pend_sum[pp] / pc[has_p, None]
                    buf_ptr[pp] = (ptr + 1) % k_win
                    buf_cnt[pp] = np.minimum(buf_cnt[pp] + 1, k_win)
                    pend_sum[pp] = 0.0
                    pend_cnt[pp] = 0
            pend_sum[pids] += values[rows]
            pend_cnt[pids] += 1
            chg = cur_d > prev_d
            if chg.any():
                last_d[pids[chg]] = cur_d[chg]

            # Compute post-flush mean as if live_stub immediately followed this row!
            cur_day_mean = pend_sum[pids] / pend_cnt[pids, None]
            bc = buf_cnt[pids]
            full = bc >= k_win
            # When buffer is full, flushing overwrites slot buf_ptr[pids]
            old_sum = buf[pids].sum(axis=1)
            overwritten = np.where(full[:, None], buf[pids, buf_ptr[pids], :], 0.0)
            new_cnt = np.minimum(bc + 1, k_win)
            out[rows] = (old_sum - overwritten + cur_day_mean) / new_cnt[:, None]
        return out

    def _precompute_wm_pct_post(self, pm_real: pd.DataFrame, pct_m0: float = 2.0) -> Dict[str, np.ndarray]:
        n = self.n
        m_codes_all, _ = pd.factorize(pm_real["match_id"], sort=False)
        specs = [
            ("bat", "raw_bat", pm_real["bat_balls"].to_numpy(np.float64) >= 1.0),
            ("bowl", "raw_bowl", pm_real["bowl_balls"].to_numpy(np.float64) >= 1.0),
            ("all", "raw_all", np.ones(n, dtype=bool)),
        ]
        out: Dict[str, np.ndarray] = {}
        for disc, col, mask in specs:
            pct = np.full(n, np.nan, dtype=np.float64)
            idx = np.flatnonzero(mask)
            mc, vals = m_codes_all[idx], pm_real[col].to_numpy(np.float64)[idx]
            ord_m = np.argsort(mc, kind="mergesort")
            idx_s, mc_s, vals_s = idx[ord_m], mc[ord_m], vals[ord_m]
            ms = np.flatnonzero(np.concatenate(([True], mc_s[1:] != mc_s[:-1])))
            me = np.concatenate((ms[1:], [len(mc_s)]))
            for s, e in zip(ms, me):
                k = e - s
                pct[idx_s[s:e]] = 0.5 if k == 1 else (rankdata(vals_s[s:e], method="average") - 0.5) / k

            pct_l10_post = np.full(n, 0.5, dtype=np.float64)
            for s, e in zip(self.starts, self.ends):
                a_sub = mask[s:e]
                p_sub = pct[s:e]
                cnt_incl = np.cumsum(a_sub.astype(np.int32))
                act_pos = np.flatnonzero(a_sub)
                if len(act_pos) > 0:
                    cs_ap = np.concatenate(([0.0], np.cumsum(p_sub[act_pos])))
                    a_end = cnt_incl
                    a_start = np.maximum(0, a_end - 10)
                    k10 = a_end - a_start
                    pct_l10_post[s:e] = (cs_ap[a_end] - cs_ap[a_start] + pct_m0 * 0.5) / (k10 + pct_m0)
            out[f"within_match_pct_{disc}_l10"] = pct_l10_post
        return out

    def advance_last_rows(self, cutoff_dint: int) -> Tuple[np.ndarray, np.ndarray]:
        """Advance monotonic pointers to find each player's last row <= cutoff_dint.
        Returns (active_player_codes, last_row_indices) for players with >= 1 match <= cutoff_dint.
        """
        d_arr = self.date_int
        ptr = self._ptr
        ends = self.ends
        # Vectorized advance: while any player has ptr < end and d_arr[ptr] <= cutoff_dint
        while True:
            can = ptr < ends
            if not can.any():
                break
            cand = np.flatnonzero(can)
            adv = d_arr[ptr[cand]] <= cutoff_dint
            if not adv.any():
                break
            ptr[cand[adv]] += 1
        has_any = ptr > self.starts
        act_p = np.flatnonzero(has_any).astype(np.int32)
        last_rows = (ptr[act_p] - 1).astype(np.int32)
        return act_p, last_rows

    def exp_decay_at_cutoff(
        self,
        values: np.ndarray,
        half_lives: List[float],
        cutoff_dint: int,
    ) -> np.ndarray:
        """Exact decayed sums at live_date_int = cutoff_dint + 1 for all n_players."""
        C = values.shape[1]
        inv_taus = np.log(2.0) / np.array(half_lives, dtype=np.float64)
        state = np.zeros((self.n_players, C), dtype=np.float64)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for k in range(self.max_len):
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            ok = cur_d <= cutoff_dint
            if not ok.any():
                # Could still have some players at step k with earlier dates? Wait: step_rows
                # is ordered by total player length, NOT by date! So check `if not ok.any(): continue`
                continue
            pids = self.step_players[k][ok]
            rows_ok = rows[ok]
            cd = cur_d[ok]
            pd_ = last_d[pids]
            adv = (cd > pd_) & (pd_ > -999999)
            if adv.any():
                p_adv = pids[adv]
                dt_adv = (cd[adv] - pd_[adv]).astype(np.float64)[:, None]
                state[p_adv] *= np.exp(-dt_adv * inv_taus[None, :])
            state[pids] += values[rows_ok]
            chg = cd > pd_
            if chg.any():
                last_d[pids[chg]] = cd[chg]

        # Final decay from last_d -> live_date_int = cutoff_dint + 1
        live_d = cutoff_dint + 1
        has_obs = last_d > -999999
        if has_obs.any():
            dt_fin = (live_d - last_d[has_obs]).astype(np.float64)[:, None]
            state[has_obs] *= np.exp(-dt_fin * inv_taus[None, :])
        return state

    def lastk_at_cutoff(
        self,
        values: np.ndarray,
        cutoff_dint: int,
        k_win: int = 10,
    ) -> np.ndarray:
        """Exact last-k distinct-date mean at live_date_int = cutoff_dint + 1 for all n_players."""
        C = values.shape[1]
        buf = np.zeros((self.n_players, k_win, C), dtype=np.float64)
        buf_ptr = np.zeros(self.n_players, dtype=np.int32)
        buf_cnt = np.zeros(self.n_players, dtype=np.int32)
        pend_sum = np.zeros((self.n_players, C), dtype=np.float64)
        pend_cnt = np.zeros(self.n_players, dtype=np.int32)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for k in range(self.max_len):
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            ok = cur_d <= cutoff_dint
            if not ok.any():
                continue
            pids = self.step_players[k][ok]
            rows_ok = rows[ok]
            cd = cur_d[ok]
            pd_ = last_d[pids]
            adv = (cd > pd_) & (pd_ > -999999)
            if adv.any():
                p_adv = pids[adv]
                pc = pend_cnt[p_adv]
                has_p = pc > 0
                if has_p.any():
                    pp = p_adv[has_p]
                    ptr = buf_ptr[pp]
                    buf[pp, ptr, :] = pend_sum[pp] / pc[has_p, None]
                    buf_ptr[pp] = (ptr + 1) % k_win
                    buf_cnt[pp] = np.minimum(buf_cnt[pp] + 1, k_win)
                    pend_sum[pp] = 0.0
                    pend_cnt[pp] = 0
            pend_sum[pids] += values[rows_ok]
            pend_cnt[pids] += 1
            chg = cd > pd_
            if chg.any():
                last_d[pids[chg]] = cd[chg]

        # Flush final pending day (live_stub arrives at cutoff_dint + 1 > last_d)
        has_p = pend_cnt > 0
        if has_p.any():
            pp = np.flatnonzero(has_p)
            ptr = buf_ptr[pp]
            buf[pp, ptr, :] = pend_sum[pp] / pend_cnt[pp, None]
            buf_cnt[pp] = np.minimum(buf_cnt[pp] + 1, k_win)

        out = np.zeros((self.n_players, C), dtype=np.float64)
        pos = buf_cnt > 0
        if pos.any():
            out[pos] = buf[pos].sum(axis=1) / buf_cnt[pos, None]
        return out

    def kalman_1d_at_cutoff(
        self,
        obs_sum: np.ndarray,
        obs_balls: np.ndarray,
        cutoff_dint: int,
        mu0: np.ndarray,
        p0: np.ndarray,
        sigma_b2: np.ndarray,
        sigma_m2: np.ndarray,
        q_per_day: np.ndarray,
    ) -> Tuple[np.ndarray, np.ndarray]:
        C = obs_sum.shape[1]
        theta = np.broadcast_to(mu0[None, :], (self.n_players, C)).copy()
        P = np.broadcast_to(p0[None, :], (self.n_players, C)).copy()
        p_cap = p0[None, :] * 4.0
        pend_sum = np.zeros((self.n_players, C), dtype=np.float64)
        pend_b = np.zeros((self.n_players, C), dtype=np.float64)
        last_d = np.full(self.n_players, -999999, dtype=np.int32)
        d_arr = self.date_int

        for k in range(self.max_len):
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            ok = cur_d <= cutoff_dint
            if not ok.any():
                continue
            pids = self.step_players[k][ok]
            rows_ok = rows[ok]
            cd = cur_d[ok]
            pd_ = last_d[pids]
            adv = (cd > pd_) & (pd_ > -999999)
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
                dt_a = np.minimum((cd[adv] - pd_[adv]).astype(np.float64), 1095.0)
                P[p_adv] = np.minimum(P[p_adv] + q_per_day[None, :] * dt_a[:, None], p_cap)

            pend_sum[pids] += obs_sum[rows_ok]
            pend_b[pids] += obs_balls[rows_ok]
            chg = cd > pd_
            if chg.any():
                last_d[pids[chg]] = cd[chg]

        # Final flush + propagate to live_date_int = cutoff_dint + 1
        has_any = last_d > -999999
        if has_any.any():
            p_fin = np.flatnonzero(has_any)
            pb = pend_b[p_fin]
            has_obs = pb > 0
            if has_obs.any():
                z = np.divide(pend_sum[p_fin], np.maximum(pb, 1.0))
                R = sigma_b2[None, :] / np.maximum(pb, 1.0) + sigma_m2[None, :]
                Pp = P[p_fin]
                K = np.where(has_obs, Pp / (Pp + R), 0.0)
                theta[p_fin] = theta[p_fin] + K * (z - theta[p_fin])
                P[p_fin] = (1.0 - K) * Pp
            live_d = cutoff_dint + 1
            dt_f = np.minimum((live_d - last_d[p_fin]).astype(np.float64), 1095.0)
            P[p_fin] = np.minimum(P[p_fin] + q_per_day[None, :] * dt_f[:, None], p_cap)

        return theta, np.sqrt(np.maximum(P, 1e-12))

    def kalman_2d_at_cutoff(
        self,
        obs_sum: np.ndarray,
        obs_balls: np.ndarray,
        cutoff_dint: int,
        mu0: np.ndarray,
        p0_lvl: np.ndarray,
        p0_vel: np.ndarray,
        sigma_b2: np.ndarray,
        sigma_m2: np.ndarray,
        q_lvl_yr: np.ndarray,
        q_vel_yr: np.ndarray,
        vel_tau_yr: float = 1.0,
    ) -> Tuple[np.ndarray, np.ndarray]:
        C = obs_sum.shape[1]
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

        for k in range(self.max_len):
            rows = self.step_rows[k]
            cur_d = d_arr[rows]
            ok = cur_d <= cutoff_dint
            if not ok.any():
                continue
            pids = self.step_players[k][ok]
            rows_ok = rows[ok]
            cd = cur_d[ok]
            pd_ = last_d[pids]
            adv = (cd > pd_) & (pd_ > -999999)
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
                dt_yr = np.minimum((cd[adv] - pd_[adv]).astype(np.float64) / 365.25, 2.5)[:, None]
                phi = np.exp(-dt_yr / vel_tau_yr)
                f01 = vel_tau_yr * (1.0 - phi)
                lvl[p_adv] = lvl[p_adv] + f01 * vel[p_adv]
                vel[p_adv] = phi * vel[p_adv]
                old00, old01, old11 = P00[p_adv], P01[p_adv], P11[p_adv]
                P00[p_adv] = np.minimum(old00 + 2.0 * f01 * old01 + (f01 * f01) * old11 + q_lvl_yr[None, :] * dt_yr, p00_cap)
                P01[p_adv] = phi * (old01 + f01 * old11)
                P11[p_adv] = np.minimum((phi * phi) * old11 + q_vel_yr[None, :] * dt_yr, p11_cap)

            pend_sum[pids] += obs_sum[rows_ok]
            pend_b[pids] += obs_balls[rows_ok]
            chg = cd > pd_
            if chg.any():
                last_d[pids[chg]] = cd[chg]

        # Final flush + propagate to live_date_int = cutoff_dint + 1
        has_any = last_d > -999999
        if has_any.any():
            p_fin = np.flatnonzero(has_any)
            pb = pend_b[p_fin]
            has_obs = pb > 0
            if has_obs.any():
                z = np.divide(pend_sum[p_fin], np.maximum(pb, 1.0))
                R = sigma_b2[None, :] / np.maximum(pb, 1.0) + sigma_m2[None, :]
                s_inv = 1.0 / (P00[p_fin] + R)
                K0 = np.where(has_obs, P00[p_fin] * s_inv, 0.0)
                K1 = np.where(has_obs, P01[p_fin] * s_inv, 0.0)
                innov = z - lvl[p_fin]
                lvl[p_fin] = lvl[p_fin] + K0 * innov
                vel[p_fin] = vel[p_fin] + K1 * innov
            live_d = cutoff_dint + 1
            dt_yr = np.minimum((live_d - last_d[p_fin]).astype(np.float64) / 365.25, 2.5)[:, None]
            phi = np.exp(-dt_yr / vel_tau_yr)
            f01 = vel_tau_yr * (1.0 - phi)
            lvl[p_fin] = lvl[p_fin] + f01 * vel[p_fin]
            vel[p_fin] = phi * vel[p_fin]

        return lvl, vel


# =============================================================================
# 4. BUCKET HISTORY BUILDER (EXACT PARITY WITH build_bouncer_v4_r2.py)
# =============================================================================

def build_bucket_top10_history(
    out_bucket: str,
    fmt: str,
    train_key: str,
    cfg: dict,
    bundle_live: dict,
    balls_v: pd.DataFrame,
    pm_real: pd.DataFrame,
    cells: pd.DataFrame,
    ci: Dict[str, np.ndarray],
    pmeta: pd.DataFrame,
    dob_src_map: Dict[str, str],
    target_dates: List[dt.date],
    override_ref_ctx_by_date: Optional[Dict[dt.date, Dict[str, float]]] = None,
) -> Tuple[pd.DataFrame, Dict[dt.date, Dict[str, float]]]:
    """Compute exact v4.1 Top-10 Batter & Bowler history across all target_dates for one bucket."""
    t_b0 = time.time()
    phys, temp = cfg["physics"], cfg["temporal"]
    reference = v4.COMPETITION_REFERENCE[train_key]
    n_pm = len(pm_real)
    pm_date_int = pm_real["date_int"].to_numpy(np.int32)
    c_dates = ci["date_int"]

    target_dates_sorted = sorted(target_dates)
    target_dints = [date_to_int(d) for d in target_dates_sorted]

    # Pre-map cells -> pm_real ONCE
    bat_pm_idx, bwl_pm_idx = v4.map_cells_to_pm_rows(cells, pm_real)

    # Pre-build FastCareerEngine ONCE
    fce = FastCareerEngine(pm_real, fmt, temp)
    u_pids_all = fce.pid_uniques
    n_p_pm = fce.n_players

    # Player static metadata aligned to fce.pid_uniques
    pmeta_idx = pmeta.drop_duplicates("player_id").set_index("player_id")
    dob_s_all = pmeta_idx["dob"].reindex(u_pids_all).to_numpy()
    dob_dt_all = pd.to_datetime(dob_s_all, errors="coerce")
    dob_dint_all = np.where(dob_dt_all.notna(), (dob_dt_all - BASE_TS).days.to_numpy(dtype=np.float64), np.nan)
    bt_all = pmeta_idx["bowl_type_code"].reindex(u_pids_all).fillna(0).to_numpy(np.int8)
    bh_all = pmeta_idx["bat_hand_code"].reindex(u_pids_all).fillna(0).to_numpy(np.int8)
    pname_raw = pmeta_idx["player_name"].reindex(u_pids_all)
    pname_all = np.where(
        pname_raw.notna() & (pname_raw.astype(str).str.strip() != ""),
        pname_raw.astype(str).to_numpy(),
        u_pids_all.astype(str),
    )
    dob_src_all = np.array([dob_src_map.get(str(p), "none") for p in u_pids_all], dtype=object)

    # Pre-build ranking tables & single-pass Glicko-2 ONCE
    all_pids = (
        pd.Index(u_pids_all)
        .union(pd.Index(balls_v["batter_id"].unique()))
        .union(pd.Index(balls_v["bowler_id"].unique()))
    )
    pid_map = {pid: i for i, pid in enumerate(all_pids)}
    n_all_p = len(all_pids)
    pm_pid_idx = pm_real["player_id"].map(pid_map).to_numpy(np.int32)
    u_to_all_idx = np.array([pid_map[p] for p in u_pids_all], dtype=np.int32)

    bb_arr = pm_real["bat_balls"].to_numpy(np.float64)
    wb_arr = pm_real["bowl_balls"].to_numpy(np.float64)
    ones_pm = np.ones(n_pm, dtype=np.float64)
    bat_m = bb_arr >= 1.0
    bwl_m = wb_arr >= 1.0
    pm_mcode, _ = pd.factorize(pm_real["match_id"], sort=False)

    tbl_match = {
        "bat": v4.MatchRankTable(pm_date_int[bat_m], pm_mcode[bat_m], pm_pid_idx[bat_m], pm_real["raw_bat"].to_numpy()[bat_m], n_all_p),
        "bowl": v4.MatchRankTable(pm_date_int[bwl_m], pm_mcode[bwl_m], pm_pid_idx[bwl_m], pm_real["raw_bowl"].to_numpy()[bwl_m], n_all_p),
        "all": v4.MatchRankTable(pm_date_int, pm_mcode, pm_pid_idx, pm_real["raw_all"].to_numpy(), n_all_p),
    }
    h2h = v4.BallH2HTable(balls_v, pid_map, n_all_p, mode=cfg["btl"]["mode"])

    glicko_snaps: Dict[str, Dict[int, Tuple[np.ndarray, np.ndarray]]] = {}
    for disc, col, amask in [("bat", "raw_bat", bat_m), ("bowl", "raw_bowl", bwl_m), ("all", "raw_all", np.ones(n_pm, dtype=bool))]:
        g_cfg = cfg["glicko"][disc]
        glicko_snaps[disc] = run_glicko_multi_snapshot(
            pm_real, pm_pid_idx, n_all_p, col, amask,
            g_cfg["variant"], g_cfg["sigma_yr"], g_cfg["eta"], target_dints,
        )

    # Incremental Ridge + Incremental Competition Factors
    inc_cf = IncrementalCompFactors(balls_v, reference)
    ridge_main = IncrementalRidgeSolver(
        ci, spec=phys["spec"], lam_player=phys["lam_player"],
        lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
    )
    ridge_m2 = None if phys["spec"].startswith("M2") else IncrementalRidgeSolver(
        ci, spec="M2", lam_player=phys["lam_player"],
        lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
    )

    # Kalman static pre-2018 variance parameters (invariant for all dates >= 2018-01-01!)
    kbr, kbw, kwe, kww = temp["k_bat_run"], temp["k_bat_wkt"], temp["k_bowl_econ"], temp["k_bowl_wkt"]
    bf_h, bs_h, b_wf = temp["bat_2h"]
    wf_h, ws_h, w_wf = temp["bowl_2h"]
    q1_best, m1_best = temp["kal1d"]
    q2_base, q2_vel, tau2 = temp["kal2d"]
    kw_best = temp["k_w"]

    pre18 = pm_real["eval_year"].to_numpy(np.int32) < 2018
    b_pre = pre18 & (bb_arr >= 5)
    w_pre = pre18 & (wb_arr >= 6)
    if b_pre.sum() < 50:
        b_pre = bb_arr >= 5
    if w_pre.sum() < 50:
        w_pre = wb_arr >= 6
    sigma_b2 = np.array([
        float(np.var(pm_real["raw_bat_run"].to_numpy()[b_pre] / np.sqrt(bb_arr[b_pre]))),
        float(np.var(pm_real["raw_bat_wkt"].to_numpy()[b_pre] / np.sqrt(bb_arr[b_pre]))),
        float(np.var(pm_real["raw_bowl_econ"].to_numpy()[w_pre] / np.sqrt(wb_arr[w_pre]))),
        float(np.var(pm_real["raw_bowl_wkt"].to_numpy()[w_pre] / np.sqrt(wb_arr[w_pre]))),
    ], dtype=np.float64)
    p0_vec = sigma_b2 / np.array([kbr, kbw, kwe, kww], dtype=np.float64)
    mu0_vec = np.zeros(4, dtype=np.float64)
    balls_4 = np.column_stack([bb_arr, bb_arr, wb_arr, wb_arr])
    sm2_best = sigma_b2 / m1_best
    q1_per_day = p0_vec * (q1_best / 365.25)

    comp_to_code = {c: i for i, c in enumerate(ci["comp_uniques"])}
    pm_comp_c = np.array([comp_to_code.get(c, -1) for c in pm_real["comp"].to_numpy()], dtype=np.int32)
    valid_c = pm_comp_c >= 0
    pid_c_r = fce.pid_codes

    needed_hls = sorted(set([180.0, 540.0, 1460.0, bf_h, bs_h, wf_h, ws_h]))
    sr_prior = {"t20": 120.0, "odi": 82.0, "test": 52.0}[fmt]
    econ_prior = {"t20": 7.8, "odi": 5.2, "test": 3.2}[fmt]
    min_w_bat = {"t20": 3.0, "odi": 6.0, "test": 6.0}[fmt]
    min_w_bwl = {"t20": 3.0, "odi": 6.0, "test": 12.0}[fmt]
    decay_d = v4.V3_DECAY_DAYS[fmt]
    prov_min_eff = v4.PROVISIONAL_MIN_EFF[fmt]

    # Warm-start caches for PL & BTL
    px_pl: Dict[Tuple[str, str], np.ndarray] = {}
    px_btl: Optional[np.ndarray] = None

    print(
        f"  [{out_bucket}] Precomputed shared tables ({n_pm:,} pm, {len(cells):,} cells, {n_p_pm:,} players) "
        f"in {time.time() - t_b0:.1f}s; scoring {len(target_dates_sorted)} dates...",
        flush=True,
    )

    ref_ctx_by_date: Dict[dt.date, Dict[str, float]] = {}
    out_rows: List[pd.DataFrame] = []
    t_loop = time.time()

    for idx_m, (as_at_date, cutoff_dint) in enumerate(zip(target_dates_sorted, target_dints)):
        live_dint = cutoff_dint + 1
        act_p, last_rows = fce.advance_last_rows(cutoff_dint)
        if len(act_p) == 0:
            continue

        # 1. Incremental competition factors + Ridge (main & M2)
        cf_r_map, cf_s_map = inc_cf.advance(cutoff_dint)
        tr_m = c_dates <= cutoff_dint
        if not tr_m.any():
            continue

        sol_main = ridge_main.advance_and_solve(cutoff_dint)
        cobj = v4.apply_ridge_and_comp_adjust_cutoff(
            ci, sol_main, bat_pm_idx, bwl_pm_idx, n_pm, tr_m, tr_m,
            spec=phys["spec"], reference=reference, cf_runs_map=cf_r_map, cf_surv_map=cf_s_map,
            lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
        )
        if ridge_m2 is None:
            m2obj = cobj
        else:
            sol_m2 = ridge_m2.advance_and_solve(cutoff_dint)
            m2obj = v4.apply_ridge_and_comp_adjust_cutoff(
                ci, sol_m2, bat_pm_idx, bwl_pm_idx, n_pm, tr_m, tr_m,
                spec="M2", reference=reference, cf_runs_map=cf_r_map, cf_surv_map=cf_s_map,
                lam_match=phys["lam_match"], lam_mi=phys["lam_match"],
            )

        comp_diag = {
            "ref_bat_str": cobj["ref_bat_str"],
            "ref_bwl_str": cobj["ref_bwl_str"],
            "ref_ovr_str": cobj["ref_ovr_str"],
        }
        ref_ctx_by_date[as_at_date] = comp_diag
        override_ref_ctx = override_ref_ctx_by_date.get(as_at_date) if override_ref_ctx_by_date is not None else None

        # 2. Residual bridge offsets (0.0 for Reference Leagues / test_intl override)
        if override_ref_ctx is not None:
            br_bat_off_pm = np.zeros(n_pm, dtype=np.float64)
            br_bwl_off_pm = np.zeros(n_pm, dtype=np.float64)
        else:
            pm_le = pm_date_int <= cutoff_dint
            mb_r = pm_le & valid_c & (bb_arr > 0)
            mw_r = pm_le & valid_c & (wb_arr > 0)
            adj_b_tot = cobj["adj_bat_run"] + cobj["adj_bat_wkt"]
            adj_w_tot = cobj["adj_bowl_econ"] + cobj["adj_bowl_wkt"]
            mh_rb, mr_rb = v4.fit_competition_offsets_py(
                pid_c_r[mb_r], pm_comp_c[mb_r], np.ones(int(mb_r.sum())), adj_b_tot[mb_r],
                ci["comp_uniques"], reference, shrink_balls=60.0, min_evidence=15.0,
            )
            mh_rw, mr_rw = v4.fit_competition_offsets_py(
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

        # 3. Combine ALL post-Ridge decayed sums (ch_mat across needed_hls + ctx_mat) into ONE scan!
        c_str_pm = np.where(valid_c, cobj["comp_overall_str"][np.maximum(pm_comp_c, 0)], 0.0)
        c_fac_pm = np.where(valid_c, 0.5 * (cobj["cf_runs_arr"][np.maximum(pm_comp_c, 0)] + cobj["cf_surv_arr"][np.maximum(pm_comp_c, 0)]), 1.0)
        ch_mat = np.column_stack([
            cobj["adj_bat_run"], cobj["adj_bat_wkt"], bb_arr,
            cobj["adj_bowl_econ"], cobj["adj_bowl_wkt"], wb_arr,
        ])
        ctx_mat = np.column_stack([
            c_str_pm, c_fac_pm, ones_pm,
            m2obj["pitch_bat_pm"], bb_arr, m2obj["pitch_bwl_pm"], wb_arr,
            m2obj["adj_bat_run"], m2obj["adj_bat_wkt"], bb_arr,
            m2obj["adj_bowl_econ"], m2obj["adj_bowl_wkt"], wb_arr,
            br_bat_off_pm, br_bwl_off_pm,
        ])
        comb_blocks = [ch_mat for _ in needed_hls] + [ctx_mat]
        comb_hls: List[float] = []
        for h in needed_hls:
            comb_hls.extend([h] * 6)
        comb_hls.extend([365.0, 365.0, 365.0, 180.0, 180.0, 180.0, 180.0, 540.0, 540.0, 540.0, 540.0, 540.0, 540.0, 365.0, 365.0])
        S_comb = fce.exp_decay_at_cutoff(np.hstack(comb_blocks), comb_hls, cutoff_dint)[act_p]

        sq_map: Dict[float, np.ndarray] = {}
        col_off = 0
        for h in needed_hls:
            sq_map[h] = S_comb[:, col_off:col_off + 6]
            col_off += 6
        S_ctx = S_comb[:, col_off:]

        # 4. Post-Ridge Kalman 1D, Kalman 2D, and adj_l10
        obs4 = np.column_stack([cobj["adj_bat_run"], cobj["adj_bat_wkt"], cobj["adj_bowl_econ"], cobj["adj_bowl_wkt"]])
        th1, se1 = fce.kalman_1d_at_cutoff(obs4, balls_4, cutoff_dint, mu0_vec, p0_vec, sigma_b2, sm2_best, q1_per_day)
        th1_g, se1_g = th1[act_p], se1[act_p]

        th2, vel2 = fce.kalman_2d_at_cutoff(
            obs4, balls_4, cutoff_dint, mu0_vec, p0_vec, p0_vec * 0.15, sigma_b2, sm2_best,
            p0_vec * (q2_base * 0.7), p0_vec * q2_vel, vel_tau_yr=tau2,
        )
        th2_g, vel2_g = th2[act_p], vel2[act_p]

        adj_pair = np.column_stack([cobj["adj_bat_run"] + cobj["adj_bat_wkt"], cobj["adj_bowl_econ"] + cobj["adj_bowl_wkt"]])
        adj_l10 = fce.lastk_at_cutoff(adj_pair, cutoff_dint, k_win=10)[act_p]

        # 5. Raw-PM-only states read in O(n_active) from precomputed arrays!
        last_d_act = fce.date_int[last_rows]
        days_since_exact = np.maximum((cutoff_dint - last_d_act).astype(np.float64), 0.0)
        dt_live = (live_dint - last_d_act).astype(np.float64)

        We = fce.wkld_post[last_rows]
        w_bat_slow_eb = We[:, 3] / (We[:, 5] + 1.0)
        w_bwl_slow_eb = We[:, 4] / (We[:, 5] + 1.0)
        w_bat_best = (We[:, 12] + kw_best * w_bat_slow_eb) / (We[:, 14] + kw_best)
        w_bowl_best = (We[:, 13] + kw_best * w_bwl_slow_eb) / (We[:, 14] + kw_best)

        Se_all = fce.style_post[last_rows]
        Se = Se_all[:, :22] * np.exp(-dt_live[:, None] * fce.style_inv_taus[None, :22])
        eff_m_v3 = Se_all[:, 22] * np.exp(-days_since_exact / decay_d)
        eff_m_v3_r = np.round(eff_m_v3, 2)

        fld_fast = Se[:, 16] / (Se[:, 17] + 40.0)
        fld_med = Se[:, 18] / (Se[:, 19] + 40.0)
        fld_slow = Se[:, 20] / (Se[:, 21] + 40.0)

        # 6. Warm-started PL & BTL + single-pass Glicko-2 lookups
        act_all_idx = u_to_all_idx[act_p]
        pl_feats: Dict[str, np.ndarray] = {}
        for disc in ("bat", "bowl", "all"):
            tk_f, hl_f, lam_f = cfg["pl"][disc]["fast"]
            tk_s, hl_s, lam_s = cfg["pl"][disc]["slow"]
            gf = v4.solve_pl_origin(tbl_match[disc], live_dint, hl_f, lam_f, top_k=tk_f, x0=px_pl.get((disc, "f")), need_se=False)
            px_pl[(disc, "f")] = gf
            pl_feats[f"pl_{disc}_fast"] = gf[act_all_idx]
            if disc in ("bat", "bowl"):
                gs, ses = v4.solve_pl_origin(tbl_match[disc], live_dint, hl_s, lam_s, top_k=tk_s, x0=px_pl.get((disc, "s")), need_se=True)
                px_pl[(disc, "s")] = gs
                pl_feats[f"pl_{disc}_slow"] = gs[act_all_idx]
                pl_feats[f"pl_{disc}_se"] = ses[act_all_idx]
            else:
                gs = v4.solve_pl_origin(tbl_match[disc], live_dint, hl_s, lam_s, top_k=tk_s, x0=px_pl.get((disc, "s")), need_se=False)
                px_pl[(disc, "s")] = gs
                pl_feats[f"pl_{disc}_slow"] = gs[act_all_idx]

        btl_cfg = cfg["btl"]
        btl_a, btl_b, px_btl = h2h.solve_origin(live_dint, btl_cfg["half_life"], btl_cfg["lam"], x0=px_btl)

        # 7. Assemble exact live_X_df for active players
        n_u = len(act_p)
        m_u = fce.cum_matches[last_rows]
        bb_u = fce.cum_bat_balls[last_rows]
        wb_u = fce.cum_bowl_balls[last_rows]
        st_u = fce.cum_st[last_rows]
        km_u = fce.cum_km[last_rows]
        is_wk_live_causal = ((st_u >= 1) | ((km_u >= 2) & (km_u / np.maximum(m_u, 1) >= 0.20))).astype(np.float32)

        dob_d_u = dob_dint_all[act_p]
        age_live = (cutoff_dint - dob_d_u) / 365.25
        age_live = np.where((age_live >= 12.0) & (age_live <= 85.0), age_live, np.nan)
        age_last = (last_d_act - dob_d_u) / 365.25
        age_last = np.where((age_last >= 12.0) & (age_last <= 85.0), age_last, np.nan)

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

        feats["kal_bat"] = (th1_g[:, 0] + th1_g[:, 1]) * w_bat_best
        feats["kal_bowl"] = (th1_g[:, 2] + th1_g[:, 3]) * w_bowl_best
        feats["kal_all"] = feats["kal_bat"] + feats["kal_bowl"] + fld_med
        feats["kal_bat_se"] = np.sqrt(se1_g[:, 0] ** 2 + se1_g[:, 1] ** 2) * w_bat_best
        feats["kal_bowl_se"] = np.sqrt(se1_g[:, 2] ** 2 + se1_g[:, 3] ** 2) * w_bowl_best

        feats["kal2d_bat"] = (th2_g[:, 0] + th2_g[:, 1]) * w_bat_best
        feats["kal2d_bowl"] = (th2_g[:, 2] + th2_g[:, 3]) * w_bowl_best
        feats["kal2d_all"] = feats["kal2d_bat"] + feats["kal2d_bowl"] + fld_med
        feats["kal_bat_vel"] = (vel2_g[:, 0] + vel2_g[:, 1]) * w_bat_best
        feats["kal_bowl_vel"] = (vel2_g[:, 2] + vel2_g[:, 3]) * w_bowl_best
        feats["adj_l10_bat"] = adj_l10[:, 0]
        feats["adj_l10_bowl"] = adj_l10[:, 1]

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
        feats["curr_comp_strength_bat"] = np.full(n_u, ref_ctx["ref_bat_str"], dtype=np.float64)
        feats["curr_comp_strength_bowl"] = np.full(n_u, ref_ctx["ref_bwl_str"], dtype=np.float64)
        feats["curr_comp_factor"] = np.ones(n_u, dtype=np.float64)

        feats.update(pl_feats)
        feats["btl_bat"] = btl_a[act_all_idx]
        feats["btl_bowl"] = btl_b[act_all_idx]
        for disc in ("bat", "bowl", "all"):
            gm, gr = glicko_snaps[disc][cutoff_dint]
            feats[f"glicko_{disc}"] = gm[act_all_idx]
            feats[f"glicko_{disc}_rd"] = gr[act_all_idx]
        for k_wm, arr_wm in fce.wm_pct_post.items():
            feats[k_wm] = arr_wm[last_rows]

        # Build DataFrame directly from dict (fast, no fragmentation)
        raw_l10_u = fce.raw_l10_post[last_rows]
        mb_v = Se[:, 10] / np.maximum(Se[:, 12], 1e-6)
        mw_v = Se[:, 13] / np.maximum(Se[:, 15], 1e-6)
        x_dict = {
            "player_id": u_pids_all[act_p],
            "n_prior": m_u.astype(np.float64),
            "prior_bat_balls": bb_u,
            "prior_bowl_balls": wb_u,
            "bowl_type_code": bt_all[act_p],
            "bat_hand_code": bh_all[act_p],
            "age": age_live,
            "is_wk_causal": is_wk_live_causal,
            "l10_bat": raw_l10_u[:, 0],
            "l10_bowl": raw_l10_u[:, 1],
            "l10_all": raw_l10_u[:, 2],
            "field_fast": fld_fast,
            "field_med": fld_med,
            "field_slow": fld_slow,
            "exp_bat_balls_fast": (We[:, 0] + kw_best * w_bat_slow_eb) / (We[:, 2] + kw_best),
            "exp_bat_balls_slow": w_bat_slow_eb,
            "exp_bowl_balls_fast": (We[:, 1] + kw_best * w_bwl_slow_eb) / (We[:, 2] + kw_best),
            "exp_bowl_balls_slow": w_bwl_slow_eb,
            "p_bat_fast": We[:, 6] / np.maximum(We[:, 2], 1e-6),
            "p_bowl_fast": We[:, 7] / np.maximum(We[:, 2], 1e-6),
            "avg_bat_pos_fast": (We[:, 8] + 6.5) / (We[:, 9] + 1.0),
            "avg_bat_pos_slow": (We[:, 10] + 6.5) / (We[:, 11] + 1.0),
            "days_since_last": days_since_exact,
            "eff_matches": Se[:, 0],
            "bat_sr_dec": (100.0 * Se[:, 1] + 30.0 * sr_prior) / (Se[:, 4] + 30.0),
            "bat_bnd_pct_dec": (Se[:, 2] + 30.0 * 0.12) / (Se[:, 4] + 30.0),
            "bat_dot_pct_dec": (Se[:, 3] + 30.0 * 0.45) / (Se[:, 4] + 30.0),
            "bowl_econ_dec": (6.0 * Se[:, 5] + 30.0 * econ_prior) / (Se[:, 9] + 30.0),
            "bowl_dot_pct_dec": (Se[:, 6] + 30.0 * 0.45) / (Se[:, 9] + 30.0),
            "bowl_pp_share": Se[:, 7] / np.maximum(Se[:, 9], 1.0),
            "bowl_death_share": Se[:, 8] / np.maximum(Se[:, 9], 1.0),
            "raa_vol_bat": np.sqrt(np.maximum(Se[:, 11] / np.maximum(Se[:, 12], 1e-6) - mb_v ** 2, 0.0)),
            "raa_vol_bowl": np.sqrt(np.maximum(Se[:, 14] / np.maximum(Se[:, 15], 1e-6) - mw_v ** 2, 0.0)),
        }
        x_dict.update(feats)
        live_X = pd.DataFrame(x_dict)

        # 8. Score with frozen v4.1 meta-model + exact bridge scaling + apply_v41_age_layoff_drift!
        preds = v4.predict_meta_bundle(bundle_live, live_X, zero_gate_balls=True)
        bat_balls_i = np.round(bb_u).astype(np.int32)
        bowl_balls_i = np.round(wb_u).astype(np.int32)
        w_bat_live = x_dict["exp_bat_balls_fast"]
        w_bwl_live = x_dict["exp_bowl_balls_fast"]

        alpha_bat = np.clip(bat_balls_i.astype(np.float64) / 60.0, 0.0, 1.0) * np.clip(w_bat_live / min_w_bat, 0.0, 1.0)
        alpha_bwl = np.clip(bowl_balls_i.astype(np.float64) / 60.0, 0.0, 1.0) * np.clip(w_bwl_live / min_w_bwl, 0.0, 1.0)
        r_bat_base = feats["ridge_bat"]
        r_bwl_base = feats["ridge_bowl"]

        bat_raw = np.where(bat_balls_i > 0, alpha_bat * preds["hyb_bat"] + (1.0 - alpha_bat) * r_bat_base, 0.0)
        bowl_raw = np.where(bowl_balls_i > 0, alpha_bwl * preds["hyb_bowl"] + (1.0 - alpha_bwl) * r_bwl_base, 0.0)
        cf_prior = np.maximum(feats["comp_factor_prior"], 1.0)
        p_bat_l = np.clip(x_dict["p_bat_fast"], 0.0, 1.0)
        p_bwl_l = np.clip(x_dict["p_bowl_fast"], 0.0, 1.0)

        bat_pre = np.where(bat_balls_i > 0, np.where(bat_raw > 0.0, bat_raw / cf_prior, bat_raw) + bridge_bat_off_live * p_bat_l, 0.0)
        bowl_pre = np.where(bowl_balls_i > 0, np.where(bowl_raw > 0.0, bowl_raw / cf_prior, bowl_raw) + bridge_bwl_off_live * p_bwl_l, 0.0)
        field_pre = preds["hyb_field"].astype(np.float64)

        bat_rating, bowl_rating, _, _ = v4.apply_v41_age_layoff_drift(
            bat_pre, bowl_pre, field_pre,
            age_live, days_since_exact, bt_all[act_p].astype(np.float64),
            bat_balls_i > 0, bowl_balls_i > 0,
            w_bat_slow_eb, w_bwl_slow_eb, fmt,
        )
        bat_adj = bat_rating - bat_pre
        bowl_adj = bowl_rating - bowl_pre

        # 9. Exact active + non-provisional + >=60-ball Top-10 extraction for batter & bowler
        active = (eff_m_v3_r >= 1.0) & (days_since_exact <= 3.0 * 365.25) & ((bat_balls_i + bowl_balls_i) >= 1)
        provisional = eff_m_v3_r < prov_min_eff
        pids_act = u_pids_all[act_p]
        pnames_act = pname_all[act_p]
        dob_src_act = dob_src_all[act_p]
        last_match_dates = np.array([(BASE_TS + pd.Timedelta(days=int(d))).date() for d in last_d_act], dtype=object)

        for role_name, rating_arr, adj_arr, balls_arr in [
            ("batter", bat_rating, bat_adj, bat_balls_i),
            ("bowler", bowl_rating, bowl_adj, bowl_balls_i),
        ]:
            elig = active & (balls_arr >= 60) & np.isfinite(rating_arr)
            elig_idx = np.flatnonzero(elig)
            if len(elig_idx) == 0:
                continue

            # Absolute rank_all among ALL eligible active players (provisional + non-provisional)
            # Sorted by (-rating, player_id)
            e_df = pd.DataFrame({
                "_i": elig_idx,
                "prov": provisional[elig_idx],
                "rating": rating_arr[elig_idx],
                "pid": pids_act[elig_idx],
            })
            ord_all = e_df.sort_values(["rating", "pid"], ascending=[False, True]).index
            rank_all_map = pd.Series(np.arange(1, len(e_df) + 1, dtype=np.int32), index=ord_all)
            e_df["rank_all"] = rank_all_map.reindex(e_df.index).to_numpy(np.int32)

            # Published Top-10: non-provisional first (matching assemble_live_bucket_df), then rating DESC, player_id ASC
            top10 = e_df.sort_values(["prov", "rating", "pid"], ascending=[True, False, True]).head(10).reset_index(drop=True)
            sel = top10["_i"].to_numpy(np.int32)
            k_n = len(sel)

            out_rows.append(pd.DataFrame({
                "bucket": np.full(k_n, out_bucket, dtype=object),
                "role": np.full(k_n, role_name, dtype=object),
                "as_at": np.full(k_n, as_at_date, dtype=object),
                "rank": np.arange(1, k_n + 1, dtype=np.int32),
                "rank_all": top10["rank_all"].to_numpy(np.int32),
                "player_id": pids_act[sel],
                "player_name": pnames_act[sel],
                "rating": rating_arr[sel].astype(np.float64),
                "matches": m_u[sel].astype(np.int32),
                "balls": balls_arr[sel].astype(np.int32),
                "effective_matches": eff_m_v3_r[sel].astype(np.float64),
                "last_match": last_match_dates[sel],
                "age": np.round(age_live[sel], 2),
                "age_at_last_match": np.round(age_last[sel], 2),
                "post_career_adjustment": adj_arr[sel].astype(np.float64),
                "dob_source": dob_src_act[sel],
                "days_since_last_match": np.round(days_since_exact[sel]).astype(np.int32),
            }))

        if (idx_m + 1) % 24 == 0 or (idx_m + 1) == len(target_dates_sorted):
            print(
                f"    [{out_bucket}] {idx_m + 1:3d}/{len(target_dates_sorted)} ({as_at_date}) "
                f"elapsed={time.time() - t_loop:.1f}s",
                flush=True,
            )

    hist_df = pd.concat(out_rows, ignore_index=True) if out_rows else pd.DataFrame()
    print(f"  [{out_bucket}] Done: {len(hist_df):,} rows across {len(target_dates_sorted)} dates in {time.time() - t_b0:.1f}s", flush=True)
    return hist_df, ref_ctx_by_date


# =============================================================================
# 5. PARQUET WRITER & HARD VERIFICATION
# =============================================================================

TOP10_SCHEMA = pa.schema([
    ("bucket", pa.string()),
    ("role", pa.string()),
    ("as_at", pa.date32()),
    ("rank", pa.int32()),
    ("rank_all", pa.int32()),
    ("player_id", pa.string()),
    ("player_name", pa.string()),
    ("rating", pa.float64()),
    ("matches", pa.int32()),
    ("balls", pa.int32()),
    ("effective_matches", pa.float64()),
    ("last_match", pa.date32()),
    ("age", pa.float64()),
    ("age_at_last_match", pa.float64()),
    ("post_career_adjustment", pa.float64()),
    ("dob_source", pa.string()),
    ("days_since_last_match", pa.int32()),
])


def write_top10_parquet(df: pd.DataFrame, out_path: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    df_out = df[[f.name for f in TOP10_SCHEMA]].copy()
    df_out = df_out.sort_values(["bucket", "role", "as_at", "rank"]).reset_index(drop=True)
    tmp_path = out_path + ".tmp"
    pq.write_table(pa.Table.from_pandas(df_out, schema=TOP10_SCHEMA, preserve_index=False), tmp_path, compression="snappy")
    pf = pq.ParquetFile(tmp_path)
    codecs = {
        pf.metadata.row_group(rg).column(c).compression
        for rg in range(pf.num_row_groups)
        for c in range(pf.metadata.num_columns)
    }
    del pf
    pa.default_memory_pool().release_unused()
    assert codecs == {"SNAPPY"}, f"Expected SNAPPY only, got {codecs}"
    os.replace(tmp_path, out_path)


def verify_top10_history(df: pd.DataFrame, expected_buckets: List[str], live_pq_path: str = "") -> None:
    print("\n" + "=" * 96)
    print("  HARD VERIFICATION: BOUNCER v4.1 TOP-10 OVER TIME HISTORY")
    print("=" * 96)
    expected_cols = [f.name for f in TOP10_SCHEMA]
    assert list(df.columns) == expected_cols, f"Column mismatch: {list(df.columns)} != {expected_cols}"
    assert len(df) > 0, "Empty output!"

    # Zero NaN/Inf in core numeric fields
    for c in ("rating", "effective_matches", "post_career_adjustment"):
        arr = df[c].to_numpy(np.float64)
        assert np.isfinite(arr).all(), f"Non-finite values in {c}"
    for c in ("rank", "rank_all", "matches", "balls", "days_since_last_match"):
        assert df[c].notna().all(), f"Null values in {c}"
    assert (df["balls"] >= 60).all(), f"Found balls < 60: min={df['balls'].min()}"
    assert not df.duplicated(subset=["bucket", "role", "as_at", "rank"]).any(), "Duplicate (bucket, role, as_at, rank)!"
    assert not df.duplicated(subset=["bucket", "role", "as_at", "player_id"]).any(), "Duplicate player in same Top-10!"

    # Series completeness, rank 1..10, max gap <= 31 days
    found_buckets = sorted(df["bucket"].unique().tolist())
    assert found_buckets == sorted(expected_buckets), f"Buckets mismatch: {found_buckets} != {sorted(expected_buckets)}"
    for bkt in expected_buckets:
        for role in ("batter", "bowler"):
            sub = df[(df["bucket"] == bkt) & (df["role"] == role)]
            assert not sub.empty, f"Missing series ({bkt}, {role})"
            dts = sorted(sub["as_at"].unique())
            gaps = [(dts[i + 1] - dts[i]).days for i in range(len(dts) - 1)]
            max_gap = max(gaps) if gaps else 0
            assert max_gap <= 31, f"Gap > 31d in ({bkt}, {role}): max_gap={max_gap}"
            cnts = sub.groupby("as_at")["rank"].apply(lambda s: list(sorted(s)))
            bad_ranks = [d for d, rl in cnts.items() if rl != list(range(1, 11))]
            assert not bad_ranks, f"Incomplete ranks in ({bkt}, {role}) on {bad_ranks[:5]}"
            print(
                f"  [OK] {bkt:15s} {role:6s}: {len(dts):3d} dates ({dts[0]} .. {dts[-1]}), "
                f"max_gap={max_gap:2d}d, rows={len(sub):4d}"
            )

    # Parity check against live player-ratings-v3.parquet (if provided)
    if live_pq_path and os.path.exists(live_pq_path):
        dl = pq.read_table(live_pq_path).to_pandas()
        print("\n  --- Parity Check vs Live player-ratings-v3.parquet ---")
        for bkt in expected_buckets:
            dl_b = dl[(dl["bucket"] == bkt) & (~dl["provisional"])]
            live_as_at = dl_b["as_at"].max()
            # Compare against matching date if present, else latest history date
            dh_b = df[df["bucket"] == bkt]
            cmp_date = live_as_at if (dh_b["as_at"] == live_as_at).any() else dh_b["as_at"].max()
            for role, r_col, b_col in [("batter", "bat_rating", "bat_balls"), ("bowler", "bowl_rating", "bowl_balls")]:
                l_top = dl_b[dl_b[b_col] >= 60].sort_values([r_col, "player_id"], ascending=[False, True]).head(10)
                h_top = dh_b[(dh_b["role"] == role) & (dh_b["as_at"] == cmp_date)].sort_values("rank")
                overlap = len(set(l_top["player_id"]) & set(h_top["player_id"]))
                same_order = list(l_top["player_id"]) == list(h_top["player_id"])
                m_cmp = h_top.merge(l_top[["player_id", r_col]], on="player_id", how="inner")
                max_diff = float(np.max(np.abs(m_cmp["rating"] - m_cmp[r_col]))) if not m_cmp.empty else np.nan
                print(
                    f"  [PARITY] {bkt:15s} {role:6s} (hist={cmp_date} vs live={live_as_at}): "
                    f"overlap={overlap}/10, exact_order={same_order}, max_abs_diff={max_diff:.5f}"
                )

    # Spot-check historical #1s and latest Top-5s
    print("\n  --- Historical #1s & Latest Top-5 Sanity Check ---")
    for bkt in [b for b in ("t20-male", "odi-male", "test_intl-male", "test-male", "t20-female", "odi-female") if b in expected_buckets]:
        dh_b = df[df["bucket"] == bkt]
        dts = sorted(dh_b["as_at"].unique())
        latest_d = dts[-1]
        print(f"\n  [{bkt}]")
        for role in ("batter", "bowler"):
            sub = dh_b[dh_b["role"] == role]
            top5 = sub[sub["as_at"] == latest_d].sort_values("rank").head(5)
            t5_str = ", ".join(f"#{r.rank} {r.player_name} ({r.rating:.2f})" for r in top5.itertuples())
            print(f"    Latest {latest_d} {role:6s}: {t5_str}")
            milestones = []
            for yr in (2019, 2022, 2024, 2026):
                target_d = dt.date(yr, 6, 1) if yr < 2026 else dt.date(2026, 12, 1)
                if (sub["as_at"] == target_d).any():
                    r1 = sub[(sub["as_at"] == target_d) & (sub["rank"] == 1)].iloc[0]
                    milestones.append(f"{target_d.strftime('%Y-%m')}: {r1['player_name']} ({r1['rating']:.2f})")
            if milestones:
                print(f"    #1 Arcs ({role:6s}): " + " | ".join(milestones))


# =============================================================================
# 6. MAIN ORCHESTRATOR
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Build monthly BOUNCER v4.1 Top-10 Over Time history parquet.")
    parser.add_argument("--db", default=os.environ.get("BOUNCER_DB", r"C:\dev\bouncerverse\bouncerdata\bouncer.duckdb"))
    parser.add_argument("--details", default=os.environ.get("BOUNCER_PLAYER_DETAILS", r"C:\dev\bouncerverse\bouncerdata\source\bouncer_player_details.parquet"))
    parser.add_argument("--clean-cache-dir", default=os.environ.get("BOUNCER_V4_CLEAN_CACHE", r"C:\Users\peteo\.gemini\antigravity\brain\1932a77c-6412-47c4-93e4-cee4562dc3be\scratch\r2_v4\clean_cache"))
    parser.add_argument("--raa-delta", default=os.environ.get("BOUNCER_RAA_DELTA_PARQUET", ""), help="Optional read-only delta cricsheet_ball_raa parquet overlay.")
    parser.add_argument("--out", default=os.environ.get("BOUNCER_V4_TOP10_OUT", r"C:\Users\peteo\.gemini\antigravity\brain\1932a77c-6412-47c4-93e4-cee4562dc3be\scratch\r2_v4_dec2026\player-rating-top10-history.parquet"))
    parser.add_argument("--start-date", default="2018-01-01", help="First monthly snapshot date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default="", help="Optional end date override (YYYY-MM-DD); defaults to max match_date.")
    parser.add_argument("--incremental", action="store_true", help="Keep existing monthly snapshots in --out and only compute newly needed dates.")
    parser.add_argument("--buckets", default="", help="Optional comma-separated subset of buckets (e.g. t20-male,odi-male).")
    parser.add_argument("--dates-limit", default="", help="Optional comma-separated explicit YYYY-MM-DD dates (for benchmarking/testing).")
    parser.add_argument("--verify-live", default="", help="Optional path to player-ratings-v3.parquet for live parity verification.")
    parser.add_argument("--upload-r2", action="store_true", help="Upload verified parquet to live Cloudflare R2.")
    args = parser.parse_args()

    t_start = time.time()
    start_date = dt.date.fromisoformat(args.start_date)

    req_buckets = [b.strip() for b in args.buckets.split(",") if b.strip()] if args.buckets else [b["out_name"] for b in v4.LIVE_BUCKETS]
    valid_names = {b["out_name"] for b in v4.LIVE_BUCKETS}
    for b in req_buckets:
        assert b in valid_names, f"Unknown bucket: {b}"

    # Determine which base train buckets we must load
    need_train_keys = []
    for b_spec in v4.LIVE_BUCKETS:
        if b_spec["out_name"] in req_buckets and b_spec["train_key"] not in need_train_keys:
            need_train_keys.append(b_spec["train_key"])

    existing_df: Optional[pd.DataFrame] = None
    if args.incremental and os.path.exists(args.out):
        existing_df = pq.read_table(args.out).to_pandas()
        print(f"  [--incremental] Loaded existing {args.out}: {len(existing_df):,} rows (max as_at={existing_df['as_at'].max()})", flush=True)

    print("=" * 96)
    print("  BOUNCER v4.1 MONTHLY TOP-10 OVER TIME HISTORY BUILDER")
    print("=" * 96)
    print(f"  DuckDB (read_only=True): {args.db}")
    print(f"  RAA delta overlay:       {args.raa_delta or '(none)'}")
    print(f"  Clean hist cache dir:    {args.clean_cache_dir}")
    print(f"  Output parquet:          {args.out}")
    print(f"  Buckets:                 {', '.join(req_buckets)}")
    print(f"  Incremental mode:        {args.incremental}\n", flush=True)

    con = duckdb.connect(args.db, read_only=True)
    try:
        t0 = time.time()
        id_map = v4.build_player_id_map(con)
        pmeta, squads, matches_wx, known_keepers = v4.load_shared_metadata(con, args.details, id_map)
        dob_src_map = load_dob_source_map(con, pmeta, id_map)

        # Determine global end_date (max match_date across main.cricsheet_ball_raa + optional delta)
        if args.end_date:
            end_date = dt.date.fromisoformat(args.end_date)
        else:
            q_max = "SELECT MAX(CAST(match_date AS DATE)) FROM main.cricsheet_ball_raa"
            max_d = con.execute(q_max).fetchone()[0]
            if args.raa_delta and os.path.exists(args.raa_delta):
                dsql = args.raa_delta.replace("\\", "/").replace("'", "''")
                max_delta = con.execute(f"SELECT MAX(CAST(match_date AS DATE)) FROM read_parquet('{dsql}')").fetchone()[0]
                if max_delta is not None and (max_d is None or max_delta > max_d):
                    max_d = max_delta
            end_date = max_d if isinstance(max_d, dt.date) else pd.Timestamp(max_d).date()

        if args.dates_limit:
            full_date_grid = sorted(dt.date.fromisoformat(d.strip()) for d in args.dates_limit.split(",") if d.strip())
        else:
            full_date_grid = build_monthly_date_grid(start_date, end_date)

        print(
            f"  Loaded metadata in {time.time() - t0:.1f}s | players={len(pmeta):,}, "
            f"squads={len(squads):,}, dob_sources={len(dob_src_map):,}",
            flush=True,
        )
        print(
            f"  Target date grid: {len(full_date_grid)} dates ({full_date_grid[0]} .. {full_date_grid[-1]})\n",
            flush=True,
        )

        trained_bundles: Dict[str, dict] = {}
        test_ref_ctx_by_date: Dict[dt.date, Dict[str, float]] = {}
        balls_test_male: Optional[pd.DataFrame] = None
        new_tables: List[pd.DataFrame] = []

        def _dates_needed_for_bucket(bkt: str) -> List[dt.date]:
            if existing_df is None:
                return list(full_date_grid)
            sub_e = existing_df[existing_df["bucket"] == bkt]
            # Keep existing 1st-of-month snapshots; recompute missing months + latest end_date
            kept_dates = {d for d in sub_e["as_at"].unique() if d.day == 1 and d in full_date_grid}
            return [d for d in full_date_grid if d not in kept_dates]

        for train_key in need_train_keys:
            fmt, gender = train_key.split("_")
            out_bucket = f"{fmt}-{gender}"
            cfg = v4.FROZEN_CONFIG[train_key]
            need_this_bucket = out_bucket in req_buckets
            need_intl = (train_key == "test_male") and ("test_intl-male" in req_buckets)

            dates_this = _dates_needed_for_bucket(out_bucket) if need_this_bucket else []
            dates_intl = _dates_needed_for_bucket("test_intl-male") if need_intl else []
            # If test_intl-male needs dates that test-male already has, test-male still needs ref_ctx for those dates
            dates_for_test_run = sorted(set(dates_this) | set(dates_intl)) if need_intl else dates_this

            if not dates_for_test_run:
                print(f"  [{out_bucket}] Up-to-date in --incremental mode; skipping.", flush=True)
                continue

            print(f"\n--- [{out_bucket}] Loading deliveries & frozen v4.1 meta-model ---", flush=True)
            tl = time.time()
            balls = v4.load_bucket_balls(con, fmt, gender, id_map, raa_delta_path=args.raa_delta)
            if need_intl:
                balls_test_male = balls
            balls_v, km_agg = v4.compute_zero_sum_ball_values(balls, fmt, known_keepers)
            pm_real, _ = v4.build_unified_player_matches(balls_v, km_agg, squads, matches_wx, pmeta, compute_forwards=False)
            cells, ci = v4.aggregate_ball_cells(balls_v, pmeta, fmt)

            hist_cache_path = os.path.join(args.clean_cache_dir, f"v4_clean_hist_{train_key}.parquet")
            assert os.path.exists(hist_cache_path), f"Missing clean cache: {hist_cache_path}"
            df_hist = pd.read_parquet(hist_cache_path)
            df_train_all = df_hist[df_hist["eval_year"].isin(v4.ALL_TRAIN_YEARS)].copy().reset_index(drop=True)
            bundle_live = v4.fit_frozen_meta_bundle(df_train_all, cfg["meta"], target_suffix="all")
            trained_bundles[train_key] = bundle_live
            del df_hist, df_train_all
            print(f"  [{out_bucket}] Loaded & trained frozen v4.1 bundle in {time.time() - tl:.1f}s", flush=True)

            hist_b, ref_ctx_map = build_bucket_top10_history(
                out_bucket=out_bucket,
                fmt=fmt,
                train_key=train_key,
                cfg=cfg,
                bundle_live=bundle_live,
                balls_v=balls_v,
                pm_real=pm_real,
                cells=cells,
                ci=ci,
                pmeta=pmeta,
                dob_src_map=dob_src_map,
                target_dates=dates_for_test_run,
            )
            if train_key == "test_male":
                test_ref_ctx_by_date = ref_ctx_map

            if need_this_bucket and not hist_b.empty:
                if dates_this != dates_for_test_run:
                    hist_b = hist_b[hist_b["as_at"].isin(set(dates_this))].copy()
                new_tables.append(hist_b)

            del balls_v, km_agg, pm_real, cells, ci
            if not need_intl:
                del balls

        # Score test_intl-male (match_type == 'test', trained on test_male, override_ref_ctx from test-male)
        if "test_intl-male" in req_buckets:
            dates_intl = _dates_needed_for_bucket("test_intl-male")
            if dates_intl:
                assert balls_test_male is not None
                print("\n--- [test_intl-male] Scoring strict match_type == 'test' monthly history ---", flush=True)
                balls_intl = balls_test_male[balls_test_male["match_type"].fillna("").str.lower() == "test"].copy()
                del balls_test_male
                balls_v_i, km_i = v4.compute_zero_sum_ball_values(balls_intl, "test", known_keepers)
                pm_i, _ = v4.build_unified_player_matches(balls_v_i, km_i, squads, matches_wx, pmeta, compute_forwards=False)
                cells_i, ci_i = v4.aggregate_ball_cells(balls_v_i, pmeta, "test")

                hist_intl, _ = build_bucket_top10_history(
                    out_bucket="test_intl-male",
                    fmt="test",
                    train_key="test_male",
                    cfg=v4.FROZEN_CONFIG["test_male"],
                    bundle_live=trained_bundles["test_male"],
                    balls_v=balls_v_i,
                    pm_real=pm_i,
                    cells=cells_i,
                    ci=ci_i,
                    pmeta=pmeta,
                    dob_src_map=dob_src_map,
                    target_dates=dates_intl,
                    override_ref_ctx_by_date=test_ref_ctx_by_date,
                )
                if not hist_intl.empty:
                    new_tables.append(hist_intl)
                del balls_intl, balls_v_i, km_i, pm_i, cells_i, ci_i
    finally:
        con.close()

    # Merge incremental existing rows (1st-of-month kept) + newly computed rows
    parts: List[pd.DataFrame] = []
    if existing_df is not None:
        keep_grid = set(full_date_grid)
        # Keep prior buckets not rebuilt + 1st-of-month dates that were not recomputed
        rebuilt_keys = set()
        for nt in new_tables:
            for b, d in zip(nt["bucket"], nt["as_at"]):
                rebuilt_keys.add((b, d))
        mask_keep = [
            (b not in req_buckets) or (d.day == 1 and d in keep_grid and (b, d) not in rebuilt_keys)
            for b, d in zip(existing_df["bucket"], existing_df["as_at"])
        ]
        kept_df = existing_df.loc[mask_keep].copy()
        if not kept_df.empty:
            parts.append(kept_df)
    parts.extend(new_tables)

    full_df = pd.concat(parts, ignore_index=True)
    full_df = full_df.sort_values(["bucket", "role", "as_at", "rank"]).reset_index(drop=True)

    verify_top10_history(full_df, expected_buckets=sorted(full_df["bucket"].unique().tolist()), live_pq_path=args.verify_live)

    write_top10_parquet(full_df, args.out)
    out_bytes = os.path.getsize(args.out)
    print(f"\n  [WROTE] {args.out} ({len(full_df):,} rows x {len(full_df.columns)} cols, {out_bytes:,} bytes, SNAPPY verified)", flush=True)

    if args.upload_r2:
        print("\n--- Uploading LIVE to Cloudflare R2 (inthegame-data/cricket/player-rating-top10-history.parquet) ---", flush=True)
        v4.upload_file_to_r2(args.out, "cricket/player-rating-top10-history.parquet", "application/octet-stream")

    print(f"\n=== BOUNCER v4.1 TOP-10 HISTORY COMPLETE in {time.time() - t_start:.1f}s ===", flush=True)


if __name__ == "__main__":
    main()
