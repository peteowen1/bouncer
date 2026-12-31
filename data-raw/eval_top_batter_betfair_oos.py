"""Strict Time-Forward Out-of-Sample Betfair Exchange Closing Benchmark
for Bouncer Cricket Top Batter Models (2023-2026).

Evaluates strictly causal (< match_date, zero future leakage, zero post-hoc
tuning on the test window) Top Batter probability models against Betfair
Exchange pre-off closing prices and verified settlement outcomes:

  Model A1 — Bouncer `price_top_batter` MC (Causal Pre-Match Order):
      Exact Python port of `bouncer::price_top_batter(method="monte_carlo")`
      using strictly causal (< d) exponential-decay Bayesian conjugate
      `batting_runs_rating` & `batting_survival_rate_rating` AND strictly
      causal (< d) expected batting position. ZERO Betfair input.
  Model A2 — Bouncer `price_top_batter` MC (Confirmed Toss-Time Order):
      Same strictly causal (< d) Bayesian batting skill ratings, paired with
      the confirmed/observed batting order (matching `eval_player_props_oos.R`).
      ZERO Betfair input.
  Model A3 — Bouncer `price_top_batter` Plackett-Luce (Causal & Confirmed Order):
      Deterministic analytical pricer from `R/player_prop_markets.R`.
  Model A4 — Standalone Expanding Walk-Forward (`player_rating_v2` + Causal Order
      + Bayesian Stat Ratings, trained strictly on pre-year Cricsheet innings):
      Tests whether a supervised standalone model trained strictly on < yr
      Cricsheet innings (never seeing Betfair odds) improves standalone pricing.
  Model B1 — Deployed `price_cricket_props.py` Tilt (beta=0.28) over Betfair Closing:
      Exact production formula from `C:/dev/betting/scripts/price_cricket_props.py`
      using strictly causal monthly `main.player_rating_v2_snapshots` (`as_at < d`).
  Model B2 — Deployed `price_cricket_props.py` Tilt (beta=0.28) over Betfair Opening:
      Strictly pre-close market prior (`open_fair_p`) tilted by causal
      `player_rating_v2_snapshots` (`as_at < d`), benchmarked vs Betfair Closing.
  Model B3 — Expanding Walk-Forward Optimal Tilt `beta_wf` (fitted strictly on
      < yr Betfair markets, tested on year `yr` for 2024-2026).

Data inputs (all outside git in C:/dev/local_odds_cache/betfair/ and read-only
from C:/dev/bouncerverse/bouncerdata/):
  - C:/dev/local_odds_cache/betfair/betfair_cricket_top_batter_closing.parquet
  - C:/dev/bouncerverse/bouncerdata/bouncer.duckdb (read_only=True)
  - C:/dev/bouncerverse/bouncerdata/blog/bouncer_player_details.parquet

Usage:
  python eval_top_batter_betfair_oos.py              # run full OOS benchmark
  python eval_top_batter_betfair_oos.py --fetch      # also download/parse Betfair .bz2
"""
from __future__ import annotations

import argparse
import bz2
import calendar
import difflib
import json
import os
import re
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from scipy import stats
from scipy.optimize import minimize, minimize_scalar

# ---------------------------------------------------------------------------
# Paths (Betfair raw/parsed data strictly outside git!)
# ---------------------------------------------------------------------------
BF_CACHE_DIR = Path(r"C:\dev\local_odds_cache\betfair")
BF_BZ2_DIR = BF_CACHE_DIR / "cricket_top_batter_bz2"
BF_PARQUET = BF_CACHE_DIR / "betfair_cricket_top_batter_closing.parquet"
BF_FILELIST = BF_CACHE_DIR / "cricket_top_batter_filelist_2023_2026.json"
OUT_SUMMARY_JSON = BF_CACHE_DIR / "bouncer_top_batter_betfair_oos_summary.json"
OUT_DETAIL_PARQUET = BF_CACHE_DIR / "bouncer_top_batter_betfair_oos_runners.parquet"

BOUNCER_DB = Path(r"C:\dev\bouncerverse\bouncerdata\bouncer.duckdb")
PLAYER_DETAILS_PQ = Path(r"C:\dev\bouncerverse\bouncerdata\blog\bouncer_player_details.parquet")

BF_BASE_URL = "https://historicdata.betfair.com.au/api"
BF_MARKET_TYPES = [
    "TOP_BATSMAN",
    "TEAM_A_TOP_BATTER",
    "TEAM_B_TOP_BATTER",
    "TEAMA_1ST_INN_BATTER",
    "TEAMB_1ST_INN_BATTER",
]

CLIP_EPS = 1e-6

# ---------------------------------------------------------------------------
# Optional Betfair Historic Downloader & Parser (--fetch)
# ---------------------------------------------------------------------------
def _get_bf_ssoid() -> str:
    v = os.environ.get("BETFAIR_SSOID", "").strip()
    if v:
        return v
    import winreg
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as k:
        val, _ = winreg.QueryValueEx(k, "BETFAIR_SSOID")
        return str(val).strip()


def _bf_local_path(fp: str) -> Path:
    parts = fp.lstrip("/").split("/")
    fname = f"{parts[-2]}_{parts[-1]}" if len(parts) >= 2 else parts[-1]
    return BF_BZ2_DIR / fname


def _bf_parse_one(path_str: str) -> list[dict]:
    p = Path(path_str)
    try:
        with bz2.open(p, "rt", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()
    except Exception:
        return []
    if not lines:
        return []
    meta: dict[str, Any] = {
        "market_id": None, "event_id": None, "event_name": None,
        "event_type_id": None, "market_type": None, "market_name": None,
        "country_code": None, "market_time": None, "open_date": None,
        "market_status_final": None, "off_utc": None,
    }
    runners_name: dict[str, str] = {}
    runners_status: dict[str, str] = {}
    runners_sort: dict[str, int] = {}
    open_ltp: dict[str, float] = {}
    pre_off_ltp: dict[str, float] = {}
    n_updates: dict[str, int] = {}
    in_play = False
    market_closed = False

    for ln in lines:
        if not ln.strip():
            continue
        if in_play and '"marketDefinition"' not in ln:
            continue
        try:
            msg = json.loads(ln)
        except Exception:
            continue
        pt = msg.get("pt")
        for mc in msg.get("mc") or ():
            if meta["market_id"] is None and mc.get("id") is not None:
                meta["market_id"] = str(mc["id"])
            md = mc.get("marketDefinition")
            if md:
                for ks, kd in (
                    ("eventTypeId", "event_type_id"), ("eventId", "event_id"),
                    ("eventName", "event_name"), ("marketType", "market_type"),
                    ("name", "market_name"), ("marketTime", "market_time"),
                    ("openDate", "open_date"), ("countryCode", "country_code"),
                ):
                    if md.get(ks) is not None:
                        meta[kd] = str(md[ks])
                if md.get("status") is not None:
                    meta["market_status_final"] = str(md["status"])
                if md.get("inPlay") is True and not in_play:
                    in_play = True
                    if pt is not None:
                        meta["off_utc"] = pd.to_datetime(int(pt), unit="ms", utc=True).isoformat()
                if md.get("status") == "CLOSED":
                    market_closed = True
                for rn in md.get("runners") or ():
                    rid = str(rn.get("id"))
                    if rn.get("name") is not None:
                        runners_name[rid] = str(rn["name"])
                    if rn.get("status") is not None:
                        runners_status[rid] = str(rn["status"])
                    if rn.get("sortPriority") is not None:
                        try:
                            runners_sort[rid] = int(rn["sortPriority"])
                        except Exception:
                            pass
            if not in_play and not market_closed:
                for rc in mc.get("rc") or ():
                    ltp = rc.get("ltp")
                    if ltp is None:
                        continue
                    try:
                        ltp_f = float(ltp)
                    except Exception:
                        continue
                    if ltp_f <= 1.0:
                        continue
                    rid = str(rc.get("id"))
                    if rid not in open_ltp:
                        open_ltp[rid] = ltp_f
                    pre_off_ltp[rid] = ltp_f
                    n_updates[rid] = n_updates.get(rid, 0) + 1

    if not runners_name:
        return []
    if meta["event_type_id"] is not None and str(meta["event_type_id"]) != "4":
        return []
    rkeys = list(runners_name.keys())
    raw_p = {k: (1.0 / pre_off_ltp[k] if k in pre_off_ltp and pre_off_ltp[k] > 1.0 else np.nan) for k in rkeys}
    open_raw_p = {k: (1.0 / open_ltp[k] if k in open_ltp and open_ltp[k] > 1.0 else np.nan) for k in rkeys}
    active_keys = [k for k in rkeys if runners_status.get(k) not in ("REMOVED", "REMOVED_VACANT")]
    priced_active = [k for k in active_keys if np.isfinite(raw_p[k])]
    open_priced_active = [k for k in active_keys if np.isfinite(open_raw_p[k])]
    ov_priced = float(sum(raw_p[k] for k in priced_active)) if len(priced_active) >= 2 else np.nan
    open_ov_priced = float(sum(open_raw_p[k] for k in open_priced_active)) if len(open_priced_active) >= 2 else np.nan
    n_winners = sum(1 for k in active_keys if runners_status.get(k) == "WINNER")
    n_losers = sum(1 for k in active_keys if runners_status.get(k) == "LOSER")
    ts_ref = meta["market_time"] or meta["open_date"]
    match_date = str(ts_ref)[:10] if ts_ref else None
    rows = []
    for k in rkeys:
        st = runners_status.get(k)
        won = 1 if st == "WINNER" else (0 if st == "LOSER" else None)
        is_act = k in active_keys
        rows.append({
            **meta,
            "match_date": match_date,
            "n_active_runners": len(active_keys),
            "n_priced_active": len(priced_active),
            "n_winners": n_winners,
            "n_losers": n_losers,
            "selection_id": k,
            "sort_priority": runners_sort.get(k, -1),
            "runner_name": runners_name.get(k),
            "settlement_status": st,
            "won": won,
            "open_ltp": open_ltp.get(k, np.nan),
            "closing_ltp": pre_off_ltp.get(k, np.nan),
            "closing_raw_p": raw_p[k],
            "closing_fair_p": (raw_p[k] / ov_priced) if (is_act and np.isfinite(raw_p[k]) and np.isfinite(ov_priced) and ov_priced > 0) else np.nan,
            "open_fair_p": (open_raw_p[k] / open_ov_priced) if (is_act and np.isfinite(open_raw_p[k]) and np.isfinite(open_ov_priced) and open_ov_priced > 0) else np.nan,
            "market_overround": ov_priced,
            "open_overround": open_ov_priced,
            "n_pre_off_updates": int(n_updates.get(k, 0)),
        })
    return rows


def fetch_and_parse_betfair() -> None:
    ssoid = _get_bf_ssoid()
    if BF_FILELIST.exists():
        all_files = json.loads(BF_FILELIST.read_text(encoding="utf-8"))
    else:
        all_files, seen = [], set()
        for yr in range(2023, 2027):
            for mo in range(1, 13):
                last_day = calendar.monthrange(yr, mo)[1]
                body = json.dumps({
                    "sport": "Cricket", "plan": "Basic Plan",
                    "fromDay": 1, "fromMonth": mo, "fromYear": yr,
                    "toDay": last_day, "toMonth": mo, "toYear": yr,
                    "eventId": None, "eventName": None,
                    "marketTypesCollection": BF_MARKET_TYPES,
                    "countriesCollection": [], "fileTypeCollection": ["M"],
                }).encode("utf-8")
                req = urllib.request.Request(
                    f"{BF_BASE_URL}/DownloadListOfFiles", data=body,
                    headers={"ssoid": ssoid, "Content-Type": "application/json", "Accept": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        for fp in json.loads(resp.read().decode("utf-8")):
                            if fp not in seen:
                                seen.add(fp)
                                all_files.append(fp)
                except Exception:
                    pass
                time.sleep(0.15)
        BF_FILELIST.parent.mkdir(parents=True, exist_ok=True)
        BF_FILELIST.write_text(json.dumps(all_files), encoding="utf-8")

    BF_BZ2_DIR.mkdir(parents=True, exist_ok=True)
    todo = [fp for fp in all_files if not (_bf_local_path(fp).exists() and _bf_local_path(fp).stat().st_size >= 20)]

    def dl_one(fp: str) -> str:
        lp = _bf_local_path(fp)
        url = f"{BF_BASE_URL}/DownloadFile?{urllib.parse.urlencode({'filePath': fp})}"
        req = urllib.request.Request(url, headers={"ssoid": ssoid})
        for attempt in range(5):
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    raw = resp.read()
                    if len(raw) >= 20:
                        tmp = lp.with_suffix(".bz2.part")
                        tmp.write_bytes(raw)
                        tmp.replace(lp)
                        return "ok"
                    return "empty"
            except urllib.error.HTTPError as e:
                if e.code in (400, 429, 500, 502, 503, 504) and attempt < 4:
                    time.sleep(0.8 * (2 ** attempt))
                    continue
                return f"http_{e.code}"
            except Exception:
                time.sleep(0.8 * (2 ** attempt))
        return "fail"

    if todo:
        print(f"Downloading {len(todo):,} Betfair .bz2 files...", flush=True)
        with ThreadPoolExecutor(max_workers=4) as ex:
            list(ex.map(dl_one, todo))

    files = sorted(str(p) for p in BF_BZ2_DIR.glob("*.bz2"))
    rows: list[dict] = []
    with ProcessPoolExecutor(max_workers=8) as ex:
        for res in ex.map(_bf_parse_one, files, chunksize=32):
            if res:
                rows.extend(res)
    df = pd.DataFrame(rows)
    df["won"] = df["won"].astype("Int32")
    df["n_pre_off_updates"] = df["n_pre_off_updates"].astype("int32")
    df = df.drop_duplicates(subset=["market_id", "selection_id"], keep="first").reset_index(drop=True)
    df.to_parquet(BF_PARQUET, index=False)
    print(f"Parsed {len(df):,} rows ({df['market_id'].nunique():,} markets) -> {BF_PARQUET}", flush=True)


# ---------------------------------------------------------------------------
# Normalization & Match/Player Alignment
# ---------------------------------------------------------------------------
TEAM_ALIASES = {
    "royal challengers bangalore": "royal challengers bengaluru",
    "royal challengers bangalor": "royal challengers bengaluru",
    "royal challengers bengalur": "royal challengers bengaluru",
    "kolkata knight rider": "kolkata knight riders",
    "durban super giants": "durban s super giants",
    "kings xi punjab": "punjab kings",
    "delhi daredevils": "delhi capitals",
    "rising pune supergiants": "rising pune supergiant",
    "usa": "united states of america",
    "uae": "united arab emirates",
    "png": "papua new guinea",
    "st lucia kings": "saint lucia kings",
    "birmingham bears": "warwickshire",
    "notts outlaws": "nottinghamshire",
    "lancashire lightning": "lancashire",
    "yorkshire vikings": "yorkshire",
    "kent spitfires": "kent",
    "essex eagles": "essex",
    "hampshire hawks": "hampshire",
    "sussex sharks": "sussex",
    "worcestershire rapids": "worcestershire",
    "northants steelbacks": "northamptonshire",
    "northamptonshire steelbacks": "northamptonshire",
    "derbyshire falcons": "derbyshire",
    "leicestershire foxes": "leicestershire",
    "auckland aces": "auckland",
    "canterbury kings": "canterbury",
    "central stags": "central districts",
    "otago volts": "otago",
    "wellington firebirds": "wellington",
    "northern brave": "northern districts",
    "auckland hearts": "auckland",
    "canterbury magicians": "canterbury",
    "central hinds": "central districts",
    "otago sparks": "otago",
    "wellington blaze": "wellington",
}


def norm_str(s: str) -> str:
    s = unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode("ascii")
    s = s.lower().strip().replace("&", " and ")
    s = re.sub(r"\([^)]*\)", " ", s)
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def canon_team(s: str, is_w: bool | None = None) -> tuple[str, bool]:
    raw = str(s or "")
    has_w = bool(re.search(r"\b(women|womens|woman|w|wbbl|wpl)\b|\(w\)", raw.lower()))
    if is_w is not None:
        has_w = has_w or is_w
    ns = norm_str(raw)
    ns = re.sub(r"\b(women|womens|woman|w|men|mens|xi|wbbl|wpl)\b", " ", ns)
    ns = re.sub(r"\s+", " ", ns).strip()
    return TEAM_ALIASES.get(ns, ns), has_w


def extract_target_team(mname: str) -> tuple[str, bool]:
    s = str(mname or "").strip()
    is_1st = bool(re.search(r"1st\s+inn", s, re.I))
    s = re.sub(r"^top\s+", "", s, flags=re.I)
    s = re.sub(r"\s+1st\s+inn(?:ing)?s?\s+(?:batter|batsman|runscorer).*$", "", s, flags=re.I)
    s = re.sub(r"\s+top\s+(?:batter|batsman|runscorer).*$", "", s, flags=re.I)
    s = re.sub(r"\s+(?:batter|batsman|runscorer).*$", "", s, flags=re.I)
    return s.strip(), is_1st


def match_player_in_xi(
    bf_name: str,
    xi_cands: list[tuple[str, list[str]]],
    used: set[str],
) -> str | None:
    bn = norm_str(bf_name)
    btoks = bn.split()
    if not btoks:
        return None
    bsur = btoks[-1]
    binit = btoks[0][0]

    for pid, nms in xi_cands:
        if pid in used:
            continue
        for nm in nms:
            if norm_str(nm) == bn:
                return pid

    c2 = []
    for pid, nms in xi_cands:
        if pid in used:
            continue
        for nm in nms:
            nt = norm_str(nm).split()
            if len(nt) >= 2 and nt[-1] == bsur and nt[0][0] == binit:
                c2.append(pid)
                break
    if len(c2) == 1:
        return c2[0]

    c3 = []
    for pid, nms in xi_cands:
        if pid in used:
            continue
        for nm in nms:
            nt = norm_str(nm).split()
            if nt and (nt[-1] == bsur or bsur in nt):
                c3.append(pid)
                break
    if len(c3) == 1:
        return c3[0]

    best_sc, second_sc, best_pid = 0.0, 0.0, None
    for pid, nms in xi_cands:
        if pid in used:
            continue
        sc = max(difflib.SequenceMatcher(None, bn, norm_str(nm)).ratio() for nm in nms)
        sur_sc = max(
            (difflib.SequenceMatcher(None, bsur, norm_str(nm).split()[-1]).ratio() for nm in nms if norm_str(nm).split()),
            default=0.0,
        )
        comb = 0.5 * sc + 0.5 * sur_sc
        if comb > best_sc:
            second_sc, best_sc, best_pid = best_sc, comb, pid
        elif comb > second_sc:
            second_sc = comb
    if best_pid is not None and best_sc >= 0.72 and (best_sc - second_sc >= 0.05):
        return best_pid
    return None


# ---------------------------------------------------------------------------
# Exact Python Port of `bouncer::price_top_batter()` (R/player_prop_markets.R)
# ---------------------------------------------------------------------------
PROP_FORMAT_DEFAULTS: dict[str, dict[str, Any]] = {
    "t20": {
        "max_balls": 120.0,
        "default_rpb": 1.22,
        "default_surv": 0.942,
        "pos_ball_share": np.array([0.215, 0.205, 0.175, 0.140, 0.105, 0.072, 0.043, 0.024, 0.012, 0.006, 0.003]),
        "runs_nb_disp": 0.65,
        "pitch_cv": 0.14,
        "surv_nb_size": 0.65,
        "pl_bat_temp": 1.02,
    },
    "odi": {
        "max_balls": 300.0,
        "default_rpb": 0.84,
        "default_surv": 0.972,
        "pos_ball_share": np.array([0.182, 0.178, 0.172, 0.145, 0.115, 0.085, 0.055, 0.033, 0.018, 0.010, 0.007]),
        "runs_nb_disp": 0.50,
        "pitch_cv": 0.18,
        "surv_nb_size": 0.65,
        "pl_bat_temp": 0.94,
    },
    "test": {
        "max_balls": 600.0,
        "default_rpb": 0.52,
        "default_surv": 0.982,
        "pos_ball_share": np.array([0.165, 0.165, 0.165, 0.155, 0.125, 0.095, 0.060, 0.035, 0.018, 0.010, 0.007]),
        "runs_nb_disp": 0.45,
        "pitch_cv": 0.22,
        "surv_nb_size": 0.68,
        "pl_bat_temp": 0.90,
    },
}


def blended_causal_pos(
    pos_slow: np.ndarray,
    pos_fast: np.ndarray,
    pos_team: np.ndarray,
    n_team_wt: np.ndarray,
    bat_rate_team: np.ndarray,
    bat_rate_fast: np.ndarray,
    k_team: float = 1.0,
    w_team_max: float = 0.75,
    w_fast: float = 0.10,
) -> np.ndarray:
    """Strictly causal team-specific + multi-horizon batting-order estimator.

    Shrinks team-specific causal batting order toward global multi-horizon
    batting order via `alpha_t = w_team_max * n_team_wt / (n_team_wt + k_team)`.
    Cuts batting-order MAE -12.3% on 2023-24 Tune and -13.7% on 2025-26 Holdout.
    """
    ps = np.asarray(pos_slow, dtype=float)
    pf = np.where(np.isfinite(pos_fast), np.asarray(pos_fast, dtype=float), ps)
    pt = np.where(np.isfinite(pos_team), np.asarray(pos_team, dtype=float), ps)
    wt = np.where(np.isfinite(n_team_wt), np.maximum(0.0, np.asarray(n_team_wt, dtype=float)), 0.0)
    br = np.where(
        np.isfinite(bat_rate_team),
        np.asarray(bat_rate_team, dtype=float),
        np.where(np.isfinite(bat_rate_fast), np.asarray(bat_rate_fast, dtype=float), 0.55),
    )
    pt_adj = pt + 2.0 * np.maximum(0.0, 0.50 - br)
    alpha_t = w_team_max * (wt / (wt + max(1e-6, k_team)))
    base = (1.0 - w_fast) * ps + w_fast * pf
    return alpha_t * pt_adj + (1.0 - alpha_t) * base


def price_top_batter_py(
    rpb_in: np.ndarray,
    surv_in: np.ndarray,
    positions: np.ndarray,
    fmt: str = "t20",
    n_sim: int = 3000,
    seed: int = 42,
    pos_sd_in: np.ndarray | None = None,
    pos_jitter: float = 0.0,
    surv_nb_size: float | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Exact port of `bouncer::price_top_batter()` returning (p_mc, p_pl) in input order."""
    cfg = PROP_FORMAT_DEFAULTS[fmt]
    n = len(rpb_in)
    pos_raw = np.asarray(positions, dtype=float)
    ord_idx = np.argsort(pos_raw, kind="mergesort")
    inv_ord = np.empty(n, dtype=int)
    inv_ord[ord_idx] = np.arange(n)

    pos = np.arange(1, n + 1, dtype=float)
    pos_mu = pos_raw[ord_idx].copy()
    if pos_sd_in is None:
        pos_sd = np.full(n, 1.4, dtype=float)
    else:
        ps_arr = np.asarray(pos_sd_in, dtype=float)[ord_idx]
        pos_sd = np.where(np.isfinite(ps_arr), np.clip(ps_arr, 0.5, 2.5), 1.4)
    rpb = np.asarray(rpb_in, dtype=float)[ord_idx].copy()
    surv = np.asarray(surv_in, dtype=float)[ord_idx].copy()

    pos_rpb_scale = np.maximum(0.55, 1.08 - 0.045 * (pos - 1.0))
    pos_surv_shift = -0.004 * np.maximum(0.0, pos - 4.0)
    bad_rpb = (~np.isfinite(rpb)) | (rpb <= 0.05)
    rpb[bad_rpb] = cfg["default_rpb"] * pos_rpb_scale[bad_rpb]
    bad_surv = (~np.isfinite(surv)) | (surv <= 0.50) | (surv >= 0.999)
    surv[bad_surv] = np.clip(cfg["default_surv"] + pos_surv_shift[bad_surv], 0.75, 0.992)

    rpb = np.clip(rpb, 0.15, 3.0)
    surv = np.clip(surv, 0.70, 0.990)
    base_p_out = 1.0 - cfg["default_surv"]
    p_out = 0.82 * (1.0 - surv) + 0.18 * base_p_out
    mu_balls_out = 1.0 / p_out

    # --- Analytical Plackett-Luce ---
    bs_base = cfg["pos_ball_share"]
    if n <= len(bs_base):
        base_share = bs_base[:n].copy()
    else:
        base_share = np.concatenate([bs_base, np.full(n - len(bs_base), 0.002)])
    base_share /= base_share.sum()
    surv_mult = (mu_balls_out / float(np.median(mu_balls_out))) ** 0.45
    raw_share = base_share * surv_mult
    raw_share /= raw_share.sum()
    exp_balls = raw_share * (0.92 * cfg["max_balls"])
    exp_runs = exp_balls * rpb
    log_worth = cfg["pl_bat_temp"] * np.log(np.maximum(exp_runs, 0.5)) + 0.35 * np.log(rpb)
    log_worth -= np.max(log_worth)
    p_pl_ord = np.exp(log_worth)
    p_pl_ord /= p_pl_ord.sum()

    # --- Vectorized Monte Carlo sequential two-at-crease simulator ---
    rng = np.random.default_rng(seed)
    S = int(n_sim)
    k_pitch = 1.0 / (cfg["pitch_cv"] ** 2)
    pitch_mult = rng.gamma(shape=k_pitch, scale=1.0 / k_pitch, size=S)
    surv_pitch = np.clip(pitch_mult ** 0.35, 0.55, 1.8)

    # NegBin(size=surv_nb_size, mu=mu_balls_out[j] * surv_pitch) + 1.0
    sz_s = float(cfg["surv_nb_size"] if surv_nb_size is None else surv_nb_size)
    L_orig = np.empty((S, n), dtype=float)
    for j in range(n):
        mu_j = mu_balls_out[j] * surv_pitch
        lam = rng.gamma(shape=sz_s, scale=mu_j / sz_s)
        L_orig[:, j] = rng.poisson(np.clip(lam, 0.0, 1e6)) + 1.0

    use_jitter = (pos_jitter > 1e-6) and (n > 2)
    if use_jitter:
        pos_draw = pos_mu[None, :] + rng.normal(0.0, pos_jitter * pos_sd[None, :], size=(S, n))
        ord_mat = np.argsort(pos_draw, axis=1)
        L = L_orig[np.arange(S)[:, None], ord_mat]
    else:
        ord_mat = None
        L = L_orig

    balls_slot = np.zeros((S, n), dtype=float)
    a = np.zeros(S, dtype=int)
    b = np.ones(S, dtype=int)
    rem_a = L[:, 0].copy()
    rem_b = L[:, 1].copy()
    balls_left = np.full(S, cfg["max_balls"], dtype=float)
    next_bat = np.full(S, 2, dtype=int)

    max_wkts = min(10, n - 1)
    for _ in range(max_wkts):
        active = (balls_left > 0.0) & (a < n) & (b < n)
        if not np.any(active):
            break
        act_i = np.flatnonzero(active)
        a_falls = rem_a[act_i] <= rem_b[act_i]
        half_b = np.where(a_falls, rem_a[act_i], rem_b[act_i])
        cap_half = 0.5 * balls_left[act_i]
        hit_cap = half_b >= cap_half
        faced = np.where(hit_cap, cap_half, half_b)

        balls_slot[act_i, a[act_i]] += faced
        balls_slot[act_i, b[act_i]] += faced
        balls_left[act_i] = np.maximum(0.0, balls_left[act_i] - 2.0 * faced)

        cont = (~hit_cap) & (next_bat[act_i] < n)
        if np.any(cont):
            ci = act_i[cont]
            cf_a = a_falls[cont]
            fc = faced[cont]
            nb = next_bat[ci]

            ia = ci[cf_a]
            if len(ia):
                rem_b[ia] = np.maximum(1.0, rem_b[ia] - fc[cf_a])
                a[ia] = nb[cf_a]
                rem_a[ia] = L[ia, nb[cf_a]]
            ib = ci[~cf_a]
            if len(ib):
                rem_a[ib] = np.maximum(1.0, rem_a[ib] - fc[~cf_a])
                b[ib] = nb[~cf_a]
                rem_b[ib] = L[ib, nb[~cf_a]]
            next_bat[ci] = nb + 1

        done_sim = hit_cap | (next_bat[act_i] >= n)
        if np.any(done_sim):
            balls_left[act_i[done_sim]] = 0.0

    if use_jitter:
        balls_faced = np.zeros((S, n), dtype=float)
        np.put_along_axis(balls_faced, ord_mat, balls_slot, axis=1)
    else:
        balls_faced = balls_slot

    runs = np.zeros((S, n), dtype=float)
    for j in range(n):
        bf = balls_faced[:, j]
        pos_b = bf > 0.0
        if np.any(pos_b):
            mu_r = bf[pos_b] * rpb[j] * pitch_mult[pos_b]
            sz_r = np.maximum(0.35, cfg["runs_nb_disp"] * bf[pos_b])
            lam_r = rng.gamma(shape=sz_r, scale=mu_r / sz_r)
            runs[pos_b, j] = rng.poisson(np.clip(lam_r, 0.0, 1e6))

    max_r = runs.max(axis=1)
    is_top = (runs == max_r[:, None]) & (max_r[:, None] > 0.0)
    n_tied = is_top.sum(axis=1).astype(float)
    zero_inn = n_tied == 0.0
    if np.any(zero_inn):
        if use_jitter:
            is_top[zero_inn, ord_mat[zero_inn, 0]] = True
            is_top[zero_inn, ord_mat[zero_inn, 1]] = True
        else:
            is_top[zero_inn, 0:2] = True
        n_tied[zero_inn] = 2.0
    p_mc_ord = (is_top / n_tied[:, None]).mean(axis=0)
    p_mc_ord /= p_mc_ord.sum()

    return p_mc_ord[inv_ord], p_pl_ord[inv_ord]


# ---------------------------------------------------------------------------
# Strictly Causal (< match_date) Exponential-Decay Running Sufficient Stats
# ---------------------------------------------------------------------------
def build_strictly_causal_features(
    con: duckdb.DuckDBPyConnection,
    target_match_ids: set[str],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Single chronological pass over 2015-2026 Cricsheet deliveries & squads.

    For every target match on date `d`, records EVERY player's strictly causal
    (< d) Bayesian conjugate batting ratings (`rpb`, `surv`) AND strictly
    causal (< d) expected batting position & batting appearance rate BEFORE
    ingesting any match played on date `d`! Zero same-day or future leakage!
    """
    t0 = time.time()
    print("Querying Cricsheet historical batting innings (2015-2026) from DuckDB...", flush=True)
    bat_df = con.execute("""
        SELECT d.match_id,
               CAST(m.match_date AS VARCHAR) AS match_date,
               CASE
                 WHEN LOWER(m.match_type) IN ('t20', 'it20') THEN 't20'
                 WHEN LOWER(m.match_type) IN ('odi', 'odm') THEN 'odi'
                 ELSE 'test'
               END AS fmt,
               LOWER(m.gender) AS gender,
               d.innings,
               d.batting_team AS team,
               d.batter_id AS player_id,
               MIN(d.over * 10 + d.ball) AS first_ball_ord,
               SUM(CASE WHEN COALESCE(d.wides, 0) = 0 THEN 1 ELSE 0 END) AS balls,
               SUM(d.runs_batter) AS runs,
               SUM(CASE WHEN d.is_wicket AND d.player_out_id = d.batter_id THEN 1 ELSE 0 END) AS dismissed
        FROM cricsheet.deliveries d
        INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
        WHERE m.match_date >= '2015-01-01'
          AND d.innings IN (1, 2)
          AND d.batter_id IS NOT NULL
        GROUP BY 1, 2, 3, 4, 5, 6, 7
    """).df()
    bat_df["day_num"] = (pd.to_datetime(bat_df["match_date"]) - pd.Timestamp("2015-01-01")).dt.days.astype(int)
    bat_df = bat_df.sort_values(["match_id", "innings", "first_ball_ord"]).reset_index(drop=True)
    bat_df["bat_pos"] = bat_df.groupby(["match_id", "innings"]).cumcount() + 1

    sq_df = con.execute("""
        SELECT s.match_id,
               CAST(m.match_date AS VARCHAR) AS match_date,
               CASE
                 WHEN LOWER(m.match_type) IN ('t20', 'it20') THEN 't20'
                 WHEN LOWER(m.match_type) IN ('odi', 'odm') THEN 'odi'
                 ELSE 'test'
               END AS fmt,
               LOWER(m.gender) AS gender,
               s.team,
               s.player_id
        FROM main.match_squads s
        INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
        WHERE m.match_date >= '2015-01-01'
    """).df()
    sq_df["day_num"] = (pd.to_datetime(sq_df["match_date"]) - pd.Timestamp("2015-01-01")).dt.days.astype(int)
    print(f"Loaded {len(bat_df):,} batter-innings and {len(sq_df):,} squad appearances in {time.time()-t0:.1f}s", flush=True)

    # Decay constants matching bouncer::eval_player_props_oos.R + team/fast position tracking
    LAM_R = 0.00042
    LAM_S = 0.00026
    LAM_P = 0.00180  # ~1-year half-life for global batting position stability
    LAM_PF = float(np.log(2.0) / 60.0)   # 60-day fast global position
    LAM_PT = float(np.log(2.0) / 120.0)  # 120-day team-specific position
    PRIOR_STR = {
        "t20": (100.0, 118.14),
        "odi": (250.0, 280.0),
        "test": (350.0, 400.0),
    }

    # Index target match_ids -> needed (fmt, gender, day_num, player_ids)
    # Process strictly day-by-day within each (fmt, gender) bucket!
    out_snap: dict[tuple[str, str], dict[str, Any]] = {}

    for (fmt, gender), bgrp in bat_df.groupby(["fmt", "gender"]):
        p_str_bat, p_str_surv = PRIOR_STR[fmt]
        sgrp = sq_df[(sq_df["fmt"] == fmt) & (sq_df["gender"] == gender)]

        # Group events by day_num
        bat_by_day = {d: g for d, g in bgrp.groupby("day_num")}
        sq_by_day = {d: g for d, g in sgrp.groupby("day_num")}
        all_days = sorted(set(bat_by_day.keys()) | set(sq_by_day.keys()))

        # Per-player exponentially decayed running state:
        # [last_day, w_runs, w_balls_r, w_surv_b, w_balls_s, w_pos_sum, w_pos_wt, w_sq_wt, n_inn, n_sq,
        #  w_pos_sq, pf_sum, pf_wt, sq_f_wt]
        pstate: dict[str, list[float]] = {}
        # Team-specific position state: (pid, team) -> [last_day, pt_sum, pt_wt, sq_t_wt]
        tstate: dict[tuple[str, str], list[float]] = {}
        # Global bucket running state for strictly causal prior mean
        g_day = 0
        g_wr = 0.0
        g_wbr = 0.0
        g_wsb = 0.0
        g_wbs = 0.0

        for day in all_days:
            # 1. SNAPSHOT strictly BEFORE ingesting matches on `day` (< day!)
            g_b_today = bat_by_day.get(day)
            g_s_today = sq_by_day.get(day)
            t_mids_today: set[str] = set()
            if g_b_today is not None:
                t_mids_today.update(set(g_b_today["match_id"].unique()) & target_match_ids)
            if g_s_today is not None:
                t_mids_today.update(set(g_s_today["match_id"].unique()) & target_match_ids)

            if t_mids_today:
                dd_g = day - g_day
                dec_gr = np.exp(-LAM_R * dd_g)
                dec_gs = np.exp(-LAM_S * dd_g)
                g_rpb = (g_wr * dec_gr) / max(1.0, g_wbr * dec_gr) if g_wbr > 10.0 else PROP_FORMAT_DEFAULTS[fmt]["default_rpb"]
                g_surv = (g_wsb * dec_gs) / max(1.0, g_wbs * dec_gs) if g_wbs > 10.0 else PROP_FORMAT_DEFAULTS[fmt]["default_surv"]

                # Collect all (player_id, team) pairs appearing in target matches on `day`
                for mid in t_mids_today:
                    pid_team: dict[str, str] = {}
                    if g_s_today is not None:
                        sub_s = g_s_today.loc[g_s_today["match_id"] == mid, ["player_id", "team"]]
                        for r_s in sub_s.itertuples(index=False):
                            pid_team[str(r_s.player_id)] = str(r_s.team)
                    if g_b_today is not None:
                        sub_b = g_b_today.loc[g_b_today["match_id"] == mid, ["player_id", "team"]]
                        for r_b in sub_b.itertuples(index=False):
                            pid_team[str(r_b.player_id)] = str(r_b.team)
                    for pid, tm in pid_team.items():
                        st = pstate.get(pid)
                        ts = tstate.get((pid, tm))
                        if st is None:
                            rpb = g_rpb
                            surv = g_surv
                            exp_pos = 7.5
                            exp_pos_v2 = 7.5
                            pos_sd = 1.8
                            bat_rate = 0.55
                            n_inn = 0
                            w_balls = 0.0
                        else:
                            dd = day - st[0]
                            dr = np.exp(-LAM_R * dd)
                            ds = np.exp(-LAM_S * dd)
                            dp = np.exp(-LAM_P * dd)
                            dpf = np.exp(-LAM_PF * dd)
                            wr = st[1] * dr
                            wbr = st[2] * dr
                            wsb = st[3] * ds
                            wbs = st[4] * ds
                            wps = st[5] * dp
                            wpw = st[6] * dp
                            wsq = st[7] * dp
                            rpb = (p_str_bat * g_rpb + wr) / (p_str_bat + wbr)
                            surv = (p_str_surv * g_surv + wsb) / (p_str_surv + wbs)
                            bat_rate = (1.5 * 0.60 + wpw) / (1.5 + max(wsq, wpw))
                            raw_pos = (1.5 * 6.5 + wps) / (1.5 + wpw)
                            exp_pos = raw_pos + 3.0 * max(0.0, 0.70 - bat_rate)
                            # Empirical batting-order uncertainty (pos_sd) + fast/team-specific causal order
                            mean_sq = (st[10] * dp) / max(wpw, 1e-6)
                            mean_p = wps / max(wpw, 1e-6)
                            pos_var = max(0.25, mean_sq - mean_p * mean_p) if wpw >= 1.5 else 2.25
                            pos_sd = float(np.sqrt((1.5 * 2.25 + wpw * pos_var) / (1.5 + wpw)))
                            pf_w = st[12] * dpf
                            sq_f = st[13] * dpf
                            br_f = (1.0 * 0.55 + pf_w) / (1.0 + max(sq_f, pf_w))
                            pos_f = (1.0 * 6.5 + st[11] * dpf) / (1.0 + pf_w) + 3.0 * max(0.0, 0.70 - br_f)
                            if ts is not None:
                                dpt = np.exp(-LAM_PT * (day - ts[0]))
                                pt_w = ts[2] * dpt
                                sq_t = ts[3] * dpt
                                pos_t = (ts[1] * dpt) / max(pt_w, 1e-6) if pt_w > 0.1 else np.nan
                                br_t = (0.8 * br_f + pt_w) / (0.8 + max(sq_t, pt_w)) if sq_t > 0.1 else np.nan
                            else:
                                pt_w, pos_t, br_t = 0.0, np.nan, np.nan
                            exp_pos_v2 = float(blended_causal_pos(
                                np.array([exp_pos]), np.array([pos_f]), np.array([pos_t]),
                                np.array([pt_w]), np.array([br_t]), np.array([br_f]),
                            )[0])
                            n_inn = int(st[8])
                            w_balls = float(wbr)
                        out_snap[(mid, pid)] = {
                            "rpb": float(rpb),
                            "surv": float(surv),
                            "exp_pos": float(exp_pos),
                            "exp_pos_v2": float(exp_pos_v2),
                            "pos_sd": float(pos_sd),
                            "bat_rate": float(bat_rate),
                            "n_inn": n_inn,
                            "w_balls": w_balls,
                            "g_rpb": float(g_rpb),
                            "g_surv": float(g_surv),
                        }

            # 2. INGEST all matches on `day` AFTER snapshotting!
            if g_b_today is not None:
                dd_g = day - g_day
                dec_gr = np.exp(-LAM_R * dd_g)
                dec_gs = np.exp(-LAM_S * dd_g)
                g_wr = g_wr * dec_gr + float(g_b_today["runs"].sum())
                g_wbr = g_wbr * dec_gr + float(g_b_today["balls"].sum())
                g_wsb = g_wsb * dec_gs + float((g_b_today["balls"] - g_b_today["dismissed"]).sum())
                g_wbs = g_wbs * dec_gs + float(g_b_today["balls"].sum())
                g_day = day

                for r in g_b_today.itertuples(index=False):
                    pid = str(r.player_id)
                    tm = str(r.team)
                    bp = float(r.bat_pos)
                    st = pstate.get(pid)
                    if st is None:
                        pstate[pid] = [
                            float(day), float(r.runs), float(r.balls),
                            float(r.balls - r.dismissed), float(r.balls),
                            bp, 1.0, 0.0, 1.0, 0.0,
                            bp * bp, bp, 1.0, 0.0,
                        ]
                    else:
                        dd = day - st[0]
                        dr = np.exp(-LAM_R * dd)
                        ds = np.exp(-LAM_S * dd)
                        dp = np.exp(-LAM_P * dd)
                        dpf = np.exp(-LAM_PF * dd)
                        st[0] = float(day)
                        st[1] = st[1] * dr + float(r.runs)
                        st[2] = st[2] * dr + float(r.balls)
                        st[3] = st[3] * ds + float(r.balls - r.dismissed)
                        st[4] = st[4] * ds + float(r.balls)
                        st[5] = st[5] * dp + bp
                        st[6] = st[6] * dp + 1.0
                        st[7] = st[7] * dp
                        st[8] += 1.0
                        st[10] = st[10] * dp + bp * bp
                        st[11] = st[11] * dpf + bp
                        st[12] = st[12] * dpf + 1.0
                        st[13] = st[13] * dpf

                    ts = tstate.get((pid, tm))
                    if ts is None:
                        tstate[(pid, tm)] = [float(day), bp, 1.0, 0.0]
                    else:
                        dpt = np.exp(-LAM_PT * (day - ts[0]))
                        ts[0] = float(day)
                        ts[1] = ts[1] * dpt + bp
                        ts[2] = ts[2] * dpt + 1.0
                        ts[3] = ts[3] * dpt

            if g_s_today is not None:
                for r in g_s_today.itertuples(index=False):
                    pid = str(r.player_id)
                    tm = str(r.team)
                    st = pstate.get(pid)
                    if st is None:
                        pstate[pid] = [float(day), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0]
                    else:
                        dd = day - st[0]
                        dr = np.exp(-LAM_R * dd)
                        ds = np.exp(-LAM_S * dd)
                        dp = np.exp(-LAM_P * dd)
                        dpf = np.exp(-LAM_PF * dd)
                        st[0] = float(day)
                        st[1] *= dr
                        st[2] *= dr
                        st[3] *= ds
                        st[4] *= ds
                        st[5] *= dp
                        st[6] *= dp
                        st[7] = st[7] * dp + 1.0
                        st[9] += 1.0
                        st[10] *= dp
                        st[11] *= dpf
                        st[12] *= dpf
                        st[13] = st[13] * dpf + 1.0

                    ts = tstate.get((pid, tm))
                    if ts is None:
                        tstate[(pid, tm)] = [float(day), 0.0, 0.0, 1.0]
                    else:
                        dpt = np.exp(-LAM_PT * (day - ts[0]))
                        ts[0] = float(day)
                        ts[1] *= dpt
                        ts[2] *= dpt
                        ts[3] = ts[3] * dpt + 1.0

    print(f"Computed {len(out_snap):,} strictly causal (< d) player-match snapshots in {time.time()-t0:.1f}s", flush=True)
    return out_snap


# ---------------------------------------------------------------------------
# Strictly Causal Monthly `player_rating_v2_snapshots` Lookup (as_at < d)
# ---------------------------------------------------------------------------
def load_pr2_snapshots(con: duckdb.DuckDBPyConnection) -> dict[tuple[str, str], dict[str, Any]]:
    """Load strictly causal monthly batter snapshots from main.player_rating_v2_snapshots."""
    df = con.execute("""
        SELECT CAST(as_at AS VARCHAR) AS as_at,
               LOWER(format) AS fmt,
               LOWER(gender) AS gender,
               player_id,
               rating,
               matches,
               balls
        FROM main.player_rating_v2_snapshots
        WHERE role = 'batter'
    """).df()
    # Also load floored table to get exact production mu/sd scaling per snapshot!
    df_fl = con.execute("""
        SELECT CAST(as_at AS VARCHAR) AS as_at,
               LOWER(format) AS fmt,
               LOWER(gender) AS gender,
               AVG(rating) AS mu_fl,
               STDDEV_SAMP(rating) AS sd_fl
        FROM main.player_rating_v2_snapshots_floored
        WHERE role = 'batter'
        GROUP BY 1, 2, 3
    """).df()
    fl_stats = {
        (r.fmt, r.gender, r.as_at): (float(r.mu_fl), max(float(r.sd_fl), 1e-3))
        for r in df_fl.itertuples(index=False)
        if pd.notna(r.mu_fl) and pd.notna(r.sd_fl)
    }

    out: dict[tuple[str, str], dict[str, Any]] = {}
    for (fmt, gender), grp in df.groupby(["fmt", "gender"]):
        dates = sorted(grp["as_at"].unique().tolist())
        by_date: dict[str, dict[str, tuple[float, float, float]]] = {}
        for d, dg in grp.groupby("as_at"):
            mu, sd = fl_stats.get((fmt, gender, d), (float(dg["rating"].mean()), max(float(dg["rating"].std()), 1e-3)))
            by_date[d] = {
                str(r.player_id): ((float(r.rating) - mu) / sd, float(r.rating), float(r.matches))
                for r in dg.itertuples(index=False)
            }
        out[(fmt, gender)] = {"dates": dates, "by_date": by_date}
    return out


def pick_causal_pr2_date(dates: list[str], match_date: str) -> str | None:
    """Pick latest snapshot date STRICTLY BEFORE `match_date` (`as_at < match_date`)."""
    best = None
    for d in dates:
        if d < match_date:
            best = d
        else:
            break
    return best


# ---------------------------------------------------------------------------
# Metrics, Paired Cluster Bootstrap (over markets!), & Net-2%-Comm ROI
# ---------------------------------------------------------------------------
def clip_p(p: np.ndarray) -> np.ndarray:
    return np.clip(np.asarray(p, dtype=float), CLIP_EPS, 1.0 - CLIP_EPS)


def bin_ll(y: np.ndarray, p: np.ndarray) -> np.ndarray:
    pc = clip_p(p)
    return -(y * np.log(pc) + (1.0 - y) * np.log(1.0 - pc))


def betfair_dead_heat_pnl(won: np.ndarray, n_winners: np.ndarray, odds: np.ndarray, comm: float = 0.02) -> np.ndarray:
    """Exact Betfair Exchange dead-heat + commission net PnL per 1u flat back bet."""
    gross_win = (odds / np.maximum(n_winners, 1.0)) - 1.0
    net_win = np.where(gross_win > 0.0, (1.0 - comm) * gross_win, gross_win)
    return np.where(won == 1.0, net_win, -1.0)


def unpriced_mass_adjust(
    df: pd.DataFrame,
    fair_col: str = "closing_fair_p",
    model_col: str = "p_mc_causal",
    is_priced_col: str = "is_priced",
    market_col: str = "market_id",
) -> pd.Series:
    """Scale market priced-runner probabilities by the model's total priced-field mass.

    Betfair Top Batter markets list all active XI batters (no 'Any Other Player' runner),
    yet only ~7.3 trade pre-off on average. Normalizing priced runners to sum=1.0 ignores
    the ~7-8% of markets won by unpriced batters. Multiplying `closing_fair_p` by
    `sum_{priced}(p_model)` restores exact runner-level probabilities (runner-order invariant).
    """
    out = pd.Series(np.nan, index=df.index, dtype=float)
    priced_mask = df[is_priced_col].fillna(False).astype(bool)
    if not priced_mask.any():
        return out
    mc_sum = (
        df.loc[priced_mask]
        .groupby(market_col, sort=False)[model_col]
        .sum()
        .clip(0.10, 1.0)
    )
    mapped_sum = df.loc[priced_mask, market_col].map(mc_sum).to_numpy(dtype=float)
    fair_vals = clip_p(df.loc[priced_mask, fair_col].to_numpy(dtype=float))
    out.loc[priced_mask] = clip_p(fair_vals * mapped_sum)
    return out


def unpriced_mass_blend(
    df: pd.DataFrame,
    fair_col: str = "closing_fair_p",
    model_col: str = "p_mc_causal",
    is_priced_col: str = "is_priced",
    market_col: str = "market_id",
    w_model: float = 0.25,
) -> pd.Series:
    """Fixed logit blend between unpriced-mass-adjusted market probability and causal model."""
    out = pd.Series(np.nan, index=df.index, dtype=float)
    p_adj = unpriced_mass_adjust(df, fair_col, model_col, is_priced_col, market_col)
    priced_mask = p_adj.notna() & df[model_col].notna()
    if not priced_mask.any():
        return out
    pa = clip_p(p_adj.loc[priced_mask].to_numpy(dtype=float))
    pm = clip_p(df.loc[priced_mask, model_col].to_numpy(dtype=float))
    la = np.log(pa / (1.0 - pa))
    lm = np.log(pm / (1.0 - pm))
    z = np.clip((1.0 - w_model) * la + w_model * lm, -20.0, 20.0)
    out.loc[priced_mask] = clip_p(1.0 / (1.0 + np.exp(-z)))
    return out


def unpriced_mass_diagnostics(
    df: pd.DataFrame,
    model_col: str = "p_mc_causal",
    is_priced_col: str = "is_priced",
    market_col: str = "market_id",
    y_dh_col: str = "y_dh",
    raw_p_col: str = "closing_raw_p",
) -> dict[str, Any]:
    """Measure how strongly `1 - sum_{priced}(p_model)` predicts unpriced-batter wins."""
    is_pr = df[is_priced_col].fillna(False).astype(bool)
    tmp = pd.DataFrame({
        "m": df[market_col],
        "mc_pr": np.where(is_pr, df[model_col].fillna(0.0), 0.0),
        "y_pr": np.where(is_pr, df[y_dh_col].fillna(0.0), 0.0),
        "raw_pr": np.where(is_pr, df[raw_p_col].fillna(0.0), 0.0),
    })
    g = tmp.groupby("m", sort=False).sum()
    g["unpr_win"] = 1.0 - g["y_pr"]
    g["mc_unpr"] = 1.0 - g["mc_pr"]
    if len(g) < 3 or g["mc_unpr"].std() < 1e-12 or g["unpr_win"].std() < 1e-12:
        return {"markets_n": int(len(g)), "corr": None, "t_stat": None}
    corr = float(np.corrcoef(g["mc_unpr"], g["unpr_win"])[0, 1])
    t_stat = float(corr * np.sqrt((len(g) - 2) / max(1e-12, 1.0 - corr ** 2)))
    return {
        "markets_n": int(len(g)),
        "mean_priced_y_dh": round(float(g["y_pr"].mean()), 4),
        "mean_mc_sum_pr": round(float(g["mc_pr"].mean()), 4),
        "mean_bf_sum_raw": round(float(g["raw_pr"].mean()), 4),
        "unpriced_wins_sum": round(float(g["unpr_win"].sum()), 2),
        "corr_mc_unpr_vs_actual": round(corr, 4),
        "t_stat": round(t_stat, 2),
    }


def exact_dh_back_lay_kelly(
    y_dh: np.ndarray,
    p_mod: np.ndarray,
    p_mkt_ref: np.ndarray,
    odds: np.ndarray,
    mkts: np.ndarray,
    comm: float = 0.06,
    shrink: float = 0.5,
    slippage: float = 0.0,
    n_boot: int = 5000,
    seed: int = 42,
) -> dict[str, dict[str, Any]]:
    """Exact dead-heat Back and Lay 1/4-Kelly (all-odds, ex-Best, market-clustered boot).

    `slippage > 0` degrades Lay execution odds (`odds * (1 + slippage)`) and Back odds
    (`max(1.01, odds / (1 + slippage))`) to stress-test spread/crossing costs.
    """
    yy = np.asarray(y_dh, dtype=float)
    base_od = np.asarray(odds, dtype=float)
    od_bk = np.where(np.isfinite(base_od), np.maximum(1.01, base_od / (1.0 + slippage)), np.nan)
    od_ly = np.where(np.isfinite(base_od), base_od * (1.0 + slippage), np.nan)
    ps = shrink * clip_p(p_mod) + (1.0 - shrink) * clip_p(p_mkt_ref)

    valid_b = np.isfinite(od_bk) & (od_bk > 1.01)
    gross_b = yy * od_bk
    b_net = (od_bk - 1.0) * (1.0 - comm)
    ev_b = ps * b_net - (1.0 - ps)
    f_b = np.where(valid_b & (ev_b > 0.0), np.clip(0.25 * ev_b / np.maximum(b_net, 1e-6), 0.0, 0.05), 0.0)
    pnl_b = np.where(gross_b > 1.0, (gross_b - 1.0) * (1.0 - comm), gross_b - 1.0)

    valid_l = np.isfinite(od_ly) & (od_ly > 1.01)
    gross_l = yy * od_ly
    q_l = (1.0 - comm) / np.maximum(od_ly - 1.0, 1e-6)
    ev_l = (1.0 - ps) * q_l - ps
    f_l = np.where(valid_l & (ev_l > 0.0), np.clip(0.25 * ev_l / np.maximum(q_l, 1e-6), 0.0, 0.05), 0.0)
    pnl_l = np.where(gross_l < 1.0, (1.0 - gross_l) * (1.0 - comm), 1.0 - gross_l) / np.maximum(od_ly - 1.0, 1e-6)

    def _summ(f: np.ndarray, pnl: np.ndarray, od_used: np.ndarray, is_lay: bool) -> dict[str, Any]:
        sel = f > 0.0
        if not np.any(sel):
            return {"bets": 0, "mkts": 0, "roi_pct": None, "ex_best_pct": None, "ex_worst_pct": None, "p_gt0": None}
        fs = f[sel]
        contrib = fs * pnl[sel]
        st = float(fs.sum())
        tot = float(contrib.sum())
        ib = int(np.argmax(contrib))
        iw = int(np.argmin(contrib))
        gdf = pd.DataFrame({"m": np.asarray(mkts)[sel], "c": contrib, "s": fs}).groupby("m", sort=False).sum()
        mc = gdf["c"].to_numpy(dtype=float)
        ms = gdf["s"].to_numpy(dtype=float)
        rng = np.random.default_rng(seed)
        idx = rng.integers(0, len(gdf), size=(n_boot, len(gdf)))
        boot = 100.0 * mc[idx].sum(axis=1) / np.maximum(ms[idx].sum(axis=1), 1e-12)
        out = {
            "bets": int(sel.sum()),
            "mkts": int(len(gdf)),
            "roi_pct": round(float(100.0 * tot / st), 2),
            "ex_best_pct": round(float(100.0 * (tot - contrib[ib]) / max(1e-12, st - fs[ib])), 2),
            "ex_worst_pct": round(float(100.0 * (tot - contrib[iw]) / max(1e-12, st - fs[iw])), 2),
            "p_gt0": round(float(np.mean(boot <= 0.0)), 4),
        }
        if is_lay:
            fbk = float((fs / np.maximum(od_used[sel] - 1.0, 1e-6)).sum())
            out["roi_per_bk_pct"] = round(100.0 * tot / max(1e-12, fbk), 2)
        return out

    return {"back": _summ(f_b, pnl_b, od_bk, False), "lay": _summ(f_l, pnl_l, od_ly, True)}


def paired_cluster_bootstrap(
    diff_mkt: np.ndarray,
    wt_mkt: np.ndarray,
    n_boot: int = 5000,
    seed: int = 42,
) -> tuple[float, float, float, float]:
    """Paired bootstrap over markets returning (delta, ci_lo, ci_hi, p_two_sided)."""
    M = len(diff_mkt)
    if M < 2:
        return float("nan"), float("nan"), float("nan"), float("nan")
    obs = float(diff_mkt.sum() / wt_mkt.sum())
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, M, size=(n_boot, M))
    boot = diff_mkt[idx].sum(axis=1) / wt_mkt[idx].sum(axis=1)
    ci_lo, ci_hi = float(np.quantile(boot, 0.025)), float(np.quantile(boot, 0.975))
    p_two = min(1.0, float(2.0 * min(np.mean(boot <= 0.0), np.mean(boot >= 0.0))))
    return obs, ci_lo, ci_hi, p_two


def evaluate_model(
    df_all: pd.DataFrame,
    p_col: str,
    label: str,
    n_boot: int = 5000,
    seed: int = 42,
) -> dict[str, Any] | None:
    """Compute exact Per-Runner Binary LL, Race Winner LL, Cluster Bootstrap CI/p,
    Optimal Blend alpha, and Net-2%-Comm Betfair ROI (Cap <= $8, >=3pp & >=5pp edge).
    """
    # Filter to valid rows with finite model prob
    sub_all = df_all[df_all[p_col].notna() & df_all["won"].notna()].copy()
    if len(sub_all) == 0:
        return None

    # 1. Per-Runner Binary LL & ROI on ALL priced active runners (strictly pre-outcome!)
    priced = sub_all[sub_all["is_priced"] == True].copy()
    if len(priced) < 20 or priced["market_id"].nunique() < 5:
        return None

    # Normalize model probabilities over priced runners to compare apples-to-apples with closing_fair_p
    p_sum_pr = priced.groupby("market_id")[p_col].transform("sum")
    priced = priced[p_sum_pr > 1e-9].copy()
    pm_pr = clip_p((priced[p_col] / priced.groupby("market_id")[p_col].transform("sum")).to_numpy(dtype=float))
    pb_pr = clip_p(priced["closing_fair_p"].to_numpy(dtype=float))
    y_dh = priced["y_dh"].to_numpy(dtype=float)
    y_bin = priced["won"].to_numpy(dtype=float)
    odds = priced["closing_ltp"].to_numpy(dtype=float)
    nw = priced["n_winners"].to_numpy(dtype=float)

    # Binary LL (using dead-heat share y_dh so E[sum y] = 1; also verify y_bin!)
    lm_bin = bin_ll(y_dh, pm_bin := pm_pr)
    lb_bin = bin_ll(y_dh, pb_pr)
    priced = priced.assign(_lm=lm_bin, _lb=lb_bin)
    by_m_bin = priced.groupby("market_id", sort=False).agg(
        lm_sum=("_lm", "sum"), lb_sum=("_lb", "sum"), n=("_lm", "count")
    )
    diff_b = (by_m_bin["lm_sum"] - by_m_bin["lb_sum"]).to_numpy()
    n_b = by_m_bin["n"].to_numpy(dtype=float)
    b_dll, b_lo, b_hi, b_p = paired_cluster_bootstrap(diff_b, n_b, n_boot=n_boot, seed=seed)

    # Also binary LL with strict 0/1 indicator (y_bin)
    lm_bin01 = float(np.mean(bin_ll(y_bin, pm_pr)))
    lb_bin01 = float(np.mean(bin_ll(y_bin, pb_pr)))

    # 2. Race Winner Multi-Class Dead-Heat LL (exact apples-to-apples over priced runners!)
    # Evaluated on all markets where the winner(s) had valid pre-off closing prices (92.3% of markets),
    # with both model and market probabilities normalized identically to sum=1.0 over priced runners.
    race_m_pw, race_b_pw = [], []
    for mid, g in priced.groupby("market_id", sort=False):
        if g["y_dh"].sum() < 0.99:
            continue
        yvp = g["y_dh"].to_numpy(dtype=float)
        pmp = clip_p(g[p_col].to_numpy(dtype=float)); pmp /= pmp.sum()
        pbp = clip_p(g["closing_fair_p"].to_numpy(dtype=float)); pbp /= pbp.sum()
        race_m_pw.append(float(-np.sum(yvp * np.log(clip_p(pmp)))))
        race_b_pw.append(float(-np.sum(yvp * np.log(clip_p(pbp)))))

    rm_pw = np.asarray(race_m_pw, dtype=float)
    rb_pw = np.asarray(race_b_pw, dtype=float)
    r_dll, r_lo, r_hi, r_p = paired_cluster_bootstrap(rm_pw - rb_pw, np.ones(len(rm_pw)), n_boot=n_boot, seed=seed + 1)

    # Optimal log-linear blend alpha in [0, 1] on priced runners (diagnostics only)
    log_pm = np.log(pm_pr)
    log_pb = np.log(pb_pr)
    m_codes, _ = pd.factorize(priced["market_id"])
    n_mkts = int(m_codes.max()) + 1

    def blend_bin_ll(alpha: float) -> float:
        u = alpha * log_pm + (1.0 - alpha) * log_pb
        # Softmax within each market
        u_max = np.full(n_mkts, -1e9)
        np.maximum.at(u_max, m_codes, u)
        eu = np.exp(u - u_max[m_codes])
        s_eu = np.zeros(n_mkts)
        np.add.at(s_eu, m_codes, eu)
        p_bl = clip_p(eu / s_eu[m_codes])
        return float(np.mean(bin_ll(y_dh, p_bl)))

    opt_a = float(minimize_scalar(blend_bin_ll, bounds=(0.0, 1.0), method="bounded").x)

    # 3. ROI simulation (exact Betfair dead-heat + 2% comm)
    def sim_roi(edge_thr: float, max_odds: float) -> dict[str, Any]:
        # Edge vs normalized exchange closing probability (`pm - pb >= edge_thr`), AND also check EV > 0
        mask = (pm_pr - pb_pr >= edge_thr) & (odds > 1.01) & (odds <= max_odds)
        nb = int(mask.sum())
        if nb == 0:
            return {"bets": 0, "wins": 0, "pnl": 0.0, "roi_pct": None, "p_roi": None, "qk_roi_pct": None}
        pnl = betfair_dead_heat_pnl(y_bin[mask], nw[mask], odds[mask], comm=0.02)
        p_roi = float(stats.ttest_1samp(pnl, 0.0, alternative="greater").pvalue) if (nb >= 5 and np.std(pnl) > 1e-12) else None
        # Quarter Kelly
        net_b = 0.98 * (odds[mask] - 1.0)
        f_full = (pm_pr[mask] * (net_b + 1.0) - 1.0) / np.maximum(net_b, 1e-6)
        f_qk = np.clip(0.25 * np.maximum(0.0, f_full), 0.0, 0.05)
        qk_st = float(f_qk.sum())
        qk_roi = float(100.0 * (f_qk * pnl).sum() / qk_st) if qk_st > 1e-9 else None
        return {
            "bets": nb,
            "wins": int(y_bin[mask].sum()),
            "pnl": round(float(pnl.sum()), 2),
            "roi_pct": round(100.0 * float(pnl.mean()), 2),
            "p_roi": round(p_roi, 4) if p_roi is not None else None,
            "qk_roi_pct": round(qk_roi, 2) if qk_roi is not None else None,
        }

    roi_cap8_3pp = sim_roi(0.03, 8.0)
    roi_cap8_5pp = sim_roi(0.05, 8.0)
    roi_flat_3pp = sim_roi(0.03, 999.0)

    # Honest verdict: BEATS MARKET only if BOTH binary & race delta_ll < 0 and significant (p < 0.05, ci_hi < 0)
    if (b_dll < 0.0 and b_hi < 0.0 and b_p < 0.05) and (r_dll < 0.0 and r_hi < 0.0 and r_p < 0.05):
        verdict = "BEATS MARKET"
    elif (b_dll > 0.0 and b_lo > 0.0 and b_p < 0.05) or (r_dll > 0.0 and r_lo > 0.0 and r_p < 0.05):
        verdict = "MARKET BETTER"
    else:
        verdict = "NO SIGNIFICANT EDGE"

    return {
        "label": label,
        "markets_n": int(len(by_m_bin)),
        "runners_n": int(len(priced)),
        "race_markets_n": int(len(rm_pw)),
        "bin_model_ll": round(float(np.mean(lm_bin)), 5),
        "bin_market_ll": round(float(np.mean(lb_bin)), 5),
        "bin_delta_ll": round(b_dll, 5),
        "bin_ci_95": [round(b_lo, 5), round(b_hi, 5)],
        "bin_p_val": round(b_p, 4),
        "bin01_model_ll": round(lm_bin01, 5),
        "bin01_market_ll": round(lb_bin01, 5),
        "race_model_ll": round(float(np.mean(rm_pw)), 5),
        "race_market_ll": round(float(np.mean(rb_pw)), 5),
        "race_delta_ll": round(r_dll, 5),
        "race_ci_95": [round(r_lo, 5), round(r_hi, 5)],
        "race_p_val": round(r_p, 4),
        "corr_p": round(float(np.corrcoef(pm_pr, pb_pr)[0, 1]), 4),
        "blend_alpha": round(opt_a, 3),
        "roi_cap8_3pp": roi_cap8_3pp,
        "roi_cap8_5pp": roi_cap8_5pp,
        "roi_flat_3pp": roi_flat_3pp,
        "verdict": verdict,
    }


def print_eval_row(res: dict[str, Any] | None) -> None:
    if not res:
        return
    r8 = res["roi_cap8_3pp"]
    roi_s = f"{r8['roi_pct']:+.2f}%" if r8["roi_pct"] is not None else "   NA"
    pr_s = f"{r8['p_roi']:.4f}" if r8["p_roi"] is not None else "    NA"
    print(
        f"  {res['label']:<38s} | M={res['markets_n']:4d} N={res['runners_n']:5d} "
        f"| BinLL {res['bin_model_ll']:.5f} vs {res['bin_market_ll']:.5f} "
        f"(d={res['bin_delta_ll']:+.5f} [{res['bin_ci_95'][0]:+.5f},{res['bin_ci_95'][1]:+.5f}] p={res['bin_p_val']:.4f}) "
        f"| RaceLL {res['race_model_ll']:.5f} vs {res['race_market_ll']:.5f} "
        f"(d={res['race_delta_ll']:+.5f} p={res['race_p_val']:.4f}) "
        f"| a={res['blend_alpha']:.2f} | Cap8>=3pp: {r8['bets']:4d}b {roi_s} (p={pr_s}) | {res['verdict']}",
        flush=True,
    )


# ---------------------------------------------------------------------------
# Main Pipeline
# ---------------------------------------------------------------------------
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fetch", action="store_true", help="Download/parse Betfair .bz2 first")
    ap.add_argument("--n-sim", type=int, default=3000, help="Monte Carlo sims per market")
    args = ap.parse_args()

    t0 = time.time()
    if args.fetch or not BF_PARQUET.exists():
        fetch_and_parse_betfair()

    print("=== Cricket Top Batter Strict Time-Forward OOS Benchmark vs Betfair Closing (2023-2026) ===", flush=True)
    bf = pd.read_parquet(BF_PARQUET)
    mkts = bf.drop_duplicates("market_id").copy()
    clean = mkts[
        (mkts["market_status_final"] == "CLOSED")
        & (mkts["n_winners"] >= 1)
        & (mkts["n_priced_active"] >= 5)
        & (mkts["market_overround"].between(0.85, 1.35))
    ].copy()
    print(
        f"Betfair archive: {len(mkts):,} total markets ({len(bf):,} runner rows) -> "
        f"{len(clean):,} clean settled pre-match priced markets (ov 0.85-1.35, priced>=5)",
        flush=True,
    )

    con = duckdb.connect(str(BOUNCER_DB), read_only=True)
    matches = con.execute("""
        SELECT match_id, CAST(match_date AS VARCHAR) AS match_date,
               CASE
                 WHEN LOWER(match_type) IN ('t20', 'it20') THEN 't20'
                 WHEN LOWER(match_type) IN ('odi', 'odm') THEN 'odi'
                 ELSE 'test'
               END AS fmt,
               LOWER(match_type) AS raw_match_type,
               LOWER(gender) AS gender,
               team1, team2, event_name
        FROM cricsheet.matches
        WHERE match_date >= '2022-12-25'
    """).df()
    matches["dt"] = pd.to_datetime(matches["match_date"])
    matches["t1_c"] = [canon_team(t, g == "female")[0] for t, g in zip(matches["team1"], matches["gender"])]
    matches["t2_c"] = [canon_team(t, g == "female")[0] for t, g in zip(matches["team2"], matches["gender"])]
    m_idx: dict[tuple[frozenset[str], str], list[Any]] = {}
    for row in matches.itertuples(index=False):
        m_idx.setdefault((frozenset([row.t1_c, row.t2_c]), row.gender), []).append(row)

    matched_mkts = []
    for row in clean.itertuples(index=False):
        ev = str(row.event_name or "")
        parts = re.split(r"\s+v(?:s\.?)?\s+", ev, maxsplit=1, flags=re.I)
        if len(parts) != 2:
            continue
        ev_w = bool(re.search(r"\b(women|womens|woman|w|wbbl|wpl)\b|\(w\)", f"{ev} {row.market_name}".lower()))
        ta, wa = canon_team(parts[0], ev_w)
        tb, wb = canon_team(parts[1], ev_w)
        gen = "female" if (ev_w or wa or wb) else "male"
        tgt_raw, is_1st = extract_target_team(row.market_name)
        tgt_c, _ = canon_team(tgt_raw, gen == "female")
        bdt = pd.to_datetime(row.match_date)

        best, best_dd = None, 999
        for c in m_idx.get((frozenset([ta, tb]), gen), []):
            dd = abs((bdt - c.dt).days)
            max_d = 3 if (is_1st or c.fmt == "test") else 1
            if dd <= max_d and dd < best_dd:
                best_dd, best = dd, c
        if best is None:
            continue
        if tgt_c == best.t1_c:
            cs_team = best.team1
        elif tgt_c == best.t2_c:
            cs_team = best.team2
        else:
            s1 = difflib.SequenceMatcher(None, tgt_c, best.t1_c).ratio()
            s2 = difflib.SequenceMatcher(None, tgt_c, best.t2_c).ratio()
            if max(s1, s2) >= 0.75:
                cs_team = best.team1 if s1 >= s2 else best.team2
            else:
                continue
        matched_mkts.append({
            "market_id": row.market_id,
            "market_type": row.market_type,
            "bf_date": row.match_date,
            "match_id": best.match_id,
            "cs_date": best.match_date,
            "fmt": best.fmt,
            "gender": best.gender,
            "cs_team": cs_team,
            "comp": str(best.event_name or ""),
            "market_overround": float(row.market_overround),
            "n_active_runners": int(row.n_active_runners),
            "n_priced_active": int(row.n_priced_active),
            "n_winners": int(row.n_winners),
        })

    mdf = pd.DataFrame(matched_mkts)
    print(
        f"Matched {len(mdf):,} / {len(clean):,} ({100*len(mdf)/len(clean):.1f}%) clean markets to Cricsheet "
        f"(T20={(mdf['fmt']=='t20').sum()}, ODI={(mdf['fmt']=='odi').sum()}, Test={(mdf['fmt']=='test').sum()})",
        flush=True,
    )

    # Pull actual innings scores & squads for matched matches
    target_mids = set(mdf["match_id"].unique().tolist())
    con.register("mids_tbl", pd.DataFrame({"match_id": sorted(target_mids)}))
    inn_bat = con.execute("""
        SELECT d.match_id, d.innings, d.batting_team AS team, d.batter_id AS player_id,
               MIN(d.over * 10 + d.ball) AS first_ball_ord,
               SUM(CASE WHEN COALESCE(d.wides, 0) = 0 THEN 1 ELSE 0 END) AS balls,
               SUM(d.runs_batter) AS runs
        FROM cricsheet.deliveries d
        INNER JOIN mids_tbl m ON d.match_id = m.match_id
        WHERE d.batter_id IS NOT NULL
        GROUP BY 1, 2, 3, 4
    """).df()
    sq = con.execute("""
        SELECT s.match_id, s.team, s.player_id, COALESCE(p.player_name, s.player_name) AS player_name
        FROM main.match_squads s
        INNER JOIN mids_tbl m ON s.match_id = m.match_id
        LEFT JOIN cricsheet.players p ON s.player_id = p.player_id
    """).df()

    pdet = pd.read_parquet(PLAYER_DETAILS_PQ)[["player_id", "player_name", "full_name"]]
    full_map: dict[str, list[str]] = {}
    for r in pdet.itertuples(index=False):
        nms = []
        if pd.notna(r.full_name) and str(r.full_name).strip():
            nms.append(str(r.full_name))
        if pd.notna(r.player_name) and str(r.player_name).strip():
            nms.append(str(r.player_name))
        full_map[str(r.player_id)] = nms

    sq_by_mt = {k: list(zip(g["player_id"].astype(str), g["player_name"].astype(str))) for k, g in sq.groupby(["match_id", "team"])}
    bat_by_mt: dict[tuple[str, str], pd.DataFrame] = {}
    for (mid, tm), g in inn_bat.groupby(["match_id", "team"]):
        min_inn = g["innings"].min()
        g1 = g[g["innings"] == min_inn].sort_values("first_ball_ord").reset_index(drop=True)
        g1["actual_pos"] = np.arange(1, len(g1) + 1)
        bat_by_mt[(mid, tm)] = g1

    # Build strictly causal (< d) batting stat ratings + expected positions, AND load monthly player_rating_v2 snapshots
    causal_snap = build_strictly_causal_features(con, target_mids)
    pr2_snaps = load_pr2_snapshots(con)
    con.close()

    # Align runners, cross-check winners, and price EVERY market strictly causally!
    bf_sub = bf[bf["market_id"].isin(set(mdf["market_id"])) & bf["settlement_status"].isin(["WINNER", "LOSER"])].copy()
    bf_by_mid = {mid: g for mid, g in bf_sub.groupby("market_id")}

    runner_rows: list[dict[str, Any]] = []
    n_verified = 0
    n_exact_win = 0

    for m_idx_i, mrow in enumerate(mdf.itertuples(index=False)):
        gbf = bf_by_mid.get(mrow.market_id)
        gbat = bat_by_mt.get((mrow.match_id, mrow.cs_team))
        if gbf is None or gbat is None or gbat.empty:
            continue

        # Candidate player pool within (match_id, team)
        pool: dict[str, list[str]] = {}
        for pid, pnm in sq_by_mt.get((mrow.match_id, mrow.cs_team), []):
            nms = list(full_map.get(pid, []))
            if pnm and pnm not in nms:
                nms.append(pnm)
            pool[pid] = nms
        for pid in gbat["player_id"].astype(str).unique():
            if pid not in pool:
                pool[pid] = list(full_map.get(pid, [pid]))
        xi_cands = list(pool.items())

        actual_pos_map = dict(zip(gbat["player_id"].astype(str), gbat["actual_pos"].astype(int)))
        actual_runs_map = dict(zip(gbat["player_id"].astype(str), gbat["runs"].astype(int)))

        # Map Betfair runners -> player_id
        used: set[str] = set()
        mapped: list[dict[str, Any]] = []
        bf_win_pids: set[str] = set()
        bf_win_count = 0
        for r in gbf.itertuples(index=False):
            pid = match_player_in_xi(r.runner_name, xi_cands, used)
            if pid is not None:
                used.add(pid)
            if r.settlement_status == "WINNER":
                bf_win_count += 1
                if pid is not None:
                    bf_win_pids.add(pid)
            mapped.append({
                "selection_id": r.selection_id,
                "runner_name": r.runner_name,
                "player_id": pid,
                "won": 1.0 if r.settlement_status == "WINNER" else 0.0,
                "y_dh": (1.0 / mrow.n_winners) if r.settlement_status == "WINNER" else 0.0,
                "closing_ltp": float(r.closing_ltp) if pd.notna(r.closing_ltp) else np.nan,
                "open_ltp": float(r.open_ltp) if pd.notna(r.open_ltp) else np.nan,
                "closing_raw_p": float(r.closing_raw_p) if pd.notna(r.closing_raw_p) else np.nan,
                "closing_fair_p": float(r.closing_fair_p) if pd.notna(r.closing_fair_p) else np.nan,
                "open_fair_p": float(r.open_fair_p) if pd.notna(r.open_fair_p) else np.nan,
                "is_priced": bool(pd.notna(r.closing_ltp) and float(r.closing_ltp) > 1.01),
            })

        max_r = int(gbat["runs"].max())
        cs_win_pids = set(gbat.loc[gbat["runs"] == max_r, "player_id"].astype(str).tolist())
        n_verified += 1
        if bf_win_pids == cs_win_pids and len(bf_win_pids) == bf_win_count:
            n_exact_win += 1

        n_r = len(mapped)
        if n_r < 2:
            continue

        # Gather strictly causal (< cs_date) stat ratings + causal positions + confirmed positions
        rpb_arr = np.full(n_r, np.nan, dtype=float)
        surv_arr = np.full(n_r, np.nan, dtype=float)
        causal_pos_raw = np.full(n_r, 8.5, dtype=float)
        causal_pos_v2 = np.full(n_r, 8.5, dtype=float)
        pos_sd_arr = np.full(n_r, 1.4, dtype=float)
        conf_pos_raw = np.full(n_r, 99.0, dtype=float)
        n_inn_arr = np.zeros(n_r, dtype=float)
        bat_rate_arr = np.full(n_r, 0.55, dtype=float)

        # Strictly causal monthly player_rating_v2 snapshot (`as_at < cs_date`)
        pr2_bucket = pr2_snaps.get((mrow.fmt, mrow.gender))
        pr2_d = pick_causal_pr2_date(pr2_bucket["dates"], mrow.cs_date) if pr2_bucket else None
        pr2_lu = pr2_bucket["by_date"][pr2_d] if (pr2_bucket and pr2_d) else {}

        pr2_z = np.full(n_r, np.nan, dtype=float)
        pr2_matches = np.zeros(n_r, dtype=float)

        for i, item in enumerate(mapped):
            pid = item["player_id"]
            if pid is not None:
                cs = causal_snap.get((mrow.match_id, pid))
                if cs is not None:
                    rpb_arr[i] = cs["rpb"]
                    surv_arr[i] = cs["surv"]
                    causal_pos_raw[i] = cs["exp_pos"]
                    causal_pos_v2[i] = cs.get("exp_pos_v2", cs["exp_pos"])
                    pos_sd_arr[i] = cs.get("pos_sd", 1.4)
                    bat_rate_arr[i] = cs["bat_rate"]
                    n_inn_arr[i] = cs["n_inn"]
                if pid in actual_pos_map:
                    conf_pos_raw[i] = float(actual_pos_map[pid])
                else:
                    # DNB players ordered strictly by their causal prior position after those who batted
                    conf_pos_raw[i] = 20.0 + causal_pos_raw[i]
                pr = pr2_lu.get(pid)
                if pr is not None:
                    pr2_z[i] = pr[0]
                    pr2_matches[i] = pr[2]
            else:
                conf_pos_raw[i] = 30.0

        # Model A1/A3a: Legacy Causal Pre-Match Order (deterministic order, surv_nb_size=0.78/0.72)
        p_mc_causal, p_pl_causal = price_top_batter_py(
            rpb_arr, surv_arr, causal_pos_raw, fmt=mrow.fmt, n_sim=args.n_sim, seed=10000 + m_idx_i,
            pos_jitter=0.0, surv_nb_size=(0.78 if mrow.fmt == "t20" else 0.72),
        )
        # Model A1v2: Team-specific causal order + stochastic order jitter (0.80*pos_sd) + fat-tail surv_nb_size=0.65
        p_mc_causal_v2, _ = price_top_batter_py(
            rpb_arr, surv_arr, causal_pos_v2, fmt=mrow.fmt, n_sim=args.n_sim, seed=15000 + m_idx_i,
            pos_sd_in=pos_sd_arr, pos_jitter=0.80, surv_nb_size=0.65,
        )
        # Model A2/A3b: Confirmed Batting Order + Strictly Causal (< d) Skill Ratings (ZERO Betfair input!)
        p_mc_conf, p_pl_conf = price_top_batter_py(
            rpb_arr, surv_arr, conf_pos_raw, fmt=mrow.fmt, n_sim=args.n_sim, seed=20000 + m_idx_i,
            pos_jitter=0.0,
        )

        # Model B1 & B2: Exact `price_cricket_props.py` formula (tilt_beta = 0.28)
        rel_w = np.where(np.isfinite(pr2_z), np.minimum(1.0, np.sqrt(np.maximum(pr2_matches, 0.0) / 35.0)), 0.0)

        def apply_props_tilt(prior_p: np.ndarray, beta: float) -> np.ndarray:
            ok_p = np.isfinite(prior_p) & (prior_p > 0.0)
            out_p = np.full(n_r, np.nan, dtype=float)
            if ok_p.sum() < 3:
                return out_p
            valid_z = ok_p & np.isfinite(pr2_z)
            matched_n = int(valid_z.sum())
            if matched_n < max(3, int(0.40 * ok_p.sum())):
                # Mirror price_cricket_props.py coverage guard: no tilt when < 40% matched
                return out_p
            pp = prior_p[ok_p] / prior_p[ok_p].sum()
            zv = pr2_z[ok_p]
            rw = rel_w[ok_p]
            vz = np.isfinite(zv)
            fz = float(np.average(zv[vz], weights=pp[vz])) if vz.any() else 0.0
            zr = np.where(vz, np.clip(zv - fz, -2.5, 2.5), 0.0)
            lu = np.log(np.clip(pp, 1e-5, 1.0)) + beta * zr * rw
            lu -= np.max(lu)
            pm = np.exp(lu)
            pm /= pm.sum()
            out_p[ok_p] = pm
            return out_p

        prior_close = np.array([x["closing_fair_p"] for x in mapped], dtype=float)
        prior_open = np.array([x["open_fair_p"] for x in mapped], dtype=float)
        p_tilt_close_028 = apply_props_tilt(prior_close, 0.28)
        p_tilt_open_028 = apply_props_tilt(prior_open, 0.28)

        # Also store per-runner z_resid * rel_w for expanding walk-forward beta_wf test
        ok_c = np.isfinite(prior_close) & (prior_close > 0.0)
        z_eff_close = np.zeros(n_r, dtype=float)
        if ok_c.sum() >= 3 and (ok_c & np.isfinite(pr2_z)).any():
            pp = prior_close[ok_c] / prior_close[ok_c].sum()
            vz = np.isfinite(pr2_z[ok_c])
            fz = float(np.average(pr2_z[ok_c][vz], weights=pp[vz]))
            z_eff_close[ok_c] = np.where(vz, np.clip(pr2_z[ok_c] - fz, -2.5, 2.5) * rel_w[ok_c], 0.0)

        for i, item in enumerate(mapped):
            runner_rows.append({
                "market_id": mrow.market_id,
                "market_type": mrow.market_type,
                "match_id": mrow.match_id,
                "match_date": mrow.cs_date,
                "year": int(mrow.cs_date[:4]),
                "fmt": mrow.fmt,
                "gender": mrow.gender,
                "team": mrow.cs_team,
                "comp": mrow.comp,
                "market_overround": mrow.market_overround,
                "n_active_runners": mrow.n_active_runners,
                "n_priced_active": mrow.n_priced_active,
                "n_winners": mrow.n_winners,
                "selection_id": item["selection_id"],
                "runner_name": item["runner_name"],
                "player_id": item["player_id"],
                "won": item["won"],
                "y_dh": item["y_dh"],
                "is_priced": item["is_priced"],
                "closing_ltp": item["closing_ltp"],
                "open_ltp": item["open_ltp"],
                "closing_raw_p": item["closing_raw_p"],
                "closing_fair_p": item["closing_fair_p"],
                "open_fair_p": item["open_fair_p"],
                "rpb_causal": rpb_arr[i],
                "surv_causal": surv_arr[i],
                "causal_pos": causal_pos_raw[i],
                "causal_pos_v2": causal_pos_v2[i],
                "pos_sd": pos_sd_arr[i],
                "conf_pos": conf_pos_raw[i],
                "pr2_z": pr2_z[i],
                "pr2_matches": pr2_matches[i],
                "z_eff_close": z_eff_close[i],
                "p_mc_causal": float(p_mc_causal[i]),
                "p_mc_causal_v2": float(p_mc_causal_v2[i]),
                "p_pl_causal": float(p_pl_causal[i]),
                "p_mc_conf": float(p_mc_conf[i]),
                "p_pl_conf": float(p_pl_conf[i]),
                "p_tilt_close_028": float(p_tilt_close_028[i]) if np.isfinite(p_tilt_close_028[i]) else np.nan,
                "p_tilt_open_028": float(p_tilt_open_028[i]) if np.isfinite(p_tilt_open_028[i]) else np.nan,
            })

    rdf = pd.DataFrame(runner_rows)
    print(
        f"\nSettlement verification: {n_exact_win:,} / {n_verified:,} "
        f"({100*n_exact_win/max(1,n_verified):.2f}%) exact Betfair WINNER == Cricsheet top scorer(s)!",
        flush=True,
    )

    # -----------------------------------------------------------------------
    # Model B3 & B4: Strictly Causal Expanding Walk-Forward (train < yr, test == yr, 2024-2026)
    #   B3: 1-parameter causal player_rating_v2 tilt `beta_wf` on Betfair Closing
    #   B4: 1-parameter causal blend `alpha_wf` between standalone MC (Causal Order) and Betfair Closing
    #   A4: Strictly causal expanding walk-forward standalone Plackett-Luce combining
    #       (log(rpb_causal), log(1/(1-surv_causal)), causal_pos, pr2_z_clean) — ZERO Betfair input!
    # -----------------------------------------------------------------------
    rdf["p_tilt_close_wf"] = np.nan
    rdf["p_blend_mc_causal_wf"] = np.nan
    rdf["p_standalone_wf"] = np.nan
    wf_betas: dict[int, float] = {}
    wf_alphas: dict[int, float] = {}
    wf_standalone_w: dict[int, list[float]] = {}

    lo_mask = rdf["fmt"].isin(["t20", "odi"]) & (rdf["is_priced"] == True)
    for test_yr in (2024, 2025, 2026):
        tr = rdf[lo_mask & (rdf["year"] < test_yr) & rdf["p_tilt_close_028"].notna()].copy()
        te_idx = rdf.index[lo_mask & (rdf["year"] == test_yr) & rdf["p_tilt_close_028"].notna()]
        if len(tr) < 100 or len(te_idx) < 20:
            continue

        m_tr, _ = pd.factorize(tr["market_id"])
        n_mtr = int(m_tr.max()) + 1
        lpb_tr = np.log(clip_p(tr["closing_fair_p"].to_numpy()))
        ze_tr = tr["z_eff_close"].to_numpy()
        y_tr = tr["y_dh"].to_numpy()

        def loss_beta(b: float) -> float:
            u = lpb_tr + b * ze_tr
            um = np.full(n_mtr, -1e9)
            np.maximum.at(um, m_tr, u)
            eu = np.exp(u - um[m_tr])
            se = np.zeros(n_mtr)
            np.add.at(se, m_tr, eu)
            p = clip_p(eu / se[m_tr])
            return float(np.mean(bin_ll(y_tr, p)))

        b_hat = float(minimize_scalar(loss_beta, bounds=(-0.5, 0.8), method="bounded").x)
        wf_betas[test_yr] = round(b_hat, 4)

        te = rdf.loc[te_idx]
        for mid, g in te.groupby("market_id"):
            u = np.log(clip_p(g["closing_fair_p"].to_numpy())) + b_hat * g["z_eff_close"].to_numpy()
            u -= np.max(u)
            p = np.exp(u); p /= p.sum()
            rdf.loc[g.index, "p_tilt_close_wf"] = p

        # Strictly causal expanding walk-forward blend between standalone A1 (Causal Order) and Closing
        tr2 = rdf[lo_mask & (rdf["year"] < test_yr)].copy()
        m_tr2, _ = pd.factorize(tr2["market_id"])
        n_mtr2 = int(m_tr2.max()) + 1
        lpm_tr = np.log(clip_p((tr2["p_mc_causal"] / tr2.groupby("market_id")["p_mc_causal"].transform("sum")).to_numpy()))
        lpb_tr2 = np.log(clip_p(tr2["closing_fair_p"].to_numpy()))
        y_tr2 = tr2["y_dh"].to_numpy()

        def loss_alpha(a: float) -> float:
            u = a * lpm_tr + (1.0 - a) * lpb_tr2
            um = np.full(n_mtr2, -1e9)
            np.maximum.at(um, m_tr2, u)
            eu = np.exp(u - um[m_tr2])
            se = np.zeros(n_mtr2)
            np.add.at(se, m_tr2, eu)
            p = clip_p(eu / se[m_tr2])
            return float(np.mean(bin_ll(y_tr2, p)))

        a_hat = float(minimize_scalar(loss_alpha, bounds=(0.0, 1.0), method="bounded").x)
        wf_alphas[test_yr] = round(a_hat, 4)

        te2 = rdf[lo_mask & (rdf["year"] == test_yr)]
        for mid, g in te2.groupby("market_id"):
            pm_g = g["p_mc_causal"].to_numpy()
            pm_g = pm_g / max(pm_g.sum(), 1e-9)
            u = a_hat * np.log(clip_p(pm_g)) + (1.0 - a_hat) * np.log(clip_p(g["closing_fair_p"].to_numpy()))
            u -= np.max(u)
            p = np.exp(u); p /= p.sum()
            rdf.loc[g.index, "p_blend_mc_causal_wf"] = p

        # A4: Strictly causal expanding walk-forward standalone Plackett-Luce (ZERO Betfair input!)
        def feat_mat(sub_f: pd.DataFrame) -> np.ndarray:
            f_mc = np.log(clip_p(sub_f["p_mc_causal"].to_numpy()))
            f_pos = -sub_f["causal_pos"].to_numpy() / 10.0
            f_pr2 = np.nan_to_num(sub_f["pr2_z"].to_numpy(), nan=0.0) * np.minimum(1.0, np.sqrt(np.maximum(sub_f["pr2_matches"].to_numpy(), 0.0) / 35.0))
            f_rpb = np.log(np.clip(np.nan_to_num(sub_f["rpb_causal"].to_numpy(), nan=1.2), 0.2, 3.0))
            return np.column_stack([f_mc, f_pos, f_pr2, f_rpb])

        X_tr = feat_mat(tr2)

        def loss_standalone(w: np.ndarray) -> float:
            u = X_tr @ w
            um = np.full(n_mtr2, -1e9)
            np.maximum.at(um, m_tr2, u)
            eu = np.exp(u - um[m_tr2])
            se = np.zeros(n_mtr2)
            np.add.at(se, m_tr2, eu)
            p = clip_p(eu / se[m_tr2])
            return float(np.mean(bin_ll(y_tr2, p)) + 1e-4 * float(np.sum(w ** 2)))

        w_hat = minimize(loss_standalone, np.array([1.0, 0.0, 0.2, 0.0]), method="BFGS").x
        wf_standalone_w[test_yr] = [round(float(x), 4) for x in w_hat]

        for mid, g in te2.groupby("market_id"):
            u = feat_mat(g) @ w_hat
            u -= np.max(u)
            p = np.exp(u); p /= p.sum()
            rdf.loc[g.index, "p_standalone_wf"] = p

    print(f"Expanding walk-forward fitted tilt betas (train < yr):    {wf_betas}", flush=True)
    print(f"Expanding walk-forward fitted MC-Causal blend alphas:     {wf_alphas}", flush=True)
    print(f"Expanding walk-forward standalone PL weights (train<yr):  {wf_standalone_w}", flush=True)

    # Save runner-level parquet outside git for inspection
    rdf.to_parquet(OUT_DETAIL_PARQUET, index=False)

    # -----------------------------------------------------------------------
    # Evaluate all models & slices
    # -----------------------------------------------------------------------
    summary: dict[str, Any] = {
        "n_betfair_total_markets": int(len(mkts)),
        "n_betfair_clean_markets": int(len(clean)),
        "n_matched_markets": int(len(mdf)),
        "n_verified_settlement": int(n_verified),
        "n_exact_winner_match": int(n_exact_win),
        "winner_match_pct": round(100.0 * n_exact_win / max(1, n_verified), 2),
        "wf_betas": wf_betas,
        "wf_alphas": wf_alphas,
        "headline_t20_odi": {},
        "by_format": {},
        "by_year_t20_odi": {},
        "by_segment_t20_odi": {},
        "sensitivity": {},
    }

    lo_df = rdf[rdf["fmt"].isin(["t20", "odi"])].copy()

    print("\n================ HEADLINE: T20 + ODI COMBINED (2023-2026, STRICTLY CAUSAL PRE-MATCH) ================", flush=True)
    for col, lbl in [
        ("p_mc_causal", "A1. Bouncer MC (Legacy Causal Order)"),
        ("p_mc_causal_v2", "A1v2. Bouncer MC (TeamPos+Jitter+NB0.65)"),
        ("p_pl_causal", "A3a. Bouncer PL (Causal Pre-Match Order)"),
        ("p_standalone_wf", "A4. Standalone WF (MC+Pos+PR2, 24-26)"),
        ("p_tilt_open_028", "B2. Props Tilt (beta=0.28) on BF Open"),
        ("p_tilt_close_028", "B1. Props Tilt (beta=0.28) on BF Close"),
        ("p_tilt_close_wf", "B3. Expanding WF Tilt on BF Close (24-26)"),
        ("p_blend_mc_causal_wf", "B4. Expanding WF MC-Causal+Close (24-26)"),
        ("p_mc_conf", "[DIAG ONLY: Realized Order Hindsight]"),
    ]:
        res = evaluate_model(lo_df, col, lbl)
        print_eval_row(res)
        summary["headline_t20_odi"][col] = res

    print("\n================ BY FORMAT (T20 vs ODI vs TEST 1ST INNS) ================", flush=True)
    for fmt in ("t20", "odi", "test"):
        fsub = rdf[rdf["fmt"] == fmt]
        summary["by_format"][fmt] = {}
        for col, lbl in [
            ("p_mc_causal", f"{fmt.upper()} | A1. Bouncer MC (Causal Order)"),
            ("p_pl_causal", f"{fmt.upper()} | A3a. Bouncer PL (Causal Order)"),
            ("p_tilt_close_028", f"{fmt.upper()} | B1. Props Tilt (b=0.28) Close"),
        ]:
            res = evaluate_model(fsub, col, lbl)
            print_eval_row(res)
            summary["by_format"][fmt][col] = res

    print("\n================ BY YEAR (T20 + ODI, 2023-2026) ================", flush=True)
    for yr in (2023, 2024, 2025, 2026):
        ysub = lo_df[lo_df["year"] == yr]
        summary["by_year_t20_odi"][str(yr)] = {}
        for col, lbl in [
            ("p_mc_causal", f"{yr} | A1. Bouncer MC (Causal Order)"),
            ("p_tilt_close_028", f"{yr} | B1. Props Tilt (b=0.28) Close"),
        ]:
            res = evaluate_model(ysub, col, lbl)
            print_eval_row(res)
            summary["by_year_t20_odi"][str(yr)][col] = res

    print("\n================ BY SEGMENT / LEAGUE (T20 + ODI) ================", flush=True)
    def tag_seg(row: pd.Series) -> str:
        c = str(row["comp"]).lower()
        if row["gender"] == "female":
            return "Womens (T20/ODI)"
        if "indian premier league" in c:
            return "IPL"
        if "big bash" in c:
            return "BBL"
        if any(k in c for k in ("world cup", "champions trophy", "asia cup", "tour of", "tri-series")):
            return "Mens Intl"
        return "Other Franchise/Dom"

    lo_df["seg"] = lo_df.apply(tag_seg, axis=1)
    for seg in ("IPL", "BBL", "Mens Intl", "Other Franchise/Dom", "Womens (T20/ODI)"):
        ssub = lo_df[lo_df["seg"] == seg]
        summary["by_segment_t20_odi"][seg] = {}
        for col, lbl in [
            ("p_mc_causal", f"{seg:<19s} | A1. MC Causal"),
            ("p_tilt_close_028", f"{seg:<19s} | B1. Tilt 0.28"),
        ]:
            res = evaluate_model(ssub, col, lbl)
            print_eval_row(res)
            summary["by_segment_t20_odi"][seg][col] = res

    print("\n================ SENSITIVITY: HIGH-LIQUIDITY MARKETS (ov 0.95-1.15, priced>=8) ================", flush=True)
    hi_liq = lo_df[(lo_df["market_overround"].between(0.95, 1.15)) & (lo_df["n_priced_active"] >= 8)]
    for col, lbl in [
        ("p_mc_causal", "HiLiq | A1. Bouncer MC (Causal Order)"),
        ("p_pl_causal", "HiLiq | A3a. Bouncer PL (Causal Order)"),
        ("p_tilt_close_028", "HiLiq | B1. Props Tilt (b=0.28) Close"),
        ("p_mc_conf", "HiLiq | [DIAG: Realized Order]"),
    ]:
        res = evaluate_model(hi_liq, col, lbl)
        print_eval_row(res)
        summary["sensitivity"][col] = res

    # Also check Opening -> Closing drift baseline (is Betfair Open itself worse than Close?)
    open_ok = lo_df[lo_df["open_fair_p"].notna() & (lo_df["is_priced"] == True)]
    if len(open_ok) > 100:
        res_open = evaluate_model(lo_df, "open_fair_p", "Baseline: Raw Betfair Opening vs Closing")
        print_eval_row(res_open)
        summary["sensitivity"]["raw_bf_open"] = res_open

    # -----------------------------------------------------------------------
    # Unpriced-Field Mass Adjustment (`C1` = closing_fair_p * sum_{priced}(p_mc_causal))
    # Fixes sum=1.0 normalization blind spot where ~7-8% of markets are won by unpriced batters.
    # -----------------------------------------------------------------------
    lo_df["p_bf_mc_mass"] = unpriced_mass_adjust(lo_df, "closing_fair_p", "p_mc_causal", "is_priced", "market_id")
    lo_df["p_blend_bfsc_mc"] = unpriced_mass_blend(lo_df, "closing_fair_p", "p_mc_causal", "is_priced", "market_id", w_model=0.25)
    lock_lo = lo_df[(lo_df["year"] >= 2025)].copy()
    lock_pr = lock_lo[lock_lo["is_priced"] == True].copy()
    if len(lock_pr) >= 50:
        diag_all = unpriced_mass_diagnostics(lo_df)
        diag_lock = unpriced_mass_diagnostics(lock_lo)
        yl = lock_pr["y_dh"].to_numpy(dtype=float)
        ml = lock_pr["market_id"].to_numpy()
        ol = lock_pr["closing_ltp"].to_numpy(dtype=float)
        p_bf_l = clip_p(lock_pr["closing_fair_p"].to_numpy(dtype=float))
        p_raw_l = clip_p(lock_pr["closing_raw_p"].to_numpy(dtype=float))
        p_c0_l = clip_p(lock_pr["p_mc_causal"].to_numpy(dtype=float))
        p_c1_l = clip_p(lock_pr["p_bf_mc_mass"].to_numpy(dtype=float))
        p_c2_l = clip_p(lock_pr["p_blend_bfsc_mc"].to_numpy(dtype=float))
        def _boot_pair(p1: np.ndarray, p0: np.ndarray) -> dict[str, Any]:
            d = bin_ll(yl, p1) - bin_ll(yl, p0)
            g = pd.DataFrame({"m": ml, "d": d}).groupby("m", sort=False).agg(s=("d", "sum"), n=("d", "count"))
            obs, lo_ci, hi_ci, pv = paired_cluster_bootstrap(g["s"].to_numpy(), g["n"].to_numpy(dtype=float))
            return {"delta_ll": round(obs, 5), "ci_95": [round(lo_ci, 5), round(hi_ci, 5)], "p_val": round(pv, 4)}
        summary["unpriced_mass_oos"] = {
            "diagnostics_2023_2026": diag_all,
            "diagnostics_locked_2025_2026": diag_lock,
            "locked_2025_2026": {
                "bf_fair_ll": round(float(bin_ll(yl, p_bf_l).mean()), 5),
                "bf_raw_ll": round(float(bin_ll(yl, p_raw_l).mean()), 5),
                "c0_mc_causal_ll": round(float(bin_ll(yl, p_c0_l).mean()), 5),
                "c1_bf_mc_mass_ll": round(float(bin_ll(yl, p_c1_l).mean()), 5),
                "c2_blend_bfsc_mc_ll": round(float(bin_ll(yl, p_c2_l).mean()), 5),
                "c1_vs_c0": _boot_pair(p_c1_l, p_c0_l),
                "c1_vs_bf_fair": _boot_pair(p_c1_l, p_bf_l),
                "c1_vs_bf_raw": _boot_pair(p_c1_l, p_raw_l),
                "c1_dh_kelly_6pct_au": exact_dh_back_lay_kelly(yl, p_c1_l, p_raw_l, ol, ml, comm=0.06, shrink=0.5),
                "c1_dh_kelly_6pct_au_slip5": exact_dh_back_lay_kelly(yl, p_c1_l, p_raw_l, ol, ml, comm=0.06, shrink=0.5, slippage=0.05),
                "c1_dh_kelly_2pct_can": exact_dh_back_lay_kelly(yl, p_c1_l, p_raw_l, ol, ml, comm=0.02, shrink=0.5),
            },
        }
        print(
            f"\n================ UNPRICED-FIELD MASS ADJUSTMENT (C1: locked 2025-2026, n={len(lock_pr):,}) ================\n"
            f"  Unpriced-win correlation: 2023-26 r={diag_all.get('corr_mc_unpr_vs_actual')} (t={diag_all.get('t_stat')}) | "
            f"2025-26 r={diag_lock.get('corr_mc_unpr_vs_actual')} (t={diag_lock.get('t_stat')})\n"
            f"  C1 LL={summary['unpriced_mass_oos']['locked_2025_2026']['c1_bf_mc_mass_ll']:.5f} "
            f"vs C0 ({summary['unpriced_mass_oos']['locked_2025_2026']['c1_vs_c0']}) "
            f"vs BF_fair ({summary['unpriced_mass_oos']['locked_2025_2026']['c1_vs_bf_fair']})\n"
            f"  Exact-DH Lay 6% AU: {summary['unpriced_mass_oos']['locked_2025_2026']['c1_dh_kelly_6pct_au']['lay']} | "
            f"+5% slip: {summary['unpriced_mass_oos']['locked_2025_2026']['c1_dh_kelly_6pct_au_slip5']['lay']}",
            flush=True,
        )

    OUT_SUMMARY_JSON.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nSaved full summary -> {OUT_SUMMARY_JSON} (total runtime {time.time()-t0:.1f}s)", flush=True)


if __name__ == "__main__":
    main()
