#!/usr/bin/env python3
"""1-Command Automated Sync & Refresh Runner for BOUNCER v4 + Cricket R2 Suite.

End-to-end idempotent workflow:
  1. Download latest `cricsheet` & `player_details` assets from peteowen1/bouncerdata GitHub Releases
  2. Delta-upsert new matches/deliveries/players/innings/powerplays into bouncer.duckdb
     and refresh main.cricsheet_ball_raa + main.bouncer_wp_from_cricsheet for new matches
  3. Download Cricsheet recent30 JSONs into bouncerdata/json_files and run build_match_squads.R
  4. Run build_bouncer_v4_r2.py (strictly read_only=True) -> player-ratings-v3.parquet,
     rating-validation-oos-v3.json, bouncer_v4_snapshots.parquet
  5. Run build_bouncer_v3_r2.R (strictly read_only=True, BOUNCER_V4_RATINGS_PARQUET wired in) ->
     t20/odi/test-teams.parquet (v4-powered Team XI BOUNCER), t20/odi/test-venues.parquet,
     player-season-stats-v3.parquet, player-game-logs.parquet, player-values-v2.parquet
  5b. Run eval_cricket_player_stat_forecasts_oos.R (strictly read_only=True) ->
     player-stat-forecasts.parquet, stat-forecast-oos.json
  6. Run hard SNAPPY codec, additive identity, deduplication, freshness, and NaN/Inf checks
  7. Upload all verified artifacts to Cloudflare R2 (inthegame-data/cricket/) and verify
     HTTP 200 + matching Content-Length on https://data.inthegame.blog/cricket/<file>

Usage:
  python C:\\dev\\bouncerverse\\bouncer\\data-raw\\release\\sync_and_refresh_v4_r2.py
  python C:\\dev\\bouncerverse\\bouncer\\data-raw\\release\\sync_and_refresh_v4_r2.py --dry-run
  python C:\\dev\\bouncerverse\\bouncer\\data-raw\\release\\sync_and_refresh_v4_r2.py --skip-sync --skip-upload
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path
from typing import Dict, List, Optional

DEFAULT_DB = r"C:\dev\bouncerverse\bouncerdata\bouncer.duckdb"
DEFAULT_BOUNCER_REPO = r"C:\dev\bouncerverse\bouncer"
DEFAULT_BOUNCERDATA_REPO = r"C:\dev\bouncerverse\bouncerdata"
DEFAULT_OUT_DIR = os.environ.get(
    "BOUNCER_V4_OUT_DIR",
    r"C:\Users\peteo\.gemini\antigravity\brain\1932a77c-6412-47c4-93e4-cee4562dc3be\scratch\r2_v4_dec2026",
)
DEFAULT_CLEAN_CACHE = os.environ.get(
    "BOUNCER_V4_CLEAN_CACHE",
    r"C:\Users\peteo\.gemini\antigravity\brain\1932a77c-6412-47c4-93e4-cee4562dc3be\scratch\r2_v4\clean_cache",
)
RECENT30_URL = "https://cricsheet.org/downloads/recently_played_30_json.zip"
R2_BUCKET = "inthegame-data"
R2_PUBLIC_BASE = "https://data.inthegame.blog"

R2_ARTIFACTS: List[tuple] = [
    ("player-ratings-v3.parquet",       "application/octet-stream"),
    ("rating-validation-oos-v3.json",   "application/json"),
    ("t20-teams.parquet",               "application/octet-stream"),
    ("odi-teams.parquet",               "application/octet-stream"),
    ("test-teams.parquet",              "application/octet-stream"),
    ("t20-venues.parquet",              "application/octet-stream"),
    ("odi-venues.parquet",              "application/octet-stream"),
    ("test-venues.parquet",             "application/octet-stream"),
    ("player-season-stats-v3.parquet",  "application/octet-stream"),
    ("player-game-logs.parquet",        "application/octet-stream"),
    ("player-values-v2.parquet",        "application/octet-stream"),
    ("player-stat-forecasts.parquet",   "application/octet-stream"),
    ("stat-forecast-oos.json",          "application/json"),
]


def run_step(
    label: str,
    cmd: List[str],
    *,
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[str] = None,
    dry_run: bool = False,
) -> None:
    cmd_str = " ".join(f'"{c}"' if " " in c else c for c in cmd)
    if dry_run:
        print(f"  [DRY-RUN] {label}\n            $ {cmd_str}", flush=True)
        return
    print(f"  [RUN] {label}\n        $ {cmd_str}", flush=True)
    t0 = time.time()
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    res = subprocess.run(cmd, env=full_env, cwd=cwd)
    if res.returncode != 0:
        raise RuntimeError(f"Step failed ({res.returncode}): {label}")
    print(f"  [OK]  {label} ({time.time() - t0:.1f}s)", flush=True)


def stage_download_releases(bouncerdata_dir: Path, staging_dir: Path, dry_run: bool) -> None:
    print("\n=== Stage 1: GitHub Release Download (cricsheet + player_details) ===", flush=True)
    source_dir = bouncerdata_dir / "source"
    if not dry_run:
        staging_dir.mkdir(parents=True, exist_ok=True)
        source_dir.mkdir(parents=True, exist_ok=True)

    run_step(
        "Download cricsheet release parquets",
        ["gh", "release", "download", "cricsheet", "-R", "peteowen1/bouncerdata",
         "-D", str(staging_dir), "--pattern", "*.parquet", "--clobber"],
        dry_run=dry_run,
    )
    run_step(
        "Download player_details release parquet",
        ["gh", "release", "download", "player_details", "-R", "peteowen1/bouncerdata",
         "-D", str(source_dir), "--pattern", "bouncer_player_details.parquet", "--clobber"],
        dry_run=dry_run,
    )


def stage_delta_upsert_duckdb(db_path: Path, staging_dir: Path, bouncer_repo: Path, dry_run: bool) -> int:
    print("\n=== Stage 2: Idempotent Delta-Upsert into bouncer.duckdb ===", flush=True)
    if dry_run:
        print(f"  [DRY-RUN] Open {db_path} (read_only=False) and delta-insert missing rows from {staging_dir}", flush=True)
        print("            Tables: cricsheet.matches, cricsheet.players, cricsheet.match_innings, cricsheet.innings_powerplays, cricsheet.deliveries", flush=True)
        print("            Then refresh main.cricsheet_ball_raa (t20/odi/test) + main.bouncer_wp_from_cricsheet (t20/odi) if new matches > 0", flush=True)
        return 0

    import duckdb

    con = duckdb.connect(str(db_path), read_only=False)
    new_matches = 0
    try:
        m_pq = (staging_dir / "matches.parquet").as_posix().replace("'", "''")
        if (staging_dir / "matches.parquet").exists():
            before_m = con.execute("SELECT COUNT(*) FROM cricsheet.matches").fetchone()[0]
            con.execute(f"""
                INSERT INTO cricsheet.matches BY NAME
                SELECT s.* FROM read_parquet('{m_pq}') s
                WHERE s.match_id NOT IN (SELECT match_id FROM cricsheet.matches)
            """)
            after_m = con.execute("SELECT COUNT(*) FROM cricsheet.matches").fetchone()[0]
            new_matches = after_m - before_m
            print(f"  [UPSERT] cricsheet.matches: +{new_matches:,} new matches (total {after_m:,})", flush=True)

        p_pq = (staging_dir / "players.parquet").as_posix().replace("'", "''")
        if (staging_dir / "players.parquet").exists():
            before_p = con.execute("SELECT COUNT(*) FROM cricsheet.players").fetchone()[0]
            con.execute(f"""
                INSERT INTO cricsheet.players BY NAME
                SELECT s.* FROM read_parquet('{p_pq}') s
                WHERE s.player_id NOT IN (SELECT player_id FROM cricsheet.players)
            """)
            after_p = con.execute("SELECT COUNT(*) FROM cricsheet.players").fetchone()[0]
            print(f"  [UPSERT] cricsheet.players: +{after_p - before_p:,} new players (total {after_p:,})", flush=True)

        mi_pq = (staging_dir / "match_innings.parquet").as_posix().replace("'", "''")
        if (staging_dir / "match_innings.parquet").exists():
            before_mi = con.execute("SELECT COUNT(*) FROM cricsheet.match_innings").fetchone()[0]
            con.execute(f"""
                INSERT INTO cricsheet.match_innings BY NAME
                SELECT s.* FROM read_parquet('{mi_pq}') s
                WHERE NOT EXISTS (
                    SELECT 1 FROM cricsheet.match_innings t
                    WHERE t.match_id = s.match_id AND t.innings = s.innings
                )
            """)
            after_mi = con.execute("SELECT COUNT(*) FROM cricsheet.match_innings").fetchone()[0]
            print(f"  [UPSERT] cricsheet.match_innings: +{after_mi - before_mi:,} rows", flush=True)

        pp_pq = (staging_dir / "innings_powerplays.parquet").as_posix().replace("'", "''")
        if (staging_dir / "innings_powerplays.parquet").exists():
            before_pp = con.execute("SELECT COUNT(*) FROM cricsheet.innings_powerplays").fetchone()[0]
            con.execute(f"""
                INSERT INTO cricsheet.innings_powerplays BY NAME
                SELECT s.* FROM read_parquet('{pp_pq}') s
                WHERE s.match_id NOT IN (SELECT DISTINCT match_id FROM cricsheet.innings_powerplays)
            """)
            after_pp = con.execute("SELECT COUNT(*) FROM cricsheet.innings_powerplays").fetchone()[0]
            print(f"  [UPSERT] cricsheet.innings_powerplays: +{after_pp - before_pp:,} rows", flush=True)

        deliv_files = sorted(staging_dir.glob("deliveries_*.parquet"))
        total_new_d = 0
        for dfp in deliv_files:
            dp_sql = dfp.as_posix().replace("'", "''")
            before_d = con.execute("SELECT COUNT(*) FROM cricsheet.deliveries").fetchone()[0]
            con.execute(f"""
                INSERT INTO cricsheet.deliveries BY NAME
                SELECT s.* FROM read_parquet('{dp_sql}') s
                WHERE s.delivery_id NOT IN (SELECT delivery_id FROM cricsheet.deliveries)
            """)
            after_d = con.execute("SELECT COUNT(*) FROM cricsheet.deliveries").fetchone()[0]
            total_new_d += after_d - before_d
        print(f"  [UPSERT] cricsheet.deliveries: +{total_new_d:,} rows across {len(deliv_files)} files", flush=True)
    finally:
        con.close()

    if new_matches > 0:
        r_code = (
            f'setwd("{bouncer_repo.as_posix()}"); '
            f'options(bouncer.data_dir = "{db_path.parent.as_posix()}"); '
            f'devtools::load_all(".", quiet = TRUE); '
            f'for (f in c("t20", "odi", "test")) build_cricsheet_raa(f, write = TRUE); '
            f'for (f in c("t20", "odi")) build_cricsheet_win_probability(f, write = TRUE)'
        )
        run_step(
            "Rebuild main.cricsheet_ball_raa & main.bouncer_wp_from_cricsheet",
            ["Rscript", "-e", r_code],
            dry_run=dry_run,
        )
    return new_matches


def stage_recent30_and_squads(bouncerdata_dir: Path, bouncer_repo: Path, dry_run: bool) -> None:
    print("\n=== Stage 3: Cricsheet recent30 JSONs + build_match_squads.R ===", flush=True)
    json_dir = bouncerdata_dir / "json_files"
    squad_script = bouncer_repo / "data-raw" / "data-acquisition" / "build_match_squads.R"

    if dry_run:
        print(f"  [DRY-RUN] Download {RECENT30_URL} -> extract missing/updated *.json into {json_dir}", flush=True)
    else:
        json_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory() as tmpd:
            zpath = Path(tmpd) / "recently_played_30_json.zip"
            print(f"  [GET] {RECENT30_URL}", flush=True)
            req = urllib.request.Request(RECENT30_URL, headers={"User-Agent": "bouncer-v4-refresh"})
            with urllib.request.urlopen(req, timeout=180) as resp, open(zpath, "wb") as fh:
                shutil.copyfileobj(resp, fh)
            added = 0
            with zipfile.ZipFile(zpath, "r") as zf:
                for name in zf.namelist():
                    if not name.endswith(".json"):
                        continue
                    dest = json_dir / Path(name).name
                    data = zf.read(name)
                    if not dest.exists() or dest.stat().st_size != len(data):
                        dest.write_bytes(data)
                        added += 1
            print(f"  [OK]  Extracted {added} new/updated recent30 JSON files into {json_dir}", flush=True)

    run_step(
        "Update main.match_squads via build_match_squads.R",
        ["Rscript", str(squad_script), str(json_dir)],
        cwd=str(bouncer_repo),
        dry_run=dry_run,
    )


def stage_verify_outputs(out_dir: Path, dry_run: bool) -> None:
    print("\n=== Stage 6: Integrity, Additivity & SNAPPY Codec Verification ===", flush=True)
    if dry_run:
        for fname, _ in R2_ARTIFACTS:
            print(f"  [DRY-RUN] Verify {out_dir / fname} (exists, non-empty, SNAPPY / valid JSON, zero NaN/Inf)", flush=True)
        print(f"  [DRY-RUN] Verify {out_dir / 'bouncer_v4_snapshots.parquet'} (SNAPPY, causal snapshots 2018-2026)", flush=True)
        return

    import numpy as np
    import pandas as pd
    import pyarrow.parquet as pq

    ratings_max_as_at = None
    for fname, _ in R2_ARTIFACTS:
        fpath = out_dir / fname
        if not fpath.exists() or fpath.stat().st_size == 0:
            raise FileNotFoundError(f"Missing or empty required artifact: {fpath}")
        if fname.endswith(".json"):
            with open(fpath, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
            if fname == "rating-validation-oos-v3.json":
                assert "oos_bakeoff" in payload and "live_summary" in payload, f"Malformed OOS JSON: {fpath}"
            elif fname == "stat-forecast-oos.json":
                assert "t20_men" in payload and "odi_men" in payload, f"Malformed stat-forecast OOS JSON: {fpath}"
            print(f"  [OK]  {fname:34s} {fpath.stat().st_size:>10,} bytes | valid JSON", flush=True)
        else:
            pf = pq.ParquetFile(fpath)
            codecs = {
                pf.metadata.row_group(rg).column(c).compression
                for rg in range(pf.num_row_groups)
                for c in range(pf.metadata.num_columns)
            }
            if codecs != {"SNAPPY"}:
                raise AssertionError(f"{fname} has non-SNAPPY codecs: {codecs}")
            df = pf.read().to_pandas()
            if fname == "player-ratings-v3.parquet":
                err_t = float(np.max(np.abs(df["bouncer_rating"] - (df["bat_rating"] + df["bowl_rating"] + df["field_rating"]))))
                err_b = float(np.max(np.abs(df["bat_rating"] - (df["bat_run_rating"] + df["bat_wkt_rating"]))))
                err_w = float(np.max(np.abs(df["bowl_rating"] - (df["bowl_econ_rating"] + df["bowl_wkt_rating"]))))
                assert err_t < 1e-8 and err_b < 1e-8 and err_w < 1e-8, f"Additive error: {err_t}/{err_b}/{err_w}"
                assert df["bucket"].nunique() == 6
                ratings_max_as_at = pd.to_datetime(df["as_at"]).max()
            elif fname.endswith("-teams.parquet"):
                assert np.isfinite(df["team_bouncer_rating"].to_numpy(np.float64)).all()
                assert df["xi_n_rated"].max() >= 7
            elif fname.endswith("-venues.parquet"):
                assert np.isfinite(df["par_score"].to_numpy(np.float64)).all()
                assert int(df.duplicated(["venue", "gender"]).sum()) == 0, f"{fname} has duplicate (venue, gender) rows"
            elif fname == "player-stat-forecasts.parquet":
                assert len(df) > 0, "player-stat-forecasts.parquet is empty"
                assert {"T20", "ODI"}.issubset(set(df["format"].astype(str).str.upper().unique())), (
                    f"Missing T20/ODI in {fname}"
                )
                assert int(df.duplicated(["format", "player_id"]).sum()) == 0, (
                    f"{fname} has duplicate (format, player_id) rows"
                )
                for col in ("exp_runs", "exp_wickets"):
                    vals = df[col].dropna().to_numpy(np.float64)
                    assert len(vals) > 0 and np.isfinite(vals).all(), f"Non-finite values in {fname}:{col}"
                fc_max_as_at = pd.to_datetime(df["as_at"]).max()
                if ratings_max_as_at is not None and pd.notna(fc_max_as_at):
                    lag_days = (ratings_max_as_at - fc_max_as_at).days
                    assert lag_days <= 30, (
                        f"{fname} stale: as_at={fc_max_as_at.date()} lags ratings={ratings_max_as_at.date()} by {lag_days}d"
                    )
            print(f"  [OK]  {fname:34s} {fpath.stat().st_size:>10,} bytes | {len(df):7,} rows | SNAPPY", flush=True)

    snaps_path = out_dir / "bouncer_v4_snapshots.parquet"
    if snaps_path.exists():
        pf = pq.ParquetFile(snaps_path)
        codecs = {
            pf.metadata.row_group(rg).column(c).compression
            for rg in range(pf.num_row_groups)
            for c in range(pf.metadata.num_columns)
        }
        assert codecs == {"SNAPPY"}, f"bouncer_v4_snapshots.parquet codecs={codecs}"
        print(f"  [OK]  {'bouncer_v4_snapshots.parquet':34s} {snaps_path.stat().st_size:>10,} bytes | {pf.metadata.num_rows:7,} rows | SNAPPY", flush=True)


def stage_upload_and_verify_r2(out_dir: Path, include_top10: bool, dry_run: bool) -> None:
    print("\n=== Stage 7: Cloudflare R2 Upload & Live HTTP 200 Verification ===", flush=True)
    items = list(R2_ARTIFACTS)
    if include_top10 and (out_dir / "player-rating-top10-history.parquet").exists():
        items.append(("player-rating-top10-history.parquet", "application/octet-stream"))

    for fname, ctype in items:
        local_path = out_dir / fname
        r2_target = f"{R2_BUCKET}/cricket/{fname}"
        if os.name == "nt":
            cmd = [
                "powershell", "-NoProfile", "-Command",
                f"wrangler r2 object put '{r2_target}' --file '{local_path}' "
                f"--content-type '{ctype}' --cache-control 'public, max-age=300' --remote",
            ]
        else:
            cmd = [
                "wrangler", "r2", "object", "put", r2_target,
                "--file", str(local_path),
                "--content-type", ctype,
                "--cache-control", "public, max-age=300",
                "--remote",
            ]
        run_step(f"R2 PUT cricket/{fname}", cmd, dry_run=dry_run)

    for fname, _ in items:
        local_path = out_dir / fname
        url = f"{R2_PUBLIC_BASE}/cricket/{fname}"
        if dry_run:
            print(f"  [DRY-RUN] HEAD {url} -> assert HTTP 200 & Content-Length == local bytes", flush=True)
            continue
        expected_len = local_path.stat().st_size
        req = urllib.request.Request(url, method="HEAD", headers={"Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            status = resp.status
            cl = int(resp.headers.get("Content-Length", "-1"))
        if status != 200 or cl != expected_len:
            raise RuntimeError(f"Live verify mismatch for {url}: HTTP {status}, remote={cl} vs local={expected_len}")
        print(f"  [LIVE] HTTP {status} | {cl:>10,} bytes == local | {url}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="1-command automated sync & refresh for BOUNCER v4 + Cricket R2 suite.")
    parser.add_argument("--db", default=os.environ.get("BOUNCER_DB", DEFAULT_DB))
    parser.add_argument("--bouncer-repo", default=DEFAULT_BOUNCER_REPO)
    parser.add_argument("--bouncerdata-repo", default=DEFAULT_BOUNCERDATA_REPO)
    parser.add_argument("--out-dir", default=DEFAULT_OUT_DIR)
    parser.add_argument("--clean-cache-dir", default=DEFAULT_CLEAN_CACHE)
    parser.add_argument("--raa-delta", default=os.environ.get("BOUNCER_RAA_DELTA_PARQUET", ""),
                        help="Optional read-only cricsheet_ball_raa delta parquet overlay.")
    parser.add_argument("--wp-delta", default=os.environ.get("BOUNCER_WP_DELTA_PARQUET", ""),
                        help="Optional read-only bouncer_wp_from_cricsheet delta parquet overlay.")
    parser.add_argument("--rebuild-hist", action="store_true", help="Rebuild 2018-2025 causal clean cache.")
    parser.add_argument("--include-top10", action="store_true", help="Also upload player-rating-top10-history.parquet if present in out-dir.")
    parser.add_argument("--skip-sync", action="store_true", help="Skip GitHub release sync, DuckDB delta upsert, and match_squads update.")
    parser.add_argument("--skip-upload", action="store_true", help="Skip Cloudflare R2 upload and live HTTP verification.")
    parser.add_argument("--dry-run", action="store_true", help="Print planned steps and commands without mutating anything.")
    args = parser.parse_args()

    t_start = time.time()
    db_path = Path(args.db)
    bouncer_repo = Path(args.bouncer_repo)
    bouncerdata_repo = Path(args.bouncerdata_repo)
    out_dir = Path(args.out_dir)
    clean_cache_dir = Path(args.clean_cache_dir)

    print("=" * 88)
    print("  BOUNCER v4 + CRICKET R2 1-COMMAND AUTOMATED REFRESH RUNNER")
    print("=" * 88)
    print(f"  DB:              {db_path}")
    print(f"  Out dir:         {out_dir}")
    print(f"  Clean cache:     {clean_cache_dir}")
    print(f"  Flags:           skip_sync={args.skip_sync}, skip_upload={args.skip_upload}, dry_run={args.dry_run}")

    if not args.dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)

    # Stages 1-3: Sync
    if not args.skip_sync:
        staging_dir = out_dir / "_cricsheet_release_staging"
        stage_download_releases(bouncerdata_repo, staging_dir, args.dry_run)
        stage_delta_upsert_duckdb(db_path, staging_dir, bouncer_repo, args.dry_run)
        stage_recent30_and_squads(bouncerdata_repo, bouncer_repo, args.dry_run)
    else:
        print("\n=== Stages 1-3: SKIPPED (--skip-sync) ===", flush=True)

    # Stage 4: BOUNCER v4 live ratings + snapshots + untouched OOS JSON
    print("\n=== Stage 4: BOUNCER v4 Hybrid Live Ratings & Causal Snapshots ===", flush=True)
    v4_script = bouncer_repo / "data-raw" / "ratings" / "player" / "v4" / "build_bouncer_v4_r2.py"
    v4_cmd = [
        sys.executable, "-u", str(v4_script),
        "--db", str(db_path),
        "--details", str(bouncerdata_repo / "source" / "bouncer_player_details.parquet"),
        "--clean-cache-dir", str(clean_cache_dir),
        "--out-dir", str(out_dir),
    ]
    if args.raa_delta:
        v4_cmd.extend(["--raa-delta", args.raa_delta])
    if args.rebuild_hist:
        v4_cmd.append("--rebuild-hist")
    run_step("Run build_bouncer_v4_r2.py (read_only=True)", v4_cmd, dry_run=args.dry_run)

    # Stage 5: Team XI BOUNCER (v4-powered) + Venues + Season Stats + Game Logs + Values v2
    print("\n=== Stage 5: Team XI BOUNCER (v4-powered) + Venues + Stats/Logs/Values ===", flush=True)
    v3_script = bouncer_repo / "data-raw" / "release" / "build_bouncer_v3_r2.R"
    v3_env = {
        "BOUNCER_DB": str(db_path),
        "BOUNCER_PLAYER_DETAILS": str(bouncerdata_repo / "source" / "bouncer_player_details.parquet"),
        "BOUNCER_V3_OUT_DIR": str(out_dir),
        "BOUNCER_V4_RATINGS_PARQUET": str(out_dir / "player-ratings-v3.parquet"),
    }
    if args.raa_delta:
        v3_env["BOUNCER_RAA_DELTA_PARQUET"] = args.raa_delta
    if args.wp_delta:
        v3_env["BOUNCER_WP_DELTA_PARQUET"] = args.wp_delta
    run_step("Run build_bouncer_v3_r2.R (read_only=True, v4 ratings wired)", ["Rscript", str(v3_script)],
             env=v3_env, dry_run=args.dry_run)

    # Stage 5b: Active-player next-match stat forecasts (T20 + ODI Men) & OOS JSON
    print("\n=== Stage 5b: Player Stat Forecasts (T20/ODI Men) & OOS Benchmark ===", flush=True)
    fc_script = bouncer_repo / "data-raw" / "models" / "player-stats" / "eval_cricket_player_stat_forecasts_oos.R"
    fc_env = {
        "BOUNCER_DB": str(db_path),
        "BOUNCER_STAT_FORECAST_OUT_DIR": str(out_dir),
    }
    run_step("Run eval_cricket_player_stat_forecasts_oos.R (read_only=True)", ["Rscript", str(fc_script)],
             env=fc_env, dry_run=args.dry_run)

    # Stage 5c: Sort & multi-row-group shard per-player files so hyparquet prunes ~95% of bytes
    if not args.dry_run:
        import pyarrow.compute as _pc
        import pyarrow.parquet as _pq
        for _fname, _rg_size in [
            ("player-game-logs.parquet", 3000),
            ("player-season-stats-v3.parquet", 3000),
            ("player-splits.parquet", 3000),
            ("player-stat-forecasts.parquet", 1500),
        ]:
            _fpath = out_dir / _fname
            if _fpath.exists():
                _tbl = _pq.read_table(_fpath)
                if "player_id" in _tbl.column_names:
                    _idx = _pc.sort_indices(_tbl, sort_keys=[("player_id", "ascending")])
                    _pq.write_table(_tbl.take(_idx), _fpath, compression="SNAPPY", row_group_size=_rg_size, write_statistics=True)
                    print(f"  [SHARD] {_fname}: sorted by player_id ({_pq.ParquetFile(_fpath).num_row_groups} row groups)", flush=True)

    # Stage 6: Verify
    stage_verify_outputs(out_dir, args.dry_run)

    # Stage 7: Upload & live verify
    if not args.skip_upload:
        stage_upload_and_verify_r2(out_dir, args.include_top10, args.dry_run)
    else:
        print("\n=== Stage 7: SKIPPED (--skip-upload) ===", flush=True)

    print(f"\n=== ALL STAGES COMPLETE in {time.time() - t_start:.1f}s ===", flush=True)


if __name__ == "__main__":
    main()
