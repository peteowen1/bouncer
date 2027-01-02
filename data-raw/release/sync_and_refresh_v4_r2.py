#!/usr/bin/env python3
"""1-Command Automated Sync & Refresh Runner for BOUNCER v4 + Cricket R2 Suite.

End-to-end idempotent pure-ESPN/Cricinfo workflow (Cricsheet retired):
  1. Download latest `espn-playbyplay` parquets (12 buckets + matches/squads/players/catalogs)
     and `cricinfo` Hawkeye bundles from peteowen1/bouncerdata GitHub Releases
  2. Run build_unified_cricinfo.py --materialize-db -> unified_cricinfo.duckdb, ingest into
     bouncer.duckdb via bouncer::ingest_unified_cricinfo(replace_cricsheet_views = TRUE),
     export native-ESPN bouncer_player_details.parquet, and rebuild main.cricsheet_ball_raa +
     main.bouncer_wp_from_cricsheet when new matches arrive (or on first ESPN ID cutover)
  3. Sync main.match_squads directly from cricinfo_unified.squads (+ deliveries fallback)
  4. Run build_bouncer_v4_r2.py (strictly read_only=True) -> player-ratings-v3.parquet,
     rating-validation-oos-v3.json, bouncer_v4_snapshots.parquet
  5. Run build_bouncer_v3_r2.R (strictly read_only=True, BOUNCER_V4_RATINGS_PARQUET wired in) ->
     t20/odi/test-teams.parquet (v4-powered Team XI BOUNCER), t20/odi/test-venues.parquet,
     player-season-stats-v3.parquet, player-game-logs.parquet, player-values-v2.parquet
  5b. Run eval_cricket_player_stat_forecasts_oos.R (strictly read_only=True) ->
     player-stat-forecasts.parquet, stat-forecast-oos.json
  5d. Run export_impact_ratings_r2.R (strictly read_only=True, opponent_adjust=TRUE,
     use_situational_lambda=TRUE across T20/ODI/Test) ->
     impact-ratings.parquet, impact-ratings-weekly.parquet
  6. Run hard SNAPPY codec, additive identity, deduplication, freshness, and NaN/Inf checks
  7. Upload all verified artifacts atomically to Cloudflare R2 (inthegame-data/cricket/) and
     verify HTTP 200 + matching Content-Length on https://data.inthegame.blog/cricket/<file>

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
    r"C:\dev\bouncerverse\bouncerdata\r2_cache\out",
)
DEFAULT_CLEAN_CACHE = os.environ.get(
    "BOUNCER_V4_CLEAN_CACHE",
    r"C:\dev\bouncerverse\bouncerdata\r2_cache\clean_cache",
)
R2_BUCKET = "inthegame-data"
R2_PUBLIC_BASE = "https://data.inthegame.blog"
R2_VERIFY_BASE = "https://pub-ee4bf5b599a047f9ac2b9facc1587008.r2.dev"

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
    ("player-splits.parquet",           "application/octet-stream"),
    ("player-meta-extra.parquet",       "application/octet-stream"),
    ("player-values-v2.parquet",        "application/octet-stream"),
    ("player-stat-forecasts.parquet",   "application/octet-stream"),
    ("stat-forecast-oos.json",          "application/json"),
    ("impact-ratings.parquet",          "application/octet-stream"),
    ("impact-ratings-weekly.parquet",   "application/octet-stream"),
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
    print("\n=== Stage 1: GitHub Release Download (espn-playbyplay + cricinfo Hawkeye bundles) ===", flush=True)
    espn_dir = bouncerdata_dir / "espn_playbyplay"
    hw_dir = espn_dir / "hawkeye_bundles"
    source_dir = bouncerdata_dir / "source"
    if not dry_run:
        espn_dir.mkdir(parents=True, exist_ok=True)
        hw_dir.mkdir(parents=True, exist_ok=True)
        source_dir.mkdir(parents=True, exist_ok=True)

    run_step(
        "Download espn-playbyplay release parquets (all 12 buckets + matches/squads/players/catalogs)",
        ["gh", "release", "download", "espn-playbyplay", "-R", "peteowen1/bouncerdata",
         "-D", str(espn_dir), "--pattern", "*.parquet", "--clobber"],
        dry_run=dry_run,
    )
    run_step(
        "Download cricinfo Hawkeye consolidated ball bundles",
        ["gh", "release", "download", "cricinfo", "-R", "peteowen1/bouncerdata",
         "-D", str(hw_dir), "--pattern", "cricinfo_balls_*.parquet", "--clobber"],
        dry_run=dry_run,
    )


def stage_delta_upsert_duckdb(
    db_path: Path,
    bouncerdata_dir: Path,
    bouncer_repo: Path,
    dry_run: bool,
) -> tuple[int, bool]:
    print("\n=== Stage 2: Materialize Unified Cricinfo & Cutover bouncer.duckdb ===", flush=True)
    espn_dir = bouncerdata_dir / "espn_playbyplay"
    hw_dir = espn_dir / "hawkeye_bundles"
    unified_db = espn_dir / "unified_cricinfo.duckdb"
    build_unified_script = bouncerdata_dir / "scripts" / "build_unified_cricinfo.py"
    source_details_pq = bouncerdata_dir / "source" / "bouncer_player_details.parquet"

    if dry_run:
        run_step(
            "Materialize unified_cricinfo.duckdb from ESPN + Hawkeye bundles",
            [sys.executable, str(build_unified_script),
             "--espn-dir", str(espn_dir),
             "--duckdb", str(db_path),
             "--hawkeye-dir", str(hw_dir),
             "--materialize-db", str(unified_db)],
            dry_run=True,
        )
        print(f"  [DRY-RUN] Run bouncer::ingest_unified_cricinfo(unified_db_path='{unified_db}', path='{db_path}', replace_cricsheet_views=TRUE)", flush=True)
        print(f"  [DRY-RUN] Export native-ESPN player details -> {source_details_pq}", flush=True)
        print("  [DRY-RUN] Rebuild main.cricsheet_ball_raa (t20/odi/test) & main.bouncer_wp_from_cricsheet (t20/odi) if new matches > 0 or legacy hex IDs remain", flush=True)
        return (0, False)

    import duckdb

    before_m = 0
    needs_derived_rebuild = False
    con_ro = duckdb.connect(str(db_path), read_only=True)
    try:
        try:
            before_m = con_ro.execute("SELECT COUNT(*) FROM cricsheet.matches").fetchone()[0]
        except Exception:
            before_m = 0
        for tbl in ("main.cricsheet_ball_raa", "main.bouncer_wp_from_cricsheet"):
            try:
                non_num = con_ro.execute(
                    f"SELECT COUNT(*) FROM {tbl} WHERE NOT regexp_matches(CAST(batter_id AS VARCHAR), '^[0-9]+$')"
                ).fetchone()[0]
                if non_num > 0:
                    needs_derived_rebuild = True
                    print(f"  [DETECT] {tbl} has {non_num:,} legacy non-numeric batter_id rows -> will rebuild on ESPN IDs", flush=True)
            except Exception:
                needs_derived_rebuild = True
    finally:
        con_ro.close()

    run_step(
        "Materialize unified_cricinfo.duckdb from ESPN + Hawkeye bundles",
        [sys.executable, str(build_unified_script),
         "--espn-dir", str(espn_dir),
         "--duckdb", str(db_path),
         "--hawkeye-dir", str(hw_dir),
         "--materialize-db", str(unified_db)],
        dry_run=False,
    )

    ingest_r = (
        f'setwd("{bouncer_repo.as_posix()}"); '
        f'pkgload::load_all(".", quiet = TRUE); '
        f'ingest_unified_cricinfo(unified_db_path = "{unified_db.as_posix()}", '
        f'path = "{db_path.as_posix()}", replace_cricsheet_views = TRUE, verbose = TRUE)'
    )
    run_step(
        "Ingest unified_cricinfo.duckdb into bouncer.duckdb & refresh cricsheet.* views",
        ["Rscript", "-e", ingest_r],
        dry_run=False,
    )

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        after_m = con.execute("SELECT COUNT(*) FROM cricsheet.matches").fetchone()[0]
        source_details_pq.parent.mkdir(parents=True, exist_ok=True)
        dst_sql = source_details_pq.as_posix().replace("'", "''")
        from build_player_meta_extra_r2 import resolve_espn_meta_df
        people_csv = bouncerdata_dir / "source" / "cricsheet_people.csv"
        meta_df = resolve_espn_meta_df(con, people_csv=people_csv)
        con.register("_espn_dob_map", meta_df[["player_id", "dob"]])
        con.execute(f"""
            COPY (
                SELECT
                    CAST(p.player_id AS VARCHAR) AS player_id,
                    CAST(p.player_name AS VARCHAR) AS player_name,
                    CAST(COALESCE(p.full_name, p.player_name) AS VARCHAR) AS full_name,
                    CAST(p.country AS VARCHAR) AS country,
                    CAST(m.dob AS VARCHAR) AS dob,
                    CAST(p.batting_style AS VARCHAR) AS batting_style,
                    CAST(p.bowling_style AS VARCHAR) AS bowling_style
                FROM cricinfo_unified.players p
                LEFT JOIN _espn_dob_map m ON CAST(p.player_id AS VARCHAR) = m.player_id
            ) TO '{dst_sql}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """)
        p_cnt = con.execute("SELECT COUNT(*) FROM cricinfo_unified.players").fetchone()[0]
        n_dobs = int(meta_df["dob"].notna().sum())
        print(f"  [EXPORT] Native ESPN player details -> {source_details_pq} ({p_cnt:,} players, {n_dobs:,} DOBs)", flush=True)
    finally:
        con.close()

    new_matches = max(0, after_m - before_m)
    print(f"  [SYNC] cricsheet.matches: {before_m:,} -> {after_m:,} (+{new_matches:,} net matches)", flush=True)

    if new_matches > 0 or needs_derived_rebuild:
        r_code = (
            f'setwd("{bouncer_repo.as_posix()}"); '
            f'options(bouncer.data_dir = "{db_path.parent.as_posix()}"); '
            f'pkgload::load_all(".", quiet = TRUE); '
            f'for (f in c("t20", "odi", "test")) build_cricsheet_raa(f, write = TRUE); '
            f'for (f in c("t20", "odi")) build_cricsheet_win_probability(f, write = TRUE)'
        )
        run_step(
            "Rebuild main.cricsheet_ball_raa & main.bouncer_wp_from_cricsheet on Cricinfo",
            ["Rscript", "-e", r_code],
            dry_run=False,
        )
    return (new_matches, needs_derived_rebuild)


def stage_recent30_and_squads(db_path: Path, dry_run: bool) -> None:
    print("\n=== Stage 3: Sync main.match_squads from cricinfo_unified.squads ===", flush=True)
    if dry_run:
        print(f"  [DRY-RUN] Refresh main.match_squads in {db_path} from cricinfo_unified.squads (+ deliveries fallback)", flush=True)
        return

    import duckdb

    con = duckdb.connect(str(db_path), read_only=False)
    try:
        con.execute("""
            CREATE OR REPLACE TABLE main.match_squads AS
            WITH from_summary AS (
                SELECT DISTINCT
                    CAST(match_id AS VARCHAR) AS match_id,
                    CAST(team_name AS VARCHAR) AS team,
                    CAST(player_id AS VARCHAR) AS player_id,
                    CAST(player_name AS VARCHAR) AS player_name,
                    TRUE AS from_registry
                FROM cricinfo_unified.squads
                WHERE player_id IS NOT NULL
                  AND COALESCE(is_starter, TRUE)
            ),
            covered_matches AS (
                SELECT DISTINCT match_id FROM from_summary
            ),
            from_deliveries AS (
                SELECT DISTINCT
                    CAST(d.match_id AS VARCHAR) AS match_id,
                    CAST(d.team AS VARCHAR) AS team,
                    CAST(d.player_id AS VARCHAR) AS player_id,
                    CAST(COALESCE(p.player_name, d.player_id) AS VARCHAR) AS player_name,
                    FALSE AS from_registry
                FROM (
                    SELECT match_id, batting_team AS team, batter_id AS player_id
                    FROM cricinfo_unified.deliveries
                    WHERE batter_id IS NOT NULL
                    UNION
                    SELECT match_id, bowling_team AS team, bowler_id AS player_id
                    FROM cricinfo_unified.deliveries
                    WHERE bowler_id IS NOT NULL
                ) d
                LEFT JOIN cricinfo_unified.players p ON p.player_id = d.player_id
                WHERE d.match_id NOT IN (SELECT match_id FROM covered_matches)
            )
            SELECT * FROM from_summary
            UNION ALL
            SELECT * FROM from_deliveries
        """)
        n_rows, n_m, n_reg = con.execute("""
            SELECT COUNT(*), COUNT(DISTINCT match_id),
                   SUM(CASE WHEN from_registry THEN 1 ELSE 0 END)
            FROM main.match_squads
        """).fetchone()
        print(f"  [OK]  main.match_squads synced: {n_rows:,} rows across {n_m:,} matches ({n_reg:,} from ESPN Playing XIs)", flush=True)
    finally:
        con.close()


def stage_verify_outputs(out_dir: Path, dry_run: bool, include_impact: bool = True) -> None:
    print("\n=== Stage 6: Integrity, Additivity & SNAPPY Codec Verification ===", flush=True)
    artifacts = [
        item for item in R2_ARTIFACTS
        if include_impact or not item[0].startswith("impact-ratings")
    ]
    if dry_run:
        for fname, _ in artifacts:
            print(f"  [DRY-RUN] Verify {out_dir / fname} (exists, non-empty, SNAPPY / valid JSON, zero NaN/Inf)", flush=True)
        print(f"  [DRY-RUN] Verify {out_dir / 'bouncer_v4_snapshots.parquet'} (SNAPPY, causal snapshots 2018-2026)", flush=True)
        return

    import numpy as np
    import pandas as pd
    import pyarrow.parquet as pq

    ratings_max_as_at = None
    for fname, _ in artifacts:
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
                svc = df["bowl_service_rating"].to_numpy(np.float64) if "bowl_service_rating" in df.columns else 0.0
                err_w = float(np.max(np.abs(df["bowl_rating"] - (df["bowl_econ_rating"] + df["bowl_wkt_rating"] + svc))))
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


def stage_upload_and_verify_r2(
    out_dir: Path,
    include_top10: bool,
    dry_run: bool,
    include_impact: bool = True,
) -> None:
    print("\n=== Stage 7: Cloudflare R2 Upload & Live HTTP 200 Verification ===", flush=True)
    items = [
        item for item in R2_ARTIFACTS
        if include_impact or not item[0].startswith("impact-ratings")
    ]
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

    cb_token = int(time.time())
    for fname, _ in items:
        local_path = out_dir / fname
        url = f"{R2_VERIFY_BASE}/cricket/{fname}?cb={cb_token}"
        if dry_run:
            print(f"  [DRY-RUN] HEAD {R2_PUBLIC_BASE}/cricket/{fname} -> assert HTTP 200 & Content-Length == local bytes", flush=True)
            continue
        expected_len = local_path.stat().st_size
        req = urllib.request.Request(
            url,
            method="HEAD",
            headers={"Cache-Control": "no-cache", "User-Agent": "bouncer-v4-refresh/1.0"},
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            status = resp.status
            cl = int(resp.headers.get("Content-Length", "-1"))
        if status != 200 or cl != expected_len:
            raise RuntimeError(f"Live verify mismatch for {url}: HTTP {status}, remote={cl} vs local={expected_len}")
        print(f"  [LIVE] HTTP {status} | {cl:>10,} bytes == local | {R2_VERIFY_BASE}/cricket/{fname}", flush=True)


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
    parser.add_argument("--skip-sync", action="store_true", help="Skip GitHub release sync, unified Cricinfo ingest, and match_squads update.")
    parser.add_argument("--skip-impact-ratings", action="store_true", help="Skip Stage 5d export_impact_ratings_r2.R (T20/ODI/Test opp-adj impact ratings).")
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
    print("  BOUNCER v4 + CRICKET R2 1-COMMAND AUTOMATED REFRESH RUNNER (PURE ESPN/CRICINFO)")
    print("=" * 88)
    print(f"  DB:              {db_path}")
    print(f"  Out dir:         {out_dir}")
    print(f"  Clean cache:     {clean_cache_dir}")
    print(f"  Flags:           skip_sync={args.skip_sync}, skip_impact={args.skip_impact_ratings}, skip_upload={args.skip_upload}, dry_run={args.dry_run}")

    if not args.dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)

    # Stages 1-3: Sync from pure ESPN/Cricinfo releases
    force_rebuild_hist = args.rebuild_hist
    if not args.skip_sync:
        staging_dir = out_dir / "_espn_release_staging"
        stage_download_releases(bouncerdata_repo, staging_dir, args.dry_run)
        _, needs_derived_rebuild = stage_delta_upsert_duckdb(db_path, bouncerdata_repo, bouncer_repo, args.dry_run)
        if needs_derived_rebuild:
            force_rebuild_hist = True
        stage_recent30_and_squads(db_path, args.dry_run)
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
    if force_rebuild_hist:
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

    # Stage 5b2: ESPN-ID Player Splits (phase, vs Pace/Spin, 5-way bowler subtype, balls-faced tempo, vs RHB/LHB)
    print("\n=== Stage 5b2: Player Splits (Phase, 5-Way Bowling Subtype, Balls-Faced Tempo) ===", flush=True)
    sp_script = bouncer_repo / "data-raw" / "release" / "build_player_splits_r2.py"
    run_step(
        "Run build_player_splits_r2.py (read_only=True)",
        [sys.executable, "-u", str(sp_script), "--db", str(db_path), "--out", str(out_dir / "player-splits.parquet")],
        dry_run=args.dry_run,
    )

    # Stage 5b3: Canonical ESPN-ID Player Meta Extra (ci_id for ESPN headshots + Cricinfo/Wikidata DOB)
    print("\n=== Stage 5b3: Player Meta Extra (ESPN Headshots ci_id + DOB) ===", flush=True)
    meta_script = bouncer_repo / "data-raw" / "release" / "build_player_meta_extra_r2.py"
    run_step(
        "Run build_player_meta_extra_r2.py (read_only=True)",
        [
            sys.executable, "-u", str(meta_script),
            "--db", str(db_path),
            "--people-csv", str(bouncerdata_repo / "source" / "cricsheet_people.csv"),
            "--out", str(out_dir / "player-meta-extra.parquet"),
        ],
        dry_run=args.dry_run,
    )

    # Stage 5c: Sort & multi-row-group shard per-player files so hyparquet prunes ~95% of bytes
    if not args.dry_run:
        import pyarrow.compute as _pc
        import pyarrow.parquet as _pq
        for _fname, _rg_size in [
            ("player-game-logs.parquet", 3000),
            ("player-season-stats-v3.parquet", 3000),
            ("player-splits.parquet", 3000),
            ("player-meta-extra.parquet", 1500),
            ("player-stat-forecasts.parquet", 1500),
        ]:
            _fpath = out_dir / _fname
            if _fpath.exists():
                _tbl = _pq.read_table(_fpath)
                if "player_id" in _tbl.column_names:
                    _idx = _pc.sort_indices(_tbl, sort_keys=[("player_id", "ascending")])
                    _pq.write_table(_tbl.take(_idx), _fpath, compression="SNAPPY", row_group_size=_rg_size, write_statistics=True)
                    print(f"  [SHARD] {_fname}: sorted by player_id ({_pq.ParquetFile(_fpath).num_row_groups} row groups)", flush=True)

    # Stage 5d: Opponent-adjusted + situational-lambda Impact Ratings (T20, ODI, Test)
    if not args.skip_impact_ratings:
        print("\n=== Stage 5d: Impact Ratings (T20/ODI/Test, Opponent-Adjusted + Situational Lambda) ===", flush=True)
        imp_script = bouncer_repo / "data-raw" / "release" / "export_impact_ratings_r2.R"
        imp_cmd = [
            "Rscript", str(imp_script),
            "--db", str(db_path),
            "--player-details", str(bouncerdata_repo / "source" / "bouncer_player_details.parquet"),
            "--out", str(out_dir / "impact-ratings.parquet"),
            "--out-weekly", str(out_dir / "impact-ratings-weekly.parquet"),
        ]
        run_step("Run export_impact_ratings_r2.R (read_only=True)", imp_cmd, cwd=str(bouncer_repo), dry_run=args.dry_run)
    else:
        print("\n=== Stage 5d: SKIPPED (--skip-impact-ratings) ===", flush=True)

    # Stage 6: Verify
    stage_verify_outputs(out_dir, args.dry_run, include_impact=not args.skip_impact_ratings)

    # Stage 7: Upload & live verify
    if not args.skip_upload:
        stage_upload_and_verify_r2(out_dir, args.include_top10, args.dry_run, include_impact=not args.skip_impact_ratings)
    else:
        print("\n=== Stage 7: SKIPPED (--skip-upload) ===", flush=True)

    print(f"\n=== ALL STAGES COMPLETE in {time.time() - t_start:.1f}s ===", flush=True)


if __name__ == "__main__":
    main()
