#!/usr/bin/env python3
"""Unit tests for sync_and_refresh_v4_r2.py R2 verification & wiring guards."""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

RELEASE_DIR = Path(__file__).resolve().parent
if str(RELEASE_DIR) not in sys.path:
    sys.path.insert(0, str(RELEASE_DIR))

import sync_and_refresh_v4_r2 as sr  # noqa: E402


def _write_snappy(df: pd.DataFrame, path: Path) -> None:
    df.to_parquet(path, index=False, compression="snappy")


def _seed_valid_out_dir(out_dir: Path, forecast_as_at: str = "2026-12-17", dup_venue: bool = False) -> None:
    buckets = ["t20-male", "t20-female", "odi-male", "odi-female", "test-male", "test_intl-male"]
    ratings = pd.DataFrame({
        "bucket": buckets,
        "player_id": [f"p{i}" for i in range(6)],
        "as_at": ["2026-12-17"] * 6,
        "bat_run_rating": [1.0] * 6,
        "bat_wkt_rating": [0.5] * 6,
        "bat_rating": [1.5] * 6,
        "bowl_econ_rating": [0.2] * 6,
        "bowl_wkt_rating": [0.3] * 6,
        "bowl_service_rating": [0.4] * 6,
        "bowl_rating": [0.9] * 6,
        "field_rating": [0.1] * 6,
        "bouncer_rating": [2.5] * 6,
    })
    _write_snappy(ratings, out_dir / "player-ratings-v3.parquet")

    (out_dir / "rating-validation-oos-v3.json").write_text(
        json.dumps({"oos_bakeoff": {}, "live_summary": {}}), encoding="utf-8"
    )
    (out_dir / "stat-forecast-oos.json").write_text(
        json.dumps({"t20_men": {"oos_max_date": "2026-12-17"}, "odi_men": {"oos_max_date": "2026-12-17"}}),
        encoding="utf-8",
    )

    for fmt in ("t20", "odi", "test"):
        _write_snappy(
            pd.DataFrame({"team": ["Australia"], "gender": ["male"], "team_bouncer_rating": [12.5], "xi_n_rated": [11]}),
            out_dir / f"{fmt}-teams.parquet",
        )
        venues_df = pd.DataFrame({
            "venue": ["MCG", "MCG"] if (dup_venue and fmt == "t20") else ["MCG", "SCG"],
            "gender": ["male", "male"],
            "par_score": [165.0, 162.0],
        })
        _write_snappy(venues_df, out_dir / f"{fmt}-venues.parquet")

    _write_snappy(pd.DataFrame({"player_id": ["p0"], "season": ["Career"]}), out_dir / "player-season-stats-v3.parquet")
    _write_snappy(pd.DataFrame({"player_id": ["p0"], "match_id": ["m1"]}), out_dir / "player-game-logs.parquet")
    _write_snappy(pd.DataFrame({"player_id": ["p0"], "split_type": ["phase"]}), out_dir / "player-splits.parquet")
    _write_snappy(pd.DataFrame({"player_id": ["253802"], "ci_id": ["253802"], "dob": ["1988-11-05"]}), out_dir / "player-meta-extra.parquet")
    _write_snappy(pd.DataFrame({"player_id": ["p0"], "wpa_total": [1.2]}), out_dir / "player-values-v2.parquet")

    fc_df = pd.DataFrame({
        "format": ["T20", "ODI"],
        "gender": ["male", "male"],
        "as_at": [forecast_as_at, forecast_as_at],
        "player_id": ["p0", "p0"],
        "exp_runs": [24.5, 38.2],
        "exp_wickets": [1.1, 1.4],
    })
    _write_snappy(fc_df, out_dir / "player-stat-forecasts.parquet")
    _write_snappy(
        pd.DataFrame({"player_id": ["p0"], "format": ["T20"], "gender": ["male"], "bat_impact_100": [12.3]}),
        out_dir / "impact-ratings.parquet",
    )
    _write_snappy(
        pd.DataFrame({"player_id": ["p0"], "format": ["T20"], "gender": ["male"], "period_date": ["2026-12-01"], "bat_impact_100": [12.3]}),
        out_dir / "impact-ratings-weekly.parquet",
    )


class TestSyncAndRefreshV4R2(unittest.TestCase):
    def test_stat_forecast_and_impact_artifacts_registered(self) -> None:
        names = [fname for fname, _ in sr.R2_ARTIFACTS]
        self.assertIn("player-splits.parquet", names)
        self.assertIn("player-meta-extra.parquet", names)
        self.assertIn("player-stat-forecasts.parquet", names)
        self.assertIn("stat-forecast-oos.json", names)
        self.assertIn("impact-ratings.parquet", names)
        self.assertIn("impact-ratings-weekly.parquet", names)

    def test_normalize_iso_dob_handles_iso_and_cricinfo_dict(self) -> None:
        import build_player_meta_extra_r2 as pm
        self.assertEqual(pm.normalize_iso_dob("1988-11-05"), "1988-11-05")
        self.assertEqual(pm.normalize_iso_dob("{'date': 5, 'month': 11, 'year': 1988}"), "1988-11-05")
        self.assertIsNone(pm.normalize_iso_dob(""))
        self.assertIsNone(pm.normalize_iso_dob("{'date': 31, 'month': 2, 'year': 1995}"))
        self.assertIsNone(pm.normalize_iso_dob("1800-01-01"))

    def test_dry_run_includes_espn_sync_stage_5b_5d_and_uploads(self) -> None:
        script = RELEASE_DIR / "sync_and_refresh_v4_r2.py"
        res = subprocess.run(
            [sys.executable, str(script), "--dry-run"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertIn("espn-playbyplay", res.stdout)
        self.assertIn("build_unified_cricinfo.py", res.stdout)
        self.assertIn("ingest_unified_cricinfo", res.stdout)
        self.assertNotIn("recently_played_30_json.zip", res.stdout)
        self.assertIn("eval_cricket_player_stat_forecasts_oos.R", res.stdout)
        self.assertIn("build_player_splits_r2.py", res.stdout)
        self.assertIn("build_player_meta_extra_r2.py", res.stdout)
        self.assertIn("export_impact_ratings_r2.R", res.stdout)
        self.assertIn("R2 PUT cricket/player-splits.parquet", res.stdout)
        self.assertIn("R2 PUT cricket/player-meta-extra.parquet", res.stdout)
        self.assertIn("R2 PUT cricket/player-stat-forecasts.parquet", res.stdout)
        self.assertIn("R2 PUT cricket/stat-forecast-oos.json", res.stdout)
        self.assertIn("R2 PUT cricket/impact-ratings.parquet", res.stdout)
        self.assertIn("R2 PUT cricket/impact-ratings-weekly.parquet", res.stdout)

    def test_verify_outputs_passes_on_fresh_deduped_suite(self) -> None:
        with tempfile.TemporaryDirectory() as tmpd:
            out_dir = Path(tmpd)
            _seed_valid_out_dir(out_dir, forecast_as_at="2026-12-17", dup_venue=False)
            sr.stage_verify_outputs(out_dir, dry_run=False)

    def test_verify_outputs_rejects_stale_stat_forecasts(self) -> None:
        with tempfile.TemporaryDirectory() as tmpd:
            out_dir = Path(tmpd)
            _seed_valid_out_dir(out_dir, forecast_as_at="2026-10-06", dup_venue=False)
            with self.assertRaisesRegex(AssertionError, "stale"):
                sr.stage_verify_outputs(out_dir, dry_run=False)

    def test_verify_outputs_rejects_duplicate_venues(self) -> None:
        with tempfile.TemporaryDirectory() as tmpd:
            out_dir = Path(tmpd)
            _seed_valid_out_dir(out_dir, forecast_as_at="2026-12-17", dup_venue=True)
            with self.assertRaisesRegex(AssertionError, "duplicate"):
                sr.stage_verify_outputs(out_dir, dry_run=False)


if __name__ == "__main__":
    unittest.main()
