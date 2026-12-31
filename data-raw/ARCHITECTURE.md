# Bouncer Production Pipeline Architecture

This document maps the **5 live production pipelines** powering `bouncer`, `peteowen1/bouncerdata` releases, and [inthegame.blog/cricket](https://inthegame.blog/cricket/).

---

## 1. Daily Data Ingestion (`bouncerdata` GitHub Actions)

- **`espn-daily.yml`** - Daily Akamai-free ESPNcricinfo ball-by-ball discovery and sync across 12 format/gender buckets (`espn-playbyplay` release: 37k+ matches, 18.4M deliveries, 1999-present), plus weekly Monday refreshes of `xCatch` fielding (`fielding-ratings.parquet`) and Hawkeye *Stuff+* (`hawkeye-skill.parquet`).
- **`cricinfo-daily.yml`** - Daily ESPNcricinfo Hawkeye bundle scrape (`cricinfo` release).
- **`foxsports-daily.yml`** - Daily Australian domestic scrape (`foxsports` release).
- **`build-blog-data.yml`** - Syncs updated analytics Parquets (`fielding-ratings.parquet`, `hawkeye-skill.parquet`, predictions) to Cloudflare R2 (`data.inthegame.blog/cricket/`).

## 2. Daily Ratings & R2 Suite (`data-raw/release/sync_and_refresh_v4_r2.py`)

Scheduled locally via `data-raw/release/register_r2_refresh_task.ps1` (outputs to `bouncerdata/r2_cache/` by default, overridable via `BOUNCER_V4_OUT_DIR` / `BOUNCER_V4_CLEAN_CACHE`):

1. **Unified DuckDB sync:** pulls latest `espn-playbyplay` release, runs `bouncerdata/scripts/build_unified_cricinfo.py`, ingests into `bouncer.duckdb` (`ingest_unified_cricinfo(replace_cricsheet_views = TRUE)`), and updates derived RAA / WP tables (`build_cricsheet_raa()`, `build_cricsheet_win_probability()`).
2. **Player Ratings (`data-raw/ratings/player/v4/build_bouncer_v4_r2.py`):** trains and scores the 4-family opponent- and competition-adjusted player rating ensemble (Multi-Horizon Ridge, Adaptive Kalman, Plackett-Luce / Ball-Level Bradley-Terry, Online Glicko-2 + bridge competition offsets + longitudinal ageing curves + Bayesian layoff decay), writing `player-ratings-v3.parquet` and `rating-validation-oos-v3.json`.
3. **Team BOUNCER, Venues & Logs (`data-raw/release/build_bouncer_v3_r2.R`):** builds `{t20,odi,test}-teams.parquet`, `{t20,odi,test}-venues.parquet`, `player-season-stats-v3.parquet`, `player-game-logs.parquet`, and `player-values-v2.parquet`.
4. **Stat Forecasts & Impact Ratings (`eval_cricket_player_stat_forecasts_oos.R`, `data-raw/release/export_impact_ratings_r2.R`):** builds `player-stat-forecasts.parquet`, `stat-forecast-oos.json`, `impact-ratings.parquet`, and `impact-ratings-weekly.parquet`.
5. **Verification & Atomic R2 Upload:** asserts additive rating identities, zero duplicate venues, and SNAPPY compression before uploading all 15 artifacts to Cloudflare R2 (`data.inthegame.blog/cricket/`).

## 3. Daily Pre-Match & Props Predictions (`bouncer` GitHub Actions)

- **`predictions-pipeline.yml`** -> `data-raw/models/pre-match/run_predictions_gha.R`
  - Downloads prediction caches (`predictions-cache` release, uploaded locally via `data-raw/release/upload_prediction_caches.R`).
  - Scores upcoming T20, ODI, and Test fixtures (`R/t20_champion_model.R`, `R/test_champion_model.R`, `R/v14_live_scoring.R`, `R/match_linear_physics.R`, `R/weather.R`) and T20 player props (`R/t20_props_v2.R`).
  - Archives immutable timestamped snapshots to `predictions-history` and publishes `predictions.parquet` / `.csv` + `t20_props_predictions.parquet` / `.csv` to `predictions-latest`, then dispatches `build-blog-data.yml`.
- **`t20-explorer-r2-refresh.yml`** -> `data-raw/build_t20_explorer_parquets.py` + `data-raw/release/export_impact_ratings_r2.R`
  - Refreshes browser-safe T20 Explorer parquets (`t20_explorer_{matches,innings,overs,players}.parquet`) and impact ratings on R2.

## 4. Live Post-Toss Repricing & Prop Pricing

- **Post-Toss / Confirmed-XI Repricing:** `R/live_post_toss.R`, `R/post_toss_pricing.R`, and `data-raw/models/pre-match/live_toss_reprice.R`.
- **Player Props & Soft Markets:** `R/player_props_dist.R`, `R/player_prop_markets.R`, `R/player_stat_forecast.R`, `data-raw/export_t20_props_model_r2.py`, and `scripts/autoresearch_player_props/candidate.py`.
- **In-Match / Stumps Win Probability:** `R/in_match_prediction.R` and `R/win_probability_dual_track.R`.

## 5. Offline Model Retraining Scripts

- **Agnostic & Full Ball-Outcome Models:** `data-raw/models/ball-outcome/01_train_agnostic_model.R`, `02_train_full_model.R`, `eval_ball_outcome_dual_track_oos.R`, `eval_test_ball_outcome_dual_track_oos.R`.
- **In-Match Projected Score & WP:** `data-raw/models/in-match/01_prepare_all_formats.R` through `08_test_win_probability_v3.R`, `run_in_match_pipeline.R`.
- **Pre-Match Feature Build & Training:** `data-raw/models/pre-match/02_calculate_pre_match_features.R`, `03_train_prediction_model.R`, `run_pre_match_pipeline.R`.
- **Historical `pr2` Snapshots:** `data-raw/ratings/player/rating-v2/backfill_{odi,t20}_pr2_snapshots.R`, `01_build_player_ratings_v2.R`.
- **Data Health Checks:** `data-raw/validation/run_all_checks.R` (`validate_schema.R`, `validate_data_quality.R`, `player_id_integrity.R`, `wp_table_checks.R`).
