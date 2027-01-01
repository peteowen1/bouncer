# run_predictions_gha.R
# Lightweight prediction script for GitHub Actions.
#
# Data source hierarchy (mirrors pannaverse's Opta/FBref pattern):
#   - Cricinfo = PRIMARY (fixtures, recent results, most up-to-date)
#   - Cricsheet = SECONDARY (historical coverage for form/H2H/venue stats)
#   - Prediction caches = RATINGS (player skills, ELOs from heavy pipeline)
#
# Downloads prediction caches (parquets) from GitHub releases,
# loads them into a temporary DuckDB so existing SQL-based
# feature functions work unchanged, then generates predictions
# for upcoming fixtures.
#
# This script does NOT need the full 18GB DuckDB — it works with
# ~50MB of cached aggregates from the predictions-cache release.
#
# Prerequisites: Run upload_prediction_caches.R locally after
# the heavy pipeline to populate the predictions-cache release.

# 1. Setup ----

library(DBI)
library(duckdb)
library(arrow)
library(piggyback)
library(cli)
library(xgboost)

devtools::load_all()

cli_h1("Bouncer Predictions (GHA)")

REPO <- "peteowen1/bouncerdata"
FORMATS <- c("t20", "odi", "test")

# Where to download caches
cache_dir <- Sys.getenv("CACHE_DIR", file.path(tempdir(), "prediction_caches"))
dir.create(cache_dir, recursive = TRUE, showWarnings = FALSE)

# 2. Download prediction caches ----
cli_h2("Downloading prediction caches")

download_cache <- function(filename) {
  dest <- file.path(cache_dir, filename)
  if (file.exists(dest)) {
    cli_alert_info("Already have {filename}")
    return(TRUE)
  }
  tryCatch({
    pb_download(file = filename, repo = REPO, tag = "predictions-cache",
                dest = cache_dir)
    if (file.exists(dest)) {
      cli_alert_success("Downloaded {filename}")
      return(TRUE)
    }
    cli_alert_warning("File not found: {filename}")
    return(FALSE)
  }, error = function(e) {
    cli_alert_warning("Failed to download {filename}: {e$message}")
    return(FALSE)
  })
}

# Core files
has_cached_matches <- download_cache("matches.parquet")
download_cache("match_innings.parquet")
download_cache("team_elo.parquet")
download_cache("recent_lineups.parquet")
download_cache("match_squads.parquet")
download_cache("people_register.parquet")
download_cache("t20_pr2_unfloored_backfill_2010_2022.parquet")
download_cache("odi_pr2_unfloored_backfill_2003_2022.parquet")

# Per-format files
for (fmt in FORMATS) {
  download_cache(paste0(fmt, "_batter_skill_latest.parquet"))
  download_cache(paste0(fmt, "_bowler_skill_latest.parquet"))
  download_cache(paste0(fmt, "_batter_elo_latest.parquet"))
  download_cache(paste0(fmt, "_bowler_elo_latest.parquet"))
  download_cache(paste0(fmt, "_prediction_model.ubj"))
  download_cache(paste0(fmt, "_margin_model.ubj"))
  download_cache(paste0(fmt, "_team_skill_latest.parquet"))
  download_cache(paste0(fmt, "_venue_skill_latest.parquet"))
  download_cache(paste0(fmt, "_prediction_features.rds"))
}
download_cache("t20_props_v2_model.rds")

# Download Cricinfo fixtures (primary source — most up-to-date upcoming fixtures + results)
cli_h2("Downloading Cricinfo data (primary source)")
cricinfo_dir <- file.path(cache_dir, "cricinfo")
dir.create(cricinfo_dir, showWarnings = FALSE, recursive = TRUE)

for (f in c("fixtures.parquet")) {
  tryCatch({
    pb_download(file = f, repo = REPO, tag = "cricinfo", dest = cricinfo_dir)
    # pb_download only warns when an asset is missing from the release, so
    # check the file landed before reporting success.
    if (file.exists(file.path(cricinfo_dir, f))) {
      cli_alert_success("Downloaded cricinfo/{f}")
    } else {
      tbl <- tools::file_path_sans_ext(f)
      cli_alert_warning("Cricinfo {f} not found in the cricinfo release; cricinfo.{tbl} will not be loaded")
    }
  }, error = function(e) {
    cli_alert_warning("Cricinfo {f} not available: {e$message}")
  })
}

# Legacy Cricsheet matches fallback (only needed if predictions-cache/matches.parquet is absent)
cricsheet_dir <- file.path(cache_dir, "cricsheet")
dir.create(cricsheet_dir, showWarnings = FALSE, recursive = TRUE)
if (!isTRUE(has_cached_matches)) {
  cli_h2("Downloading Cricsheet matches fallback")
  tryCatch({
    pb_download(file = "matches.parquet", repo = REPO, tag = "cricsheet",
                dest = cricsheet_dir)
    cli_alert_success("Downloaded cricsheet matches (fallback)")
  }, error = function(e) {
    cli_alert_warning("Could not download cricsheet matches: {e$message}")
  })
}

# Download Player Rating v2 snapshots (optional - powers v14 ODI/T20 pr2 features)
cli_h2("Downloading Player Rating v2 snapshots (optional)")
pr2_dir <- file.path(cache_dir, "pr2")
dir.create(pr2_dir, showWarnings = FALSE, recursive = TRUE)

for (f in c("player_rating_history.parquet", "player_rating_v2.parquet")) {
  dest <- file.path(pr2_dir, f)
  if (file.exists(dest)) {
    cli_alert_info("Already have pr2/{f}")
  } else {
    tryCatch({
      pb_download(file = f, repo = REPO, tag = "player-rating-v2", dest = pr2_dir)
      if (file.exists(dest)) {
        cli_alert_success("Downloaded pr2/{f}")
      } else {
        cli_alert_warning("pr2/{f} not found in player-rating-v2 release")
      }
    }, error = function(e) {
      cli_alert_warning("pr2/{f} not available: {e$message}")
    })
  }
}

# 3. Build temporary DuckDB ----
cli_h2("Building temporary DuckDB from caches")

db_path <- file.path(tempdir(), "bouncer_predictions.duckdb")
if (file.exists(db_path)) file.remove(db_path)

conn <- dbConnect(duckdb(), db_path)
on.exit(dbDisconnect(conn, shutdown = TRUE))

# Create schemas
dbExecute(conn, "CREATE SCHEMA IF NOT EXISTS cricsheet")
dbExecute(conn, "CREATE SCHEMA IF NOT EXISTS cricinfo")
dbExecute(conn, "CREATE SCHEMA IF NOT EXISTS main")

# Load Cricinfo fixtures (primary source for upcoming + recent results)
cricinfo_fixtures_path <- file.path(cache_dir, "cricinfo", "fixtures.parquet")
if (file.exists(cricinfo_fixtures_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricinfo.fixtures AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", cricinfo_fixtures_path)
  ))
  fixture_count <- dbGetQuery(conn, "SELECT COUNT(*) as n FROM cricinfo.fixtures")$n
  cli_alert_success("Loaded cricinfo fixtures (primary): {format(fixture_count, big.mark=',')} rows")
}

# Load Cricinfo match metadata
cricinfo_matches_path <- file.path(cache_dir, "cricinfo", "matches.parquet")
if (file.exists(cricinfo_matches_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricinfo.matches AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", cricinfo_matches_path)
  ))
  cli_alert_success("Loaded cricinfo matches")
}

# Load Cricinfo innings
cricinfo_innings_path <- file.path(cache_dir, "cricinfo", "innings.parquet")
if (file.exists(cricinfo_innings_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricinfo.innings AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", cricinfo_innings_path)
  ))
  cli_alert_success("Loaded cricinfo innings")
}

# Load unified historical matches (prefer fresh predictions-cache/matches.parquet
# from bouncer.duckdb, which includes post-cutover ESPN matches, overs_per_innings,
# and match_id parity with match_innings.parquet and match_squads.parquet; fall back
# to retired cricsheet release only if predictions-cache copy is absent).
cricsheet_matches_path <- file.path(cache_dir, "cricsheet", "matches.parquet")
cached_matches_path <- file.path(cache_dir, "matches.parquet")

if (file.exists(cached_matches_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricsheet.matches AS SELECT DISTINCT ON (match_id) * FROM read_parquet('%s')",
    gsub("\\\\", "/", cached_matches_path)
  ))
  cli_alert_success("Loaded unified matches from prediction cache")
} else if (file.exists(cricsheet_matches_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricsheet.matches AS SELECT DISTINCT ON (match_id) * FROM read_parquet('%s')",
    gsub("\\\\", "/", cricsheet_matches_path)
  ))
  cli_alert_success("Loaded cricsheet matches (fallback)")
} else {
  cli_abort("No matches data available!")
}

# Load ESPN numeric <-> Cricsheet hex8 crosswalk into cricsheet.people_register
people_reg_path <- file.path(cache_dir, "people_register.parquet")
if (file.exists(people_reg_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricsheet.people_register AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", people_reg_path)
  ))
  n_xw <- dbGetQuery(conn, "SELECT COUNT(*) AS n FROM cricsheet.people_register")$n
  cli_alert_success("Loaded people_register crosswalk: {format(n_xw, big.mark=',')} rows")
}

# Load full historical white-ball squads into main.match_squads
match_squads_path <- file.path(cache_dir, "match_squads.parquet")
if (file.exists(match_squads_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE main.match_squads AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", match_squads_path)
  ))
  n_sq <- dbGetQuery(conn, "SELECT COUNT(*) AS n FROM main.match_squads")$n
  cli_alert_success("Loaded main.match_squads: {format(n_sq, big.mark=',')} rows")
}

match_count <- dbGetQuery(conn, "SELECT COUNT(*) as n FROM cricsheet.matches")$n
cli_alert_info("Cricsheet matches loaded: {format(match_count, big.mark=',')} (historical coverage)")

# Load match innings (from prediction cache — exported from DuckDB)
innings_path <- file.path(cache_dir, "match_innings.parquet")
if (file.exists(innings_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricsheet.match_innings AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", innings_path)
  ))
  cli_alert_success("Loaded match innings")
}

# Load team ELO
team_elo_path <- file.path(cache_dir, "team_elo.parquet")
if (file.exists(team_elo_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE main.team_elo AS SELECT * FROM read_parquet('%s')",
    gsub("\\\\", "/", team_elo_path)
  ))
  cli_alert_success("Loaded team ELO")
}

# Load player skills and ELO into format-specific tables
for (fmt in FORMATS) {
  # Batter skills
  batter_skill_path <- file.path(cache_dir, paste0(fmt, "_batter_skill_latest.parquet"))
  bowler_skill_path <- file.path(cache_dir, paste0(fmt, "_bowler_skill_latest.parquet"))

  if (file.exists(batter_skill_path) && file.exists(bowler_skill_path)) {
    # Create unified skill table with explicit VARCHAR types to avoid NULL type inference
    dbExecute(conn, sprintf(
      "CREATE TABLE main.%s_player_skill AS
       SELECT b.batter_id::VARCHAR AS batter_id, b.match_date, b.batter_scoring_index, b.batter_survival_rate, b.batter_balls_faced,
              CAST(NULL AS VARCHAR) AS bowler_id, CAST(NULL AS DOUBLE) AS bowler_economy_index,
              CAST(NULL AS DOUBLE) AS bowler_strike_rate, CAST(NULL AS INTEGER) AS bowler_balls_bowled,
              CAST(NULL AS VARCHAR) AS delivery_id
       FROM read_parquet('%s') b",
      fmt, gsub("\\\\", "/", batter_skill_path)
    ))
    dbExecute(conn, sprintf(
      "INSERT INTO main.%s_player_skill
       SELECT CAST(NULL AS VARCHAR), w.match_date, CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS INTEGER),
              w.bowler_id::VARCHAR, w.bowler_economy_index, w.bowler_strike_rate, w.bowler_balls_bowled,
              CAST(NULL AS VARCHAR)
       FROM read_parquet('%s') w",
      fmt, gsub("\\\\", "/", bowler_skill_path)
    ))
    cli_alert_success("Loaded {fmt} player skills")
  }

  # Player ELO
  batter_elo_path <- file.path(cache_dir, paste0(fmt, "_batter_elo_latest.parquet"))
  bowler_elo_path <- file.path(cache_dir, paste0(fmt, "_bowler_elo_latest.parquet"))

  if (file.exists(batter_elo_path) && file.exists(bowler_elo_path)) {
    dbExecute(conn, sprintf(
      "CREATE TABLE main.%s_3way_elo AS
       SELECT b.batter_id::VARCHAR AS batter_id, b.match_date, b.batter_run_elo_after, b.batter_wicket_elo_after,
              CAST(NULL AS VARCHAR) AS bowler_id, CAST(NULL AS DOUBLE) AS bowler_run_elo_after,
              CAST(NULL AS DOUBLE) AS bowler_wicket_elo_after, CAST(NULL AS VARCHAR) AS delivery_id
       FROM read_parquet('%s') b",
      fmt, gsub("\\\\", "/", batter_elo_path)
    ))
    dbExecute(conn, sprintf(
      "INSERT INTO main.%s_3way_elo
       SELECT CAST(NULL AS VARCHAR), w.match_date, CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
              w.bowler_id::VARCHAR, w.bowler_run_elo_after, w.bowler_wicket_elo_after,
              CAST(NULL AS VARCHAR)
       FROM read_parquet('%s') w",
      fmt, gsub("\\\\", "/", bowler_elo_path)
    ))
    cli_alert_success("Loaded {fmt} player 3-Way ELO")
  }
}

# Team and venue per-delivery skills (latest per team / venue), read by
# calc_match_features(). load_pre_match_inputs(strict = TRUE) aborts if absent.
for (fmt in FORMATS) {
  for (kind in c("team", "venue")) {
    path <- file.path(cache_dir, paste0(fmt, "_", kind, "_skill_latest.parquet"))
    if (file.exists(path)) {
      dbExecute(conn, sprintf("CREATE TABLE main.%s_%s_skill AS SELECT * FROM read_parquet('%s')",
                              fmt, kind, gsub("\\\\", "/", path)))
      cli_alert_success("Loaded {fmt} {kind} skills")
    }
  }
}

# Load recent lineups into deliveries table (for XI inference)
lineups_path <- file.path(cache_dir, "recent_lineups.parquet")
if (file.exists(lineups_path)) {
  dbExecute(conn, sprintf(
    "CREATE TABLE cricsheet.deliveries AS
     SELECT match_id, match_date, match_type, gender, team AS batting_team, team AS bowling_team,
            player_id AS batter_id, player_id AS bowler_id
     FROM read_parquet('%s')",
    gsub("\\\\", "/", lineups_path)
  ))
  cli_alert_success("Loaded recent lineups for XI inference")
}

# Load Player Rating v2 snapshots into main.player_rating_v2_snapshots (optional)
pr2_hist_path <- file.path(pr2_dir, "player_rating_history.parquet")
pr2_curr_path <- file.path(pr2_dir, "player_rating_v2.parquet")
pr2_selects <- character(0)
if (file.exists(pr2_hist_path)) {
  pr2_selects <- c(pr2_selects, sprintf(
    "SELECT split_part(LOWER(bucket), '_', 1) AS format,
            split_part(LOWER(bucket), '_', 2) AS gender,
            LOWER(role) AS role,
            CAST(player_id AS VARCHAR) AS player_id,
            CAST(as_at AS DATE) AS as_at,
            CAST(rating AS DOUBLE) AS rating
     FROM read_parquet('%s')
     WHERE LOWER(bucket) IN ('odi_male', 'odi_female', 't20_male', 't20_female')",
    gsub("\\\\", "/", pr2_hist_path)
  ))
}
if (file.exists(pr2_curr_path)) {
  pr2_selects <- c(pr2_selects, sprintf(
    "SELECT LOWER(format) AS format,
            LOWER(gender) AS gender,
            LOWER(role) AS role,
            CAST(player_id AS VARCHAR) AS player_id,
            CAST(as_at AS DATE) AS as_at,
            CAST(rating AS DOUBLE) AS rating
     FROM read_parquet('%s')
     WHERE LOWER(format) IN ('odi', 't20')",
    gsub("\\\\", "/", pr2_curr_path)
  ))
}
if (length(pr2_selects) > 0L) {
  tryCatch({
    dbExecute(conn, sprintf(
      "CREATE TABLE main.player_rating_v2_snapshots AS %s",
      paste(pr2_selects, collapse = " UNION ALL ")
    ))
    n_pr2 <- dbGetQuery(conn, "SELECT COUNT(*) AS n FROM main.player_rating_v2_snapshots")$n
    cli_alert_success("Loaded player_rating_v2_snapshots: {format(n_pr2, big.mark=',')} rows")
  }, error = function(e) {
    cli_alert_warning("Could not load player_rating_v2_snapshots: {e$message}")
  })
}

# 4. Get upcoming fixtures ----
cli_h2("Loading upcoming fixtures")

days_ahead <- as.integer(Sys.getenv("DAYS_AHEAD", "14"))
upcoming <- tryCatch(
  get_upcoming_matches(source = "remote", days_ahead = days_ahead),
  error = function(e) {
    cli_alert_warning("Could not load fixtures from remote Cricinfo: {e$message}")
    data.frame()
  }
)

if (nrow(upcoming) == 0 && file.exists(cricinfo_fixtures_path)) {
  today_str <- as.character(Sys.Date())
  cutoff_str <- as.character(Sys.Date() + days_ahead)
  upcoming <- tryCatch(
    dbGetQuery(conn, sprintf(
      "SELECT * FROM cricinfo.fixtures
       WHERE status IN ('PRE', 'LIVE')
         AND start_date IS NOT NULL
         AND substr(CAST(start_date AS VARCHAR), 1, 10) >= '%s'
         AND substr(CAST(start_date AS VARCHAR), 1, 10) <= '%s'
       ORDER BY start_date",
      today_str, cutoff_str
    )),
    error = function(e) {
      cli_alert_warning("Fallback query on cached cricinfo.fixtures failed: {e$message}")
      data.frame()
    }
  )
  if (nrow(upcoming) > 0) {
    cli_alert_info("Loaded {nrow(upcoming)} upcoming matches from cached cricinfo.fixtures")
  }
}

if (nrow(upcoming) == 0) {
  cli_alert_warning("No upcoming matches found in next {days_ahead} days")
  quit(save = "no", status = 0)  # on.exit handles disconnect
}

cli_alert_success("Found {nrow(upcoming)} upcoming matches")

# 5. Generate predictions ----
cli_h2("Generating predictions")

# Build home lookups once
all_matches <- dbGetQuery(conn,
  "SELECT team1, team2, venue, team_type, gender, match_type FROM cricsheet.matches")
home_lookups <- build_home_lookups(all_matches)

# Features come from calc_match_features(), the builder the models were
# trained on (via load_pre_match_inputs() / build_fixture_features()). The old
# single-match path, calculate_pre_match_features(), had drifted from it and
# gave every fixture the same default features (2026-10-13).
raw_fmt_vec <- if ("match_type" %in% names(upcoming)) {
  ifelse(!is.na(upcoming$match_type) & nzchar(trimws(as.character(upcoming$match_type))),
         as.character(upcoming$match_type),
         if ("format" %in% names(upcoming)) as.character(upcoming$format) else "t20")
} else if ("format" %in% names(upcoming)) {
  as.character(upcoming$format)
} else {
  rep("t20", nrow(upcoming))
}
title_vec <- if ("title" %in% names(upcoming)) as.character(upcoming$title) else rep(NA_character_, nrow(upcoming))
series_vec <- if ("series_name" %in% names(upcoming)) as.character(upcoming$series_name) else rep(NA_character_, nrow(upcoming))
upcoming$fmt <- resolve_fixture_format(raw_fmt_vec, title_vec, series_vec)
raw_norm_vec <- vapply(raw_fmt_vec, function(x) {
  tryCatch(normalize_format(if (is.na(x) || !nzchar(trimws(x))) "t20" else x), error = function(e) tolower(as.character(x)))
}, character(1))
n_fmt_fixed <- sum(upcoming$fmt != raw_norm_vec & upcoming$fmt %in% FORMATS, na.rm = TRUE)
if (n_fmt_fixed > 0L) {
  cli_alert_info("Corrected mislabelled fixture format on {n_fmt_fixed} fixture{?s} using title/series metadata")
}
upcoming$match_date <- as.Date(substr(as.character(upcoming$start_date), 1, 10))

predictions <- list()
t20_fixtures_for_props <- NULL
t20_feats_for_props <- NULL
for (fmt in intersect(FORMATS, unique(upcoming$fmt))) {
  fx <- upcoming[upcoming$fmt == fmt, , drop = FALSE]
  model_path <- file.path(cache_dir, paste0(fmt, "_prediction_model.ubj"))
  if (!file.exists(model_path)) {
    cli_alert_warning("No {fmt} model in the cache - skipping {nrow(fx)} fixture{?s}")
    next
  }
  model <- xgb.load(model_path)
  margin_model_path <- file.path(cache_dir, paste0(fmt, "_margin_model.ubj"))
  if (!file.exists(margin_model_path)) {
    cli_abort("No {fmt} margin model in the cache. The win-probability model takes predicted_margin as an input, so predicting without it gives wrong numbers. Re-run upload_prediction_caches.R.")
  }
  margin_model <- xgb.load(margin_model_path)

  inputs <- load_pre_match_inputs(conn, fmt, strict = TRUE)
  inputs <- augment_inputs_with_cricinfo_elo(inputs, conn, fmt)
  fx_col <- function(col_name) {
    if (col_name %in% names(fx)) fx[[col_name]] else rep(NA_character_, nrow(fx))
  }
  fixtures <- data.frame(
    match_id = as.character(fx$match_id), match_date = fx$match_date, match_type = fmt,
    team1 = fx$team1, team2 = fx$team2, gender = fx$gender,
    venue = fx_col("venue"), event_name = fx_col("series_name"),
    start_time = fx_col("start_time"), country = fx_col("country"),
    toss_winner = fx_col("toss_winner"), toss_decision = fx_col("toss_decision"),
    stringsAsFactors = FALSE)
  feats <- build_fixture_features(fixtures, inputs, home_lookups)
  if (identical(fmt, "t20")) {
    t20_fixtures_for_props <- fixtures
    t20_feats_for_props <- feats
  }
  probs <- predict_fixture_probs(feats, model, margin_model)

  lead_days_vec <- as.numeric(fixtures$match_date - Sys.Date())
  weather_applied_vec <- rep(FALSE, nrow(probs))
  fmt_model_version <- format_model_version(fmt, v14_applied = FALSE)
  fmt_model_type <- "xgboost"

  # Promote OOS-verified v14 T20 & ODI physics (Adaptive Kalman EKF, pr2
  # snapshots, Split Intl/Club Linear-Physics hybrid, causal Day-Night dew/venue).
  # Degrades gracefully to base XGBoost if any cache/fit step fails on GHA.
  if (fmt %in% c("t20", "odi") && nrow(probs) > 0L) {
    feat_rds_path <- file.path(cache_dir, paste0(fmt, "_prediction_features.rds"))
    hist_features_df <- if (file.exists(feat_rds_path)) {
      tryCatch({
        rds_obj <- readRDS(feat_rds_path)
        rds_obj$all %||% rds_obj$train
      }, error = function(e) {
        cli_alert_warning("Could not read {basename(feat_rds_path)}: {conditionMessage(e)}")
        NULL
      })
    } else {
      NULL
    }
    bf_name <- if (identical(fmt, "t20")) {
      "t20_pr2_unfloored_backfill_2010_2022.parquet"
    } else {
      "odi_pr2_unfloored_backfill_2003_2022.parquet"
    }
    bf_cache_path <- file.path(cache_dir, bf_name)
    pr2_bf_arg <- if (file.exists(bf_cache_path)) bf_cache_path else NULL

    v14_res <- tryCatch(
      score_v14_whiteball_fixtures(
        fmt = fmt,
        fixtures = fixtures,
        feats = feats,
        base_probs = probs,
        inputs = inputs,
        conn = conn,
        hist_features_df = hist_features_df,
        pr2_backfill_path = pr2_bf_arg
      ),
      error = function(e) {
        cli_alert_warning("{toupper(fmt)} v14 scoring failed, falling back to base XGBoost: {conditionMessage(e)}")
        NULL
      }
    )

    if (!is.null(v14_res)) {
      probs <- v14_res$probs
      fmt_model_version <- v14_res$model_version
      fmt_model_type <- v14_res$model_type
      dg <- v14_res$diagnostics
      cli_alert_info(paste0(
        "{toupper(fmt)} {fmt_model_version} active: ",
        "{dg$n_hist_kalman} Kalman history matches, ",
        "xi={dg$xi_rating_source_used %||% 'v2'} (v4={isTRUE(dg$v4_active)}:{dg$v4_mode %||% 'none'} {dg$n_v4_upcoming %||% 0L}/{dg$n_upcoming}), ",
        "pr2={dg$pr2_active} ({dg$n_pr2_train} train / {dg$n_pr2_upcoming}/{dg$n_upcoming} upcoming), ",
        "jbb={isTRUE(dg$jbb_active)} ({dg$n_jbb_train %||% 0L} train / {dg$n_jbb_upcoming %||% 0L}/{dg$n_upcoming} upcoming), ",
        "night={dg$n_night_upcoming}, dew_belt={dg$n_dew_belt_upcoming}, ",
        "toss_applied={dg$n_toss_applied}, mean |shift|={round(dg$mean_abs_shift_pp, 2)}pp vs XGB"
      ))
    }
  }

  # Promote OOS-verified Test v15 Hierarchical Antisymmetric Linear-Physics
  # (exact 3-class orientation symmetry + causal era/venue draw head + guarded
  # lead-time-damped live forecast rain when match_date is within 4 days).
  # Degrades gracefully to legacy v13_test5d era-shifted XGBoost if fit fails.
  if (fmt == "test" && nrow(probs) > 0L) {
    n_t <- nrow(probs)
    r5_vec <- rep(NA_real_, n_t)
    rd_vec <- rep(NA_real_, n_t)
    era_vec <- character(n_t)

    for (k in seq_len(n_t)) {
      is_intl <- identical(as.character(feats$team_type_resolved[k]), "international")
      is_men <- !identical(tolower(as.character(fixtures$gender[k])), "female")
      is_dev_side <- grepl(
        "\\b(A|U19|XI)\\b",
        paste(fixtures$team1[k], fixtures$team2[k], fixtures$event_name[k])
      )
      era_vec[k] <- if (is_intl && is_men && !is_dev_side) "test_5d" else "fc_4d"

      ld_k <- lead_days_vec[k]
      if (is.finite(ld_k) && ld_k >= -1 && ld_k <= 4 &&
          !is.na(fixtures$venue[k]) && nzchar(trimws(fixtures$venue[k]))) {
        fc <- tryCatch({
          coords <- geocode_venue(fixtures$venue[k], max_retries = 1)
          if (!is.null(coords) && is.finite(coords$lat) && is.finite(coords$lon)) {
            match_days_k <- if (identical(era_vec[k], "test_5d")) 5L else 4L
            fetch_forecast_weather(
              coords$lat, coords$lon, fixtures$match_date[k],
              match_days = match_days_k
            )
          } else {
            NULL
          }
        }, error = function(e) {
          cli_alert_warning("Live forecast skipped for {fixtures$venue[k]}: {conditionMessage(e)}")
          NULL
        })
        if (!is.null(fc) && nrow(fc) > 0L && is.finite(fc$rain_total[1])) {
          r5_vec[k] <- as.numeric(fc$rain_total[1])
          rd_vec[k] <- if (is.finite(fc$rain_days[1])) as.numeric(fc$rain_days[1]) else NA_real_
          weather_applied_vec[k] <- TRUE
        }
      }
    }

    feat_rds_path <- file.path(cache_dir, "test_prediction_features.rds")
    hist_test_df <- if (file.exists(feat_rds_path)) {
      tryCatch({
        rds_obj <- readRDS(feat_rds_path)
        rds_obj$all %||% rds_obj$train
      }, error = function(e) {
        cli_alert_warning("Could not read {basename(feat_rds_path)}: {conditionMessage(e)}")
        NULL
      })
    } else {
      NULL
    }

    v15_test_res <- tryCatch(
      score_v15_test_fixtures(
        fixtures = fixtures,
        feats = feats,
        base_probs = probs,
        inputs = inputs,
        hist_features_df = hist_test_df,
        rain_5d_mm = r5_vec,
        rain_days = rd_vec,
        lead_days = ifelse(is.finite(lead_days_vec), lead_days_vec, 7)
      ),
      error = function(e) {
        cli_alert_warning("TEST v15_hier_lp scoring failed, falling back to v13_test5d: {conditionMessage(e)}")
        NULL
      }
    )

    if (!is.null(v15_test_res)) {
      probs <- v15_test_res$probs
      fmt_model_version <- v15_test_res$model_version
      fmt_model_type <- v15_test_res$model_type
      dg_t <- v15_test_res$diagnostics
      cli_alert_info(paste0(
        "TEST {fmt_model_version} active: ",
        "{dg_t$n_train} historical matches ({dg_t$n_decisive} decisive / {dg_t$n_draws} draws), ",
        "lam_cond={dg_t$best_lam_cond}, lam_draw={dg_t$best_lam_draw}, ",
        "weather={sum(weather_applied_vec)}/{n_t}, mean |shift|={round(dg_t$mean_abs_shift_pp, 2)}pp vs XGB"
      ))
    } else {
      fmt_model_version <- format_model_version("test", v14_applied = FALSE)
      for (k in seq_len(n_t)) {
        adj <- adjust_test_draw_with_weather(
          probs$team1_win_prob[k], probs$draw_prob[k], probs$team2_win_prob[k],
          rain_5d_mm = r5_vec[k],
          rain_days = rd_vec[k],
          format_era = era_vec[k],
          lead_days = if (is.finite(lead_days_vec[k])) lead_days_vec[k] else 7
        )
        probs$team1_win_prob[k] <- adj$p_t1[1]
        probs$draw_prob[k] <- adj$p_draw[1]
        probs$team2_win_prob[k] <- adj$p_t2[1]
      }
      cli_alert_info(
        "TEST {fmt_model_version} fallback draw adjustment applied ({sum(weather_applied_vec)}/{n_t} with live forecast weather)"
      )
    }
  }

  out <- data.frame(
    prediction_id = paste0(probs$match_id, "_", fmt_model_version), match_id = probs$match_id,
    format = fmt, model_version = fmt_model_version, model_type = fmt_model_type,
    prediction_date = Sys.time(),
    team1 = fixtures$team1, team2 = fixtures$team2, team_type = feats$team_type_resolved,
    team1_win_prob = probs$team1_win_prob, draw_prob = probs$draw_prob,
    team2_win_prob = probs$team2_win_prob, stringsAsFactors = FALSE)
  out$predicted_winner <- ifelse(out$team1_win_prob >= out$team2_win_prob, out$team1, out$team2)
  out$confidence <- pmax(out$team1_win_prob, out$team2_win_prob)
  out$actual_winner <- NA_character_
  out$prediction_correct <- NA
  out$team1_elo_found <- feats$team1_elo_found
  out$team2_elo_found <- feats$team2_elo_found
  out$team1_in_history <- feats$team1_in_history
  out$team2_in_history <- feats$team2_in_history
  out$lead_days <- lead_days_vec
  out$weather_applied <- weather_applied_vec
  predictions[[fmt]] <- out
  cli_alert_success(paste0(
    "{toupper(fmt)}: {nrow(out)} fixture{?s}, team1 win prob ",
    "{round(min(out$team1_win_prob), 3)}-{round(max(out$team1_win_prob), 3)}, ",
    "{length(unique(round(out$team1_win_prob, 4)))} distinct"))
}

# Fail loudly rather than publish predictions built on default features
# (2026-10-13: every fixture defaulted for months while the run stayed green).
skipped <- upcoming[!upcoming$fmt %in% FORMATS, , drop = FALSE]
if (nrow(skipped) > 0) {
  cli_alert_warning("{nrow(skipped)} fixture{?s} in formats with no model skipped: {paste(unique(skipped$fmt), collapse = ', ')}")
}
pred_all <- do.call(rbind, predictions)
n_expected <- sum(upcoming$fmt %in% FORMATS)
if (is.null(pred_all) || nrow(pred_all) != n_expected) {
  cli_abort("Predicted {NROW(pred_all)} of {n_expected} fixtures in supported formats")
}
check_fixture_coverage(pred_all)
# Teams with no history at all pass the check above (they legitimately get
# defaults), but a prediction built on defaults is a wrong favourite, not a
# prediction (Zimbabwe v Afghanistan 87.4%, 2026-11-06, #89): withhold it.
pred_all <- drop_unrated_fixtures(pred_all)

# Cleanup DB (on.exit handles disconnect, just remove temp file)
if (file.exists(db_path)) file.remove(db_path)

# 6. Export predictions ----
cli_h2("Exporting predictions")

if (length(predictions) > 0) {
  pred_df <- pred_all

  output_dir <- Sys.getenv("OUTPUT_DIR", file.path(tempdir(), "predictions_output"))
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)

  pred_path <- file.path(output_dir, "predictions.parquet")
  # Use snappy (not zstd) so browser-side hyparquet on inthegame.blog can read directly from R2
  write_parquet(pred_df, pred_path, compression = "snappy")
  cli_alert_success("Saved {nrow(pred_df)} predictions to {pred_path}")

  pred_csv_path <- file.path(output_dir, "predictions.csv")
  write.csv(pred_df, pred_csv_path, row.names = FALSE)
  cli_alert_success("Saved predictions CSV")

  # Dated history (issue #88): one new file per publish, never replaced. Written
  # on every run; uploaded before predictions-latest so that if the history
  # upload fails, the run stops with predictions-latest still unchanged.
  published_utc <- as.POSIXct(Sys.time(), tz = "UTC")
  history <- build_prediction_history(pred_df, published_utc)
  history_path <- write_prediction_history(history, output_dir, published_utc)
  cli_alert_success("Saved {nrow(history)} history rows to {basename(history_path)}")

  # Upload to predictions-latest release
  upload_predictions <- as.logical(Sys.getenv("UPLOAD_PREDICTIONS", "true"))
  if (upload_predictions) {
    cli_h2("Uploading predictions")
    tryCatch(
      pb_release_create(repo = REPO, tag = "predictions-history", name = "Prediction history"),
      error = function(e) cli_alert_info("Release predictions-history already exists")
    )
    history_name <- basename(history_path)
    existing <- pb_list(repo = REPO, tag = "predictions-history")
    if (history_name %in% existing$file_name) {
      cli_abort("{history_name} is already in predictions-history. History files are never replaced; predictions-latest was not touched.")
    }
    pb_upload(history_path, repo = REPO, tag = "predictions-history", overwrite = FALSE)
    cli_alert_success("Uploaded {history_name} to predictions-history")

    tryCatch(
      pb_release_create(repo = REPO, tag = "predictions-latest", name = "Match Predictions"),
      error = function(e) cli_alert_info("Release already exists")
    )
    pb_upload(pred_path, repo = REPO, tag = "predictions-latest", overwrite = TRUE)
    pb_upload(pred_csv_path, repo = REPO, tag = "predictions-latest", overwrite = TRUE)
    cli_alert_success("Uploaded to predictions-latest release")
  }

  # Score Cricket T20 Props v2 (Total Sixes, Powerplay O1-6, First-Innings Runs)
  # Emits t20_props_predictions.parquet alongside predictions.parquet without
  # modifying predictions.parquet schema or model_version values.
  if (!is.null(t20_fixtures_for_props) && nrow(t20_fixtures_for_props) > 0L) {
    props_model_candidates <- c(
      file.path(cache_dir, "t20_props_v2_model.rds"),
      Sys.getenv("T20_PROPS_MODEL_PATH", "")
    )
    props_model_path <- props_model_candidates[nzchar(props_model_candidates) & file.exists(props_model_candidates)][1L]
    if (!is.na(props_model_path) && nzchar(props_model_path)) {
      tryCatch({
        cli_h2("Scoring T20 Props v2 (Sixes / Powerplay O1-6 / 1st-Innings Runs)")
        props_model <- load_cricket_t20_props_v2(props_model_path)
        t1_ok <- !is.na(t20_fixtures_for_props$team1) & nzchar(trimws(t20_fixtures_for_props$team1)) &
          !grepl("^(TBA|TBC|TBD)$", trimws(t20_fixtures_for_props$team1), ignore.case = TRUE)
        t2_ok <- !is.na(t20_fixtures_for_props$team2) & nzchar(trimws(t20_fixtures_for_props$team2)) &
          !grepl("^(TBA|TBC|TBD)$", trimws(t20_fixtures_for_props$team2), ignore.case = TRUE)
        keep_props <- t1_ok & t2_ok & !duplicated(as.character(t20_fixtures_for_props$match_id))
        props_fx <- t20_fixtures_for_props[keep_props, , drop = FALSE]
        props_ft <- if (!is.null(t20_feats_for_props) && nrow(t20_feats_for_props) == nrow(t20_fixtures_for_props)) {
          t20_feats_for_props[keep_props, , drop = FALSE]
        } else {
          NULL
        }
        props_df <- score_t20_props_v2_fixtures(
          fixtures = props_fx,
          model = props_model,
          feats = props_ft,
          pre_toss = "auto"
        )
        props_parquet_path <- file.path(output_dir, "t20_props_predictions.parquet")
        props_csv_path <- file.path(output_dir, "t20_props_predictions.csv")
        write_parquet(props_df, props_parquet_path, compression = "snappy")
        write.csv(props_df, props_csv_path, row.names = FALSE)
        cli_alert_success("Saved {nrow(props_df)} T20 Props v2 predictions to {props_parquet_path}")
        if (upload_predictions) {
          pb_upload(props_parquet_path, repo = REPO, tag = "predictions-latest", overwrite = TRUE)
          pb_upload(props_csv_path, repo = REPO, tag = "predictions-latest", overwrite = TRUE)
          cli_alert_success("Uploaded t20_props_predictions.parquet to predictions-latest release")
        }
      }, error = function(e) {
        cli_alert_warning("T20 Props v2 scoring skipped (non-fatal): {conditionMessage(e)}")
      })
    } else {
      cli_alert_info("t20_props_v2_model.rds not present in cache; skipping T20 Props v2 scoring")
    }
  }

  # Write output for GHA summary
  output_file <- Sys.getenv("GITHUB_OUTPUT", "")
  if (nzchar(output_file)) {
    cat(sprintf("prediction_count=%d\n", nrow(pred_df)), file = output_file, append = TRUE)
    cat(sprintf("formats=%s\n", paste(unique(pred_df$model_type), collapse = ",")),
        file = output_file, append = TRUE)
  }
} else {
  cli_alert_warning("No predictions generated")
}

cli_h1("Predictions Complete!")
