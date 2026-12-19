#!/usr/bin/env Rscript
# Strict Time-Forward OOS Benchmark: Cricket Next-Game Player Stat Forecaster
# ===========================================================================
# Trains strictly on matches <= 2024-12-31 and evaluates strictly OOS on
# untouched holdout matches >= 2025-01-01 across T20 Men and ODI Men.
#
# Reads C:/dev/bouncerverse/bouncerdata/bouncer.duckdb STRICTLY read_only = TRUE.
#
# Outputs:
#   - C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/r2_enriched/stat-forecast-oos.json
#   - C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/r2_enriched/player-stat-forecasts.parquet (SNAPPY)

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(jsonlite)
  library(arrow)
})

# Load bouncer package functions (includes R/player_stat_forecast.R)
.self_fc <- tryCatch(normalizePath(sys.frame(1)$ofile), error = function(e) NA_character_)
if (is.na(.self_fc)) {
  .a_fc <- commandArgs(trailingOnly = FALSE)
  .self_fc <- sub("^--file=", "", .a_fc[grepl("^--file=", .a_fc)])[1]
}
.pkg_fc <- if (!is.na(.self_fc) && nzchar(.self_fc)) {
  normalizePath(file.path(dirname(.self_fc), "..", "..", ".."), mustWork = FALSE)
} else {
  "C:/dev/bouncerverse/bouncer"
}
if (!file.exists(file.path(.pkg_fc, "DESCRIPTION"))) {
  .pkg_fc <- "C:/dev/bouncerverse/bouncer"
}
if (requireNamespace("pkgload", quietly = TRUE)) {
  pkgload::load_all(.pkg_fc, quiet = TRUE)
} else if (requireNamespace("devtools", quietly = TRUE)) {
  devtools::load_all(.pkg_fc, quiet = TRUE)
} else {
  source(file.path(.pkg_fc, "R", "event_tiers.R"))
  source(file.path(.pkg_fc, "R", "player_stat_forecast.R"))
}

.resolve_env_path <- function(vars, default) {
  for (v in vars) {
    val <- Sys.getenv(v, "")
    if (nzchar(val)) return(val)
  }
  default
}

DB_PATH <- .resolve_env_path(
  c("BOUNCER_DB"),
  "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
)
OUT_DIR <- .resolve_env_path(
  c("BOUNCER_STAT_FORECAST_OUT_DIR", "BOUNCER_V3_OUT_DIR"),
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/r2_enriched"
)
dir.create(OUT_DIR, recursive = TRUE, showWarnings = FALSE)
cat(sprintf("DB (read_only=TRUE): %s\nOutput dir:          %s\n", DB_PATH, OUT_DIR))

TRAIN_CUTOFF <- as.Date("2024-12-31")
OOS_START <- as.Date("2025-01-01")

# Vectorized event tier helper using bouncer's get_event_tier()
vec_event_tier <- function(event_names, team_types) {
  ev <- as.character(event_names)
  tt <- tolower(as.character(team_types))
  u_ev <- unique(ev)
  map_tier <- vapply(u_ev, function(x) {
    if (is.na(x) || x == "") return(3L)
    as.integer(get_event_tier(x))
  }, integer(1L))
  names(map_tier) <- u_ev
  out <- unname(map_tier[ev])
  # International bilateral tours default to Tier 2 unless already Tier 1 (World Cups) or Tier 3/4 (Qualifiers)
  is_intl <- !is.na(tt) & tt == "international"
  out[is_intl & out == 3L & !grepl("Qualifier|Region|Continental|ACC |Cup|Tri|Trophy", ev, ignore.case = TRUE)] <- 2L
  out[is.na(out)] <- 3L
  as.integer(out)
}

# Strictly causal home-team detection for club & international teams
compute_causal_home_flag <- function(matches_dt) {
  dt <- data.table::copy(data.table::as.data.table(matches_dt))
  dt[, match_date := as.Date(match_date)]
  data.table::setorder(dt, match_date, match_id)

  # Venue -> country map from international match_date history (or built-in venue keywords)
  # Simple causal home indicator: for each team, track mode venue from strictly prior matches
  long <- rbind(
    dt[, .(match_id, match_date, team = team1, venue, slot = 1L)],
    dt[, .(match_id, match_date, team = team2, venue, slot = 2L)]
  )
  data.table::setorder(long, team, match_date, match_id)
  long[, prev_at_venue := seq_len(.N) - 1L, by = .(team, venue)]
  long[, prev_total := seq_len(.N) - 1L, by = team]
  long[, venue_share := data.table::fifelse(prev_total >= 4L, prev_at_venue / prev_total, 0.0)]

  t1 <- long[slot == 1L, .(match_id, vshare1 = venue_share)]
  t2 <- long[slot == 2L, .(match_id, vshare2 = venue_share)]
  dt[t1, vshare1 := i.vshare1, on = "match_id"]
  dt[t2, vshare2 := i.vshare2, on = "match_id"]
  dt[, home_team := data.table::fcase(
    vshare1 >= 0.25 & vshare1 > vshare2 + 0.10, team1,
    vshare2 >= 0.25 & vshare2 > vshare1 + 0.10, team2,
    default = NA_character_
  )]
  dt[, .(match_id, home_team)]
}

# Metric evaluation helpers
calc_mae <- function(y, p) mean(abs(y - p), na.rm = TRUE)
calc_rmse <- function(y, p) sqrt(mean((y - p)^2, na.rm = TRUE))
calc_brier <- function(y_bin, p) mean((as.numeric(y_bin) - pmin(pmax(p, 0), 1))^2, na.rm = TRUE)

# Evaluate one model/baseline vector cleanly on count + binary prop thresholds
eval_count_target <- function(y_oos, pred_oos, k_val, pi0_val = 0.0, thresholds = integer(0)) {
  res <- list(
    n = length(y_oos),
    mae = round(calc_mae(y_oos, pred_oos), 4),
    rmse = round(calc_rmse(y_oos, pred_oos), 4),
    negbin_logloss = round(negbin_log_loss(y_oos, pred_oos, size = k_val, pi0 = pi0_val), 4),
    mean_actual = round(mean(y_oos, na.rm = TRUE), 3),
    mean_pred = round(mean(pred_oos, na.rm = TRUE), 3)
  )
  if (length(thresholds) > 0L) {
    probs <- calc_prop_probabilities(pred_oos, size = k_val, thresholds = thresholds, pi0 = pi0_val)
    if (length(thresholds) == 1L) probs <- matrix(probs, ncol = 1L, dimnames = list(NULL, paste0("p_", thresholds, "plus")))
    for (j in seq_along(thresholds)) {
      thr <- thresholds[j]
      y_bin <- as.integer(y_oos >= thr)
      p_j <- probs[, j]
      res[[paste0("brier_", thr, "plus")]] <- round(calc_brier(y_bin, p_j), 5)
      res[[paste0("base_rate_", thr, "plus")]] <- round(mean(y_bin), 4)
      res[[paste0("mean_prob_", thr, "plus")]] <- round(mean(p_j), 4)
    }
  }
  res
}

# Load format data from DuckDB (strictly read_only = TRUE)
load_format_data <- function(con, fmt = c("t20", "odi"), gender_filter = "male") {
  fmt <- match.arg(fmt)
  mt_sql <- if (fmt == "t20") "('t20', 'it20')" else "('odi', 'odm')"
  pp_end <- if (fmt == "t20") 5L else 9L
  mid_end <- if (fmt == "t20") 14L else 39L
  ts_tbl <- if (fmt == "t20") "main.t20_team_skill" else "main.odi_team_skill"
  vs_tbl <- if (fmt == "t20") "main.t20_venue_skill" else "main.odi_venue_skill"

  cat(sprintf("\n[%s %s] Extracting matches, pre-match skills, batting & bowling from DuckDB (read_only=TRUE)...\n",
              toupper(fmt), gender_filter))

  # 1. Match metadata + strictly pre-match team & venue skills (first ball of each innings)
  matches_dt <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT match_id, match_date, LOWER(match_type) AS match_type, LOWER(gender) AS gender,
           team_type, team1, team2, venue, city, event_name, overs_per_innings, outcome_method
    FROM cricsheet.matches
    WHERE LOWER(match_type) IN %s
      AND LOWER(gender) = '%s'
      AND match_date IS NOT NULL
  ", mt_sql, gender_filter)))
  matches_dt[, match_date := as.Date(match_date)]
  matches_dt[, comp_tier := vec_event_tier(event_name, team_type)]
  matches_dt[, is_international := as.integer(tolower(team_type) == "international")]

  home_dt <- compute_causal_home_flag(matches_dt)
  matches_dt[home_dt, home_team := i.home_team, on = "match_id"]

  # 2. Pre-match causal team & venue skills (at first delivery of each match/innings)
  pre_skills_dt <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    WITH first_del AS (
      SELECT match_id, innings, batting_team, bowling_team, delivery_id,
             ROW_NUMBER() OVER (PARTITION BY match_id, innings ORDER BY over ASC, ball ASC, delivery_id ASC) AS rn
      FROM cricsheet.deliveries
      WHERE LOWER(match_type) IN %s
        AND LOWER(gender) = '%s'
        AND innings IN (1, 2)
    ),
    inn_first AS (
      SELECT match_id, innings, batting_team, bowling_team, delivery_id
      FROM first_del WHERE rn = 1
    )
    SELECT f.match_id, f.innings, f.batting_team, f.bowling_team,
           ts.batting_team_runs_skill AS own_bat_runs_skill,
           ts.batting_team_wicket_skill AS own_bat_wkt_skill,
           ts.bowling_team_runs_skill AS opp_bowl_runs_skill,
           ts.bowling_team_wicket_skill AS opp_bowl_wkt_skill,
           vs.venue_run_rate, vs.venue_wicket_rate, vs.venue_boundary_rate
    FROM inn_first f
    LEFT JOIN %s ts ON f.delivery_id = ts.delivery_id
    LEFT JOIN %s vs ON f.delivery_id = vs.delivery_id
  ", mt_sql, gender_filter, ts_tbl, vs_tbl)))

  # Map opposite innings skills so we also know own_bowl_wkt_skill for batters
  opp_skills <- pre_skills_dt[, .(
    match_id,
    team = bowling_team,
    team_bowl_runs_skill = opp_bowl_runs_skill,
    team_bowl_wkt_skill = opp_bowl_wkt_skill
  )]
  opp_skills <- unique(opp_skills, by = c("match_id", "team"))
  pre_skills_dt[opp_skills, own_bowl_wkt_skill := i.team_bowl_wkt_skill,
                on = .(match_id, batting_team = team)]

  # 3. Batting innings table with EXACT batting position 1..11 + RAA/WAA
  bat_dt <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    WITH del AS (
      SELECT d.delivery_id, d.match_id, d.match_date, d.innings, d.over, d.ball,
             d.batting_team, d.bowling_team, d.venue,
             d.batter_id, d.non_striker_id, d.runs_batter,
             d.is_four, d.is_six, d.wides, d.is_wicket, d.player_out_id,
             COALESCE(r.raa_run, 0.0) AS raa_run,
             COALESCE(r.waa, 0.0) AS waa
      FROM cricsheet.deliveries d
      LEFT JOIN main.cricsheet_ball_raa r ON d.delivery_id = r.delivery_id
      WHERE LOWER(d.match_type) IN %s
        AND LOWER(d.gender) = '%s'
        AND d.innings IN (1, 2)
    ),
    appearances AS (
      SELECT match_id, innings, batting_team, batter_id AS player_id,
             MIN(over * 100.0 + ball) AS first_app
      FROM del
      WHERE batter_id IS NOT NULL
      GROUP BY 1, 2, 3, 4
      UNION ALL
      SELECT match_id, innings, batting_team, non_striker_id AS player_id,
             MIN(over * 100.0 + ball + 0.5) AS first_app
      FROM del
      WHERE non_striker_id IS NOT NULL
      GROUP BY 1, 2, 3, 4
    ),
    bat_order AS (
      SELECT match_id, innings, batting_team, player_id,
             ROW_NUMBER() OVER (PARTITION BY match_id, innings, batting_team ORDER BY MIN(first_app), player_id) AS batting_position
      FROM appearances
      GROUP BY 1, 2, 3, 4
    ),
    bat_stats AS (
      SELECT match_id, innings, batting_team AS team, bowling_team AS opponent,
             MIN(match_date) AS match_date, MIN(venue) AS venue,
             batter_id AS player_id,
             SUM(CASE WHEN COALESCE(wides, 0) = 0 THEN 1 ELSE 0 END) AS balls_faced,
             SUM(COALESCE(runs_batter, 0)) AS runs,
             SUM(CASE WHEN is_four THEN 1 ELSE 0 END) AS fours,
             SUM(CASE WHEN is_six THEN 1 ELSE 0 END) AS sixes,
             SUM(CASE WHEN is_four OR is_six THEN 1 ELSE 0 END) AS boundaries,
             SUM(raa_run) AS bat_raa_run,
             SUM(waa) AS bat_waa
      FROM del
      WHERE batter_id IS NOT NULL
      GROUP BY 1, 2, 3, 4, 7
    ),
    dismissals AS (
      SELECT match_id, innings, player_out_id AS player_id, 1 AS dismissed
      FROM del
      WHERE is_wicket = TRUE AND player_out_id IS NOT NULL
      GROUP BY 1, 2, 3
    )
    SELECT bo.match_id,
           COALESCE(bs.match_date, m.match_date) AS match_date,
           bo.innings,
           bo.batting_team AS team,
           COALESCE(bs.opponent, CASE WHEN bo.batting_team = m.team1 THEN m.team2 ELSE m.team1 END) AS opponent,
           COALESCE(bs.venue, m.venue) AS venue,
           bo.player_id,
           bo.batting_position,
           COALESCE(bs.balls_faced, 0) AS balls_faced,
           COALESCE(bs.runs, 0) AS runs,
           COALESCE(bs.fours, 0) AS fours,
           COALESCE(bs.sixes, 0) AS sixes,
           COALESCE(bs.boundaries, 0) AS boundaries,
           COALESCE(dm.dismissed, 0) AS dismissed,
           COALESCE(bs.bat_raa_run, 0.0) AS bat_raa_run,
           COALESCE(bs.bat_waa, 0.0) AS bat_waa
    FROM bat_order bo
    LEFT JOIN bat_stats bs
      ON bo.match_id = bs.match_id AND bo.innings = bs.innings AND bo.player_id = bs.player_id
    LEFT JOIN dismissals dm
      ON bo.match_id = dm.match_id AND bo.innings = dm.innings AND bo.player_id = dm.player_id
    INNER JOIN cricsheet.matches m ON bo.match_id = m.match_id
    WHERE COALESCE(bs.balls_faced, 0) > 0 OR COALESCE(dm.dismissed, 0) = 1
  ", mt_sql, gender_filter)))

  # 4. Bowling spells table with phase overs + bowler-credited wickets + RAA/WAA + pace/spin style
  bowl_dt <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    WITH bowler_styles AS (
      SELECT pr.identifier AS player_id,
             ANY_VALUE(ci.bowling_style) AS bowling_style
      FROM cricsheet.people_register pr
      INNER JOIN (
        SELECT CAST(player_id AS VARCHAR) AS cricinfo_id,
               MODE(bowling_style) AS bowling_style
        FROM cricinfo.innings
        WHERE bowling_style IS NOT NULL
        GROUP BY 1
      ) ci ON pr.key_cricinfo = ci.cricinfo_id
      GROUP BY 1
    ),
    del AS (
      SELECT d.delivery_id, d.match_id, d.match_date, d.innings, d.over,
             d.bowling_team AS team, d.batting_team AS opponent, d.venue,
             d.bowler_id AS player_id,
             d.runs_batter, COALESCE(d.wides, 0) AS wides, COALESCE(d.noballs, 0) AS noballs,
             d.is_wicket, LOWER(COALESCE(d.wicket_kind, '')) AS wicket_kind,
             COALESCE(r.raa_run, 0.0) AS raa_run,
             COALESCE(r.waa, 0.0) AS waa
      FROM cricsheet.deliveries d
      LEFT JOIN main.cricsheet_ball_raa r ON d.delivery_id = r.delivery_id
      WHERE LOWER(d.match_type) IN %s
        AND LOWER(d.gender) = '%s'
        AND d.innings IN (1, 2)
        AND d.bowler_id IS NOT NULL
    )
    SELECT d.match_id,
           MIN(d.match_date) AS match_date,
           d.innings,
           d.team,
           d.opponent,
           MIN(d.venue) AS venue,
           d.player_id,
           MAX(bs.bowling_style) AS bowling_style,
           SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS balls_bowled,
           SUM(COALESCE(d.runs_batter, 0) + d.wides + d.noballs) AS runs_conceded,
           SUM(CASE WHEN d.is_wicket = TRUE AND d.wicket_kind IN ('caught', 'bowled', 'lbw', 'caught and bowled', 'stumped', 'hit wicket') THEN 1 ELSE 0 END) AS wickets,
           SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 AND d.over <= %d THEN 1 ELSE 0 END) / 6.0 AS pp_overs,
           SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 AND d.over > %d AND d.over <= %d THEN 1 ELSE 0 END) / 6.0 AS mid_overs,
           SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 AND d.over > %d THEN 1 ELSE 0 END) / 6.0 AS death_overs,
           SUM(-d.raa_run) AS bowl_raa_run,
           SUM(-d.waa) AS bowl_waa
    FROM del d
    LEFT JOIN bowler_styles bs ON d.player_id = bs.player_id
    GROUP BY 1, 3, 4, 5, 7
    HAVING SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) > 0
  ", mt_sql, gender_filter, pp_end, pp_end, mid_end, mid_end)))

  # 5. Strictly causal player_rating_v2_snapshots (as_at < match_date)
  snaps <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT player_id, LOWER(role) AS role, CAST(as_at AS DATE) AS as_at, rating
    FROM main.player_rating_v2_snapshots
    WHERE LOWER(format) = '%s' AND LOWER(gender) = '%s'
  ", fmt, gender_filter)))

  bat_snaps <- snaps[role == "batter", .(player_id, as_at, rating)]
  bowl_snaps <- snaps[role == "bowler", .(player_id, as_at, rating)]
  data.table::setkey(bat_snaps, player_id, as_at)
  data.table::setkey(bowl_snaps, player_id, as_at)

  # Join match metadata + pre-match skills onto batting & bowling tables
  bat_dt[, match_date := as.Date(match_date)]
  bat_dt[matches_dt, `:=`(
    comp_tier = i.comp_tier,
    is_international = i.is_international,
    gender = i.gender,
    home_team = i.home_team
  ), on = "match_id"]
  bat_dt[, is_home := data.table::fcase(
    is.na(home_team), 0L,
    team == home_team, 1L,
    default = -1L
  )]
  bat_dt[, home_team := NULL]
  bat_dt[pre_skills_dt, `:=`(
    own_bat_runs_skill = i.own_bat_runs_skill,
    own_bowl_wkt_skill = i.own_bowl_wkt_skill,
    opp_bowl_runs_skill = i.opp_bowl_runs_skill,
    opp_bowl_wkt_skill = i.opp_bowl_wkt_skill,
    venue_run_rate = i.venue_run_rate,
    venue_wicket_rate = i.venue_wicket_rate,
    venue_boundary_rate = i.venue_boundary_rate
  ), on = .(match_id, innings)]

  # Strictly prior snapshot join (as_at <= match_date - 1)
  bat_dt[, lookup_date := match_date - 1L]
  bat_dt[, player_rating_v2_prior := bat_snaps[
    bat_dt[, .(player_id, as_at = lookup_date)],
    on = .(player_id, as_at), roll = Inf, x.rating
  ]]
  # Note: roll = Inf picks i.rating from bat_snaps; fix using explicit lookup
  bat_dt[, player_rating_v2_prior := bat_snaps[
    bat_dt[, .(player_id, as_at = lookup_date)],
    on = .(player_id, as_at), roll = Inf
  ]$rating]
  bat_dt[, lookup_date := NULL]

  bowl_dt[, match_date := as.Date(match_date)]
  bowl_dt[matches_dt, `:=`(
    comp_tier = i.comp_tier,
    is_international = i.is_international,
    gender = i.gender,
    home_team = i.home_team
  ), on = "match_id"]
  bowl_dt[, is_home := data.table::fcase(
    is.na(home_team), 0L,
    team == home_team, 1L,
    default = -1L
  )]
  bowl_dt[, home_team := NULL]
  # In pre_skills_dt, own_bat_* belongs to batting_team (the bowler's OPPONENT!)
  bowl_dt[pre_skills_dt, `:=`(
    opp_bat_runs_skill = i.own_bat_runs_skill,
    opp_bat_wkt_skill = i.own_bat_wkt_skill,
    own_bowl_wkt_skill = i.opp_bowl_wkt_skill,
    venue_run_rate = i.venue_run_rate,
    venue_wicket_rate = i.venue_wicket_rate,
    venue_boundary_rate = i.venue_boundary_rate
  ), on = .(match_id, innings)]

  bowl_dt[, lookup_date := match_date - 1L]
  bowl_dt[, player_rating_v2_prior := bowl_snaps[
    bowl_dt[, .(player_id, as_at = lookup_date)],
    on = .(player_id, as_at), roll = Inf
  ]$rating]
  bowl_dt[, lookup_date := NULL]

  # 6. First-innings totals & match_squads for strictly causal Bottom-Up XI vs Top-Down check
  inn1_totals <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT d.match_id, d.batting_team AS team, d.bowling_team AS opponent,
           MIN(d.match_date) AS match_date, MIN(d.venue) AS venue,
           SUM(COALESCE(d.runs_total, 0)) AS actual_total,
           SUM(COALESCE(d.runs_batter, 0)) AS actual_batter_runs,
           SUM(COALESCE(d.runs_extras, 0)) AS actual_extras,
           SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END) AS legal_balls,
           SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets_lost
    FROM cricsheet.deliveries d
    WHERE LOWER(d.match_type) IN %s
      AND LOWER(d.gender) = '%s'
      AND d.innings = 1
    GROUP BY 1, 2, 3
  ", mt_sql, gender_filter)))
  inn1_totals[, match_date := as.Date(match_date)]
  inn1_totals[matches_dt, `:=`(
    comp_tier = i.comp_tier,
    is_international = i.is_international,
    outcome_method = i.outcome_method,
    home_team = i.home_team
  ), on = "match_id"]
  inn1_totals[, is_home := data.table::fcase(
    is.na(home_team), 0L,
    team == home_team, 1L,
    default = -1L
  )]
  inn1_totals[, home_team := NULL]
  inn1_totals[pre_skills_dt[innings == 1L], `:=`(
    own_bat_runs_skill = i.own_bat_runs_skill,
    own_bat_wkt_skill = i.own_bat_wkt_skill,
    opp_bowl_runs_skill = i.opp_bowl_runs_skill,
    opp_bowl_wkt_skill = i.opp_bowl_wkt_skill,
    venue_run_rate = i.venue_run_rate,
    venue_wicket_rate = i.venue_wicket_rate,
    venue_boundary_rate = i.venue_boundary_rate
  ), on = "match_id"]

  squads_dt <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT s.match_id, s.team, s.player_id
    FROM main.match_squads s
    INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN %s AND LOWER(m.gender) = '%s'
  ", mt_sql, gender_filter)))

  cat(sprintf("[%s %s] Loaded: %d bat innings, %d bowl spells, %d 1st-innings totals, %d squad rows.\n",
              toupper(fmt), gender_filter, nrow(bat_dt), nrow(bowl_dt), nrow(inn1_totals), nrow(squads_dt)))

  list(
    matches = matches_dt,
    batting = bat_dt,
    bowling = bowl_dt,
    inn1_totals = inn1_totals,
    squads = squads_dt
  )
}

# Run full strict OOS benchmark for a format
run_format_benchmark <- function(con, fmt = c("t20", "odi")) {
  fmt <- match.arg(fmt)
  raw <- load_format_data(con, fmt = fmt, gender_filter = "male")

  cat(sprintf("[%s] Building strictly causal features...\n", toupper(fmt)))
  feats <- build_player_forecast_features(
    batting_dt = raw$batting,
    bowling_dt = raw$bowling,
    format = fmt
  )

  cat(sprintf("[%s] Fitting models strictly on train <= %s...\n", toupper(fmt), TRAIN_CUTOFF))
  model <- fit_player_stat_forecaster(
    bat_features = feats$batting,
    bowl_features = feats$bowling,
    format = fmt,
    train_cutoff = TRAIN_CUTOFF
  )
  print(model)

  # Predict on train (for baseline dispersion calibration) and OOS holdout
  bat_tr <- feats$batting[match_date <= TRAIN_CUTOFF]
  bat_oos <- feats$batting[match_date >= OOS_START]
  bowl_tr <- feats$bowling[match_date <= TRAIN_CUTOFF]
  bowl_oos <- feats$bowling[match_date >= OOS_START]

  preds_oos <- predict_player_stat_forecasts(model, bat_features = bat_oos, bowl_features = bowl_oos)
  bo <- preds_oos$batting
  wo <- preds_oos$bowling

  # Calibrate fair baseline NegBin/ZINB dispersion strictly on TRAINING data (<= 2024-12-31)
  fit_bl_disp <- function(y, mu, allow_zi = FALSE) {
    fit_count_dispersion(y, pmax(mu, 0.05), allow_zi = allow_zi, min_k = 0.25, max_k = 200.0)
  }

  # --- 1. BATTER RUNS OOS ---
  d_runs_car <- fit_bl_disp(bat_tr$runs, bat_tr$baseline_career_runs, allow_zi = TRUE)
  d_runs_l10 <- fit_bl_disp(bat_tr$runs, bat_tr$baseline_last10_runs, allow_zi = TRUE)
  d_runs_slt <- fit_bl_disp(bat_tr$runs, bat_tr$baseline_slot_runs, allow_zi = TRUE)

  runs_eval <- list(
    model = eval_count_target(bo$runs, bo$pred_runs, k_val = bo$nb_k_runs, pi0_val = bo$zinb_pi0_runs, thresholds = c(30L, 50L)),
    baseline_career = eval_count_target(bo$runs, bo$baseline_career_runs, k_val = d_runs_car$size, pi0_val = d_runs_car$pi0, thresholds = c(30L, 50L)),
    baseline_last10 = eval_count_target(bo$runs, bo$baseline_last10_runs, k_val = d_runs_l10$size, pi0_val = d_runs_l10$pi0, thresholds = c(30L, 50L)),
    baseline_slot   = eval_count_target(bo$runs, bo$baseline_slot_runs,   k_val = d_runs_slt$size, pi0_val = d_runs_slt$pi0, thresholds = c(30L, 50L))
  )

  # --- 2. BATTER BOUNDARIES (4s + 6s) OOS ---
  d_bnd_car <- fit_bl_disp(bat_tr$boundaries, bat_tr$baseline_career_boundaries, allow_zi = FALSE)
  d_bnd_l10 <- fit_bl_disp(bat_tr$boundaries, bat_tr$baseline_last10_boundaries, allow_zi = FALSE)
  d_bnd_slt <- fit_bl_disp(bat_tr$boundaries, bat_tr$baseline_slot_boundaries, allow_zi = FALSE)

  bnd_eval <- list(
    model = eval_count_target(bo$boundaries, bo$pred_boundaries, k_val = bo$nb_k_boundaries, pi0_val = 0.0, thresholds = c(4L)),
    baseline_career = eval_count_target(bo$boundaries, bo$baseline_career_boundaries, k_val = d_bnd_car$size, thresholds = c(4L)),
    baseline_last10 = eval_count_target(bo$boundaries, bo$baseline_last10_boundaries, k_val = d_bnd_l10$size, thresholds = c(4L)),
    baseline_slot   = eval_count_target(bo$boundaries, bo$baseline_slot_boundaries,   k_val = d_bnd_slt$size, thresholds = c(4L))
  )

  # --- 3. BOWLER WICKETS OOS ---
  d_wkt_car <- fit_bl_disp(bowl_tr$wickets, bowl_tr$baseline_career_wickets, allow_zi = FALSE)
  d_wkt_l10 <- fit_bl_disp(bowl_tr$wickets, bowl_tr$baseline_last10_wickets, allow_zi = FALSE)
  d_wkt_rol <- fit_bl_disp(bowl_tr$wickets, bowl_tr$baseline_role_wickets, allow_zi = FALSE)

  wkts_eval <- list(
    model = eval_count_target(wo$wickets, wo$pred_wickets, k_val = wo$nb_k_wickets, thresholds = c(2L, 3L)),
    baseline_career = eval_count_target(wo$wickets, wo$baseline_career_wickets, k_val = d_wkt_car$size, thresholds = c(2L, 3L)),
    baseline_last10 = eval_count_target(wo$wickets, wo$baseline_last10_wickets, k_val = d_wkt_l10$size, thresholds = c(2L, 3L)),
    baseline_role   = eval_count_target(wo$wickets, wo$baseline_role_wickets,   k_val = d_wkt_rol$size, thresholds = c(2L, 3L))
  )

  # --- 4. BOWLER RUNS CONCEDED & ECONOMY OOS ---
  d_rc_car <- fit_bl_disp(bowl_tr$runs_conceded, bowl_tr$baseline_career_runs_conc, allow_zi = FALSE)
  d_rc_l10 <- fit_bl_disp(bowl_tr$runs_conceded, bowl_tr$baseline_last10_runs_conc, allow_zi = FALSE)
  d_rc_rol <- fit_bl_disp(bowl_tr$runs_conceded, bowl_tr$baseline_role_runs_conc, allow_zi = FALSE)

  rc_eval <- list(
    model = eval_count_target(wo$runs_conceded, wo$pred_runs_conceded, k_val = wo$nb_k_runs_conceded),
    baseline_career = eval_count_target(wo$runs_conceded, wo$baseline_career_runs_conc, k_val = d_rc_car$size),
    baseline_last10 = eval_count_target(wo$runs_conceded, wo$baseline_last10_runs_conc, k_val = d_rc_l10$size),
    baseline_role   = eval_count_target(wo$runs_conceded, wo$baseline_role_runs_conc,   k_val = d_rc_rol$size)
  )

  # Economy evaluation (spells with >= 1.0 over bowled to avoid 1-ball 36.0 RPO noise, plus all spells)
  wo_1ov <- wo[overs_bowled >= 1.0]
  econ_eval <- list(
    n_ge1over = nrow(wo_1ov),
    model = list(
      mae = round(calc_mae(wo_1ov$economy, wo_1ov$pred_economy), 4),
      rmse = round(calc_rmse(wo_1ov$economy, wo_1ov$pred_economy), 4),
      mean_actual = round(mean(wo_1ov$economy), 3),
      mean_pred = round(mean(wo_1ov$pred_economy), 3)
    ),
    baseline_career = list(
      mae = round(calc_mae(wo_1ov$economy, wo_1ov$baseline_career_econ), 4),
      rmse = round(calc_rmse(wo_1ov$economy, wo_1ov$baseline_career_econ), 4)
    ),
    baseline_last10 = list(
      mae = round(calc_mae(wo_1ov$economy, wo_1ov$baseline_last10_econ), 4),
      rmse = round(calc_rmse(wo_1ov$economy, wo_1ov$baseline_last10_econ), 4)
    ),
    baseline_role = list(
      mae = round(calc_mae(wo_1ov$economy, wo_1ov$baseline_role_econ), 4),
      rmse = round(calc_rmse(wo_1ov$economy, wo_1ov$baseline_role_econ), 4)
    )
  )

  # --- 5. BOTTOM-UP XI TEAM TOTAL VS TOP-DOWN TEAM PROJECTION (HYBRID BLEND) ---
  cat(sprintf("[%s] Running strict zero-leak Bottom-Up XI vs Top-Down Team Total Hybrid check...\n", toupper(fmt)))
  # Build strictly causal player state right BEFORE each match for all squad XI members!
  # Use rolling join on feats$batting (every row's post-match updated state becomes available on match_date + 1)
  # Easier & 100% leak-free: for every batting row, compute post-match state; then rolling-join onto squads at match_date - 1!
  p_params <- model$params
  dec_b <- 0.5^(1.0 / p_params$hl_bat_matches)
  bh <- data.table::copy(raw$batting)
  bh[, match_date := as.Date(match_date)]
  data.table::setorder(bh, player_id, match_date, match_id, innings)
  # Inclusive (post-match) decayed sums for rolling join at match_date - 1
  inc_exp <- function(x, dec) {
    v <- as.numeric(x); v[!is.finite(v)] <- 0.0
    as.numeric(stats::filter(v, filter = dec, method = "recursive"))
  }
  bh[, `:=`(
    w_inns  = inc_exp(rep(1.0, .N), dec_b),
    w_balls = inc_exp(balls_faced, dec_b),
    w_runs  = inc_exp(runs, dec_b),
    w_bnd   = inc_exp(boundaries, dec_b),
    w_outs  = inc_exp(dismissed, dec_b),
    w_raa   = inc_exp(bat_raa_run, dec_b),
    w_waa   = inc_exp(bat_waa, dec_b),
    w_pos   = inc_exp(as.numeric(batting_position), dec_b),
    cum_inns = seq_len(.N),
    l10_balls = data.table::frollsum(balls_faced, 10L, align = "right", fill = NA_real_),
    l10_runs  = data.table::frollsum(runs, 10L, align = "right", fill = NA_real_)
  ), by = player_id]
  # Fill partial last-10 for first 1..9 matches
  bh[is.na(l10_balls), l10_balls := cumsum(balls_faced), by = player_id]
  bh[is.na(l10_runs), l10_runs := cumsum(runs), by = player_id]
  bh[, l10_n := pmin(cum_inns, 10L)]
  bh[, last_played := match_date]

  # Keep last row per (player_id, match_date) for clean rolling join
  pstate <- bh[, .SD[.N], by = .(player_id, match_date)]
  data.table::setkey(pstate, player_id, match_date)

  # Restrict to 1st innings with full 11-player named squad and non-abandoned (>= 60% overs or all out)
  min_balls_complete <- if (fmt == "t20") 72L else 180L
  inn1 <- raw$inn1_totals[is.na(outcome_method) & (legal_balls >= min_balls_complete | wickets_lost >= 10L)]
  sq_counts <- raw$squads[, .(n_sq = .N), by = .(match_id, team)]
  inn1 <- merge(inn1, sq_counts[n_sq >= 10L & n_sq <= 12L], by = c("match_id", "team"))

  xi_dt <- merge(
    raw$squads[, .(match_id, team, player_id)],
    inn1[, .(match_id, team, opponent, match_date, venue, comp_tier, is_international, is_home,
             own_bat_runs_skill, own_bat_wkt_skill, opp_bowl_runs_skill, opp_bowl_wkt_skill,
             venue_run_rate, venue_wicket_rate, venue_boundary_rate)],
    by = c("match_id", "team")
  )
  xi_dt[, lookup_date := match_date - 1L]

  # Rolling join player pre-match batting state (strictly match_date <= target_date - 1!)
  xi_joined <- pstate[xi_dt[, .(player_id, match_date = lookup_date)], on = .(player_id, match_date), roll = Inf]
  xi_dt[, `:=`(
    w_inns = fifelse(is.finite(xi_joined$w_inns), xi_joined$w_inns, 0.0),
    w_balls = fifelse(is.finite(xi_joined$w_balls), xi_joined$w_balls, 0.0),
    w_runs = fifelse(is.finite(xi_joined$w_runs), xi_joined$w_runs, 0.0),
    w_bnd = fifelse(is.finite(xi_joined$w_bnd), xi_joined$w_bnd, 0.0),
    w_outs = fifelse(is.finite(xi_joined$w_outs), xi_joined$w_outs, 0.0),
    w_raa = fifelse(is.finite(xi_joined$w_raa), xi_joined$w_raa, 0.0),
    w_waa = fifelse(is.finite(xi_joined$w_waa), xi_joined$w_waa, 0.0),
    w_pos = fifelse(is.finite(xi_joined$w_pos), xi_joined$w_pos, 0.0),
    career_bat_inns = fifelse(is.finite(xi_joined$cum_inns), xi_joined$cum_inns, 0L),
    l10_balls = fifelse(is.finite(xi_joined$l10_balls), xi_joined$l10_balls, 0.0),
    l10_runs = fifelse(is.finite(xi_joined$l10_runs), xi_joined$l10_runs, 0.0),
    l10_n = fifelse(is.finite(xi_joined$l10_n), xi_joined$l10_n, 0L),
    days_since_last_match = fifelse(is.na(xi_joined$last_played), 30.0,
                                    pmin(pmax(as.numeric(match_date - xi_joined$last_played), 0.0), 365.0))
  )]

  # Strictly causal expected batting order 1..11 (sorted by pre-match causal mean batting position!)
  xi_dt[, causal_avg_bat_pos := (w_pos + 2.5 * 7.5) / (w_inns + 2.5)]
  data.table::setorder(xi_dt, match_id, team, causal_avg_bat_pos, -career_bat_inns, player_id)
  xi_dt[, batting_position := seq_len(.N), by = .(match_id, team)]
  xi_dt <- xi_dt[batting_position <= 11L]

  # Populate exact feature columns expected by predict_player_stat_forecasts()
  pos_b_pr <- p_params$pos_balls_prior[pmin(xi_dt$batting_position, 11L)]
  xi_dt[, `:=`(
    innings = 1L,
    bat_pos_clamped = pmin(batting_position, 9L),
    bat_slot = fifelse(batting_position <= 3L, "TOP3", fifelse(batting_position <= 6L, "MID46", "FIN7P")),
    is_chase = 0L,
    eb_rpb = (w_runs + p_params$k_rpb_balls * p_params$prior_rpb) / (w_balls + p_params$k_rpb_balls),
    eb_boundary_rate = (w_bnd + p_params$k_bnd_balls * p_params$prior_boundary_rate) / (w_balls + p_params$k_bnd_balls),
    eb_out_rate = (w_outs + p_params$k_out_balls * p_params$prior_out_rate) / (w_balls + p_params$k_out_balls),
    eb_balls_per_inn = (w_balls + p_params$k_bpi_inns * pos_b_pr) / (w_inns + p_params$k_bpi_inns),
    eb_bat_raa_pb = w_raa / (w_balls + p_params$k_raa_balls),
    eb_bat_waa_pb = w_waa / (w_balls + p_params$k_raa_balls),
    bat_pos_shift = as.numeric(batting_position) - causal_avg_bat_pos,
    recent10_balls = (l10_balls + 4.0 * pos_b_pr) / (l10_n + 4.0),
    recent10_rpb = (l10_runs + 60.0 * p_params$prior_rpb) / (l10_balls + 60.0),
    log_career_bat_inns = log1p(career_bat_inns),
    log_days_rest = log1p(days_since_last_match),
    player_rating_v2_prior = 0.0,
    has_rating_v2 = 0L,
    own_bowl_wkt_skill = 0.0
  )]
  xi_dt[, `:=`(
    eb_exp_balls_surv = pmin(1.0 / pmax(eb_out_rate, 0.008), p_params$max_balls * 0.65),
    recent10_rpb_diff = recent10_rpb - eb_rpb
  )]
  # Fill any missing match skills with 0 / prior
  for (sc in c("own_bat_runs_skill", "opp_bowl_runs_skill", "opp_bowl_wkt_skill", "venue_run_rate", "venue_wicket_rate")) {
    xi_dt[!is.finite(get(sc)), (sc) := 0.0]
  }
  xi_dt[!is.finite(venue_boundary_rate), venue_boundary_rate := p_params$prior_boundary_rate]

  # Predict conditional runs for every XI member
  xi_pred <- predict_player_stat_forecasts(model, bat_features = xi_dt)$batting

  # Estimate empirical P(bat | pos) and extras_rate strictly on TRAINING 1st innings (<= 2024-12-31)
  tr_inn1_ids <- inn1[match_date <= TRAIN_CUTOFF, match_id]
  tr_bat_pos_counts <- raw$batting[innings == 1L & match_id %in% tr_inn1_ids, .N, by = batting_position]
  n_tr_inn1 <- length(unique(tr_inn1_ids))
  emp_p_bat <- p_params$pos_bat_prob
  for (p in 1:11) {
    cnt <- tr_bat_pos_counts[batting_position == p, N]
    if (length(cnt) == 1L && n_tr_inn1 > 0L) emp_p_bat[p] <- min(1.0, cnt / n_tr_inn1)
  }
  emp_extras <- inn1[match_date <= TRAIN_CUTOFF, sum(actual_extras) / pmax(sum(actual_batter_runs), 1)]

  bu_totals <- predict_bottom_up_team_total(
    xi_pred, format = fmt, extras_rate = emp_extras, bat_prob_by_pos = emp_p_bat
  )

  team_df <- merge(
    inn1,
    bu_totals[, .(match_id, team, bottom_up_total)],
    by = c("match_id", "team")
  )
  for (sc in c("own_bat_runs_skill", "own_bat_wkt_skill", "opp_bowl_runs_skill", "opp_bowl_wkt_skill",
               "venue_run_rate", "venue_wicket_rate")) {
    team_df[!is.finite(get(sc)), (sc) := 0.0]
  }
  team_df[!is.finite(venue_boundary_rate), venue_boundary_rate := p_params$prior_boundary_rate]
  team_df[, comp_tier_f := factor(pmin(pmax(as.integer(comp_tier), 1L), 4L), levels = 1:4)]

  team_tr <- team_df[match_date <= TRAIN_CUTOFF]
  team_oos <- team_df[match_date >= OOS_START]

  # Top-Down team total model fitted strictly on training 1st innings
  td_fit <- stats::lm(
    actual_total ~ own_bat_runs_skill + own_bat_wkt_skill + opp_bowl_runs_skill +
      opp_bowl_wkt_skill + venue_run_rate + venue_wicket_rate + venue_boundary_rate +
      comp_tier_f + is_international + is_home,
    data = team_tr
  )
  team_tr[, top_down_total := as.numeric(stats::predict(td_fit, newdata = team_tr))]
  team_oos[, top_down_total := as.numeric(stats::predict(td_fit, newdata = team_oos))]

  hybrid_fit <- fit_team_total_hybrid(team_tr)
  team_oos[, bottom_up_cal := hybrid_fit$bu_intercept + hybrid_fit$bu_slope * bottom_up_total]
  team_oos[, hybrid_total := predict_team_total_hybrid(hybrid_fit, bottom_up_total, top_down_total)]
  mean_tr_total <- mean(team_tr$actual_total)

  team_eval <- list(
    n_train_innings = nrow(team_tr),
    n_oos_innings = nrow(team_oos),
    w_bottom_up = round(hybrid_fit$w_bottom_up, 4),
    emp_extras_rate = round(emp_extras, 4),
    mean_oos_actual = round(mean(team_oos$actual_total), 2),
    constant_mean = list(
      mae = round(calc_mae(team_oos$actual_total, rep(mean_tr_total, nrow(team_oos))), 3),
      rmse = round(calc_rmse(team_oos$actual_total, rep(mean_tr_total, nrow(team_oos))), 3)
    ),
    bottom_up_xi = list(
      mae = round(calc_mae(team_oos$actual_total, team_oos$bottom_up_cal), 3),
      rmse = round(calc_rmse(team_oos$actual_total, team_oos$bottom_up_cal), 3)
    ),
    top_down = list(
      mae = round(calc_mae(team_oos$actual_total, team_oos$top_down_total), 3),
      rmse = round(calc_rmse(team_oos$actual_total, team_oos$top_down_total), 3)
    ),
    hybrid_blend = list(
      mae = round(calc_mae(team_oos$actual_total, team_oos$hybrid_total), 3),
      rmse = round(calc_rmse(team_oos$actual_total, team_oos$hybrid_total), 3)
    )
  )

  # Print clean OOS summary table
  cat(sprintf("\n================ %s MEN STRICT OOS SUMMARY (Holdout >= %s) ================\n", toupper(fmt), OOS_START))
  cat(sprintf("Batting OOS n = %d innings (Train n = %d) | Bowling OOS n = %d spells (Train n = %d)\n",
              nrow(bo), nrow(bat_tr), nrow(wo), nrow(bowl_tr)))
  cat(sprintf("Batter Runs     | Model MAE=%.3f RMSE=%.3f NBLL=%.4f Brier30+=%.5f Brier50+=%.5f\n",
              runs_eval$model$mae, runs_eval$model$rmse, runs_eval$model$negbin_logloss,
              runs_eval$model$brier_30plus, runs_eval$model$brier_50plus))
  cat(sprintf("  vs Career     |       MAE=%.3f RMSE=%.3f NBLL=%.4f Brier30+=%.5f Brier50+=%.5f\n",
              runs_eval$baseline_career$mae, runs_eval$baseline_career$rmse, runs_eval$baseline_career$negbin_logloss,
              runs_eval$baseline_career$brier_30plus, runs_eval$baseline_career$brier_50plus))
  cat(sprintf("  vs Last-10    |       MAE=%.3f RMSE=%.3f NBLL=%.4f Brier30+=%.5f Brier50+=%.5f\n",
              runs_eval$baseline_last10$mae, runs_eval$baseline_last10$rmse, runs_eval$baseline_last10$negbin_logloss,
              runs_eval$baseline_last10$brier_30plus, runs_eval$baseline_last10$brier_50plus))
  cat(sprintf("  vs Slot       |       MAE=%.3f RMSE=%.3f NBLL=%.4f Brier30+=%.5f Brier50+=%.5f\n",
              runs_eval$baseline_slot$mae, runs_eval$baseline_slot$rmse, runs_eval$baseline_slot$negbin_logloss,
              runs_eval$baseline_slot$brier_30plus, runs_eval$baseline_slot$brier_50plus))
  cat(sprintf("Batter Bndries  | Model MAE=%.3f RMSE=%.3f NBLL=%.4f | Career MAE=%.3f | Last10 MAE=%.3f | Slot MAE=%.3f\n",
              bnd_eval$model$mae, bnd_eval$model$rmse, bnd_eval$model$negbin_logloss,
              bnd_eval$baseline_career$mae, bnd_eval$baseline_last10$mae, bnd_eval$baseline_slot$mae))
  cat(sprintf("Bowler Wickets  | Model MAE=%.3f RMSE=%.3f NBLL=%.4f Brier2+=%.5f Brier3+=%.5f\n",
              wkts_eval$model$mae, wkts_eval$model$rmse, wkts_eval$model$negbin_logloss,
              wkts_eval$model$brier_2plus, wkts_eval$model$brier_3plus))
  cat(sprintf("  vs Career     |       MAE=%.3f RMSE=%.3f NBLL=%.4f Brier2+=%.5f Brier3+=%.5f\n",
              wkts_eval$baseline_career$mae, wkts_eval$baseline_career$rmse, wkts_eval$baseline_career$negbin_logloss,
              wkts_eval$baseline_career$brier_2plus, wkts_eval$baseline_career$brier_3plus))
  cat(sprintf("  vs Last-10    |       MAE=%.3f RMSE=%.3f NBLL=%.4f Brier2+=%.5f Brier3+=%.5f\n",
              wkts_eval$baseline_last10$mae, wkts_eval$baseline_last10$rmse, wkts_eval$baseline_last10$negbin_logloss,
              wkts_eval$baseline_last10$brier_2plus, wkts_eval$baseline_last10$brier_3plus))
  cat(sprintf("  vs Role       |       MAE=%.3f RMSE=%.3f NBLL=%.4f Brier2+=%.5f Brier3+=%.5f\n",
              wkts_eval$baseline_role$mae, wkts_eval$baseline_role$rmse, wkts_eval$baseline_role$negbin_logloss,
              wkts_eval$baseline_role$brier_2plus, wkts_eval$baseline_role$brier_3plus))
  cat(sprintf("Bowler RunsConc | Model MAE=%.3f RMSE=%.3f NBLL=%.4f | Career MAE=%.3f | Last10 MAE=%.3f | Role MAE=%.3f\n",
              rc_eval$model$mae, rc_eval$model$rmse, rc_eval$model$negbin_logloss,
              rc_eval$baseline_career$mae, rc_eval$baseline_last10$mae, rc_eval$baseline_role$mae))
  cat(sprintf("Bowler Economy  | Model MAE=%.3f RMSE=%.3f | Career MAE=%.3f | Last10 MAE=%.3f | Role MAE=%.3f (n=%d)\n",
              econ_eval$model$mae, econ_eval$model$rmse,
              econ_eval$baseline_career$mae, econ_eval$baseline_last10$mae, econ_eval$baseline_role$mae,
              econ_eval$n_ge1over))
  cat(sprintf("Team Total (1st)| n=%d | BU MAE=%.2f RMSE=%.2f | TD MAE=%.2f RMSE=%.2f | Hybrid(w=%.2f) MAE=%.2f RMSE=%.2f\n",
              team_eval$n_oos_innings,
              team_eval$bottom_up_xi$mae, team_eval$bottom_up_xi$rmse,
              team_eval$top_down$mae, team_eval$top_down$rmse,
              team_eval$w_bottom_up,
              team_eval$hybrid_blend$mae, team_eval$hybrid_blend$rmse))

  # --- 6. ACTIVE-PLAYER NEXT-MATCH PROJECTION BASELINE TABLE (Refit on full data up to latest) ---
  cat(sprintf("[%s] Building active-player next-match projection baseline table...\n", toupper(fmt)))
  full_model <- fit_player_stat_forecaster(
    bat_features = feats$batting,
    bowl_features = feats$bowling,
    format = fmt,
    train_cutoff = NULL
  )
  p_full <- full_model$params

  # Latest post-match state per active player (rolling 24m window, floored at 2025-01-01)
  latest_date <- max(feats$batting$match_date, feats$bowling$match_date, na.rm = TRUE)
  active_cutoff <- max(as.Date("2025-01-01"), latest_date - 730L)

  # Latest player ratings v2 (optional fallback if table absent)
  if (DBI::dbExistsTable(con, DBI::Id(schema = "main", table = "player_rating_v2"))) {
    rv2 <- data.table::as.data.table(DBI::dbGetQuery(con, sprintf("
      SELECT player_id, LOWER(role) AS role, rating AS player_rating_v2
      FROM main.player_rating_v2
      WHERE LOWER(format) = '%s' AND LOWER(gender) = 'male'
    ", fmt)))
  } else {
    rv2 <- data.table::data.table(player_id = character(0), role = character(0), player_rating_v2 = numeric(0))
  }

  players_meta <- data.table::as.data.table(DBI::dbGetQuery(con, "
    SELECT player_id, ANY_VALUE(player_name) AS player_name, ANY_VALUE(country) AS country
    FROM cricsheet.players
    GROUP BY player_id
  "))

  # Compute inclusive latest batting state per player
  bat_latest <- bh[, .SD[.N], by = player_id][match_date >= active_cutoff]
  bat_latest[, typical_bat_pos := pmin(pmax(as.integer(round((w_pos + 2.0 * batting_position) / (w_inns + 2.0))), 1L), 11L)]
  bat_latest[rv2[role == "batter"], player_rating_v2_prior := i.player_rating_v2, on = "player_id"]
  bat_latest[, has_rating_v2 := as.integer(is.finite(player_rating_v2_prior))]
  bat_latest[!is.finite(player_rating_v2_prior), player_rating_v2_prior := 0.0]

  pos_b_act <- p_full$pos_balls_prior[pmin(bat_latest$typical_bat_pos, 11L)]
  bat_next <- data.table::data.table(
    player_id = bat_latest$player_id,
    team = bat_latest$team,
    last_bat_date = bat_latest$match_date,
    typical_bat_pos = bat_latest$typical_bat_pos,
    batting_position = bat_latest$typical_bat_pos,
    bat_pos_clamped = pmin(bat_latest$typical_bat_pos, 9L),
    bat_slot = fifelse(bat_latest$typical_bat_pos <= 3L, "TOP3",
                       fifelse(bat_latest$typical_bat_pos <= 6L, "MID46", "FIN7P")),
    innings = 1L,
    is_chase = 0L,
    career_bat_inns = bat_latest$cum_inns,
    eb_rpb = (bat_latest$w_runs + p_full$k_rpb_balls * p_full$prior_rpb) / (bat_latest$w_balls + p_full$k_rpb_balls),
    eb_boundary_rate = (bat_latest$w_bnd + p_full$k_bnd_balls * p_full$prior_boundary_rate) / (bat_latest$w_balls + p_full$k_bnd_balls),
    eb_out_rate = (bat_latest$w_outs + p_full$k_out_balls * p_full$prior_out_rate) / (bat_latest$w_balls + p_full$k_out_balls),
    eb_balls_per_inn = (bat_latest$w_balls + p_full$k_bpi_inns * pos_b_act) / (bat_latest$w_inns + p_full$k_bpi_inns),
    eb_bat_raa_pb = bat_latest$w_raa / (bat_latest$w_balls + p_full$k_raa_balls),
    eb_bat_waa_pb = bat_latest$w_waa / (bat_latest$w_balls + p_full$k_raa_balls),
    bat_pos_shift = 0.0,
    recent10_balls = (bat_latest$l10_balls + 4.0 * pos_b_act) / (bat_latest$l10_n + 4.0),
    recent10_rpb = (bat_latest$l10_runs + 60.0 * p_full$prior_rpb) / (bat_latest$l10_balls + 60.0),
    player_rating_v2_prior = bat_latest$player_rating_v2_prior,
    has_rating_v2 = bat_latest$has_rating_v2,
    opp_bowl_runs_skill = 0.0,
    opp_bowl_wkt_skill = 0.0,
    own_bat_runs_skill = 0.0,
    own_bowl_wkt_skill = 0.0,
    venue_run_rate = 0.0,
    venue_wicket_rate = 0.0,
    venue_boundary_rate = p_full$prior_boundary_rate,
    comp_tier = 2L,
    is_international = 0L,
    is_home = 0L,
    log_career_bat_inns = log1p(bat_latest$cum_inns),
    log_days_rest = log1p(7.0)
  )
  bat_next[, `:=`(
    eb_exp_balls_surv = pmin(1.0 / pmax(eb_out_rate, 0.008), p_full$max_balls * 0.65),
    recent10_rpb_diff = recent10_rpb - eb_rpb
  )]
  bat_proj <- predict_player_stat_forecasts(full_model, bat_features = bat_next)$batting

  # Compute inclusive latest bowling state per player
  bwh <- data.table::copy(raw$bowling)
  bwh[, match_date := as.Date(match_date)]
  bwh[, overs_bowled := balls_bowled / 6.0]
  bwh[, bowler_style_group := ifelse(is.na(bowling_style), "unknown",
                                     ifelse(grepl("^(ob|lb|lbg|sla|lws|rws|rab|lsm|rsm)", tolower(bowling_style)), "spin", "pace"))]
  data.table::setorder(bwh, player_id, match_date, match_id, innings)
  dec_w <- 0.5^(1.0 / p_full$hl_bowl_matches)
  bwh[, `:=`(
    w_m = inc_exp(rep(1.0, .N), dec_w),
    w_ov = inc_exp(overs_bowled, dec_w),
    w_balls = inc_exp(balls_bowled, dec_w),
    w_wkts = inc_exp(wickets, dec_w),
    w_rc = inc_exp(runs_conceded, dec_w),
    w_pp = inc_exp(pp_overs, dec_w),
    w_mid = inc_exp(mid_overs, dec_w),
    w_death = inc_exp(death_overs, dec_w),
    w_raa = inc_exp(bowl_raa_run, dec_w),
    w_waa = inc_exp(bowl_waa, dec_w),
    cum_m = seq_len(.N),
    l10_ov = data.table::frollsum(overs_bowled, 10L, align = "right", fill = NA_real_),
    l10_rc = data.table::frollsum(runs_conceded, 10L, align = "right", fill = NA_real_)
  ), by = player_id]
  bwh[is.na(l10_ov), l10_ov := cumsum(overs_bowled), by = player_id]
  bwh[is.na(l10_rc), l10_rc := cumsum(runs_conceded), by = player_id]
  bwh[, l10_n := pmin(cum_m, 10L)]

  bowl_latest <- bwh[, .SD[.N], by = player_id][match_date >= active_cutoff]
  bowl_latest[rv2[role == "bowler"], player_rating_v2_prior := i.player_rating_v2, on = "player_id"]
  bowl_latest[, has_rating_v2 := as.integer(is.finite(player_rating_v2_prior))]
  bowl_latest[!is.finite(player_rating_v2_prior), player_rating_v2_prior := 0.0]

  bowl_next <- data.table::data.table(
    player_id = bowl_latest$player_id,
    team_bowl = bowl_latest$team,
    last_bowl_date = bowl_latest$match_date,
    bowler_style_group = bowl_latest$bowler_style_group,
    career_bowl_matches = bowl_latest$cum_m,
    eb_wkts_per_over = (bowl_latest$w_wkts + p_full$k_wpo_overs * p_full$prior_wkts_per_over) / (bowl_latest$w_ov + p_full$k_wpo_overs),
    eb_overs_per_match = pmin((bowl_latest$w_ov + p_full$k_opm_matches * p_full$prior_overs_per_match) / (bowl_latest$w_m + p_full$k_opm_matches), p_full$max_bowler_overs),
    eb_econ = (bowl_latest$w_rc + p_full$k_econ_overs * p_full$prior_econ) / (bowl_latest$w_ov + p_full$k_econ_overs),
    eb_bowl_raa_pb = bowl_latest$w_raa / (bowl_latest$w_balls + p_full$k_raa_balls),
    eb_bowl_waa_pb = bowl_latest$w_waa / (bowl_latest$w_balls + p_full$k_raa_balls),
    pp_over_share = (bowl_latest$w_pp + p_full$k_phase_overs * 0.30) / (bowl_latest$w_ov + p_full$k_phase_overs),
    mid_over_share = (bowl_latest$w_mid + p_full$k_phase_overs * 0.45) / (bowl_latest$w_ov + p_full$k_phase_overs),
    death_over_share = (bowl_latest$w_death + p_full$k_phase_overs * 0.25) / (bowl_latest$w_ov + p_full$k_phase_overs),
    recent10_overs = pmin((bowl_latest$l10_ov + 3.0 * p_full$prior_overs_per_match) / (bowl_latest$l10_n + 3.0), p_full$max_bowler_overs),
    recent10_econ = (bowl_latest$l10_rc + 12.0 * p_full$prior_econ) / (bowl_latest$l10_ov + 12.0),
    is_defending = 0L,
    player_rating_v2_prior = bowl_latest$player_rating_v2_prior,
    has_rating_v2 = bowl_latest$has_rating_v2,
    opp_bat_wkt_skill = 0.0,
    opp_bat_runs_skill = 0.0,
    own_bowl_wkt_skill = 0.0,
    venue_wicket_rate = 0.0,
    venue_run_rate = 0.0,
    venue_boundary_rate = p_full$prior_boundary_rate,
    venue_style_wkt_edge = 0.0,
    venue_style_econ_edge = 0.0,
    comp_tier = 2L,
    is_international = 0L,
    is_home = 0L,
    log_career_bowl_matches = log1p(bowl_latest$cum_m),
    log_days_rest = log1p(7.0)
  )
  bowl_next[, `:=`(
    bowling_role = data.table::fcase(
      death_over_share >= 0.32, "DEATH",
      pp_over_share >= 0.38, "POWERPLAY",
      (pp_over_share + death_over_share) <= 0.35, "MIDDLE",
      default = "ALL_PHASE"
    ),
    recent10_econ_diff = recent10_econ - eb_econ
  )]
  bowl_proj <- predict_player_stat_forecasts(full_model, bowl_features = bowl_next)$bowling

  # Outer join active batters & bowlers into a unified player-profile projection table
  prof <- merge(
    bat_proj[, .(
      player_id, team_bat = team, last_bat_date, career_bat_inns,
      typical_bat_pos, bat_slot,
      bat_rating_v2 = fifelse(has_rating_v2 == 1L, player_rating_v2_prior, NA_real_),
      exp_balls = round(pred_balls, 2),
      exp_runs = round(pred_runs, 2),
      exp_boundaries = round(pred_boundaries, 2),
      p_runs_20plus = round(p_runs_20plus, 4),
      p_runs_30plus = round(p_runs_30plus, 4),
      p_runs_50plus = round(p_runs_50plus, 4),
      p_boundaries_4plus = round(p_boundaries_4plus, 4),
      nb_k_runs = round(nb_k_runs, 3),
      zinb_pi0_runs = round(zinb_pi0_runs, 4)
    )],
    bowl_proj[, .(
      player_id, team_bowl, last_bowl_date, career_bowl_matches,
      bowler_style_group, bowling_role,
      bowl_rating_v2 = fifelse(has_rating_v2 == 1L, player_rating_v2_prior, NA_real_),
      pp_over_share = round(pp_over_share, 3),
      death_over_share = round(death_over_share, 3),
      exp_overs = round(pred_overs, 2),
      exp_wickets = round(pred_wickets, 3),
      exp_runs_conceded = round(pred_runs_conceded, 2),
      exp_economy = round(pred_economy, 2),
      p_wickets_1plus = round(p_wickets_1plus, 4),
      p_wickets_2plus = round(p_wickets_2plus, 4),
      p_wickets_3plus = round(p_wickets_3plus, 4),
      nb_k_wickets = round(nb_k_wickets, 3)
    )],
    by = "player_id", all = TRUE
  )
  prof[players_meta, `:=`(player_name = i.player_name, country = i.country), on = "player_id"]
  prof[, `:=`(
    format = toupper(fmt),
    gender = "male",
    as_at = as.character(latest_date),
    recent_team = fifelse(!is.na(team_bat), team_bat, team_bowl),
    last_match_date = pmax(last_bat_date, last_bowl_date, na.rm = TRUE)
  )]
  prof[, c("team_bat", "team_bowl", "last_bat_date", "last_bowl_date") := NULL]
  data.table::setcolorder(prof, c("format", "gender", "as_at", "player_id", "player_name", "country", "recent_team", "last_match_date"))

  list(
    oos = list(
      format = toupper(fmt),
      gender = "male",
      train_cutoff = as.character(TRAIN_CUTOFF),
      oos_start = as.character(OOS_START),
      oos_max_date = as.character(max(bo$match_date, wo$match_date, na.rm = TRUE)),
      sample_sizes = list(
        train_batting_innings = nrow(bat_tr),
        oos_batting_innings = nrow(bo),
        oos_batting_matches = length(unique(bo$match_id)),
        train_bowling_spells = nrow(bowl_tr),
        oos_bowling_spells = nrow(wo),
        oos_bowling_matches = length(unique(wo$match_id))
      ),
      dispersion_mle = list(
        runs_global = model$batting$disp_runs_global,
        runs_by_slot = model$batting$disp_runs_by_slot,
        boundaries = model$batting$disp_boundaries,
        wickets = model$bowling$disp_wickets,
        runs_conceded = model$bowling$disp_runs_conceded
      ),
      batter_runs = runs_eval,
      batter_boundaries = bnd_eval,
      bowler_wickets = wkts_eval,
      bowler_runs_conceded = rc_eval,
      bowler_economy = econ_eval,
      team_total_bottom_up_vs_top_down = team_eval
    ),
    profiles = prof
  )
}

# ============================================================================
# EXECUTE BENCHMARK (READ-ONLY DUCKDB)
# ============================================================================
con <- DBI::dbConnect(duckdb::duckdb(), DB_PATH, read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

res_t20 <- run_format_benchmark(con, "t20")
res_odi <- run_format_benchmark(con, "odi")

# Export OOS JSON summary
oos_summary <- list(
  generated_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
  split = list(train_max_date = as.character(TRAIN_CUTOFF), oos_min_date = as.character(OOS_START)),
  t20_men = res_t20$oos,
  odi_men = res_odi$oos
)
json_path <- file.path(OUT_DIR, "stat-forecast-oos.json")
jsonlite::write_json(oos_summary, json_path, pretty = TRUE, auto_unbox = TRUE, na = "null")
cat(sprintf("\nWrote OOS JSON summary: %s\n", json_path))

# Export SNAPPY parquet of active-player next-match projection baselines
all_profiles <- data.table::rbindlist(list(res_t20$profiles, res_odi$profiles), use.names = TRUE, fill = TRUE)
pq_path <- file.path(OUT_DIR, "player-stat-forecasts.parquet")
arrow::write_parquet(all_profiles, pq_path, compression = "snappy")
cat(sprintf("Wrote SNAPPY parquet (%d active player-format rows): %s\n", nrow(all_profiles), pq_path))
